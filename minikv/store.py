"""MiniKV: the store itself. Glues WAL (durability) + dict (fast reads)
+ LRUTracker (bounded memory) behind one lock."""

import threading

from .lru import LRUTracker
from .wal import WriteAheadLog


class MiniKV:
    """Durable, capacity-bounded key-value store.

    One coarse lock guards state mutation. Deliberate: at this scope a
    single lock is trivially correct (no lock ordering, no races between
    WAL/dict/LRU which must mutate together atomically). The slow part —
    fsync — happens OUTSIDE the lock via the WAL's group commit, so the
    lock protects only cheap in-memory work and writers don't serialize
    on the disk.
    """

    def __init__(self, wal_path, capacity=1000, full_fsync=False):
        self._wal = WriteAheadLog(wal_path, full_fsync=full_fsync)
        self._lru = LRUTracker(capacity)
        self._data = {}
        self._lock = threading.Lock()
        # Rebuild state BEFORE the constructor returns, so no caller can
        # ever observe a store that exists but hasn't recovered.
        self._recover()

    def _recover(self):
        """Replay the WAL to rebuild in-memory state after a restart/crash.

        The WAL is the single source of truth: applying its operations in
        order necessarily reproduces the last acknowledged state, because
        every acknowledged mutation was fsync'd there first.
        """
        for op, key, value, _ts in self._wal.replay():
            if op == "SET":
                self._data[key] = value
                self._lru.touch(key)
            elif op == "DELETE":
                self._data.pop(key, None)
                self._lru.remove(key)
        # If the store was restarted with a smaller capacity than the log
        # was written under, replay can leave us over capacity. Drain the
        # excess now (LRU order), logging each eviction so the WAL and
        # memory stay in agreement.
        while (evicted := self._lru.evict_if_needed()) is not None:
            self._wal.append("DELETE", evicted)
            del self._data[evicted]

    def get(self, key):
        """Return the value for `key`; raises KeyError if absent.

        A read still takes the lock: it mutates LRU recency, and an
        unlocked read could also see a torn set() (dict updated, LRU not).
        """
        with self._lock:
            value = self._data[key]
            self._lru.touch(key)
            return value

    def get_at(self, key, at):
        """Point-in-time read: the value of `key` as of timestamp `at`.

        Replays the WAL and keeps the last operation on `key` stamped at
        or before `at` — the log IS the version history, so time travel
        is a filtered replay, no extra structures. Raises KeyError if the
        key didn't exist at that moment (never set yet, or deleted).
        O(WAL size); acceptable for an audit/debug feature.
        """
        with self._lock:
            exists, value = False, None
            for op, k, v, ts in self._wal.replay():
                if k != key or ts is None or ts > at:
                    continue
                exists, value = op == "SET", v
            if not exists:
                raise KeyError(key)
            return value

    def set(self, key, value):
        # Write path order is the heart of the durability story:
        #
        # 1) WAL first. If we crash after this, replay restores the
        #    write; if before, the caller was never told it succeeded.
        #    Updating memory first would invert that: an acknowledged-
        #    looking write that a crash erases.
        with self._lock:
            _, end = self._wal.write("SET", key, value)
            # 2) Now memory can catch up to the log.
            self._data[key] = value
            # 3) Recency: this key is now most-recently-used.
            self._lru.touch(key)
            # 4) Evict if over capacity — and log the eviction as a
            #    DELETE. Without that WAL record, a crash-and-replay
            #    would resurrect the evicted key.
            evicted = self._lru.evict_if_needed()
            if evicted is not None:
                _, end = self._wal.write("DELETE", evicted)
                del self._data[evicted]
        # 5) fsync AFTER releasing the lock: this is what lets N threads
        #    share one disk flush (group commit) instead of queuing their
        #    fsyncs behind the lock. The caller still never gets an ack
        #    before durability — set() doesn't return until sync() does.
        #    Documented anomaly: a concurrent reader can briefly observe
        #    a not-yet-durable write (same visibility tradeoff Redis AOF
        #    makes); the WRITER is never acknowledged early.
        self._wal.sync(end)

    def delete(self, key):
        """Delete `key`; raises KeyError if absent."""
        with self._lock:
            if key not in self._data:
                raise KeyError(key)
            # Same ordering rule as set(): log before memory.
            _, end = self._wal.write("DELETE", key)
            del self._data[key]
            self._lru.remove(key)
        self._wal.sync(end)  # group commit, same as set()

    def history(self, key):
        """Time-travel: every recorded version of `key`, oldest first, as
        [{"ts": ..., "op": "SET"|"DELETE", "value": ...}, ...].

        This costs nothing extra to maintain: the WAL — which exists purely
        for crash recovery — is already a complete, ordered audit trail of
        every acknowledged write. History is just replay filtered to one
        key. The flip side: compact() trades history for disk space, so
        history only reaches back to the last compaction. That's the same
        tradeoff Redis AOF rewrite makes, and it's deliberate — retention
        and compaction are fundamentally in tension.
        """
        with self._lock:  # lock so compact() can't swap the file mid-read
            return [
                {"ts": ts, "op": op, "value": value}
                for op, k, value, ts in self._wal.replay()
                if k == key
            ]

    def keys(self):
        with self._lock:
            return list(self._data)  # copy: callers can't mutate our dict

    def __len__(self):
        with self._lock:
            return len(self._data)

    @property
    def capacity(self):
        return self._lru.capacity

    def compact(self):
        """Shrink the WAL to just the live state. Holds the lock for the
        whole rewrite so the snapshot can't drift while it's being
        written — acceptable pause at this scale."""
        with self._lock:
            self._wal.compact(self._data)

    def close(self):
        with self._lock:
            self._wal.close()
