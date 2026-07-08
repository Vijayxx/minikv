"""MiniKV: a Bitcask-model store. The log file IS the database.

Memory holds only an index (key -> byte offset of the latest record) plus
an LRU-bounded cache of hot values. Values live in the append-only log
and are read back with one seek. Consequences worth saying out loud:

- Data size is bounded by DISK, not RAM — the index is the only thing
  that must fit in memory (Bitcask's one real requirement).
- Cache eviction is no longer data loss: an evicted value is still on
  disk and reloads transparently on the next get(). `capacity` bounds
  the cache, not the store.
- Startup rebuilds only the index, not the values, so recovery is fast
  and gets faster still with a hint file (see wal.write_hint).
"""

import threading

from .lru import LRUTracker
from .wal import WriteAheadLog


class MiniKV:
    """Durable key-value store: WAL data file + in-memory keydir +
    LRU-bounded value cache.

    One coarse lock guards state mutation. Deliberate: at this scope a
    single lock is trivially correct (no lock ordering, no races between
    WAL/keydir/cache which must mutate together atomically). The slow
    part — fsync — happens OUTSIDE the lock via the WAL's group commit,
    so writers don't serialize on the disk.
    """

    def __init__(self, wal_path, capacity=1000, full_fsync=False):
        self._wal = WriteAheadLog(wal_path, full_fsync=full_fsync)
        self._lru = LRUTracker(capacity)  # tracks CACHED keys only
        self._keydir = {}  # key -> byte offset of its latest SET record
        self._cache = {}  # hot values; bounded by the LRU tracker
        self._lock = threading.Lock()
        # Rebuild state BEFORE the constructor returns, so no caller can
        # ever observe a store that exists but hasn't recovered.
        self._recover()

    def _recover(self):
        """Rebuild the index after a restart/crash.

        Fast path: load the hint file (an index snapshot) and replay only
        the log tail written after it. Fallback: full replay. Either way
        the log is the single source of truth — the hint is just a
        cached prefix of what replay would compute.

        Only offsets are rebuilt; values stay on disk and load lazily on
        first read. Startup cost is O(index), not O(data).
        """
        start = 0
        hint = self._wal.load_hint()
        if hint is not None:
            self._keydir, start = hint
        for op, key, _value, _ts, offset in self._wal.replay(start):
            if op == "SET":
                self._keydir[key] = offset
            elif op == "DELETE":
                self._keydir.pop(key, None)

    def _cache_put(self, key, value):
        """Insert into the value cache, evicting LRU entries over
        capacity. Eviction only drops the cached COPY — the value is
        still on disk and reloadable, so no WAL record is needed (this
        is what made the old design a cache and this one a database)."""
        self._cache[key] = value
        self._lru.touch(key)
        while (evicted := self._lru.evict_if_needed()) is not None:
            self._cache.pop(evicted, None)

    def get(self, key):
        """Return the value for `key`; raises KeyError if absent.

        Cache hit: pure memory. Miss: one disk seek to the offset the
        keydir remembers, then the value is cached for next time.
        """
        with self._lock:
            offset = self._keydir[key]  # KeyError here == key absent
            if key in self._cache:
                self._lru.touch(key)
                return self._cache[key]
            _op, _k, value, _ts = self._wal.read_at(offset)
            self._cache_put(key, value)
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
            for op, k, v, ts, _offset in self._wal.replay():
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
            offset, end = self._wal.write("SET", key, value)
            # 2) The index learns where the latest version lives...
            self._keydir[key] = offset
            # 3) ...and the cache keeps the hot copy (evicting LRU
            #    entries if the cache is full — cache-only, no data loss).
            self._cache_put(key, value)
        # 4) fsync AFTER releasing the lock: this is what lets N threads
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
            if key not in self._keydir:
                raise KeyError(key)
            # Same ordering rule as set(): log before memory. The DELETE
            # record is a tombstone — replay needs it to know the key's
            # earlier SETs no longer count.
            _, end = self._wal.write("DELETE", key)
            del self._keydir[key]
            self._cache.pop(key, None)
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
                for op, k, value, ts, _offset in self._wal.replay()
                if k == key
            ]

    def keys(self):
        with self._lock:
            return list(self._keydir)  # copy: callers can't mutate ours

    def __len__(self):
        with self._lock:
            return len(self._keydir)

    @property
    def capacity(self):
        """Cache capacity — bounds hot values in RAM, not total data."""
        return self._lru.capacity

    @property
    def cache_size(self):
        return len(self._lru)

    def compact(self):
        """Garbage-collect the log down to live records only. Holds the
        lock for the whole rewrite so the index can't drift while it's
        being copied — acceptable pause at this scale."""
        with self._lock:
            self._keydir = self._wal.compact(self._keydir)

    def close(self):
        with self._lock:
            # Passing the keydir lets the WAL leave a hint file, so the
            # next startup skips (nearly all of) replay.
            self._wal.close(keydir=self._keydir)
