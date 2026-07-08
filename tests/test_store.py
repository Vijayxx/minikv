import os
import threading

import pytest

from minikv.store import MiniKV


@pytest.fixture
def wal_path(tmp_path):
    return str(tmp_path / "test.log")


def test_set_get_delete(wal_path):
    kv = MiniKV(wal_path, capacity=10)
    kv.set("a", 1)
    kv.set("b", {"nested": True})
    assert kv.get("a") == 1
    assert kv.get("b") == {"nested": True}
    assert len(kv) == 2
    assert sorted(kv.keys()) == ["a", "b"]

    kv.set("a", 2)  # overwrite
    assert kv.get("a") == 2
    assert len(kv) == 2

    kv.delete("a")
    with pytest.raises(KeyError):
        kv.get("a")
    with pytest.raises(KeyError):
        kv.delete("a")  # double-delete is an error, not a silent no-op
    kv.close()


def test_lru_eviction(wal_path):
    kv = MiniKV(wal_path, capacity=3)
    kv.set("a", 1)
    kv.set("b", 2)
    kv.set("c", 3)
    # Touch "a" so it becomes most-recently-used; "b" is now the LRU.
    assert kv.get("a") == 1
    kv.set("d", 4)  # over capacity -> evicts exactly one key, the LRU

    assert len(kv) == 3
    with pytest.raises(KeyError):
        kv.get("b")  # the LRU key got evicted...
    assert kv.get("a") == 1  # ...and the recently-read key survived
    assert kv.get("c") == 3
    assert kv.get("d") == 4
    kv.close()


def test_crash_recovery(wal_path):
    """The durability demo: state survives an unclean death.

    We simulate a crash by simply abandoning the first instance — no
    close(), no shutdown hook, nothing. That's fair because set() fsyncs
    the WAL *before* returning, so by the time set() has returned, the
    data is on disk regardless of how the process dies afterward.
    """
    kv = MiniKV(wal_path, capacity=10)
    kv.set("user:1", "alice")
    kv.set("user:2", "bob")
    kv.set("user:2", "bobby")  # overwrite must survive as the LATEST value
    kv.set("user:3", "carol")
    kv.delete("user:3")  # deletes must survive too
    del kv  # "crash": the reference just vanishes

    # A brand-new process would do exactly this: point a fresh instance at
    # the same WAL file and let _recover() replay it.
    kv2 = MiniKV(wal_path, capacity=10)
    assert kv2.get("user:1") == "alice"
    assert kv2.get("user:2") == "bobby"
    with pytest.raises(KeyError):
        kv2.get("user:3")
    assert len(kv2) == 2
    kv2.close()


def test_compaction_shrinks_wal(wal_path):
    kv = MiniKV(wal_path, capacity=10)
    # 100 overwrites of one key = 100 WAL records, but only 1 live value.
    for i in range(100):
        kv.set("counter", i)
    size_before = os.path.getsize(wal_path)

    kv.compact()
    size_after = os.path.getsize(wal_path)
    assert size_after < size_before

    # Compaction must preserve state — both live and after recovery.
    assert kv.get("counter") == 99
    del kv  # crash right after compaction
    kv2 = MiniKV(wal_path, capacity=10)
    assert kv2.get("counter") == 99
    assert len(kv2) == 1
    kv2.close()


def test_history_time_travel(wal_path):
    """The WAL doubles as an audit log: history() replays it for one key."""
    kv = MiniKV(wal_path, capacity=10)
    kv.set("config", "v1")
    kv.set("config", "v2")
    kv.delete("config")
    kv.set("config", "v3")
    kv.set("other", "noise")  # must not appear in config's history

    h = kv.history("config")
    assert [(e["op"], e["value"]) for e in h] == [
        ("SET", "v1"),
        ("SET", "v2"),
        ("DELETE", None),
        ("SET", "v3"),
    ]
    # Timestamps are monotonically non-decreasing (same-clock writes).
    ts = [e["ts"] for e in h]
    assert ts == sorted(ts)

    assert kv.history("never-written") == []

    # History survives a crash — it lives in the WAL, not in memory.
    del kv
    kv2 = MiniKV(wal_path, capacity=10)
    assert len(kv2.history("config")) == 4

    # The documented tradeoff: compaction reclaims disk by discarding
    # history — only the live version remains afterward.
    kv2.compact()
    h = kv2.history("config")
    assert [(e["op"], e["value"]) for e in h] == [("SET", "v3")]
    kv2.close()


def test_concurrency_smoke(wal_path):
    """Hammer the store from several threads; the coarse lock should make
    every individual operation atomic: no exceptions, no lost writes."""
    n_threads, n_ops = 8, 50
    kv = MiniKV(wal_path, capacity=n_threads * n_ops + 1)
    errors = []

    def worker(tid):
        try:
            for i in range(n_ops):
                # Each thread owns its keys, so every write must survive —
                # any missing key afterward means a lost update.
                kv.set(f"t{tid}:{i}", i)
                assert kv.get(f"t{tid}:{i}") == i
                # Also contend on one shared key: interleaved set/get on
                # "shared" must never corrupt state or raise. (Atomic
                # read-modify-write like a real counter increment would
                # need a compare-and-swap API — out of scope; the lock
                # makes each single op atomic, not multi-op sequences.)
                kv.set("shared", tid)
                assert kv.get("shared") in range(n_threads)
        except Exception as e:  # surface failures to the main thread
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    # No lost updates: every per-thread key is present with its value.
    for tid in range(n_threads):
        for i in range(n_ops):
            assert kv.get(f"t{tid}:{i}") == i
    assert len(kv) == n_threads * n_ops + 1  # +1 for "shared"
    kv.close()
