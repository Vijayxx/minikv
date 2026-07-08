# minikv

A small, durable, in-memory key-value store in Python. Every write is
recorded in a write-ahead log (WAL) and `fsync`'d to disk **before** it is
applied in memory, so a crash — kill -9, power loss, whatever — never loses
an acknowledged write: on restart the store replays the log and comes back
exactly where it left off. Memory is bounded by an LRU policy backed by a
hand-written doubly linked list, and a thin FastAPI layer exposes it over
HTTP. Built deliberately small: the goal is a system whose every line I can
explain, not a feature list.

## Layout

```
minikv/wal.py    # WriteAheadLog: append/fsync, replay, atomic compaction
minikv/lru.py    # LRUTracker: doubly linked list + dict, O(1) everything
minikv/store.py  # MiniKV: dict + WAL + LRU behind one lock
minikv/api.py    # FastAPI wrapper
tests/           # pytest suite incl. the crash-recovery proof
```

## Design decisions

**Why write-ahead-log ordering matters.** Every mutation hits the WAL
*first*, memory second. If the process dies between the two steps, replay
restores the write; if it dies before the WAL append returns, the caller
was never told the write succeeded, so nothing acknowledged is lost. Invert
the order and you get the worst failure mode in storage: a write the client
saw succeed that silently disappears after a crash. The same rule applies
to LRU evictions — an eviction is logged as a `DELETE` in the WAL, because
otherwise replay would resurrect the evicted key from its old `SET` record.

**Why `fsync`, not just `flush`.** `flush()` only moves data from Python's
userspace buffer into the kernel's page cache — after a power loss, the
page cache is gone. `os.fsync()` blocks until the kernel has pushed those
pages to the storage device. That one syscall is the entire durability
guarantee; everything else in the codebase is bookkeeping around it. (It's
also the store's throughput ceiling — one disk round-trip per write — which
is the standard price of per-write durability.)

**Why a real linked list instead of `OrderedDict`.** `OrderedDict` would
work — internally it *is* a linked list over a dict. Writing it out makes
the mechanism ownable: a dict gives O(1) lookup of a key's node, and the
doubly linked list gives O(1) reordering because each node carries its own
prev/next pointers — move-to-front is four pointer assignments, no
traversal. Dummy head/tail sentinels mean every real node always has a
non-None neighbor on both sides, so insert/unlink have zero edge-case
branches ("is this the first/last/only node?") — which is exactly where
hand-rolled linked lists usually break.

**Why the lock is coarse-grained.** One `threading.Lock` around every
operation. Each write must mutate three structures (WAL, dict, LRU list)
atomically as a group; one lock makes that trivially correct with no lock-
ordering hazards. A finer-grained scheme (per-key locks, striping, a
lock-free read path) would add real complexity to speed up a store whose
latency is dominated by `fsync` anyway. Simple and correct beats clever
here; the upgrade path exists if profiling ever demands it.

**Time-travel history for free.** `GET /key/{k}/history` returns every
recorded version of a key — old values, deletes, timestamps. There is no
separate versioning system: the WAL, which exists purely for crash
recovery, is *already* a complete ordered audit trail of every acknowledged
write, so history is just replay filtered to one key. The honest tradeoff:
`compact()` reclaims disk by discarding exactly this history, so history
only reaches back to the last compaction — retention and compaction are
fundamentally in tension (Redis AOF rewrite makes the same trade).

## What I'd add with more time

- **Replication** across nodes (the WAL is a natural replication stream).
- **Range queries** — would require a sorted index alongside the dict.
- **Snapshotting** instead of full-log replay on startup: periodically dump
  the dict, then replay only the WAL suffix after the snapshot.
- **Finer-grained locking** if profiling showed lock contention (it would
  show fsync first).

## How to run

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# run the tests
python -m pytest tests/ -v

# run the API (WAL path and capacity configurable via env)
MINIKV_WAL_PATH=./minikv.log MINIKV_CAPACITY=1000 uvicorn minikv.api:app
```

Endpoints: `GET/PUT/DELETE /key/{k}` (PUT body: `{"value": ...}`),
`GET /key/{k}/history`, `GET /keys`, `GET /stats`.

## Crash recovery demo

Prove that a hard kill loses nothing:

```bash
# 1. start the server
uvicorn minikv.api:app &

# 2. write some data
curl -X PUT localhost:8000/key/alpha -H 'content-type: application/json' -d '{"value": 1}'
curl -X PUT localhost:8000/key/beta  -H 'content-type: application/json' -d '{"value": 2}'

# 3. kill it the ungraceful way — no shutdown handler runs
kill -9 %1

# 4. restart; startup replays minikv.log before serving
uvicorn minikv.api:app &

# 5. the data survived
curl localhost:8000/key/alpha   # -> {"key":"alpha","value":1}
curl localhost:8000/key/beta    # -> {"key":"beta","value":2}
```

The same scenario runs automatically as `test_crash_recovery` in
[tests/test_store.py](tests/test_store.py): write via one store instance,
abandon it without any shutdown, open a second instance on the same WAL
file, and assert everything is still there.
