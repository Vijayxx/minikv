# minikv

A durable, replicated key-value store built from scratch in Python — a
database engine in miniature. Every write is recorded in a checksummed
write-ahead log and fsync'd to disk **before** it is acknowledged, so a
crash (`kill -9`, power loss) never loses a confirmed write. Values live
on disk Bitcask-style with only an index in RAM, hot reads are served
from an LRU cache, and the same log doubles as a version history and as
the replication stream for read-only followers.

This document is the high-level tour. For the byte-level formats,
algorithms, locking model, and failure analysis, see
**[INTERNALS.md](INTERNALS.md)**.

## Highlights

- **Crash safety, proven not promised** — the test suite kills the store
  without any shutdown, corrupts records on disk, and tears the log
  mid-write, then asserts recovery does the right thing every time.
- **Disk-bounded data, RAM-bounded cache** — memory holds only
  `key → file offset` plus a bounded cache of hot values; eviction drops
  a cached copy, never data.
- **14x durable write throughput via group commit** — concurrent writers
  share one fsync. Measured honestly (macOS `F_FULLFSYNC`, true
  power-loss durability): 238 → 3,400 writes/sec.
- **Time travel** — `GET /key/{k}?at=<ts>` and `GET /key/{k}/history`
  reconstruct any past value from the log, with zero extra bookkeeping
  on the write path.
- **Replication with one-line failover** — followers tail the WAL's byte
  stream with a resume token; a replica's file is a valid WAL, so
  promoting it is just opening it.

## How it evolved

Each stage is one commit and fixes the biggest honest weakness of the
stage before it:

| Stage | What changed | Why |
|---|---|---|
| 0 | dict + WAL + LRU + FastAPI | the correct core: log-first ordering, fsync, replay |
| 1 | CRC32 records, torn-tail repair, group commit, time travel | detect corruption; measure the real cost of durability |
| 2 | Bitcask pivot: values on disk, index in RAM, hint files | data bounded by disk, not RAM; eviction stops being data loss |
| 3 | primary→follower replication over the WAL stream | the log already *is* a replication stream |

Influences: Riak's Bitcask paper (and py-caskdb), Redis AOF, SQLite's
fsync pragmas, mini-lsm's write batching, and Couchbase DCP for the
replication model.

## Layout

```
minikv/wal.py          # the write-ahead log: append, fsync, replay, compact
minikv/store.py        # the engine: keydir + cache + WAL behind one lock
minikv/lru.py          # LRU cache policy: hand-rolled doubly linked list
minikv/replication.py  # WAL streaming server + promotable Follower
minikv/api.py          # thin FastAPI wrapper
benchmarks/bench.py    # group-commit throughput benchmark
tests/                 # crash recovery, corruption, torn tails, replication
```

## Quick start

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m pytest tests/ -v        # the whole design, in test form
python benchmarks/bench.py        # group-commit numbers on your hardware

MINIKV_WAL_PATH=./minikv.log MINIKV_CAPACITY=1000 uvicorn minikv.api:app
```

Endpoints: `GET/PUT/DELETE /key/{k}` (PUT body `{"value": ...}`),
`GET /key/{k}?at=<unix-ts>`, `GET /key/{k}/history`, `GET /keys`,
`GET /stats`. Interactive UI at `/docs`.

## Crash recovery in 20 seconds

```bash
uvicorn minikv.api:app &
curl -X PUT localhost:8000/key/alpha -H 'content-type: application/json' -d '{"value": 1}'
kill -9 %1                        # no shutdown handler runs
uvicorn minikv.api:app &
curl localhost:8000/key/alpha     # -> {"key":"alpha","value":1}
```

## Replication in 10 lines

```python
from minikv.store import MiniKV
from minikv.replication import start_wal_server, Follower

primary = MiniKV("primary.log")
server = start_wal_server(primary._wal, port=9999)
follower = Follower("replica.log", "127.0.0.1", 9999)

primary.set("k", "v")             # ...moments later:
follower.get("k")                 # -> "v"
promoted = MiniKV("replica.log")  # failover = open the replica's log
```

## What I'd add with more time

- Automatic compaction (dead-bytes ratio trigger), coordinated with
  replication — compacting mid-stream currently breaks followers.
- Range queries via a sorted index alongside the keydir.
- Follower reconnect and a real failover protocol.
- Sharding across primaries.
