# minikv

A durable, replicated key-value store in Python, built in deliberate
stages — each stage is one commit, and each solves the biggest honest
weakness of the stage before it. Writes are recorded in a CRC-checksummed
write-ahead log and fsync'd **before** they are acknowledged, so a crash
(kill -9, power loss) never loses an acknowledged write. Values live on
disk Bitcask-style with only an index in RAM, hot reads come from an LRU
cache backed by a hand-written doubly linked list, and the WAL doubles as
both a time-travel version history and the replication stream for
read-only followers. Built deliberately small: the goal is a system whose
every line I can explain, not a feature list.

## The evolution (one commit per stage)

| Stage | What | Why | Inspired by |
|---|---|---|---|
| 0 | dict + WAL + LRU + FastAPI | correct core: WAL-first ordering, fsync, crash recovery | Redis AOF |
| 1 | CRC32 records, torn-tail repair, group commit, time travel | corruption *detection*, honest durability cost, measured throughput | [mini-lsm](https://github.com/skyzh/mini-lsm), [toydb](https://github.com/erikgrinaker/toydb) |
| 2 | Bitcask pivot: values on disk, keydir in RAM, hint files | data bounded by disk not RAM; eviction stops being data loss | [py-caskdb](https://github.com/avinassh/py-caskdb) / Riak Bitcask |
| 3 | primary→follower replication over the WAL stream | the log already IS a replication stream; followers are promotable | Couchbase DCP, Postgres streaming |

## Layout

```
minikv/wal.py          # WriteAheadLog: CRC'd records, group commit, replay,
                       #   read_at (Bitcask read path), atomic compaction, hints
minikv/lru.py          # LRUTracker: doubly linked list + dict, O(1) everything
minikv/store.py        # MiniKV: keydir + value cache + WAL behind one lock
minikv/replication.py  # WAL byte-streaming server + promotable Follower
minikv/api.py          # FastAPI wrapper
benchmarks/bench.py    # group-commit throughput benchmark
tests/                 # pytest suite incl. crash recovery, corruption,
                       #   torn tails, replication, promotion
```

## Design decisions

**Why write-ahead-log ordering matters.** Every mutation hits the WAL
*first*, memory second, and `set()` doesn't return until the record is
fsync'd. If the process dies between log and memory, replay restores the
write; if it dies before the log append, the caller was never told the
write succeeded. Invert the order and you get the worst failure mode in
storage: a write the client saw succeed that silently disappears.

**Why `fsync`, not just `flush` — and the macOS asterisk.** `flush()` only
moves data into the kernel's page cache; a power cut eats it. `os.fsync()`
pushes to the storage device. But on macOS even fsync only reaches the
drive's *volatile* cache — true power-loss durability needs
`fcntl F_FULLFSYNC` at ~100x the latency (the same knob SQLite exposes;
minikv takes it as a `full_fsync=` option, off by default like SQLite).

**Group commit: measured, not assumed.** `write()` (buffer, under the
store lock) is split from `sync()` (fsync, *outside* the lock) with a
durability watermark, so one fsync covers every record buffered behind it.
Measured on this machine (`python benchmarks/bench.py`, Apple silicon):

```
os.fsync     1 thread:  ~23,000 w/s | 16 threads:  ~29,000 w/s |  1.2x
F_FULLFSYNC  1 thread:     ~240 w/s | 16 threads:   ~3,400 w/s | 14.3x
```

The lesson worth defending: group commit only matters when the sync is
expensive — which is exactly when durability is real. With fake-cheap
fsync there's nothing to amortize.

**Why CRC32 per record.** JSON alone can't distinguish a valid record from
a corrupted one that still parses. The checksum makes disk corruption
detectable instead of silently served. Corollary discovered while building
it: a torn partial line must be *truncated at open*, not skipped at
replay — otherwise the next append glues onto the fragment and an
acknowledged write gets lost inside an unparseable merged line.

**Why Bitcask (values on disk, index in RAM).** The stage-0 design kept
all values in a dict, which made it a cache with a diary: data had to fit
in RAM and LRU eviction *deleted data*. Now memory holds only
`key -> byte offset of the latest record`; a read is one seek into the
log. Data is bounded by disk, eviction only drops a cached copy, and
startup rebuilds just the index — faster still with a **hint file** (an
index snapshot written on close/compaction; recovery seeds from it and
replays only the log tail; if it's missing or stale, full replay loses
nothing).

**Why the WAL is also the version history.** Every acknowledged write is
already an ordered, timestamped record, so `GET /key/{k}/history` and
point-in-time reads (`GET /key/{k}?at=<ts>`) are just filtered replay.
The tradeoff is explicit: `compact()` garbage-collects the log down to
live records, so history reaches back only to the last compaction —
retention and compaction are fundamentally in tension (Redis AOF rewrite
makes the same trade).

**Why replication streams bytes, not operations.** The WAL already *is* a
replication stream — ordered, durable, self-describing. A follower sends
one number (its local file size), the primary streams everything after
that offset, and the same number doubles as the resume token after a
follower restart. Because the replica's file is a byte-for-byte prefix of
the primary's WAL, **promotion is just opening it with `MiniKV()`** — the
test suite proves it. This is the toy version of how Couchbase DCP and
Postgres streaming replication think.

**Why a real linked list instead of `OrderedDict`.** `OrderedDict` would
work — internally it *is* a linked list over a dict. Writing it out makes
the mechanism ownable: dict for O(1) node lookup, doubly linked list for
O(1) move-to-front (four pointer assignments, no traversal), and dummy
head/tail sentinels so insert/unlink never branch on "am I the
first/last/only node?" — exactly where hand-rolled lists usually break.

**Why the lock is coarse-grained.** One `threading.Lock` guards the
in-memory mutations (keydir + cache + LRU must change together
atomically). The expensive part — fsync — was moved *outside* the lock via
group commit, so the lock protects only cheap pointer work. Simple and
correct beats a fine-grained scheme the fsync would bottleneck anyway.

## What I'd add with more time

- **Automatic compaction** triggered by dead-bytes ratio, and coordinated
  with replication (compacting mid-stream currently breaks followers).
- **Range queries** — a sorted index alongside the keydir.
- **Follower reconnect/failover** — the resume token exists; a retry loop
  and a promotion protocol don't yet.
- **Sharding** across primaries (tinykv-style multi-raft is the deep end).

## How to run

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m pytest tests/ -v        # the whole story, in test form
python benchmarks/bench.py        # group-commit numbers on your hardware

MINIKV_WAL_PATH=./minikv.log MINIKV_CAPACITY=1000 uvicorn minikv.api:app
```

Endpoints: `GET/PUT/DELETE /key/{k}` (PUT body `{"value": ...}`),
`GET /key/{k}?at=<unix-ts>` (point-in-time), `GET /key/{k}/history`,
`GET /keys`, `GET /stats`. Interactive UI at `/docs`.

Replication (Python, since it's an embedding API rather than a CLI):

```python
from minikv.store import MiniKV
from minikv.replication import start_wal_server, Follower

primary = MiniKV("primary.log")
server = start_wal_server(primary._wal, port=9999)
follower = Follower("replica.log", "127.0.0.1", 9999)

primary.set("k", "v")           # ...moments later:
follower.get("k")               # -> "v"
promoted = MiniKV("replica.log")  # promotion = just open the replica's log
```

## Crash recovery demo

Prove that a hard kill loses nothing:

```bash
uvicorn minikv.api:app &
curl -X PUT localhost:8000/key/alpha -H 'content-type: application/json' -d '{"value": 1}'
kill -9 %1                       # no shutdown handler runs
uvicorn minikv.api:app &
curl localhost:8000/key/alpha    # -> {"key":"alpha","value":1}
```

The same scenario runs automatically as `test_crash_recovery` in
[tests/test_store.py](tests/test_store.py): write via one store instance,
abandon it without any shutdown, open a second instance on the same WAL
file, and assert everything is still there. Corruption, torn tails, hint
staleness, and replica promotion each get the same treatment in their own
tests.
