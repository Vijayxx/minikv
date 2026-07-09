# minikv internals

The low-level companion to the [README](README.md): on-disk formats, the
exact write/read/recovery paths, the concurrency model, and what happens
at every crash point. File references are to the current source.

## 1. On-disk formats

### WAL record (one per line)

```
<crc32 as 8 lowercase hex chars> <JSON payload> \n
8de40f5f {"op": "SET", "key": "item:1", "ts": 1783585475.647421, "value": 1}
73a74d9c {"op": "DELETE", "key": "item:2", "ts": 1783585480.11}
```

- **CRC32** (`zlib.crc32` over the payload bytes) makes corruption
  *detectable*. JSON alone can't do this: a mangled line can still parse
  as valid JSON with a wrong value in it. See `parse_line()` in
  [wal.py](minikv/wal.py).
- **`ts`** is not needed for recovery (line order alone defines replay
  order); it exists so the log doubles as an audit trail, which is what
  makes `history()` and `get_at()` free.
- Newline-delimited so the file is `cat`-able and a torn write is
  structurally obvious (no terminating `\n`).

### Hint file (`<wal>.hint`)

```json
{"log_size": 18734, "keydir": {"item:1": 0, "item:2": 71}}
```

A snapshot of the in-memory index and how many log bytes it covers.
Purely an optimization: recovery seeds the keydir from it and replays
only the log tail after `log_size`. If it is missing, stale
(`log_size > actual file size`), or corrupt, recovery falls back to full
replay and loses nothing. Written atomically (temp file + `os.replace`)
on clean close and after compaction.

## 2. The write path, step by step

`MiniKV.set(key, value)` in [store.py](minikv/store.py):

```
1. wal.write("SET", key, value)   # buffer the record, get its offset   [lock held]
2. keydir[key] = offset           # index learns where the value lives  [lock held]
3. cache_put(key, value)          # hot copy in RAM, LRU-evict overflow [lock held]
4. wal.sync(end)                  # fsync — blocks until durable        [lock RELEASED]
5. return                         # caller is only now acknowledged
```

Why this exact order:

- **Log before memory (1 → 2).** If the process dies between them,
  replay restores the write. If memory were updated first, a crash would
  erase a write the system was about to acknowledge — the worst failure
  mode in storage.
- **fsync outside the lock (4).** The lock protects the three in-memory
  structures that must change together. The disk flush is the slow part
  and doesn't need the lock — moving it out enables group commit (§3).
- **Acknowledgment last (5).** `set()` does not return until `sync()`
  does, so no caller ever holds an ack for data that isn't on disk.

Known (documented) anomaly: between steps 3 and 4 a *concurrent reader*
can observe a value that is not yet durable. The writer is never
acknowledged early; only read visibility runs ahead. Redis AOF makes the
same trade.

`delete()` follows the same shape and writes a **tombstone** — replay
needs the DELETE record to know earlier SETs stopped counting.

## 3. Group commit

Problem: with fsync inside the write path, N concurrent writers pay N
fsyncs. But one fsync makes *everything buffered so far* durable — the
syscall is per-file, not per-record.

Mechanism (two counters, two locks, in [wal.py](minikv/wal.py)):

- `_written` — bytes handed to the file (advanced under `_buf_lock`).
- `_synced` — bytes known durable (advanced under `_sync_lock`).
- `write()` appends under `_buf_lock` and returns `(offset, end)`.
- `sync(end)` takes `_sync_lock`; if `_synced >= end` someone else's
  fsync already covered this record — return without touching the disk.
  Otherwise snapshot `covered = _written`, then `flush()` + fsync, then
  `_synced = covered`.

While the leader fsyncs, other writers finish `write()` and queue on
`_sync_lock`; when the leader finishes, most of them find the watermark
already past their record. N fsyncs collapse into ~1.

Measured (Apple silicon, `benchmarks/bench.py`):

| sync flavor | 1 thread | 16 threads | speedup |
|---|---|---|---|
| `os.fsync` | ~23,000 w/s | ~29,000 w/s | 1.2x |
| `F_FULLFSYNC` | ~240 w/s | ~3,400 w/s | **14.3x** |

The two rows are the real lesson: on macOS `os.fsync` only reaches the
drive's *volatile* cache (fast, but a power cut can still lose it);
`fcntl F_FULLFSYNC` forces media at ~100x the latency. Group commit only
matters when the sync is expensive — which is exactly when durability is
real. SQLite exposes the same knob; minikv's is `full_fsync=` (default
off, like SQLite).

## 4. The read path (Bitcask model)

Memory holds `keydir: {key -> byte offset of the latest SET record}` and
a bounded value cache. `get(key)`:

```
keydir lookup  — KeyError here means the key doesn't exist
cache hit      — touch LRU, return                    (no I/O)
cache miss     — wal.read_at(offset): one seek + one line read,
                 CRC-verify, insert into cache (evicting LRU overflow)
```

Consequences: data size is bounded by disk; the index is the only thing
that must fit in RAM (Bitcask's one real requirement); cache eviction
drops a copy, not data, so it needs no WAL record. A live record failing
its CRC in `read_at` raises loudly — that is real data loss, not a
skippable anomaly.

## 5. Recovery

On every construction, before serving anything (`MiniKV._recover`):

```
1. WAL open: repair torn tail — if the file doesn't end in '\n',
   truncate back to the last complete line.
2. Load hint if usable  -> seed keydir, set start offset.
3. replay(start): SET -> keydir[key] = offset; DELETE -> pop.
   CRC-invalid records are skipped with a warning.
4. Cache starts cold: values load lazily on first read.
   Startup cost is O(index), not O(data).
```

Why truncate the torn tail at open instead of skipping it at replay: the
next append would otherwise glue a *new, acknowledged* record onto the
torn fragment, producing one unparseable merged line — the CRC check
would then discard good data along with the bad. Truncation is safe
because a torn record was, by definition, never fsync-acknowledged.

## 6. Compaction

`compact()` garbage-collects the log down to each live key's latest
record, guided by the keydir — it streams raw line bytes from old file
to new (values never pass through Python objects, and original
timestamps/CRCs survive). Crash safety analysis:

| crash point | outcome |
|---|---|
| while writing the temp file | old log untouched; temp is garbage, overwritten next time |
| after temp fsync, before `os.replace` | same — the rename never happened |
| during `os.replace` | atomic at the filesystem level: the path is either the whole old log or the whole new one |
| after replace, before the new hint | hint is stale, `log_size` check invalidates it, full replay |

The temp file is fsync'd **before** the rename because `os.replace` only
makes the *name swap* atomic — renaming an unsynced file could
atomically install an empty log.

Deliberate tradeoff: compaction discards exactly the records that
`history()`/`get_at()` read, so time travel reaches back only to the
last compaction. Retention and compaction are fundamentally in tension
(Redis AOF rewrite makes the same trade).

## 7. The LRU tracker

[lru.py](minikv/lru.py) is a hand-rolled doubly linked list + dict —
deliberately not `OrderedDict` (which is the same idea internally):

- **dict** gives O(1) lookup of any key's node; **the list** gives O(1)
  reordering because each node carries its own prev/next pointers —
  move-to-front is four pointer assignments, no traversal. Neither
  structure alone can do both.
- **Sentinel head/tail nodes** never hold real keys; they exist so every
  real node always has non-None neighbors, which deletes every
  "first/last/only element?" branch from insert and unlink — exactly
  where hand-written linked lists usually grow bugs.
- Head side = most recent; eviction pops `tail.prev`. The tracker only
  *names* the victim; the store owns the data and decides what removal
  means (here: drop the cached copy).

## 8. Replication

Insight (shared with Couchbase DCP, Postgres streaming, Redis PSYNC): a
WAL is already a replication stream — ordered, durable, self-describing.
So [replication.py](minikv/replication.py) ships bytes, not operations:

```
handshake   follower -> primary:  "<local file size>\n"
stream      primary  -> follower: raw WAL bytes from that offset, forever
                                  (poll loop, ~50ms when caught up)
framing     none needed — newlines are the frames; the follower buffers
            until each record's '\n' arrives, then applies it
durability  follower fsyncs received bytes BEFORE applying them,
            same discipline as the primary
resume      the follower's own file size IS the resume token — a
            restarted follower re-sends it and continues
promotion   the replica's file is a byte-for-byte prefix of the
            primary's WAL, so MiniKV("replica.log") turns it into a
            full primary
```

Scope limits (deliberate, tested around): single follower, no auth, no
reconnect loop, and compacting the primary mid-stream breaks offset
alignment — a production system coordinates compaction with replication
or streams logical records.

## 9. Concurrency model

| lock | protects | held during I/O? |
|---|---|---|
| `MiniKV._lock` (coarse) | keydir + cache + LRU as one atomic unit | only cache-miss reads (`read_at`) |
| `WAL._buf_lock` | file buffer + `_written` counter | no |
| `WAL._sync_lock` | fsync + `_synced` watermark; also compaction's file swap | yes — that's the point |
| `WAL._read_lock` | seek+readline pair on the shared read handle | yes (one seek) |

One coarse store lock is deliberate: the three memory structures must
mutate together, a single lock has no ordering hazards, and the
expensive operation (fsync) already lives outside it. Finer-grained
locking would add risk to shave a cost that isn't the bottleneck.

## 10. Failure matrix

| failure | mechanism that handles it | test |
|---|---|---|
| process killed between fsync and memory update | replay restores the write | `test_crash_recovery` |
| process killed mid-record-write | torn tail truncated at open; record was never acked | `test_torn_tail_repaired_on_open` |
| disk flips a byte in a record | CRC mismatch → skipped at replay / raised at read | `test_crc_detects_corruption` |
| crash mid-compaction | `os.replace` atomicity; stale hint invalidated | `test_compaction_shrinks_wal` |
| stale hint after unclean shutdown | hint seeds the index, tail replay corrects it | `test_hint_file_fast_startup` |
| follower crash | resume token = its own file size | `test_follower_resumes_from_offset` |
| primary crash | follower's file is a valid WAL → promote by opening it | `test_replication_and_promotion` |
| power loss with data in the drive cache | `full_fsync=True` (F_FULLFSYNC) | benchmark exercises it |
