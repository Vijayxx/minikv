"""Write-ahead log: the durability layer of minikv.

Every mutation is written here *before* it touches in-memory state. If the
process dies at any point, replaying this file from the top reproduces
exactly the state that was acknowledged to callers.

Record format (one per line):

    <crc32 as 8 hex chars> <JSON payload>\\n

The CRC exists because JSON alone cannot distinguish "valid record" from
"record a disk error mangled": a corrupted line can still be parseable
JSON with a wrong value in it. The checksum makes corruption *detectable*
instead of silently served back to clients.
"""

import json
import logging
import os
import threading
import time
import zlib

try:
    import fcntl  # F_FULLFSYNC is macOS-only; see WriteAheadLog.__init__
except ImportError:  # pragma: no cover - windows
    fcntl = None

log = logging.getLogger(__name__)


def encode_record(op, key, value=None):
    """Serialize one operation to its on-disk line (bytes)."""
    # The timestamp isn't needed for recovery (line order alone defines
    # replay order) — it exists so the log doubles as an audit trail,
    # which is what makes history and point-in-time reads possible.
    record = {"op": op, "key": key, "ts": time.time()}
    if op == "SET":
        record["value"] = value
    payload = json.dumps(record).encode("utf-8")
    return b"%08x " % zlib.crc32(payload) + payload + b"\n"


def parse_line(line):
    """Parse one WAL line -> (op, key, value, ts), or None if invalid.

    None covers both corruption (CRC mismatch, bad JSON) and truncation.
    Callers decide policy; this function only judges validity.
    """
    if len(line) < 10 or line[8:9] != b" " or not line.endswith(b"\n"):
        return None
    payload = line[9:-1]
    try:
        if int(line[:8], 16) != zlib.crc32(payload):
            return None
        record = json.loads(payload)
    except ValueError:
        return None
    return record["op"], record["key"], record.get("value"), record.get("ts")


class WriteAheadLog:
    """Append-only log with per-record CRC32 and group-commit fsync."""

    def __init__(self, path, full_fsync=False):
        self.path = path
        # On macOS, os.fsync() only pushes data to the DRIVE's volatile
        # write cache — a power cut can still lose it. fcntl F_FULLFSYNC
        # forces the cache to platter/NAND at ~100x the latency. Same
        # tradeoff knob SQLite exposes; off by default like SQLite, but
        # the benchmark uses it to measure honest durability costs.
        self._full_fsync = bool(full_fsync and fcntl and hasattr(fcntl, "F_FULLFSYNC"))
        self._repair_torn_tail()
        # Binary mode so offsets and sizes are true byte counts (text-mode
        # tell/seek returns opaque cookies, useless for watermark math).
        self._file = open(self.path, "ab")
        # Group-commit bookkeeping: _written counts bytes handed to the
        # file, _synced counts bytes known durable. One fsync advances
        # _synced past MANY writers' records at once — that's the whole
        # trick that makes concurrent writers cheap.
        self._written = os.path.getsize(self.path)
        self._synced = self._written  # pre-existing bytes: nothing pending
        self._buf_lock = threading.Lock()  # guards _file.write + _written
        self._sync_lock = threading.Lock()  # serializes fsync (group commit)

    def _fsync(self, fd):
        if self._full_fsync:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        else:
            os.fsync(fd)

    def _repair_torn_tail(self):
        """Truncate a partial final line left by a crash mid-write.

        This must happen at open, NOT be left to replay-time skipping:
        appending after a partial line would glue the next (acknowledged!)
        record onto the torn fragment, and the CRC check would then throw
        away good data along with the bad. Truncation is safe because a
        torn record was by definition never fsync-acknowledged.
        """
        try:
            size = os.path.getsize(self.path)
        except FileNotFoundError:
            return
        if size == 0:
            return
        # ponytail: reads the whole file to find the last newline; fine at
        # this scale, switch to a backwards block scan for multi-GB logs.
        with open(self.path, "rb") as f:
            data = f.read()
        if not data.endswith(b"\n"):
            os.truncate(self.path, data.rfind(b"\n") + 1)

    def write(self, op, key, value=None):
        """Buffer one record; returns (offset, end) byte positions.

        Deliberately does NOT fsync — durability is sync()'s job. The
        split lets the store release its lock before the slow fsync, so
        concurrent writers can share one disk flush (group commit).
        """
        line = encode_record(op, key, value)
        with self._buf_lock:
            offset = self._written
            self._file.write(line)
            self._written += len(line)
        return offset, self._written

    def sync(self, upto):
        """Block until at least `upto` bytes of the log are durable.

        Group commit: whoever grabs _sync_lock first fsyncs on behalf of
        everyone queued behind them — flush() + fsync() cover ALL bytes
        written so far, not just the leader's. Followers wake up, see the
        watermark already past their record, and return without touching
        the disk. Under N concurrent writers this collapses N fsyncs
        (the expensive syscall) into ~1.
        """
        with self._sync_lock:
            if self._synced >= upto:
                return  # someone else's fsync already covered us
            with self._buf_lock:
                covered = self._written  # everything written before now...
            # flush() moves Python's buffer into the kernel page cache;
            # fsync forces the page cache toward the physical device and
            # blocks until it confirms. THIS is the durability guarantee
            # of the whole store (see _fsync for the macOS caveat).
            self._file.flush()  # ...is included in this flush
            self._fsync(self._file.fileno())
            self._synced = max(self._synced, covered)

    def append(self, op, key, value=None):
        """Convenience: durably write one record (write + sync)."""
        offset, end = self.write(op, key, value)
        self.sync(end)
        return offset

    def flush(self):
        """Push buffered bytes to the OS (no fsync) so readers of the
        file — replay, other handles — see everything written so far."""
        self._file.flush()

    def replay(self):
        """Yield (op, key, value, ts) tuples in logged order.

        A generator so recovery streams the file instead of loading it
        into memory. Invalid records (CRC mismatch) are skipped with a
        warning: the data in them is unrecoverable here — a production
        system would take the node down and re-seed from a replica.
        """
        if not os.path.exists(self.path):
            return
        self.flush()
        with open(self.path, "rb") as f:
            for line in f:
                if not line.endswith(b"\n"):
                    break  # unsynced tail of a live file; never acked
                parsed = parse_line(line)
                if parsed is None:
                    log.warning("skipping corrupt WAL record in %s", self.path)
                    continue
                yield parsed

    def compact(self, snapshot):
        """Rewrite the log as the minimal set of SETs for `snapshot`.

        Crash safety: write a temp file, fsync it, then os.replace() it
        over the old log. The rename is atomic, so at every instant the
        path points to either the complete old log or the complete new
        one. fsync BEFORE the rename matters: os.replace only makes the
        name swap atomic, not the new file's contents durable.
        """
        # Hold _sync_lock for the whole swap so a straggler sync() from a
        # just-finished write can't fsync a file descriptor we're about
        # to close mid-swap.
        with self._sync_lock:
            tmp_path = self.path + ".compact.tmp"
            with open(tmp_path, "wb") as tmp:
                for key, value in snapshot.items():
                    tmp.write(encode_record("SET", key, value))
                tmp.flush()
                self._fsync(tmp.fileno())
            self._file.close()
            os.replace(tmp_path, self.path)
            self._file = open(self.path, "ab")
            with self._buf_lock:
                self._written = os.path.getsize(self.path)
                self._synced = self._written

    def close(self):
        with self._sync_lock:
            self._file.flush()
            self._fsync(self._file.fileno())
            self._file.close()
