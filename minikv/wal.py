"""Write-ahead log: the durability layer of minikv.

Every mutation is written here *before* it touches in-memory state. If the
process dies at any point, replaying this file from the top reproduces
exactly the state that was acknowledged to callers.
"""

import json
import os
import time


class WriteAheadLog:
    """Append-only log of operations, one JSON object per line.

    Newline-delimited JSON was chosen over a binary format because:
    - each record is self-describing and human-inspectable (`cat` the file
      to debug), which matters more here than encoding density, and
    - a torn final line (crash mid-write) is trivially detectable: it
      fails to json-parse, and we can safely ignore it because it was
      never acknowledged (fsync hadn't returned yet).
    """

    def __init__(self, path):
        self.path = path
        # Open in append mode once and keep the handle for the life of the
        # store, rather than open/close per write: reopening per append
        # would cost a syscall pair on every SET for no safety benefit —
        # fsync, not close, is what makes data durable.
        self._file = open(self.path, "a", encoding="utf-8")

    def append(self, op, key, value=None):
        """Durably record one operation. Returns only after the record
        is on disk."""
        # The timestamp isn't needed for recovery (line order alone defines
        # replay order) — it exists so the log doubles as an audit trail,
        # which is what makes per-key history queries possible for free.
        record = {"op": op, "key": key, "ts": time.time()}
        if op == "SET":
            record["value"] = value
        self._file.write(json.dumps(record) + "\n")
        # flush() alone only moves bytes from Python's userspace buffer
        # into the kernel's page cache — a power loss there still eats the
        # write. os.fsync() forces the kernel to push the page cache to the
        # physical device and blocks until the device confirms. THIS line
        # is the actual durability guarantee of the whole store; everything
        # else is bookkeeping on top of it.
        self._file.flush()
        os.fsync(self._file.fileno())

    def replay(self):
        """Yield (op, key, value, ts) tuples in the order they were logged.

        A generator so recovery streams the file instead of loading it all
        into memory — the log can be much larger than the live dataset
        when there are many overwrites.
        """
        if not os.path.exists(self.path):
            return
        with open(self.path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    # A torn last line from a crash mid-write. It was never
                    # fsync-acknowledged, so dropping it is correct — the
                    # caller was never told this write succeeded.
                    continue
                # .get("ts") keeps logs written before timestamps existed
                # replayable — format changes must stay backward-readable.
                yield record["op"], record["key"], record.get("value"), record.get("ts")

    def compact(self, snapshot):
        """Rewrite the log as the minimal set of SETs for `snapshot`.

        Over time the log accumulates overwritten values and DELETEs that
        are dead weight — replay cost grows with history, not with live
        data. Compaction resets that: one SET per live key.

        Crash safety: we write the new log to a temp file, fsync it, then
        os.replace() it over the old log. os.replace() is atomic at the
        filesystem level, so at every instant the path points to either
        the complete old log or the complete new one — a crash mid-
        compaction can never leave a half-written log behind.
        """
        tmp_path = self.path + ".compact.tmp"
        with open(tmp_path, "w", encoding="utf-8") as tmp:
            # Compacted records get the compaction time as their ts: the
            # original write times are part of the history compaction
            # deliberately discards, and pretending otherwise would lie.
            now = time.time()
            for key, value in snapshot.items():
                tmp.write(
                    json.dumps({"op": "SET", "key": key, "value": value, "ts": now}) + "\n"
                )
            # fsync the temp file BEFORE the rename: os.replace only makes
            # the name swap atomic, it doesn't guarantee the new file's
            # contents hit disk. Renaming an un-synced file could atomically
            # install an empty/partial log.
            tmp.flush()
            os.fsync(tmp.fileno())
        self._file.close()
        os.replace(tmp_path, self.path)
        # Reopen the append handle on the new file — the old handle still
        # pointed at the replaced (now unlinked) inode.
        self._file = open(self.path, "a", encoding="utf-8")

    def close(self):
        self._file.close()
