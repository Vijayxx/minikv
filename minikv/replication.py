"""Primary -> follower replication by streaming the WAL.

The insight (same one behind Couchbase DCP, Postgres streaming
replication, Redis PSYNC): a write-ahead log is ALREADY a replication
stream. Every acknowledged mutation is one ordered record in one file —
so replication is "ship the file's bytes as they appear" and a replica
is "whatever replaying those bytes produces." No second protocol, no
per-operation messages; the durability format and the wire format are
the same bytes.

Protocol: on connect the follower sends one line, its current local log
size. The primary seeks there and streams everything after it, forever.
That single number is also the resume token — a reconnecting follower
picks up exactly where it stopped, for free.

ponytail: single follower concerns only — no auth, no reconnect loop,
and compacting the primary mid-stream breaks offset alignment (a real
system would coordinate compaction or stream logical records). Promotion
story: the follower's file IS a valid minikv WAL, so promoting it is
just MiniKV(follower_path).
"""

import logging
import os
import socket
import socketserver
import threading
import time

from .wal import parse_line

log = logging.getLogger(__name__)


def start_wal_server(wal, host="127.0.0.1", port=0):
    """Serve `wal`'s byte stream to followers. Returns the running server
    (its .server_address has the bound port; call .stop() to shut down).
    """

    class _Handler(socketserver.StreamRequestHandler):
        def handle(self):
            offset = int(self.rfile.readline())
            # Independent read handle per follower: each connection tails
            # the file at its own pace without disturbing the store.
            with open(wal.path, "rb") as f:
                f.seek(offset)
                while not self.server.stop_event.is_set():
                    wal.flush()  # expose bytes still in the writer buffer
                    chunk = f.read(65536)
                    if chunk:
                        try:
                            self.wfile.write(chunk)
                        except (BrokenPipeError, ConnectionResetError):
                            return  # follower went away; its offset is its resume token
                    else:
                        # Caught up. Poll instead of a wakeup signal from
                        # the write path: dirt simple, keeps the store
                        # entirely unaware replication exists, and 50ms
                        # replication lag is honest for this scope.
                        time.sleep(0.05)

    server = socketserver.ThreadingTCPServer((host, port), _Handler)
    server.daemon_threads = True
    server.stop_event = threading.Event()

    def stop():
        server.stop_event.set()
        server.shutdown()
        server.server_close()

    server.stop = stop
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class Follower:
    """A read-only replica: connects to a primary, appends the streamed
    WAL bytes to its own local log, and applies each complete record to
    an in-memory dict it serves reads from.

    The local log makes the follower durable AND promotable: it is a
    byte-for-byte prefix of the primary's WAL, so opening it with
    MiniKV() turns this replica into a primary.

    ponytail: the replica keeps values in memory (plain dict) rather than
    running the full keydir+cache engine — it's a demo of replication,
    not a second storage engine. Promotion via MiniKV() gets the real one.
    """

    def __init__(self, wal_path, host, port):
        self.path = wal_path
        self._state = {}
        self._lock = threading.Lock()
        # Bootstrap from any bytes we already replicated in a past life;
        # our file size doubles as the resume offset to request.
        self._size = 0
        if os.path.exists(self.path):
            with open(self.path, "rb") as f:
                for line in f:
                    parsed = parse_line(line)
                    if parsed is None:
                        break  # torn tail from a crashed follower
                    self._size += len(line)
                    self._apply(parsed)
            os.truncate(self.path, self._size)  # drop any torn tail
        self._file = open(self.path, "ab")
        self._sock = socket.create_connection((host, port))
        self._sock.sendall(b"%d\n" % self._size)
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _apply(self, parsed):
        op, key, value, _ts = parsed
        if op == "SET":
            self._state[key] = value
        elif op == "DELETE":
            self._state.pop(key, None)

    def _run(self):
        buf = b""
        while not self._stopped.is_set():
            try:
                chunk = self._sock.recv(65536)
            except OSError:
                break  # socket closed by stop()
            if not chunk:
                break  # primary went away
            # Durability first, exactly like the primary: bytes hit our
            # disk before they're applied to the state we serve reads from.
            self._file.write(chunk)
            self._file.flush()
            os.fsync(self._file.fileno())
            buf += chunk
            # The stream has no message framing — newlines are the frames,
            # so buffer until each record's terminating \n arrives.
            while (nl := buf.find(b"\n")) != -1:
                line, buf = buf[: nl + 1], buf[nl + 1 :]
                parsed = parse_line(line)
                if parsed is None:
                    log.warning("follower skipping corrupt record")
                    continue
                with self._lock:
                    self._apply(parsed)

    def get(self, key):
        with self._lock:
            return self._state[key]

    def keys(self):
        with self._lock:
            return list(self._state)

    def __len__(self):
        with self._lock:
            return len(self._state)

    def stop(self):
        self._stopped.set()
        self._sock.close()
        self._thread.join(timeout=5)
        self._file.close()
