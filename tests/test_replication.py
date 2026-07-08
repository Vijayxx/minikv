import time

import pytest

from minikv.replication import Follower, start_wal_server
from minikv.store import MiniKV


def wait_until(predicate, timeout=5.0):
    """Poll until `predicate()` is true — replication is async, so tests
    must wait for convergence rather than assert instantly."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


def test_replication_and_promotion(tmp_path):
    primary_log = str(tmp_path / "primary.log")
    replica_log = str(tmp_path / "replica.log")

    primary = MiniKV(primary_log, capacity=100)
    primary.set("before", "existed-before-follower-connected")

    server = start_wal_server(primary._wal, port=0)
    port = server.server_address[1]
    follower = Follower(replica_log, "127.0.0.1", port)

    # Historical catch-up: writes from before the follower connected.
    assert wait_until(lambda: len(follower) == 1)
    assert follower.get("before") == "existed-before-follower-connected"

    # Live tailing: new writes, overwrites, and deletes all propagate.
    primary.set("user:1", "alice")
    primary.set("user:1", "alicia")
    primary.set("user:2", "bob")
    primary.delete("user:2")
    assert wait_until(lambda: len(follower) == 2)
    assert follower.get("user:1") == "alicia"
    with pytest.raises(KeyError):
        follower.get("user:2")

    follower.stop()
    server.stop()
    primary.close()

    # Promotion: the replica's file is a byte-for-byte WAL prefix of the
    # primary, so a full MiniKV engine can start straight on top of it.
    promoted = MiniKV(replica_log, capacity=100)
    assert promoted.get("user:1") == "alicia"
    assert promoted.get("before") == "existed-before-follower-connected"
    assert len(promoted) == 2
    promoted.close()


def test_follower_resumes_from_offset(tmp_path):
    """A follower that dies and comes back resumes from its local file
    size instead of re-downloading the whole log."""
    primary_log = str(tmp_path / "primary.log")
    replica_log = str(tmp_path / "replica.log")

    primary = MiniKV(primary_log, capacity=100)
    server = start_wal_server(primary._wal, port=0)
    port = server.server_address[1]

    follower = Follower(replica_log, "127.0.0.1", port)
    primary.set("a", 1)
    assert wait_until(lambda: len(follower) == 1)
    follower.stop()  # follower "crashes"

    primary.set("b", 2)  # written while the follower is down

    follower2 = Follower(replica_log, "127.0.0.1", port)  # resumes
    assert wait_until(lambda: len(follower2) == 2)
    assert follower2.get("a") == 1  # from its own local file (bootstrap)
    assert follower2.get("b") == 2  # caught up over the wire

    follower2.stop()
    server.stop()
    primary.close()
