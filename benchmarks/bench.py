"""Group-commit benchmark: same total writes, 1 thread vs 16 threads.

With one thread every set() pays its own fsync. With 16 threads the WAL's
group commit lets one fsync cover many writers' records, so total
throughput rises even though each individual write still blocks until it
is durable. Run: python benchmarks/bench.py
"""

import tempfile
import threading
import time
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from minikv.store import MiniKV  # noqa: E402

TOTAL_OPS = 480


def bench(n_threads, full_fsync):
    ops = TOTAL_OPS // n_threads
    with tempfile.TemporaryDirectory() as d:
        kv = MiniKV(
            os.path.join(d, "bench.log"),
            capacity=TOTAL_OPS + 1,
            full_fsync=full_fsync,
        )
        barrier = threading.Barrier(n_threads)

        def worker(tid):
            barrier.wait()  # start everyone together
            for i in range(ops):
                kv.set(f"t{tid}:{i}", i)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
        start = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - start
        kv.close()
        return (ops * n_threads) / elapsed


if __name__ == "__main__":
    # Two fsync flavors: plain os.fsync (fast, but on macOS only reaches
    # the drive's volatile cache) and F_FULLFSYNC (true power-loss
    # durability). Group commit only shines when the sync is expensive —
    # which is exactly when durability is real.
    for label, full in (("os.fsync    ", False), ("F_FULLFSYNC ", True)):
        single = bench(1, full)
        grouped = bench(16, full)
        print(
            f"{label} 1 thread: {single:8.0f} w/s | "
            f"16 threads: {grouped:8.0f} w/s | group-commit speedup {grouped / single:4.1f}x"
        )
