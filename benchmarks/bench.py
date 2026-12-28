"""Real-world benchmarks for sqlq on local hardware.

Measures:
1. Enqueue throughput: single-row commits vs batched enqueue_many (WAL vs DELETE).
2. Claim + complete round-trip latency (p50, p95, p99).
3. End-to-end throughput with 1, 2, 4, 8 SyncWorker threads and 2, 4 ProcessWorker processes.
4. WAL vs DELETE journal mode under 4-thread contention.

All temporary SQLite files live inside TemporaryDirectory and are cleaned up on exit.
"""

from __future__ import annotations

import platform
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path

from sqlq import Job, JobQueue, ProcessWorker, SyncWorker, WorkerConfig


def _noop_handler(_job: Job) -> None:
    """Minimal handler to isolate SQLite queue overhead."""


def bench_enqueue(
    n_single: int = 1000, n_batch: int = 5000, *, wal: bool = True
) -> tuple[float, float]:
    """Return (single_jobs_per_sec, batched_jobs_per_sec)."""
    with tempfile.TemporaryDirectory() as tmp:
        db_single = Path(tmp) / "single.db"
        with JobQueue(db_single, wal=wal) as q:
            t0 = time.perf_counter()
            for i in range(n_single):
                q.enqueue({"i": i})
            single_rate = n_single / (time.perf_counter() - t0)

        db_batch = Path(tmp) / "batch.db"
        with JobQueue(db_batch, wal=wal) as q:
            items = [{"i": i} for i in range(n_batch)]
            t0 = time.perf_counter()
            q.enqueue_many(items)
            batch_rate = n_batch / (time.perf_counter() - t0)
    return single_rate, batch_rate


def bench_claim_latency(n_jobs: int = 1000, *, wal: bool = True) -> tuple[float, float, float]:
    """Return (p50_ms, p95_ms, p99_ms) for claim() on a populated queue."""
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "lat.db"
        with JobQueue(db, wal=wal) as q:
            q.enqueue_many([{"i": i} for i in range(n_jobs)])
            samples_ms: list[float] = []
            for _ in range(n_jobs):
                t0 = time.perf_counter()
                job = q.claim(worker_id="bench")
                dt_ms = (time.perf_counter() - t0) * 1000.0
                assert job is not None
                samples_ms.append(dt_ms)
                q.complete(job.id, worker_id="bench")
    samples_ms.sort()
    p50 = statistics.median(samples_ms)
    p95 = samples_ms[int(len(samples_ms) * 0.95)]
    p99 = samples_ms[int(len(samples_ms) * 0.99)]
    return p50, p95, p99


def bench_thread_workers(concurrency: int, n_jobs: int = 1000, *, wal: bool = True) -> float:
    """Return end-to-end jobs/sec for SyncWorker with concurrency threads."""
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "threads.db"
        with JobQueue(db, wal=wal) as q:
            q.enqueue_many([{"i": i} for i in range(n_jobs)])
            worker = SyncWorker(
                q,
                _noop_handler,
                concurrency=concurrency,
                config=WorkerConfig(
                    heartbeat_interval=0.0,
                    poll_interval=0.002,
                    stop_when_empty=True,
                    install_signals=False,
                ),
            )
            t0 = time.perf_counter()
            processed = worker.run()
            elapsed = time.perf_counter() - t0
            assert processed == n_jobs
    return n_jobs / elapsed


def bench_process_workers(concurrency: int, n_jobs: int = 1000, *, wal: bool = True) -> float:
    """Return end-to-end jobs/sec for ProcessWorker (includes spawn startup)."""
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "procs.db"
        with JobQueue(db, wal=wal) as q:
            q.enqueue_many([{"i": i} for i in range(n_jobs)])
        worker = ProcessWorker(
            db,
            _noop_handler,
            concurrency=concurrency,
            wal=wal,
            config=WorkerConfig(
                heartbeat_interval=0.0,
                poll_interval=0.005,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        t0 = time.perf_counter()
        processed = worker.run()
        elapsed = time.perf_counter() - t0
        assert processed == n_jobs
    return n_jobs / elapsed


def main() -> None:
    """Run all benchmarks and print a markdown summary table."""
    header = (
        f"Python {platform.python_version()} | "
        f"SQLite {sqlite3.sqlite_version} | {platform.system()}"
    )
    print(header)
    print()

    single_wal, batch_wal = bench_enqueue(wal=True)
    single_del, batch_del = bench_enqueue(wal=False)
    p50, p95, p99 = bench_claim_latency(wal=True)

    thread_rates: dict[int, float] = {}
    for c in (1, 2, 4, 8):
        thread_rates[c] = bench_thread_workers(c, n_jobs=1000, wal=True)
    thread_4_delete = bench_thread_workers(4, n_jobs=1000, wal=False)

    proc_rates: dict[int, float] = {}
    for c in (2, 4):
        proc_rates[c] = bench_process_workers(c, n_jobs=1000, wal=True)

    print("| Benchmark | Result |")
    print("|---|---:|")
    print(f"| Enqueue (single-row tx, WAL) | {single_wal:,.0f} jobs/sec |")
    print(f"| Enqueue (batched enqueue_many, WAL) | {batch_wal:,.0f} jobs/sec |")
    print(f"| Enqueue (single-row tx, DELETE journal) | {single_del:,.0f} jobs/sec |")
    print(f"| Enqueue (batched enqueue_many, DELETE journal) | {batch_del:,.0f} jobs/sec |")
    print(f"| Claim latency p50 / p95 / p99 (WAL) | {p50:.2f} ms / {p95:.2f} ms / {p99:.2f} ms |")
    for c in (1, 2, 4, 8):
        label = f"{c} thread" if c == 1 else f"{c} threads"
        print(f"| End-to-end SyncWorker ({label}, WAL) | {thread_rates[c]:,.0f} jobs/sec |")
    print(
        f"| End-to-end SyncWorker (4 threads, DELETE journal) | {thread_4_delete:,.0f} jobs/sec |"
    )
    for c in (2, 4):
        print(f"| End-to-end ProcessWorker ({c} processes, WAL) | {proc_rates[c]:,.0f} jobs/sec |")


if __name__ == "__main__":
    main()
