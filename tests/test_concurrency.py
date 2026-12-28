"""Concurrency, multi-process, SIGKILL lease-reclaim, and SIGTERM shutdown tests."""

from __future__ import annotations

import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

from sqlq import Job, JobQueue, JobStatus, ProcessWorker, SyncWorker, WorkerConfig


def test_multi_thread_exactly_once_happy_path(tmp_path: Path) -> None:
    """8 worker threads hammering 200 jobs must process every job exactly once."""
    db = tmp_path / "threads.db"
    n_jobs = 200
    lock = threading.Lock()
    processed: list[int] = []

    def handler(job: Job) -> None:
        with lock:
            processed.append(job.id)

    with JobQueue(db) as q:
        expected_ids = q.enqueue_many([{"i": i} for i in range(n_jobs)])
        worker = SyncWorker(
            q,
            handler,
            concurrency=8,
            config=WorkerConfig(
                heartbeat_interval=0.0,
                poll_interval=0.005,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        count = worker.run()
        assert count == n_jobs
        assert len(processed) == n_jobs
        assert sorted(processed) == sorted(expected_ids)
        assert q.stats().done == n_jobs


def test_multi_process_exactly_once_happy_path(tmp_path: Path) -> None:
    """4 OS worker processes hammering 80 jobs must process every job exactly once."""
    db = tmp_path / "procs.db"
    ledger = tmp_path / "ledger.db"
    conn = sqlite3.connect(ledger)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("CREATE TABLE processed (job_id INTEGER, item INTEGER, pid INTEGER)")
    conn.commit()
    conn.close()

    n_jobs = 80
    with JobQueue(db) as q:
        expected_ids = q.enqueue_many([{"ledger": str(ledger), "item": i} for i in range(n_jobs)])

    pw = ProcessWorker(
        db,
        "tests._mp_handlers:record_pid_handler",
        concurrency=4,
        config=WorkerConfig(
            heartbeat_interval=0.0,
            poll_interval=0.01,
            stop_when_empty=True,
            install_signals=False,
        ),
    )
    total = pw.run()
    assert total == n_jobs

    conn = sqlite3.connect(ledger)
    rows = conn.execute("SELECT job_id, item, pid FROM processed").fetchall()
    conn.close()

    seen_ids = [int(r[0]) for r in rows]
    seen_pids = {int(r[2]) for r in rows}
    assert len(seen_ids) == n_jobs
    assert sorted(seen_ids) == sorted(expected_ids)
    # Which processes win the claims is up to the OS scheduler (spawn startup
    # time varies a lot on CI runners), so only exactly-once delivery is asserted.
    assert len(seen_pids) >= 1

    with JobQueue(db) as q:
        assert q.stats().done == n_jobs


def test_sigkill_mid_job_lease_expires_and_reclaimed(tmp_path: Path) -> None:
    """Kill a worker process with SIGKILL mid-job; assert another worker reclaims & finishes it."""
    db = tmp_path / "crash.db"
    with JobQueue(db) as q:
        jid = q.enqueue({"task": "survive-crash"}, max_attempts=3)

    crash_script = (
        "import sys, time; "
        "from sqlq import JobQueue; "
        f"q = JobQueue({str(db)!r}); "
        "job = q.claim(worker_id='doomed-worker', lease_seconds=0.35); "
        "assert job is not None; "
        "print('CLAIMED', flush=True); "
        "time.sleep(60)"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", crash_script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline().strip()
        assert line == "CLAIMED"
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5.0)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)

    # Job is still marked running by the dead worker immediately after SIGKILL.
    with JobQueue(db) as q:
        mid = q.get_job(jid)
        assert mid is not None
        assert mid.status is JobStatus.RUNNING
        assert mid.worker_id == "doomed-worker"
        assert mid.attempts == 1

        # Wait generously past the 0.35s lease so the healthy worker reclaims it.
        time.sleep(0.5)
        completed: list[int] = []
        healthy = SyncWorker(
            q,
            lambda job: completed.append(job.id),
            config=WorkerConfig(
                heartbeat_interval=0.0,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        assert healthy.run() == 1
        assert completed == [jid]

        final = q.get_job(jid)
        assert final is not None
        assert final.status is JobStatus.DONE
        assert final.attempts == 2


def test_sigterm_graceful_shutdown_subprocess(tmp_path: Path) -> None:
    """SIGTERM tells SyncWorker to finish its in-flight job and exit cleanly without taking more."""
    db = tmp_path / "sigterm.db"
    with JobQueue(db) as q:
        j1 = q.enqueue("in-flight")
        j2 = q.enqueue("left-queued")

    worker_script = (
        "import time\n"
        "from sqlq import JobQueue, SyncWorker, WorkerConfig\n"
        f"q = JobQueue({str(db)!r})\n"
        "def h(job):\n"
        "    print('STARTED', flush=True)\n"
        "    time.sleep(0.25)\n"
        "w = SyncWorker(q, h, config=WorkerConfig(heartbeat_interval=0.0, poll_interval=0.01))\n"
        "w.run()\n"
        "q.close()\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", worker_script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline().strip()
        assert line == "STARTED"
        os.kill(proc.pid, signal.SIGTERM)
        rc = proc.wait(timeout=10.0)
        assert rc == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)

    with JobQueue(db) as q:
        s1 = q.get_job(j1)
        s2 = q.get_job(j2)
        assert s1 is not None and s1.status is JobStatus.DONE
        assert s2 is not None and s2.status is JobStatus.QUEUED
