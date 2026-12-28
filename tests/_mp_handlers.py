"""Top-level picklable handlers used by multi-process and CLI tests."""

from __future__ import annotations

import os
import sqlite3
import time
from pathlib import Path

from sqlq.models import Job


def record_pid_handler(job: Job) -> None:
    """Record (job.id, pid) into an external SQLite ledger DB specified in payload."""
    time.sleep(0.01)
    assert isinstance(job.payload, dict)
    ledger_path = str(job.payload["ledger"])
    item = int(str(job.payload["item"]))
    conn = sqlite3.connect(ledger_path, timeout=10.0)
    try:
        conn.execute(
            "INSERT INTO processed (job_id, item, pid) VALUES (?, ?, ?)",
            (job.id, item, os.getpid()),
        )
        conn.commit()
    finally:
        conn.close()


def touch_marker_handler(job: Job) -> None:
    """Append job ID to a marker file specified in payload."""
    assert isinstance(job.payload, dict)
    marker = Path(str(job.payload["marker"]))
    with marker.open("a", encoding="utf-8") as fh:
        fh.write(f"{job.id}\n")


def noop_handler(_job: Job) -> None:
    """No-op handler for CLI smoke tests."""
