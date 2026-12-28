"""Tests for the sqlq CLI (python -m sqlq)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from sqlq import JobQueue, JobStatus
from sqlq.cli import main


def test_cli_enqueue_stats_dead_and_worker(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = str(tmp_path / "cli.db")
    marker = str(tmp_path / "marker.txt")

    # Invalid JSON payload returns exit code 2.
    assert main(["--db", db, "enqueue", "--payload", "{bad"]) == 2
    capsys.readouterr()

    # Enqueue two jobs.
    payload = json.dumps({"marker": marker})
    assert main(["--db", db, "enqueue", "--payload", payload, "--priority", "5"]) == 0
    out = capsys.readouterr().out.strip()
    assert out.isdigit()

    # Stats (text and JSON).
    assert main(["--db", db, "stats"]) == 0
    assert "queued=1" in capsys.readouterr().out
    assert main(["--db", db, "stats", "--json"]) == 0
    stats_json = json.loads(capsys.readouterr().out)
    assert stats_json["queued"] == 1

    # Thread worker consumes job.
    assert (
        main(
            [
                "--db",
                db,
                "worker",
                "--handler",
                "tests._mp_handlers:touch_marker_handler",
                "--stop-when-empty",
                "--poll",
                "0.01",
            ]
        )
        == 0
    )
    assert "processed=1" in capsys.readouterr().out
    assert Path(marker).read_text(encoding="utf-8").strip().isdigit()

    # Create a dead job and exercise dead list / requeue / purge.
    with JobQueue(db) as q:
        jid = q.enqueue({"marker": marker}, max_attempts=1)
        assert q.claim(worker_id="w") is not None
        assert q.fail(jid, worker_id="w", error="failed-once") is JobStatus.DEAD

    assert main(["--db", db, "dead", "list"]) == 0
    assert "failed-once" in capsys.readouterr().out
    assert main(["--db", db, "dead", "list", "--json"]) == 0
    dead_rows = json.loads(capsys.readouterr().out)
    assert len(dead_rows) == 1

    # Requeue without --id or --all returns 2.
    assert main(["--db", db, "dead", "requeue"]) == 2
    capsys.readouterr()

    # Requeue by ID.
    assert main(["--db", db, "dead", "requeue", "--id", str(jid)]) == 0
    assert "requeued=1" in capsys.readouterr().out

    # Process worker drains the requeued job.
    assert (
        main(
            [
                "--db",
                db,
                "worker",
                "--mode",
                "process",
                "--concurrency",
                "2",
                "--handler",
                "tests._mp_handlers:touch_marker_handler",
                "--stop-when-empty",
                "--poll",
                "0.01",
            ]
        )
        == 0
    )
    assert "processed=1" in capsys.readouterr().out

    # Dead purge.
    with JobQueue(db) as q:
        jid2 = q.enqueue("x", max_attempts=1)
        assert q.claim(worker_id="w") is not None
        q.fail(jid2, worker_id="w", error="dead-again")
    assert main(["--db", db, "dead", "purge"]) == 0
    assert "purged=1" in capsys.readouterr().out


def test_python_m_sqlq_smoke(tmp_path: Path) -> None:
    db = str(tmp_path / "smoke.db")
    res = subprocess.run(
        [sys.executable, "-m", "sqlq", "--db", db, "enqueue", "--payload", '{"ok":true}'],
        check=True,
        capture_output=True,
        text=True,
    )
    assert res.stdout.strip().isdigit()
