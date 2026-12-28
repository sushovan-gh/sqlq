"""Unit tests for JobQueue core operations, leases, retries, dead-lettering, and migrations."""

from __future__ import annotations

import random
import sqlite3
from pathlib import Path

import pytest

from sqlq import (
    SCHEMA_VERSION,
    BackoffPolicy,
    EnqueueSpec,
    FakeClock,
    InvalidPayloadError,
    JobQueue,
    JobStatus,
    SchemaMigrationError,
    SystemClock,
)
from sqlq.schema import run_with_busy_retry


def test_enqueue_claim_complete_lifecycle(tmp_path: Path) -> None:
    clock = FakeClock(1000.0)
    db = tmp_path / "q.db"
    with JobQueue(db, clock=clock) as q:
        assert q.schema_version == SCHEMA_VERSION
        job_id = q.enqueue({"msg": "hello"})
        job = q.get_job(job_id)
        assert job is not None
        assert job.status is JobStatus.QUEUED
        assert job.payload == {"msg": "hello"}
        assert job.attempts == 0
        assert job.created_at == 1000.0

        claimed = q.claim(worker_id="w1", lease_seconds=30.0)
        assert claimed is not None
        assert claimed.id == job_id
        assert claimed.status is JobStatus.RUNNING
        assert claimed.attempts == 1
        assert claimed.worker_id == "w1"
        assert claimed.lease_expires_at == 1030.0

        # Second worker gets nothing while leased.
        assert q.claim(worker_id="w2") is None

        # Complete with wrong worker_id is rejected (fencing).
        assert q.complete(job_id, worker_id="w2") is False
        assert q.complete(job_id, worker_id="w1") is True
        # Double complete returns False.
        assert q.complete(job_id, worker_id="w1") is False

        done = q.get_job(job_id)
        assert done is not None
        assert done.status is JobStatus.DONE
        assert done.worker_id is None
        assert done.lease_expires_at is None
        assert q.get_job(999999) is None

        st = q.stats()
        assert st.done == 1
        assert st.total == 1
        assert q.stats(queue="default").done == 1
        assert q.stats(queue="other").total == 0


def test_priority_and_queue_isolation(tmp_path: Path) -> None:
    clock = FakeClock(1000.0)
    with JobQueue(tmp_path / "prio.db", clock=clock) as q:
        low = q.enqueue("low", priority=1)
        high = q.enqueue("high", priority=10)
        med1 = q.enqueue("med1", priority=5)
        med2 = q.enqueue("med2", priority=5)
        other = q.enqueue("other", queue="billing", priority=100)

        claimed_ids: list[int] = []
        while (job := q.claim(worker_id="w1")) is not None:
            claimed_ids.append(job.id)
            q.complete(job.id, worker_id="w1")
        assert claimed_ids == [high, med1, med2, low]

        billing_job = q.claim(worker_id="w1", queue="billing")
        assert billing_job is not None
        assert billing_job.id == other


def test_delayed_jobs_with_fake_clock(tmp_path: Path) -> None:
    clock = FakeClock(500.0)
    with JobQueue(tmp_path / "delay.db", clock=clock) as q:
        j1 = q.enqueue("later", delay=15.0)
        j2 = q.enqueue("explicit", run_at=525.0)
        assert q.claim(worker_id="w1") is None

        clock.advance(14.9)
        assert q.claim(worker_id="w1") is None

        clock.advance(0.1)
        c1 = q.claim(worker_id="w1")
        assert c1 is not None and c1.id == j1
        assert q.claim(worker_id="w1") is None

        clock.set(525.0)
        c2 = q.claim(worker_id="w1")
        assert c2 is not None and c2.id == j2


def test_retries_exponential_backoff_and_dead_letter(tmp_path: Path) -> None:
    clock = FakeClock(2000.0)
    backoff = BackoffPolicy(base_delay=10.0, factor=2.0, max_delay=100.0, jitter=0.0)
    with JobQueue(tmp_path / "retry.db", clock=clock, backoff=backoff) as q:
        jid = q.enqueue({"x": 1}, max_attempts=3)

        # Attempt 1 fails -> backoff = 10s
        j1 = q.claim(worker_id="w1")
        assert j1 is not None and j1.attempts == 1
        assert q.fail(jid, worker_id="wrong", error="nope") is None
        assert q.fail(jid, worker_id="w1", error="err-1") is JobStatus.FAILED

        snap1 = q.get_job(jid)
        assert snap1 is not None
        assert snap1.status is JobStatus.FAILED
        assert snap1.run_at == 2010.0
        assert snap1.last_error == "err-1"
        assert q.claim(worker_id="w1") is None

        # Attempt 2 fails -> backoff = 20s
        clock.advance(10.0)
        j2 = q.claim(worker_id="w1")
        assert j2 is not None and j2.attempts == 2
        assert q.fail(jid, worker_id="w1", error="err-2") is JobStatus.FAILED
        snap2 = q.get_job(jid)
        assert snap2 is not None and snap2.run_at == 2030.0

        # Attempt 3 fails -> DEAD
        clock.advance(20.0)
        j3 = q.claim(worker_id="w1")
        assert j3 is not None and j3.attempts == 3
        assert q.fail(jid, worker_id="w1", error="err-3") is JobStatus.DEAD

        dead = q.list_dead()
        assert len(dead) == 1
        assert dead[0].id == jid
        assert dead[0].last_error == "err-3"

        # Requeue dead job resets attempts and error
        assert q.requeue_dead(jid) == 1
        requeued = q.get_job(jid)
        assert requeued is not None
        assert requeued.status is JobStatus.QUEUED
        assert requeued.attempts == 0
        assert requeued.last_error is None


def test_dead_requeue_all_and_purge(tmp_path: Path) -> None:
    clock = FakeClock(3000.0)
    with JobQueue(tmp_path / "dead.db", clock=clock) as q:
        j1 = q.enqueue("a", queue="q1", max_attempts=1)
        j2 = q.enqueue("b", queue="q2", max_attempts=1)
        assert q.claim(worker_id="w", queue="q1") is not None
        q.fail(j1, worker_id="w", error="boom1")
        clock.advance(50.0)
        assert q.claim(worker_id="w", queue="q2") is not None
        q.fail(j2, worker_id="w", error="boom2")

        assert len(q.list_dead(queue="q1")) == 1
        assert len(q.list_dead()) == 2

        # Purge only jobs older than 20s removes j1 (age 50s) but keeps j2 (age 0s).
        assert q.purge_dead(older_than_seconds=20.0) == 1
        assert q.get_job(j1) is None
        assert q.get_job(j2) is not None

        # Requeue remaining dead job in q2
        assert q.requeue_dead(queue="q2", reset_attempts=False) == 1
        requeued = q.get_job(j2)
        assert requeued is not None and requeued.attempts == 1

        # Purge with queue filter
        j3 = q.enqueue("c", queue="q1", max_attempts=1)
        assert q.claim(worker_id="w", queue="q1") is not None
        q.fail(j3, worker_id="w", error="boom3")
        assert q.purge_dead(queue="q1") == 1
        with pytest.raises(ValueError):
            q.purge_dead(older_than_seconds=-1.0)


def test_lease_expiry_reclaim_fencing_and_poison_pill(tmp_path: Path) -> None:
    clock = FakeClock(4000.0)
    with JobQueue(tmp_path / "lease.db", clock=clock) as q:
        jid = q.enqueue("work", max_attempts=2)
        c1 = q.claim(worker_id="w1", lease_seconds=10.0)
        assert c1 is not None and c1.attempts == 1

        # Heartbeat extends lease before expiry.
        clock.advance(8.0)
        assert q.heartbeat(jid, worker_id="w1", lease_seconds=10.0) is True
        clock.advance(5.0)  # t=4013, lease expires at 4018
        assert q.claim(worker_id="w2", lease_seconds=10.0) is None

        # Advance past extended lease -> w2 reclaims.
        clock.advance(6.0)  # t=4019
        c2 = q.claim(worker_id="w2", lease_seconds=10.0)
        assert c2 is not None
        assert c2.id == jid
        assert c2.attempts == 2
        assert c2.worker_id == "w2"

        # Stale worker w1 is fenced out from heartbeat/complete/fail/release.
        assert q.heartbeat(jid, worker_id="w1", lease_seconds=10.0) is False
        assert q.complete(jid, worker_id="w1") is False
        assert q.fail(jid, worker_id="w1", error="stale") is None
        assert q.release(jid, worker_id="w1") is False

        # Now w2 ALSO crashes (lease expires at 4029) with attempts == max_attempts == 2.
        clock.advance(11.0)
        assert q.claim(worker_id="w3", lease_seconds=10.0) is None
        poison = q.get_job(jid)
        assert poison is not None
        assert poison.status is JobStatus.DEAD
        assert poison.last_error == "lease expired after max_attempts"


def test_release_returns_job_without_consuming_attempt(tmp_path: Path) -> None:
    clock = FakeClock(5000.0)
    with JobQueue(tmp_path / "rel.db", clock=clock) as q:
        jid = q.enqueue("payload", max_attempts=1)
        c1 = q.claim(worker_id="w1")
        assert c1 is not None and c1.attempts == 1
        assert q.release(jid, worker_id="w1") is True
        snap = q.get_job(jid)
        assert snap is not None
        assert snap.status is JobStatus.QUEUED
        assert snap.attempts == 0
        assert snap.worker_id is None


def test_enqueue_many_and_validation(tmp_path: Path) -> None:
    clock = FakeClock(6000.0)
    with JobQueue(tmp_path / "batch.db", clock=clock) as q:
        assert q.enqueue_many([]) == []
        ids = q.enqueue_many(
            [
                {"n": 1},
                EnqueueSpec(payload={"n": 2}, priority=5, delay=10.0, queue="fast"),
                EnqueueSpec(payload={"n": 3}, run_at=6005.0, max_attempts=5),
            ]
        )
        assert len(ids) == 3
        assert len(q.list_jobs()) == 3
        assert len(q.list_jobs(queue="fast")) == 1

        with pytest.raises(ValueError):
            q.enqueue("x", delay=-1.0)
        with pytest.raises(ValueError):
            q.enqueue("x", max_attempts=0)
        with pytest.raises(ValueError):
            q.enqueue_many(["x"], delay=-1.0)
        with pytest.raises(ValueError):
            q.enqueue_many(["x"], max_attempts=0)
        with pytest.raises(ValueError):
            q.enqueue_many([EnqueueSpec(payload="x", delay=-1.0)])
        with pytest.raises(ValueError):
            q.enqueue_many([EnqueueSpec(payload="x", max_attempts=0)])
        with pytest.raises(InvalidPayloadError):
            q.enqueue(object())  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            q.claim(worker_id="")
        with pytest.raises(ValueError):
            q.claim(worker_id="w", lease_seconds=0.0)
        with pytest.raises(ValueError):
            q.heartbeat(ids[0], worker_id="w", lease_seconds=-5.0)


def test_memory_db_and_closed_queue(tmp_path: Path) -> None:
    q = JobQueue(":memory:", clock=FakeClock(100.0))
    jid = q.enqueue({"mem": True})
    claimed = q.claim(worker_id="m1")
    assert claimed is not None and claimed.id == jid
    q.close()
    q.close()  # idempotent
    with pytest.raises(RuntimeError):
        q.enqueue("after-close")

    # Non-WAL mode works too.
    with JobQueue(tmp_path / "nowal.db", wal=False) as q2:
        assert q2.enqueue("ok") == 1


def test_schema_migration_rejects_future_version(tmp_path: Path) -> None:
    db = tmp_path / "future.db"
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA user_version = 999")
    conn.commit()
    conn.close()
    with pytest.raises(SchemaMigrationError):
        JobQueue(db)


def test_clock_and_backoff_and_busy_retry() -> None:
    assert SystemClock().now() > 0
    fc = FakeClock(10.0)
    with pytest.raises(ValueError):
        fc.advance(-1.0)

    rng = random.Random(42)
    bp = BackoffPolicy(base_delay=2.0, factor=2.0, max_delay=10.0, jitter=0.25)
    d1 = bp.compute(1, rng=rng)
    assert 1.5 <= d1 <= 2.5
    assert BackoffPolicy(base_delay=0.0, jitter=0.5).compute(1) == 0.0
    assert bp.compute(2) >= 0.0

    with pytest.raises(ValueError):
        bp.compute(0)
    with pytest.raises(ValueError):
        BackoffPolicy(base_delay=-1.0)
    with pytest.raises(ValueError):
        BackoffPolicy(factor=0.5)
    with pytest.raises(ValueError):
        BackoffPolicy(max_delay=-1.0)
    with pytest.raises(ValueError):
        BackoffPolicy(jitter=1.5)

    # run_with_busy_retry recovers from transient locked error.
    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise sqlite3.OperationalError("database is locked")
        return "ok"

    assert run_with_busy_retry(flaky, base_sleep=0.0001, max_sleep=0.001) == "ok"
    assert calls == 3

    # Non-lock OperationalError is raised immediately.
    def syntax_err() -> None:
        raise sqlite3.OperationalError("near syntax error")

    with pytest.raises(sqlite3.OperationalError):
        run_with_busy_retry(syntax_err)
