"""Tests for SyncWorker and AsyncWorker (heartbeats, retries, graceful stop, config)."""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path

import pytest

from sqlq import (
    AsyncWorker,
    BackoffPolicy,
    FakeClock,
    Job,
    JobQueue,
    JobStatus,
    ProcessWorker,
    SyncWorker,
    WorkerConfig,
)


def test_worker_config_validation() -> None:
    cfg = WorkerConfig(lease_seconds=12.0)
    assert cfg.effective_heartbeat_interval() == 4.0
    assert WorkerConfig(heartbeat_interval=0.0).effective_heartbeat_interval() == 0.0

    with pytest.raises(ValueError):
        WorkerConfig(lease_seconds=0.0)
    with pytest.raises(ValueError):
        WorkerConfig(poll_interval=0.0)
    with pytest.raises(ValueError):
        WorkerConfig(heartbeat_interval=-1.0)
    with pytest.raises(ValueError):
        WorkerConfig(max_jobs=0)

    with JobQueue(":memory:") as q:
        with pytest.raises(ValueError):
            SyncWorker(q, concurrency=0)
        with pytest.raises(ValueError):
            AsyncWorker(q, concurrency=0)
        with pytest.raises(ValueError):
            ProcessWorker(":memory:", "tests._mp_handlers:noop_handler", concurrency=0)


def test_sync_worker_run_once_max_jobs_and_errors(tmp_path: Path) -> None:
    clock = FakeClock(1000.0)
    backoff = BackoffPolicy(base_delay=5.0, factor=2.0, jitter=0.0)
    seen: list[int] = []

    def handler(job: Job) -> None:
        seen.append(job.id)
        if job.payload == "bad":
            raise RuntimeError("kaboom")

    with JobQueue(tmp_path / "sw.db", clock=clock, backoff=backoff) as q:
        j1 = q.enqueue("good")
        j2 = q.enqueue("bad", max_attempts=2)
        j3 = q.enqueue("later")

        w = SyncWorker(
            q,
            handler,
            config=WorkerConfig(
                heartbeat_interval=0.0,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        assert w.run_once() is True
        assert seen == [j1]

        # max_jobs=1 processes only j2 (which fails on attempt 1).
        w_one = SyncWorker(
            q,
            handler,
            config=WorkerConfig(
                heartbeat_interval=0.0,
                max_jobs=1,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        assert w_one.run() == 1
        snap2 = q.get_job(j2)
        assert snap2 is not None and snap2.status is JobStatus.FAILED
        assert snap2.last_error is not None and "kaboom" in snap2.last_error

        # Advance past retry delay -> j3 and j2 (2nd failure -> DEAD) both run.
        clock.advance(5.0)
        assert w.run() == 2
        assert w.run_once() is False
        snap3 = q.get_job(j3)
        snap2_dead = q.get_job(j2)
        assert snap3 is not None and snap3.status is JobStatus.DONE
        assert snap2_dead is not None and snap2_dead.status is JobStatus.DEAD


def test_sync_worker_heartbeat_extends_lease(tmp_path: Path) -> None:
    with JobQueue(tmp_path / "hb.db") as q:
        jid = q.enqueue("long-job")
        extended = threading.Event()

        def handler(job: Job) -> None:
            initial = q.get_job(job.id)
            assert initial is not None and initial.lease_expires_at is not None
            first_expiry = initial.lease_expires_at
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                cur = q.get_job(job.id)
                assert cur is not None and cur.lease_expires_at is not None
                if cur.lease_expires_at > first_expiry:
                    # Rival worker cannot steal while heartbeat keeps lease fresh.
                    assert q.claim(worker_id="rival") is None
                    extended.set()
                    return
                time.sleep(0.02)
            raise AssertionError("Heartbeat did not extend lease in time")

        worker = SyncWorker(
            q,
            handler,
            config=WorkerConfig(
                lease_seconds=0.5,
                heartbeat_interval=0.05,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        assert worker.run() == 1
        assert extended.is_set()
        done = q.get_job(jid)
        assert done is not None and done.status is JobStatus.DONE


def test_sync_worker_graceful_stop_finishes_in_flight(tmp_path: Path) -> None:
    with JobQueue(tmp_path / "stop.db") as q:
        j1 = q.enqueue("first")
        j2 = q.enqueue("second")
        started = threading.Event()
        allow_finish = threading.Event()

        def handler(_job: Job) -> None:
            started.set()
            assert allow_finish.wait(timeout=5.0)

        worker = SyncWorker(
            q,
            handler,
            config=WorkerConfig(
                poll_interval=0.01,
                heartbeat_interval=0.0,
                install_signals=False,
            ),
        )
        t = threading.Thread(target=worker.run)
        t.start()
        assert started.wait(timeout=5.0)
        worker.stop()
        allow_finish.set()
        t.join(timeout=5.0)
        assert not t.is_alive()

        s1 = q.get_job(j1)
        s2 = q.get_job(j2)
        assert s1 is not None and s1.status is JobStatus.DONE
        assert s2 is not None and s2.status is JobStatus.QUEUED


def test_async_worker_concurrent_heartbeat_errors_and_stop(tmp_path: Path) -> None:
    async def _run() -> None:
        with JobQueue(tmp_path / "async.db") as q:
            ids = q.enqueue_many([{"i": i} for i in range(12)])
            bad_id = q.enqueue("fail", max_attempts=1)
            seen: list[int] = []

            async def handler(job: Job) -> None:
                if job.payload == "fail":
                    raise ValueError("async-err")
                await asyncio.sleep(0.01)
                seen.append(job.id)

            worker = AsyncWorker(
                q,
                handler,
                concurrency=4,
                config=WorkerConfig(
                    lease_seconds=1.0,
                    heartbeat_interval=0.05,
                    poll_interval=0.01,
                    stop_when_empty=True,
                    install_signals=False,
                ),
            )
            assert await worker.run_once() is True
            processed = await worker.run()
            assert processed == 12
            assert await worker.run_once() is False
            assert sorted(seen) == sorted(ids)
            bad = q.get_job(bad_id)
            assert bad is not None and bad.status is JobStatus.DEAD

            # Test heartbeat extension and graceful stop in AsyncWorker.
            hb_id = q.enqueue("hb")
            rem_id = q.enqueue("remaining")
            started = asyncio.Event()
            extended = asyncio.Event()

            async def hb_handler(job: Job) -> None:
                started.set()
                initial = q.get_job(job.id)
                assert initial is not None and initial.lease_expires_at is not None
                first_expiry = initial.lease_expires_at
                for _ in range(100):
                    cur = q.get_job(job.id)
                    assert cur is not None and cur.lease_expires_at is not None
                    if cur.lease_expires_at > first_expiry:
                        extended.set()
                        return
                    await asyncio.sleep(0.02)
                raise AssertionError("Async heartbeat did not extend lease")

            w2 = AsyncWorker(
                q,
                hb_handler,
                concurrency=1,
                config=WorkerConfig(
                    lease_seconds=0.5,
                    heartbeat_interval=0.04,
                    poll_interval=0.01,
                    install_signals=False,
                ),
            )
            task = asyncio.create_task(w2.run())
            await asyncio.wait_for(started.wait(), timeout=5.0)
            w2.stop()
            count = await asyncio.wait_for(task, timeout=5.0)
            assert count == 1
            assert extended.is_set()
            s_hb = q.get_job(hb_id)
            s_rem = q.get_job(rem_id)
            assert s_hb is not None and s_hb.status is JobStatus.DONE
            assert s_rem is not None and s_rem.status is JobStatus.QUEUED

            # Test max_jobs with sync handler inside AsyncWorker.
            sync_seen: list[int] = []
            w3 = AsyncWorker(
                q,
                lambda j: sync_seen.append(j.id),
                concurrency=1,
                config=WorkerConfig(
                    max_jobs=1,
                    heartbeat_interval=0.0,
                    stop_when_empty=True,
                    install_signals=False,
                ),
            )
            assert await w3.run() == 1
            assert sync_seen == [rem_id]

    asyncio.run(_run())


def test_sync_and_async_worker_signal_install_and_prestop(tmp_path: Path) -> None:
    with JobQueue(tmp_path / "sig.db") as q:
        q.enqueue("one")
        seen: list[int] = []
        # install_signals=True on main thread installs and restores SIGINT/SIGTERM cleanly.
        sw = SyncWorker(
            q,
            lambda j: seen.append(j.id),
            config=WorkerConfig(
                heartbeat_interval=0.0,
                stop_when_empty=True,
                install_signals=True,
            ),
        )
        assert sw.run() == 1
        assert len(seen) == 1

        # AsyncWorker with install_signals=True and stop() called before run().
        async def _check_async() -> None:
            q.enqueue("two")
            aw_pre = AsyncWorker(
                q,
                lambda j: seen.append(j.id),
                config=WorkerConfig(heartbeat_interval=0.0, install_signals=True),
            )
            aw_pre.stop()
            assert await aw_pre.run() == 0

            aw_drain = AsyncWorker(
                q,
                lambda j: seen.append(j.id),
                config=WorkerConfig(
                    heartbeat_interval=0.0,
                    stop_when_empty=True,
                    install_signals=True,
                ),
            )
            assert await aw_drain.run() == 1

        asyncio.run(_check_async())
        assert len(seen) == 2


def test_heartbeat_exits_when_lease_lost(tmp_path: Path) -> None:
    with JobQueue(tmp_path / "lost.db") as q:
        jid = q.enqueue("steal-me")
        done = threading.Event()

        def handler(job: Job) -> None:
            # Simulate lease stolen by completing from outside via direct DB update.
            q.complete(job.id, worker_id=job.worker_id or "")
            # Give heartbeat thread one tick to observe still_owned == False.
            time.sleep(0.08)
            done.set()

        w = SyncWorker(
            q,
            handler,
            config=WorkerConfig(
                lease_seconds=1.0,
                heartbeat_interval=0.02,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        assert w.run() == 1
        assert done.is_set()
        snap = q.get_job(jid)
        assert snap is not None and snap.status is JobStatus.DONE


def test_process_worker_graceful_stop(tmp_path: Path) -> None:
    db = tmp_path / "pstop.db"
    with JobQueue(db) as q:
        q.enqueue("a")
    pw = ProcessWorker(
        db,
        "tests._mp_handlers:noop_handler",
        concurrency=1,
        config=WorkerConfig(
            heartbeat_interval=0.0,
            poll_interval=0.02,
            stop_when_empty=False,
            install_signals=False,
        ),
    )
    t = threading.Thread(target=pw.run)
    t.start()
    # Wait until the job is processed, then request graceful stop.
    deadline = time.monotonic() + 10.0
    with JobQueue(db) as q:
        while time.monotonic() < deadline:
            if q.stats().done == 1:
                break
            time.sleep(0.05)
    pw.stop()
    t.join(timeout=10.0)
    assert not t.is_alive()
    with JobQueue(db) as q:
        assert q.stats().done == 1
