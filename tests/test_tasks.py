"""Tests for the ParamSpec-typed task registry and handler resolution."""

from __future__ import annotations

from pathlib import Path

import pytest

from sqlq import (
    FakeClock,
    InvalidPayloadError,
    JobQueue,
    JobStatus,
    SyncWorker,
    TaskNotRegisteredError,
    WorkerConfig,
    resolve_handler,
)


def test_typed_task_decorator_and_dispatch(tmp_path: Path) -> None:
    clock = FakeClock(100.0)
    results: list[tuple[int, str]] = []

    with JobQueue(tmp_path / "tasks.db", clock=clock) as q:

        @q.task
        def add(a: int, b: int, *, label: str = "sum") -> int:
            total = a + b
            results.append((total, label))
            return total

        @q.task(name="custom.mul", queue="math", priority=10, max_attempts=2)
        def mul(x: int, y: int) -> int:
            prod = x * y
            results.append((prod, "mul"))
            return prod

        # Direct call preserves return value and signature.
        assert add(2, 3) == 5
        assert mul(3, 4) == 12
        results.clear()

        # Enqueue with defaults and with custom options via curried enqueue_with.
        j1 = add.enqueue(10, 20, label="a")
        j2 = add.enqueue_with(delay=5.0, priority=3)(1, 2, label="b")
        j3 = mul.enqueue(6, 7)

        assert "custom.mul" in q.registry.names()

        # Run worker on default queue before delay expires.
        w_default = SyncWorker(q, config=WorkerConfig(stop_when_empty=True, install_signals=False))
        assert w_default.run() == 1
        assert results == [(30, "a")]

        # Advance clock -> delayed job runs.
        clock.advance(5.0)
        assert w_default.run() == 1
        assert results == [(30, "a"), (3, "b")]

        # Run worker on math queue.
        w_math = SyncWorker(
            q,
            config=WorkerConfig(queue="math", stop_when_empty=True, install_signals=False),
        )
        assert w_math.run() == 1
        assert results[-1] == (42, "mul")

        for jid in (j1, j2, j3):
            job = q.get_job(jid)
            assert job is not None and job.status is JobStatus.DONE


def test_task_registry_errors(tmp_path: Path) -> None:
    with JobQueue(tmp_path / "err.db") as q:
        with pytest.raises(ValueError):
            q.registry.register("", lambda: None)
        with pytest.raises(TaskNotRegisteredError):
            q.registry.get("missing")

        # Job without task name
        j_no_task = q.enqueue({"raw": 1})
        claimed1 = q.claim(worker_id="w")
        assert claimed1 is not None and claimed1.id == j_no_task
        with pytest.raises(TaskNotRegisteredError):
            q.registry.dispatch(claimed1)

        # Job with non-dict payload for registered task
        q.registry.register("t", lambda x: x)
        q.enqueue([1, 2, 3], task="t")
        claimed2 = q.claim(worker_id="w")
        assert claimed2 is not None
        with pytest.raises(InvalidPayloadError):
            q.registry.dispatch(claimed2)

        # Job with malformed args/kwargs
        q.enqueue({"args": "not-a-list", "kwargs": {}}, task="t")
        claimed3 = q.claim(worker_id="w")
        assert claimed3 is not None
        with pytest.raises(InvalidPayloadError):
            q.registry.dispatch(claimed3)


def test_resolve_handler() -> None:
    fn = resolve_handler("tests._mp_handlers:noop_handler")
    assert callable(fn)
    with pytest.raises(ValueError):
        resolve_handler("no_colon")
    with pytest.raises(ValueError):
        resolve_handler(":missing_module")
    with pytest.raises(TypeError):
        resolve_handler("sqlq:__version__")
