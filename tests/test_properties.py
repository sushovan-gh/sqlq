"""Hypothesis property-based and stateful tests for sqlq invariants."""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from sqlq import BackoffPolicy, FakeClock, JobQueue, JobStatus


@given(
    jobs=st.lists(
        st.tuples(
            st.integers(min_value=-20, max_value=20),
            st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
        ),
        min_size=1,
        max_size=30,
    )
)
@settings(max_examples=40, deadline=None)
def test_claim_order_respects_priority_then_run_at_then_id(
    jobs: list[tuple[int, float]],
) -> None:
    """Claiming ready jobs must always follow (-priority, run_at, id) order."""
    clock = FakeClock(1000.0)
    with JobQueue(":memory:", clock=clock) as q:
        expected: list[tuple[int, float, int]] = []
        for prio, delay in jobs:
            jid = q.enqueue({"p": prio}, priority=prio, delay=delay)
            expected.append((-prio, 1000.0 + delay, jid))
        expected.sort()

        clock.advance(200.0)
        claimed_keys: list[tuple[int, float, int]] = []
        while (job := q.claim(worker_id="w")) is not None:
            claimed_keys.append((-job.priority, job.run_at, job.id))
            q.complete(job.id, worker_id="w")

        assert claimed_keys == expected


@given(
    base=st.floats(min_value=0.0, max_value=10.0, allow_nan=False, allow_infinity=False),
    factor=st.floats(min_value=1.0, max_value=4.0, allow_nan=False, allow_infinity=False),
    max_delay=st.floats(min_value=0.0, max_value=500.0, allow_nan=False, allow_infinity=False),
    jitter=st.floats(min_value=0.0, max_value=1.0, allow_nan=False, allow_infinity=False),
    attempt=st.integers(min_value=1, max_value=10),
    seed=st.integers(min_value=0, max_value=10_000),
)
@settings(max_examples=80, deadline=None)
def test_backoff_always_within_bounds(
    base: float,
    factor: float,
    max_delay: float,
    jitter: float,
    attempt: int,
    seed: int,
) -> None:
    policy = BackoffPolicy(base_delay=base, factor=factor, max_delay=max_delay, jitter=jitter)
    val = policy.compute(attempt, rng=random.Random(seed))
    assert 0.0 <= val <= max_delay


class JobLifecycleMachine(RuleBasedStateMachine):
    """Stateful property test checking job lifecycle invariants across arbitrary operations."""

    def __init__(self) -> None:
        super().__init__()
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "state.db"
        self.clock = FakeClock(10_000.0)
        self.queue = JobQueue(
            self.db_path,
            clock=self.clock,
            backoff=BackoffPolicy(base_delay=2.0, factor=2.0, max_delay=20.0, jitter=0.0),
        )
        self.known_ids: set[int] = set()
        self.done_ids: set[int] = set()
        self.active_leases: dict[int, str] = {}

    def teardown(self) -> None:
        self.queue.close()
        self._tmpdir.cleanup()

    @rule(
        priority=st.integers(min_value=-5, max_value=5),
        delay=st.floats(min_value=0.0, max_value=10.0, allow_nan=False, allow_infinity=False),
        max_attempts=st.integers(min_value=1, max_value=3),
    )
    def enqueue_job(self, priority: int, delay: float, max_attempts: int) -> None:
        jid = self.queue.enqueue(
            {"p": priority}, priority=priority, delay=delay, max_attempts=max_attempts
        )
        self.known_ids.add(jid)

    @rule(seconds=st.floats(min_value=0.5, max_value=15.0, allow_nan=False, allow_infinity=False))
    def advance_clock(self, seconds: float) -> None:
        self.clock.advance(seconds)

    @rule(worker=st.sampled_from(["w1", "w2", "w3"]))
    def claim_job(self, worker: str) -> None:
        job = self.queue.claim(worker_id=worker, lease_seconds=5.0)
        if job is not None:
            # A completed job must never be reclaimed.
            assert job.id not in self.done_ids
            assert job.attempts <= job.max_attempts
            self.active_leases[job.id] = worker

    @rule(worker=st.sampled_from(["w1", "w2", "w3"]))
    def complete_any(self, worker: str) -> None:
        for jid, owner in list(self.active_leases.items()):
            if owner == worker:
                ok = self.queue.complete(jid, worker_id=worker)
                if ok:
                    self.done_ids.add(jid)
                    self.active_leases.pop(jid, None)
                return

    @rule(worker=st.sampled_from(["w1", "w2", "w3"]))
    def fail_any(self, worker: str) -> None:
        for jid, owner in list(self.active_leases.items()):
            if owner == worker:
                status = self.queue.fail(jid, worker_id=worker, error="sim-fail")
                if status is not None:
                    assert status in (JobStatus.FAILED, JobStatus.DEAD)
                    self.active_leases.pop(jid, None)
                return

    @rule()
    def requeue_dead_jobs(self) -> None:
        self.queue.requeue_dead()

    @rule()
    def purge_dead_jobs(self) -> None:
        dead_before = {j.id for j in self.queue.list_dead()}
        purged = self.queue.purge_dead()
        assert purged == len(dead_before)
        self.known_ids -= dead_before

    @invariant()
    def verify_queue_invariants(self) -> None:
        st_obj = self.queue.stats()
        assert st_obj.total == len(self.known_ids)
        assert st_obj.done == len(self.done_ids)
        for job in self.queue.list_jobs(limit=500):
            assert job.attempts <= job.max_attempts
            if job.status is JobStatus.DONE:
                assert job.id in self.done_ids
                assert job.worker_id is None


TestJobLifecycleStateMachine = JobLifecycleMachine.TestCase
TestJobLifecycleStateMachine.settings = settings(
    max_examples=25,
    stateful_step_count=20,
    deadline=None,
)
