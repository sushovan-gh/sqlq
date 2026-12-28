"""Example 1: Typed task pipeline with priority, retries, and dead-letter recovery."""

from __future__ import annotations

import tempfile
from pathlib import Path

from sqlq import BackoffPolicy, FakeClock, JobQueue, SyncWorker, WorkerConfig


def main() -> None:
    """Demonstrate @queue.task, retries, dead-lettering, and requeue."""
    clock = FakeClock(1_700_000_000.0)
    attempts_seen: dict[str, int] = {}

    with (
        tempfile.TemporaryDirectory() as tmp,
        JobQueue(
            Path(tmp) / "orders.db",
            clock=clock,
            backoff=BackoffPolicy(base_delay=5.0, factor=2.0, jitter=0.0),
        ) as queue,
    ):

        @queue.task(queue="orders", max_attempts=2)
        def process_order(order_id: str, amount_cents: int, *, fail_times: int = 0) -> None:
            count = attempts_seen.get(order_id, 0) + 1
            attempts_seen[order_id] = count
            if count <= fail_times:
                raise RuntimeError(f"transient payment error on {order_id} (attempt {count})")
            print(f"processed {order_id} (${amount_cents / 100:.2f}) on attempt {count}")

        # Enqueue a normal order, a high-priority VIP order, and a poison order.
        process_order.enqueue("ord-100", 2500, fail_times=1)
        process_order.enqueue_with(priority=10)("ord-vip", 9900)
        process_order.enqueue("ord-bad", 500, fail_times=99)

        worker = SyncWorker(
            queue,
            config=WorkerConfig(
                queue="orders",
                heartbeat_interval=0.0,
                stop_when_empty=True,
                install_signals=False,
            ),
        )

        # Pass 1: VIP runs first, ord-100 and ord-bad fail and enter backoff.
        worker.run()
        print("after pass 1:", queue.stats(queue="orders"))

        # Advance clock past 5s retry delay: ord-100 succeeds, ord-bad moves to dead.
        clock.advance(5.0)
        worker.run()
        print("after pass 2:", queue.stats(queue="orders"))
        print("dead jobs:", [(j.id, j.last_error) for j in queue.list_dead(queue="orders")])

        # Requeue dead jobs after fixing downstream issue.
        requeued = queue.requeue_dead(queue="orders")
        print(f"requeued {requeued} dead job(s)")


if __name__ == "__main__":
    main()
