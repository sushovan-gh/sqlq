"""Example 2: Concurrent asyncio webhook dispatcher using AsyncWorker."""

from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from sqlq import AsyncWorker, Job, JobQueue, WorkerConfig


async def main() -> None:
    """Dispatch 10 simulated async webhooks across 4 concurrent asyncio tasks."""
    delivered: list[str] = []

    async def deliver_webhook(job: Job) -> None:
        assert isinstance(job.payload, dict)
        url = str(job.payload["url"])
        await asyncio.sleep(0.02)
        delivered.append(url)

    with (
        tempfile.TemporaryDirectory() as tmp,
        JobQueue(Path(tmp) / "webhooks.db") as queue,
    ):
        queue.enqueue_many(
            [{"url": f"https://example.invalid/hook/{i}"} for i in range(10)],
            queue="webhooks",
        )
        worker = AsyncWorker(
            queue,
            deliver_webhook,
            concurrency=4,
            config=WorkerConfig(
                queue="webhooks",
                lease_seconds=10.0,
                heartbeat_interval=2.0,
                poll_interval=0.01,
                stop_when_empty=True,
                install_signals=False,
            ),
        )
        processed = await worker.run()
        print(f"delivered {processed} webhooks ({len(delivered)} recorded)")


if __name__ == "__main__":
    asyncio.run(main())
