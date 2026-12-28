# sqlq

[![CI](https://github.com/sushovan-gh/sqlq/actions/workflows/ci.yml/badge.svg)](https://github.com/sushovan-gh/sqlq/actions/workflows/ci.yml)

A lightweight, zero-dependency durable job queue backed by SQLite — with atomic leases, exponential backoff retries, dead-letter management, `ParamSpec`-typed tasks, thread/process/asyncio workers, and a built-in CLI, built on the Python 3.13 standard library.

## Motivation

Many small-to-medium Python services need durable background jobs (sending emails, calling webhooks, generating reports, running ETL steps) without operating a separate Redis or RabbitMQ cluster. Running an external broker adds another service to monitor, back up, secure, and keep in sync with deployments — often for workloads under a few hundred jobs per second.

`sqlq` turns a single local SQLite file (in WAL mode) into a crash-resilient job queue:

- **Zero runtime dependencies**: pure Python 3.13 standard library (`sqlite3`, `asyncio`, `multiprocessing`, `argparse`).
- **Atomic claims**: `BEGIN IMMEDIATE` + `UPDATE ... RETURNING` guarantees two workers never claim the same job.
- **Crash recovery**: visibility leases with background heartbeats automatically reclaim jobs from dead workers (`SIGKILL` / OOM) and dead-letter poison pills once `max_attempts` is exhausted.
- **Deterministic testing**: injectable `Clock` / `FakeClock` lets you test delays, exponential backoff, and lease expiry instantaneously without `time.sleep`.
- **Strict typing**: `py.typed`, `mypy --strict` clean, and `ParamSpec`-preserving `@queue.task` decorators.

## Quick Start

### Producer & Typed Task Registry

```python
from sqlq import JobQueue, SyncWorker, WorkerConfig

with JobQueue("jobs.db") as queue:

    @queue.task(queue="emails", max_attempts=3)
    def send_welcome(user_id: int, email: str) -> None:
        print(f"Sending welcome email to {email} (user {user_id})")

    # Strictly type-checked against send_welcome's signature:
    send_welcome.enqueue(42, "ada@example.com")

    # Override delay, priority, or max_attempts without colliding with task kwargs:
    send_welcome.enqueue_with(delay=60.0, priority=10)(43, "grace@example.com")

    # Raw JSON payloads also work without a task registry:
    queue.enqueue({"event": "invoice.paid", "id": "inv_1"}, queue="billing", priority=5)

    # Drain ready jobs with a threaded worker:
    worker = SyncWorker(
        queue,
        config=WorkerConfig(queue="emails", stop_when_empty=True),
    )
    worker.run()
```

### Thread, Process, and Asyncio Workers

```python
import asyncio
from sqlq import AsyncWorker, Job, JobQueue, ProcessWorker, SyncWorker, WorkerConfig

# 1. Multi-threaded sync worker (I/O-bound sync handlers)
with JobQueue("jobs.db") as queue:
    SyncWorker(queue, my_handler, concurrency=4).run()

# 2. Multi-process worker using spawn (CPU-bound handlers)
ProcessWorker("jobs.db", "myapp.handlers:process_video", concurrency=4).run()


# 3. Asyncio worker (concurrent async I/O; SQLite calls run via asyncio.to_thread)
async def handle_webhook(job: Job) -> None:
    await asyncio.sleep(0.05)


async def run_async() -> None:
    with JobQueue("jobs.db") as queue:
        await AsyncWorker(queue, handle_webhook, concurrency=8).run()
```

### CLI (`python -m sqlq`)

```bash
# Enqueue a job
python -m sqlq --db jobs.db enqueue --queue emails --payload '{"to":"ada@example.com"}' --priority 5

# Inspect queue counts
python -m sqlq --db jobs.db stats --json

# Run a worker (thread or process mode)
python -m sqlq --db jobs.db worker --queue emails --handler myapp.handlers:handle --concurrency 4

# Inspect, requeue, or purge dead-lettered jobs
python -m sqlq --db jobs.db dead list
python -m sqlq --db jobs.db dead requeue --all
python -m sqlq --db jobs.db dead purge --older-than 86400
```

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue()
    queued --> running: claim() [run_at <= now]
    running --> done: complete() [fenced by worker_id]
    running --> queued: release() [graceful shutdown before start]
    running --> failed: fail() [attempts < max_attempts]
    running --> dead: fail() [attempts >= max_attempts]
    failed --> running: claim() [run_at <= now after backoff]
    running --> running: claim() [lease expired & attempts < max_attempts]
    running --> dead: claim() [lease expired & attempts >= max_attempts]
    dead --> queued: requeue_dead()
    dead --> [*]: purge_dead()
```

## Design Decisions & Trade-offs

### At-Least-Once Delivery & Worker Fencing
Like SQS and most durable queues, `sqlq` provides **at-least-once** delivery. In the happy path, every job runs exactly once because `claim()` atomically transitions one row to `running` inside a `BEGIN IMMEDIATE` transaction. If a worker is killed (`SIGKILL`) or stalls longer than its lease without heartbeating, another worker reclaims the job once `lease_expires_at <= now`.

To prevent a slow/stalled worker from overwriting a new owner's progress after losing its lease, `complete()`, `fail()`, `heartbeat()`, and `release()` all fence on `WHERE id = ? AND status = 'running' AND worker_id = ?`. Handlers should still be **idempotent** because a crash can happen after a side effect completes but before `complete()` commits.

### Lease Timeouts, Heartbeats, and Poison Pills
- Short leases (e.g., 10–30s) detect crashed workers quickly.
- Background heartbeats (default `lease_seconds / 3`) extend `lease_expires_at` while a handler is actively running, so long jobs do not get reclaimed prematurely.
- If a poison-pill job crashes workers (OOM/segfault/`SIGKILL`) on every attempt, `claim()` reaps expired-lease rows with `attempts >= max_attempts` directly into `dead` instead of reclaiming them in an infinite crash loop.

### Explicit `BEGIN IMMEDIATE` Transactions & `isolation_level=None`
Python's default `sqlite3` connection mode opens implicit `DEFERRED` transactions. Under concurrency, two workers reading and then upgrading to a write lock trigger an immediate `SQLITE_BUSY` deadlock error without waiting for `busy_timeout`. `sqlq` opens connections with `isolation_level=None` and issues explicit `BEGIN IMMEDIATE` transactions so writers queue cleanly, backed by `PRAGMA busy_timeout` and bounded retry logic for multi-process startup contention.

### WAL Mode vs. Default `DELETE` Journal Mode
File-backed databases default to `PRAGMA journal_mode = WAL` and `PRAGMA synchronous = NORMAL` (crash-safe in WAL mode without an `fsync` per commit). This allows concurrent readers (`stats()`, `list_dead()`) without blocking writers and improves single-row enqueue throughput by ~7x over `DELETE` + `FULL` (see benchmarks below). The trade-off is periodic WAL auto-checkpointing, which shows up in p99 claim latency (~5.5 ms vs. 0.21 ms p50).

### SQLite Single-Writer Limits — When to Outgrow `sqlq`
SQLite permits only **one active writer at a time**. For no-op jobs, adding more worker threads does not increase raw claim/complete throughput beyond ~1,500–1,900 jobs/sec because every thread contends on the same write lock. When jobs perform real I/O or CPU work (tens of milliseconds to minutes per job), the ~0.2 ms claim overhead is negligible and multiple threads/processes can work in parallel until their combined claim/complete rate approaches SQLite's write ceiling (expected behaviour; the benchmarks below only measure the no-op case).

Outgrow `sqlq` in favor of PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED`), Redis/Valkey, or RabbitMQ when you need:
- Multiple worker hosts sharing a queue over a network (never put SQLite WAL on NFS/EFS).
- Sustained write rates above a few thousand short jobs per second.
- Sub-millisecond push delivery without polling.

### Polling Interval vs. Latency
SQLite has no cross-process push notifications, so idle workers sleep for `poll_interval` (default `0.05s`) between empty `claim()` calls. Lowering `poll_interval` reduces idle pickup latency at the cost of more empty read/write checks; raising it reduces idle disk/CPU activity.

### Injectable Wall Clock (Unix Epoch Seconds)
`run_at` and `lease_expires_at` are stored as Unix epoch floats (`time.time()`), not `time.monotonic()`, because monotonic origins differ across OS processes and restarts. Injecting `FakeClock` makes time-dependent tests instantaneous and flake-free.

## Benchmarks

Measured on **8-core Intel Xeon, 15 GB RAM, Linux, Python 3.13.5** (SQLite 3.46.1) by running `uv run python benchmarks/bench.py` (no-op handler to isolate queue overhead):

| Benchmark | Result |
|---|---:|
| Enqueue (single-row tx, WAL) | 18,522 jobs/sec |
| Enqueue (batched `enqueue_many`, WAL) | 87,691 jobs/sec |
| Enqueue (single-row tx, `DELETE` journal) | 2,498 jobs/sec |
| Enqueue (batched `enqueue_many`, `DELETE` journal) | 40,697 jobs/sec |
| Claim latency p50 / p95 / p99 (WAL) | 0.21 ms / 0.33 ms / 5.47 ms |
| End-to-end `SyncWorker` (1 thread, WAL) | 1,910 jobs/sec |
| End-to-end `SyncWorker` (2 threads, WAL) | 1,554 jobs/sec |
| End-to-end `SyncWorker` (4 threads, WAL) | 1,559 jobs/sec |
| End-to-end `SyncWorker` (8 threads, WAL) | 1,769 jobs/sec |
| End-to-end `SyncWorker` (4 threads, `DELETE` journal) | 742 jobs/sec |
| End-to-end `ProcessWorker` (2 processes, WAL) | 1,368 jobs/sec |
| End-to-end `ProcessWorker` (4 processes, WAL) | 1,381 jobs/sec |

*Note:* `ProcessWorker` numbers include `multiprocessing` `spawn` interpreter startup across 1,000 jobs. On a no-op handler, `SyncWorker` throughput stays flat across 1–8 threads because all threads serialize on SQLite's single writer lock; WAL still delivers >2x the throughput of `DELETE` journal mode under 4-thread contention.

## Examples

- `examples/order_pipeline.py`: typed `@queue.task` pipeline with priority ordering, exponential backoff retries, dead-letter inspection, and requeuing.
- `examples/async_webhooks.py`: concurrent `AsyncWorker` dispatching simulated async webhooks with lease heartbeats.

```bash
uv run python examples/order_pipeline.py
uv run python examples/async_webhooks.py
```

## Development

```bash
uv sync --dev
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest --cov
uv run python benchmarks/bench.py
```

## License

MIT — see [LICENSE](LICENSE).

---

Part of [Sushovan Mandal's GitHub portfolio](https://github.com/sushovan-gh/sushovan-gh).
