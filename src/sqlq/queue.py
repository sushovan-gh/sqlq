"""SQLite-backed durable job queue with atomic claims, leases, retries, and dead-lettering."""

from __future__ import annotations

import json
import random
import sqlite3
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, ParamSpec, Self, TypeVar, cast, overload

from sqlq.clock import Clock, SystemClock
from sqlq.models import (
    BackoffPolicy,
    EnqueueSpec,
    InvalidPayloadError,
    Job,
    JobStatus,
    JsonInput,
    JsonValue,
    QueueStats,
)
from sqlq.schema import apply_migrations, open_connection, run_with_busy_retry
from sqlq.tasks import RegisteredTask, TaskRegistry

P = ParamSpec("P")
R = TypeVar("R")

_JOB_COLUMNS = (
    "id, queue, task, payload, status, priority, attempts, max_attempts, "
    "run_at, worker_id, lease_expires_at, last_error, created_at, updated_at"
)


def _encode_payload(payload: JsonInput) -> str:
    try:
        return json.dumps(payload, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError(f"Payload is not JSON-serializable: {exc}") from exc


def _row_to_job(row: sqlite3.Row) -> Job:
    try:
        payload = cast(JsonValue, json.loads(row["payload"]))
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError(f"Stored payload for job {row['id']} is invalid JSON") from exc
    return Job(
        id=int(row["id"]),
        queue=str(row["queue"]),
        task=None if row["task"] is None else str(row["task"]),
        payload=payload,
        status=JobStatus(str(row["status"])),
        priority=int(row["priority"]),
        attempts=int(row["attempts"]),
        max_attempts=int(row["max_attempts"]),
        run_at=float(row["run_at"]),
        worker_id=None if row["worker_id"] is None else str(row["worker_id"]),
        lease_expires_at=(
            None if row["lease_expires_at"] is None else float(row["lease_expires_at"])
        ),
        last_error=None if row["last_error"] is None else str(row["last_error"]),
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
    )


class JobQueue:
    """Durable, thread-safe, multi-process-safe job queue backed by SQLite.

    Why thread-local connections for file databases?
    Sharing one sqlite3.Connection across threads forces every read and write
    through a single Python lock. Giving each thread its own connection lets
    SQLite WAL serve concurrent readers while serializing writers cleanly via
    BEGIN IMMEDIATE. For :memory: databases, all threads share one locked
    connection so they see the same in-memory tables.
    """

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: Clock | None = None,
        backoff: BackoffPolicy | None = None,
        default_queue: str = "default",
        wal: bool = True,
        busy_timeout_ms: int = 5000,
        rng: random.Random | None = None,
    ) -> None:
        self.db_path = str(db_path)
        self.clock: Clock = clock if clock is not None else SystemClock()
        self.backoff: BackoffPolicy = backoff if backoff is not None else BackoffPolicy()
        self.default_queue = default_queue
        self.wal = wal
        self.busy_timeout_ms = busy_timeout_ms
        self._rng = rng if rng is not None else random.Random()
        self.registry = TaskRegistry()

        self._is_memory = self.db_path == ":memory:" or "mode=memory" in self.db_path
        self._lock = threading.RLock()
        self._local = threading.local()
        self._connections: list[sqlite3.Connection] = []
        self._shared_conn: sqlite3.Connection | None = None
        self._closed = False

        # Open initial connection and apply schema migrations immediately.
        try:
            conn = self._get_conn()
            self.schema_version = apply_migrations(conn)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close all SQLite connections opened by this JobQueue instance."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            for conn in self._connections:
                conn.close()
            self._connections.clear()
            self._shared_conn = None

    def _get_conn(self) -> sqlite3.Connection:
        if self._closed:
            raise RuntimeError("JobQueue is closed.")
        if self._is_memory:
            with self._lock:
                if self._shared_conn is None:
                    conn = open_connection(
                        self.db_path,
                        wal=False,
                        busy_timeout_ms=self.busy_timeout_ms,
                    )
                    self._shared_conn = conn
                    self._connections.append(conn)
                return self._shared_conn
        local_conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if local_conn is None:
            local_conn = open_connection(
                self.db_path,
                wal=self.wal,
                busy_timeout_ms=self.busy_timeout_ms,
            )
            with self._lock:
                self._connections.append(local_conn)
            self._local.conn = local_conn
        return local_conn

    def _run_write(self, fn: Callable[[sqlite3.Connection], R]) -> R:
        """Execute fn inside a BEGIN IMMEDIATE transaction with busy retries."""
        conn = self._get_conn()

        def _attempt() -> R:
            if self._is_memory:
                with self._lock:
                    return self._exec_tx(conn, fn)
            return self._exec_tx(conn, fn)

        return run_with_busy_retry(_attempt)

    @staticmethod
    def _exec_tx(conn: sqlite3.Connection, fn: Callable[[sqlite3.Connection], R]) -> R:
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = fn(conn)
            conn.execute("COMMIT")
            return result
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _run_read(self, fn: Callable[[sqlite3.Connection], R]) -> R:
        conn = self._get_conn()

        def _attempt() -> R:
            if self._is_memory:
                with self._lock:
                    return fn(conn)
            return fn(conn)

        return run_with_busy_retry(_attempt)

    @overload
    def task(self, fn: Callable[P, R]) -> RegisteredTask[P, R]: ...

    @overload
    def task(
        self,
        fn: None = None,
        *,
        name: str | None = None,
        queue: str | None = None,
        priority: int = 0,
        max_attempts: int = 3,
    ) -> Callable[[Callable[P, R]], RegisteredTask[P, R]]: ...

    def task(
        self,
        fn: Callable[P, R] | None = None,
        *,
        name: str | None = None,
        queue: str | None = None,
        priority: int = 0,
        max_attempts: int = 3,
    ) -> RegisteredTask[P, R] | Callable[[Callable[P, R]], RegisteredTask[P, R]]:
        """Register a typed task handler, usable as @queue.task or @queue.task(...)."""

        def _decorator(func: Callable[P, R]) -> RegisteredTask[P, R]:
            task_name = name if name is not None else f"{func.__module__}.{func.__qualname__}"
            self.registry.register(task_name, func)
            return RegisteredTask(
                queue=self,
                name=task_name,
                fn=func,
                default_queue=queue,
                default_priority=priority,
                default_max_attempts=max_attempts,
            )

        if fn is not None:
            return _decorator(fn)
        return _decorator

    def enqueue(
        self,
        payload: JsonInput,
        *,
        queue: str | None = None,
        task: str | None = None,
        delay: float = 0.0,
        run_at: float | None = None,
        priority: int = 0,
        max_attempts: int = 3,
    ) -> int:
        """Persist a new job and return its integer ID."""
        if delay < 0:
            raise ValueError(f"delay must be >= 0, got {delay!r}")
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {max_attempts!r}")
        encoded = _encode_payload(payload)
        target_queue = self.default_queue if queue is None else queue
        now = self.clock.now()
        scheduled = run_at if run_at is not None else now + delay

        def _insert(conn: sqlite3.Connection) -> int:
            cur = conn.execute(
                """
                INSERT INTO jobs (
                    queue, task, payload, status, priority, attempts, max_attempts,
                    run_at, worker_id, lease_expires_at, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 0, ?, ?, NULL, NULL, NULL, ?, ?)
                """,
                (
                    target_queue,
                    task,
                    encoded,
                    JobStatus.QUEUED.value,
                    priority,
                    max_attempts,
                    scheduled,
                    now,
                    now,
                ),
            )
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

        return self._run_write(_insert)

    def enqueue_many(
        self,
        items: Sequence[EnqueueSpec | JsonInput],
        *,
        queue: str | None = None,
        task: str | None = None,
        delay: float = 0.0,
        priority: int = 0,
        max_attempts: int = 3,
    ) -> list[int]:
        """Insert a batch of jobs in a single BEGIN IMMEDIATE transaction.

        Batching amortizes SQLite commit overhead across all items, typically
        delivering an order-of-magnitude higher enqueue rate than single-row commits.
        """
        if not items:
            return []
        if delay < 0:
            raise ValueError(f"delay must be >= 0, got {delay!r}")
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {max_attempts!r}")
        now = self.clock.now()
        rows: list[tuple[Any, ...]] = []
        for item in items:
            if isinstance(item, EnqueueSpec):
                if item.delay < 0:
                    raise ValueError(f"delay must be >= 0, got {item.delay!r}")
                if item.max_attempts < 1:
                    raise ValueError(f"max_attempts must be >= 1, got {item.max_attempts!r}")
                item_queue = item.queue or queue or self.default_queue
                item_task = item.task if item.task is not None else task
                item_run_at = item.run_at if item.run_at is not None else now + item.delay
                rows.append(
                    (
                        item_queue,
                        item_task,
                        _encode_payload(item.payload),
                        JobStatus.QUEUED.value,
                        item.priority,
                        item.max_attempts,
                        item_run_at,
                        now,
                        now,
                    )
                )
            else:
                target_queue = queue or self.default_queue
                rows.append(
                    (
                        target_queue,
                        task,
                        _encode_payload(item),
                        JobStatus.QUEUED.value,
                        priority,
                        max_attempts,
                        now + delay,
                        now,
                        now,
                    )
                )

        def _insert_batch(conn: sqlite3.Connection) -> list[int]:
            ids: list[int] = []
            sql = (
                "INSERT INTO jobs ("
                "queue, task, payload, status, priority, attempts, max_attempts, "
                "run_at, worker_id, lease_expires_at, last_error, created_at, updated_at"
                ") VALUES (?, ?, ?, ?, ?, 0, ?, ?, NULL, NULL, NULL, ?, ?) RETURNING id"
            )
            for params in rows:
                row = conn.execute(sql, params).fetchone()
                assert row is not None
                ids.append(int(row[0]))
            return ids

        return self._run_write(_insert_batch)

    def claim(
        self,
        *,
        worker_id: str,
        queue: str | None = None,
        lease_seconds: float = 30.0,
    ) -> Job | None:
        """Atomically claim the highest-priority runnable job on queue, or return None.

        Runs inside a single BEGIN IMMEDIATE transaction:
        1. Dead-letters any expired-lease running jobs that already exhausted max_attempts
           so poison-pill jobs that crash workers (SIGKILL/OOM) cannot loop forever.
        2. Claims the top eligible job via UPDATE ... RETURNING, ordered by
           priority DESC, run_at ASC, id ASC. Eligible jobs are ready queued/failed
           jobs (run_at <= now) or running jobs whose lease expired with attempts left.
        """
        if not worker_id:
            raise ValueError("worker_id must be non-empty.")
        if lease_seconds <= 0:
            raise ValueError(f"lease_seconds must be > 0, got {lease_seconds!r}")
        target_queue = self.default_queue if queue is None else queue
        now = self.clock.now()
        lease_until = now + lease_seconds

        def _claim(conn: sqlite3.Connection) -> Job | None:
            conn.execute(
                """
                UPDATE jobs
                SET status = 'dead',
                    worker_id = NULL,
                    lease_expires_at = NULL,
                    last_error = COALESCE(last_error, 'lease expired after max_attempts'),
                    updated_at = ?
                WHERE queue = ?
                  AND status = 'running'
                  AND lease_expires_at <= ?
                  AND attempts >= max_attempts
                """,
                (now, target_queue, now),
            )
            row = conn.execute(
                f"""
                UPDATE jobs
                SET status = 'running',
                    attempts = attempts + 1,
                    worker_id = ?,
                    lease_expires_at = ?,
                    updated_at = ?
                WHERE id = (
                    SELECT id
                    FROM jobs
                    WHERE queue = ?
                      AND (
                          (status IN ('queued', 'failed') AND run_at <= ?)
                          OR (
                              status = 'running'
                              AND lease_expires_at <= ?
                              AND attempts < max_attempts
                          )
                      )
                    ORDER BY priority DESC, run_at ASC, id ASC
                    LIMIT 1
                )
                RETURNING {_JOB_COLUMNS}
                """,
                (worker_id, lease_until, now, target_queue, now, now),
            ).fetchone()
            return None if row is None else _row_to_job(row)

        return self._run_write(_claim)

    def complete(self, job_id: int, *, worker_id: str) -> bool:
        """Mark a running job as done if still leased by worker_id (fenced update)."""
        now = self.clock.now()

        def _complete(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'done',
                    worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = ?
                WHERE id = ? AND status = 'running' AND worker_id = ?
                """,
                (now, job_id, worker_id),
            )
            return cur.rowcount == 1

        return self._run_write(_complete)

    def fail(self, job_id: int, *, worker_id: str, error: str) -> JobStatus | None:
        """Record a job failure if still leased by worker_id.

        Schedules a retry with exponential backoff + jitter if attempts < max_attempts,
        otherwise transitions the job to DEAD. Returns the new JobStatus, or None if
        the lease was already lost to another worker.
        """
        now = self.clock.now()

        def _fail(conn: sqlite3.Connection) -> JobStatus | None:
            row = conn.execute(
                """
                SELECT attempts, max_attempts
                FROM jobs
                WHERE id = ? AND status = 'running' AND worker_id = ?
                """,
                (job_id, worker_id),
            ).fetchone()
            if row is None:
                return None
            attempts = int(row["attempts"])
            max_attempts = int(row["max_attempts"])
            if attempts >= max_attempts:
                new_status = JobStatus.DEAD
                next_run_at = now
            else:
                new_status = JobStatus.FAILED
                delay = self.backoff.compute(attempts, rng=self._rng)
                next_run_at = now + delay
            conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    run_at = ?,
                    worker_id = NULL,
                    lease_expires_at = NULL,
                    last_error = ?,
                    updated_at = ?
                WHERE id = ? AND status = 'running' AND worker_id = ?
                """,
                (new_status.value, next_run_at, error, now, job_id, worker_id),
            )
            return new_status

        return self._run_write(_fail)

    def release(self, job_id: int, *, worker_id: str) -> bool:
        """Return an unstarted leased job back to queued without consuming an attempt.

        Used during graceful shutdown when a worker stops right after claiming a job.
        """
        now = self.clock.now()

        def _release(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'queued',
                    attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
                    worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = ?
                WHERE id = ? AND status = 'running' AND worker_id = ?
                """,
                (now, job_id, worker_id),
            )
            return cur.rowcount == 1

        return self._run_write(_release)

    def heartbeat(
        self,
        job_id: int,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> bool:
        """Extend the lease for an in-flight job if still owned by worker_id."""
        if lease_seconds <= 0:
            raise ValueError(f"lease_seconds must be > 0, got {lease_seconds!r}")
        now = self.clock.now()
        new_expiry = now + lease_seconds

        def _beat(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                """
                UPDATE jobs
                SET lease_expires_at = ?, updated_at = ?
                WHERE id = ? AND status = 'running' AND worker_id = ?
                """,
                (new_expiry, now, job_id, worker_id),
            )
            return cur.rowcount == 1

        return self._run_write(_beat)

    def get_job(self, job_id: int) -> Job | None:
        """Fetch a single job by ID, or None if it does not exist."""

        def _get(conn: sqlite3.Connection) -> Job | None:
            row = conn.execute(
                f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            return None if row is None else _row_to_job(row)

        return self._run_read(_get)

    def list_jobs(
        self,
        *,
        queue: str | None = None,
        status: JobStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        """List jobs optionally filtered by queue and/or status."""
        clauses: list[str] = []
        params: list[Any] = []
        if queue is not None:
            clauses.append("queue = ?")
            params.append(queue)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])

        def _list(conn: sqlite3.Connection) -> list[Job]:
            rows = conn.execute(
                f"SELECT {_JOB_COLUMNS} FROM jobs {where} ORDER BY id ASC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
            return [_row_to_job(r) for r in rows]

        return self._run_read(_list)

    def list_dead(
        self,
        *,
        queue: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        """List dead-lettered jobs."""
        return self.list_jobs(queue=queue, status=JobStatus.DEAD, limit=limit, offset=offset)

    def requeue_dead(
        self,
        job_id: int | None = None,
        *,
        queue: str | None = None,
        reset_attempts: bool = True,
    ) -> int:
        """Move one dead job (by ID) or all dead jobs back to queued and return the count."""
        now = self.clock.now()
        attempts_expr = "0" if reset_attempts else "attempts"
        clauses = ["status = 'dead'"]
        params: list[Any] = [now, now]
        if job_id is not None:
            clauses.append("id = ?")
            params.append(job_id)
        if queue is not None:
            clauses.append("queue = ?")
            params.append(queue)
        where = " AND ".join(clauses)

        def _requeue(conn: sqlite3.Connection) -> int:
            cur = conn.execute(
                f"""
                UPDATE jobs
                SET status = 'queued',
                    attempts = {attempts_expr},
                    run_at = ?,
                    worker_id = NULL,
                    lease_expires_at = NULL,
                    last_error = NULL,
                    updated_at = ?
                WHERE {where}
                """,
                params,
            )
            return int(cur.rowcount)

        return self._run_write(_requeue)

    def purge_dead(
        self,
        *,
        queue: str | None = None,
        older_than_seconds: float | None = None,
    ) -> int:
        """Permanently delete dead-lettered jobs and return the number removed."""
        clauses = ["status = 'dead'"]
        params: list[Any] = []
        if queue is not None:
            clauses.append("queue = ?")
            params.append(queue)
        if older_than_seconds is not None:
            if older_than_seconds < 0:
                raise ValueError(f"older_than_seconds must be >= 0, got {older_than_seconds!r}")
            cutoff = self.clock.now() - older_than_seconds
            clauses.append("updated_at <= ?")
            params.append(cutoff)
        where = " AND ".join(clauses)

        def _purge(conn: sqlite3.Connection) -> int:
            cur = conn.execute(f"DELETE FROM jobs WHERE {where}", params)
            return int(cur.rowcount)

        return self._run_write(_purge)

    def stats(self, *, queue: str | None = None) -> QueueStats:
        """Return aggregate job counts by status for one queue or the whole database."""

        def _stats(conn: sqlite3.Connection) -> QueueStats:
            if queue is None:
                rows = conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM jobs WHERE queue = ? GROUP BY status",
                    (queue,),
                ).fetchall()
            counts: dict[str, int] = {str(r["status"]): int(r["cnt"]) for r in rows}
            return QueueStats(
                queued=counts.get(JobStatus.QUEUED.value, 0),
                running=counts.get(JobStatus.RUNNING.value, 0),
                done=counts.get(JobStatus.DONE.value, 0),
                failed=counts.get(JobStatus.FAILED.value, 0),
                dead=counts.get(JobStatus.DEAD.value, 0),
                queue=queue,
            )

        return self._run_read(_stats)
