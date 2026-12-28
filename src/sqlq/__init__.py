"""sqlq: zero-dependency durable job queue backed by SQLite."""

from sqlq.clock import Clock, FakeClock, SystemClock
from sqlq.models import (
    BackoffPolicy,
    EnqueueSpec,
    InvalidPayloadError,
    Job,
    JobNotFoundError,
    JobStatus,
    JsonInput,
    JsonValue,
    QueueStats,
    SchemaMigrationError,
    SqlqError,
    TaskNotRegisteredError,
)
from sqlq.queue import JobQueue
from sqlq.schema import SCHEMA_VERSION
from sqlq.tasks import RegisteredTask, TaskRegistry, resolve_handler
from sqlq.worker import AsyncWorker, ProcessWorker, SyncWorker, WorkerConfig

__version__ = "0.1.0"

__all__ = [
    "SCHEMA_VERSION",
    "AsyncWorker",
    "BackoffPolicy",
    "Clock",
    "EnqueueSpec",
    "FakeClock",
    "InvalidPayloadError",
    "Job",
    "JobNotFoundError",
    "JobQueue",
    "JobStatus",
    "JsonInput",
    "JsonValue",
    "ProcessWorker",
    "QueueStats",
    "RegisteredTask",
    "SchemaMigrationError",
    "SqlqError",
    "SyncWorker",
    "SystemClock",
    "TaskNotRegisteredError",
    "TaskRegistry",
    "WorkerConfig",
    "__version__",
    "resolve_handler",
]
