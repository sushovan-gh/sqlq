"""Core data models, backoff policy, and exception hierarchy for sqlq."""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None
type JsonInput = bool | int | float | str | Sequence[JsonInput] | Mapping[str, JsonInput] | None


class SqlqError(Exception):
    """Base exception for all sqlq errors."""


class JobNotFoundError(SqlqError):
    """Raised when an operation targets a job ID that does not exist."""


class TaskNotRegisteredError(SqlqError):
    """Raised when a worker encounters a task name missing from the registry."""


class SchemaMigrationError(SqlqError):
    """Raised when the SQLite database schema version is incompatible with this library."""


class InvalidPayloadError(SqlqError):
    """Raised when a job payload cannot be serialized to or deserialized from JSON."""


class JobStatus(StrEnum):
    """Lifecycle states of a job row in SQLite.

    Keeping FAILED distinct from QUEUED makes it easy to inspect jobs
    waiting on retry backoff separately from freshly enqueued work.
    """

    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    DEAD = "dead"


@dataclass(frozen=True, slots=True)
class Job:
    """Immutable snapshot of a job row claimed from or read out of SQLite."""

    id: int
    queue: str
    task: str | None
    payload: JsonValue
    status: JobStatus
    priority: int
    attempts: int
    max_attempts: int
    run_at: float
    worker_id: str | None
    lease_expires_at: float | None
    last_error: str | None
    created_at: float
    updated_at: float


@dataclass(frozen=True, slots=True)
class EnqueueSpec:
    """Specification for one job in a batched enqueue_many call."""

    payload: JsonInput
    queue: str | None = None
    task: str | None = None
    delay: float = 0.0
    run_at: float | None = None
    priority: int = 0
    max_attempts: int = 3


@dataclass(frozen=True, slots=True)
class QueueStats:
    """Aggregate job counts by status for one queue or the whole database."""

    queued: int = 0
    running: int = 0
    done: int = 0
    failed: int = 0
    dead: int = 0
    queue: str | None = None

    @property
    def total(self) -> int:
        """Total number of jobs across all states."""
        return self.queued + self.running + self.done + self.failed + self.dead


@dataclass(frozen=True, slots=True)
class BackoffPolicy:
    """Exponential retry backoff with proportional jitter.

    Why proportional jitter?
    When a downstream service blips, many jobs fail at the same instant. Without
    jitter they all retry in lockstep (thundering herd). Proportional jitter
    spreads retries uniformly over [delay * (1 - jitter), delay * (1 + jitter)]
    while still allowing jitter=0.0 for exact deterministic tests.
    """

    base_delay: float = 1.0
    factor: float = 2.0
    max_delay: float = 300.0
    jitter: float = 0.25

    def __post_init__(self) -> None:
        if self.base_delay < 0:
            raise ValueError(f"base_delay must be >= 0, got {self.base_delay!r}")
        if self.factor < 1.0:
            raise ValueError(f"factor must be >= 1.0, got {self.factor!r}")
        if self.max_delay < 0:
            raise ValueError(f"max_delay must be >= 0, got {self.max_delay!r}")
        if not 0.0 <= self.jitter <= 1.0:
            raise ValueError(f"jitter must be in [0.0, 1.0], got {self.jitter!r}")

    def compute(self, attempt: int, *, rng: random.Random | None = None) -> float:
        """Return the retry delay in seconds after attempt (1-indexed) failed."""
        if attempt < 1:
            raise ValueError(f"attempt must be >= 1, got {attempt!r}")
        raw = min(self.max_delay, self.base_delay * (self.factor ** (attempt - 1)))
        if self.jitter == 0.0 or raw == 0.0:
            return raw
        gen = rng if rng is not None else random.Random()
        low = raw * (1.0 - self.jitter)
        high = raw * (1.0 + self.jitter)
        return min(self.max_delay, gen.uniform(low, high))
