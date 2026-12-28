"""Typed task registry and ParamSpec-preserving decorator for sqlq."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from sqlq.models import InvalidPayloadError, Job, JsonValue, TaskNotRegisteredError

if TYPE_CHECKING:
    from sqlq.queue import JobQueue


class RegisteredTask[**P, R]:
    """Wrapper returned by @queue.task that preserves the wrapped function signature.

    Why a separate enqueue_with(...) curried helper instead of adding delay or
    priority keyword parameters to enqueue?
    Python's ParamSpec does not allow mixing extra keyword arguments with
    *args: P.args, **kwargs: P.kwargs without risking name collisions with the
    wrapped function's own parameters. Currying the queue options keeps both call
    sites strictly typed under mypy --strict.
    """

    def __init__(
        self,
        *,
        queue: JobQueue,
        name: str,
        fn: Callable[P, R],
        default_queue: str | None = None,
        default_priority: int = 0,
        default_max_attempts: int = 3,
    ) -> None:
        self._queue = queue
        self.name = name
        self.fn = fn
        self.default_queue = default_queue
        self.default_priority = default_priority
        self.default_max_attempts = default_max_attempts

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        """Invoke the underlying task function directly in-process."""
        return self.fn(*args, **kwargs)

    def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> int:
        """Enqueue a job for this task with its default queue, priority, and retry settings."""
        return self._enqueue_call(
            args=args,
            kwargs=kwargs,
            delay=0.0,
            run_at=None,
            priority=self.default_priority,
            max_attempts=self.default_max_attempts,
            queue=self.default_queue,
        )

    def enqueue_with(
        self,
        *,
        delay: float = 0.0,
        run_at: float | None = None,
        priority: int | None = None,
        max_attempts: int | None = None,
        queue: str | None = None,
    ) -> Callable[P, int]:
        """Return a strictly typed callable that enqueues this task with custom options."""
        resolved_priority = self.default_priority if priority is None else priority
        resolved_max_attempts = self.default_max_attempts if max_attempts is None else max_attempts
        resolved_queue = self.default_queue if queue is None else queue

        def _submit(*args: P.args, **kwargs: P.kwargs) -> int:
            return self._enqueue_call(
                args=args,
                kwargs=kwargs,
                delay=delay,
                run_at=run_at,
                priority=resolved_priority,
                max_attempts=resolved_max_attempts,
                queue=resolved_queue,
            )

        return _submit

    def _enqueue_call(
        self,
        *,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        delay: float,
        run_at: float | None,
        priority: int,
        max_attempts: int,
        queue: str | None,
    ) -> int:
        payload = cast(JsonValue, {"args": list(args), "kwargs": dict(kwargs)})
        return self._queue.enqueue(
            payload,
            queue=queue,
            task=self.name,
            delay=delay,
            run_at=run_at,
            priority=priority,
            max_attempts=max_attempts,
        )


class TaskRegistry:
    """In-memory mapping from task names to Python callables."""

    def __init__(self) -> None:
        self._tasks: dict[str, Callable[..., Any]] = {}

    def register(self, name: str, fn: Callable[..., Any]) -> None:
        """Register a callable under name."""
        if not name:
            raise ValueError("Task name must be a non-empty string.")
        self._tasks[name] = fn

    def get(self, name: str) -> Callable[..., Any]:
        """Look up a task by name or raise TaskNotRegisteredError."""
        try:
            return self._tasks[name]
        except KeyError as exc:
            raise TaskNotRegisteredError(f"Task {name!r} is not registered.") from exc

    def names(self) -> tuple[str, ...]:
        """Return all registered task names in sorted order."""
        return tuple(sorted(self._tasks))

    def dispatch(self, job: Job) -> object:
        """Execute the registered callable for job by unpacking its JSON payload."""
        if job.task is None:
            raise TaskNotRegisteredError(
                f"Job {job.id} has no task name; pass an explicit handler to the worker."
            )
        fn = self.get(job.task)
        if not isinstance(job.payload, dict):
            raise InvalidPayloadError(
                f"Task job {job.id} payload must be a JSON object with args and kwargs."
            )
        raw_args = job.payload.get("args", [])
        raw_kwargs = job.payload.get("kwargs", {})
        if not isinstance(raw_args, list) or not isinstance(raw_kwargs, dict):
            raise InvalidPayloadError(
                f"Task job {job.id} payload must have list args and dict kwargs."
            )
        return fn(*raw_args, **raw_kwargs)


def resolve_handler(spec: str) -> Callable[[Job], Any]:
    """Import a handler callable from a module.path:qualname specification.

    Used by the CLI and ProcessWorker so worker subprocesses can import
    handlers cleanly under multiprocessing spawn start method.
    """
    if ":" not in spec:
        raise ValueError(f"Handler spec must be 'module:callable', got {spec!r}")
    module_name, attr_path = spec.split(":", 1)
    if not module_name or not attr_path:
        raise ValueError(f"Handler spec must be 'module:callable', got {spec!r}")
    obj: Any = importlib.import_module(module_name)
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    if not callable(obj):
        raise TypeError(f"Resolved handler {spec!r} is not callable.")
    return cast(Callable[[Job], Any], obj)
