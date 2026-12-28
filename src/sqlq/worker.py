"""Sync (threaded), multi-process, and asyncio workers with heartbeats and graceful shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import multiprocessing
import os
import signal
import socket
import threading
import traceback
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from multiprocessing.queues import Queue as MpQueue
from pathlib import Path
from types import FrameType
from typing import Any

from sqlq.models import Job
from sqlq.queue import JobQueue
from sqlq.tasks import resolve_handler

SyncHandler = Callable[[Job], Any]
AsyncOrSyncHandler = Callable[[Job], Any | Awaitable[Any]]


def _default_worker_prefix() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


def _format_error(exc: BaseException) -> str:
    tb = "".join(traceback.format_exception_only(type(exc), exc)).strip()
    return tb[:2000]


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    """Tuning knobs shared by SyncWorker, ProcessWorker, and AsyncWorker."""

    queue: str = "default"
    lease_seconds: float = 30.0
    heartbeat_interval: float | None = None
    poll_interval: float = 0.05
    max_jobs: int | None = None
    stop_when_empty: bool = False
    install_signals: bool = True
    worker_prefix: str | None = None

    def __post_init__(self) -> None:
        if self.lease_seconds <= 0:
            raise ValueError(f"lease_seconds must be > 0, got {self.lease_seconds!r}")
        if self.poll_interval <= 0:
            raise ValueError(f"poll_interval must be > 0, got {self.poll_interval!r}")
        if self.heartbeat_interval is not None and self.heartbeat_interval < 0:
            raise ValueError(f"heartbeat_interval must be >= 0, got {self.heartbeat_interval!r}")
        if self.max_jobs is not None and self.max_jobs < 1:
            raise ValueError(f"max_jobs must be >= 1, got {self.max_jobs!r}")

    def effective_heartbeat_interval(self) -> float:
        """Return heartbeat interval in seconds (0.0 disables heartbeats)."""
        if self.heartbeat_interval is not None:
            return self.heartbeat_interval
        return self.lease_seconds / 3.0


class SyncWorker:
    """Thread-based synchronous worker with lease heartbeats and graceful shutdown.

    Why keep a heartbeat thread per active job?
    A short lease timeout (e.g. 10-30s) ensures crashed workers are detected
    quickly, while heartbeats let legitimately long jobs run well past a single
    lease window without being reclaimed by another worker.
    """

    def __init__(
        self,
        queue: JobQueue,
        handler: SyncHandler | None = None,
        *,
        concurrency: int = 1,
        config: WorkerConfig | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError(f"concurrency must be >= 1, got {concurrency!r}")
        self.queue = queue
        self.handler: SyncHandler = handler if handler is not None else self.queue.registry.dispatch
        self.concurrency = concurrency
        self.config = config if config is not None else WorkerConfig()
        self._stop_event = threading.Event()
        self._count_lock = threading.Lock()
        self._processed = 0

    def stop(self) -> None:
        """Signal the worker to stop after finishing any in-flight jobs."""
        self._stop_event.set()

    def _reserve_slot(self) -> bool:
        if self.config.max_jobs is None:
            return True
        with self._count_lock:
            if self._processed >= self.config.max_jobs:
                return False
            self._processed += 1
            return True

    def _refund_slot(self) -> None:
        if self.config.max_jobs is None:
            return
        with self._count_lock:
            self._processed -= 1

    def _record_done(self) -> None:
        if self.config.max_jobs is not None:
            return
        with self._count_lock:
            self._processed += 1

    def _execute_job(self, job: Job, worker_id: str) -> None:
        hb_interval = self.config.effective_heartbeat_interval()
        done_event = threading.Event()
        hb_thread: threading.Thread | None = None

        if hb_interval > 0:

            def _heartbeat_loop() -> None:
                while not done_event.wait(hb_interval):
                    still_owned = self.queue.heartbeat(
                        job.id,
                        worker_id=worker_id,
                        lease_seconds=self.config.lease_seconds,
                    )
                    if not still_owned:
                        return

            hb_thread = threading.Thread(
                target=_heartbeat_loop,
                name=f"sqlq-hb-{job.id}",
                daemon=True,
            )
            hb_thread.start()

        try:
            self.handler(job)
        except Exception as exc:
            self.queue.fail(job.id, worker_id=worker_id, error=_format_error(exc))
        else:
            self.queue.complete(job.id, worker_id=worker_id)
        finally:
            done_event.set()
            if hb_thread is not None:
                hb_thread.join()

    def run_once(self, *, worker_id: str | None = None) -> bool:
        """Claim and process at most one job. Returns True if a job was handled."""
        prefix = self.config.worker_prefix or _default_worker_prefix()
        wid = worker_id or f"{prefix}-once"
        job = self.queue.claim(
            worker_id=wid,
            queue=self.config.queue,
            lease_seconds=self.config.lease_seconds,
        )
        if job is None:
            return False
        self._execute_job(job, wid)
        return True

    def _worker_loop(self, worker_id: str) -> None:
        while not self._stop_event.is_set():
            if not self._reserve_slot():
                return
            job = self.queue.claim(
                worker_id=worker_id,
                queue=self.config.queue,
                lease_seconds=self.config.lease_seconds,
            )
            if job is None:
                self._refund_slot()
                if self.config.stop_when_empty:
                    return
                self._stop_event.wait(self.config.poll_interval)
                continue
            if self._stop_event.is_set():
                self.queue.release(job.id, worker_id=worker_id)
                self._refund_slot()
                return
            self._execute_job(job, worker_id)
            self._record_done()

    def run(self) -> int:
        """Run the worker loop until stopped, drained, or max_jobs is reached."""
        self._stop_event.clear()
        self._processed = 0
        prefix = self.config.worker_prefix or _default_worker_prefix()

        prev_handlers: dict[signal.Signals, Any] = {}
        install = (
            self.config.install_signals and threading.current_thread() is threading.main_thread()
        )
        if install:

            def _on_signal(_signum: int, _frame: FrameType | None) -> None:
                self.stop()

            for sig in (signal.SIGINT, signal.SIGTERM):
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)

        try:
            if self.concurrency == 1:
                self._worker_loop(f"{prefix}-t0")
            else:
                threads = [
                    threading.Thread(
                        target=self._worker_loop,
                        args=(f"{prefix}-t{idx}",),
                        name=f"sqlq-worker-{idx}",
                    )
                    for idx in range(self.concurrency)
                ]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
        finally:
            for sig, prev in prev_handlers.items():
                signal.signal(sig, prev)
        return self._processed


def _process_worker_entry(
    db_path: str,
    handler: str | SyncHandler,
    config: WorkerConfig,
    wal: bool,
    busy_timeout_ms: int,
    result_queue: MpQueue[int],
) -> None:
    """Top-level multiprocessing entry point (must be picklable for spawn)."""
    resolved = resolve_handler(handler) if isinstance(handler, str) else handler
    with JobQueue(db_path, wal=wal, busy_timeout_ms=busy_timeout_ms) as queue:
        worker = SyncWorker(queue, resolved, concurrency=1, config=config)
        count = worker.run()
        result_queue.put(count)


class ProcessWorker:
    """Multi-process worker pool using multiprocessing spawn for CPU-bound jobs.

    Why spawn instead of fork?
    Forking a process that already holds open SQLite connections or Python locks
    can leave child processes with corrupted connection state. Spawn starts fresh
    interpreters that each open their own SQLite connection cleanly.
    """

    def __init__(
        self,
        db_path: str | Path,
        handler: str | SyncHandler,
        *,
        concurrency: int = 2,
        config: WorkerConfig | None = None,
        wal: bool = True,
        busy_timeout_ms: int = 5000,
    ) -> None:
        if concurrency < 1:
            raise ValueError(f"concurrency must be >= 1, got {concurrency!r}")
        self.db_path = str(db_path)
        self.handler = handler
        self.concurrency = concurrency
        self.config = config if config is not None else WorkerConfig()
        self.wal = wal
        self.busy_timeout_ms = busy_timeout_ms
        self._processes: list[Any] = []

    def stop(self) -> None:
        """Forward SIGTERM to all live child worker processes for graceful shutdown."""
        for proc in self._processes:
            if proc.is_alive() and proc.pid is not None:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(proc.pid, signal.SIGTERM)

    def run(self) -> int:
        """Spawn child worker processes, wait for them to finish, and return total jobs."""
        ctx = multiprocessing.get_context("spawn")
        result_queue: MpQueue[int] = ctx.Queue()
        prefix = self.config.worker_prefix or _default_worker_prefix()

        self._processes = []
        for idx in range(self.concurrency):
            child_cfg = replace(
                self.config,
                install_signals=True,
                worker_prefix=f"{prefix}-p{idx}",
            )
            proc = ctx.Process(
                target=_process_worker_entry,
                args=(
                    self.db_path,
                    self.handler,
                    child_cfg,
                    self.wal,
                    self.busy_timeout_ms,
                    result_queue,
                ),
                name=f"sqlq-proc-{idx}",
            )
            self._processes.append(proc)

        prev_handlers: dict[signal.Signals, Any] = {}
        install = (
            self.config.install_signals and threading.current_thread() is threading.main_thread()
        )
        if install:

            def _on_signal(_signum: int, _frame: FrameType | None) -> None:
                self.stop()

            for sig in (signal.SIGINT, signal.SIGTERM):
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)

        try:
            for proc in self._processes:
                proc.start()
            for proc in self._processes:
                proc.join()
        finally:
            for sig, prev in prev_handlers.items():
                signal.signal(sig, prev)

        total = 0
        while not result_queue.empty():
            total += int(result_queue.get_nowait())
        result_queue.close()
        result_queue.join_thread()
        return total


class AsyncWorker:
    """Asyncio worker running concurrent tasks with non-blocking SQLite calls via to_thread."""

    def __init__(
        self,
        queue: JobQueue,
        handler: AsyncOrSyncHandler | None = None,
        *,
        concurrency: int = 1,
        config: WorkerConfig | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError(f"concurrency must be >= 1, got {concurrency!r}")
        self.queue = queue
        self.handler: AsyncOrSyncHandler = (
            handler if handler is not None else self.queue.registry.dispatch
        )
        self.concurrency = concurrency
        self.config = config if config is not None else WorkerConfig()
        self._stop_event: asyncio.Event | None = None
        self._stopped = False
        self._processed = 0

    def stop(self) -> None:
        """Request graceful shutdown after in-flight async tasks finish."""
        self._stopped = True
        if self._stop_event is not None:
            self._stop_event.set()

    def _reserve_slot(self) -> bool:
        if self.config.max_jobs is None:
            return True
        if self._processed >= self.config.max_jobs:
            return False
        self._processed += 1
        return True

    def _refund_slot(self) -> None:
        if self.config.max_jobs is not None:
            self._processed -= 1

    def _record_done(self) -> None:
        if self.config.max_jobs is None:
            self._processed += 1

    async def _execute_job(self, job: Job, worker_id: str) -> None:
        hb_interval = self.config.effective_heartbeat_interval()
        hb_task: asyncio.Task[None] | None = None

        if hb_interval > 0:

            async def _heartbeat_loop() -> None:
                while True:
                    await asyncio.sleep(hb_interval)
                    still_owned = await asyncio.to_thread(
                        self.queue.heartbeat,
                        job.id,
                        worker_id=worker_id,
                        lease_seconds=self.config.lease_seconds,
                    )
                    if not still_owned:
                        return

            hb_task = asyncio.create_task(_heartbeat_loop())

        try:
            result = self.handler(job)
            if inspect.isawaitable(result):
                await result
        except Exception as exc:
            await asyncio.to_thread(
                self.queue.fail,
                job.id,
                worker_id=worker_id,
                error=_format_error(exc),
            )
        else:
            await asyncio.to_thread(
                self.queue.complete,
                job.id,
                worker_id=worker_id,
            )
        finally:
            if hb_task is not None:
                hb_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await hb_task

    async def run_once(self, *, worker_id: str | None = None) -> bool:
        """Claim and process at most one job asynchronously."""
        prefix = self.config.worker_prefix or _default_worker_prefix()
        wid = worker_id or f"{prefix}-aonce"
        job = await asyncio.to_thread(
            self.queue.claim,
            worker_id=wid,
            queue=self.config.queue,
            lease_seconds=self.config.lease_seconds,
        )
        if job is None:
            return False
        await self._execute_job(job, wid)
        return True

    async def _task_loop(self, worker_id: str, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            if not self._reserve_slot():
                return
            job = await asyncio.to_thread(
                self.queue.claim,
                worker_id=worker_id,
                queue=self.config.queue,
                lease_seconds=self.config.lease_seconds,
            )
            if job is None:
                self._refund_slot()
                if self.config.stop_when_empty:
                    return
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=self.config.poll_interval)
                continue
            if stop_event.is_set():
                await asyncio.to_thread(self.queue.release, job.id, worker_id=worker_id)
                self._refund_slot()
                return
            await self._execute_job(job, worker_id)
            self._record_done()

    async def run(self) -> int:
        """Run concurrent asyncio worker tasks until stopped, drained, or max_jobs reached."""
        stop_event = asyncio.Event()
        self._stop_event = stop_event
        if self._stopped:
            stop_event.set()
        self._processed = 0
        prefix = self.config.worker_prefix or _default_worker_prefix()

        loop = asyncio.get_running_loop()
        installed_signals: list[signal.Signals] = []
        if self.config.install_signals and threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError, RuntimeError):
                    loop.add_signal_handler(sig, self.stop)
                    installed_signals.append(sig)

        try:
            tasks = [
                asyncio.create_task(self._task_loop(f"{prefix}-a{idx}", stop_event))
                for idx in range(self.concurrency)
            ]
            await asyncio.gather(*tasks)
        finally:
            for sig in installed_signals:
                loop.remove_signal_handler(sig)
            self._stop_event = None
            self._stopped = False
        return self._processed
