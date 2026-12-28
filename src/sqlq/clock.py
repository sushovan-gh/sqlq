"""Injectable wall-clock abstraction for deterministic scheduling and lease tests.

Why Unix epoch seconds instead of time.monotonic()?
sqlq persists run_at, lease_expires_at, created_at, and updated_at in SQLite so
that delayed jobs and active leases survive worker restarts and are comparable
across independent OS processes. Monotonic clocks have arbitrary per-process
origins and cannot be shared across processes or persisted to disk.
"""

from __future__ import annotations

import threading
import time
from typing import Protocol, runtime_checkable


@runtime_checkable
class Clock(Protocol):
    """Minimal clock protocol returning Unix epoch seconds as a float."""

    def now(self) -> float:
        """Return the current timestamp in seconds since the Unix epoch."""
        ...


class SystemClock:
    """Default production clock backed by time.time()."""

    def now(self) -> float:
        """Return current wall-clock Unix time in seconds."""
        return time.time()


class FakeClock:
    """Thread-safe manual clock for deterministic tests of delays, retries, and leases.

    Tests can advance time instantaneously without sleeping, eliminating wall-clock
    flakiness from retry backoff and lease-expiry scenarios.
    """

    def __init__(self, initial: float = 1_700_000_000.0) -> None:
        self._now = float(initial)
        self._lock = threading.Lock()

    def now(self) -> float:
        """Return the current simulated Unix timestamp."""
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> float:
        """Move the clock forward by seconds (must be non-negative) and return the new time."""
        if seconds < 0:
            raise ValueError(f"seconds must be non-negative, got {seconds!r}")
        with self._lock:
            self._now += seconds
            return self._now

    def set(self, timestamp: float) -> None:
        """Set the clock to an explicit Unix timestamp."""
        with self._lock:
            self._now = float(timestamp)
