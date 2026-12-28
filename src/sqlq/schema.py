"""SQLite connection setup, pragmas, busy-retry helper, and user_version migrations."""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable
from pathlib import Path

from sqlq.models import SchemaMigrationError

SCHEMA_VERSION = 1

# Each entry is (target_version, sql_statements) applied in order inside a transaction.
# Using PRAGMA user_version avoids an extra metadata table and is atomic with DDL.
MIGRATIONS: tuple[tuple[int, tuple[str, ...]], ...] = (
    (
        1,
        (
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                queue TEXT NOT NULL,
                task TEXT,
                payload TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('queued', 'running', 'done', 'failed', 'dead')
                ),
                priority INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
                run_at REAL NOT NULL,
                worker_id TEXT,
                lease_expires_at REAL,
                last_error TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            ) STRICT
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_jobs_claim
            ON jobs (queue, status, priority DESC, run_at ASC, id ASC)
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_jobs_lease
            ON jobs (queue, status, lease_expires_at ASC)
            """,
        ),
    ),
)


def is_locked_error(exc: sqlite3.OperationalError) -> bool:
    """Return True when SQLite reports a transient lock/busy contention error."""
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def run_with_busy_retry[T](
    fn: Callable[[], T],
    *,
    max_retries: int = 25,
    base_sleep: float = 0.002,
    max_sleep: float = 0.05,
) -> T:
    """Retry transient SQLITE_BUSY / SQLITE_LOCKED errors with bounded backoff.

    Why retry on top of PRAGMA busy_timeout?
    SQLite's built-in busy handler handles most contention, but under heavy
    multi-process startup (e.g. setting WAL mode or contending on BEGIN IMMEDIATE)
    an occasional OperationalError: database is locked can still surface if
    two connections collide during lock acquisition. Bounded retries make
    multi-process workers resilient without hiding real SQL errors.
    """
    delay = base_sleep
    for attempt in range(max_retries):
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            if not is_locked_error(exc) or attempt == max_retries - 1:
                raise
            time.sleep(delay)
            delay = min(max_sleep, delay * 1.5)
    raise AssertionError("unreachable")  # pragma: no cover


def open_connection(
    db_path: str | Path,
    *,
    wal: bool = True,
    busy_timeout_ms: int = 5000,
) -> sqlite3.Connection:
    """Open a configured SQLite connection with explicit transaction control.

    Why isolation_level=None?
    Python's default sqlite3 mode starts implicit DEFERRED transactions on DML.
    When two workers read and then upgrade to a write lock inside a deferred
    transaction, SQLite immediately returns SQLITE_BUSY without consulting
    busy_timeout (to avoid deadlock). Setting isolation_level=None lets sqlq
    issue BEGIN IMMEDIATE explicitly so writers queue cleanly.
    """
    path_str = str(db_path)
    conn = sqlite3.connect(
        path_str,
        timeout=busy_timeout_ms / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row

    def _configure() -> None:
        conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA temp_store = MEMORY")
        is_memory = path_str == ":memory:" or "mode=memory" in path_str
        if not is_memory:
            if wal:
                conn.execute("PRAGMA journal_mode = WAL")
                # NORMAL is crash-safe in WAL mode and avoids an fsync per commit.
                conn.execute("PRAGMA synchronous = NORMAL")
            else:
                conn.execute("PRAGMA journal_mode = DELETE")
                conn.execute("PRAGMA synchronous = FULL")

    run_with_busy_retry(_configure)
    return conn


def apply_migrations(conn: sqlite3.Connection) -> int:
    """Apply any pending schema migrations atomically and return the resulting version."""

    def _migrate() -> int:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("PRAGMA user_version").fetchone()
            current = int(row[0]) if row is not None else 0
            if current > SCHEMA_VERSION:
                raise SchemaMigrationError(
                    f"Database schema version {current} is newer than supported "
                    f"version {SCHEMA_VERSION}."
                )
            for version, statements in MIGRATIONS:
                if version > current:
                    for stmt in statements:
                        conn.execute(stmt)
                    conn.execute(f"PRAGMA user_version = {version}")
                    current = version
            conn.execute("COMMIT")
            return current
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    return run_with_busy_retry(_migrate)
