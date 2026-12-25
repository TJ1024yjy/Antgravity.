"""SQLite persistence helpers for the flash-sale ledger service.

All business state lives in the SQLite file at ``db_path``.  Write transactions
use ``BEGIN IMMEDIATE`` so that concurrent writers serialize on the SQLite write
lock instead of performing stale read-then-write decisions, while WAL mode and a
generous busy timeout prevent spurious ``database is locked`` errors.
"""

from __future__ import annotations

from contextlib import contextmanager
import random
import sqlite3
import time
from typing import Callable, Iterator, TypeVar

T = TypeVar("T")

BUSY_TIMEOUT_MS = 30_000
_RETRY_DEADLINE_SECONDS = 20.0
_TRANSIENT_ERRORS = ("locked", "busy", "readonly")


def get_connection(db_path: str) -> sqlite3.Connection:
    """Return a connection with explicit transaction control and lock waiting."""
    conn = sqlite3.connect(
        db_path,
        timeout=BUSY_TIMEOUT_MS / 1000.0,
        check_same_thread=False,
        isolation_level=None,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def _is_transient(exc: sqlite3.OperationalError) -> bool:
    message = str(exc).lower()
    return any(token in message for token in _TRANSIENT_ERRORS)


def _retry_sleep(attempt: int) -> None:
    backoff = min(0.05, 0.002 * (2 ** min(attempt, 5)))
    time.sleep(backoff + random.uniform(0.0, 0.004))


@contextmanager
def transaction(db_path: str, *, write: bool = True) -> Iterator[sqlite3.Connection]:
    """Yield a connection inside a single atomic transaction with busy retries."""
    deadline = time.monotonic() + _RETRY_DEADLINE_SECONDS
    attempt = 0
    while True:
        conn = get_connection(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield conn
            except BaseException:
                conn.rollback()
                raise
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            if _is_transient(exc) and time.monotonic() < deadline:
                attempt += 1
                _retry_sleep(attempt)
                continue
            raise
        finally:
            conn.close()


def run_transaction(
    db_path: str, fn: Callable[[sqlite3.Connection], T], *, write: bool = True
) -> T:
    """Execute ``fn`` atomically; retry only transient SQLite lock errors."""
    deadline = time.monotonic() + _RETRY_DEADLINE_SECONDS
    attempt = 0
    while True:
        conn = get_connection(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            result = fn(conn)
            conn.commit()
            return result
        except sqlite3.OperationalError as exc:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            if _is_transient(exc) and time.monotonic() < deadline:
                attempt += 1
                _retry_sleep(attempt)
                continue
            raise
        except BaseException:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def init_db(db_path: str) -> None:
    """Create schema, indexes and constraints if they do not yet exist."""
    deadline = time.monotonic() + _RETRY_DEADLINE_SECONDS
    attempt = 0
    while True:
        conn = get_connection(db_path)
        try:
            # journal_mode is persistent on the database file; enable WAL once.
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0)
                );

                CREATE TABLE IF NOT EXISTS products (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
                    stock INTEGER NOT NULL CHECK (stock >= 0)
                );

                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    product_id TEXT NOT NULL,
                    quantity INTEGER NOT NULL CHECK (quantity >= 1),
                    total_cents INTEGER NOT NULL CHECK (total_cents >= 0),
                    status TEXT NOT NULL CHECK (status IN ('PAID', 'SHIPPED', 'CANCELED')),
                    note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS idempotency_records (
                    user_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (user_id, idempotency_key)
                );

                CREATE INDEX IF NOT EXISTS idx_orders_user_created
                    ON orders (user_id, created_at DESC, id DESC);
                CREATE INDEX IF NOT EXISTS idx_orders_user_status_created
                    ON orders (user_id, status, created_at DESC, id DESC);
                """
            )
            return
        except sqlite3.OperationalError as exc:
            if _is_transient(exc) and time.monotonic() < deadline:
                attempt += 1
                _retry_sleep(attempt)
                continue
            raise
        finally:
            conn.close()
