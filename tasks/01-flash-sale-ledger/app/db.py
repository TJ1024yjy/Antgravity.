from contextlib import contextmanager
import random
import sqlite3
import time
from typing import Callable, TypeVar

T = TypeVar("T")

BUSY_TIMEOUT_MS = 30_000
_RETRY_DEADLINE_SECONDS = 15.0
_RETRYABLE_TOKENS = ("locked", "busy", "readonly")


def get_connection(db_path: str) -> sqlite3.Connection:
    # isolation_level=None enables autocommit mode so transactions can be
    # explicitly controlled with BEGIN IMMEDIATE / COMMIT / ROLLBACK.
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


def _is_transient_sqlite_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return any(token in msg for token in _RETRYABLE_TOKENS)


def run_transaction(db_path: str, fn: Callable[[sqlite3.Connection], T], write: bool = True) -> T:
    """Run fn(conn) inside an atomic SQLite transaction with transient-error retries.

    - Uses BEGIN IMMEDIATE for write transactions to serialize writers cleanly.
    - Retries the whole transaction (after rollback / connection close) on
      transient SQLite lock/busy/WAL-recovery errors. Business errors such as
      HTTPException propagate immediately without retry.
    """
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
            if _is_transient_sqlite_error(exc) and time.monotonic() < deadline:
                attempt += 1
                backoff = min(0.05, 0.001 * (2 ** min(attempt, 6)))
                time.sleep(backoff + random.uniform(0.0, 0.003))
                continue
            raise
        except Exception:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def init_db(db_path: str) -> None:
    conn = get_connection(db_path)
    try:
        # journal_mode is persistent on the database file; set WAL once here.
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                balance_cents INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS products (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                price_cents INTEGER NOT NULL,
                stock INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                product_id TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                total_cents INTEGER NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('PAID', 'SHIPPED', 'CANCELED')),
                note TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS idempotency_records (
                user_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                product_id TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                note TEXT NOT NULL,
                order_id TEXT NOT NULL,
                PRIMARY KEY (user_id, idempotency_key)
            );

            CREATE INDEX IF NOT EXISTS idx_orders_user_created
                ON orders (user_id, created_at DESC, id DESC);
            CREATE INDEX IF NOT EXISTS idx_orders_user_status
                ON orders (user_id, status);
            """
        )
    finally:
        conn.close()
