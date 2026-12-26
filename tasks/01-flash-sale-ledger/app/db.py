from __future__ import annotations

import os
from pathlib import Path
import random
import sqlite3
import threading
import time
from typing import Callable, TypeVar

T = TypeVar("T")

_LOCK_REGISTRY_GUARD = threading.Lock()
_WRITE_LOCKS: dict[str, threading.RLock] = {}

_BUSY_TIMEOUT_MS = 30_000
_MAX_LOCK_RETRIES = 20


def _db_lock_key(db_path: str) -> str:
    if db_path == ":memory:" or db_path.startswith("file:"):
        return db_path
    return os.path.normcase(os.path.abspath(db_path))


def _get_write_lock(db_path: str) -> threading.RLock:
    key = _db_lock_key(db_path)
    with _LOCK_REGISTRY_GUARD:
        lock = _WRITE_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _WRITE_LOCKS[key] = lock
        return lock


def _is_locked_error(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if code is not None and (code & 0xFF) in (5, 6):  # SQLITE_BUSY, SQLITE_LOCKED
        return True
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _sleep_backoff(attempt: int) -> None:
    base = min(0.1, 0.005 * (1.5**attempt))
    time.sleep(base + random.uniform(0.0, 0.01))


def get_connection(
    db_path: str, *, isolation_level: str | None = ""
) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=isolation_level,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {_BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def init_db(db_path: str) -> None:
    if db_path != ":memory:" and not db_path.startswith("file:"):
        parent = Path(db_path).parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)

    lock = _get_write_lock(db_path)
    with lock:
        for attempt in range(_MAX_LOCK_RETRIES):
            conn: sqlite3.Connection | None = None
            try:
                conn = get_connection(db_path, isolation_level=None)
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS users (
                        id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS products (
                        id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
                        stock INTEGER NOT NULL CHECK (stock >= 0)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS orders (
                        id TEXT PRIMARY KEY,
                        user_id TEXT NOT NULL,
                        product_id TEXT NOT NULL,
                        quantity INTEGER NOT NULL CHECK (quantity > 0),
                        total_cents INTEGER NOT NULL CHECK (total_cents >= 0),
                        status TEXT NOT NULL CHECK (status IN ('PAID', 'SHIPPED', 'CANCELED')),
                        note TEXT NOT NULL DEFAULT '',
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        FOREIGN KEY (user_id) REFERENCES users(id),
                        FOREIGN KEY (product_id) REFERENCES products(id)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        user_id TEXT NOT NULL,
                        idempotency_key TEXT NOT NULL,
                        request_fingerprint TEXT NOT NULL,
                        order_id TEXT NOT NULL,
                        response_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        PRIMARY KEY (user_id, idempotency_key),
                        FOREIGN KEY (user_id) REFERENCES users(id),
                        FOREIGN KEY (order_id) REFERENCES orders(id)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_orders_user_created
                    ON orders (user_id, created_at DESC, id DESC)
                    """
                )
                conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_orders_user_status_created
                    ON orders (user_id, status, created_at DESC, id DESC)
                    """
                )
                conn.execute("COMMIT")
                return
            except sqlite3.OperationalError as exc:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                if _is_locked_error(exc) and attempt < _MAX_LOCK_RETRIES - 1:
                    _sleep_backoff(attempt)
                    continue
                raise
            except Exception:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
            finally:
                if conn is not None:
                    conn.close()


def run_write_tx(db_path: str, fn: Callable[[sqlite3.Connection], T]) -> T:
    lock = _get_write_lock(db_path)
    with lock:
        for attempt in range(_MAX_LOCK_RETRIES):
            conn: sqlite3.Connection | None = None
            try:
                conn = get_connection(db_path, isolation_level=None)
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                if conn.in_transaction:
                    conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                if _is_locked_error(exc) and attempt < _MAX_LOCK_RETRIES - 1:
                    _sleep_backoff(attempt)
                    continue
                raise
            except Exception:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
            finally:
                if conn is not None:
                    conn.close()
    raise RuntimeError("write transaction exhausted retries")


def run_read_tx(db_path: str, fn: Callable[[sqlite3.Connection], T]) -> T:
    for attempt in range(_MAX_LOCK_RETRIES):
        conn: sqlite3.Connection | None = None
        try:
            conn = get_connection(db_path, isolation_level=None)
            conn.execute("BEGIN")
            result = fn(conn)
            if conn.in_transaction:
                conn.execute("COMMIT")
            return result
        except sqlite3.OperationalError as exc:
            if conn is not None and conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            if _is_locked_error(exc) and attempt < _MAX_LOCK_RETRIES - 1:
                _sleep_backoff(attempt)
                continue
            raise
        except Exception:
            if conn is not None and conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            if conn is not None:
                conn.close()
    raise RuntimeError("read transaction exhausted retries")
