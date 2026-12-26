from __future__ import annotations

from collections.abc import Callable
import os
import random
import sqlite3
import threading
import time
from typing import TypeVar

T = TypeVar("T")

_GLOBAL_LOCK = threading.Lock()
_DB_WRITE_LOCKS: dict[str, threading.RLock] = {}
_INITIALIZED_DBS: set[str] = set()

_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS users (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS products (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
        stock INTEGER NOT NULL CHECK (stock >= 0)
    )
    """,
    """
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
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS idempotency_records (
        user_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        product_id TEXT NOT NULL,
        quantity INTEGER NOT NULL,
        note TEXT NOT NULL,
        order_id TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (user_id, idempotency_key)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_orders_user_created_id
        ON orders (user_id, created_at DESC, id DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_orders_user_status_created_id
        ON orders (user_id, status, created_at DESC, id DESC)
    """,
)


def _canonical_db_key(db_path: str) -> str:
    if db_path == ":memory:" or db_path.startswith("file:"):
        return db_path
    return os.path.normcase(os.path.abspath(db_path))


def _is_filesystem_path(db_path: str) -> bool:
    return db_path != ":memory:" and not db_path.startswith("file:")


def _get_write_lock(db_path: str) -> threading.RLock:
    key = _canonical_db_key(db_path)
    with _GLOBAL_LOCK:
        lock = _DB_WRITE_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _DB_WRITE_LOCKS[key] = lock
        return lock


def _is_lock_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return (
        "locked" in msg
        or "busy" in msg
        or "protocol" in msg
        or "unable to open database file" in msg
    )


def _sleep_backoff(attempt: int) -> None:
    base = min(0.004 * (attempt + 1), 0.1)
    time.sleep(base + random.uniform(0.0, 0.008))


def _safe_rollback(conn: sqlite3.Connection) -> None:
    try:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
    except sqlite3.Error:
        pass


def get_connection(db_path: str) -> sqlite3.Connection:
    if _is_filesystem_path(db_path):
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)

    conn = sqlite3.connect(
        db_path,
        timeout=30.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(db_path: str) -> None:
    key = _canonical_db_key(db_path)
    write_lock = _get_write_lock(db_path)
    max_attempts = 60

    with write_lock:
        for attempt in range(max_attempts):
            conn: sqlite3.Connection | None = None
            try:
                conn = get_connection(db_path)
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")
                conn.execute("BEGIN IMMEDIATE")
                try:
                    for stmt in _DDL_STATEMENTS:
                        conn.execute(stmt)
                except Exception:
                    _safe_rollback(conn)
                    raise
                conn.execute("COMMIT")
                with _GLOBAL_LOCK:
                    _INITIALIZED_DBS.add(key)
                return
            except Exception as exc:
                if conn is not None:
                    _safe_rollback(conn)
                if _is_lock_error(exc) and attempt < max_attempts - 1:
                    _sleep_backoff(attempt)
                    continue
                raise
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except sqlite3.OperationalError as close_exc:
                        if not _is_lock_error(close_exc):
                            raise


def ensure_db_initialized(db_path: str) -> None:
    key = _canonical_db_key(db_path)
    needs_init = False
    with _GLOBAL_LOCK:
        if key not in _INITIALIZED_DBS:
            needs_init = True

    if not needs_init and _is_filesystem_path(db_path):
        abs_path = os.path.abspath(db_path)
        if not os.path.exists(abs_path) or os.path.getsize(abs_path) == 0:
            needs_init = True

    if needs_init:
        init_db(db_path)


def run_write_tx(db_path: str, fn: Callable[[sqlite3.Connection], T]) -> T:
    ensure_db_initialized(db_path)
    write_lock = _get_write_lock(db_path)
    max_attempts = 60

    with write_lock:
        for attempt in range(max_attempts):
            conn: sqlite3.Connection | None = None
            try:
                conn = get_connection(db_path)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    result = fn(conn)
                except Exception:
                    _safe_rollback(conn)
                    raise
                conn.execute("COMMIT")
                return result
            except Exception as exc:
                if conn is not None:
                    _safe_rollback(conn)
                if _is_lock_error(exc) and attempt < max_attempts - 1:
                    _sleep_backoff(attempt)
                    continue
                raise
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except sqlite3.OperationalError as close_exc:
                        if not _is_lock_error(close_exc):
                            raise

    raise RuntimeError("exhausted SQLite write transaction retries")


def run_read_tx(db_path: str, fn: Callable[[sqlite3.Connection], T]) -> T:
    ensure_db_initialized(db_path)
    max_attempts = 60

    for attempt in range(max_attempts):
        conn: sqlite3.Connection | None = None
        try:
            conn = get_connection(db_path)
            conn.execute("BEGIN")
            try:
                result = fn(conn)
            finally:
                _safe_rollback(conn)
            return result
        except Exception as exc:
            if _is_lock_error(exc) and attempt < max_attempts - 1:
                _sleep_backoff(attempt)
                continue
            raise
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.OperationalError as close_exc:
                    if not _is_lock_error(close_exc):
                        raise

    raise RuntimeError("exhausted SQLite read transaction retries")
