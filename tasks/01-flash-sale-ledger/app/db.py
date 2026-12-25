from __future__ import annotations

from contextlib import contextmanager
import os
import sqlite3
import threading
import time


_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


def _lock_key(db_path: str) -> str:
    return os.path.normcase(os.path.abspath(db_path))


def db_lock(db_path: str) -> threading.RLock:
    key = _lock_key(db_path)
    with _LOCKS_GUARD:
        lock = _LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _LOCKS[key] = lock
        return lock


def get_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=30.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(db_path: str) -> None:
    with db_lock(db_path):
        conn = get_connection(db_path)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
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
                    status TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    user_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    product_id TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    note TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (user_id, idempotency_key)
                );

                CREATE INDEX IF NOT EXISTS idx_orders_user_created
                    ON orders (user_id, created_at DESC, id DESC);
                CREATE INDEX IF NOT EXISTS idx_orders_user_status_created
                    ON orders (user_id, status, created_at DESC, id DESC);
                CREATE INDEX IF NOT EXISTS idx_orders_created
                    ON orders (created_at DESC, id DESC);
                """
            )
        finally:
            conn.close()


@contextmanager
def read_connection(db_path: str):
    with db_lock(db_path):
        conn = get_connection(db_path)
        try:
            yield conn
        finally:
            conn.close()


def _is_locked(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg or "readonly" in msg


@contextmanager
def immediate_transaction(db_path: str, retry_seconds: float = 30.0):
    lock = db_lock(db_path)
    with lock:
        deadline = time.monotonic() + retry_seconds
        conn: sqlite3.Connection | None = None
        while True:
            candidate = get_connection(db_path)
            try:
                candidate.execute("BEGIN IMMEDIATE")
                conn = candidate
                break
            except sqlite3.OperationalError as exc:
                candidate.close()
                if _is_locked(exc) and time.monotonic() < deadline:
                    time.sleep(0.005)
                    continue
                raise
        try:
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()
