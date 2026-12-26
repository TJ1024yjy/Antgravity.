from __future__ import annotations

import os
import sqlite3
import threading
import time
from typing import Callable, TypeVar

T = TypeVar("T")

_LOCK_REGISTRY_GUARD = threading.Lock()
_DB_LOCKS: dict[str, threading.Lock] = {}


def get_db_lock(db_path: str) -> threading.Lock:
    key = os.path.normcase(os.path.abspath(db_path))
    with _LOCK_REGISTRY_GUARD:
        lock = _DB_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _DB_LOCKS[key] = lock
        return lock


def get_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=30.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000;")
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def run_write_tx(db_path: str, fn: Callable[[sqlite3.Connection], T]) -> T:
    lock = get_db_lock(db_path)
    with lock:
        conn = get_connection(db_path)
        try:
            for attempt in range(50):
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    break
                except sqlite3.OperationalError as exc:
                    msg = str(exc).lower()
                    if ("locked" in msg or "busy" in msg) and attempt < 49:
                        time.sleep(min(0.005 * (attempt + 1), 0.1))
                        continue
                    raise
            try:
                result = fn(conn)
                conn.execute("COMMIT")
                return result
            except BaseException:
                if conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
        finally:
            conn.close()


def init_db(db_path: str) -> None:
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    lock = get_db_lock(db_path)
    with lock:
        conn = get_connection(db_path)
        try:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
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
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (user_id, idempotency_key)
                );

                CREATE INDEX IF NOT EXISTS idx_orders_user_created
                    ON orders (user_id, created_at DESC, id DESC);

                CREATE INDEX IF NOT EXISTS idx_orders_user_status_created
                    ON orders (user_id, status, created_at DESC, id DESC);
                """
            )
        finally:
            conn.close()
