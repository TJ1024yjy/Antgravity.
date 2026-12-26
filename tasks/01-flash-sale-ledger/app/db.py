from __future__ import annotations

from contextlib import contextmanager
import os
import random
import sqlite3
import threading
import time
from typing import Iterator

BUSY_TIMEOUT_MS = 30_000
BUSY_TIMEOUT_SECONDS = BUSY_TIMEOUT_MS / 1000.0
_MAX_LOCK_WAIT_SECONDS = 30.0

_LOCKS_GUARD = threading.Lock()
_WRITE_LOCKS: dict[str, threading.Lock] = {}


def _canonical_db_key(db_path: str) -> str:
    if db_path == ":memory:":
        return db_path
    return os.path.realpath(os.path.abspath(db_path))


def _get_write_lock(db_path: str) -> threading.Lock:
    key = _canonical_db_key(db_path)
    with _LOCKS_GUARD:
        lock = _WRITE_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _WRITE_LOCKS[key] = lock
        return lock


def _is_locked_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _retry_on_locked(fn, max_wait: float = _MAX_LOCK_WAIT_SECONDS):
    deadline = time.monotonic() + max_wait
    delay = 0.005
    while True:
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            if not _is_locked_error(exc) or time.monotonic() >= deadline:
                raise
            time.sleep(delay + random.uniform(0.0, delay))
            delay = min(delay * 1.5, 0.05)


def get_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=BUSY_TIMEOUT_SECONDS,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(db_path: str) -> None:
    if db_path != ":memory:":
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)

    lock = _get_write_lock(db_path)
    with lock:
        conn = get_connection(db_path)
        try:
            if db_path != ":memory:":
                _retry_on_locked(lambda: conn.execute("PRAGMA journal_mode = WAL"))
                _retry_on_locked(lambda: conn.execute("PRAGMA synchronous = NORMAL"))

            def _apply_schema() -> None:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS users (
                            id TEXT PRIMARY KEY,
                            name TEXT NOT NULL,
                            balance_cents INTEGER NOT NULL CHECK(balance_cents >= 0)
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS products (
                            id TEXT PRIMARY KEY,
                            name TEXT NOT NULL,
                            price_cents INTEGER NOT NULL CHECK(price_cents >= 0),
                            stock INTEGER NOT NULL CHECK(stock >= 0)
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS orders (
                            id TEXT PRIMARY KEY,
                            user_id TEXT NOT NULL,
                            product_id TEXT NOT NULL,
                            quantity INTEGER NOT NULL CHECK(quantity >= 1),
                            total_cents INTEGER NOT NULL CHECK(total_cents >= 0),
                            status TEXT NOT NULL CHECK(status IN ('PAID', 'SHIPPED', 'CANCELED')),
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
                        CREATE INDEX IF NOT EXISTS idx_orders_user_created_id
                            ON orders (user_id, created_at DESC, id DESC)
                        """
                    )
                    conn.execute(
                        """
                        CREATE INDEX IF NOT EXISTS idx_orders_user_status_created_id
                            ON orders (user_id, status, created_at DESC, id DESC)
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS idempotency_keys (
                            user_id TEXT NOT NULL,
                            idempotency_key TEXT NOT NULL,
                            request_hash TEXT NOT NULL,
                            order_id TEXT NOT NULL,
                            status_code INTEGER NOT NULL DEFAULT 201,
                            response_json TEXT NOT NULL,
                            created_at TEXT NOT NULL,
                            PRIMARY KEY (user_id, idempotency_key),
                            FOREIGN KEY (order_id) REFERENCES orders(id)
                        )
                        """
                    )
                    conn.execute("COMMIT")
                except BaseException:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise

            _retry_on_locked(_apply_schema)
        finally:
            conn.close()


@contextmanager
def write_transaction(db_path: str) -> Iterator[sqlite3.Connection]:
    lock = _get_write_lock(db_path)
    with lock:
        conn = get_connection(db_path)
        try:
            _retry_on_locked(lambda: conn.execute("BEGIN IMMEDIATE"))
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()


@contextmanager
def read_transaction(db_path: str) -> Iterator[sqlite3.Connection]:
    conn = get_connection(db_path)
    try:
        conn.execute("BEGIN")
        try:
            yield conn
            if conn.in_transaction:
                conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()
