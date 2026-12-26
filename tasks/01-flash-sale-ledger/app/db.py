from __future__ import annotations

import sqlite3


BUSY_TIMEOUT_MS = 30_000


def get_connection(db_path: str) -> sqlite3.Connection:
    # autocommit 模式让业务代码可以显式执行 BEGIN IMMEDIATE，避免写事务被
    # sqlite3 模块隐式推迟到第一条 DML，从而减少并发写时的锁竞争和死锁。
    conn = sqlite3.connect(
        db_path,
        timeout=BUSY_TIMEOUT_MS / 1000,
        check_same_thread=False,
        isolation_level=None,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(db_path: str) -> None:
    conn = get_connection(db_path)
    try:
        # WAL 允许读写并发；busy_timeout 保证短暂锁等待不会直接变成 500。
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

            CREATE TABLE IF NOT EXISTS idempotency_records (
                user_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                order_id TEXT NOT NULL,
                response_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (user_id, idempotency_key),
                FOREIGN KEY (order_id) REFERENCES orders(id)
            );

            CREATE INDEX IF NOT EXISTS idx_orders_user_created_id
                ON orders(user_id, created_at DESC, id DESC);

            CREATE INDEX IF NOT EXISTS idx_orders_user_status_created_id
                ON orders(user_id, status, created_at DESC, id DESC);

            CREATE INDEX IF NOT EXISTS idx_orders_product
                ON orders(product_id);
            """
        )
    finally:
        conn.close()
