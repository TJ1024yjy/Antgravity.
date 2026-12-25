from contextlib import contextmanager
from datetime import datetime, timezone
import os
import sqlite3
import threading
import uuid

from fastapi import FastAPI, Header, HTTPException, Query

from app.db import get_connection, init_db
from app.models import (
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

VALID_STATUSES = ("PAID", "SHIPPED", "CANCELED")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _row_to_order(row) -> OrderResponse:
    return OrderResponse(
        id=row["id"],
        user_id=row["user_id"],
        product_id=row["product_id"],
        product_name=row["product_name"],
        quantity=row["quantity"],
        total_cents=row["total_cents"],
        status=row["status"],
        note=row["note"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path or os.environ.get("DATABASE_PATH", "flash_sale.db")
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    # Persistent write connection guarded by a process-local lock avoids repeated
    # open/close churn of WAL/-shm files under high concurrency, while still
    # coordinating with any other app instances via BEGIN IMMEDIATE + busy_timeout.
    write_lock = threading.RLock()
    write_conn = get_connection(resolved_db)
    read_local = threading.local()
    all_conns: list[sqlite3.Connection] = [write_conn]
    conns_lock = threading.Lock()

    def _get_read_conn():
        conn = getattr(read_local, "conn", None)
        if conn is None:
            conn = get_connection(resolved_db)
            read_local.conn = conn
            with conns_lock:
                all_conns.append(conn)
        return conn

    @application.on_event("shutdown")
    def _close_db_connections():
        with conns_lock:
            conns = list(all_conns)
            all_conns.clear()
        for c in conns:
            try:
                c.close()
            except sqlite3.Error:
                pass

    @contextmanager
    def _tx():
        with write_lock:
            conn = write_conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            else:
                try:
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise

    def _fetch_order_with_product(order_id: str):
        conn = _get_read_conn()
        return conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.id = ?
            """,
            (order_id,),
        ).fetchone()

    def _fetch_order_conn(conn, order_id: str):
        return conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.id = ?
            """,
            (order_id,),
        ).fetchone()

    def _require_user(x_user_id: str | None) -> str:
        if x_user_id is None or not x_user_id.strip():
            raise HTTPException(status_code=401, detail="missing X-User-Id header")
        return x_user_id

    def _require_admin(x_admin_token: str | None) -> None:
        expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
        if x_admin_token is None or x_admin_token != expected:
            raise HTTPException(status_code=403, detail="forbidden")

    @application.post("/admin/users", status_code=201)
    def upsert_user(
        payload: CreateUserRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        with _tx() as conn:
            conn.execute(
                """
                INSERT INTO users (id, name, balance_cents)
                VALUES (?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    balance_cents = excluded.balance_cents
                """,
                (payload.id, payload.name, payload.balance_cents),
            )
        return {
            "id": payload.id,
            "name": payload.name,
            "balance_cents": payload.balance_cents,
        }

    @application.post("/admin/products", status_code=201)
    def upsert_product(
        payload: CreateProductRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        with _tx() as conn:
            conn.execute(
                """
                INSERT INTO products (id, name, price_cents, stock)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    price_cents = excluded.price_cents,
                    stock = excluded.stock
                """,
                (payload.id, payload.name, payload.price_cents, payload.stock),
            )
        return {
            "id": payload.id,
            "name": payload.name,
            "price_cents": payload.price_cents,
            "stock": payload.stock,
        }

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        user_id = _require_user(x_user_id)
        # Whitespace-only idempotency keys are ignored per spec.
        ikey = idempotency_key if (idempotency_key and idempotency_key.strip()) else None

        with _tx() as conn:
            if ikey is not None:
                existing = conn.execute(
                    """
                    SELECT * FROM idempotency_keys
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, ikey),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["product_id"] != payload.product_id
                        or existing["quantity"] != payload.quantity
                        or existing["note"] != payload.note
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key conflict with different request body",
                        )
                    row = _fetch_order_conn(conn, existing["order_id"])
                    return _row_to_order(row)

            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")
            product = conn.execute(
                "SELECT * FROM products WHERE id = ?", (payload.product_id,)
            ).fetchone()
            if product is None:
                raise HTTPException(status_code=404, detail="product not found")

            total_cents = product["price_cents"] * payload.quantity
            if product["stock"] < payload.quantity:
                raise HTTPException(status_code=409, detail="insufficient stock")
            if user["balance_cents"] < total_cents:
                raise HTTPException(status_code=409, detail="insufficient balance")

            # Conditional deductions double-check non-negative invariants atomically.
            cur = conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")
            cur = conn.execute(
                "UPDATE users SET balance_cents = balance_cents - ? WHERE id = ? AND balance_cents >= ?",
                (total_cents, user_id, total_cents),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient balance")

            order_id = f"ord_{uuid.uuid4().hex[:16]}"
            now = _now_iso()
            conn.execute(
                """
                INSERT INTO orders (
                    id, user_id, product_id, quantity, total_cents,
                    status, note, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, 'PAID', ?, ?, ?)
                """,
                (
                    order_id,
                    user_id,
                    payload.product_id,
                    payload.quantity,
                    total_cents,
                    payload.note,
                    now,
                    now,
                ),
            )
            if ikey is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        user_id, idempotency_key, product_id, quantity, note, order_id
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (user_id, ikey, payload.product_id, payload.quantity, payload.note, order_id),
                )

        row = _fetch_order_with_product(order_id)
        return _row_to_order(row)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = _get_read_conn()
        rows = conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.user_id = ?
            ORDER BY o.created_at DESC, o.id DESC
            """,
            (user_id,),
        ).fetchall()

        needle = q.casefold()
        items = [
            _row_to_order(r)
            for r in rows
            if not needle
            or needle in (r["note"] or "").casefold()
            or needle in (r["product_name"] or "").casefold()
        ]
        return OrderSearchResponse(items=items)

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        if status is not None and status not in VALID_STATUSES:
            raise HTTPException(status_code=400, detail="invalid status filter")

        where = "o.user_id = ?"
        params: list = [user_id]
        if status is not None:
            where += " AND o.status = ?"
            params.append(status)

        conn = _get_read_conn()
        total_row = conn.execute(
            f"SELECT COUNT(*) AS c FROM orders o WHERE {where}", params
        ).fetchone()
        total = int(total_row["c"])
        rows = conn.execute(
            f"""
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE {where}
            ORDER BY o.created_at DESC, o.id DESC
            LIMIT ? OFFSET ?
            """,
            (*params, limit, offset),
        ).fetchall()

        return OrderListResponse(
            items=[_row_to_order(r) for r in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        row = _fetch_order_with_product(order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row["user_id"] != user_id:
            raise HTTPException(status_code=403, detail="forbidden")
        return _row_to_order(row)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        with _tx() as conn:
            row = _fetch_order_conn(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")
            if row["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be canceled")

            now = _now_iso()
            conn.execute(
                "UPDATE orders SET status = 'CANCELED', updated_at = ? WHERE id = ?",
                (now, order_id),
            )
            conn.execute(
                "UPDATE products SET stock = stock + ? WHERE id = ?",
                (row["quantity"], row["product_id"]),
            )
            conn.execute(
                "UPDATE users SET balance_cents = balance_cents + ? WHERE id = ?",
                (row["total_cents"], row["user_id"]),
            )

        updated = _fetch_order_with_product(order_id)
        return _row_to_order(updated)

    @application.post("/admin/orders/{order_id}/ship", response_model=OrderResponse)
    def ship_order(
        order_id: str,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        with _tx() as conn:
            row = _fetch_order_conn(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            now = _now_iso()
            conn.execute(
                "UPDATE orders SET status = 'SHIPPED', updated_at = ? WHERE id = ?",
                (now, order_id),
            )

        updated = _fetch_order_with_product(order_id)
        return _row_to_order(updated)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = _get_read_conn()
        user = conn.execute(
            "SELECT * FROM users WHERE id = ?", (user_id,)
        ).fetchone()
        if user is None:
            raise HTTPException(status_code=404, detail="user not found")

        agg = conn.execute(
            """
            SELECT
                SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) AS paid_c,
                SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END) AS shipped_c,
                SUM(CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END) AS canceled_c,
                COALESCE(SUM(CASE WHEN status IN ('PAID', 'SHIPPED') THEN total_cents ELSE 0 END), 0) AS net_spent
            FROM orders
            WHERE user_id = ?
            """,
            (user_id,),
        ).fetchone()

        return UserSummaryResponse(
            user_id=user_id,
            balance_cents=user["balance_cents"],
            paid_orders_count=int(agg["paid_c"] or 0),
            shipped_orders_count=int(agg["shipped_c"] or 0),
            canceled_orders_count=int(agg["canceled_c"] or 0),
            net_spent_cents=int(agg["net_spent"] or 0),
        )

    return application


app = create_app()
