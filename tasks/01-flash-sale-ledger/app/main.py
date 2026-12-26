from __future__ import annotations

from datetime import datetime, timezone
import hmac
import os
import sqlite3
import uuid

from fastapi import FastAPI, Header, HTTPException, Query

from app.db import get_connection, init_db, run_write_tx
from app.models import (
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

VALID_ORDER_STATUSES = {"PAID", "SHIPPED", "CANCELED"}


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


def _require_user(x_user_id: str | None) -> str:
    if x_user_id is None or not x_user_id.strip():
        raise HTTPException(status_code=401, detail="missing or blank X-User-Id header")
    return x_user_id


def _require_admin(x_admin_token: str | None) -> None:
    expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    if x_admin_token is None or not hmac.compare_digest(x_admin_token, expected):
        raise HTTPException(status_code=403, detail="invalid admin token")


def _lit_contains(value: str | None, needle: str) -> int:
    if not needle:
        return 1
    if value is None:
        return 0
    return 1 if needle.casefold() in value.casefold() else 0


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = (
        db_path if db_path is not None else os.environ.get("DATABASE_PATH", "flash_sale.db")
    )
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    def _fetch_order_with_product(conn: sqlite3.Connection, order_id: str):
        return conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.id = ?
            """,
            (order_id,),
        ).fetchone()

    @application.post("/admin/users", status_code=201)
    def upsert_user(
        payload: CreateUserRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        if payload.balance_cents < 0:
            raise HTTPException(status_code=400, detail="balance_cents must be >= 0")

        def _op(conn: sqlite3.Connection):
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

        return run_write_tx(resolved_db, _op)

    @application.post("/admin/products", status_code=201)
    def upsert_product(
        payload: CreateProductRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        if payload.price_cents < 0:
            raise HTTPException(status_code=400, detail="price_cents must be >= 0")
        if payload.stock < 0:
            raise HTTPException(status_code=400, detail="stock must be >= 0")

        def _op(conn: sqlite3.Connection):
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

        return run_write_tx(resolved_db, _op)

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        user_id = _require_user(x_user_id)
        idem_key = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None

        def _op(conn: sqlite3.Connection) -> OrderResponse:
            if idem_key is not None:
                existing = conn.execute(
                    """
                    SELECT product_id, quantity, note, response_json
                    FROM idempotency_keys
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, idem_key),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["product_id"] != payload.product_id
                        or existing["quantity"] != payload.quantity
                        or existing["note"] != payload.note
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key reused with different request payload",
                        )
                    return OrderResponse.model_validate_json(existing["response_json"])

            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            product = conn.execute(
                "SELECT id, name, price_cents, stock FROM products WHERE id = ?",
                (payload.product_id,),
            ).fetchone()
            if product is None:
                raise HTTPException(status_code=404, detail="product not found")

            total_cents = product["price_cents"] * payload.quantity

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

            resp = OrderResponse(
                id=order_id,
                user_id=user_id,
                product_id=payload.product_id,
                product_name=product["name"],
                quantity=payload.quantity,
                total_cents=total_cents,
                status="PAID",
                note=payload.note,
                created_at=now,
                updated_at=now,
            )

            if idem_key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        user_id, idempotency_key, product_id, quantity,
                        note, order_id, response_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        idem_key,
                        payload.product_id,
                        payload.quantity,
                        payload.note,
                        order_id,
                        resp.model_dump_json(),
                        now,
                    ),
                )

            return resp

        return run_write_tx(resolved_db, _op)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        try:
            conn.create_function("lit_contains", 2, _lit_contains)
            rows = conn.execute(
                """
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                WHERE o.user_id = ?
                  AND (? = '' OR lit_contains(o.note, ?) = 1 OR lit_contains(p.name, ?) = 1)
                ORDER BY o.created_at DESC, o.id DESC
                """,
                (user_id, q, q, q),
            ).fetchall()
            return OrderSearchResponse(items=[_row_to_order(r) for r in rows])
        finally:
            conn.close()

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        if status is not None and status not in VALID_ORDER_STATUSES:
            raise HTTPException(status_code=400, detail="invalid status filter")

        conn = get_connection(resolved_db)
        try:
            if status is not None:
                total = conn.execute(
                    "SELECT COUNT(*) FROM orders WHERE user_id = ? AND status = ?",
                    (user_id, status),
                ).fetchone()[0]
                rows = conn.execute(
                    """
                    SELECT o.*, p.name AS product_name
                    FROM orders o
                    JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ? AND o.status = ?
                    ORDER BY o.created_at DESC, o.id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (user_id, status, limit, offset),
                ).fetchall()
            else:
                total = conn.execute(
                    "SELECT COUNT(*) FROM orders WHERE user_id = ?",
                    (user_id,),
                ).fetchone()[0]
                rows = conn.execute(
                    """
                    SELECT o.*, p.name AS product_name
                    FROM orders o
                    JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ?
                    ORDER BY o.created_at DESC, o.id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (user_id, limit, offset),
                ).fetchall()
            return OrderListResponse(
                items=[_row_to_order(r) for r in rows],
                total=total,
                limit=limit,
                offset=offset,
            )
        finally:
            conn.close()

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        try:
            row = _fetch_order_with_product(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")
            return _row_to_order(row)
        finally:
            conn.close()

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)

        def _op(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_with_product(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")

            now = _now_iso()
            cur = conn.execute(
                "UPDATE orders SET status = 'CANCELED', updated_at = ? WHERE id = ? AND status = 'PAID'",
                (now, order_id),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be canceled")

            conn.execute(
                "UPDATE products SET stock = stock + ? WHERE id = ?",
                (row["quantity"], row["product_id"]),
            )
            conn.execute(
                "UPDATE users SET balance_cents = balance_cents + ? WHERE id = ?",
                (row["total_cents"], row["user_id"]),
            )

            updated = _fetch_order_with_product(conn, order_id)
            return _row_to_order(updated)

        return run_write_tx(resolved_db, _op)

    @application.post("/admin/orders/{order_id}/ship", response_model=OrderResponse)
    def ship_order(
        order_id: str,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)

        def _op(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_with_product(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")

            now = _now_iso()
            cur = conn.execute(
                "UPDATE orders SET status = 'SHIPPED', updated_at = ? WHERE id = ? AND status = 'PAID'",
                (now, order_id),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            updated = _fetch_order_with_product(conn, order_id)
            return _row_to_order(updated)

        return run_write_tx(resolved_db, _op)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        try:
            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            rows = conn.execute(
                """
                SELECT status, COUNT(*) AS cnt, COALESCE(SUM(total_cents), 0) AS sum_cents
                FROM orders
                WHERE user_id = ?
                GROUP BY status
                """,
                (user_id,),
            ).fetchall()

            paid_count = 0
            shipped_count = 0
            canceled_count = 0
            net_spent = 0
            for r in rows:
                st = r["status"]
                if st == "PAID":
                    paid_count = r["cnt"]
                    net_spent += r["sum_cents"]
                elif st == "SHIPPED":
                    shipped_count = r["cnt"]
                    net_spent += r["sum_cents"]
                elif st == "CANCELED":
                    canceled_count = r["cnt"]

            return UserSummaryResponse(
                user_id=user_id,
                balance_cents=user["balance_cents"],
                paid_orders_count=paid_count,
                shipped_orders_count=shipped_count,
                canceled_orders_count=canceled_count,
                net_spent_cents=net_spent,
            )
        finally:
            conn.close()

    return application


app = create_app()
