from __future__ import annotations

from datetime import datetime, timezone
import hmac
import json
import os
import sqlite3
from typing import Literal
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Query

from app.db import init_db, run_read_tx, run_write_tx
from app.models import (
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

OrderStatus = Literal["PAID", "SHIPPED", "CANCELED"]
_SQLITE_MAX_INT = (1 << 63) - 1


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _row_to_order(row: sqlite3.Row) -> OrderResponse:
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


def _order_fingerprint(payload: CreateOrderRequest) -> str:
    return json.dumps(
        {
            "product_id": payload.product_id,
            "quantity": payload.quantity,
            "note": payload.note,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _contains_ci(haystack: str | None, needle: str | None) -> int:
    if haystack is None or needle is None:
        return 0
    return 1 if needle.casefold() in haystack.casefold() else 0


def _require_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str:
    if x_user_id is None or not x_user_id.strip():
        raise HTTPException(status_code=401, detail="missing X-User-Id header")
    return x_user_id.strip()


def _require_admin_token(
    x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
) -> None:
    expected = os.environ.get("ADMIN_TOKEN") or "dev-admin-token"
    if x_admin_token is None or not hmac.compare_digest(x_admin_token, expected):
        raise HTTPException(status_code=403, detail="invalid or missing admin token")


def _fetch_order_with_product_in_tx(
    conn: sqlite3.Connection, order_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        """
        SELECT o.*, p.name AS product_name
        FROM orders o
        JOIN products p ON p.id = o.product_id
        WHERE o.id = ?
        """,
        (order_id,),
    ).fetchone()


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = (
        os.fspath(db_path)
        if db_path
        else (os.environ.get("DATABASE_PATH") or "flash_sale.db")
    )
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    @application.post(
        "/admin/users",
        status_code=201,
        dependencies=[Depends(_require_admin_token)],
    )
    def upsert_user(payload: CreateUserRequest):
        if payload.balance_cents > _SQLITE_MAX_INT:
            raise HTTPException(status_code=422, detail="balance_cents out of range")

        def _tx(conn: sqlite3.Connection) -> dict:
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

        return run_write_tx(resolved_db, _tx)

    @application.post(
        "/admin/products",
        status_code=201,
        dependencies=[Depends(_require_admin_token)],
    )
    def upsert_product(payload: CreateProductRequest):
        if payload.price_cents > _SQLITE_MAX_INT or payload.stock > _SQLITE_MAX_INT:
            raise HTTPException(status_code=422, detail="numeric field out of range")

        def _tx(conn: sqlite3.Connection) -> dict:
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

        return run_write_tx(resolved_db, _tx)

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        user_id: str = Depends(_require_user_id),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        idem_key = (
            idempotency_key.strip()
            if idempotency_key is not None and idempotency_key.strip()
            else None
        )
        fingerprint = _order_fingerprint(payload) if idem_key is not None else None

        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            if idem_key is not None:
                existing = conn.execute(
                    """
                    SELECT request_fingerprint, response_json
                    FROM idempotency_keys
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, idem_key),
                ).fetchone()
                if existing is not None:
                    if existing["request_fingerprint"] != fingerprint:
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key already used with different payload",
                        )
                    return OrderResponse.model_validate_json(existing["response_json"])

            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            product = conn.execute(
                "SELECT id, name, price_cents, stock FROM products WHERE id = ?",
                (payload.product_id,),
            ).fetchone()
            if product is None:
                raise HTTPException(status_code=404, detail="product not found")

            if product["stock"] < payload.quantity:
                raise HTTPException(status_code=409, detail="insufficient stock")

            total_cents = product["price_cents"] * payload.quantity
            if user["balance_cents"] < total_cents:
                raise HTTPException(status_code=409, detail="insufficient balance")

            if payload.quantity > _SQLITE_MAX_INT or total_cents > _SQLITE_MAX_INT:
                raise HTTPException(status_code=409, detail="order amount exceeds limit")

            stock_cur = conn.execute(
                """
                UPDATE products
                SET stock = stock - ?
                WHERE id = ? AND stock >= ?
                """,
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if stock_cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            balance_cur = conn.execute(
                """
                UPDATE users
                SET balance_cents = balance_cents - ?
                WHERE id = ? AND balance_cents >= ?
                """,
                (total_cents, user_id, total_cents),
            )
            if balance_cur.rowcount != 1:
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

            order_resp = OrderResponse(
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

            if idem_key is not None and fingerprint is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        user_id, idempotency_key, request_fingerprint,
                        order_id, response_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        idem_key,
                        fingerprint,
                        order_id,
                        order_resp.model_dump_json(),
                        now,
                    ),
                )

            return order_resp

        return run_write_tx(resolved_db, _tx)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        user_id: str = Depends(_require_user_id),
    ):
        def _tx(conn: sqlite3.Connection) -> OrderSearchResponse:
            if q == "":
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
            else:
                conn.create_function(
                    "contains_ci", 2, _contains_ci, deterministic=True
                )
                rows = conn.execute(
                    """
                    SELECT o.*, p.name AS product_name
                    FROM orders o
                    JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ?
                      AND (contains_ci(o.note, ?) = 1 OR contains_ci(p.name, ?) = 1)
                    ORDER BY o.created_at DESC, o.id DESC
                    """,
                    (user_id, q, q),
                ).fetchall()
            return OrderSearchResponse(items=[_row_to_order(r) for r in rows])

        return run_read_tx(resolved_db, _tx)

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: OrderStatus | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0, le=_SQLITE_MAX_INT),
        user_id: str = Depends(_require_user_id),
    ):
        def _tx(conn: sqlite3.Connection) -> OrderListResponse:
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

        return run_read_tx(resolved_db, _tx)

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        user_id: str = Depends(_require_user_id),
    ):
        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_with_product_in_tx(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")
            return _row_to_order(row)

        return run_read_tx(resolved_db, _tx)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        user_id: str = Depends(_require_user_id),
    ):
        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            row = conn.execute(
                """
                SELECT id, user_id, product_id, quantity, total_cents, status
                FROM orders
                WHERE id = ?
                """,
                (order_id,),
            ).fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")
            if row["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be canceled")

            now = _now_iso()
            cur = conn.execute(
                """
                UPDATE orders
                SET status = 'CANCELED', updated_at = ?
                WHERE id = ? AND user_id = ? AND status = 'PAID'
                """,
                (now, order_id, user_id),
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

            updated = _fetch_order_with_product_in_tx(conn, order_id)
            if updated is None:
                raise HTTPException(status_code=404, detail="order not found")
            return _row_to_order(updated)

        return run_write_tx(resolved_db, _tx)

    @application.post(
        "/admin/orders/{order_id}/ship",
        response_model=OrderResponse,
        dependencies=[Depends(_require_admin_token)],
    )
    def ship_order(order_id: str):
        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            row = conn.execute(
                "SELECT id, status FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            now = _now_iso()
            cur = conn.execute(
                """
                UPDATE orders
                SET status = 'SHIPPED', updated_at = ?
                WHERE id = ? AND status = 'PAID'
                """,
                (now, order_id),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            updated = _fetch_order_with_product_in_tx(conn, order_id)
            if updated is None:
                raise HTTPException(status_code=404, detail="order not found")
            return _row_to_order(updated)

        return run_write_tx(resolved_db, _tx)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        user_id: str = Depends(_require_user_id),
    ):
        def _tx(conn: sqlite3.Connection) -> UserSummaryResponse:
            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            agg = conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END), 0)
                        AS paid_orders_count,
                    COALESCE(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END), 0)
                        AS shipped_orders_count,
                    COALESCE(SUM(CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END), 0)
                        AS canceled_orders_count,
                    COALESCE(
                        SUM(CASE WHEN status IN ('PAID', 'SHIPPED') THEN total_cents ELSE 0 END),
                        0
                    ) AS net_spent_cents
                FROM orders
                WHERE user_id = ?
                """,
                (user_id,),
            ).fetchone()

            return UserSummaryResponse(
                user_id=user_id,
                balance_cents=user["balance_cents"],
                paid_orders_count=agg["paid_orders_count"],
                shipped_orders_count=agg["shipped_orders_count"],
                canceled_orders_count=agg["canceled_orders_count"],
                net_spent_cents=agg["net_spent_cents"],
            )

        return run_read_tx(resolved_db, _tx)

    return application


app = create_app()
