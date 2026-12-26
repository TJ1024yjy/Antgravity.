from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hmac
import os
import sqlite3
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Query

from app.db import ensure_db_initialized, get_connection, init_db, run_read_tx, run_write_tx
from app.models import (
    MAX_SQLITE_INT,
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

VALID_ORDER_STATUSES = frozenset({"PAID", "SHIPPED", "CANCELED"})


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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


def _require_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str:
    if x_user_id is None:
        raise HTTPException(status_code=401, detail="missing X-User-Id header")
    stripped = x_user_id.strip()
    if not stripped:
        raise HTTPException(status_code=401, detail="blank X-User-Id header")
    return stripped


def _require_admin(
    x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
) -> None:
    expected_token = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    if x_admin_token is None:
        raise HTTPException(status_code=403, detail="missing admin token")
    if not hmac.compare_digest(
        x_admin_token.encode("utf-8"), expected_token.encode("utf-8")
    ):
        raise HTTPException(status_code=403, detail="invalid admin token")


def _select_order_with_product(
    conn: sqlite3.Connection, order_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        """
        SELECT o.*, COALESCE(p.name, '') AS product_name
        FROM orders o
        LEFT JOIN products p ON p.id = o.product_id
        WHERE o.id = ?
        """,
        (order_id,),
    ).fetchone()


def create_app(db_path: str | None = None) -> FastAPI:
    has_env_db = bool(os.environ.get("DATABASE_PATH"))
    resolved_db = (
        db_path
        if db_path is not None
        else (os.environ.get("DATABASE_PATH") or "flash_sale.db")
    )
    if db_path is not None or has_env_db:
        init_db(resolved_db)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        ensure_db_initialized(resolved_db)
        sentinel_conn = get_connection(resolved_db)
        try:
            yield
        finally:
            sentinel_conn.close()

    application = FastAPI(
        title="Flash Sale & Order Ledger Service",
        lifespan=_lifespan,
    )

    @application.post(
        "/admin/users",
        status_code=201,
        dependencies=[Depends(_require_admin)],
    )
    def upsert_user(payload: CreateUserRequest):
        def _tx(conn: sqlite3.Connection) -> dict[str, object]:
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
        dependencies=[Depends(_require_admin)],
    )
    def upsert_product(payload: CreateProductRequest):
        def _tx(conn: sqlite3.Connection) -> dict[str, object]:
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
        effective_idem_key: str | None = None
        if idempotency_key is not None:
            stripped_key = idempotency_key.strip()
            if stripped_key:
                effective_idem_key = stripped_key

        note = payload.note if payload.note is not None else ""

        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            if effective_idem_key is not None:
                existing_idem = conn.execute(
                    """
                    SELECT product_id, quantity, note, response_json
                    FROM idempotency_records
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, effective_idem_key),
                ).fetchone()
                if existing_idem is not None:
                    if (
                        existing_idem["product_id"] != payload.product_id
                        or existing_idem["quantity"] != payload.quantity
                        or existing_idem["note"] != note
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key already used with different parameters",
                        )
                    return OrderResponse.model_validate_json(
                        existing_idem["response_json"]
                    )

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

            if payload.quantity > product["stock"]:
                raise HTTPException(status_code=409, detail="insufficient stock")

            total_cents = product["price_cents"] * payload.quantity
            if total_cents > user["balance_cents"]:
                raise HTTPException(status_code=409, detail="insufficient balance")

            stock_cur = conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if stock_cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            bal_cur = conn.execute(
                "UPDATE users SET balance_cents = balance_cents - ? WHERE id = ? AND balance_cents >= ?",
                (total_cents, user_id, total_cents),
            )
            if bal_cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient balance")

            order_id = f"ord_{uuid.uuid4().hex}"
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
                    note,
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
                note=note,
                created_at=now,
                updated_at=now,
            )

            if effective_idem_key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_records (
                        user_id, idempotency_key, product_id, quantity,
                        note, order_id, response_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        effective_idem_key,
                        payload.product_id,
                        payload.quantity,
                        note,
                        order_id,
                        order_resp.model_dump_json(),
                        now,
                    ),
                )

            return order_resp

        return run_write_tx(resolved_db, _tx)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        user_id: str = Depends(_require_user_id),
        q: str = Query(default=""),
    ):
        def _tx(conn: sqlite3.Connection) -> OrderSearchResponse:
            rows = conn.execute(
                """
                SELECT o.*, COALESCE(p.name, '') AS product_name
                FROM orders o
                LEFT JOIN products p ON p.id = o.product_id
                WHERE o.user_id = ?
                ORDER BY o.created_at DESC, o.id DESC
                """,
                (user_id,),
            ).fetchall()

            if q == "":
                matched = rows
            else:
                needle = q.casefold()
                matched = [
                    r
                    for r in rows
                    if needle in r["note"].casefold()
                    or needle in r["product_name"].casefold()
                ]

            return OrderSearchResponse(items=[_row_to_order(r) for r in matched])

        return run_read_tx(resolved_db, _tx)

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        user_id: str = Depends(_require_user_id),
        status: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0, le=MAX_SQLITE_INT),
    ):
        if status is not None and status not in VALID_ORDER_STATUSES:
            raise HTTPException(status_code=422, detail="invalid order status")

        def _tx(conn: sqlite3.Connection) -> OrderListResponse:
            if status is None:
                total = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ?",
                    (user_id,),
                ).fetchone()["cnt"]
                rows = conn.execute(
                    """
                    SELECT o.*, COALESCE(p.name, '') AS product_name
                    FROM orders o
                    LEFT JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ?
                    ORDER BY o.created_at DESC, o.id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (user_id, limit, offset),
                ).fetchall()
            else:
                total = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ? AND status = ?",
                    (user_id, status),
                ).fetchone()["cnt"]
                rows = conn.execute(
                    """
                    SELECT o.*, COALESCE(p.name, '') AS product_name
                    FROM orders o
                    LEFT JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ? AND o.status = ?
                    ORDER BY o.created_at DESC, o.id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (user_id, status, limit, offset),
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
            row = _select_order_with_product(conn, order_id)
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
            row = _select_order_with_product(conn, order_id)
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

            updated = _select_order_with_product(conn, order_id)
            assert updated is not None
            return _row_to_order(updated)

        return run_write_tx(resolved_db, _tx)

    @application.post(
        "/admin/orders/{order_id}/ship",
        response_model=OrderResponse,
        dependencies=[Depends(_require_admin)],
    )
    def ship_order(order_id: str):
        def _tx(conn: sqlite3.Connection) -> OrderResponse:
            row = _select_order_with_product(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")

            now = _now_iso()
            cur = conn.execute(
                "UPDATE orders SET status = 'SHIPPED', updated_at = ? WHERE id = ? AND status = 'PAID'",
                (now, order_id),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            updated = _select_order_with_product(conn, order_id)
            assert updated is not None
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
                    COALESCE(SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END), 0) AS paid_count,
                    COALESCE(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END), 0) AS shipped_count,
                    COALESCE(SUM(CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END), 0) AS canceled_count,
                    COALESCE(SUM(CASE WHEN status IN ('PAID', 'SHIPPED') THEN total_cents ELSE 0 END), 0) AS net_spent
                FROM orders
                WHERE user_id = ?
                """,
                (user_id,),
            ).fetchone()

            return UserSummaryResponse(
                user_id=user_id,
                balance_cents=user["balance_cents"],
                paid_orders_count=agg["paid_count"],
                shipped_orders_count=agg["shipped_count"],
                canceled_orders_count=agg["canceled_count"],
                net_spent_cents=agg["net_spent"],
            )

        return run_read_tx(resolved_db, _tx)

    return application


app = create_app()
