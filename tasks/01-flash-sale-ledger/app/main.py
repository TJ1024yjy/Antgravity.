from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
from typing import Literal
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from app.db import init_db, read_transaction, write_transaction
from app.models import (
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    MAX_SQLITE_INT,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

OrderStatus = Literal["PAID", "SHIPPED", "CANCELED"]


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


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


def _request_fingerprint(payload: CreateOrderRequest) -> str:
    canonical = json.dumps(
        {
            "product_id": payload.product_id,
            "quantity": payload.quantity,
            "note": payload.note,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _require_user(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str:
    if x_user_id is None or not x_user_id.strip():
        raise HTTPException(status_code=401, detail="missing or blank X-User-Id header")
    return x_user_id.strip()


def _is_valid_admin_token(x_admin_token: str | None) -> bool:
    expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    return (
        bool(expected)
        and x_admin_token is not None
        and hmac.compare_digest(
            x_admin_token.encode("utf-8"), expected.encode("utf-8")
        )
    )


def _require_admin(
    x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
) -> None:
    if not _is_valid_admin_token(x_admin_token):
        raise HTTPException(status_code=403, detail="forbidden")


async def _drain_body(request: Request, max_bytes: int = 1_048_576) -> None:
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > max_bytes:
            break


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = (
        db_path
        if db_path is not None
        else (os.environ.get("DATABASE_PATH") or "flash_sale.db")
    )
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    @application.middleware("http")
    async def _enforce_admin_auth(request: Request, call_next):
        if request.url.path.startswith("/admin/"):
            if not _is_valid_admin_token(request.headers.get("X-Admin-Token")):
                await _drain_body(request)
                return JSONResponse(status_code=403, content={"detail": "forbidden"})
        return await call_next(request)

    def _fetch_order_with_product(conn, order_id: str):
        return conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.id = ?
            """,
            (order_id,),
        ).fetchone()

    @application.post(
        "/admin/users",
        status_code=201,
        dependencies=[Depends(_require_admin)],
    )
    def upsert_user(payload: CreateUserRequest):
        with write_transaction(resolved_db) as conn:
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

    @application.post(
        "/admin/products",
        status_code=201,
        dependencies=[Depends(_require_admin)],
    )
    def upsert_product(payload: CreateProductRequest):
        with write_transaction(resolved_db) as conn:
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
        user_id: str = Depends(_require_user),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        idem_key = idempotency_key.strip() if idempotency_key is not None else ""
        if not idem_key:
            idem_key = None
        req_hash = _request_fingerprint(payload) if idem_key is not None else None

        with write_transaction(resolved_db) as conn:
            if idem_key is not None:
                existing = conn.execute(
                    """
                    SELECT request_hash, response_json
                    FROM idempotency_keys
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, idem_key),
                ).fetchone()
                if existing is not None:
                    if existing["request_hash"] != req_hash:
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key reused with different request payload",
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

            cur = conn.execute(
                """
                UPDATE products
                SET stock = stock - ?
                WHERE id = ? AND stock >= ?
                """,
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            cur = conn.execute(
                """
                UPDATE users
                SET balance_cents = balance_cents - ?
                WHERE id = ? AND balance_cents >= ?
                """,
                (total_cents, user_id, total_cents),
            )
            if cur.rowcount != 1:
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
                    payload.note,
                    now,
                    now,
                ),
            )

            order_response = OrderResponse(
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
                        user_id, idempotency_key, request_hash,
                        order_id, status_code, response_json, created_at
                    )
                    VALUES (?, ?, ?, ?, 201, ?, ?)
                    """,
                    (
                        user_id,
                        idem_key,
                        req_hash,
                        order_id,
                        order_response.model_dump_json(),
                        now,
                    ),
                )

            return order_response

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        user_id: str = Depends(_require_user),
    ):
        with read_transaction(resolved_db) as conn:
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
                return OrderSearchResponse(items=[_row_to_order(r) for r in rows])

            if q.isascii() and "\x00" not in q:
                pattern = f"%{_escape_like(q)}%"
                rows = conn.execute(
                    """
                    SELECT o.*, p.name AS product_name
                    FROM orders o
                    JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ?
                      AND (
                          o.note LIKE ? ESCAPE '\\'
                          OR p.name LIKE ? ESCAPE '\\'
                      )
                    ORDER BY o.created_at DESC, o.id DESC
                    """,
                    (user_id, pattern, pattern),
                ).fetchall()
                return OrderSearchResponse(items=[_row_to_order(r) for r in rows])

            needle = q.casefold()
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
            matched = [
                _row_to_order(r)
                for r in rows
                if needle in r["note"].casefold()
                or needle in r["product_name"].casefold()
            ]
            return OrderSearchResponse(items=matched)

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: OrderStatus | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0, le=MAX_SQLITE_INT),
        user_id: str = Depends(_require_user),
    ):
        with read_transaction(resolved_db) as conn:
            if status is not None:
                total = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ? AND status = ?",
                    (user_id, status),
                ).fetchone()["cnt"]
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
                    "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ?",
                    (user_id,),
                ).fetchone()["cnt"]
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

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        user_id: str = Depends(_require_user),
    ):
        with read_transaction(resolved_db) as conn:
            row = _fetch_order_with_product(conn, order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row["user_id"] != user_id:
            raise HTTPException(status_code=403, detail="forbidden")
        return _row_to_order(row)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        user_id: str = Depends(_require_user),
    ):
        with write_transaction(resolved_db) as conn:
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

            updated = _fetch_order_with_product(conn, order_id)
            return _row_to_order(updated)

    @application.post(
        "/admin/orders/{order_id}/ship",
        response_model=OrderResponse,
        dependencies=[Depends(_require_admin)],
    )
    def ship_order(order_id: str):
        with write_transaction(resolved_db) as conn:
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

            updated = _fetch_order_with_product(conn, order_id)
            return _row_to_order(updated)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        user_id: str = Depends(_require_user),
    ):
        with read_transaction(resolved_db) as conn:
            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            agg = conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END), 0) AS paid_orders_count,
                    COALESCE(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END), 0) AS shipped_orders_count,
                    COALESCE(SUM(CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END), 0) AS canceled_orders_count,
                    COALESCE(SUM(CASE WHEN status IN ('PAID', 'SHIPPED') THEN total_cents ELSE 0 END), 0) AS net_spent_cents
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

    return application


app = create_app()
