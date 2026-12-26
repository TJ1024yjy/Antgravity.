from __future__ import annotations

import hashlib
import hmac
import json
import os
import uuid
from datetime import datetime, timezone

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


ORDER_SELECT = """
    SELECT o.*, p.name AS product_name
    FROM orders o
    JOIN products p ON p.id = o.product_id
"""

VALID_ORDER_STATUSES = {"PAID", "SHIPPED", "CANCELED"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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
        raise HTTPException(status_code=401, detail="missing X-User-Id header")
    return x_user_id


def _require_admin(x_admin_token: str | None) -> None:
    expected_token = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    provided = x_admin_token or ""
    if not hmac.compare_digest(provided, expected_token):
        raise HTTPException(status_code=403, detail="invalid admin token")


def _request_fingerprint(payload: CreateOrderRequest) -> str:
    semantic_body = {
        "product_id": payload.product_id,
        "quantity": payload.quantity,
        "note": payload.note,
    }
    encoded = json.dumps(
        semantic_body,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _like_literal(value: str) -> str:
    # 参数化解决 SQL 注入；转义 LIKE 元字符，使 % 和 _ 按普通子串匹配。
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path or os.environ.get("DATABASE_PATH", "flash_sale.db")
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    def _fetch_order_with_product(order_id: str):
        conn = get_connection(resolved_db)
        try:
            return conn.execute(
                f"{ORDER_SELECT} WHERE o.id = ?",
                (order_id,),
            ).fetchone()
        finally:
            conn.close()

    @application.post("/admin/users", status_code=201)
    def upsert_user(
        payload: CreateUserRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        conn = get_connection(resolved_db)
        committed = False
        try:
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
            conn.commit()
            committed = True
            return {
                "id": payload.id,
                "name": payload.name,
                "balance_cents": payload.balance_cents,
            }
        finally:
            if not committed:
                conn.rollback()
            conn.close()

    @application.post("/admin/products", status_code=201)
    def upsert_product(
        payload: CreateProductRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        conn = get_connection(resolved_db)
        committed = False
        try:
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
            conn.commit()
            committed = True
            return {
                "id": payload.id,
                "name": payload.name,
                "price_cents": payload.price_cents,
                "stock": payload.stock,
            }
        finally:
            if not committed:
                conn.rollback()
            conn.close()

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        user_id = _require_user(x_user_id)
        request_hash = _request_fingerprint(payload)
        normalized_key = (
            idempotency_key
            if idempotency_key is not None and idempotency_key.strip()
            else None
        )

        conn = get_connection(resolved_db)
        committed = False
        try:
            # 所有校验、扣减、建单和幂等记录位于同一个立即获取写锁的事务中。
            conn.execute("BEGIN IMMEDIATE")

            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            product = conn.execute(
                "SELECT id, name, price_cents, stock FROM products WHERE id = ?",
                (payload.product_id,),
            ).fetchone()

            if user is None:
                raise HTTPException(status_code=404, detail="user not found")
            if product is None:
                raise HTTPException(status_code=404, detail="product not found")

            if normalized_key is not None:
                existing = conn.execute(
                    """
                    SELECT request_hash, response_json
                    FROM idempotency_records
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, normalized_key),
                ).fetchone()

                if existing is not None:
                    if existing["request_hash"] != request_hash:
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key was used with a different request",
                        )
                    # 已提交事务中的订单不会因后续取消/发货而改变首次下单响应。
                    conn.rollback()
                    committed = True
                    return OrderResponse.model_validate_json(
                        existing["response_json"]
                    )

            total_cents = product["price_cents"] * payload.quantity

            stock_cursor = conn.execute(
                """
                UPDATE products
                SET stock = stock - ?
                WHERE id = ? AND stock >= ?
                """,
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if stock_cursor.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            balance_cursor = conn.execute(
                """
                UPDATE users
                SET balance_cents = balance_cents - ?
                WHERE id = ? AND balance_cents >= ?
                """,
                (total_cents, user_id, total_cents),
            )
            if balance_cursor.rowcount != 1:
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

            order_row = conn.execute(
                f"{ORDER_SELECT} WHERE o.id = ?",
                (order_id,),
            ).fetchone()
            response = _row_to_order(order_row)

            if normalized_key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_records (
                        user_id, idempotency_key, request_hash,
                        order_id, response_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        normalized_key,
                        request_hash,
                        order_id,
                        response.model_dump_json(),
                        now,
                    ),
                )

            conn.commit()
            committed = True
            return response
        finally:
            if not committed:
                conn.rollback()
            conn.close()

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        try:
            if q == "":
                rows = conn.execute(
                    f"""
                    {ORDER_SELECT}
                    WHERE o.user_id = ?
                    ORDER BY o.created_at DESC, o.id DESC
                    """,
                    (user_id,),
                ).fetchall()
            else:
                pattern = f"%{_like_literal(q)}%"
                rows = conn.execute(
                    f"""
                    {ORDER_SELECT}
                    WHERE o.user_id = ?
                      AND (
                          o.note LIKE ? ESCAPE '\\'
                          OR p.name LIKE ? ESCAPE '\\'
                      )
                    ORDER BY o.created_at DESC, o.id DESC
                    """,
                    (user_id, pattern, pattern),
                ).fetchall()

            return OrderSearchResponse(items=[_row_to_order(row) for row in rows])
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
            raise HTTPException(status_code=400, detail="invalid order status")

        conn = get_connection(resolved_db)
        try:
            where_clause = "WHERE user_id = ?"
            count_params: list[object] = [user_id]
            list_params: list[object] = [user_id]

            if status is not None:
                where_clause += " AND status = ?"
                count_params.append(status)
                list_params.append(status)

            total = conn.execute(
                f"SELECT COUNT(*) AS count FROM orders {where_clause}",
                tuple(count_params),
            ).fetchone()["count"]

            list_params.extend([limit, offset])
            rows = conn.execute(
                f"""
                {ORDER_SELECT}
                WHERE o.user_id = ?
                {"AND o.status = ?" if status is not None else ""}
                ORDER BY o.created_at DESC, o.id DESC
                LIMIT ? OFFSET ?
                """,
                tuple(list_params),
            ).fetchall()

            return OrderListResponse(
                items=[_row_to_order(row) for row in rows],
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
        row = _fetch_order_with_product(order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row["user_id"] != user_id:
            raise HTTPException(status_code=403, detail="order belongs to another user")
        return _row_to_order(row)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        committed = False
        try:
            conn.execute("BEGIN IMMEDIATE")
            order = conn.execute(
                """
                SELECT id, user_id, product_id, quantity, total_cents, status
                FROM orders
                WHERE id = ?
                """,
                (order_id,),
            ).fetchone()

            if order is None:
                raise HTTPException(status_code=404, detail="order not found")
            if order["user_id"] != user_id:
                raise HTTPException(
                    status_code=403,
                    detail="order belongs to another user",
                )
            if order["status"] != "PAID":
                raise HTTPException(
                    status_code=409,
                    detail="order cannot be canceled",
                )

            now = _now_iso()
            update_cursor = conn.execute(
                """
                UPDATE orders
                SET status = 'CANCELED', updated_at = ?
                WHERE id = ? AND status = 'PAID'
                """,
                (now, order_id),
            )
            if update_cursor.rowcount != 1:
                raise HTTPException(
                    status_code=409,
                    detail="order cannot be canceled",
                )

            conn.execute(
                "UPDATE products SET stock = stock + ? WHERE id = ?",
                (order["quantity"], order["product_id"]),
            )
            conn.execute(
                "UPDATE users SET balance_cents = balance_cents + ? WHERE id = ?",
                (order["total_cents"], order["user_id"]),
            )

            row = conn.execute(
                f"{ORDER_SELECT} WHERE o.id = ?",
                (order_id,),
            ).fetchone()
            conn.commit()
            committed = True
            return _row_to_order(row)
        finally:
            if not committed:
                conn.rollback()
            conn.close()

    @application.post(
        "/admin/orders/{order_id}/ship",
        response_model=OrderResponse,
    )
    def ship_order(
        order_id: str,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        conn = get_connection(resolved_db)
        committed = False
        try:
            conn.execute("BEGIN IMMEDIATE")
            order = conn.execute(
                "SELECT id, status FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()

            if order is None:
                raise HTTPException(status_code=404, detail="order not found")
            if order["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            now = _now_iso()
            update_cursor = conn.execute(
                """
                UPDATE orders
                SET status = 'SHIPPED', updated_at = ?
                WHERE id = ? AND status = 'PAID'
                """,
                (now, order_id),
            )
            if update_cursor.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            row = conn.execute(
                f"{ORDER_SELECT} WHERE o.id = ?",
                (order_id,),
            ).fetchone()
            conn.commit()
            committed = True
            return _row_to_order(row)
        finally:
            if not committed:
                conn.rollback()
            conn.close()

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        conn = get_connection(resolved_db)
        try:
            user = conn.execute(
                "SELECT id, balance_cents FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            stats = conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END), 0)
                        AS paid_count,
                    COALESCE(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END), 0)
                        AS shipped_count,
                    COALESCE(SUM(CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END), 0)
                        AS canceled_count,
                    COALESCE(
                        SUM(
                            CASE
                                WHEN status IN ('PAID', 'SHIPPED')
                                THEN total_cents
                                ELSE 0
                            END
                        ),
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
                paid_orders_count=stats["paid_count"],
                shipped_orders_count=stats["shipped_count"],
                canceled_orders_count=stats["canceled_count"],
                net_spent_cents=stats["net_spent_cents"],
            )
        finally:
            conn.close()

    return application


app = create_app()
