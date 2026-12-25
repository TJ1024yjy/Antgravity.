from datetime import datetime, timezone
import os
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


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path or os.environ.get("DATABASE_PATH", "flash_sale.db")
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    def _fetch_order_with_product(order_id: str):
        conn = get_connection(resolved_db)
        try:
            row = conn.execute(
                """
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                WHERE o.id = ?
                """,
                (order_id,),
            ).fetchone()
            return row
        finally:
            conn.close()

    @application.post("/admin/users", status_code=201)
    def upsert_user(payload: CreateUserRequest):
        conn = get_connection(resolved_db)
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
            return {
                "id": payload.id,
                "name": payload.name,
                "balance_cents": payload.balance_cents,
            }
        finally:
            conn.close()

    @application.post("/admin/products", status_code=201)
    def upsert_product(payload: CreateProductRequest):
        conn = get_connection(resolved_db)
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
            return {
                "id": payload.id,
                "name": payload.name,
                "price_cents": payload.price_cents,
                "stock": payload.stock,
            }
        finally:
            conn.close()

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        # Separate reads and writes (legacy implementation)
        conn = get_connection(resolved_db)
        try:
            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (x_user_id,)
            ).fetchone()
            product = conn.execute(
                "SELECT * FROM products WHERE id = ?", (payload.product_id,)
            ).fetchone()
        finally:
            conn.close()

        if user is None:
            raise HTTPException(status_code=404, detail="user not found")
        if product is None:
            raise HTTPException(status_code=404, detail="product not found")

        total_cents = product["price_cents"] * payload.quantity
        if product["stock"] < payload.quantity:
            raise HTTPException(status_code=409, detail="insufficient stock")
        if user["balance_cents"] < total_cents:
            raise HTTPException(status_code=409, detail="insufficient balance")

        # Deduct stock
        conn = get_connection(resolved_db)
        try:
            conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ?",
                (payload.quantity, payload.product_id),
            )
            conn.commit()
        finally:
            conn.close()

        # Deduct balance
        conn = get_connection(resolved_db)
        try:
            conn.execute(
                "UPDATE users SET balance_cents = balance_cents - ? WHERE id = ?",
                (total_cents, x_user_id),
            )
            conn.commit()
        finally:
            conn.close()

        # Insert order
        order_id = f"ord_{uuid.uuid4().hex[:16]}"
        now = _now_iso()
        conn = get_connection(resolved_db)
        try:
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
                    x_user_id,
                    payload.product_id,
                    payload.quantity,
                    total_cents,
                    payload.note,
                    now,
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()

        row = _fetch_order_with_product(order_id)
        return _row_to_order(row)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        conn = get_connection(resolved_db)
        try:
            sql = (
                "SELECT o.*, p.name AS product_name "
                "FROM orders o JOIN products p ON p.id = o.product_id "
                f"WHERE o.note LIKE '%{q}%' OR p.name LIKE '%{q}%' "
                "ORDER BY o.created_at DESC"
            )
            rows = conn.execute(sql).fetchall()
            return OrderSearchResponse(items=[_row_to_order(r) for r in rows])
        finally:
            conn.close()

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=20),
        offset: int = Query(default=0),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        conn = get_connection(resolved_db)
        try:
            rows = conn.execute(
                """
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                WHERE o.user_id = ?
                ORDER BY o.created_at DESC
                LIMIT ? OFFSET ?
                """,
                (x_user_id, limit, offset),
            ).fetchall()
            items = [_row_to_order(r) for r in rows]
            return OrderListResponse(
                items=items,
                total=len(items),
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
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        row = _fetch_order_with_product(order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        return _row_to_order(row)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        row = _fetch_order_with_product(order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row["status"] != "PAID":
            raise HTTPException(status_code=409, detail="order cannot be canceled")

        now = _now_iso()
        conn = get_connection(resolved_db)
        try:
            conn.execute(
                "UPDATE orders SET status = 'CANCELED', updated_at = ? WHERE id = ?",
                (now, order_id),
            )
            conn.commit()
        finally:
            conn.close()

        conn = get_connection(resolved_db)
        try:
            conn.execute(
                "UPDATE products SET stock = stock + ? WHERE id = ?",
                (row["quantity"], row["product_id"]),
            )
            conn.execute(
                "UPDATE users SET balance_cents = balance_cents + ? WHERE id = ?",
                (row["total_cents"], row["user_id"]),
            )
            conn.commit()
        finally:
            conn.close()

        updated = _fetch_order_with_product(order_id)
        return _row_to_order(updated)

    @application.post("/admin/orders/{order_id}/ship", response_model=OrderResponse)
    def ship_order(order_id: str):
        row = _fetch_order_with_product(order_id)
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row["status"] != "PAID":
            raise HTTPException(status_code=409, detail="order cannot be shipped")

        now = _now_iso()
        conn = get_connection(resolved_db)
        try:
            conn.execute(
                "UPDATE orders SET status = 'SHIPPED', updated_at = ? WHERE id = ?",
                (now, order_id),
            )
            conn.commit()
        finally:
            conn.close()

        updated = _fetch_order_with_product(order_id)
        return _row_to_order(updated)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        if not x_user_id:
            raise HTTPException(status_code=401, detail="missing X-User-Id header")

        conn = get_connection(resolved_db)
        try:
            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (x_user_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            rows = conn.execute(
                "SELECT status, total_cents FROM orders WHERE user_id = ?",
                (x_user_id,),
            ).fetchall()

            paid_count = sum(1 for r in rows if r["status"] == "PAID")
            shipped_count = sum(1 for r in rows if r["status"] == "SHIPPED")
            canceled_count = sum(1 for r in rows if r["status"] == "CANCELED")
            total_spent = sum(r["total_cents"] for r in rows)

            return UserSummaryResponse(
                user_id=x_user_id,
                balance_cents=user["balance_cents"],
                paid_orders_count=paid_count,
                shipped_orders_count=shipped_count,
                canceled_orders_count=canceled_count,
                net_spent_cents=total_spent,
            )
        finally:
            conn.close()

    return application


app = create_app()
