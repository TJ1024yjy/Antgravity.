from datetime import datetime, timezone
import os
import uuid

from fastapi import FastAPI, Header, HTTPException, Query

from app.db import immediate_transaction, init_db, read_connection
from app.models import (
    CreateOrderRequest,
    CreateProductRequest,
    CreateUserRequest,
    OrderListResponse,
    OrderResponse,
    OrderSearchResponse,
    UserSummaryResponse,
)

VALID_STATUSES = {"PAID", "SHIPPED", "CANCELED"}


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
    expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    if x_admin_token is None or x_admin_token != expected:
        raise HTTPException(status_code=403, detail="invalid admin token")


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path or os.environ.get("DATABASE_PATH", "flash_sale.db")
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    def _fetch_order_with_product(order_id: str, conn=None):
        sql = """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON p.id = o.product_id
            WHERE o.id = ?
        """
        if conn is not None:
            return conn.execute(sql, (order_id,)).fetchone()
        with read_connection(resolved_db) as read_conn:
            return read_conn.execute(sql, (order_id,)).fetchone()

    @application.post("/admin/users", status_code=201)
    def upsert_user(
        payload: CreateUserRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        with immediate_transaction(resolved_db) as conn:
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
        with immediate_transaction(resolved_db) as conn:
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
        if (
            isinstance(payload.quantity, bool)
            or not isinstance(payload.quantity, int)
            or payload.quantity <= 0
        ):
            raise HTTPException(status_code=422, detail="quantity must be a positive integer")

        key = idempotency_key.strip() if isinstance(idempotency_key, str) else None
        if key == "":
            key = None
        note = payload.note

        with immediate_transaction(resolved_db) as conn:
            if key is not None:
                existing = conn.execute(
                    """
                    SELECT * FROM idempotency_keys
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, key),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["product_id"] != payload.product_id
                        or existing["quantity"] != payload.quantity
                        or existing["note"] != note
                    ):
                        raise HTTPException(status_code=409, detail="idempotency key conflict")
                    row = _fetch_order_with_product(existing["order_id"], conn)
                    if row is None:
                        raise HTTPException(status_code=404, detail="order not found")
                    return _row_to_order(row)

            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            product = conn.execute(
                "SELECT * FROM products WHERE id = ?", (payload.product_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")
            if product is None:
                raise HTTPException(status_code=404, detail="product not found")

            total_cents = product["price_cents"] * payload.quantity
            if product["stock"] < payload.quantity:
                raise HTTPException(status_code=409, detail="insufficient stock")
            if user["balance_cents"] < total_cents:
                raise HTTPException(status_code=409, detail="insufficient balance")

            cur = conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            cur = conn.execute(
                """
                UPDATE users SET balance_cents = balance_cents - ?
                WHERE id = ? AND balance_cents >= ?
                """,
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
                    note,
                    now,
                    now,
                ),
            )
            if key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        user_id, idempotency_key, product_id,
                        quantity, note, order_id, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        key,
                        payload.product_id,
                        payload.quantity,
                        note,
                        order_id,
                        now,
                    ),
                )

            row = _fetch_order_with_product(order_id, conn)
            return _row_to_order(row)

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        with read_connection(resolved_db) as conn:
            if q:
                rows = conn.execute(
                    """
                    SELECT o.*, p.name AS product_name
                    FROM orders o
                    JOIN products p ON p.id = o.product_id
                    WHERE o.user_id = ?
                      AND (
                        instr(lower(o.note), lower(?)) > 0
                        OR instr(lower(p.name), lower(?)) > 0
                      )
                    ORDER BY o.created_at DESC, o.id DESC
                    """,
                    (user_id, q, q),
                ).fetchall()
            else:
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

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=20),
        offset: int = Query(default=0),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        if status is not None and status not in VALID_STATUSES:
            raise HTTPException(status_code=422, detail="invalid status")
        if limit < 1 or limit > 100:
            raise HTTPException(status_code=422, detail="limit must be between 1 and 100")
        if offset < 0:
            raise HTTPException(status_code=422, detail="offset must be >= 0")

        with read_connection(resolved_db) as conn:
            if status is None:
                total = conn.execute(
                    "SELECT COUNT(*) AS c FROM orders WHERE user_id = ?",
                    (user_id,),
                ).fetchone()["c"]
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
            else:
                total = conn.execute(
                    "SELECT COUNT(*) AS c FROM orders WHERE user_id = ? AND status = ?",
                    (user_id, status),
                ).fetchone()["c"]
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
            return OrderListResponse(
                items=[_row_to_order(r) for r in rows],
                total=int(total),
                limit=limit,
                offset=offset,
            )

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        with read_connection(resolved_db) as conn:
            row = _fetch_order_with_product(order_id, conn)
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
        with immediate_transaction(resolved_db) as conn:
            row = conn.execute(
                "SELECT * FROM orders WHERE id = ?", (order_id,)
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
                UPDATE orders SET status = 'CANCELED', updated_at = ?
                WHERE id = ? AND status = 'PAID'
                """,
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
            updated = _fetch_order_with_product(order_id, conn)
            return _row_to_order(updated)

    @application.post("/admin/orders/{order_id}/ship", response_model=OrderResponse)
    def ship_order(
        order_id: str,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        with immediate_transaction(resolved_db) as conn:
            row = conn.execute(
                "SELECT * FROM orders WHERE id = ?", (order_id,)
            ).fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["status"] != "PAID":
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            now = _now_iso()
            cur = conn.execute(
                """
                UPDATE orders SET status = 'SHIPPED', updated_at = ?
                WHERE id = ? AND status = 'PAID'
                """,
                (now, order_id),
            )
            if cur.rowcount != 1:
                raise HTTPException(status_code=409, detail="order cannot be shipped")
            updated = _fetch_order_with_product(order_id, conn)
            return _row_to_order(updated)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        with read_connection(resolved_db) as conn:
            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (user_id,)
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
                paid_orders_count=int(agg["paid_count"]),
                shipped_orders_count=int(agg["shipped_count"]),
                canceled_orders_count=int(agg["canceled_count"]),
                net_spent_cents=int(agg["net_spent"]),
            )

    return application


app = create_app()
