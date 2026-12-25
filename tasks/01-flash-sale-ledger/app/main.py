from datetime import datetime, timezone
import os
import sqlite3
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Query

from app.db import init_db, run_transaction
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


def _require_user(x_user_id: str | None = Header(default=None, alias="X-User-Id")) -> str:
    if x_user_id is None or not x_user_id.strip():
        raise HTTPException(status_code=401, detail="missing or blank X-User-Id header")
    return x_user_id


def _require_admin(
    x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
) -> None:
    expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    if x_admin_token is None or x_admin_token != expected:
        raise HTTPException(status_code=403, detail="invalid or missing admin token")


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = (
        db_path if db_path is not None else os.environ.get("DATABASE_PATH", "flash_sale.db")
    )
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    def _fetch_order_row(conn: sqlite3.Connection, order_id: str):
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

        run_transaction(resolved_db, _op, write=True)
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

        run_transaction(resolved_db, _op, write=True)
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
        # Blank / whitespace-only idempotency keys are ignored per spec.
        key = idempotency_key if (idempotency_key and idempotency_key.strip()) else None

        def _op(conn: sqlite3.Connection) -> OrderResponse:
            if key is not None:
                existing = conn.execute(
                    """
                    SELECT * FROM idempotency_records
                    WHERE user_id = ? AND idempotency_key = ?
                    """,
                    (user_id, key),
                ).fetchone()
                if existing is not None:
                    same_body = (
                        existing["product_id"] == payload.product_id
                        and existing["quantity"] == payload.quantity
                        and existing["note"] == payload.note
                    )
                    if not same_body:
                        raise HTTPException(
                            status_code=409,
                            detail="idempotency key reused with a different request body",
                        )
                    row = _fetch_order_row(conn, existing["order_id"])
                    if row is not None:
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

            # Guarded atomic updates inside a single BEGIN IMMEDIATE transaction.
            cur_stock = conn.execute(
                """
                UPDATE products
                SET stock = stock - ?
                WHERE id = ? AND stock >= ?
                """,
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if cur_stock.rowcount != 1:
                raise HTTPException(status_code=409, detail="insufficient stock")

            cur_bal = conn.execute(
                """
                UPDATE users
                SET balance_cents = balance_cents - ?
                WHERE id = ? AND balance_cents >= ?
                """,
                (total_cents, user_id, total_cents),
            )
            if cur_bal.rowcount != 1:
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

            if key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_records (
                        user_id, idempotency_key, product_id, quantity, note, order_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        key,
                        payload.product_id,
                        payload.quantity,
                        payload.note,
                        order_id,
                    ),
                )

            row = _fetch_order_row(conn, order_id)
            return _row_to_order(row)

        return run_transaction(resolved_db, _op, write=True)

    # NOTE: /orders/search must stay registered before /orders/{order_id}.
    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        user_id: str = Depends(_require_user),
    ):
        pattern = f"%{_escape_like(q)}%"

        def _op(conn: sqlite3.Connection) -> OrderSearchResponse:
            rows = conn.execute(
                r"""
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                WHERE o.user_id = ?
                  AND (o.note LIKE ? ESCAPE '\' OR p.name LIKE ? ESCAPE '\')
                ORDER BY o.created_at DESC, o.id DESC
                """,
                (user_id, pattern, pattern),
            ).fetchall()
            return OrderSearchResponse(items=[_row_to_order(r) for r in rows])

        return run_transaction(resolved_db, _op, write=False)

    @application.get("/orders", response_model=OrderListResponse)
    def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        user_id: str = Depends(_require_user),
    ):
        if status is not None and status not in VALID_STATUSES:
            raise HTTPException(status_code=400, detail="invalid status filter")

        where_sql = "WHERE o.user_id = ?"
        params: list = [user_id]
        if status is not None:
            where_sql += " AND o.status = ?"
            params.append(status)

        def _op(conn: sqlite3.Connection) -> OrderListResponse:
            total_row = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM orders o {where_sql}",
                tuple(params),
            ).fetchone()
            rows = conn.execute(
                f"""
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                {where_sql}
                ORDER BY o.created_at DESC, o.id DESC
                LIMIT ? OFFSET ?
                """,
                tuple(params + [limit, offset]),
            ).fetchall()
            return OrderListResponse(
                items=[_row_to_order(r) for r in rows],
                total=total_row["cnt"],
                limit=limit,
                offset=offset,
            )

        return run_transaction(resolved_db, _op, write=False)

    @application.get("/orders/{order_id}", response_model=OrderResponse)
    def get_order(
        order_id: str,
        user_id: str = Depends(_require_user),
    ):
        def _op(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_row(conn, order_id)
            if row is None:
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                raise HTTPException(status_code=403, detail="forbidden")
            return _row_to_order(row)

        return run_transaction(resolved_db, _op, write=False)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        user_id: str = Depends(_require_user),
    ):
        def _op(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_row(conn, order_id)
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
            updated = _fetch_order_row(conn, order_id)
            return _row_to_order(updated)

        return run_transaction(resolved_db, _op, write=True)

    @application.post(
        "/admin/orders/{order_id}/ship",
        response_model=OrderResponse,
        dependencies=[Depends(_require_admin)],
    )
    def ship_order(order_id: str):
        def _op(conn: sqlite3.Connection) -> OrderResponse:
            row = _fetch_order_row(conn, order_id)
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

            updated = _fetch_order_row(conn, order_id)
            return _row_to_order(updated)

        return run_transaction(resolved_db, _op, write=True)

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(user_id: str = Depends(_require_user)):
        def _op(conn: sqlite3.Connection) -> UserSummaryResponse:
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
                paid_orders_count=agg["paid_count"],
                shipped_orders_count=agg["shipped_count"],
                canceled_orders_count=agg["canceled_count"],
                net_spent_cents=agg["net_spent"],
            )

        return run_transaction(resolved_db, _op, write=False)

    return application


app = create_app()
