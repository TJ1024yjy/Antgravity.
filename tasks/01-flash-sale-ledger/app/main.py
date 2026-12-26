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

_VALID_STATUSES = ("PAID", "SHIPPED", "CANCELED")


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

    def _require_user(x_user_id: str | None) -> str:
        if x_user_id is None or not x_user_id.strip():
            raise HTTPException(status_code=401, detail="missing X-User-Id header")
        return x_user_id

    def _require_admin(x_admin_token: str | None) -> None:
        expected = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
        if x_admin_token is None or x_admin_token != expected:
            raise HTTPException(status_code=403, detail="invalid admin token")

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

    @application.post("/admin/users", status_code=201)
    def upsert_user(
        payload: CreateUserRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        conn = get_connection(resolved_db)
        try:
            conn.execute("BEGIN IMMEDIATE")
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
            conn.execute("COMMIT")
            return {
                "id": payload.id,
                "name": payload.name,
                "balance_cents": payload.balance_cents,
            }
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @application.post("/admin/products", status_code=201)
    def upsert_product(
        payload: CreateProductRequest,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)
        conn = get_connection(resolved_db)
        try:
            conn.execute("BEGIN IMMEDIATE")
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
            conn.execute("COMMIT")
            return {
                "id": payload.id,
                "name": payload.name,
                "price_cents": payload.price_cents,
                "stock": payload.stock,
            }
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @application.post("/orders", response_model=OrderResponse, status_code=201)
    def create_order(
        payload: CreateOrderRequest,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        user_id = _require_user(x_user_id)
        idem_key = (idempotency_key or "").strip() or None

        conn = get_connection(resolved_db)
        try:
            # One atomic write transaction covers idempotency lookup, stock and
            # balance deduction, order creation and idempotency persistence.
            conn.execute("BEGIN IMMEDIATE")

            if idem_key is not None:
                prior = conn.execute(
                    """
                    SELECT product_id, quantity, note, order_id
                    FROM idempotency_keys
                    WHERE user_id = ? AND idem_key = ?
                    """,
                    (user_id, idem_key),
                ).fetchone()
                if prior is not None:
                    if (
                        prior["product_id"] != payload.product_id
                        or prior["quantity"] != payload.quantity
                        or prior["note"] != payload.note
                    ):
                        conn.execute("ROLLBACK")
                        raise HTTPException(
                            status_code=409,
                            detail="Idempotency-Key reused with different payload",
                        )
                    row = _fetch_order_with_product(conn, prior["order_id"])
                    conn.execute("COMMIT")
                    return _row_to_order(row)

            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            if user is None:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=404, detail="user not found")

            product = conn.execute(
                "SELECT * FROM products WHERE id = ?", (payload.product_id,)
            ).fetchone()
            if product is None:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=404, detail="product not found")

            total_cents = product["price_cents"] * payload.quantity
            if product["stock"] < payload.quantity:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=409, detail="insufficient stock")
            if user["balance_cents"] < total_cents:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=409, detail="insufficient balance")

            cur = conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (payload.quantity, payload.product_id, payload.quantity),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=409, detail="insufficient stock")

            cur = conn.execute(
                "UPDATE users SET balance_cents = balance_cents - ? "
                "WHERE id = ? AND balance_cents >= ?",
                (total_cents, user_id, total_cents),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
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
            if idem_key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        user_id, idem_key, product_id, quantity, note, order_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user_id,
                        idem_key,
                        payload.product_id,
                        payload.quantity,
                        payload.note,
                        order_id,
                    ),
                )

            row = _fetch_order_with_product(conn, order_id)
            conn.execute("COMMIT")
            return _row_to_order(row)
        except HTTPException:
            raise
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @application.get("/orders/search", response_model=OrderSearchResponse)
    def search_orders(
        q: str = Query(default=""),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)

        conn = get_connection(resolved_db)
        try:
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
        finally:
            conn.close()

        # Literal, case-insensitive substring matching done in Python so that
        # quotes / % / _ / ; in q can never act as SQL syntax or wildcards.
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
        limit: int = Query(default=20),
        offset: int = Query(default=0),
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)
        if status is not None and status not in _VALID_STATUSES:
            raise HTTPException(status_code=400, detail="invalid status filter")
        if limit < 1 or limit > 100:
            raise HTTPException(status_code=400, detail="limit must be in 1..100")
        if offset < 0:
            raise HTTPException(status_code=400, detail="offset must be >= 0")

        conn = get_connection(resolved_db)
        try:
            where = "WHERE o.user_id = ?"
            params: list = [user_id]
            if status is not None:
                where += " AND o.status = ?"
                params.append(status)

            total = conn.execute(
                f"SELECT COUNT(*) AS c FROM orders o {where}", params
            ).fetchone()["c"]

            rows = conn.execute(
                f"""
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                {where}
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
        finally:
            conn.close()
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
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = _fetch_order_with_product(conn, order_id)
            if row is None:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=404, detail="order not found")
            if row["user_id"] != user_id:
                conn.execute("ROLLBACK")
                raise HTTPException(
                    status_code=403, detail="order belongs to another user"
                )

            now = _now_iso()
            cur = conn.execute(
                "UPDATE orders SET status = 'CANCELED', updated_at = ? "
                "WHERE id = ? AND status = 'PAID'",
                (now, order_id),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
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
            conn.execute("COMMIT")
            return _row_to_order(updated)
        except HTTPException:
            raise
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @application.post("/admin/orders/{order_id}/ship", response_model=OrderResponse)
    def ship_order(
        order_id: str,
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ):
        _require_admin(x_admin_token)

        conn = get_connection(resolved_db)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = _fetch_order_with_product(conn, order_id)
            if row is None:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=404, detail="order not found")

            now = _now_iso()
            cur = conn.execute(
                "UPDATE orders SET status = 'SHIPPED', updated_at = ? "
                "WHERE id = ? AND status = 'PAID'",
                (now, order_id),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                raise HTTPException(status_code=409, detail="order cannot be shipped")

            updated = _fetch_order_with_product(conn, order_id)
            conn.execute("COMMIT")
            return _row_to_order(updated)
        except HTTPException:
            raise
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @application.get("/users/me/summary", response_model=UserSummaryResponse)
    def get_user_summary(
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)

        conn = get_connection(resolved_db)
        try:
            user = conn.execute(
                "SELECT * FROM users WHERE id = ?", (user_id,)
            ).fetchone()
            if user is None:
                raise HTTPException(status_code=404, detail="user not found")

            rows = conn.execute(
                "SELECT status, total_cents FROM orders WHERE user_id = ?",
                (user_id,),
            ).fetchall()

            paid_count = sum(1 for r in rows if r["status"] == "PAID")
            shipped_count = sum(1 for r in rows if r["status"] == "SHIPPED")
            canceled_count = sum(1 for r in rows if r["status"] == "CANCELED")
            net_spent = sum(
                r["total_cents"]
                for r in rows
                if r["status"] in ("PAID", "SHIPPED")
            )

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