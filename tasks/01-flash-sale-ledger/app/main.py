from datetime import datetime, timezone
import hashlib
import json
import os
import uuid

from fastapi import FastAPI, Header, HTTPException, Query

from app.db import get_connection, init_db, write_transaction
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


def _order_fingerprint(product_id: str, quantity: int, note: str) -> str:
    payload = json.dumps(
        {"product_id": product_id, "quantity": quantity, "note": note},
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _escape_like(value: str) -> str:
    # Escape LIKE wildcards so q is matched as a literal substring.
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path or os.environ.get("DATABASE_PATH", "flash_sale.db")
    init_db(resolved_db)

    application = FastAPI(title="Flash Sale & Order Ledger Service")

    admin_token = os.environ.get("ADMIN_TOKEN", "dev-admin-token")

    def _require_user(x_user_id: str | None) -> str:
        if not x_user_id or not x_user_id.strip():
            raise HTTPException(status_code=401, detail="missing X-User-Id header")
        return x_user_id

    def _require_admin(x_admin_token: str | None) -> None:
        if not x_admin_token or x_admin_token != admin_token:
            raise HTTPException(status_code=403, detail="admin token invalid")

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
            with write_transaction(conn):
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
        finally:
            conn.close()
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
        conn = get_connection(resolved_db)
        try:
            with write_transaction(conn):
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
        finally:
            conn.close()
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
        if payload.quantity < 1:
            raise HTTPException(status_code=400, detail="quantity must be >= 1")

        # Whitespace-only idempotency keys are treated as absent.
        idem_key = idempotency_key if (idempotency_key and idempotency_key.strip()) else None
        fingerprint = _order_fingerprint(payload.product_id, payload.quantity, payload.note)

        conn = get_connection(resolved_db)
        try:
            with write_transaction(conn):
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

                # Idempotent replay: hit an existing persisted key.
                if idem_key is not None:
                    existing = conn.execute(
                        "SELECT * FROM idempotency_keys WHERE user_id = ? AND key = ?",
                        (user_id, idem_key),
                    ).fetchone()
                    if existing is not None:
                        if existing["fingerprint"] != fingerprint:
                            raise HTTPException(
                                status_code=409,
                                detail="idempotency key already used with a different request body",
                            )
                        row = _fetch_order_with_product(conn, existing["order_id"])
                        if row is None:
                            raise HTTPException(
                                status_code=500,
                                detail="idempotency record points to a missing order",
                            )
                        return _row_to_order(row)

                total_cents = product["price_cents"] * payload.quantity

                # Conditional atomic deduction: these UPDATEs only apply when
                # there is enough stock / balance, so concurrent callers can
                # never oversell or overdraw, even if they raced past the
                # read checks. The whole block runs in BEGIN IMMEDIATE, so
                # the check-then-act sequence is serialized per database.
                cur = conn.execute(
                    "UPDATE products SET stock = stock - ? "
                    "WHERE id = ? AND stock >= ?",
                    (payload.quantity, payload.product_id, payload.quantity),
                )
                if cur.rowcount != 1:
                    raise HTTPException(status_code=409, detail="insufficient stock")
                cur = conn.execute(
                    "UPDATE users SET balance_cents = balance_cents - ? "
                    "WHERE id = ? AND balance_cents >= ?",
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

                # Persist the idempotency record in the SAME transaction,
                # so business failures (rolled back above) never occupy the
                # key, and replays after restart hit the persisted record.
                if idem_key is not None:
                    conn.execute(
                        """
                        INSERT INTO idempotency_keys
                            (user_id, key, fingerprint, order_id, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (user_id, idem_key, fingerprint, order_id, now),
                    )

                row = _fetch_order_with_product(conn, order_id)
                return _row_to_order(row)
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
            pattern = f"%{_escape_like(q)}%"
            rows = conn.execute(
                """
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                WHERE o.user_id = ?
                  AND (o.note LIKE ? ESCAPE '\\' OR p.name LIKE ? ESCAPE '\\')
                ORDER BY o.created_at DESC, o.id DESC
                """,
                (user_id, pattern, pattern),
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
        if status is not None and status not in _VALID_STATUSES:
            raise HTTPException(status_code=400, detail="invalid status filter")

        conn = get_connection(resolved_db)
        try:
            where = "WHERE o.user_id = ?"
            params: list = [user_id]
            if status is not None:
                where += " AND o.status = ?"
                params.append(status)

            total_row = conn.execute(
                f"SELECT COUNT(*) AS n FROM orders o {where}", params
            ).fetchone()
            rows = conn.execute(
                f"""
                SELECT o.*, p.name AS product_name
                FROM orders o
                JOIN products p ON p.id = o.product_id
                {where}
                ORDER BY o.created_at DESC, o.id DESC
                LIMIT ? OFFSET ?
                """,
                params + [limit, offset],
            ).fetchall()
            items = [_row_to_order(r) for r in rows]
            return OrderListResponse(
                items=items,
                total=total_row["n"],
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
            raise HTTPException(status_code=403, detail="forbidden")
        return _row_to_order(row)

    @application.post("/orders/{order_id}/cancel", response_model=OrderResponse)
    def cancel_order(
        order_id: str,
        x_user_id: str | None = Header(default=None, alias="X-User-Id"),
    ):
        user_id = _require_user(x_user_id)

        conn = get_connection(resolved_db)
        try:
            with write_transaction(conn):
                row = _fetch_order_with_product(conn, order_id)
                if row is None:
                    raise HTTPException(status_code=404, detail="order not found")
                if row["user_id"] != user_id:
                    raise HTTPException(status_code=403, detail="forbidden")

                # Conditional transition: only one concurrent caller can flip
                # PAID -> CANCELED; losers observe the updated status and get
                # a 409 without touching stock or balance.
                now = _now_iso()
                cur = conn.execute(
                    "UPDATE orders SET status = 'CANCELED', updated_at = ? "
                    "WHERE id = ? AND status = 'PAID'",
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
            with write_transaction(conn):
                row = _fetch_order_with_product(conn, order_id)
                if row is None:
                    raise HTTPException(status_code=404, detail="order not found")

                cur = conn.execute(
                    "UPDATE orders SET status = 'SHIPPED', updated_at = ? "
                    "WHERE id = ? AND status = 'PAID'",
                    (_now_iso(), order_id),
                )
                if cur.rowcount != 1:
                    raise HTTPException(status_code=409, detail="order cannot be shipped")

                updated = _fetch_order_with_product(conn, order_id)
                return _row_to_order(updated)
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
                r["total_cents"] for r in rows if r["status"] in ("PAID", "SHIPPED")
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
