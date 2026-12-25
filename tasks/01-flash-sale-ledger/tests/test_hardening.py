"""Self-tests covering concurrency, idempotency, state machine, security and SLA.

These tests exercise the real HTTP layer (uvicorn + urllib) so that SQLite lock
contention, thread-pool scheduling and cross-restart persistence are genuine.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from test_smoke import ADMIN_HEADERS, _http_json, _run_app


USER_HEADERS = {"X-User-Id": "u1"}
OTHER_HEADERS = {"X-User-Id": "u2"}


def _concurrent(base_url, calls, max_workers=None):
    """Run (method, path, headers, body, params) tuples simultaneously."""
    barrier = threading.Barrier(len(calls))

    def _one(call):
        method, path, headers, body, params = call
        barrier.wait(timeout=15)
        return _http_json(
            base_url, method, path, headers=headers, body=body, params=params
        )

    with ThreadPoolExecutor(max_workers=max_workers or len(calls)) as pool:
        return list(pool.map(_one, calls))


def _create_user(base_url, user_id="u1", balance=100_000, token=None):
    headers = ADMIN_HEADERS if token is None else {"X-Admin-Token": token}
    return _http_json(
        base_url,
        "POST",
        "/admin/users",
        headers=headers,
        body={"id": user_id, "name": f"User {user_id}", "balance_cents": balance},
    )


def _create_product(base_url, product_id="p1", price=1_000, stock=100, token=None):
    headers = ADMIN_HEADERS if token is None else {"X-Admin-Token": token}
    return _http_json(
        base_url,
        "POST",
        "/admin/products",
        headers=headers,
        body={
            "id": product_id,
            "name": f"Product {product_id}",
            "price_cents": price,
            "stock": stock,
        },
    )


def _order_call(base_url, user_id="u1", product_id="p1", quantity=1, note="", key=None):
    headers = {"X-User-Id": user_id}
    if key is not None:
        headers["Idempotency-Key"] = key
    return (
        "POST",
        "/orders",
        headers,
        {"product_id": product_id, "quantity": quantity, "note": note},
        None,
    )


def _db_state(db_path: Path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        stock = {
            r["id"]: r["stock"]
            for r in conn.execute("SELECT id, stock FROM products")
        }
        balances = {
            r["id"]: r["balance_cents"]
            for r in conn.execute("SELECT id, balance_cents FROM users")
        }
        active_qty = conn.execute(
            "SELECT COALESCE(SUM(quantity), 0) AS q, COALESCE(SUM(total_cents), 0) AS c "
            "FROM orders WHERE status IN ('PAID', 'SHIPPED')"
        ).fetchone()
        return stock, balances, active_qty["q"], active_qty["c"]
    finally:
        conn.close()


class TestHardening(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "hardening.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        self.assertEqual(_create_user(self.base_url, "u1", 100_000)[0], 201)
        self.assertEqual(_create_user(self.base_url, "u2", 100_000)[0], 201)
        self.assertEqual(_create_product(self.base_url, "p1", 1_000, 100)[0], 201)

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def test_auth_admin_and_idor(self):
        for path in ("/orders", "/orders/search", "/users/me/summary"):
            self.assertEqual(_http_json(self.base_url, "GET", path)[0], 401)
            self.assertEqual(
                _http_json(self.base_url, "GET", path, headers={"X-User-Id": "   "})[0], 401
            )
        self.assertEqual(_http_json(self.base_url, "POST", "/orders", body={})[0], 401)

        for path, body in (
            ("/admin/users", {"id": "u3", "name": "U3", "balance_cents": 1}),
            ("/admin/products", {"id": "p3", "name": "P3", "price_cents": 1, "stock": 1}),
        ):
            self.assertEqual(_http_json(self.base_url, "POST", path, body=body)[0], 403)
            self.assertEqual(
                _http_json(
                    self.base_url,
                    "POST",
                    path,
                    headers={"X-Admin-Token": "wrong"},
                    body=body,
                )[0],
                403,
            )

        status, order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=USER_HEADERS,
            body={"product_id": "p1", "quantity": 1, "note": "secret"},
        )
        self.assertEqual(status, 201)
        order_id = order["id"]

        self.assertEqual(
            _http_json(self.base_url, "GET", f"/orders/{order_id}", headers=OTHER_HEADERS)[0],
            403,
        )
        self.assertEqual(
            _http_json(self.base_url, "POST", f"/orders/{order_id}/cancel", headers=OTHER_HEADERS)[0],
            403,
        )
        self.assertEqual(
            _http_json(self.base_url, "GET", "/orders/no-such-order", headers=USER_HEADERS)[0],
            404,
        )
        self.assertEqual(
            _http_json(self.base_url, "POST", "/admin/orders/no-such-order/ship", headers=ADMIN_HEADERS)[0],
            404,
        )
        # No state was mutated by the forbidden cancel.
        _, summary = _http_json(self.base_url, "GET", "/users/me/summary", headers=USER_HEADERS)
        self.assertEqual(summary["paid_orders_count"], 1)
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 99)

    def test_custom_admin_token_env(self):
        with patch.dict(os.environ, {"ADMIN_TOKEN": "custom-secret"}):
            self.assertEqual(
                _http_json(
                    self.base_url,
                    "POST",
                    "/admin/products",
                    headers=ADMIN_HEADERS,
                    body={"id": "pX", "name": "X", "price_cents": 1, "stock": 1},
                )[0],
                403,
            )
            self.assertEqual(
                _create_product(
                    self.base_url,
                    "pX",
                    price=1,
                    stock=1,
                    token="custom-secret",
                )[0],
                201,
            )

    def test_quantity_validation_and_missing_entities(self):
        for bad in (0, -3, 1.5, "2", True, None):
            status, _ = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=USER_HEADERS,
                body={"product_id": "p1", "quantity": bad},
            )
            self.assertIn(status, (400, 422), f"quantity={bad!r} should be rejected")
        self.assertEqual(
            _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "ghost"},
                body={"product_id": "p1", "quantity": 1},
            )[0],
            404,
        )
        self.assertEqual(
            _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=USER_HEADERS,
                body={"product_id": "ghost", "quantity": 1},
            )[0],
            404,
        )
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 100)
        self.assertEqual(_db_state(self.db_path)[1]["u1"], 100_000)

    def test_concurrent_oversell_no_500(self):
        initial_stock, initial_balance = 10, 100_000
        self.assertEqual(_create_product(self.base_url, "p1", 1_000, initial_stock)[0], 201)
        calls = [_order_call(self.base_url, "u1", "p1", 1, f"c{i}") for i in range(50)]
        results = _concurrent(self.base_url, calls)
        statuses = [s for s, _ in results]
        self.assertNotIn(500, statuses)
        self.assertEqual(statuses.count(201), initial_stock)
        self.assertEqual(statuses.count(409), 50 - initial_stock)
        self.assertEqual(set(statuses), {201, 409})

        stock, balances, active_qty, active_cents = _db_state(self.db_path)
        self.assertEqual(stock["p1"], 0)
        self.assertEqual(balances["u1"], initial_balance - initial_stock * 1_000)
        self.assertEqual(active_qty, initial_stock)
        self.assertEqual(active_cents, initial_stock * 1_000)
        self.assertEqual(initial_stock - stock["p1"], active_qty)
        self.assertEqual(initial_balance - balances["u1"], active_cents)

    def test_concurrent_same_user_and_insufficient_balance(self):
        self.assertEqual(_create_product(self.base_url, "p1", 4_000, 100)[0], 201)
        self.assertEqual(_create_user(self.base_url, "u1", 10_000)[0], 201)
        calls = [_order_call(self.base_url, "u1", "p1", 1, f"b{i}") for i in range(30)]
        results = _concurrent(self.base_url, calls)
        statuses = [s for s, _ in results]
        self.assertNotIn(500, statuses)
        self.assertEqual(statuses.count(201), 2)
        self.assertEqual(statuses.count(409), 28)
        stock, balances, active_qty, active_cents = _db_state(self.db_path)
        self.assertEqual(stock["p1"], 98)
        self.assertEqual(balances["u1"], 2_000)
        self.assertEqual(active_qty, 2)
        self.assertEqual(active_cents, 8_000)

    def test_idempotency_retry_conflict_failure_and_restart(self):
        body = {"product_id": "p1", "quantity": 2, "note": "same"}
        headers = {**USER_HEADERS, "Idempotency-Key": "k-1"}
        status, first = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(status, 201)
        status, second = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(status, 201)
        self.assertEqual(first, second)

        # Different user may reuse the same key.
        status, other = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={**OTHER_HEADERS, "Idempotency-Key": "k-1"},
            body=body,
        )
        self.assertEqual(status, 201)
        self.assertNotEqual(other["id"], first["id"])

        # Conflicting body for the same (user, key) -> 409, no mutation.
        for conflict in (
            {"product_id": "p1", "quantity": 3, "note": "same"},
            {"product_id": "p1", "quantity": 2, "note": "different"},
        ):
            status, _ = _http_json(
                self.base_url, "POST", "/orders", headers=headers, body=conflict
            )
            self.assertEqual(status, 409)
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 96)

        # Blank idempotency key is ignored (separate orders created).
        blank_headers = {**USER_HEADERS, "Idempotency-Key": "   "}
        self.assertEqual(
            _http_json(self.base_url, "POST", "/orders", headers=blank_headers, body={"product_id": "p1", "quantity": 1})[0],
            201,
        )
        self.assertEqual(
            _http_json(self.base_url, "POST", "/orders", headers=blank_headers, body={"product_id": "p1", "quantity": 1})[0],
            201,
        )

        # Failed order with a key must not poison the key.
        self.assertEqual(_create_product(self.base_url, "p1", 100_000, 1)[0], 201)
        fail_headers = {**USER_HEADERS, "Idempotency-Key": "k-retry"}
        status, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=fail_headers,
            body={"product_id": "p1", "quantity": 1},
        )
        self.assertEqual(status, 409)
        self.assertEqual(_create_product(self.base_url, "p1", 10, 5)[0], 201)
        status, retry = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=fail_headers,
            body={"product_id": "p1", "quantity": 1},
        )
        self.assertEqual(status, 201)
        self.assertEqual(retry["total_cents"], 10)

        # Restart persistence: new app on the same DB file returns the original order.
        self._ctx.__exit__(None, None, None)
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        status, after_restart = _http_json(
            self.base_url, "POST", "/orders", headers=headers, body=body
        )
        self.assertEqual(status, 201)
        self.assertEqual(after_restart, first)

    def test_concurrent_idempotent_submission(self):
        key_headers = {**USER_HEADERS, "Idempotency-Key": "concurrent-key"}
        calls = [
            (
                "POST",
                "/orders",
                key_headers,
                {"product_id": "p1", "quantity": 2, "note": "once"},
                None,
            )
            for _ in range(20)
        ]
        results = _concurrent(self.base_url, calls)
        statuses = [s for s, _ in results]
        self.assertEqual(set(statuses), {201})
        order_ids = {body["id"] for _, body in results}
        self.assertEqual(len(order_ids), 1)
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 98)
        self.assertEqual(_db_state(self.db_path)[2], 2)

    def test_state_machine_and_concurrent_cancel(self):
        status, order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=USER_HEADERS,
            body={"product_id": "p1", "quantity": 3, "note": "race"},
        )
        self.assertEqual(status, 201)
        order_id = order["id"]
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 97)
        self.assertEqual(_db_state(self.db_path)[1]["u1"], 97_000)

        calls = [
            ("POST", f"/orders/{order_id}/cancel", USER_HEADERS, None, None)
            for _ in range(20)
        ]
        results = _concurrent(self.base_url, calls)
        statuses = [s for s, _ in results]
        self.assertNotIn(500, statuses)
        self.assertEqual(statuses.count(200), 1)
        self.assertEqual(statuses.count(409), 19)
        self.assertEqual(_db_state(self.db_path)[0]["p1"], 100)
        self.assertEqual(_db_state(self.db_path)[1]["u1"], 100_000)

        # Ship on a canceled order is invalid.
        self.assertEqual(
            _http_json(self.base_url, "POST", f"/admin/orders/{order_id}/ship", headers=ADMIN_HEADERS)[0],
            409,
        )

        # Concurrent cancel vs ship: exactly one winner, repeated for robustness.
        for _ in range(5):
            status, fresh = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=USER_HEADERS,
                body={"product_id": "p1", "quantity": 2, "note": "cancel-vs-ship"},
            )
            self.assertEqual(status, 201)
            oid = fresh["id"]
            race_calls = [
                ("POST", f"/orders/{oid}/cancel", USER_HEADERS, None, None),
                ("POST", f"/admin/orders/{oid}/ship", ADMIN_HEADERS, None, None),
            ]
            race_results = _concurrent(self.base_url, race_calls)
            race_statuses = sorted(s for s, _ in race_results)
            self.assertEqual(race_statuses, [200, 409])
            # Double ship / double cancel remain 409.
            self.assertEqual(
                _http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)[0],
                409,
            )
            self.assertEqual(
                _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers=USER_HEADERS)[0],
                409,
            )
        stock, balances, active_qty, active_cents = _db_state(self.db_path)
        self.assertEqual(stock["p1"] + active_qty, 100)
        self.assertEqual(balances["u1"] + active_cents, 100_000)

    def test_search_literal_injection_and_isolation(self):
        notes = [
            "Gift Box",
            "100% discount",
            "a_b; DROP TABLE orders;--",
            "' OR '1'='1",
            'double "quote"',
            "CAFÉ latte",
        ]
        for note in notes:
            status, _ = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=USER_HEADERS,
                body={"product_id": "p1", "quantity": 1, "note": note},
            )
            self.assertEqual(status, 201)
        status, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=OTHER_HEADERS,
            body={"product_id": "p1", "quantity": 1, "note": "other user secret"},
        )
        self.assertEqual(status, 201)

        status, empty = _http_json(
            self.base_url, "GET", "/orders/search", headers=USER_HEADERS, params={"q": ""}
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(empty["items"]), len(notes))

        # SQL injection / wildcard characters must be treated literally.
        for q, expected in (
            ("%", 1),
            ("_", 1),
            (";", 1),
            ("'", 1),
            ('"', 1),
            ("' OR '1'='1", 1),
            ("GIFT", 1),
            ("café", 1),
            ("CAFÉ", 1),
            ("other user", 0),
        ):
            status, result = _http_json(
                self.base_url,
                "GET",
                "/orders/search",
                headers=USER_HEADERS,
                params={"q": q},
            )
            self.assertEqual(status, 200)
            self.assertEqual(len(result["items"]), expected, f"q={q!r}")

        # Search also matches product_name, case-insensitively.
        _, by_product = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers=USER_HEADERS,
            params={"q": "PRODUCT P1"},
        )
        self.assertEqual(len(by_product["items"]), len(notes))

        # Deterministic ordering: created_at DESC, id DESC.
        keys = [(item["created_at"], item["id"]) for item in empty["items"]]
        self.assertEqual(keys, sorted(keys, reverse=True))

    def test_list_pagination_and_summary(self):
        for i in range(5):
            status, order = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=USER_HEADERS,
                body={"product_id": "p1", "quantity": 1, "note": f"n{i}"},
            )
            self.assertEqual(status, 201)
            if i == 0:
                _, o = _http_json(self.base_url, "POST", "/orders", headers=OTHER_HEADERS,
                                  body={"product_id": "p1", "quantity": 4, "note": "other"})
                self.assertEqual(
                    _http_json(self.base_url, "POST", f"/orders/{o['id']}/cancel", headers=OTHER_HEADERS)[0],
                    200,
                )
            if i == 1:
                self.assertEqual(
                    _http_json(self.base_url, "POST", f"/orders/{order['id']}/cancel", headers=USER_HEADERS)[0],
                    200,
                )
            if i == 2:
                self.assertEqual(
                    _http_json(self.base_url, "POST", f"/admin/orders/{order['id']}/ship", headers=ADMIN_HEADERS)[0],
                    200,
                )

        status, page = _http_json(
            self.base_url,
            "GET",
            "/orders",
            headers=USER_HEADERS,
            params={"limit": 2, "offset": 1},
        )
        self.assertEqual(status, 200)
        self.assertEqual(page["total"], 5)
        self.assertEqual(page["limit"], 2)
        self.assertEqual(page["offset"], 1)
        self.assertEqual(len(page["items"]), 2)
        self.assertTrue(all(item["product_name"] == "Product p1" for item in page["items"]))

        status, paid = _http_json(
            self.base_url, "GET", "/orders", headers=USER_HEADERS, params={"status": "PAID"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(paid["total"], 3)
        self.assertTrue(all(item["status"] == "PAID" for item in paid["items"]))
        status, shipped = _http_json(
            self.base_url, "GET", "/orders", headers=USER_HEADERS, params={"status": "SHIPPED"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(shipped["total"], 1)
        status, canceled = _http_json(
            self.base_url, "GET", "/orders", headers=USER_HEADERS, params={"status": "CANCELED"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(canceled["total"], 1)

        for bad_params in (
            {"status": "UNKNOWN"},
            {"limit": 0},
            {"limit": 101},
            {"offset": -1},
            {"limit": "abc"},
        ):
            status, _ = _http_json(
                self.base_url, "GET", "/orders", headers=USER_HEADERS, params=bad_params
            )
            self.assertIn(status, (400, 422), f"params={bad_params!r}")

        status, summary = _http_json(
            self.base_url, "GET", "/users/me/summary", headers=USER_HEADERS
        )
        self.assertEqual(status, 200)
        self.assertEqual(summary["balance_cents"], 100_000 - 4_000)
        self.assertEqual(summary["paid_orders_count"], 3)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        self.assertEqual(summary["net_spent_cents"], 4_000)
        self.assertEqual(
            _http_json(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "ghost"})[0],
            404,
        )


if __name__ == "__main__":
    unittest.main()
