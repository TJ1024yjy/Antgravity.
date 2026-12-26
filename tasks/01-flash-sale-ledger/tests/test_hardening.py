from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import sqlite3
import tempfile
import unittest

from test_smoke import ADMIN_HEADERS, _http_json, _run_app


class HardeningTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "hardening.db"
        self._stack = ExitStack()
        self.base_url = self._stack.enter_context(_run_app(self.db_path))

    def tearDown(self):
        self._stack.close()
        self._tmpdir.cleanup()

    def restart_server(self):
        self._stack.close()
        self._stack = ExitStack()
        self.base_url = self._stack.enter_context(_run_app(self.db_path))

    def admin(self, method: str, path: str, body: dict | None = None):
        return _http_json(
            self.base_url,
            method,
            path,
            headers=ADMIN_HEADERS,
            body=body,
        )

    def create_user(self, user_id: str, balance: int):
        status, body = self.admin(
            "POST",
            "/admin/users",
            {"id": user_id, "name": user_id, "balance_cents": balance},
        )
        self.assertEqual(status, 201, body)

    def create_product(
        self,
        product_id: str,
        price: int,
        stock: int,
        name: str | None = None,
    ):
        status, body = self.admin(
            "POST",
            "/admin/products",
            {
                "id": product_id,
                "name": name or product_id,
                "price_cents": price,
                "stock": stock,
            },
        )
        self.assertEqual(status, 201, body)

    def order(
        self,
        user_id: str,
        product_id: str = "p1",
        quantity: int = 1,
        note: str = "",
        key: str | None = None,
    ):
        headers = {"X-User-Id": user_id}
        if key is not None:
            headers["Idempotency-Key"] = key
        return _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=headers,
            body={
                "product_id": product_id,
                "quantity": quantity,
                "note": note,
            },
        )

    def post_order_action(self, user_id: str, order_id: str, action: str):
        return _http_json(
            self.base_url,
            "POST",
            f"/orders/{order_id}/{action}",
            headers={"X-User-Id": user_id},
        )

    def db_value(self, sql: str, params: tuple = ()):
        conn = sqlite3.connect(self.db_path, timeout=30)
        try:
            return conn.execute(sql, params).fetchone()[0]
        finally:
            conn.close()

    def db_row(self, sql: str, params: tuple = ()):
        conn = sqlite3.connect(self.db_path, timeout=30)
        try:
            return conn.execute(sql, params).fetchone()
        finally:
            conn.close()

    def parallel(self, count: int, fn):
        with ThreadPoolExecutor(max_workers=count) as executor:
            return list(executor.map(lambda _: fn(), range(count)))

    def test_auth_idor_and_validation(self):
        self.create_user("u1", 10_000)
        self.create_user("u2", 10_000)
        self.create_product("p1", 100, 10)

        status, _ = _http_json(self.base_url, "GET", "/orders")
        self.assertEqual(status, 401)

        status, _ = _http_json(
            self.base_url,
            "POST",
            "/admin/products",
            body={"id": "x", "name": "x", "price_cents": 1, "stock": 1},
        )
        self.assertEqual(status, 403)

        status, order = self.order("u1")
        self.assertEqual(status, 201, order)

        status, _ = _http_json(
            self.base_url,
            "GET",
            f"/orders/{order['id']}",
            headers={"X-User-Id": "u2"},
        )
        self.assertEqual(status, 403)

        status, body = self.post_order_action("u2", order["id"], "cancel")
        self.assertEqual(status, 403, body)
        self.assertEqual(
            self.db_value("SELECT status FROM orders WHERE id = ?", (order["id"],)),
            "PAID",
        )

        status, fetched = _http_json(
            self.base_url,
            "GET",
            f"/orders/{order['id']}",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(status, 200, fetched)

        for bad_quantity in (0, -1, 1.5, True):
            status, _ = self.order("u1", quantity=bad_quantity)
            self.assertIn(status, (400, 422))

    def test_concurrent_orders_do_not_oversell(self):
        self.create_user("u1", 10_000_000)
        self.create_product("p1", 100, 10)

        results = self.parallel(40, lambda: self.order("u1"))
        counts = Counter(status for status, _ in results)

        self.assertEqual(counts[201], 10, results)
        self.assertEqual(counts[409], 30, results)
        self.assertNotIn(500, counts)

        self.assertEqual(
            self.db_value("SELECT stock FROM products WHERE id = 'p1'"), 0
        )
        self.assertEqual(
            self.db_value("SELECT balance_cents FROM users WHERE id = 'u1'"),
            10_000_000 - 10 * 100,
        )
        self.assertEqual(
            self.db_value(
                """
                SELECT COALESCE(SUM(quantity), 0)
                FROM orders
                WHERE product_id = 'p1' AND status IN ('PAID', 'SHIPPED')
                """
            ),
            10,
        )

    def test_concurrent_orders_do_not_overdraw_balance(self):
        self.create_user("u1", 500)
        self.create_product("p1", 100, 100)

        results = self.parallel(20, lambda: self.order("u1"))
        counts = Counter(status for status, _ in results)

        self.assertEqual(counts[201], 5, results)
        self.assertEqual(counts[409], 15, results)
        self.assertEqual(
            self.db_value("SELECT balance_cents FROM users WHERE id = 'u1'"), 0
        )
        self.assertEqual(
            self.db_value(
                "SELECT COALESCE(SUM(total_cents), 0) FROM orders WHERE user_id = 'u1'"
            ),
            500,
        )

    def test_concurrent_idempotent_requests_create_one_order(self):
        self.create_user("u1", 10_000)
        self.create_product("p1", 100, 10)

        results = self.parallel(
            20,
            lambda: self.order("u1", quantity=2, note="same", key="same-key"),
        )

        self.assertEqual({status for status, _ in results}, {201})
        order_ids = {body["id"] for _, body in results}
        self.assertEqual(len(order_ids), 1)
        self.assertEqual(
            self.db_value(
                "SELECT COUNT(*) FROM orders WHERE user_id = 'u1'"
            ),
            1,
        )
        self.assertEqual(
            self.db_value("SELECT stock FROM products WHERE id = 'p1'"), 8
        )
        self.assertEqual(
            self.db_value("SELECT balance_cents FROM users WHERE id = 'u1'"),
            9_800,
        )

    def test_idempotency_restart_conflict_and_failed_reuse(self):
        self.create_user("u1", 10_000)
        self.create_product("p1", 100, 10)

        first_status, first = self.order("u1", note="persist", key="restart-key")
        self.assertEqual(first_status, 201)

        self.restart_server()

        retry_status, retry = self.order("u1", note="persist", key="restart-key")
        self.assertEqual(retry_status, 201)
        self.assertEqual(retry["id"], first["id"])
        self.assertEqual(retry["created_at"], first["created_at"])
        self.assertEqual(
            self.db_value("SELECT COUNT(*) FROM orders WHERE user_id = 'u1'"),
            1,
        )

        conflict_status, conflict = self.order(
            "u1", quantity=2, note="changed", key="restart-key"
        )
        self.assertEqual(conflict_status, 409, conflict)
        self.assertEqual(
            self.db_value("SELECT COUNT(*) FROM orders WHERE user_id = 'u1'"),
            1,
        )

        # 失败请求不能占用幂等键；补货后相同请求可以成功。
        self.create_product("p2", 100, 1)
        failed_status, failed = self.order(
            "u1", product_id="p2", quantity=2, key="retry-after-failure"
        )
        self.assertEqual(failed_status, 409, failed)
        self.assertEqual(
            self.db_value(
                "SELECT COUNT(*) FROM idempotency_records WHERE idempotency_key = 'retry-after-failure'"
            ),
            0,
        )

        self.create_product("p2", 100, 2)
        success_status, success = self.order(
            "u1", product_id="p2", quantity=2, key="retry-after-failure"
        )
        self.assertEqual(success_status, 201, success)
        self.assertEqual(
            self.db_value(
                "SELECT COUNT(*) FROM orders WHERE id = ?",
                (success["id"],),
            ),
            1,
        )

    def test_concurrent_cancel_refunds_once(self):
        self.create_user("u1", 10_000)
        self.create_product("p1", 100, 100)
        _, order = self.order("u1", quantity=2)

        results = self.parallel(
            20,
            lambda: self.post_order_action("u1", order["id"], "cancel"),
        )
        counts = Counter(status for status, _ in results)

        self.assertEqual(counts[200], 1, results)
        self.assertEqual(counts[409], 19, results)
        self.assertEqual(
            self.db_value("SELECT status FROM orders WHERE id = ?", (order["id"],)),
            "CANCELED",
        )
        self.assertEqual(
            self.db_value("SELECT stock FROM products WHERE id = 'p1'"), 100
        )
        self.assertEqual(
            self.db_value("SELECT balance_cents FROM users WHERE id = 'u1'"),
            10_000,
        )

    def test_concurrent_cancel_and_ship_have_one_winner(self):
        self.create_user("u1", 10_000)
        self.create_product("p1", 100, 100)
        _, order = self.order("u1", quantity=3)

        with ThreadPoolExecutor(max_workers=20) as executor:
            futures = [
                executor.submit(self.post_order_action, "u1", order["id"], "cancel")
                for _ in range(10)
            ] + [
                executor.submit(
                    _http_json,
                    self.base_url,
                    "POST",
                    f"/admin/orders/{order['id']}/ship",
                    headers=ADMIN_HEADERS,
                )
                for _ in range(10)
            ]
            results = [future.result() for future in futures]

        counts = Counter(status for status, _ in results)
        self.assertEqual(counts[200], 1, results)
        self.assertEqual(counts[409], 19, results)

        status, stock, balance = self.db_row(
            """
            SELECT o.status, p.stock, u.balance_cents
            FROM orders o
            JOIN products p ON p.id = o.product_id
            JOIN users u ON u.id = o.user_id
            WHERE o.id = ?
            """,
            (order["id"],),
        )

        if status == "CANCELED":
            self.assertEqual(stock, 100)
            self.assertEqual(balance, 10_000)
        elif status == "SHIPPED":
            self.assertEqual(stock, 97)
            self.assertEqual(balance, 9_700)
        else:  # pragma: no cover - 并发结束后不可能仍为 PAID
            self.fail(f"unexpected final status: {status}")

    def test_search_literal_special_characters_and_user_isolation(self):
        self.create_user("u1", 10_000)
        self.create_user("u2", 10_000)
        special_name = '100%_ "quoted" 商品'
        self.create_product("p1", 100, 10, name=special_name)

        _, order = self.order("u1", note="note with % _ and \"quote\"; drop table")
        self.order("u2")

        for query in ("%", "_", '"quote"', "drop table", "100%_"):
            status, body = _http_json(
                self.base_url,
                "GET",
                "/orders/search",
                headers={"X-User-Id": "u1"},
                params={"q": query},
            )
            self.assertEqual(status, 200, query)
            self.assertEqual(
                [item["id"] for item in body["items"]],
                [order["id"]],
                query,
            )

        status, body = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u2"},
            params={"q": "drop table"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["items"], [])

    def test_pagination_filters_and_summary(self):
        self.create_user("u1", 1_000)
        self.create_product("p1", 100, 10)

        order_ids = []
        for index in range(3):
            status, order = self.order("u1", note=f"n{index}")
            self.assertEqual(status, 201)
            order_ids.append(order["id"])

        status, body = _http_json(
            self.base_url,
            "GET",
            "/orders",
            headers={"X-User-Id": "u1"},
            params={"limit": 2, "offset": 0},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["total"], 3)
        self.assertEqual(len(body["items"]), 2)

        status, body = _http_json(
            self.base_url,
            "GET",
            "/orders",
            headers={"X-User-Id": "u1"},
            params={"limit": 2, "offset": 2},
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(body["items"]), 1)

        status, body = _http_json(
            self.base_url,
            "GET",
            "/orders",
            headers={"X-User-Id": "u1"},
            params={"status": "PAID"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["total"], 3)

        status, _ = _http_json(
            self.base_url,
            "GET",
            "/orders",
            headers={"X-User-Id": "u1"},
            params={"status": "BAD"},
        )
        self.assertEqual(status, 400)

        for params in ({"limit": 0}, {"limit": 101}, {"offset": -1}):
            status, _ = _http_json(
                self.base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params=params,
            )
            self.assertEqual(status, 422, params)

        _, shipped = self.order("u1")
        self.admin("POST", f"/admin/orders/{shipped['id']}/ship")
        _, canceled = self.order("u1")
        self.post_order_action("u1", canceled["id"], "cancel")

        status, summary = _http_json(
            self.base_url,
            "GET",
            "/users/me/summary",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(status, 200, summary)
        self.assertEqual(summary["paid_orders_count"], 3)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        # 初始 1000，共创建 5 笔并取消 1 笔：1000 - 500 + 100 = 600。
        self.assertEqual(summary["balance_cents"], 600)
        self.assertEqual(summary["net_spent_cents"], 400)


if __name__ == "__main__":
    unittest.main()
