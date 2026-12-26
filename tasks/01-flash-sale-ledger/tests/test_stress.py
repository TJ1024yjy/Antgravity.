"""Self-written stress/edge tests for task-01 per PROBLEM.md requirements."""
from __future__ import annotations

import concurrent.futures
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tests.test_smoke import ADMIN_HEADERS, _http_json, _run_app


class StressBase(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "stress.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        self.admin = dict(ADMIN_HEADERS)

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def add_user(self, uid, balance):
        s, _ = _http_json(self.base_url, "POST", "/admin/users",
                          headers=self.admin,
                          body={"id": uid, "name": uid, "balance_cents": balance})
        assert s == 201, s

    def add_product(self, pid, price, stock):
        s, _ = _http_json(self.base_url, "POST", "/admin/products",
                          headers=self.admin,
                          body={"id": pid, "name": f"Product {pid}", "price_cents": price, "stock": stock})
        assert s == 201, s

    def db_rows(self, sql, params=()):
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.close()


class TestConcurrentOversell(StressBase):
    def test_no_oversell_50_buyers_stock_10(self):
        self.add_user("u1", 1_000_000)
        self.add_product("p1", 100, 10)
        n = 50
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futures = [
                pool.submit(_http_json, self.base_url, "POST", "/orders",
                            headers={"X-User-Id": "u1"},
                            body={"product_id": "p1", "quantity": 1, "note": f"race-{i}"})
                for i in range(n)
            ]
            results = [f.result() for f in futures]
        codes = [s for s, _ in results]
        self.assertEqual(codes.count(201), 10, f"expected exactly 10 successes, got {codes}")
        self.assertEqual(codes.count(409), 40)
        self.assertEqual(codes.count(500), 0)
        stock = self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0]
        self.assertEqual(stock, 0)
        paid_qty = self.db_rows(
            "SELECT SUM(quantity) FROM orders WHERE status IN ('PAID','SHIPPED')")[0][0]
        self.assertEqual(paid_qty, 10)
        bal = self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0]
        self.assertEqual(bal, 1_000_000 - 1000)
        # no leaked orders
        self.assertEqual(self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 10)

    def test_no_balance_overdraw_concurrent_same_user(self):
        # balance only allows 3 orders of 100 cents; 30 concurrent buyers
        self.add_user("u1", 300)
        self.add_product("p1", 100, 100)
        n = 30
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futures = [
                pool.submit(_http_json, self.base_url, "POST", "/orders",
                            headers={"X-User-Id": "u1"},
                            body={"product_id": "p1", "quantity": 1})
                for _ in range(n)
            ]
            results = [f.result() for f in futures]
        codes = [s for s, _ in results]
        self.assertEqual(codes.count(201), 3)
        self.assertEqual(codes.count(500), 0)
        bal = self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0]
        self.assertEqual(bal, 0)


class TestIdempotency(StressBase):
    def test_retry_same_key_same_body_returns_same_order(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 500, 10)
        headers = {"X-User-Id": "u1", "Idempotency-Key": "key-abc"}
        body = {"product_id": "p1", "quantity": 2, "note": "n1"}
        s1, o1 = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(s1, 201)
        s2, o2 = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(s2, 201)
        self.assertEqual(o1["id"], o2["id"])
        self.assertEqual(o1["created_at"], o2["created_at"])
        self.assertEqual(self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 1)
        stock = self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0]
        self.assertEqual(stock, 8)

    def test_same_key_diff_users_independent(self):
        self.add_user("u1", 10_000)
        self.add_user("u2", 10_000)
        self.add_product("p1", 100, 10)
        s1, o1 = _http_json(self.base_url, "POST", "/orders",
                            headers={"X-User-Id": "u1", "Idempotency-Key": "shared"},
                            body={"product_id": "p1", "quantity": 1})
        s2, o2 = _http_json(self.base_url, "POST", "/orders",
                            headers={"X-User-Id": "u2", "Idempotency-Key": "shared"},
                            body={"product_id": "p1", "quantity": 1})
        self.assertEqual(s1, 201)
        self.assertEqual(s2, 201)
        self.assertNotEqual(o1["id"], o2["id"])

    def test_same_key_diff_body_conflict(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 100, 10)
        h = {"X-User-Id": "u1", "Idempotency-Key": "k"}
        s1, _ = _http_json(self.base_url, "POST", "/orders", headers=h,
                           body={"product_id": "p1", "quantity": 1, "note": "a"})
        self.assertEqual(s1, 201)
        s2, _ = _http_json(self.base_url, "POST", "/orders", headers=h,
                           body={"product_id": "p1", "quantity": 2, "note": "a"})
        self.assertEqual(s2, 409)
        s3, _ = _http_json(self.base_url, "POST", "/orders", headers=h,
                           body={"product_id": "p1", "quantity": 1, "note": "b"})
        self.assertEqual(s3, 409)
        self.assertEqual(self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 1)

    def test_failure_does_not_pollute_key(self):
        self.add_user("u1", 100)  # only 1 affordable order at price 100... stock 5
        self.add_product("p1", 100, 5)
        h = {"X-User-Id": "u1", "Idempotency-Key": "k1"}
        s1, _ = _http_json(self.base_url, "POST", "/orders", headers=h,
                           body={"product_id": "p1", "quantity": 10})
        self.assertEqual(s1, 409)
        # top up balance, retry with same key must succeed
        s, _, = _http_json(self.base_url, "POST", "/admin/users", headers=self.admin,
                           body={"id": "u1", "name": "u1", "balance_cents": 10_000})
        self.assertEqual(s, 201)
        s2, o2 = _http_json(self.base_url, "POST", "/orders", headers=h,
                            body={"product_id": "p1", "quantity": 1})
        self.assertEqual(s2, 201)
        self.assertIsNotNone(o2["id"])

    def test_idempotency_survives_restart(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 500, 10)
        headers = {"X-User-Id": "u1", "Idempotency-Key": "restart-key"}
        body = {"product_id": "p1", "quantity": 1}
        s1, o1 = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(s1, 201)
        # restart the server against the same db
        self._ctx.__exit__(None, None, None)
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        s2, o2 = _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)
        self.assertEqual(s2, 201)
        self.assertEqual(o1["id"], o2["id"])
        self.assertEqual(self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 1)

    def test_concurrent_duplicate_key_one_order(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 100, 10)
        n = 20
        headers = {"X-User-Id": "u1", "Idempotency-Key": "dup"}
        body = {"product_id": "p1", "quantity": 1, "note": "dup"}
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futures = [
                pool.submit(_http_json, self.base_url, "POST", "/orders",
                            headers=headers, body=body)
                for _ in range(n)
            ]
            results = [f.result() for f in futures]
        codes = [s for s, _ in results]
        self.assertEqual(codes.count(500), 0)
        successes = [o for s, o in results if s == 201]
        self.assertTrue(len(successes) >= 1)
        ids = {o["id"] for o in successes}
        self.assertEqual(len(ids), 1, f"all 201s must be the same order, got {ids}")
        self.assertEqual(self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 1)
        self.assertEqual(self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0], 9)


class TestStateMachine(StressBase):
    def _make_order(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 100, 10)
        s, o = _http_json(self.base_url, "POST", "/orders",
                          headers={"X-User-Id": "u1"},
                          body={"product_id": "p1", "quantity": 2})
        self.assertEqual(s, 201)
        return o

    def test_20_concurrent_cancels_exactly_one_wins(self):
        o = self._make_order()
        n = 20
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futures = [
                pool.submit(_http_json, self.base_url, "POST",
                            f"/orders/{o['id']}/cancel", headers={"X-User-Id": "u1"})
                for _ in range(n)
            ]
            results = [f.result() for f in futures]
        codes = [s for s, _ in results]
        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), n - 1)
        self.assertEqual(codes.count(500), 0)
        bal = self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0]
        self.assertEqual(bal, 10_000)  # refunded exactly once
        stock = self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0]
        self.assertEqual(stock, 10)  # restored exactly once

    def test_concurrent_cancel_and_ship_one_winner(self):
        o = self._make_order()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            f_cancel = pool.submit(_http_json, self.base_url, "POST",
                                   f"/orders/{o['id']}/cancel", headers={"X-User-Id": "u1"})
            f_ship = pool.submit(_http_json, self.base_url, "POST",
                                 f"/admin/orders/{o['id']}/ship", headers=self.admin)
            (cs, _), (ss, _) = f_cancel.result(), f_ship.result()
        self.assertEqual(sorted([cs, ss]), [200, 409])
        final_status = self.db_rows(
            "SELECT status FROM orders WHERE id=?", (o["id"],))[0][0]
        self.assertIn(final_status, ("CANCELED", "SHIPPED"))
        if final_status == "CANCELED":
            bal = self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0]
            self.assertEqual(bal, 10_000)
            stock = self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0]
            self.assertEqual(stock, 10)
        else:
            bal = self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0]
            self.assertEqual(bal, 9_800)
            stock = self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0]
            self.assertEqual(stock, 8)

    def test_illegal_transitions(self):
        o = self._make_order()
        s, _ = _http_json(self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
                          headers=self.admin)
        self.assertEqual(s, 200)
        s, _ = _http_json(self.base_url, "POST", f"/orders/{o['id']}/cancel",
                          headers={"X-User-Id": "u1"})
        self.assertEqual(s, 409)
        s, _ = _http_json(self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
                          headers=self.admin)
        self.assertEqual(s, 409)


class TestSecurityAndAccess(StressBase):
    def _seed_two_users(self):
        self.add_user("u1", 10_000)
        self.add_user("u2", 10_000)
        self.add_product("p1", 100, 10)
        s, o = _http_json(self.base_url, "POST", "/orders",
                          headers={"X-User-Id": "u1"},
                          body={"product_id": "p1", "quantity": 1, "note": "secret-note"})
        self.assertEqual(s, 201)
        return o

    def test_missing_user_header_401(self):
        for path, method in [("/orders", "POST"), ("/orders", "GET"),
                             ("/orders/search", "GET"),
                             ("/users/me/summary", "GET")]:
            s, _ = _http_json(self.base_url, method, path,
                              body={"product_id": "p1", "quantity": 1} if method == "POST" else None)
            self.assertEqual(s, 401, path)

    def test_idor_get_and_cancel(self):
        o = self._seed_two_users()
        s, _ = _http_json(self.base_url, "GET", f"/orders/{o['id']}",
                          headers={"X-User-Id": "u2"})
        self.assertEqual(s, 403)
        s, _ = _http_json(self.base_url, "POST", f"/orders/{o['id']}/cancel",
                          headers={"X-User-Id": "u2"})
        self.assertEqual(s, 403)
        # status untouched
        status = self.db_rows("SELECT status FROM orders WHERE id=?", (o["id"],))[0][0]
        self.assertEqual(status, "PAID")
        s, _ = _http_json(self.base_url, "GET", "/orders/does-not-exist",
                          headers={"X-User-Id": "u1"})
        self.assertEqual(s, 404)

    def test_admin_auth_required(self):
        o = self._seed_two_users()
        s, _ = _http_json(self.base_url, "POST", "/admin/users",
                          headers={}, body={"id": "x", "name": "x", "balance_cents": 1})
        self.assertEqual(s, 403)
        s, _ = _http_json(self.base_url, "POST", "/admin/products",
                          headers={"X-Admin-Token": "wrong"},
                          body={"id": "x", "name": "x", "price_cents": 1, "stock": 1})
        self.assertEqual(s, 403)
        s, _ = _http_json(self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
                          headers={})
        self.assertEqual(s, 403)

    def test_search_literal_and_isolated(self):
        o = self._seed_two_users()
        # u2 creates its own order with note containing SQL wildcard chars
        s, o2 = _http_json(self.base_url, "POST", "/orders",
                           headers={"X-User-Id": "u2"},
                           body={"product_id": "p1", "quantity": 1,
                                 "note": "u2's 100% _note_; DROP TABLE orders;--"})
        self.assertEqual(s, 201)
        # u1 searching for SQL injection payload sees nothing of u2's
        s, body = _http_json(self.base_url, "GET", "/orders/search",
                             headers={"X-User-Id": "u1"},
                             params={"q": "'; DROP TABLE orders;--"})
        self.assertEqual(s, 200)
        for item in body["items"]:
            self.assertEqual(item["user_id"], "u1")
        # literal % _ matching: u2's note contains "%" and "_"
        s, body = _http_json(self.base_url, "GET", "/orders/search",
                             headers={"X-User-Id": "u2"},
                             params={"q": "100% _note"})
        self.assertEqual(s, 200)
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["items"][0]["id"], o2["id"])
        # wildcard-only q must not match everything (literal semantics)
        s, body = _http_json(self.base_url, "GET", "/orders/search",
                             headers={"X-User-Id": "u1"}, params={"q": "%"})
        self.assertEqual(len(body["items"]), 0)
        # tables still exist
        self.assertEqual(
            self.db_rows("SELECT COUNT(*) FROM orders")[0][0], 2)


class TestLedgerPaging(StressBase):
    def _seed(self, count=25):
        self.add_user("u1", 1_000_000)
        self.add_product("p1", 100, 500)
        for i in range(count):
            note = f"n{i}"
            if i % 5 == 0:
                note = "keeper" + note
            s, o = _http_json(self.base_url, "POST", "/orders",
                              headers={"X-User-Id": "u1"},
                              body={"product_id": "p1", "quantity": 1, "note": note})
            assert s == 201
        # cancel 3 to make statuses mixed
        s, body = _http_json(self.base_url, "GET", "/orders",
                             headers={"X-User-Id": "u1"}, params={"limit": 3})
        for item in body["items"]:
            s2, _ = _http_json(self.base_url, "POST", f"/orders/{item['id']}/cancel",
                               headers={"X-User-Id": "u1"})
            assert s2 == 200

    def test_pagination_and_total(self):
        self._seed(25)
        s, body = _http_json(self.base_url, "GET", "/orders",
                             headers={"X-User-Id": "u1"},
                             params={"limit": 10, "offset": 0})
        self.assertEqual(s, 200)
        self.assertEqual(body["total"], 25)
        self.assertEqual(len(body["items"]), 10)
        self.assertEqual(body["limit"], 10)
        self.assertEqual(body["offset"], 0)
        _, page2 = _http_json(self.base_url, "GET", "/orders",
                              headers={"X-User-Id": "u1"},
                              params={"limit": 10, "offset": 10})
        ids1 = [i["id"] for i in body["items"]]
        ids2 = [i["id"] for i in page2["items"]]
        self.assertEqual(len(set(ids1) & set(ids2)), 0)
        _, page3 = _http_json(self.base_url, "GET", "/orders",
                              headers={"X-User-Id": "u1"},
                              params={"limit": 10, "offset": 20})
        self.assertEqual(len(page3["items"]), 5)
        # deterministic sort: created_at DESC, id DESC
        all_ids = ids1 + ids2 + [i["id"] for i in page3["items"]]
        created = [self.db_rows("SELECT created_at FROM orders WHERE id=?", (i,))[0][0]
                   for i in all_ids]
        self.assertEqual(created, sorted(created, reverse=True))

    def test_status_filter(self):
        self._seed(10)
        s, body = _http_json(self.base_url, "GET", "/orders",
                             headers={"X-User-Id": "u1"}, params={"status": "CANCELED"})
        self.assertEqual(s, 200)
        self.assertEqual(body["total"], 3)
        self.assertTrue(all(i["status"] == "CANCELED" for i in body["items"]))
        s, _ = _http_json(self.base_url, "GET", "/orders",
                          headers={"X-User-Id": "u1"}, params={"status": "BOGUS"})
        self.assertIn(s, (400, 422))

    def test_param_bounds(self):
        self._seed(5)
        s, _ = _http_json(self.base_url, "GET", "/orders",
                          headers={"X-User-Id": "u1"}, params={"limit": 0})
        self.assertIn(s, (400, 422))
        s, _ = _http_json(self.base_url, "GET", "/orders",
                          headers={"X-User-Id": "u1"}, params={"limit": 101})
        self.assertIn(s, (400, 422))
        s, _ = _http_json(self.base_url, "GET", "/orders",
                          headers={"X-User-Id": "u1"}, params={"offset": -1})
        self.assertIn(s, (400, 422))

    def test_summary_excludes_canceled(self):
        self._seed(10)
        s, body = _http_json(self.base_url, "GET", "/users/me/summary",
                             headers={"X-User-Id": "u1"})
        self.assertEqual(s, 200)
        self.assertEqual(body["canceled_orders_count"], 3)
        self.assertEqual(body["paid_orders_count"], 7)
        self.assertEqual(body["net_spent_cents"], 700)
        self.assertEqual(body["balance_cents"], 1_000_000 - 700)

    def test_summary_user_missing_404(self):
        s, _ = _http_json(self.base_url, "GET", "/users/me/summary",
                          headers={"X-User-Id": "ghost"})
        self.assertEqual(s, 404)


class TestValidation(StressBase):
    def test_quantity_invalid(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 100, 10)
        for bad in [0, -1, -5]:
            s, _ = _http_json(self.base_url, "POST", "/orders",
                              headers={"X-User-Id": "u1"},
                              body={"product_id": "p1", "quantity": bad})
            self.assertIn(s, (400, 422), bad)
        # non-integer
        s, _ = _http_json(self.base_url, "POST", "/orders",
                          headers={"X-User-Id": "u1"},
                          body={"product_id": "p1", "quantity": 1.5})
        self.assertIn(s, (400, 422))
        # nothing mutated
        self.assertEqual(self.db_rows("SELECT stock FROM products WHERE id='p1'")[0][0], 10)
        self.assertEqual(self.db_rows("SELECT balance_cents FROM users WHERE id='u1'")[0][0], 10_000)

    def test_missing_user_or_product_404(self):
        self.add_user("u1", 10_000)
        self.add_product("p1", 100, 10)
        s, _ = _http_json(self.base_url, "POST", "/orders",
                          headers={"X-User-Id": "ghost"},
                          body={"product_id": "p1", "quantity": 1})
        self.assertEqual(s, 404)
        s, _ = _http_json(self.base_url, "POST", "/orders",
                          headers={"X-User-Id": "u1"},
                          body={"product_id": "ghost", "quantity": 1})
        self.assertEqual(s, 404)


if __name__ == "__main__":
    unittest.main()
