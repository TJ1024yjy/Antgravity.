from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
import tempfile
import threading
import unittest
from pathlib import Path

from test_smoke import ADMIN_HEADERS, _http_json, _run_app


class TestHardening(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "hard.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        self._admin("POST", "/admin/users", {"id": "u1", "name": "Alice", "balance_cents": 1_000_000})
        self._admin("POST", "/admin/users", {"id": "u2", "name": "Bob", "balance_cents": 1_000_000})
        self._admin("POST", "/admin/products", {"id": "p1", "name": "Widget Pro", "price_cents": 2500, "stock": 10})
        self._admin("POST", "/admin/products", {"id": "p2", "name": "Gadget 100%_pure", "price_cents": 100, "stock": 5000})

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def _admin(self, method, path, body=None):
        status, data = _http_json(self.base_url, method, path, headers=ADMIN_HEADERS, body=body)
        return status, data

    def _buy(self, user, body, ikey=None):
        headers = {"X-User-Id": user}
        if ikey is not None:
            headers["Idempotency-Key"] = ikey
        return _http_json(self.base_url, "POST", "/orders", headers=headers, body=body)

    def test_auth_and_idor_and_admin_guard(self):
        for method, path in [
            ("POST", "/orders"),
            ("GET", "/orders"),
            ("GET", "/orders/search?q=x"),
            ("GET", "/orders/none"),
            ("POST", "/orders/none/cancel"),
            ("GET", "/users/me/summary"),
        ]:
            for hdrs in ({}, {"X-User-Id": "   "}):
                st, _ = _http_json(self.base_url, method, path, headers=hdrs, body={"product_id": "p1", "quantity": 1} if method == "POST" and path == "/orders" else None)
                self.assertEqual(st, 401, f"{method} {path} -> {st}")

        _, order = self._buy("u1", {"product_id": "p1", "quantity": 1})
        oid = order["id"]
        self.assertEqual(_http_json(self.base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u2"})[0], 403)
        self.assertEqual(_http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u2"})[0], 403)
        self.assertEqual(_http_json(self.base_url, "GET", "/orders/does-not-exist", headers={"X-User-Id": "u1"})[0], 404)
        self.assertEqual(_http_json(self.base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u1"})[1]["status"], "PAID")

        # Admin auth checks, including dynamic env override.
        self.assertEqual(_http_json(self.base_url, "POST", "/admin/users", body={"id": "x", "name": "x", "balance_cents": 1})[0], 403)
        self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers={"X-Admin-Token": "bad"})[0], 403)
        old = os.environ.get("ADMIN_TOKEN")
        try:
            os.environ["ADMIN_TOKEN"] = "secret-token-xyz"
            self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)[0], 403)
            self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers={"X-Admin-Token": "secret-token-xyz"})[0], 200)
        finally:
            if old is None:
                os.environ.pop("ADMIN_TOKEN", None)
            else:
                os.environ["ADMIN_TOKEN"] = old

    def test_flash_sale_oversell_and_balance_limits(self):
        results = []
        lock = threading.Lock()
        barrier = threading.Barrier(50)

        def worker(i):
            body = {"product_id": "p1", "quantity": 1, "note": f"req {i}"}
            barrier.wait()
            st, data = self._buy("u1" if i % 2 == 0 else "u2", body)
            with lock:
                results.append((st, data))

        with ThreadPoolExecutor(max_workers=50) as ex:
            list(ex.map(worker, range(50)))

        codes = [s for s, _ in results]
        self.assertEqual(codes.count(201), 10, f"unexpected statuses: {codes}")
        self.assertEqual(codes.count(409), 40)
        self.assertNotIn(500, codes)

        # Stock invariant on p1: fetch remaining stock by attempting with huge qty -> 409, and summary check.
        s1, sum1 = _http_json(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(s1, 200)
        _, orders1 = _http_json(self.base_url, "GET", "/orders?limit=100", headers={"X-User-Id": "u1"})
        _, orders2 = _http_json(self.base_url, "GET", "/orders?limit=100", headers={"X-User-Id": "u2"})
        all_items = orders1["items"] + orders2["items"]
        active_qty = sum(o["quantity"] for o in all_items if o["status"] in ("PAID", "SHIPPED"))
        self.assertEqual(active_qty, 10)
        u1_spent = sum(o["total_cents"] for o in orders1["items"])
        self.assertEqual(sum1["balance_cents"], 1_000_000 - u1_spent)

        # Balance limit: user u2 now gets reset to exact 4-item budget on a fresh product.
        self._admin("POST", "/admin/users", {"id": "u3", "name": "Limited", "balance_cents": 4000})
        self._admin("POST", "/admin/products", {"id": "p3", "name": "LimitedItem", "price_cents": 1000, "stock": 100})
        with ThreadPoolExecutor(max_workers=40) as ex:
            res = list(ex.map(lambda _: self._buy("u3", {"product_id": "p3", "quantity": 1}), range(40)))
        self.assertEqual([s for s, _ in res].count(201), 4)
        self.assertFalse(any(s == 500 for s, _ in res))

        # Invalid quantities
        for bad_q in (0, -5, 1.5, "abc"):
            st, _ = self._buy("u1", {"product_id": "p1", "quantity": bad_q})
            self.assertIn(st, (400, 422), f"bad quantity {bad_q} gave {st}")

    def test_persistent_idempotency_and_concurrency(self):
        body = {"product_id": "p1", "quantity": 2, "note": "idem"}
        st1, r1 = self._buy("u1", body, ikey="key-1")
        self.assertEqual(st1, 201)
        st2, r2 = self._buy("u1", body, ikey="key-1")
        self.assertEqual(st2, 201)
        self.assertEqual(r1, r2)

        # Different user same key is independent
        st_u2, r_u2 = self._buy("u2", body, ikey="key-1")
        self.assertEqual(st_u2, 201)
        self.assertNotEqual(r_u2["id"], r1["id"])

        # Conflicting body with same key -> 409, no side effects
        st_c, _ = self._buy("u1", {"product_id": "p1", "quantity": 3, "note": "idem"}, ikey="key-1")
        self.assertEqual(st_c, 409)
        st_c2, _ = self._buy("u1", {"product_id": "p1", "quantity": 2, "note": "different"}, ikey="key-1")
        self.assertEqual(st_c2, 409)

        # Concurrent identical submissions
        with ThreadPoolExecutor(max_workers=30) as ex:
            res = list(ex.map(lambda _: self._buy("u2", body, ikey="concurrent-key"), range(30)))
        self.assertTrue(all(s == 201 for s, _ in res), [s for s, _ in res])
        ids = {d["id"] for _, d in res}
        self.assertEqual(len(ids), 1)

        # Failure does not pollute key
        big = {"product_id": "p1", "quantity": 999, "note": "too-big"}
        self.assertEqual(self._buy("u1", big, ikey="retry-later")[0], 409)
        self._admin("POST", "/admin/products", {"id": "p-big", "name": "Big", "price_cents": 10, "stock": 2000})
        # Same key for a different purchasable body after failure works too
        st_ok, _ = self._buy("u1", {"product_id": "p-big", "quantity": 1, "note": "ok"}, ikey="retry-later")
        self.assertEqual(st_ok, 201)

        # Restart persistence check: stop server and reopen on same SQLite file.
        self._ctx.__exit__(None, None, None)
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        st_after, r_after = self._buy("u1", body, ikey="key-1")
        self.assertEqual(st_after, 201)
        self.assertEqual(r_after, r1)

    def test_state_machine_races(self):
        _, order = self._buy("u1", {"product_id": "p1", "quantity": 1, "note": "race"})
        oid = order["id"]

        # 20 concurrent cancels: exactly one 200.
        with ThreadPoolExecutor(max_workers=20) as ex:
            res = list(ex.map(lambda _: _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"}), range(20)))
        codes = [s for s, _ in res]
        self.assertEqual(codes.count(200), 1, codes)
        self.assertEqual(codes.count(409), 19)

        # Ship on canceled -> 409
        self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)[0], 409)

        # Cancel vs ship race on fresh order
        for _ in range(5):
            _, o2 = self._buy("u1", {"product_id": "p2", "quantity": 1})
            o2id = o2["id"]
            barrier = threading.Barrier(20)

            def act(i):
                barrier.wait()
                if i % 2 == 0:
                    return _http_json(self.base_url, "POST", f"/orders/{o2id}/cancel", headers={"X-User-Id": "u1"})
                return _http_json(self.base_url, "POST", f"/admin/orders/{o2id}/ship", headers=ADMIN_HEADERS)

            with ThreadPoolExecutor(max_workers=20) as ex:
                rr = list(ex.map(act, range(20)))
            statuses = [s for s, _ in rr]
            self.assertEqual(statuses.count(200), 1, statuses)
            self.assertEqual(statuses.count(409), 19)
            _, final = _http_json(self.base_url, "GET", f"/orders/{o2id}", headers={"X-User-Id": "u1"})
            self.assertIn(final["status"], ("CANCELED", "SHIPPED"))

    def test_search_literal_and_pagination_and_summary(self):
        self._admin("POST", "/admin/products", {"id": "p4", "name": "Plain Mug", "price_cents": 100, "stock": 100})
        notes = ["Alpha 100% done", "alpha_bet", "quote ' and \" and ; DROP TABLE orders;--", "other"]
        for n in notes:
            self.assertEqual(self._buy("u1", {"product_id": "p4", "quantity": 1, "note": n})[0], 201)
        self._buy("u2", {"product_id": "p4", "quantity": 1, "note": "alpha secret of u2"})

        def search(q):
            st, body = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": q})
            self.assertEqual(st, 200)
            return [x["note"] for x in body["items"]]

        self.assertEqual(search("ALPHA"), ["alpha_bet", "Alpha 100% done"])
        self.assertEqual(search("%"), ["Alpha 100% done"])
        self.assertEqual(search("_"), ["alpha_bet"])
        self.assertEqual(search("; DROP TABLE"), ["quote ' and \" and ; DROP TABLE orders;--"])
        self.assertEqual(len(search("")), 4)
        self.assertFalse(any("u2" in x for x in search("secret")))

        # Status transitions + pagination
        _, lst = _http_json(self.base_url, "GET", "/orders?status=PAID&limit=2&offset=1", headers={"X-User-Id": "u1"})
        self.assertEqual(lst["total"], 4)
        self.assertEqual(lst["limit"], 2)
        self.assertEqual(lst["offset"], 1)
        self.assertEqual(len(lst["items"]), 2)
        self.assertEqual(lst["items"][0]["product_name"], "Plain Mug")

        for q in ("status=BOGUS", "limit=0", "limit=101", "offset=-1"):
            st, _ = _http_json(self.base_url, "GET", f"/orders?{q}", headers={"X-User-Id": "u1"})
            self.assertIn(st, (400, 422), q)

        # Cancel 1, ship 1 -> summary net_spent = 2 * 100
        all_u1 = _http_json(self.base_url, "GET", "/orders?limit=100", headers={"X-User-Id": "u1"})[1]["items"]
        first = all_u1[0]["id"]
        second = all_u1[1]["id"]
        self.assertEqual(_http_json(self.base_url, "POST", f"/orders/{first}/cancel", headers={"X-User-Id": "u1"})[0], 200)
        self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{second}/ship", headers=ADMIN_HEADERS)[0], 200)
        _, summary = _http_json(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        # u1 also had 1 order from p1 earlier? No: this test method created fresh DB in setUp.
        self.assertEqual(summary["paid_orders_count"], 2)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        self.assertEqual(summary["net_spent_cents"], 300)
        self.assertEqual(summary["balance_cents"], 1_000_000 - 300)


if __name__ == "__main__":
    unittest.main()
