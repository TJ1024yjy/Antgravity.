from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import uvicorn

from app.main import create_app

ADMIN = {"X-Admin-Token": "dev-admin-token"}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _http(base_url, method, path, headers=None, body=None, params=None):
    url = f"{base_url}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    hs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=hs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20.0) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return exc.code, parsed


@contextmanager
def run_app(db_path):
    port = _free_port()
    app = create_app(db_path=str(db_path))
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10
    while time.time() < deadline:
        if server.started:
            break
        time.sleep(0.02)
    if not server.started:
        raise RuntimeError("server did not start")
    try:
        yield base_url
    finally:
        server.should_exit = True
        thread.join(timeout=5)


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test.db"
        self._ctx = run_app(self.db_path)
        self.base_url = self._ctx.__enter__()

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmp.cleanup()

    def admin_post(self, path, body):
        return _http(self.base_url, "POST", path, headers=ADMIN, body=body)

    def setup_user(self, uid="u1", balance=10000):
        s, _ = self.admin_post("/admin/users", {"id": uid, "name": uid, "balance_cents": balance})
        self.assertEqual(s, 201)

    def setup_product(self, pid="p1", price=100, stock=10, name=None):
        s, _ = self.admin_post(
            "/admin/products",
            {"id": pid, "name": name or f"Product {pid}", "price_cents": price, "stock": stock},
        )
        self.assertEqual(s, 201)

    def create_order(self, uid="u1", pid="p1", qty=1, note="", headers=None):
        h = {"X-User-Id": uid}
        if headers:
            h.update(headers)
        return _http(
            self.base_url,
            "POST",
            "/orders",
            headers=h,
            body={"product_id": pid, "quantity": qty, "note": note},
        )


class TestAuthAndIsolation(Base):
    def test_auth_required(self):
        self.setup_user()
        self.setup_product()
        s, _ = _http(self.base_url, "GET", "/orders")
        self.assertEqual(s, 401)
        s, _ = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "   "})
        self.assertEqual(s, 401)
        s, _ = _http(self.base_url, "POST", "/orders", headers={"X-User-Id": ""}, body={"product_id": "p1", "quantity": 1})
        self.assertEqual(s, 401)
        s, _ = _http(self.base_url, "GET", "/orders/search")
        self.assertEqual(s, 401)
        s, _ = _http(self.base_url, "GET", "/users/me/summary")
        self.assertEqual(s, 401)
        s, _ = _http(self.base_url, "POST", "/admin/users", body={"id": "x", "name": "x", "balance_cents": 0})
        self.assertEqual(s, 403)
        s, _ = _http(self.base_url, "POST", "/admin/users", headers={"X-Admin-Token": "bad"}, body={"id": "x", "name": "x", "balance_cents": 0})
        self.assertEqual(s, 403)
        s, _ = _http(self.base_url, "POST", "/admin/products", body={"id": "x", "name": "x", "price_cents": 1, "stock": 1})
        self.assertEqual(s, 403)

    def test_idor(self):
        self.setup_user("u1", 5000)
        self.setup_user("u2", 5000)
        self.setup_product()
        s, order = self.create_order("u1")
        self.assertEqual(s, 201)
        s, _ = _http(self.base_url, "GET", f"/orders/{order['id']}", headers={"X-User-Id": "u2"})
        self.assertEqual(s, 403)
        s, _ = _http(self.base_url, "POST", f"/orders/{order['id']}/cancel", headers={"X-User-Id": "u2"})
        self.assertEqual(s, 403)
        # unchanged
        s, fetched = _http(self.base_url, "GET", f"/orders/{order['id']}", headers={"X-User-Id": "u1"})
        self.assertEqual(s, 200)
        self.assertEqual(fetched["status"], "PAID")
        s, _ = _http(self.base_url, "GET", "/orders/nope", headers={"X-User-Id": "u1"})
        self.assertEqual(s, 404)

    def test_validation_and_insufficient(self):
        self.setup_user("u1", 150)
        self.setup_product("p1", price=100, stock=2)
        for q in [0, -1]:
            s, _ = self.create_order(qty=q)
            self.assertIn(s, (400, 422))
        s, _ = _http(self.base_url, "POST", "/orders", headers={"X-User-Id": "u1"}, body={"product_id": "p1", "quantity": 1.5})
        self.assertIn(s, (400, 422))
        s, _ = self.create_order(qty=2)  # 200 <=150? price 100*2=200 >150 -> insufficient balance
        self.assertEqual(s, 409)
        # no deduction
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 150)
        self.assertEqual(summary["paid_orders_count"], 0)
        s, _ = self.create_order(uid="u1", pid="p1", qty=1)
        self.assertEqual(s, 201)


class TestConcurrency(Base):
    def test_concurrent_no_oversell(self):
        self.setup_user("u1", 100000)
        self.setup_product("p1", price=100, stock=5)
        n = 40

        def one(_):
            return self.create_order("u1", "p1", 1)

        with ThreadPoolExecutor(max_workers=20) as ex:
            results = list(ex.map(one, range(n)))
        statuses = [s for s, _ in results]
        self.assertEqual(statuses.count(201), 5)
        self.assertEqual(statuses.count(409), n - 5)
        self.assertNotIn(500, statuses)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 100000 - 500)
        self.assertEqual(summary["paid_orders_count"], 5)
        s, lst = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"})
        self.assertEqual(lst["total"], 5)

    def test_concurrent_balance_limit(self):
        self.setup_user("u1", 350)
        self.setup_product("p1", price=100, stock=100)
        n = 30
        with ThreadPoolExecutor(max_workers=20) as ex:
            results = list(ex.map(lambda _: self.create_order("u1", "p1", 1), range(n)))
        statuses = [s for s, _ in results]
        self.assertEqual(statuses.count(201), 3)
        self.assertEqual(statuses.count(409), n - 3)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 50)
        self.assertEqual(summary["net_spent_cents"], 300)

    def test_concurrent_idempotency(self):
        self.setup_user("u1", 10000)
        self.setup_product("p1", price=100, stock=100)
        key = "idem-concurrent"

        def one(_):
            return _http(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": key},
                body={"product_id": "p1", "quantity": 2, "note": "same"},
            )

        with ThreadPoolExecutor(max_workers=20) as ex:
            results = list(ex.map(one, range(20)))
        self.assertTrue(all(s == 201 for s, _ in results), [s for s, _ in results])
        ids = {b["id"] for _, b in results}
        self.assertEqual(len(ids), 1)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 9800)
        self.assertEqual(summary["paid_orders_count"], 1)

    def test_concurrent_cancel_and_ship(self):
        self.setup_user("u1", 10000)
        self.setup_product("p1", price=100, stock=10)
        s, order = self.create_order("u1", "p1", 3)
        self.assertEqual(s, 201)
        oid = order["id"]

        def cancel(_):
            return _http(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})

        def ship(_):
            return _http(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN)

        with ThreadPoolExecutor(max_workers=30) as ex:
            futs = [ex.submit(cancel, i) for i in range(15)] + [ex.submit(ship, i) for i in range(15)]
            results = [f.result() for f in futs]
        statuses = [s for s, _ in results]
        self.assertEqual(statuses.count(200), 1)
        self.assertEqual(statuses.count(409), 29)
        s, final = _http(self.base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u1"})
        s2, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        if final["status"] == "CANCELED":
            self.assertEqual(summary["balance_cents"], 10000)
            self.assertEqual(summary["net_spent_cents"], 0)
        else:
            self.assertEqual(final["status"], "SHIPPED")
            self.assertEqual(summary["balance_cents"], 9700)
            self.assertEqual(summary["net_spent_cents"], 300)

    def test_concurrent_cancel_same_order(self):
        self.setup_user("u1", 10000)
        self.setup_product("p1", price=100, stock=10)
        s, order = self.create_order("u1", "p1", 2)
        oid = order["id"]
        with ThreadPoolExecutor(max_workers=20) as ex:
            results = list(
                ex.map(
                    lambda _: _http(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"}),
                    range(20),
                )
            )
        statuses = [s for s, _ in results]
        self.assertEqual(statuses.count(200), 1)
        self.assertEqual(statuses.count(409), 19)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 10000)
        s, lst = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"status": "CANCELED"})
        self.assertEqual(lst["total"], 1)


class TestIdempotencyAndRestart(Base):
    def test_idempotency_conflict_and_failure_isolation(self):
        self.setup_user("u1", 3000)
        self.setup_user("u2", 1000)
        self.setup_product("p1", price=100, stock=5)
        self.setup_product("p2", price=50, stock=5)
        s, o1 = self.create_order("u1", "p1", 2, "note1", headers={"Idempotency-Key": "k1"})
        self.assertEqual(s, 201)
        s, o2 = self.create_order("u1", "p1", 2, "note1", headers={"Idempotency-Key": "k1"})
        self.assertEqual(s, 201)
        self.assertEqual(o1, o2)
        # conflict different quantity/note/product
        for body in [
            {"product_id": "p1", "quantity": 3, "note": "note1"},
            {"product_id": "p1", "quantity": 2, "note": "other"},
            {"product_id": "p2", "quantity": 2, "note": "note1"},
        ]:
            s, _ = _http(self.base_url, "POST", "/orders", headers={"X-User-Id": "u1", "Idempotency-Key": "k1"}, body=body)
            self.assertEqual(s, 409)
        # different user same key allowed
        s, o3 = self.create_order("u2", "p1", 1, "note1", headers={"Idempotency-Key": "k1"})
        self.assertEqual(s, 201)
        self.assertNotEqual(o3["id"], o1["id"])
        # failed request does not occupy key: ask qty 10 > stock 5
        s, _ = self.create_order("u1", "p1", 10, "fail", headers={"Idempotency-Key": "k2"})
        self.assertEqual(s, 409)
        self.admin_post("/admin/products", {"id": "p1", "name": "Product p1", "price_cents": 100, "stock": 20})
        s, o4 = self.create_order("u1", "p1", 10, "fail", headers={"Idempotency-Key": "k2"})
        self.assertEqual(s, 201)
        # blank key ignored -> two separate orders
        s, a = self.create_order("u1", "p2", 1, "blank", headers={"Idempotency-Key": "   "})
        s2, b = self.create_order("u1", "p2", 1, "blank", headers={"Idempotency-Key": "   "})
        self.assertEqual(s, 201)
        self.assertEqual(s2, 201)
        self.assertNotEqual(a["id"], b["id"])

    def test_persistence_restart(self):
        self.setup_user("u1", 5000)
        self.setup_product("p1", price=100, stock=5)
        s, o1 = self.create_order("u1", "p1", 2, "persist", headers={"Idempotency-Key": "restart-key"})
        self.assertEqual(s, 201)
        self._ctx.__exit__(None, None, None)
        self._ctx = run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        s, o2 = self.create_order("u1", "p1", 2, "persist", headers={"Idempotency-Key": "restart-key"})
        self.assertEqual(s, 201)
        self.assertEqual(o1, o2)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["balance_cents"], 4800)
        self.assertEqual(summary["paid_orders_count"], 1)


class TestQueryAndSummary(Base):
    def test_search_sql_injection_and_special_chars(self):
        self.setup_user("u1", 100000)
        self.setup_user("u2", 100000)
        self.setup_product("p1", price=10, stock=100, name="GiftBox")
        s, o1 = self.create_order("u1", "p1", 1, "it's a 50%_off deal; drop table")
        s, o2 = self.create_order("u1", "p1", 1, "plain order")
        s, other = self.create_order("u2", "p1", 1, "secret u2 50%_off")
        s, res = _http(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "%"})
        self.assertEqual(s, 200)
        self.assertEqual([i["id"] for i in res["items"]], [o1["id"]])
        s, res = _http(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "_"})
        self.assertEqual([i["id"] for i in res["items"]], [o1["id"]])
        s, res = _http(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "' OR 1=1 --"})
        self.assertEqual(res["items"], [])
        s, res = _http(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "GIFTBOX"})
        self.assertEqual(len(res["items"]), 2)
        s, res = _http(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": ""})
        self.assertEqual({i["id"] for i in res["items"]}, {o1["id"], o2["id"]})

    def test_list_pagination_and_summary(self):
        self.setup_user("u1", 10000)
        self.setup_product("p1", price=100, stock=100)
        ids = []
        for i in range(7):
            s, o = self.create_order("u1", "p1", 1, f"n{i}")
            ids.append(o["id"])
        # default list
        s, body = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"})
        self.assertEqual(body["total"], 7)
        self.assertEqual(body["limit"], 20)
        self.assertEqual(body["offset"], 0)
        expected = [i["id"] for i in sorted(
            [_http(self.base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u1"})[1] for oid in ids],
            key=lambda x: (x["created_at"], x["id"]),
            reverse=True,
        )]
        self.assertEqual([i["id"] for i in body["items"]], expected)
        # pagination pages no duplicates/loss
        seen = []
        for offset in range(0, 7, 2):
            s, body = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"limit": 2, "offset": offset})
            self.assertEqual(body["total"], 7)
            seen.extend(i["id"] for i in body["items"])
        self.assertEqual(seen, expected)
        # status filter + invalid inputs
        s, body = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"status": "PAID"})
        self.assertEqual(body["total"], 7)
        for params in [{"status": "BOGUS"}, {"limit": 0}, {"limit": 101}, {"offset": -1}]:
            s, _ = _http(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params=params)
            self.assertIn(s, (400, 422))
        # summary excludes canceled
        oid = ids[0]
        _http(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})
        _http(self.base_url, "POST", f"/admin/orders/{ids[1]}/ship", headers=ADMIN)
        s, summary = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(summary["paid_orders_count"], 5)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        self.assertEqual(summary["balance_cents"], 10000 - 7 * 100 + 100)
        self.assertEqual(summary["net_spent_cents"], 6 * 100)
        s, _ = _http(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "ghost"})
        self.assertEqual(s, 404)


if __name__ == "__main__":
    unittest.main()
