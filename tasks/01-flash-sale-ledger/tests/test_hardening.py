"""Concurrency / idempotency / state-machine / security regression tests.

These tests are additive; they do not modify or weaken tests/test_smoke.py.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import socket
import sqlite3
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

ADMIN_HEADERS = {"X-Admin-Token": "dev-admin-token"}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _http_json(base_url, method, path, *, headers=None, body=None, params=None):
    url = f"{base_url}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    req_headers = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30.0) as resp:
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
def _run_app(db_path: Path):
    port = _free_port()
    app = create_app(db_path=str(db_path))
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10.0
    while time.time() < deadline:
        if server.started:
            break
        time.sleep(0.02)
    if not server.started:
        raise RuntimeError("uvicorn server failed to start")
    try:
        yield base_url
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def _db_state(db_path: Path):
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        products = {r["id"]: dict(r) for r in conn.execute("SELECT * FROM products")}
        users = {r["id"]: dict(r) for r in conn.execute("SELECT * FROM users")}
        orders = [dict(r) for r in conn.execute("SELECT * FROM orders")]
        return users, products, orders
    finally:
        conn.close()


class _Base(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "test.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        self._seed()

    def _seed(self):
        s, _ = _http_json(
            self.base_url, "POST", "/admin/users", headers=ADMIN_HEADERS,
            body={"id": "u1", "name": "Alice", "balance_cents": 1_000_000},
        )
        assert s == 201
        s, _ = _http_json(
            self.base_url, "POST", "/admin/users", headers=ADMIN_HEADERS,
            body={"id": "u2", "name": "Bob", "balance_cents": 1_000_000},
        )
        assert s == 201
        s, _ = _http_json(
            self.base_url, "POST", "/admin/products", headers=ADMIN_HEADERS,
            body={"id": "p1", "name": "Keyboard", "price_cents": 100, "stock": 10},
        )
        assert s == 201

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def _order(self, user="u1", product="p1", qty=1, note="", headers=None):
        h = {"X-User-Id": user}
        if headers:
            h.update(headers)
        return _http_json(
            self.base_url, "POST", "/orders", headers=h,
            body={"product_id": product, "quantity": qty, "note": note},
        )


class TestAuthAndAccess(_Base):
    def test_missing_or_blank_user_header(self):
        for h in ({}, {"X-User-Id": "   "}):
            s, _ = _http_json(
                self.base_url, "POST", "/orders", headers=h,
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(s, 401)

    def test_admin_endpoints_require_token(self):
        s, _ = _http_json(
            self.base_url, "POST", "/admin/users",
            body={"id": "ux", "name": "X", "balance_cents": 1},
        )
        self.assertEqual(s, 403)
        s, _ = _http_json(
            self.base_url, "POST", "/admin/products",
            headers={"X-Admin-Token": "wrong"},
            body={"id": "px", "name": "X", "price_cents": 1, "stock": 1},
        )
        self.assertEqual(s, 403)
        s, o = self._order()
        s, _ = _http_json(
            self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
        )
        self.assertEqual(s, 403)

    def test_idor_get_and_cancel(self):
        s, o = self._order(user="u1", note="secret")
        self.assertEqual(s, 201)
        s, body = _http_json(
            self.base_url, "GET", f"/orders/{o['id']}", headers={"X-User-Id": "u2"},
        )
        self.assertEqual(s, 403)
        self.assertNotIn("secret", json.dumps(body))
        s, _ = _http_json(
            self.base_url, "POST", f"/orders/{o['id']}/cancel",
            headers={"X-User-Id": "u2"},
        )
        self.assertEqual(s, 403)
        s, fetched = _http_json(
            self.base_url, "GET", f"/orders/{o['id']}", headers={"X-User-Id": "u1"},
        )
        self.assertEqual(fetched["status"], "PAID")
        s, _ = _http_json(
            self.base_url, "GET", "/orders/nonexistent", headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s, 404)

    def test_quantity_validation(self):
        for bad in (0, -3, 1.5):
            s, _ = _http_json(
                self.base_url, "POST", "/orders", headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": bad},
            )
            self.assertIn(s, (400, 422))
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 10)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000)
        self.assertEqual(orders, [])

    def test_unknown_user_or_product(self):
        s, _ = self._order(user="ghost")
        self.assertEqual(s, 404)
        s, _ = self._order(product="ghost")
        self.assertEqual(s, 404)


class TestConcurrency(_Base):
    def test_no_oversell_under_40_parallel_buyers(self):
        def buy(i):
            return self._order(note=f"rush-{i}")[0]

        with ThreadPoolExecutor(max_workers=40) as pool:
            codes = list(pool.map(buy, range(40)))
        self.assertNotIn(500, codes)
        self.assertEqual(codes.count(201), 10)
        self.assertEqual(codes.count(409), 30)

        users, products, orders = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 0)
        paid_qty = sum(o["quantity"] for o in orders if o["status"] in ("PAID", "SHIPPED"))
        self.assertEqual(paid_qty, 10)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000 - 10 * 100)

    def test_no_overdraft_single_user_parallel(self):
        s, _ = _http_json(
            self.base_url, "POST", "/admin/users", headers=ADMIN_HEADERS,
            body={"id": "poor", "name": "Poor", "balance_cents": 550},
        )
        self.assertEqual(s, 201)
        s, _ = _http_json(
            self.base_url, "POST", "/admin/products", headers=ADMIN_HEADERS,
            body={"id": "big", "name": "Big Stock", "price_cents": 100, "stock": 1000},
        )
        self.assertEqual(s, 201)

        def buy(i):
            return self._order(user="poor", product="big")[0]

        with ThreadPoolExecutor(max_workers=30) as pool:
            codes = list(pool.map(buy, range(30)))
        self.assertNotIn(500, codes)
        self.assertEqual(codes.count(201), 5)
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(users["poor"]["balance_cents"], 50)
        self.assertEqual(products["big"]["stock"], 995)


class TestIdempotency(_Base):
    def test_retry_returns_same_order(self):
        h = {"Idempotency-Key": "key-1"}
        s1, o1 = self._order(note="n", headers=h)
        s2, o2 = self._order(note="n", headers=h)
        self.assertEqual((s1, s2), (201, 201))
        self.assertEqual(o1, o2)
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(len(orders), 1)
        self.assertEqual(products["p1"]["stock"], 9)

    def test_concurrent_duplicate_submissions(self):
        h = {"Idempotency-Key": "key-concurrent"}

        def buy(_):
            return self._order(note="dup", headers=h)

        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(buy, range(20)))
        codes = [r[0] for r in results]
        self.assertNotIn(500, codes)
        self.assertTrue(all(c == 201 for c in codes), codes)
        ids = {r[1]["id"] for r in results}
        self.assertEqual(len(ids), 1)
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(len(orders), 1)
        self.assertEqual(products["p1"]["stock"], 9)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000 - 100)

    def test_key_scope_per_user(self):
        h = {"Idempotency-Key": "shared"}
        s1, o1 = self._order(user="u1", headers=h)
        s2, o2 = self._order(user="u2", headers=h)
        self.assertEqual((s1, s2), (201, 201))
        self.assertNotEqual(o1["id"], o2["id"])

    def test_payload_conflict(self):
        h = {"Idempotency-Key": "key-conflict"}
        s1, _ = self._order(qty=1, headers=h)
        self.assertEqual(s1, 201)
        for kwargs in ({"qty": 2}, {"note": "different"}, {"product": "p2"}):
            if kwargs.get("product") == "p2":
                _http_json(
                    self.base_url, "POST", "/admin/products", headers=ADMIN_HEADERS,
                    body={"id": "p2", "name": "Mouse", "price_cents": 50, "stock": 5},
                )
            s, _ = self._order(headers=h, **kwargs)
            self.assertEqual(s, 409)
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(len(orders), 1)
        self.assertEqual(products["p1"]["stock"], 9)

    def test_failed_request_does_not_poison_key(self):
        _http_json(
            self.base_url, "POST", "/admin/products", headers=ADMIN_HEADERS,
            body={"id": "scarce", "name": "Scarce", "price_cents": 100, "stock": 0},
        )
        h = {"Idempotency-Key": "key-retry-after-fail"}
        s, _ = self._order(product="scarce", headers=h)
        self.assertEqual(s, 409)
        _http_json(
            self.base_url, "POST", "/admin/products", headers=ADMIN_HEADERS,
            body={"id": "scarce", "name": "Scarce", "price_cents": 100, "stock": 3},
        )
        s, o = self._order(product="scarce", headers=h)
        self.assertEqual(s, 201)
        self.assertEqual(o["product_id"], "scarce")

    def test_blank_key_ignored(self):
        h = {"Idempotency-Key": "   "}
        s1, o1 = self._order(headers=h)
        s2, o2 = self._order(headers=h)
        self.assertEqual((s1, s2), (201, 201))
        self.assertNotEqual(o1["id"], o2["id"])

    def test_idempotency_survives_restart(self):
        h = {"Idempotency-Key": "key-restart"}
        s1, o1 = self._order(note="persist", headers=h)
        self.assertEqual(s1, 201)
        # Restart the app on the same database file.
        self._ctx.__exit__(None, None, None)
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        s2, o2 = self._order(note="persist", headers=h)
        self.assertEqual(s2, 201)
        self.assertEqual(o1["id"], o2["id"])
        self.assertEqual(o1["created_at"], o2["created_at"])
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(len(orders), 1)
        self.assertEqual(products["p1"]["stock"], 9)


class TestStateMachine(_Base):
    def test_cancel_refunds_atomically(self):
        s, o = self._order(qty=2)
        s, canceled = _http_json(
            self.base_url, "POST", f"/orders/{o['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s, 200)
        self.assertEqual(canceled["status"], "CANCELED")
        users, products, _ = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 10)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000)
        s, _ = _http_json(
            self.base_url, "POST", f"/orders/{o['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s, 409)
        s, _ = _http_json(
            self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(s, 409)
        users, products, _ = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 10)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000)

    def test_ship_then_cancel_conflicts(self):
        s, o = self._order()
        s, _ = _http_json(
            self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(s, 200)
        s, _ = _http_json(
            self.base_url, "POST", f"/orders/{o['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s, 409)
        s, _ = _http_json(
            self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(s, 409)
        users, products, _ = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 9)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000 - 100)

    def test_20_parallel_cancels_exactly_one_wins(self):
        s, o = self._order(qty=3)

        def cancel(_):
            return _http_json(
                self.base_url, "POST", f"/orders/{o['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )[0]

        with ThreadPoolExecutor(max_workers=20) as pool:
            codes = list(pool.map(cancel, range(20)))
        self.assertNotIn(500, codes)
        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), 19)
        users, products, _ = _db_state(self.db_path)
        self.assertEqual(products["p1"]["stock"], 10)
        self.assertEqual(users["u1"]["balance_cents"], 1_000_000)

    def test_parallel_cancel_vs_ship(self):
        s, o = self._order(qty=2)
        barrier = threading.Barrier(2)

        def cancel():
            barrier.wait()
            return _http_json(
                self.base_url, "POST", f"/orders/{o['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )[0]

        def ship():
            barrier.wait()
            return _http_json(
                self.base_url, "POST", f"/admin/orders/{o['id']}/ship",
                headers=ADMIN_HEADERS,
            )[0]

        with ThreadPoolExecutor(max_workers=2) as pool:
            fc = pool.submit(cancel)
            fs = pool.submit(ship)
            c_cancel, c_ship = fc.result(), fs.result()
        self.assertEqual(sorted([c_cancel, c_ship]), [200, 409])
        users, products, orders = _db_state(self.db_path)
        status = orders[0]["status"]
        if status == "CANCELED":
            self.assertEqual(c_cancel, 200)
            self.assertEqual(products["p1"]["stock"], 10)
            self.assertEqual(users["u1"]["balance_cents"], 1_000_000)
        else:
            self.assertEqual(status, "SHIPPED")
            self.assertEqual(c_ship, 200)
            self.assertEqual(products["p1"]["stock"], 8)
            self.assertEqual(users["u1"]["balance_cents"], 1_000_000 - 200)


class TestSearchAndLedger(_Base):
    def test_search_literal_and_isolation(self):
        self._order(user="u1", note="100% off; DROP TABLE orders;--")
        self._order(user="u1", note="under_score")
        self._order(user="u2", note="100% other user")

        s, body = _http_json(
            self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"},
            params={"q": "%"},
        )
        self.assertEqual(s, 200)
        self.assertEqual(len(body["items"]), 1)
        self.assertIn("DROP TABLE", body["items"][0]["note"])

        s, body = _http_json(
            self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"},
            params={"q": "_"},
        )
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["items"][0]["note"], "under_score")

        s, body = _http_json(
            self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"},
            params={"q": "keyboard"},
        )
        self.assertEqual(len(body["items"]), 2)  # case-insensitive product name

        s, body = _http_json(
            self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"},
            params={"q": "' OR '1'='1"},
        )
        self.assertEqual(s, 200)
        self.assertEqual(body["items"], [])

        s, body = _http_json(
            self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"},
            params={"q": ""},
        )
        self.assertEqual(len(body["items"]), 2)
        # table still intact
        users, products, orders = _db_state(self.db_path)
        self.assertEqual(len(orders), 3)

    def test_pagination_total_and_filters(self):
        for i in range(7):
            self._order(note=f"o{i}")
        s, o = self._order(note="to-cancel")
        _http_json(
            self.base_url, "POST", f"/orders/{o['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        self._order(user="u2", note="other")

        s, body = _http_json(
            self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"},
            params={"limit": 3, "offset": 0},
        )
        self.assertEqual(s, 200)
        self.assertEqual(body["total"], 8)
        self.assertEqual(len(body["items"]), 3)
        self.assertEqual(body["limit"], 3)
        keys = [(i["created_at"], i["id"]) for i in body["items"]]
        self.assertEqual(keys, sorted(keys, reverse=True))
        self.assertTrue(all(i["product_name"] == "Keyboard" for i in body["items"]))

        s, body = _http_json(
            self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"},
            params={"status": "CANCELED"},
        )
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["items"][0]["status"], "CANCELED")

        s, body = _http_json(
            self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"},
            params={"status": "PAID", "limit": 100},
        )
        self.assertEqual(body["total"], 7)

        for params in ({"status": "BOGUS"}, {"limit": 0}, {"limit": 101}, {"offset": -1}):
            s, _ = _http_json(
                self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"},
                params=params,
            )
            self.assertIn(s, (400, 422))

    def test_summary_excludes_canceled(self):
        _, o1 = self._order(qty=1)
        _, o2 = self._order(qty=2)
        _, o3 = self._order(qty=3)
        _http_json(
            self.base_url, "POST", f"/orders/{o2['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        _http_json(
            self.base_url, "POST", f"/admin/orders/{o3['id']}/ship",
            headers=ADMIN_HEADERS,
        )
        s, summary = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s, 200)
        self.assertEqual(summary["paid_orders_count"], 1)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        self.assertEqual(summary["net_spent_cents"], 100 + 300)
        self.assertEqual(summary["balance_cents"], 1_000_000 - 400)
        s, _ = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "ghost"},
        )
        self.assertEqual(s, 404)


if __name__ == "__main__":
    unittest.main()