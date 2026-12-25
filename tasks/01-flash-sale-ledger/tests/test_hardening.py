from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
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


def _http_json(
    base_url: str,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: dict | None = None,
    params: dict[str, object] | None = None,
    timeout: float = 20.0,
) -> tuple[int, dict]:
    url = f"{base_url}{path}"
    if params is not None:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    req_headers = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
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


class BaseFlashTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "flash.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()
        self._admin_call(
            "/admin/users",
            {"id": "u1", "name": "Alice", "balance_cents": 100_000},
        )
        self._admin_call(
            "/admin/users",
            {"id": "u2", "name": "Bob", "balance_cents": 100_000},
        )
        self._admin_call(
            "/admin/products",
            {"id": "p1", "name": "Mechanical Keyboard", "price_cents": 2_500, "stock": 20},
        )

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def _admin_call(self, path: str, body: dict):
        status, resp = _http_json(
            self.base_url, "POST", path, headers=ADMIN_HEADERS, body=body
        )
        self.assertEqual(status, 201, resp)
        return resp

    def _create_order(self, user: str, qty: int = 1, note: str = "", key: str | None = None, product: str = "p1"):
        headers = {"X-User-Id": user}
        if key is not None:
            headers["Idempotency-Key"] = key
        return _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers=headers,
            body={"product_id": product, "quantity": qty, "note": note},
        )

    def _product_stock(self, pid: str = "p1") -> int:
        conn = sqlite3.connect(str(self.db_path))
        try:
            return conn.execute("SELECT stock FROM products WHERE id = ?", (pid,)).fetchone()[0]
        finally:
            conn.close()

    def _balance(self, uid: str) -> int:
        conn = sqlite3.connect(str(self.db_path))
        try:
            return conn.execute("SELECT balance_cents FROM users WHERE id = ?", (uid,)).fetchone()[0]
        finally:
            conn.close()


class TestAuthAndSecurity(BaseFlashTest):
    def test_missing_and_blank_user_header(self):
        for headers in ({}, {"X-User-Id": ""}, {"X-User-Id": "   "}):
            self.assertEqual(_http_json(self.base_url, "GET", "/orders", headers=headers)[0], 401)
            self.assertEqual(_http_json(self.base_url, "GET", "/orders/search", headers=headers)[0], 401)
            self.assertEqual(_http_json(self.base_url, "GET", "/users/me/summary", headers=headers)[0], 401)
            self.assertEqual(_http_json(self.base_url, "GET", "/orders/nonexistent", headers=headers)[0], 401)
            self.assertEqual(_http_json(self.base_url, "POST", "/orders/nonexistent/cancel", headers=headers)[0], 401)
            status, _ = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers=headers,
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(status, 401)

    def test_admin_token_required(self):
        cases = [
            ("/admin/users", {"id": "x", "name": "X", "balance_cents": 1}),
            ("/admin/products", {"id": "x", "name": "X", "price_cents": 1, "stock": 1}),
        ]
        for path, body in cases:
            self.assertEqual(_http_json(self.base_url, "POST", path, body=body)[0], 403)
            self.assertEqual(
                _http_json(self.base_url, "POST", path, headers={"X-Admin-Token": "wrong"}, body=body)[0],
                403,
            )
        self.assertEqual(
            _http_json(self.base_url, "POST", "/admin/orders/whatever/ship")[0], 403
        )
        self.assertEqual(
            _http_json(
                self.base_url,
                "POST",
                "/admin/orders/whatever/ship",
                headers={"X-Admin-Token": "bad"},
            )[0],
            403,
        )

    def test_custom_admin_token_env(self):
        os.environ["ADMIN_TOKEN"] = "secret-xyz"
        try:
            self.assertEqual(
                _http_json(
                    self.base_url,
                    "POST",
                    "/admin/users",
                    headers=ADMIN_HEADERS,
                    body={"id": "u3", "name": "C", "balance_cents": 10},
                )[0],
                403,
            )
            self.assertEqual(
                _http_json(
                    self.base_url,
                    "POST",
                    "/admin/users",
                    headers={"X-Admin-Token": "secret-xyz"},
                    body={"id": "u3", "name": "C", "balance_cents": 10},
                )[0],
                201,
            )
        finally:
            os.environ.pop("ADMIN_TOKEN", None)

    def test_idor_protection(self):
        _, order = self._create_order("u1", qty=2, note="private")
        self.assertEqual(_http_json(self.base_url, "GET", f"/orders/{order['id']}", headers={"X-User-Id": "u2"})[0], 403)
        self.assertEqual(_http_json(self.base_url, "POST", f"/orders/{order['id']}/cancel", headers={"X-User-Id": "u2"})[0], 403)
        self.assertEqual(_http_json(self.base_url, "GET", "/orders/ord_missing", headers={"X-User-Id": "u1"})[0], 404)
        self.assertEqual(_http_json(self.base_url, "POST", "/orders/ord_missing/cancel", headers={"X-User-Id": "u1"})[0], 404)

        # Still PAID and untouched
        s, fetched = _http_json(self.base_url, "GET", f"/orders/{order['id']}", headers={"X-User-Id": "u1"})
        self.assertEqual(s, 200)
        self.assertEqual(fetched["status"], "PAID")

    def test_quantity_validation_and_missing_entities(self):
        for bad_qty in (0, -1, -100, 1.5, "abc"):
            status, _ = self._create_order("u1", qty=bad_qty)
            self.assertIn(status, (400, 422), f"qty={bad_qty} -> {status}")
        self.assertEqual(self._product_stock(), 20)
        self.assertEqual(self._balance("u1"), 100_000)

        self.assertEqual(self._create_order("ghost", qty=1)[0], 404)
        self.assertEqual(self._create_order("u1", qty=1, product="missing-prod")[0], 404)


class TestSearchLedgerAndSummary(BaseFlashTest):
    def test_search_literal_and_isolated(self):
        self._create_order("u1", qty=1, note="50% off_item")
        self._create_order("u1", qty=1, note="100% discount")
        self._create_order("u1", qty=1, note="plain note")
        self._create_order("u2", qty=1, note="50% secret of u2")

        # Only u1's orders, matches product name case-insensitively
        s, res = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "mechanical KEY"})
        self.assertEqual(s, 200)
        self.assertEqual(len(res["items"]), 3)

        # '%' must be literal, not wildcard
        s, res = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "%"})
        self.assertEqual(s, 200)
        self.assertEqual(len(res["items"]), 2)
        self.assertTrue(all("u2" not in (i["user_id"],) for i in res["items"]))

        # '_' must be literal
        s, res = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": "_"})
        self.assertEqual(s, 200)
        self.assertEqual(len(res["items"]), 1)
        self.assertEqual(res["items"][0]["note"], "50% off_item")

        # SQLi attempts treated as plain literal substrings
        for payload in ("' OR 1=1 --", "'; DROP TABLE orders; --", "' OR '1'='1"):
            s, res = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": payload})
            self.assertEqual(s, 200)
            self.assertEqual(res["items"], [])

        # Empty q returns all own orders sorted DESC
        s, res = _http_json(self.base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": ""})
        self.assertEqual(s, 200)
        self.assertEqual(len(res["items"]), 3)
        self.assertTrue(all(i["user_id"] == "u1" for i in res["items"]))

    def test_pagination_filter_and_ordering(self):
        self._admin_call("/admin/products", {"id": "p1", "name": "Mechanical Keyboard", "price_cents": 2_500, "stock": 100})
        created_ids = []
        for i in range(25):
            _, o = self._create_order("u1", qty=1, note=f"order-{i}")
            created_ids.append(o["id"])
        self._create_order("u2", qty=1, note="bob-order")

        # Cancel 5 of them, ship 5 of them
        for oid in created_ids[:5]:
            _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})
        for oid in created_ids[5:10]:
            _http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)

        s, body = _http_json(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"status": "PAID", "limit": 10, "offset": 0})
        self.assertEqual(s, 200)
        self.assertEqual(body["total"], 15)
        self.assertEqual(len(body["items"]), 10)
        self.assertTrue(all("product_name" in i for i in body["items"]))

        s, page2 = _http_json(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"status": "PAID", "limit": 10, "offset": 10})
        self.assertEqual(s, 200)
        self.assertEqual(page2["total"], 15)
        self.assertEqual(len(page2["items"]), 5)
        all_paids = body["items"] + page2["items"]
        sort_keys = [(i["created_at"], i["id"]) for i in all_paids]
        self.assertEqual(sort_keys, sorted(sort_keys, reverse=True))
        self.assertEqual(len({i["id"] for i in all_paids}), 15)

        for params in ({"status": "INVALID"}, {"limit": 0}, {"limit": 101}, {"offset": -1}):
            s, _ = _http_json(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params=params)
            self.assertIn(s, (400, 422), f"{params} -> {s}")

    def test_summary_net_spent_excludes_canceled(self):
        _, o1 = self._create_order("u1", qty=2)  # 5000 PAID
        _, o2 = self._create_order("u1", qty=1)  # 2500 SHIPPED
        _, o3 = self._create_order("u1", qty=4)  # 10000 CANCELED
        s_ship, _ = _http_json(self.base_url, "POST", f"/admin/orders/{o2['id']}/ship", headers=ADMIN_HEADERS)
        self.assertEqual(s_ship, 200)
        s_cancel, _ = _http_json(self.base_url, "POST", f"/orders/{o3['id']}/cancel", headers={"X-User-Id": "u1"})
        self.assertEqual(s_cancel, 200)

        s, summary = _http_json(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
        self.assertEqual(s, 200)
        self.assertEqual(summary["paid_orders_count"], 1)
        self.assertEqual(summary["shipped_orders_count"], 1)
        self.assertEqual(summary["canceled_orders_count"], 1)
        self.assertEqual(summary["net_spent_cents"], 7_500)
        self.assertEqual(summary["balance_cents"], 100_000 - 7_500)

        self.assertEqual(_http_json(self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "nobody"})[0], 404)


class TestIdempotency(BaseFlashTest):
    def test_sequential_replay_and_conflict_and_scope(self):
        s1, o1 = self._create_order("u1", qty=2, note="hello", key="k1")
        s2, o2 = self._create_order("u1", qty=2, note="hello", key="k1")
        self.assertEqual(s1, 201)
        self.assertEqual(s2, 201)
        self.assertEqual(o1, o2)
        self.assertEqual(self._product_stock(), 18)
        self.assertEqual(self._balance("u1"), 100_000 - 5_000)

        # Different body with same key -> 409
        self.assertEqual(self._create_order("u1", qty=3, note="hello", key="k1")[0], 409)
        self.assertEqual(self._create_order("u1", qty=2, note="different", key="k1")[0], 409)
        self._admin_call("/admin/products", {"id": "p2", "name": "Mouse", "price_cents": 1000, "stock": 10})
        self.assertEqual(self._create_order("u1", qty=2, note="hello", key="k1", product="p2")[0], 409)
        self.assertEqual(self._product_stock(), 18)

        # Different user with same key -> independent order
        s3, o3 = self._create_order("u2", qty=2, note="hello", key="k1")
        self.assertEqual(s3, 201)
        self.assertNotEqual(o3["id"], o1["id"])

    def test_failure_does_not_consume_key(self):
        # Stock is 20 -> order of 25 fails with 409
        s1, _ = self._create_order("u1", qty=25, key="retry-key")
        self.assertEqual(s1, 409)
        self._admin_call("/admin/products", {"id": "p1", "name": "Mechanical Keyboard", "price_cents": 2_500, "stock": 50})
        s2, o2 = self._create_order("u1", qty=25, key="retry-key")
        self.assertEqual(s2, 201)
        self.assertEqual(o2["quantity"], 25)

        # Insufficient balance
        self._admin_call("/admin/users", {"id": "poor", "name": "Poor", "balance_cents": 100})
        s3, _ = self._create_order("poor", qty=1, key="poor-key")
        self.assertEqual(s3, 409)
        self._admin_call("/admin/users", {"id": "poor", "name": "Poor", "balance_cents": 10_000})
        s4, _ = self._create_order("poor", qty=1, key="poor-key")
        self.assertEqual(s4, 201)

    def test_blank_idempotency_key_ignored(self):
        s1, o1 = self._create_order("u1", qty=1, note="a", key="   ")
        s2, o2 = self._create_order("u1", qty=1, note="b", key="   ")
        self.assertEqual(s1, 201)
        self.assertEqual(s2, 201)
        self.assertNotEqual(o1["id"], o2["id"])

    def test_persistent_across_restart_and_concurrent(self):
        # Concurrent same key + body -> all 201 and same id
        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(lambda _: self._create_order("u1", qty=2, note="race", key="concurrent-k"), range(30)))
        self.assertTrue(all(s == 201 for s, _ in results), [s for s, _ in results])
        ids = {o["id"] for _, o in results}
        self.assertEqual(len(ids), 1)
        self.assertEqual(self._product_stock(), 18)
        self.assertEqual(self._balance("u1"), 95_000)

        # Restart service on same db file
        self._ctx.__exit__(None, None, None)
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()

        s, o = self._create_order("u1", qty=2, note="race", key="concurrent-k")
        self.assertEqual(s, 201)
        self.assertEqual(o["id"], next(iter(ids)))
        self.assertEqual(self._product_stock(), 18)
        self.assertEqual(self._balance("u1"), 95_000)


class TestConcurrencyAndStateMachine(BaseFlashTest):
    def test_no_oversell_under_flash_sale(self):
        self._admin_call("/admin/users", {"id": "u1", "name": "Alice", "balance_cents": 10_000_000})
        self._admin_call("/admin/products", {"id": "p1", "name": "Mechanical Keyboard", "price_cents": 2_500, "stock": 13})

        with ThreadPoolExecutor(max_workers=50) as pool:
            results = list(pool.map(lambda _: self._create_order("u1", qty=1), range(50)))
        statuses = [s for s, _ in results]
        self.assertNotIn(500, statuses)
        self.assertEqual(statuses.count(201), 13)
        self.assertEqual(statuses.count(409), 37)
        self.assertEqual(self._product_stock(), 0)

        s, body = _http_json(self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"limit": 100})
        paid_qty = sum(i["quantity"] for i in body["items"] if i["status"] in ("PAID", "SHIPPED"))
        self.assertEqual(13, paid_qty)

    def test_no_balance_overdraft(self):
        # 7 orders affordable (7*2500=17500), balance 18000
        self._admin_call("/admin/users", {"id": "u1", "name": "Alice", "balance_cents": 18_000})
        self._admin_call("/admin/products", {"id": "p1", "name": "Mechanical Keyboard", "price_cents": 2_500, "stock": 100})
        with ThreadPoolExecutor(max_workers=40) as pool:
            results = list(pool.map(lambda _: self._create_order("u1", qty=1), range(40)))
        statuses = [s for s, _ in results]
        self.assertNotIn(500, statuses)
        self.assertEqual(statuses.count(201), 7)
        self.assertEqual(self._balance("u1"), 500)

    def test_cancel_and_ship_legal_and_illegal_transitions(self):
        _, o = self._create_order("u1", qty=3)
        oid = o["id"]
        s, canceled = _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})
        self.assertEqual(s, 200)
        self.assertEqual(canceled["status"], "CANCELED")
        self.assertEqual(self._product_stock(), 20)
        self.assertEqual(self._balance("u1"), 100_000)

        self.assertEqual(_http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})[0], 409)
        self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)[0], 409)
        self.assertEqual(self._product_stock(), 20)
        self.assertEqual(self._balance("u1"), 100_000)

        _, o2 = self._create_order("u1", qty=2)
        s, shipped = _http_json(self.base_url, "POST", f"/admin/orders/{o2['id']}/ship", headers=ADMIN_HEADERS)
        self.assertEqual(s, 200)
        self.assertEqual(shipped["status"], "SHIPPED")
        self.assertEqual(_http_json(self.base_url, "POST", f"/orders/{o2['id']}/cancel", headers={"X-User-Id": "u1"})[0], 409)
        self.assertEqual(_http_json(self.base_url, "POST", f"/admin/orders/{o2['id']}/ship", headers=ADMIN_HEADERS)[0], 409)

    def test_20_concurrent_cancels_refund_once(self):
        _, o = self._create_order("u1", qty=4)
        oid = o["id"]
        self.assertEqual(self._product_stock(), 16)
        self.assertEqual(self._balance("u1"), 90_000)

        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(lambda _: _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"}), range(20)))
        statuses = [s for s, _ in results]
        self.assertEqual(statuses.count(200), 1)
        self.assertEqual(statuses.count(409), 19)
        self.assertEqual(self._product_stock(), 20)
        self.assertEqual(self._balance("u1"), 100_000)

    def test_cancel_vs_ship_race_single_winner(self):
        for trial in range(10):
            _, o = self._create_order("u1", qty=1)
            oid = o["id"]
            ops = [
                lambda: _http_json(self.base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"})
            ] * 5 + [
                lambda: _http_json(self.base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS)
            ] * 5
            with ThreadPoolExecutor(max_workers=10) as pool:
                results = list(pool.map(lambda fn: fn(), ops))
            winners = [(s, b) for s, b in results if s == 200]
            losers = [(s, b) for s, b in results if s != 200]
            self.assertEqual(len(winners), 1)
            self.assertTrue(all(s == 409 for s, _ in losers))

            final_status = winners[0][1]["status"]
            self.assertIn(final_status, ("CANCELED", "SHIPPED"))
            s, fetched = _http_json(self.base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u1"})
            self.assertEqual(fetched["status"], final_status)


if __name__ == "__main__":
    unittest.main()
