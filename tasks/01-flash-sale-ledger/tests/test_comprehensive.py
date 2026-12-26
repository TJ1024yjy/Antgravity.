from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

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
) -> tuple[int, dict]:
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
        with urllib.request.urlopen(req, timeout=15.0) as resp:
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


class TestComprehensive(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "test.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def _seed(self, base_url: str):
        self.assertEqual(
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 100_000},
            )[0],
            201,
        )
        self.assertEqual(
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "u2", "name": "Bob", "balance_cents": 100_000},
            )[0],
            201,
        )
        self.assertEqual(
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "p1", "name": "Widget_100%", "price_cents": 1_000, "stock": 10},
            )[0],
            201,
        )

    def test_auth_and_idor(self):
        with _run_app(self.db_path) as base_url:
            # Admin auth required
            self.assertEqual(
                _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    body={"id": "u1", "name": "A", "balance_cents": 100},
                )[0],
                403,
            )
            self.assertEqual(
                _http_json(
                    base_url,
                    "POST",
                    "/admin/products",
                    headers={"X-Admin-Token": "wrong"},
                    body={"id": "p1", "name": "P", "price_cents": 10, "stock": 1},
                )[0],
                403,
            )
            self._seed(base_url)

            # Blank or missing X-User-Id -> 401
            self.assertEqual(_http_json(base_url, "GET", "/orders")[0], 401)
            self.assertEqual(
                _http_json(base_url, "GET", "/orders", headers={"X-User-Id": "   "})[0], 401
            )
            self.assertEqual(
                _http_json(base_url, "GET", "/users/me/summary", headers={"X-User-Id": "missing"})[0],
                404,
            )

            # Invalid quantities
            for bad_qty in (0, -2, 1.5, True, "2"):
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": bad_qty},
                )
                self.assertIn(code, (400, 422), f"expected 400/422 for qty={bad_qty!r}, got {code}")

            # IDOR
            st, ord1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": "secret"},
            )
            self.assertEqual(st, 201)
            oid = ord1["id"]

            self.assertEqual(
                _http_json(base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u2"})[0], 403
            )
            self.assertEqual(
                _http_json(base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u2"})[0],
                403,
            )
            self.assertEqual(
                _http_json(base_url, "GET", "/orders/nonexistent", headers={"X-User-Id": "u1"})[0],
                404,
            )
            self.assertEqual(
                _http_json(base_url, "POST", f"/admin/orders/{oid}/ship")[0],
                403,
            )

    def test_concurrent_flash_sale_no_oversell_or_overdraft(self):
        with _run_app(self.db_path) as base_url:
            for i in range(50):
                _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers=ADMIN_HEADERS,
                    body={"id": f"buyer-{i}", "name": f"B{i}", "balance_cents": 5_000},
                )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "hot", "name": "GPU", "price_cents": 1_000, "stock": 10},
            )

            def buy(i: int):
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": f"buyer-{i}"},
                    body={"product_id": "hot", "quantity": 1},
                )

            with ThreadPoolExecutor(max_workers=25) as ex:
                results = list(ex.map(buy, range(50)))

            statuses = [r[0] for r in results]
            self.assertEqual(statuses.count(500), 0)
            self.assertEqual(statuses.count(201), 10)
            self.assertEqual(statuses.count(409), 40)

            conn = sqlite3.connect(self.db_path)
            stock = conn.execute("SELECT stock FROM products WHERE id='hot'").fetchone()[0]
            paid_qty = conn.execute(
                "SELECT COALESCE(SUM(quantity), 0) FROM orders WHERE product_id='hot' AND status IN ('PAID','SHIPPED')"
            ).fetchone()[0]
            conn.close()
            self.assertEqual(stock, 0)
            self.assertEqual(paid_qty, 10)

            # Single user concurrent overdraft protection
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "poor", "name": "Poor", "balance_cents": 3_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "plenty", "name": "Toy", "price_cents": 1_000, "stock": 100},
            )
            with ThreadPoolExecutor(max_workers=20) as ex:
                res2 = list(
                    ex.map(
                        lambda _: _http_json(
                            base_url,
                            "POST",
                            "/orders",
                            headers={"X-User-Id": "poor"},
                            body={"product_id": "plenty", "quantity": 1},
                        ),
                        range(30),
                    )
                )
            st2 = [r[0] for r in res2]
            self.assertEqual(st2.count(500), 0)
            self.assertEqual(st2.count(201), 3)
            self.assertEqual(st2.count(409), 27)
            _, summary = _http_json(base_url, "GET", "/users/me/summary", headers={"X-User-Id": "poor"})
            self.assertEqual(summary["balance_cents"], 0)
            self.assertEqual(summary["net_spent_cents"], 3_000)

    def test_persistent_idempotency_and_conflicts(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "u1", "name": "A", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "u2", "name": "B", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "p1", "name": "Item", "price_cents": 2_000, "stock": 1},
            )

            # Failed order does not pollute idempotency key
            st_fail, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-retry"},
                body={"product_id": "p1", "quantity": 2},
            )
            self.assertEqual(st_fail, 409)

            # Restock and retry same key
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "p1", "name": "Item", "price_cents": 2_000, "stock": 10},
            )

            def submit(_):
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1", "Idempotency-Key": "k-retry"},
                    body={"product_id": "p1", "quantity": 2, "note": "n1"},
                )

            with ThreadPoolExecutor(max_workers=10) as ex:
                results = list(ex.map(submit, range(10)))
            self.assertTrue(all(r[0] == 201 for r in results))
            first_order = results[0][1]
            self.assertTrue(all(r[1] == first_order for r in results))

            # Conflict with different payload -> 409
            st_conf, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-retry"},
                body={"product_id": "p1", "quantity": 1, "note": "n1"},
            )
            self.assertEqual(st_conf, 409)

            # Different user same key -> allowed
            st_u2, ord_u2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k-retry"},
                body={"product_id": "p1", "quantity": 2, "note": "n1"},
            )
            self.assertEqual(st_u2, 201)
            self.assertNotEqual(ord_u2["id"], first_order["id"])

        # Restart server and verify idempotency persisted
        with _run_app(self.db_path) as base_url2:
            st_again, ord_again = _http_json(
                base_url2,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-retry"},
                body={"product_id": "p1", "quantity": 2, "note": "n1"},
            )
            self.assertEqual(st_again, 201)
            self.assertEqual(ord_again, first_order)
            _, summary = _http_json(base_url2, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
            self.assertEqual(summary["balance_cents"], 6_000)

    def test_state_machine_concurrency(self):
        with _run_app(self.db_path) as base_url:
            self._seed(base_url)
            _, o1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 2},
            )
            with ThreadPoolExecutor(max_workers=20) as ex:
                cancels = list(
                    ex.map(
                        lambda _: _http_json(
                            base_url, "POST", f"/orders/{o1['id']}/cancel", headers={"X-User-Id": "u1"}
                        )[0],
                        range(20),
                    )
                )
            self.assertEqual(cancels.count(200), 1)
            self.assertEqual(cancels.count(409), 19)

            # Shipping canceled order -> 409
            self.assertEqual(
                _http_json(base_url, "POST", f"/admin/orders/{o1['id']}/ship", headers=ADMIN_HEADERS)[0],
                409,
            )

            _, summary = _http_json(base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"})
            self.assertEqual(summary["balance_cents"], 100_000)
            self.assertEqual(summary["canceled_orders_count"], 1)
            self.assertEqual(summary["net_spent_cents"], 0)

            # Cancel vs ship race
            for _ in range(10):
                _, ox = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": 1},
                )
                with ThreadPoolExecutor(max_workers=2) as ex:
                    fc = ex.submit(
                        _http_json, base_url, "POST", f"/orders/{ox['id']}/cancel", headers={"X-User-Id": "u1"}
                    )
                    fs = ex.submit(
                        _http_json, base_url, "POST", f"/admin/orders/{ox['id']}/ship", headers=ADMIN_HEADERS
                    )
                    rc, rs = fc.result()[0], fs.result()[0]
                self.assertEqual(sorted([rc, rs]), [200, 409])

    def test_search_pagination_and_summary(self):
        with _run_app(self.db_path) as base_url:
            self._seed(base_url)
            _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": "50% off; 'special'_deal"},
            )
            _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": "ordinary"},
            )
            _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2"},
                body={"product_id": "p1", "quantity": 1, "note": "50% off bob"},
            )

            # Literal % and ' search scoped to u1
            for q, expected in [
                ("50%", 1),
                ("%", 2),  # matches product name Widget_100% on both u1 orders, NOT u2
                ("' OR 1=1 --", 0),
                ("special'_deal", 1),
                ("", 2),
            ]:
                st, body = _http_json(
                    base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params={"q": q}
                )
                self.assertEqual(st, 200)
                self.assertEqual(len(body["items"]), expected, f"q={q!r}")
                self.assertTrue(all(it["user_id"] == "u1" for it in body["items"]))

            # Pagination
            st, page = _http_json(
                base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params={"limit": 1, "offset": 0, "status": "PAID"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(page["total"], 2)
            self.assertEqual(len(page["items"]), 1)
            self.assertEqual(page["items"][0]["product_name"], "Widget_100%")

            self.assertEqual(
                _http_json(
                    base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"status": "BOGUS"}
                )[0],
                400,
            )
            self.assertEqual(
                _http_json(
                    base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"limit": 101}
                )[0],
                422,
            )
            self.assertEqual(
                _http_json(
                    base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params={"offset": -1}
                )[0],
                422,
            )

    def test_custom_admin_token_env(self):
        old = os.environ.get("ADMIN_TOKEN")
        os.environ["ADMIN_TOKEN"] = "custom-secret-xyz"
        try:
            with _run_app(self.db_path) as base_url:
                self.assertEqual(
                    _http_json(
                        base_url,
                        "POST",
                        "/admin/users",
                        headers=ADMIN_HEADERS,
                        body={"id": "u1", "name": "A", "balance_cents": 100},
                    )[0],
                    403,
                )
                self.assertEqual(
                    _http_json(
                        base_url,
                        "POST",
                        "/admin/users",
                        headers={"X-Admin-Token": "custom-secret-xyz"},
                        body={"id": "u1", "name": "A", "balance_cents": 100},
                    )[0],
                    201,
                )
        finally:
            if old is None:
                os.environ.pop("ADMIN_TOKEN", None)
            else:
                os.environ["ADMIN_TOKEN"] = old


if __name__ == "__main__":
    unittest.main()
