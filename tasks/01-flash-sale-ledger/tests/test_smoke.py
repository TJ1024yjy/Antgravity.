from __future__ import annotations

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
        with urllib.request.urlopen(req, timeout=10.0) as resp:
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


class TestSmoke(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "smoke.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()

        status, _ = _http_json(
            self.base_url,
            "POST",
            "/admin/users",
            headers=ADMIN_HEADERS,
            body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
        )
        self.assertEqual(status, 201)

        status, _ = _http_json(
            self.base_url,
            "POST",
            "/admin/products",
            headers=ADMIN_HEADERS,
            body={
                "id": "p1",
                "name": "Mechanical Keyboard",
                "price_cents": 2_500,
                "stock": 5,
            },
        )
        self.assertEqual(status, 201)

    def tearDown(self):
        self._ctx.__exit__(None, None, None)
        self._tmpdir.cleanup()

    def test_smoke_create_and_get_order(self):
        status, order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 2, "note": "rush delivery"},
        )
        self.assertEqual(status, 201)
        self.assertEqual(order["user_id"], "u1")
        self.assertEqual(order["product_id"], "p1")
        self.assertEqual(order["product_name"], "Mechanical Keyboard")
        self.assertEqual(order["quantity"], 2)
        self.assertEqual(order["total_cents"], 5_000)
        self.assertEqual(order["status"], "PAID")

        get_status, fetched = _http_json(
            self.base_url,
            "GET",
            f"/orders/{order['id']}",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(get_status, 200)
        self.assertEqual(fetched["id"], order["id"])

    def test_smoke_cancel_order(self):
        _, order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 1, "note": "cancel me"},
        )
        status, canceled = _http_json(
            self.base_url,
            "POST",
            f"/orders/{order['id']}/cancel",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(canceled["status"], "CANCELED")

    def test_smoke_ship_order(self):
        _, order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 1, "note": "ship me"},
        )
        status, shipped = _http_json(
            self.base_url,
            "POST",
            f"/admin/orders/{order['id']}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(status, 200)
        self.assertEqual(shipped["status"], "SHIPPED")

    def test_smoke_list_and_search_orders(self):
        _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 1, "note": "gift box"},
        )

        list_status, body = _http_json(
            self.base_url, "GET", "/orders", headers={"X-User-Id": "u1"}
        )
        self.assertEqual(list_status, 200)
        self.assertEqual(body["total"], 1)
        self.assertEqual(len(body["items"]), 1)

        search_status, search_body = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u1"},
            params={"q": "gift"},
        )
        self.assertEqual(search_status, 200)
        self.assertEqual(len(search_body["items"]), 1)

    def test_smoke_user_summary(self):
        _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 1, "note": "first"},
        )
        status, summary = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(summary["user_id"], "u1")
        self.assertEqual(summary["balance_cents"], 7_500)
        self.assertEqual(summary["paid_orders_count"], 1)
        self.assertEqual(summary["net_spent_cents"], 2_500)


if __name__ == "__main__":
    unittest.main()
