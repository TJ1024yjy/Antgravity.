from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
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
    body: object | None = None,
    raw_body: bytes | None = None,
    params: dict[str, object] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict]:
    url = f"{base_url}{path}"
    if params is not None:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    req_headers = dict(headers or {})
    data = raw_body
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    elif raw_body is not None:
        req_headers.setdefault("Content-Type", "application/json")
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


@contextmanager
def _run_subprocess_app(db_path: Path, admin_token: str | None = None):
    port = _free_port()
    env = os.environ.copy()
    env["DATABASE_PATH"] = str(db_path)
    if admin_token is not None:
        env["ADMIN_TOKEN"] = admin_token
    else:
        env.pop("ADMIN_TOKEN", None)

    task_dir = str(Path(__file__).resolve().parent.parent)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "error",
        ],
        cwd=task_dir,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    base_url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 15.0
    ready = False
    while time.time() < deadline:
        if proc.poll() is not None:
            stderr = proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
            raise RuntimeError(f"subprocess uvicorn exited early: {stderr}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                ready = True
                break
        except OSError:
            time.sleep(0.05)
    if not ready:
        proc.terminate()
        proc.wait(timeout=5.0)
        raise RuntimeError("subprocess uvicorn failed to bind port")
    try:
        yield base_url
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5.0)
        if proc.stderr:
            proc.stderr.close()


class TestComprehensive(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "comprehensive.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def _create_user(self, base_url: str, uid: str, balance_cents: int, name: str | None = None):
        status, body = _http_json(
            base_url,
            "POST",
            "/admin/users",
            headers=ADMIN_HEADERS,
            body={"id": uid, "name": name or f"User {uid}", "balance_cents": balance_cents},
        )
        self.assertEqual(status, 201, body)
        return body

    def _create_product(
        self, base_url: str, pid: str, name: str, price_cents: int, stock: int
    ):
        status, body = _http_json(
            base_url,
            "POST",
            "/admin/products",
            headers=ADMIN_HEADERS,
            body={"id": pid, "name": name, "price_cents": price_cents, "stock": stock},
        )
        self.assertEqual(status, 201, body)
        return body

    def _db_query(self, sql: str, params: tuple = ()):
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.close()

    def test_auth_admin_and_user_isolation(self):
        with _run_app(self.db_path) as base_url:
            # Missing or blank X-User-Id -> 401 on every user endpoint
            for bad_headers in ({}, {"X-User-Id": ""}, {"X-User-Id": "   \t  "}):
                for method, path, body in (
                    ("POST", "/orders", {"product_id": "p1", "quantity": 1}),
                    ("GET", "/orders", None),
                    ("GET", "/orders/search?q=abc", None),
                    ("GET", "/orders/ord_missing", None),
                    ("POST", "/orders/ord_missing/cancel", None),
                    ("GET", "/users/me/summary", None),
                ):
                    code, _ = _http_json(base_url, method, path, headers=bad_headers, body=body)
                    self.assertEqual(code, 401, (method, path, bad_headers, code))

            # Missing or wrong X-Admin-Token -> 403 (including empty/malformed body)
            for bad_headers in (
                {},
                {"X-Admin-Token": ""},
                {"X-Admin-Token": "wrong"},
                {"X-Admin-Token": "dev-admin-token-extra"},
            ):
                for path, body in (
                    ("/admin/users", {"id": "u1", "name": "A", "balance_cents": 100}),
                    ("/admin/users", {}),
                    ("/admin/products", {"id": "p1", "name": "P", "price_cents": 10, "stock": 1}),
                    ("/admin/products", {}),
                    ("/admin/orders/ord_missing/ship", None),
                ):
                    code, _ = _http_json(base_url, "POST", path, headers=bad_headers, body=body)
                    self.assertEqual(code, 403, (path, bad_headers, code))

            # Setup users & product
            self._create_user(base_url, "u1", 10_000)
            self._create_user(base_url, "u2", 10_000)
            self._create_product(base_url, "p1", "Keyboard", 2_000, 5)

            # Nonexistent user/product -> 404
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "ghost"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(code, 404)
            code, _ = _http_json(
                base_url,
                "GET",
                "/users/me/summary",
                headers={"X-User-Id": "ghost"},
            )
            self.assertEqual(code, 404)
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "no-prod", "quantity": 1},
            )
            self.assertEqual(code, 404)

            # Nonexistent user lists/searches -> empty 200
            code, body = _http_json(base_url, "GET", "/orders", headers={"X-User-Id": "ghost"})
            self.assertEqual(code, 200)
            self.assertEqual(body["total"], 0)
            self.assertEqual(body["items"], [])
            code, body = _http_json(
                base_url, "GET", "/orders/search", headers={"X-User-Id": "ghost"}, params={"q": ""}
            )
            self.assertEqual(code, 200)
            self.assertEqual(body["items"], [])

            # SQLi in X-User-Id -> treated literally
            code, body = _http_json(
                base_url, "GET", "/orders", headers={"X-User-Id": "' OR '1'='1"}
            )
            self.assertEqual(code, 200)
            self.assertEqual(body["items"], [])

            # Create order for u1 and test IDOR protection from u2
            code, order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": "secret note"},
            )
            self.assertEqual(code, 201)
            oid = order["id"]

            code, body = _http_json(
                base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u2"}
            )
            self.assertEqual(code, 403)
            self.assertNotIn("secret note", json.dumps(body))

            code, body = _http_json(
                base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u2"}
            )
            self.assertEqual(code, 403)

            # Verify u1's order was NOT modified
            code, fetched = _http_json(
                base_url, "GET", f"/orders/{oid}", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(code, 200)
            self.assertEqual(fetched["status"], "PAID")

            # Ship order, then verify u2 still gets 403 (not 409) when attempting cancel
            code, _ = _http_json(
                base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS
            )
            self.assertEqual(code, 200)
            code, _ = _http_json(
                base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u2"}
            )
            self.assertEqual(code, 403)

            # Missing order -> 404
            for method, path in (
                ("GET", "/orders/ord_nonexistent"),
                ("POST", "/orders/ord_nonexistent/cancel"),
            ):
                code, _ = _http_json(base_url, method, path, headers={"X-User-Id": "u1"})
                self.assertEqual(code, 404)
            code, _ = _http_json(
                base_url, "POST", "/admin/orders/ord_nonexistent/ship", headers=ADMIN_HEADERS
            )
            self.assertEqual(code, 404)

    def test_custom_admin_token_env(self):
        old = os.environ.get("ADMIN_TOKEN")
        os.environ["ADMIN_TOKEN"] = "super-secret-令牌-42"
        try:
            with _run_app(self.db_path) as base_url:
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers=ADMIN_HEADERS,
                    body={"id": "u1", "name": "A", "balance_cents": 100},
                )
                self.assertEqual(code, 403)

                # Send valid token directly via raw latin-1 header is not applicable for non-ASCII in HTTP;
                # use ASCII token for HTTP wire test.
                os.environ["ADMIN_TOKEN"] = "super-secret-ascii-token"
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers={"X-Admin-Token": "super-secret-ascii-token"},
                    body={"id": "u1", "name": "A", "balance_cents": 100},
                )
                self.assertEqual(code, 201)
        finally:
            if old is None:
                os.environ.pop("ADMIN_TOKEN", None)
            else:
                os.environ["ADMIN_TOKEN"] = old

    def test_parameter_and_boundary_validation(self):
        with _run_app(self.db_path) as base_url:
            self._create_user(base_url, "u1", 10_000)
            self._create_product(base_url, "p1", "Mouse", 1_000, 5)
            self._create_product(base_url, "p_free", "Sticker", 0, 3)
            self._create_product(base_url, "p_huge", "Diamond", 10**17, 100)

            for bad_qty in (0, -1, -999, 1.5, 2.0, "2", True, False, None, 10**30):
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": bad_qty},
                )
                self.assertIn(code, (400, 422), (bad_qty, code))

            # Negative admin inputs rejected
            code, _ = _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=ADMIN_HEADERS,
                body={"id": "u_neg", "name": "Bad", "balance_cents": -1},
            )
            self.assertIn(code, (400, 422))
            code, _ = _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "p_neg", "name": "Bad", "price_cents": -1, "stock": 1},
            )
            self.assertIn(code, (400, 422))
            code, _ = _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=ADMIN_HEADERS,
                body={"id": "p_neg2", "name": "Bad", "price_cents": 1, "stock": -1},
            )
            self.assertIn(code, (400, 422))

            # Huge valid 64-bit quantity > stock -> 409
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 10**18},
            )
            self.assertEqual(code, 409)

            # price_cents * quantity > 2**63 - 1 -> 409 (no OverflowError / 500)
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p_huge", "quantity": 100},
            )
            self.assertEqual(code, 409)

            # Stock and balance untouched after failures
            prod = self._db_query("SELECT stock FROM products WHERE id = 'p1'")[0]
            user = self._db_query("SELECT balance_cents FROM users WHERE id = 'u1'")[0]
            self.assertEqual(prod["stock"], 5)
            self.assertEqual(user["balance_cents"], 10_000)

            # Free product order succeeds
            code, free_order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p_free", "quantity": 2},
            )
            self.assertEqual(code, 201)
            self.assertEqual(free_order["total_cents"], 0)

    def test_high_concurrency_oversell_prevention_50_users(self):
        with _run_app(self.db_path) as base_url:
            initial_stock = 10
            num_users = 50
            price = 1_500
            initial_balance = 5_000

            self._create_product(base_url, "p_flash", "GPU", price, initial_stock)
            for i in range(num_users):
                self._create_user(base_url, f"u{i}", initial_balance)

            barrier = threading.Barrier(num_users)

            def _buy(idx: int):
                barrier.wait(timeout=10.0)
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": f"u{idx}"},
                    body={"product_id": "p_flash", "quantity": 1, "note": f"rush-{idx}"},
                )

            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=num_users) as pool:
                results = list(pool.map(_buy, range(num_users)))
            elapsed = time.perf_counter() - t0

            codes = [r[0] for r in results]
            self.assertNotIn(500, codes)
            self.assertEqual(codes.count(201), initial_stock, f"codes={codes}")
            self.assertEqual(codes.count(409), num_users - initial_stock, f"codes={codes}")

            stock = self._db_query("SELECT stock FROM products WHERE id = 'p_flash'")[0]["stock"]
            self.assertEqual(stock, 0)
            orders = self._db_query("SELECT * FROM orders WHERE product_id = 'p_flash'")
            self.assertEqual(len(orders), initial_stock)
            total_qty = sum(o["quantity"] for o in orders if o["status"] in ("PAID", "SHIPPED"))
            self.assertEqual(initial_stock - stock, total_qty)

            for i in range(num_users):
                bal = self._db_query("SELECT balance_cents FROM users WHERE id = ?", (f"u{i}",))[0][
                    "balance_cents"
                ]
                spent = sum(
                    o["total_cents"]
                    for o in orders
                    if o["user_id"] == f"u{i}" and o["status"] in ("PAID", "SHIPPED")
                )
                self.assertGreaterEqual(bal, 0)
                self.assertEqual(initial_balance - bal, spent)

            self.assertLess(elapsed, 10.0, f"50 concurrent orders took {elapsed:.3f}s")

    def test_high_concurrency_same_user_balance_consistency(self):
        with _run_app(self.db_path) as base_url:
            initial_balance = 7_500
            price = 1_000
            initial_stock = 100
            self._create_user(base_url, "whale", initial_balance)
            self._create_product(base_url, "p1", "Widget", price, initial_stock)

            requests_count = 40
            barrier = threading.Barrier(requests_count)

            def _buy(i: int):
                barrier.wait(timeout=10.0)
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "whale"},
                    body={"product_id": "p1", "quantity": 1, "note": f"n-{i}"},
                )

            with ThreadPoolExecutor(max_workers=requests_count) as pool:
                results = list(pool.map(_buy, range(requests_count)))

            codes = [r[0] for r in results]
            self.assertNotIn(500, codes)
            self.assertEqual(codes.count(201), 7)
            self.assertEqual(codes.count(409), 33)

            bal = self._db_query("SELECT balance_cents FROM users WHERE id = 'whale'")[0][
                "balance_cents"
            ]
            stock = self._db_query("SELECT stock FROM products WHERE id = 'p1'")[0]["stock"]
            self.assertEqual(bal, 500)
            self.assertEqual(stock, 93)

    def test_multiprocess_concurrency_oversell_prevention(self):
        with _run_subprocess_app(self.db_path) as url1, _run_subprocess_app(self.db_path) as url2:
            self._create_product(url1, "p_mp", "Console", 500, 5)
            for i in range(30):
                self._create_user(url1, f"mp_u{i}", 5_000)

            barrier = threading.Barrier(30)

            def _buy(idx: int):
                target = url1 if idx % 2 == 0 else url2
                barrier.wait(timeout=10.0)
                return _http_json(
                    target,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": f"mp_u{idx}"},
                    body={"product_id": "p_mp", "quantity": 1},
                )

            with ThreadPoolExecutor(max_workers=30) as pool:
                results = list(pool.map(_buy, range(30)))

            codes = [r[0] for r in results]
            self.assertNotIn(500, codes)
            self.assertEqual(codes.count(201), 5, f"codes={codes}")
            self.assertEqual(codes.count(409), 25, f"codes={codes}")
            stock = self._db_query("SELECT stock FROM products WHERE id = 'p_mp'")[0]["stock"]
            self.assertEqual(stock, 0)

    def test_persistent_idempotency_conflicts_concurrency_and_restart(self):
        with _run_app(self.db_path) as base_url:
            self._create_user(base_url, "u1", 2_000)
            self._create_user(base_url, "u2", 2_000)
            self._create_product(base_url, "p1", "Keyboard", 2_000, 1)
            self._create_product(base_url, "p2", "Mouse", 500, 5)

            # Failure does NOT pollute idempotency key (insufficient balance)
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k_retry_bal"},
                body={"product_id": "p1", "quantity": 2},
            )
            self.assertEqual(code, 409)
            # Restock & top up u1, then succeed with same key
            self._create_product(base_url, "p1", "Keyboard", 2_000, 2)
            self._create_user(base_url, "u1", 4_000)
            code, retry_ok = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k_retry_bal"},
                body={"product_id": "p1", "quantity": 2},
            )
            self.assertEqual(code, 201)
            self.assertEqual(retry_ok["total_cents"], 4_000)

            # Insufficient stock failure does NOT pollute key
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(code, 409)
            self._create_product(base_url, "p1", "Keyboard", 2_000, 1)

            # Concurrent duplicate submissions with same (u2, k_retry_stock)
            # u2 only has balance for 1 and stock is only 1!
            barrier = threading.Barrier(25)

            def _dup(_: int):
                barrier.wait(timeout=10.0)
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                    body={"product_id": "p1", "quantity": 1, "note": ""},
                )

            with ThreadPoolExecutor(max_workers=25) as pool:
                dup_results = list(pool.map(_dup, range(25)))

            codes = [r[0] for r in dup_results]
            self.assertEqual(codes, [201] * 25, f"codes={codes}")
            first_order = dup_results[0][1]
            for _, body in dup_results[1:]:
                self.assertEqual(body, first_order)

            # Omitted note and reordered JSON keys match semantically even when stock==0 & balance==0
            raw_reordered = b'{"quantity": 1, "product_id": "p1"}'
            code, replayed = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                raw_body=raw_reordered,
            )
            self.assertEqual(code, 201)
            self.assertEqual(replayed, first_order)

            # Conflicting payload (product_id / quantity / note / nonexistent product) -> 409
            for bad_body in (
                {"product_id": "p2", "quantity": 1, "note": ""},
                {"product_id": "p1", "quantity": 2, "note": ""},
                {"product_id": "p1", "quantity": 1, "note": "different"},
                {"product_id": "nonexistent", "quantity": 1, "note": ""},
            ):
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                    body=bad_body,
                )
                self.assertEqual(code, 409, bad_body)

            # Different user using the SAME idempotency key does NOT conflict
            self._create_user(base_url, "u1", 10_000)
            code, u1_same_key = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k_retry_stock"},
                body={"product_id": "p2", "quantity": 1, "note": "different user"},
            )
            self.assertEqual(code, 201)
            self.assertNotEqual(u1_same_key["id"], first_order["id"])

            # Blank / whitespace idempotency key is ignored (creates two distinct orders)
            code1, b1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "   "},
                body={"product_id": "p2", "quantity": 1},
            )
            code2, b2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "   "},
                body={"product_id": "p2", "quantity": 1},
            )
            self.assertEqual((code1, code2), (201, 201))
            self.assertNotEqual(b1["id"], b2["id"])

            # Rename product & change price & cancel order — replay must STILL return exact original 201
            self._create_product(base_url, "p1", "Keyboard V2", 9_999, 10)
            code, canceled = _http_json(
                base_url,
                "POST",
                f"/orders/{first_order['id']}/cancel",
                headers={"X-User-Id": "u2"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(canceled["status"], "CANCELED")

        # Restart server on the same DB file
        with _run_app(self.db_path) as restarted_url:
            code, after_restart = _http_json(
                restarted_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                body={"product_id": "p1", "quantity": 1, "note": ""},
            )
            self.assertEqual(code, 201)
            self.assertEqual(after_restart, first_order)

            # Conflict still rejected after restart
            code, _ = _http_json(
                restarted_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k_retry_stock"},
                body={"product_id": "p1", "quantity": 3, "note": ""},
            )
            self.assertEqual(code, 409)

            # Ensure only 1 order was ever created for u2
            u2_orders = self._db_query("SELECT id FROM orders WHERE user_id = 'u2'")
            self.assertEqual(len(u2_orders), 1)

    def test_state_machine_and_concurrent_races(self):
        with _run_app(self.db_path) as base_url:
            self._create_user(base_url, "u1", 50_000)
            self._create_product(base_url, "p1", "Chair", 5_000, 10)

            # Order 1: 20 concurrent cancels -> strictly 1x 200, 19x 409, refunded once
            code, o1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 2},
            )
            self.assertEqual(code, 201)

            # Change product price after order to verify refund uses order.total_cents
            self._create_product(base_url, "p1", "Chair", 9_999, 8)

            barrier = threading.Barrier(20)

            def _cancel_o1(_: int):
                barrier.wait(timeout=10.0)
                return _http_json(
                    base_url,
                    "POST",
                    f"/orders/{o1['id']}/cancel",
                    headers={"X-User-Id": "u1"},
                )

            with ThreadPoolExecutor(max_workers=20) as pool:
                res = list(pool.map(_cancel_o1, range(20)))
            codes = [r[0] for r in res]
            self.assertEqual(codes.count(200), 1)
            self.assertEqual(codes.count(409), 19)

            bal = self._db_query("SELECT balance_cents FROM users WHERE id = 'u1'")[0]["balance_cents"]
            stock = self._db_query("SELECT stock FROM products WHERE id = 'p1'")[0]["stock"]
            self.assertEqual(bal, 50_000)
            self.assertEqual(stock, 10)

            # Invalid transitions on CANCELED order
            code, _ = _http_json(
                base_url, "POST", f"/orders/{o1['id']}/cancel", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(code, 409)
            code, _ = _http_json(
                base_url, "POST", f"/admin/orders/{o1['id']}/ship", headers=ADMIN_HEADERS
            )
            self.assertEqual(code, 409)

            # Ship -> cancel and ship -> ship invalid
            self._create_product(base_url, "p1", "Chair", 5_000, 10)
            code, o2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(code, 201)
            code, _ = _http_json(
                base_url, "POST", f"/admin/orders/{o2['id']}/ship", headers=ADMIN_HEADERS
            )
            self.assertEqual(code, 200)
            code, _ = _http_json(
                base_url, "POST", f"/orders/{o2['id']}/cancel", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(code, 409)
            code, _ = _http_json(
                base_url, "POST", f"/admin/orders/{o2['id']}/ship", headers=ADMIN_HEADERS
            )
            self.assertEqual(code, 409)

            # Repeated concurrent cancel vs ship races
            expected_bal = 45_000
            expected_stock = 9
            for trial in range(10):
                code, ox = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": 1, "note": f"race-{trial}"},
                )
                self.assertEqual(code, 201)
                race_barrier = threading.Barrier(20)

                def _race(i: int):
                    race_barrier.wait(timeout=10.0)
                    if i % 2 == 0:
                        return "cancel", _http_json(
                            base_url,
                            "POST",
                            f"/orders/{ox['id']}/cancel",
                            headers={"X-User-Id": "u1"},
                        )
                    return "ship", _http_json(
                        base_url,
                        "POST",
                        f"/admin/orders/{ox['id']}/ship",
                        headers=ADMIN_HEADERS,
                    )

                with ThreadPoolExecutor(max_workers=20) as pool:
                    race_res = list(pool.map(_race, range(20)))
                winners = [(kind, body) for kind, (st, body) in race_res if st == 200]
                conflicts = [st for _, (st, _) in race_res if st == 409]
                self.assertEqual(len(winners), 1)
                self.assertEqual(len(conflicts), 19)

                winner_kind, winner_body = winners[0]
                if winner_kind == "ship":
                    self.assertEqual(winner_body["status"], "SHIPPED")
                    expected_bal -= 5_000
                    expected_stock -= 1
                else:
                    self.assertEqual(winner_body["status"], "CANCELED")

                bal = self._db_query("SELECT balance_cents FROM users WHERE id = 'u1'")[0][
                    "balance_cents"
                ]
                stock = self._db_query("SELECT stock FROM products WHERE id = 'p1'")[0]["stock"]
                self.assertEqual(bal, expected_bal)
                self.assertEqual(stock, expected_stock)

    def test_secure_search_special_chars_unicode_and_isolation(self):
        with _run_app(self.db_path) as base_url:
            self._create_user(base_url, "u1", 100_000)
            self._create_user(base_url, "u2", 100_000)
            self._create_product(base_url, "p1", "Mechanical Keyboard", 100, 100)
            self._create_product(base_url, "p2", "Café Mug 100%_\\Special", 100, 100)

            notes = [
                "plain order",
                "discount 100% off",
                "discount 1000 off",
                "code a_b here",
                "code axb here",
                "path C:\\temp\\item",
                "quote ' and \" and ; -- end",
                "combo %_\\ end",
                "机械键盘测试",
                "café latte",
                "with \x00 nul byte",
            ]
            for n in notes:
                code, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": 1, "note": n},
                )
                self.assertEqual(code, 201)

            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p2", "quantity": 1, "note": "mug order"},
            )
            self.assertEqual(code, 201)

            # u2 creates matching note that must NEVER leak to u1
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2"},
                body={"product_id": "p1", "quantity": 1, "note": "discount 100% off u2"},
            )
            self.assertEqual(code, 201)

            def _search_notes(q: str | None = None):
                params = None if q is None else {"q": q}
                code, body = _http_json(
                    base_url, "GET", "/orders/search", headers={"X-User-Id": "u1"}, params=params
                )
                self.assertEqual(code, 200, (q, body))
                for item in body["items"]:
                    self.assertEqual(item["user_id"], "u1")
                return [item["note"] for item in body["items"]], body["items"]

            # Empty / omitted q -> all u1 orders
            found, items = _search_notes("")
            self.assertEqual(len(found), len(notes) + 1)
            self.assertEqual(items, sorted(items, key=lambda r: (r["created_at"], r["id"]), reverse=True))
            found_omitted, _ = _search_notes(None)
            self.assertEqual(len(found_omitted), len(notes) + 1)

            # Case-insensitive ASCII match on product_name
            found, _ = _search_notes("KEYBOARD")
            self.assertEqual(len(found), len(notes))

            # Literal % and _ and \
            found, _ = _search_notes("100%")
            self.assertEqual(set(found), {"discount 100% off", "mug order"})
            found, _ = _search_notes("a_b")
            self.assertEqual(found, ["code a_b here"])
            found, _ = _search_notes("\\")
            self.assertEqual(set(found), {"path C:\\temp\\item", "combo %_\\ end", "mug order"})
            found, _ = _search_notes("%_\\")
            self.assertEqual(set(found), {"combo %_\\ end", "mug order"})

            # SQLi payloads return 0 matches and leave tables intact
            for sqli in ("' OR '1'='1", "%'; DROP TABLE orders; --", "' UNION SELECT 1,2,3--"):
                found, _ = _search_notes(sqli)
                self.assertEqual(found, [], sqli)
            found, _ = _search_notes("quote ' and \" and ; --")
            self.assertEqual(found, ["quote ' and \" and ; -- end"])

            # Unicode case-folding & CJK & NUL
            found, _ = _search_notes("CAFÉ")
            self.assertEqual(set(found), {"café latte", "mug order"})
            found, _ = _search_notes("机械")
            self.assertEqual(found, ["机械键盘测试"])
            found, _ = _search_notes("\x00")
            self.assertEqual(found, ["with \x00 nul byte"])

    def test_pagination_ordering_filtering_and_summary(self):
        with _run_app(self.db_path) as base_url:
            self._create_user(base_url, "u1", 100_000)
            self._create_user(base_url, "u2", 50_000)
            self._create_product(base_url, "p1", "Book", 1_000, 100)

            # Empty user summary
            code, empty_sum = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u2"}
            )
            self.assertEqual(code, 200)
            self.assertEqual(
                empty_sum,
                {
                    "user_id": "u2",
                    "balance_cents": 50_000,
                    "paid_orders_count": 0,
                    "shipped_orders_count": 0,
                    "canceled_orders_count": 0,
                    "net_spent_cents": 0,
                },
            )

            created_ids = []
            for i in range(15):
                code, o = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": 1, "note": f"item-{i}"},
                )
                self.assertEqual(code, 201)
                created_ids.append(o["id"])

            # Create order for u2 (must not affect u1)
            code, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(code, 201)

            # Force identical created_at timestamps on 5 orders to verify id DESC tie-breaker
            same_ts = "2026-01-01T00:00:00.000000+00:00"
            conn = sqlite3.connect(str(self.db_path))
            try:
                for oid in created_ids[:5]:
                    conn.execute(
                        "UPDATE orders SET created_at = ? WHERE id = ?",
                        (same_ts, oid),
                    )
                conn.commit()
            finally:
                conn.close()

            # Ship 3 orders, cancel 4 orders, leave 8 PAID
            for oid in created_ids[:3]:
                code, _ = _http_json(
                    base_url, "POST", f"/admin/orders/{oid}/ship", headers=ADMIN_HEADERS
                )
                self.assertEqual(code, 200)
            for oid in created_ids[3:7]:
                code, _ = _http_json(
                    base_url, "POST", f"/orders/{oid}/cancel", headers={"X-User-Id": "u1"}
                )
                self.assertEqual(code, 200)

            # Paginate all orders
            seen = []
            for offset in (0, 6, 12, 18):
                code, page = _http_json(
                    base_url,
                    "GET",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    params={"limit": 6, "offset": offset},
                )
                self.assertEqual(code, 200)
                self.assertEqual(page["total"], 15)
                self.assertEqual(page["limit"], 6)
                self.assertEqual(page["offset"], offset)
                for item in page["items"]:
                    self.assertEqual(item["product_name"], "Book")
                    self.assertEqual(item["user_id"], "u1")
                seen.extend(page["items"])

            self.assertEqual(len(seen), 15)
            self.assertEqual(len({x["id"] for x in seen}), 15)
            self.assertEqual(seen, sorted(seen, key=lambda r: (r["created_at"], r["id"]), reverse=True))

            # Status filtering
            for status_val, expected_total in (("PAID", 8), ("SHIPPED", 3), ("CANCELED", 4)):
                code, body = _http_json(
                    base_url,
                    "GET",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    params={"status": status_val, "limit": 2, "offset": 1},
                )
                self.assertEqual(code, 200)
                self.assertEqual(body["total"], expected_total)
                self.assertEqual(len(body["items"]), 2)
                self.assertTrue(all(it["status"] == status_val for it in body["items"]))

            # Invalid query params -> 400 or 422
            for bad_params in (
                {"status": "INVALID"},
                {"status": "paid"},
                {"status": ""},
                {"limit": 0},
                {"limit": -5},
                {"limit": 101},
                {"limit": "abc"},
                {"offset": -1},
                {"offset": "abc"},
                {"offset": 10**30},
            ):
                code, _ = _http_json(
                    base_url, "GET", "/orders", headers={"X-User-Id": "u1"}, params=bad_params
                )
                self.assertIn(code, (400, 422), (bad_params, code))

            # Summary check (net_spent_cents excludes CANCELED)
            code, summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(code, 200)
            self.assertEqual(
                summary,
                {
                    "user_id": "u1",
                    "balance_cents": 89_000,
                    "paid_orders_count": 8,
                    "shipped_orders_count": 3,
                    "canceled_orders_count": 4,
                    "net_spent_cents": 11_000,
                },
            )

    def test_summary_snapshot_consistency_under_concurrent_writes(self):
        with _run_app(self.db_path) as base_url:
            initial = 100_000
            self._create_user(base_url, "u1", initial)
            self._create_product(base_url, "p1", "Token", 100, 1_000)

            stop = threading.Event()
            anomalies: list[dict] = []

            def _writer():
                for i in range(40):
                    code, body = _http_json(
                        base_url,
                        "POST",
                        "/orders",
                        headers={"X-User-Id": "u1"},
                        body={"product_id": "p1", "quantity": 1, "note": f"w-{i}"},
                    )
                    if code == 201 and i % 3 == 0:
                        _http_json(
                            base_url,
                            "POST",
                            f"/orders/{body['id']}/cancel",
                            headers={"X-User-Id": "u1"},
                        )
                stop.set()

            def _reader():
                while not stop.is_set():
                    code, s = _http_json(
                        base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
                    )
                    if code != 200 or initial - s["balance_cents"] != s["net_spent_cents"]:
                        anomalies.append({"code": code, "summary": s})

            wt = threading.Thread(target=_writer)
            rt = threading.Thread(target=_reader)
            wt.start()
            rt.start()
            wt.join(timeout=15.0)
            rt.join(timeout=15.0)
            self.assertEqual(anomalies, [])


if __name__ == "__main__":
    unittest.main()
