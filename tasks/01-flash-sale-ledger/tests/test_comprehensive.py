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
from unittest.mock import patch
import urllib.error
import urllib.parse
import urllib.request

from fastapi import FastAPI
import uvicorn

from app.main import app as default_app, create_app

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
    params: dict[str, object] | None = None,
    timeout: float = 15.0,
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
def _run_app(db_path: Path | None = None):
    port = _free_port()
    instance = create_app(db_path=str(db_path) if db_path is not None else None)
    config = uvicorn.Config(instance, host="127.0.0.1", port=port, log_level="error")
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


class TestComprehensiveFlashSaleLedger(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "comprehensive.db"
        self._ctx = _run_app(self.db_path)
        self.base_url = self._ctx.__enter__()

    def tearDown(self):
        if self._ctx is not None:
            self._ctx.__exit__(None, None, None)
            self._ctx = None
        self._tmpdir.cleanup()

    def _create_user(self, user_id: str, balance_cents: int, name: str = "User") -> None:
        status, body = _http_json(
            self.base_url,
            "POST",
            "/admin/users",
            headers=ADMIN_HEADERS,
            body={"id": user_id, "name": name, "balance_cents": balance_cents},
        )
        self.assertEqual(status, 201, body)

    def _create_product(
        self, product_id: str, price_cents: int, stock: int, name: str = "Product"
    ) -> None:
        status, body = _http_json(
            self.base_url,
            "POST",
            "/admin/products",
            headers=ADMIN_HEADERS,
            body={
                "id": product_id,
                "name": name,
                "price_cents": price_cents,
                "stock": stock,
            },
        )
        self.assertEqual(status, 201, body)

    # ------------------------------------------------------------------
    # 1. Entrypoints, Environment Config & Admin Token
    # ------------------------------------------------------------------
    def test_entrypoint_and_env_config(self):
        self.assertIsInstance(default_app, FastAPI)

        env_db = Path(self._tmpdir.name) / "from_env.db"
        with patch.dict(
            os.environ,
            {"DATABASE_PATH": str(env_db), "ADMIN_TOKEN": "super-secret-token"},
        ):
            with _run_app(db_path=None) as env_url:
                # Default token rejected when ADMIN_TOKEN is overridden
                s_bad, _ = _http_json(
                    env_url,
                    "POST",
                    "/admin/users",
                    headers={"X-Admin-Token": "dev-admin-token"},
                    body={"id": "u_env", "name": "EnvUser", "balance_cents": 1000},
                )
                self.assertEqual(s_bad, 403)

                # Overridden token accepted
                s_ok, _ = _http_json(
                    env_url,
                    "POST",
                    "/admin/users",
                    headers={"X-Admin-Token": "super-secret-token"},
                    body={"id": "u_env", "name": "EnvUser", "balance_cents": 1000},
                )
                self.assertEqual(s_ok, 201)

        self.assertTrue(env_db.exists())

    # ------------------------------------------------------------------
    # 2. Authentication & IDOR Access Control
    # ------------------------------------------------------------------
    def test_auth_headers_and_idor_isolation(self):
        self._create_user("alice", 10_000, "Alice")
        self._create_user("bob", 10_000, "Bob")
        self._create_product("p1", 1_000, 10, "Mouse")

        # Missing or whitespace X-User-Id -> 401 across all user endpoints
        user_endpoints = [
            ("POST", "/orders", {"product_id": "p1", "quantity": -1}),
            ("GET", "/orders", None),
            ("GET", "/orders/search", None),
            ("GET", "/orders/ord_nonexistent", None),
            ("POST", "/orders/ord_nonexistent/cancel", None),
            ("GET", "/users/me/summary", None),
        ]
        for method, path, payload in user_endpoints:
            for bad_headers in ({}, {"X-User-Id": ""}, {"X-User-Id": "   \t "}):
                code, _ = _http_json(
                    self.base_url,
                    method,
                    path,
                    headers=bad_headers,
                    body=payload,
                )
                self.assertEqual(
                    code, 401, f"Expected 401 for {method} {path} headers={bad_headers}"
                )

        # Missing or wrong X-Admin-Token -> 403 across all admin endpoints
        admin_endpoints = [
            ("POST", "/admin/users", {"id": "x", "name": "X", "balance_cents": 0}),
            (
                "POST",
                "/admin/products",
                {"id": "px", "name": "PX", "price_cents": 100, "stock": 1},
            ),
            ("POST", "/admin/orders/ord_nonexistent/ship", None),
        ]
        for method, path, payload in admin_endpoints:
            for bad_headers in (
                {},
                {"X-Admin-Token": ""},
                {"X-Admin-Token": "wrong-token"},
            ):
                code, _ = _http_json(
                    self.base_url,
                    method,
                    path,
                    headers=bad_headers,
                    body=payload,
                )
                self.assertEqual(
                    code, 403, f"Expected 403 for {method} {path} headers={bad_headers}"
                )

        # Alice creates an order
        s_create, alice_order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "alice"},
            body={"product_id": "p1", "quantity": 2, "note": "secret gift"},
        )
        self.assertEqual(s_create, 201)
        oid = alice_order["id"]

        # Non-existent order -> 404
        s_404_get, _ = _http_json(
            self.base_url,
            "GET",
            "/orders/ord_does_not_exist",
            headers={"X-User-Id": "bob"},
        )
        self.assertEqual(s_404_get, 404)

        s_404_cancel, _ = _http_json(
            self.base_url,
            "POST",
            "/orders/ord_does_not_exist/cancel",
            headers={"X-User-Id": "bob"},
        )
        self.assertEqual(s_404_cancel, 404)

        # Bob cannot view or cancel Alice's PAID order -> 403
        s_idor_get, body_idor_get = _http_json(
            self.base_url,
            "GET",
            f"/orders/{oid}",
            headers={"X-User-Id": "bob"},
        )
        self.assertEqual(s_idor_get, 403)
        self.assertNotIn("secret gift", json.dumps(body_idor_get))

        s_idor_cancel, _ = _http_json(
            self.base_url,
            "POST",
            f"/orders/{oid}/cancel",
            headers={"X-User-Id": "bob"},
        )
        self.assertEqual(s_idor_cancel, 403)

        # Ship Alice's order, then verify Bob STILL gets 403 (not 409!) on cancel
        s_ship, _ = _http_json(
            self.base_url,
            "POST",
            f"/admin/orders/{oid}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(s_ship, 200)

        s_idor_after_ship, _ = _http_json(
            self.base_url,
            "POST",
            f"/orders/{oid}/cancel",
            headers={"X-User-Id": "bob"},
        )
        self.assertEqual(s_idor_after_ship, 403)

    # ------------------------------------------------------------------
    # 3. Parameter Validation & Error Handling on POST /orders
    # ------------------------------------------------------------------
    def test_order_parameter_validation(self):
        self._create_user("u1", 10_000)
        self._create_product("p1", 1_000, 5, "Headset")

        invalid_quantities = [0, -1, -999, 1.5, 2.0, True, False, "2", None]
        for bad_qty in invalid_quantities:
            code, _ = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": bad_qty},
            )
            self.assertIn(code, (400, 422), f"bad_qty={bad_qty!r} returned {code}")

        # Huge 256-bit integer quantity must return 409 (insufficient stock), never 500
        code_huge, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 10**30},
        )
        self.assertEqual(code_huge, 409)

        # Missing user -> 404, missing product -> 404
        code_no_user, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "no_such_user"},
            body={"product_id": "p1", "quantity": 1},
        )
        self.assertEqual(code_no_user, 404)

        code_no_prod, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "no_such_product", "quantity": 1},
        )
        self.assertEqual(code_no_prod, 404)

        # Verify zero mutations occurred during failed requests
        _, summary = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
        )
        self.assertEqual(summary["balance_cents"], 10_000)
        self.assertEqual(summary["paid_orders_count"], 0)

    # ------------------------------------------------------------------
    # 4. High-Concurrency Flash Sale & Single-User Overdraft Protection
    # ------------------------------------------------------------------
    def test_concurrent_50_users_flash_sale_no_oversell(self):
        num_workers = 50
        initial_stock = 12
        price_cents = 1_500
        initial_balance = 5_000

        self._create_product("flash_item", price_cents, initial_stock, "GPU Card")
        for i in range(num_workers):
            self._create_user(f"buyer_{i}", initial_balance, f"Buyer {i}")

        barrier = threading.Barrier(num_workers)

        def _worker(idx: int) -> tuple[int, dict]:
            barrier.wait(timeout=10.0)
            return _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": f"buyer_{idx}"},
                body={"product_id": "flash_item", "quantity": 1, "note": f"rush-{idx}"},
            )

        with ThreadPoolExecutor(max_workers=num_workers) as pool:
            results = list(pool.map(_worker, range(num_workers)))

        codes = [code for code, _ in results]
        self.assertNotIn(500, codes)
        self.assertTrue(all(c in (201, 409) for c in codes), f"Unexpected codes: {codes}")
        self.assertEqual(codes.count(201), initial_stock)
        self.assertEqual(codes.count(409), num_workers - initial_stock)

        # Verify database invariants directly and via summary
        conn = sqlite3.connect(self.db_path)
        try:
            stock = conn.execute(
                "SELECT stock FROM products WHERE id = 'flash_item'"
            ).fetchone()[0]
            self.assertEqual(stock, 0)

            sold_qty = conn.execute(
                "SELECT COALESCE(SUM(quantity), 0) FROM orders WHERE product_id = 'flash_item' AND status IN ('PAID', 'SHIPPED')"
            ).fetchone()[0]
            self.assertEqual(sold_qty, initial_stock)

            min_balance = conn.execute(
                "SELECT MIN(balance_cents) FROM users"
            ).fetchone()[0]
            self.assertGreaterEqual(min_balance, 0)

            total_deducted = (
                num_workers * initial_balance
                - conn.execute("SELECT SUM(balance_cents) FROM users").fetchone()[0]
            )
            self.assertEqual(total_deducted, initial_stock * price_cents)
        finally:
            conn.close()

    def test_concurrent_50_threads_single_user_no_overdraft(self):
        num_workers = 50
        initial_balance = 9_500
        price_cents = 1_000
        initial_stock = 500

        self._create_user("whale", initial_balance, "Whale")
        self._create_product("abundant_item", price_cents, initial_stock, "Token Pack")

        barrier = threading.Barrier(num_workers)

        def _worker(idx: int) -> tuple[int, dict]:
            barrier.wait(timeout=10.0)
            return _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "whale"},
                body={"product_id": "abundant_item", "quantity": 1, "note": f"n-{idx}"},
            )

        with ThreadPoolExecutor(max_workers=num_workers) as pool:
            results = list(pool.map(_worker, range(num_workers)))

        codes = [code for code, _ in results]
        self.assertNotIn(500, codes)
        self.assertEqual(codes.count(201), 9)
        self.assertEqual(codes.count(409), 41)

        s_sum, summary = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "whale"}
        )
        self.assertEqual(s_sum, 200)
        self.assertEqual(summary["balance_cents"], 500)
        self.assertEqual(summary["paid_orders_count"], 9)
        self.assertEqual(summary["net_spent_cents"], 9_000)

    # ------------------------------------------------------------------
    # 5. Persistent Idempotency, Concurrent Duplicates, Mismatch & Restart
    # ------------------------------------------------------------------
    def test_persistent_idempotency_comprehensive(self):
        self._create_user("u1", 5_000, "Alice")
        self._create_user("u2", 5_000, "Bob")
        self._create_product("p1", 2_000, 2, "SSD")
        self._create_product("p2", 1_000, 5, "USB Drive")

        # 5a. Concurrent duplicate submissions with identical Idempotency-Key
        dup_workers = 25
        barrier = threading.Barrier(dup_workers)

        def _dup_submit(_idx: int) -> tuple[int, dict]:
            barrier.wait(timeout=10.0)
            return _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "idem-concurrent-1"},
                body={"product_id": "p1", "quantity": 2, "note": ""},
            )

        with ThreadPoolExecutor(max_workers=dup_workers) as pool:
            dup_results = list(pool.map(_dup_submit, range(dup_workers)))

        for code, _ in dup_results:
            self.assertEqual(code, 201)

        first_order = dup_results[0][1]
        for _, order in dup_results[1:]:
            self.assertEqual(order, first_order)

        # Notice p1 now has stock == 0! Retrying same Idempotency-Key with omitted note
        # (semantically equal to note="") MUST still return 201 with exact original order!
        code_retry, replay_order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1", "Idempotency-Key": "idem-concurrent-1"},
            body={"product_id": "p1", "quantity": 2},
        )
        self.assertEqual(code_retry, 201)
        self.assertEqual(replay_order, first_order)

        # Different user u2 with the SAME Idempotency-Key must NOT conflict
        code_u2, u2_order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u2", "Idempotency-Key": "idem-concurrent-1"},
            body={"product_id": "p2", "quantity": 1, "note": "u2 independent"},
        )
        self.assertEqual(code_u2, 201)
        self.assertNotEqual(u2_order["id"], first_order["id"])

        # Same user u1 + same Idempotency-Key + different parameters -> 409 Conflict
        for mismatched_body in (
            {"product_id": "p2", "quantity": 2, "note": ""},
            {"product_id": "p1", "quantity": 1, "note": ""},
            {"product_id": "p1", "quantity": 2, "note": "changed note"},
        ):
            code_conflict, _ = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "idem-concurrent-1"},
                body=mismatched_body,
            )
            self.assertEqual(code_conflict, 409)

        # Blank Idempotency-Key is ignored (creates distinct orders)
        c_blank1, o_blank1 = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u2", "Idempotency-Key": "   "},
            body={"product_id": "p2", "quantity": 1},
        )
        c_blank2, o_blank2 = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u2", "Idempotency-Key": ""},
            body={"product_id": "p2", "quantity": 1},
        )
        self.assertEqual(c_blank1, 201)
        self.assertEqual(c_blank2, 201)
        self.assertNotEqual(o_blank1["id"], o_blank2["id"])

        # 5b. Failed request MUST NOT pollute Idempotency-Key
        # p1 currently has stock == 0, u1 has balance == 1000
        code_oos, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1", "Idempotency-Key": "idem-recover"},
            body={"product_id": "p1", "quantity": 1, "note": "after restock"},
        )
        self.assertEqual(code_oos, 409)  # insufficient stock

        # Restock p1, now u1 has balance 1000 < price 2000 -> fails with insufficient balance
        self._create_product("p1", 2_000, 3, "SSD")
        code_oob, _ = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1", "Idempotency-Key": "idem-recover"},
            body={"product_id": "p1", "quantity": 1, "note": "after restock"},
        )
        self.assertEqual(code_oob, 409)  # insufficient balance

        # Top up u1 balance -> retry with SAME Idempotency-Key MUST succeed!
        self._create_user("u1", 3_000, "Alice")
        code_recovered, recovered_order = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1", "Idempotency-Key": "idem-recover"},
            body={"product_id": "p1", "quantity": 1, "note": "after restock"},
        )
        self.assertEqual(code_recovered, 201)

        # 5c. Restart server on the same db_path and verify persistence across restart
        self._ctx.__exit__(None, None, None)
        self._ctx = None

        with _run_app(self.db_path) as restarted_url:
            code_post_restart, post_restart_order = _http_json(
                restarted_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "idem-recover"},
                body={"product_id": "p1", "quantity": 1, "note": "after restock"},
            )
            self.assertEqual(code_post_restart, 201)
            self.assertEqual(post_restart_order, recovered_order)

            code_post_restart_conflict, _ = _http_json(
                restarted_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "idem-recover"},
                body={"product_id": "p1", "quantity": 2, "note": "after restock"},
            )
            self.assertEqual(code_post_restart_conflict, 409)

            # Confirm balance was not double-deducted after restart replay
            _, sum_after = _http_json(
                restarted_url,
                "GET",
                "/users/me/summary",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(sum_after["balance_cents"], 1_000)

    # ------------------------------------------------------------------
    # 6. Order State Machine & Concurrent Re-Entrancy Races
    # ------------------------------------------------------------------
    def test_state_machine_and_concurrent_cancel_and_ship_races(self):
        self._create_user("u1", 50_000, "Alice")
        self._create_product("p1", 1_000, 30, "Switch")

        # 6a. 20 concurrent cancel requests on the same PAID order
        _, ord_cancel = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p1", "quantity": 3},
        )
        oid_cancel = ord_cancel["id"]

        cancel_workers = 20
        barrier_cancel = threading.Barrier(cancel_workers)

        def _do_cancel(_idx: int) -> tuple[int, dict]:
            barrier_cancel.wait(timeout=10.0)
            return _http_json(
                self.base_url,
                "POST",
                f"/orders/{oid_cancel}/cancel",
                headers={"X-User-Id": "u1"},
            )

        with ThreadPoolExecutor(max_workers=cancel_workers) as pool:
            cancel_results = list(pool.map(_do_cancel, range(cancel_workers)))

        cancel_codes = [c for c, _ in cancel_results]
        self.assertEqual(cancel_codes.count(200), 1)
        self.assertEqual(cancel_codes.count(409), cancel_workers - 1)

        # Cannot ship a CANCELED order
        s_ship_canceled, _ = _http_json(
            self.base_url,
            "POST",
            f"/admin/orders/{oid_cancel}/ship",
            headers=ADMIN_HEADERS,
        )
        self.assertEqual(s_ship_canceled, 409)

        # Verify full refund happened strictly once (balance back to 50_000, stock back to 30)
        _, summary_after_cancel = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
        )
        self.assertEqual(summary_after_cancel["balance_cents"], 50_000)
        self.assertEqual(summary_after_cancel["canceled_orders_count"], 1)
        self.assertEqual(summary_after_cancel["net_spent_cents"], 0)

        # 6b. Concurrent cancel vs ship races across 12 orders
        race_orders = []
        for _ in range(12):
            _, o = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 2},
            )
            race_orders.append(o["id"])

        canceled_wins = 0
        shipped_wins = 0

        for oid in race_orders:
            # 4 concurrent cancel threads + 4 concurrent ship threads per order
            race_barrier = threading.Barrier(8)

            def _race_task(idx: int, target_oid: str = oid) -> tuple[str, int, dict]:
                race_barrier.wait(timeout=10.0)
                if idx % 2 == 0:
                    c, b = _http_json(
                        self.base_url,
                        "POST",
                        f"/orders/{target_oid}/cancel",
                        headers={"X-User-Id": "u1"},
                    )
                    return ("cancel", c, b)
                c, b = _http_json(
                    self.base_url,
                    "POST",
                    f"/admin/orders/{target_oid}/ship",
                    headers=ADMIN_HEADERS,
                )
                return ("ship", c, b)

            with ThreadPoolExecutor(max_workers=8) as pool:
                outcomes = list(pool.map(_race_task, range(8)))

            winners = [o for o in outcomes if o[1] == 200]
            losers = [o for o in outcomes if o[1] == 409]
            self.assertEqual(len(winners), 1, f"Expected 1 winner, got {outcomes}")
            self.assertEqual(len(losers), 7, f"Expected 7 losers, got {outcomes}")

            win_action, _, win_body = winners[0]
            if win_action == "cancel":
                self.assertEqual(win_body["status"], "CANCELED")
                canceled_wins += 1
            else:
                self.assertEqual(win_body["status"], "SHIPPED")
                shipped_wins += 1
                # Cannot cancel after SHIPPED
                c_after_ship, _ = _http_json(
                    self.base_url,
                    "POST",
                    f"/orders/{oid}/cancel",
                    headers={"X-User-Id": "u1"},
                )
                self.assertEqual(c_after_ship, 409)

        self.assertEqual(canceled_wins + shipped_wins, 12)

        # Ledger conservation check
        _, final_sum = _http_json(
            self.base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
        )
        expected_spent = shipped_wins * 2 * 1_000
        self.assertEqual(final_sum["shipped_orders_count"], shipped_wins)
        self.assertEqual(final_sum["canceled_orders_count"], 1 + canceled_wins)
        self.assertEqual(final_sum["paid_orders_count"], 0)
        self.assertEqual(final_sum["net_spent_cents"], expected_spent)
        self.assertEqual(final_sum["balance_cents"], 50_000 - expected_spent)

        conn = sqlite3.connect(self.db_path)
        try:
            final_stock = conn.execute(
                "SELECT stock FROM products WHERE id = 'p1'"
            ).fetchone()[0]
            self.assertEqual(final_stock, 30 - shipped_wins * 2)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # 7. Safe Literal Search & SQL Injection / Wildcard Immunity
    # ------------------------------------------------------------------
    def test_safe_search_literal_matching_and_sqli_defense(self):
        self._create_user("u1", 50_000, "Alice")
        self._create_user("u2", 50_000, "Bob")
        self._create_product("p_pct", 100, 50, "100% Cotton_Shirt")
        self._create_product("p_plain", 100, 50, "1000 CottonXShirt")

        _, o_pct = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p_pct", "quantity": 1, "note": r"path\to\gift 'quote'"},
        )
        _, o_plain = _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u1"},
            body={"product_id": "p_plain", "quantity": 1, "note": "normal delivery"},
        )
        # Other user's order with matching text must NEVER appear in u1's search
        _http_json(
            self.base_url,
            "POST",
            "/orders",
            headers={"X-User-Id": "u2"},
            body={"product_id": "p_pct", "quantity": 1, "note": r"path\to\gift 'quote'"},
        )

        # Literal '%' must match "100% Cotton_Shirt" ONLY, NOT "1000 CottonXShirt"
        s1, res_pct = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u1"},
            params={"q": "100%"},
        )
        self.assertEqual(s1, 200)
        self.assertEqual([i["id"] for i in res_pct["items"]], [o_pct["id"]])

        # Literal '_' must match "Cotton_Shirt" ONLY, NOT "CottonXShirt"
        s2, res_under = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u1"},
            params={"q": "cotton_shirt"},
        )
        self.assertEqual(s2, 200)
        self.assertEqual([i["id"] for i in res_under["items"]], [o_pct["id"]])

        # Literal backslash and single quote matching
        s3, res_slash = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u1"},
            params={"q": r"\GIFT 'QUOTE'"},
        )
        self.assertEqual(s3, 200)
        self.assertEqual([i["id"] for i in res_slash["items"]], [o_pct["id"]])

        # SQL injection payloads must be treated purely as literals and never leak u2 or drop tables
        sqli_payloads = [
            "' OR '1'='1",
            "' OR 1=1 --",
            "%'; DROP TABLE orders; --",
            "\" UNION SELECT * FROM orders --",
        ]
        for payload in sqli_payloads:
            code, body = _http_json(
                self.base_url,
                "GET",
                "/orders/search",
                headers={"X-User-Id": "u1"},
                params={"q": payload},
            )
            self.assertEqual(code, 200)
            self.assertEqual(body["items"], [])

        # Empty q returns all of u1's orders (and none of u2's), sorted created_at DESC, id DESC
        s_all, res_all = _http_json(
            self.base_url,
            "GET",
            "/orders/search",
            headers={"X-User-Id": "u1"},
            params={"q": ""},
        )
        self.assertEqual(s_all, 200)
        self.assertEqual(len(res_all["items"]), 2)
        self.assertTrue(all(item["user_id"] == "u1" for item in res_all["items"]))
        self.assertEqual(res_all["items"][0]["id"], o_plain["id"])
        self.assertEqual(res_all["items"][1]["id"], o_pct["id"])

    # ------------------------------------------------------------------
    # 8. Pagination, Deterministic Tie-Break Ordering & Ledger Summary
    # ------------------------------------------------------------------
    def test_pagination_ordering_and_summary(self):
        # Unknown user summary -> 404
        s_404, _ = _http_json(
            self.base_url,
            "GET",
            "/users/me/summary",
            headers={"X-User-Id": "ghost"},
        )
        self.assertEqual(s_404, 404)

        self._create_user("u1", 100_000, "Alice")
        self._create_user("u2", 100_000, "Bob")
        self._create_product("p1", 500, 200, "Notebook")

        # Fresh user summary -> all zeros
        s_zero, zero_sum = _http_json(
            self.base_url,
            "GET",
            "/users/me/summary",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s_zero, 200)
        self.assertEqual(zero_sum["paid_orders_count"], 0)
        self.assertEqual(zero_sum["shipped_orders_count"], 0)
        self.assertEqual(zero_sum["canceled_orders_count"], 0)
        self.assertEqual(zero_sum["net_spent_cents"], 0)

        # Create 25 orders for u1 and 3 orders for u2
        created_ids: list[str] = []
        for i in range(25):
            _, order = _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": f"item-{i}"},
            )
            created_ids.append(order["id"])

        for _ in range(3):
            _http_json(
                self.base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2"},
                body={"product_id": "p1", "quantity": 1},
            )

        # Ship 5 orders, cancel 4 orders, leave 16 PAID
        for oid in created_ids[:5]:
            _http_json(
                self.base_url,
                "POST",
                f"/admin/orders/{oid}/ship",
                headers=ADMIN_HEADERS,
            )
        for oid in created_ids[5:9]:
            _http_json(
                self.base_url,
                "POST",
                f"/orders/{oid}/cancel",
                headers={"X-User-Id": "u1"},
            )

        # Force identical created_at timestamp on 3 PAID orders to verify deterministic id DESC tie-breaker
        tie_ids = created_ids[10:13]
        fixed_ts = "2099-01-01T00:00:00+00:00"
        conn = sqlite3.connect(self.db_path)
        try:
            for tid in tie_ids:
                conn.execute(
                    "UPDATE orders SET created_at = ? WHERE id = ?",
                    (fixed_ts, tid),
                )
            conn.commit()
        finally:
            conn.close()

        # Paginate through all 25 orders in pages of 7
        collected = []
        for offset in (0, 7, 14, 21):
            code, page = _http_json(
                self.base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params={"limit": 7, "offset": offset},
            )
            self.assertEqual(code, 200)
            self.assertEqual(page["total"], 25)
            self.assertEqual(page["limit"], 7)
            self.assertEqual(page["offset"], offset)
            for item in page["items"]:
                self.assertEqual(item["product_name"], "Notebook")
            collected.extend(page["items"])

        self.assertEqual(len(collected), 25)
        # First 3 items must be the 2099 tied orders sorted strictly by id DESC
        self.assertEqual(
            [c["id"] for c in collected[:3]],
            sorted(tie_ids, reverse=True),
        )
        # Global sort check: (created_at, id) strictly descending
        sort_keys = [(c["created_at"], c["id"]) for c in collected]
        self.assertEqual(sort_keys, sorted(sort_keys, reverse=True))

        # Filtered pagination by status
        for st, expected_total in (("PAID", 16), ("SHIPPED", 5), ("CANCELED", 4)):
            code, filtered = _http_json(
                self.base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params={"status": st, "limit": 2, "offset": 0},
            )
            self.assertEqual(code, 200)
            self.assertEqual(filtered["total"], expected_total)
            self.assertLessEqual(len(filtered["items"]), 2)
            self.assertTrue(all(it["status"] == st for it in filtered["items"]))

        # Invalid query parameters on GET /orders -> 400 or 422
        invalid_queries = [
            {"status": "PENDING"},
            {"status": "paid"},
            {"status": ""},
            {"limit": 0},
            {"limit": -5},
            {"limit": 101},
            {"offset": -1},
        ]
        for bad_params in invalid_queries:
            code, _ = _http_json(
                self.base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params=bad_params,
            )
            self.assertIn(code, (400, 422), f"params={bad_params} returned {code}")

        # Summary verification: net_spent_cents includes PAID (16) + SHIPPED (5) = 21 * 500 = 10_500
        s_sum, summary = _http_json(
            self.base_url,
            "GET",
            "/users/me/summary",
            headers={"X-User-Id": "u1"},
        )
        self.assertEqual(s_sum, 200)
        self.assertEqual(summary["paid_orders_count"], 16)
        self.assertEqual(summary["shipped_orders_count"], 5)
        self.assertEqual(summary["canceled_orders_count"], 4)
        self.assertEqual(summary["net_spent_cents"], 21 * 500)
        self.assertEqual(summary["balance_cents"], 100_000 - 21 * 500)


if __name__ == "__main__":
    unittest.main()
