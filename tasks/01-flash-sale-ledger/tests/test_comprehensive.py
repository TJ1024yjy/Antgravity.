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

DEFAULT_ADMIN_HEADERS = {"X-Admin-Token": "dev-admin-token"}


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
    raw_body: bytes | None = None,
    params: dict[str, object] | None = None,
    timeout: float = 20.0,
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
    application = create_app(db_path=str(db_path))
    config = uvicorn.Config(application, host="127.0.0.1", port=port, log_level="error")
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


def _db_query_one(db_path: Path, sql: str, params: tuple = ()):
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchone()
    finally:
        conn.close()


def _db_query_all(db_path: Path, sql: str, params: tuple = ()):
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


class TestConcurrencyAndConsistency(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "concurrency.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_flash_sale_50_users_no_oversell(self):
        initial_stock = 7
        price = 1_500
        initial_balance = 10_000
        num_users = 50

        with _run_app(self.db_path) as base_url:
            status, _ = _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "hot-item",
                    "name": "Limited GPU",
                    "price_cents": price,
                    "stock": initial_stock,
                },
            )
            self.assertEqual(status, 201)

            for i in range(num_users):
                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers=DEFAULT_ADMIN_HEADERS,
                    body={
                        "id": f"u{i}",
                        "name": f"User {i}",
                        "balance_cents": initial_balance,
                    },
                )
                self.assertEqual(st, 201)

            barrier = threading.Barrier(num_users)

            def _buy(idx: int):
                barrier.wait()
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": f"u{idx}"},
                    body={"product_id": "hot-item", "quantity": 1, "note": f"buy-{idx}"},
                )

            with ThreadPoolExecutor(max_workers=num_users) as pool:
                results = list(pool.map(_buy, range(num_users)))

            statuses = [r[0] for r in results]
            self.assertNotIn(500, statuses)
            self.assertEqual(statuses.count(201), initial_stock)
            self.assertEqual(statuses.count(409), num_users - initial_stock)

            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("hot-item",)
            )
            self.assertEqual(prod["stock"], 0)

            orders = _db_query_all(
                self.db_path, "SELECT user_id, quantity, total_cents, status FROM orders"
            )
            self.assertEqual(len(orders), initial_stock)
            self.assertTrue(all(o["status"] == "PAID" for o in orders))
            self.assertEqual(sum(o["quantity"] for o in orders), initial_stock)

            users = _db_query_all(self.db_path, "SELECT id, balance_cents FROM users")
            self.assertTrue(all(u["balance_cents"] >= 0 for u in users))
            total_deducted = sum(initial_balance - u["balance_cents"] for u in users)
            self.assertEqual(total_deducted, sum(o["total_cents"] for o in orders))

    def test_single_user_40_concurrent_orders_no_negative_balance(self):
        initial_balance = 5_000
        price = 1_200
        initial_stock = 100
        num_reqs = 40

        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "whale", "name": "Whale", "balance_cents": initial_balance},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "p1",
                    "name": "Widget",
                    "price_cents": price,
                    "stock": initial_stock,
                },
            )

            barrier = threading.Barrier(num_reqs)

            def _buy(idx: int):
                barrier.wait()
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "whale"},
                    body={"product_id": "p1", "quantity": 1, "note": f"n{idx}"},
                )

            with ThreadPoolExecutor(max_workers=num_reqs) as pool:
                results = list(pool.map(_buy, range(num_reqs)))

            statuses = [r[0] for r in results]
            self.assertNotIn(500, statuses)
            self.assertEqual(statuses.count(201), 4)
            self.assertEqual(statuses.count(409), num_reqs - 4)

            st, summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "whale"}
            )
            self.assertEqual(st, 200)
            self.assertEqual(summary["balance_cents"], 200)
            self.assertEqual(summary["paid_orders_count"], 4)
            self.assertEqual(summary["net_spent_cents"], 4_800)

            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], initial_stock - 4)

    def test_mixed_quantities_and_concurrent_summary_reads(self):
        initial_stock = 15
        price = 1_000
        initial_balance = 10_000

        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": initial_balance},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u2", "name": "Bob", "balance_cents": initial_balance},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "p1",
                    "name": "Mouse",
                    "price_cents": price,
                    "stock": initial_stock,
                },
            )

            writers = 30
            readers = 15
            barrier = threading.Barrier(writers + readers)

            def _writer(i: int):
                uid = "u1" if i % 2 == 0 else "u2"
                qty = (i % 3) + 1
                barrier.wait()
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": uid},
                    body={"product_id": "p1", "quantity": qty, "note": f"w-{i}"},
                )

            def _reader(i: int):
                uid = "u1" if i % 2 == 0 else "u2"
                barrier.wait()
                return _http_json(
                    base_url,
                    "GET",
                    "/users/me/summary",
                    headers={"X-User-Id": uid},
                )

            with ThreadPoolExecutor(max_workers=writers + readers) as pool:
                w_futs = [pool.submit(_writer, i) for i in range(writers)]
                r_futs = [pool.submit(_reader, i) for i in range(readers)]
                w_res = [f.result() for f in w_futs]
                r_res = [f.result() for f in r_futs]

            for st, _ in w_res:
                self.assertIn(st, (201, 409))
            for st, summary in r_res:
                self.assertEqual(st, 200)
                self.assertEqual(
                    initial_balance - summary["balance_cents"],
                    summary["net_spent_cents"],
                )

            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertGreaterEqual(prod["stock"], 0)
            orders = _db_query_all(
                self.db_path, "SELECT user_id, quantity, total_cents FROM orders"
            )
            self.assertEqual(initial_stock - prod["stock"], sum(o["quantity"] for o in orders))
            for uid in ("u1", "u2"):
                user = _db_query_one(
                    self.db_path, "SELECT balance_cents FROM users WHERE id = ?", (uid,)
                )
                spent = sum(o["total_cents"] for o in orders if o["user_id"] == uid)
                self.assertGreaterEqual(user["balance_cents"], 0)
                self.assertEqual(initial_balance - user["balance_cents"], spent)

    def test_external_sqlite_lock_contention_handled_without_500(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 20_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Item", "price_cents": 1_000, "stock": 10},
            )

            lock_acquired = threading.Event()

            def _hold_external_lock():
                conn = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=30.0)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    lock_acquired.set()
                    time.sleep(0.15)
                    conn.execute("COMMIT")
                finally:
                    conn.close()

            t = threading.Thread(target=_hold_external_lock)
            t.start()
            self.assertTrue(lock_acquired.wait(timeout=5.0))

            with ThreadPoolExecutor(max_workers=10) as pool:
                futs = [
                    pool.submit(
                        _http_json,
                        base_url,
                        "POST",
                        "/orders",
                        headers={"X-User-Id": "u1"},
                        body={"product_id": "p1", "quantity": 1},
                    )
                    for _ in range(10)
                ]
                results = [f.result() for f in futs]

            t.join(timeout=5.0)
            self.assertEqual([r[0] for r in results], [201] * 10)
            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 0)

    def test_two_server_instances_sharing_same_db_and_env_database_path(self):
        old_db_env = os.environ.get("DATABASE_PATH")
        env_db = Path(self._tmpdir.name) / "from_env.db"
        os.environ["DATABASE_PATH"] = str(env_db)
        try:
            env_app = create_app()
            self.assertTrue(env_db.exists())
            del env_app
        finally:
            if old_db_env is None:
                os.environ.pop("DATABASE_PATH", None)
            else:
                os.environ["DATABASE_PATH"] = old_db_env

        # Launch two independent uvicorn instances backed by the same SQLite DB
        with _run_app(self.db_path) as url_a, _run_app(self.db_path) as url_b:
            _http_json(
                url_a,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Shared Stock", "price_cents": 500, "stock": 5},
            )
            for i in range(20):
                _http_json(
                    url_a,
                    "POST",
                    "/admin/users",
                    headers=DEFAULT_ADMIN_HEADERS,
                    body={"id": f"u{i}", "name": f"U{i}", "balance_cents": 5_000},
                )

            barrier = threading.Barrier(20)

            def _buy(i: int):
                url = url_a if i % 2 == 0 else url_b
                barrier.wait()
                return _http_json(
                    url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": f"u{i}", "Idempotency-Key": "cross-user-same"},
                    body={"product_id": "p1", "quantity": 1},
                )

            with ThreadPoolExecutor(max_workers=20) as pool:
                results = list(pool.map(_buy, range(20)))

            statuses = [r[0] for r in results]
            self.assertNotIn(500, statuses)
            self.assertEqual(statuses.count(201), 5)
            self.assertEqual(statuses.count(409), 15)
            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 0)


class TestPersistentIdempotency(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "idem.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_retry_after_restart_and_payload_conflicts(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 5_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u2", "name": "Bob", "balance_cents": 5_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Camera", "price_cents": 5_000, "stock": 2},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p2", "name": "Lens", "price_cents": 1_000, "stock": 5},
            )

            # First order consumes all of u1's balance
            st1, order1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                body={"product_id": "p1", "quantity": 1, "note": ""},
            )
            self.assertEqual(st1, 201)

            # Retry with omitted note (semantically identical to "") even with 0 balance left
            st2, order2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(st2, 201)
            self.assertEqual(order1, order2)

            # Same idempotency key for a different user must succeed independently
            st_u2, order_u2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2", "Idempotency-Key": "k-1"},
                body={"product_id": "p1", "quantity": 1, "note": ""},
            )
            self.assertEqual(st_u2, 201)
            self.assertNotEqual(order_u2["id"], order1["id"])

            # Now stock of p1 is 0! Retry u1's k-1 still succeeds with original order!
            st3, order3 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                body={"product_id": "p1", "quantity": 1, "note": ""},
            )
            self.assertEqual(st3, 201)
            self.assertEqual(order3, order1)

        # Full server restart on the same SQLite DB
        with _run_app(self.db_path) as base_url:
            st_after, order_after = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                body={"note": "", "quantity": 1, "product_id": "p1"},
            )
            self.assertEqual(st_after, 201)
            self.assertEqual(order_after, order1)

            # Payload conflicts after restart (product_id, quantity, note)
            for conflict_body in (
                {"product_id": "p2", "quantity": 1, "note": ""},
                {"product_id": "nonexistent", "quantity": 1, "note": ""},
                {"product_id": "p1", "quantity": 2, "note": ""},
                {"product_id": "p1", "quantity": 1, "note": "different"},
            ):
                cst, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                    body=conflict_body,
                )
                self.assertEqual(cst, 409)

            # Cancel order1, then replay k-1 -> still returns original 201 order snapshot, no re-charge
            st_cancel, _ = _http_json(
                base_url,
                "POST",
                f"/orders/{order1['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st_cancel, 200)

            st_replay, replay_order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "k-1"},
                body={"product_id": "p1", "quantity": 1, "note": ""},
            )
            self.assertEqual(st_replay, 201)
            self.assertEqual(replay_order, order1)

            _, summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(summary["balance_cents"], 5_000)
            self.assertEqual(summary["canceled_orders_count"], 1)
            self.assertEqual(summary["paid_orders_count"], 0)

    def test_concurrent_duplicate_idempotency_key_single_item_stock(self):
        num_reqs = 30
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Rare Card", "price_cents": 2_000, "stock": 1},
            )

            barrier = threading.Barrier(num_reqs)

            def _submit(_):
                barrier.wait()
                return _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1", "Idempotency-Key": "same-key-race"},
                    body={"product_id": "p1", "quantity": 1, "note": "dedup"},
                )

            with ThreadPoolExecutor(max_workers=num_reqs) as pool:
                results = list(pool.map(_submit, range(num_reqs)))

            self.assertTrue(all(st == 201 for st, _ in results))
            first_order = results[0][1]
            self.assertTrue(all(body == first_order for _, body in results))

            orders = _db_query_all(self.db_path, "SELECT * FROM orders")
            self.assertEqual(len(orders), 1)
            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 0)
            user = _db_query_one(
                self.db_path, "SELECT balance_cents FROM users WHERE id = ?", ("u1",)
            )
            self.assertEqual(user["balance_cents"], 8_000)

    def test_concurrent_same_key_conflicting_payloads(self):
        num_each = 10
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Item", "price_cents": 1_000, "stock": 10},
            )

            barrier = threading.Barrier(num_each * 2)

            def _submit(qty: int):
                barrier.wait()
                return qty, _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1", "Idempotency-Key": "conflict-race"},
                    body={"product_id": "p1", "quantity": qty, "note": "race"},
                )

            payloads = [1] * num_each + [2] * num_each
            with ThreadPoolExecutor(max_workers=len(payloads)) as pool:
                results = list(pool.map(_submit, payloads))

            winners = [(q, b) for q, (st, b) in results if st == 201]
            conflicts = [(q, b) for q, (st, b) in results if st == 409]
            self.assertEqual(len(winners), num_each)
            self.assertEqual(len(conflicts), num_each)
            winning_qty = winners[0][0]
            winning_order = winners[0][1]
            self.assertTrue(all(q == winning_qty and b == winning_order for q, b in winners))
            self.assertTrue(all(q != winning_qty for q, _ in conflicts))

            orders = _db_query_all(self.db_path, "SELECT * FROM orders")
            self.assertEqual(len(orders), 1)
            self.assertEqual(orders[0]["quantity"], winning_qty)

    def test_failed_order_does_not_pollute_idempotency_key_and_blank_key_ignored(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 500},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Headphones", "price_cents": 1_000, "stock": 0},
            )

            # Fails due to insufficient stock
            st, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "retry-after-fail"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(st, 409)

            # Restock, now fails due to insufficient balance
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Headphones", "price_cents": 1_000, "stock": 5},
            )
            st, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "retry-after-fail"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(st, 409)

            # Top up balance -> same idempotency key must now succeed!
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 5_000},
            )
            st, order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "retry-after-fail"},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(st, 201)
            self.assertEqual(order["total_cents"], 1_000)

            # Blank / whitespace Idempotency-Key should be ignored (creates separate orders)
            st_a, ord_a = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "   "},
                body={"product_id": "p1", "quantity": 1},
            )
            st_b, ord_b = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1", "Idempotency-Key": "   "},
                body={"product_id": "p1", "quantity": 1},
            )
            self.assertEqual(st_a, 201)
            self.assertEqual(st_b, 201)
            self.assertNotEqual(ord_a["id"], ord_b["id"])


class TestStateMachineAndRaces(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "state.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_strict_transitions(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Book", "price_cents": 1_000, "stock": 5},
            )

            _, o1 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 2},
            )
            _, o2 = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1},
            )

            # PAID -> CANCELED -> CANCELED (409) / SHIPPED (409)
            st, canceled = _http_json(
                base_url,
                "POST",
                f"/orders/{o1['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(canceled["status"], "CANCELED")

            st, _ = _http_json(
                base_url,
                "POST",
                f"/orders/{o1['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st, 409)

            st, _ = _http_json(
                base_url,
                "POST",
                f"/admin/orders/{o1['id']}/ship",
                headers=DEFAULT_ADMIN_HEADERS,
            )
            self.assertEqual(st, 409)

            # PAID -> SHIPPED -> CANCELED (409) / SHIPPED (409)
            st, shipped = _http_json(
                base_url,
                "POST",
                f"/admin/orders/{o2['id']}/ship",
                headers=DEFAULT_ADMIN_HEADERS,
            )
            self.assertEqual(st, 200)
            self.assertEqual(shipped["status"], "SHIPPED")

            st, _ = _http_json(
                base_url,
                "POST",
                f"/orders/{o2['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st, 409)

            st, _ = _http_json(
                base_url,
                "POST",
                f"/admin/orders/{o2['id']}/ship",
                headers=DEFAULT_ADMIN_HEADERS,
            )
            self.assertEqual(st, 409)

            # Non-existent orders -> 404
            st, _ = _http_json(
                base_url,
                "POST",
                "/orders/does-not-exist/cancel",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st, 404)
            st, _ = _http_json(
                base_url,
                "POST",
                "/admin/orders/does-not-exist/ship",
                headers=DEFAULT_ADMIN_HEADERS,
            )
            self.assertEqual(st, 404)

            # Final stock and balance reflect o1 canceled & o2 shipped
            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 4)
            user = _db_query_one(
                self.db_path, "SELECT balance_cents FROM users WHERE id = ?", ("u1",)
            )
            self.assertEqual(user["balance_cents"], 9_000)

    def test_25_concurrent_cancels_single_refund(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Monitor", "price_cents": 3_000, "stock": 5},
            )

            _, order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 2},
            )

            num_reqs = 25
            barrier = threading.Barrier(num_reqs)

            def _cancel(_):
                barrier.wait()
                return _http_json(
                    base_url,
                    "POST",
                    f"/orders/{order['id']}/cancel",
                    headers={"X-User-Id": "u1"},
                )

            with ThreadPoolExecutor(max_workers=num_reqs) as pool:
                results = list(pool.map(_cancel, range(num_reqs)))

            statuses = [r[0] for r in results]
            self.assertNotIn(500, statuses)
            self.assertEqual(statuses.count(200), 1)
            self.assertEqual(statuses.count(409), num_reqs - 1)

            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 5)
            user = _db_query_one(
                self.db_path, "SELECT balance_cents FROM users WHERE id = ?", ("u1",)
            )
            self.assertEqual(user["balance_cents"], 10_000)

    def test_concurrent_cancel_vs_ship_race(self):
        num_orders = 12
        price = 1_000
        initial_stock = 20
        initial_balance = 50_000

        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": initial_balance},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "p1",
                    "name": "SSD",
                    "price_cents": price,
                    "stock": initial_stock,
                },
            )

            order_ids = []
            for i in range(num_orders):
                st, o = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": 1, "note": f"race-{i}"},
                )
                self.assertEqual(st, 201)
                order_ids.append(o["id"])

            shipped_count = 0
            canceled_count = 0
            for oid in order_ids:
                barrier = threading.Barrier(12)

                def _act(kind: str):
                    barrier.wait()
                    if kind == "cancel":
                        return kind, _http_json(
                            base_url,
                            "POST",
                            f"/orders/{oid}/cancel",
                            headers={"X-User-Id": "u1"},
                        )
                    return kind, _http_json(
                        base_url,
                        "POST",
                        f"/admin/orders/{oid}/ship",
                        headers=DEFAULT_ADMIN_HEADERS,
                    )

                kinds = ["cancel"] * 6 + ["ship"] * 6
                with ThreadPoolExecutor(max_workers=12) as pool:
                    results = list(pool.map(_act, kinds))

                ok = [(k, body) for k, (st, body) in results if st == 200]
                conflicts = [k for k, (st, _) in results if st == 409]
                self.assertEqual(len(ok), 1)
                self.assertEqual(len(conflicts), 11)

                winner_kind, winner_body = ok[0]
                if winner_kind == "ship":
                    self.assertEqual(winner_body["status"], "SHIPPED")
                    shipped_count += 1
                else:
                    self.assertEqual(winner_body["status"], "CANCELED")
                    canceled_count += 1

            self.assertEqual(shipped_count + canceled_count, num_orders)

            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], initial_stock - shipped_count)
            user = _db_query_one(
                self.db_path, "SELECT balance_cents FROM users WHERE id = ?", ("u1",)
            )
            self.assertEqual(user["balance_cents"], initial_balance - shipped_count * price)

            st, summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(st, 200)
            self.assertEqual(summary["paid_orders_count"], 0)
            self.assertEqual(summary["shipped_orders_count"], shipped_count)
            self.assertEqual(summary["canceled_orders_count"], canceled_count)
            self.assertEqual(summary["net_spent_cents"], shipped_count * price)


class TestSecurityAndAccessControl(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "security.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_auth_headers_and_dynamic_admin_token(self):
        with _run_app(self.db_path) as base_url:
            # Missing / blank X-User-Id -> 401 on all user routes
            for hdrs in ({}, {"X-User-Id": ""}, {"X-User-Id": "   "}):
                for method, path, body in (
                    ("POST", "/orders", {"product_id": "p1", "quantity": 1}),
                    ("GET", "/orders", None),
                    ("GET", "/orders/search", None),
                    ("GET", "/orders/ord_123", None),
                    ("POST", "/orders/ord_123/cancel", None),
                    ("GET", "/users/me/summary", None),
                ):
                    st, _ = _http_json(base_url, method, path, headers=hdrs, body=body)
                    self.assertEqual(st, 401, f"expected 401 for {method} {path} hdrs={hdrs}")

            # Missing / wrong X-Admin-Token -> 403 on all admin routes
            for hdrs in ({}, {"X-Admin-Token": ""}, {"X-Admin-Token": "wrong-token"}):
                for path, body in (
                    ("/admin/users", {"id": "u1", "name": "A", "balance_cents": 100}),
                    (
                        "/admin/products",
                        {"id": "p1", "name": "P", "price_cents": 100, "stock": 1},
                    ),
                    ("/admin/orders/ord_123/ship", None),
                ):
                    st, _ = _http_json(base_url, "POST", path, headers=hdrs, body=body)
                    self.assertEqual(st, 403, f"expected 403 for POST {path} hdrs={hdrs}")

            # Dynamic ADMIN_TOKEN env var support
            old_token = os.environ.get("ADMIN_TOKEN")
            os.environ["ADMIN_TOKEN"] = "super-secret-prod-token"
            try:
                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers=DEFAULT_ADMIN_HEADERS,
                    body={"id": "u1", "name": "Alice", "balance_cents": 5_000},
                )
                self.assertEqual(st, 403)

                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers={"X-Admin-Token": "super-secret-prod-token"},
                    body={"id": "u1", "name": "Alice", "balance_cents": 5_000},
                )
                self.assertEqual(st, 201)
            finally:
                if old_token is None:
                    os.environ.pop("ADMIN_TOKEN", None)
                else:
                    os.environ["ADMIN_TOKEN"] = old_token

    def test_idor_isolation_and_input_validation(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u2", "name": "Bob", "balance_cents": 10_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Watch", "price_cents": 2_000, "stock": 5},
            )

            _, u1_order = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u1"},
                body={"product_id": "p1", "quantity": 1, "note": "u1 secret address"},
            )

            # u2 cannot GET u1's order -> 403, no data leak
            st, body = _http_json(
                base_url,
                "GET",
                f"/orders/{u1_order['id']}",
                headers={"X-User-Id": "u2"},
            )
            self.assertEqual(st, 403)
            self.assertNotIn("u1 secret address", json.dumps(body))

            # u2 cannot CANCEL u1's order -> 403, order stays PAID
            st, _ = _http_json(
                base_url,
                "POST",
                f"/orders/{u1_order['id']}/cancel",
                headers={"X-User-Id": "u2"},
            )
            self.assertEqual(st, 403)

            st, fetched = _http_json(
                base_url,
                "GET",
                f"/orders/{u1_order['id']}",
                headers={"X-User-Id": "u1"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(fetched["status"], "PAID")

            # After u1 cancels, u2 still gets 403 (not 409 status leak)
            _http_json(
                base_url,
                "POST",
                f"/orders/{u1_order['id']}/cancel",
                headers={"X-User-Id": "u1"},
            )
            st, _ = _http_json(
                base_url,
                "POST",
                f"/orders/{u1_order['id']}/cancel",
                headers={"X-User-Id": "u2"},
            )
            self.assertEqual(st, 403)

            # Non-existent order -> 404
            st, _ = _http_json(
                base_url, "GET", "/orders/nonexistent", headers={"X-User-Id": "u2"}
            )
            self.assertEqual(st, 404)

            # Invalid quantities (0, negative, float, bool, string) -> 400 or 422
            for bad_qty in (0, -1, -999, 1.5, 1.0, True, False, "2", "abc", None):
                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u2"},
                    body={"product_id": "p1", "quantity": bad_qty},
                )
                self.assertIn(st, (400, 422), f"bad quantity {bad_qty!r} returned {st}")

            # Huge quantity -> 409 (no 500 OverflowError)
            st, _ = _http_json(
                base_url,
                "POST",
                "/orders",
                headers={"X-User-Id": "u2"},
                body={"product_id": "p1", "quantity": 10**30},
            )
            self.assertEqual(st, 409)

            # Verify u2 balance and p1 stock untouched by invalid requests
            prod = _db_query_one(
                self.db_path, "SELECT stock FROM products WHERE id = ?", ("p1",)
            )
            self.assertEqual(prod["stock"], 5)
            u2 = _db_query_one(
                self.db_path, "SELECT balance_cents FROM users WHERE id = ?", ("u2",)
            )
            self.assertEqual(u2["balance_cents"], 10_000)

            # Admin negative values rejected
            for path, bad_body in (
                ("/admin/users", {"id": "u3", "name": "Bad", "balance_cents": -1}),
                (
                    "/admin/products",
                    {"id": "p2", "name": "Bad", "price_cents": -1, "stock": 1},
                ),
                (
                    "/admin/products",
                    {"id": "p2", "name": "Bad", "price_cents": 10, "stock": -1},
                ),
            ):
                st, _ = _http_json(
                    base_url, "POST", path, headers=DEFAULT_ADMIN_HEADERS, body=bad_body
                )
                self.assertIn(st, (400, 422))

    def test_search_sqli_wildcard_escaping_and_user_isolation(self):
        with _run_app(self.db_path) as base_url:
            for uid in ("u1", "u2"):
                _http_json(
                    base_url,
                    "POST",
                    "/admin/users",
                    headers=DEFAULT_ADMIN_HEADERS,
                    body={"id": uid, "name": uid, "balance_cents": 50_000},
                )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "p1",
                    "name": "Mechanical Keyboard",
                    "price_cents": 1_000,
                    "stock": 50,
                },
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={
                    "id": "p2",
                    "name": "Café Espresso Grinder",
                    "price_cents": 1_000,
                    "stock": 50,
                },
            )

            u1_notes = [
                ("p1", "50% off promo"),
                ("p1", "vip_code_123"),
                ("p1", "O'Reilly's book"),
                ("p1", 'quote "test" here'),
                ("p1", "semi; -- literal"),
                ("p2", "plain note"),
            ]
            for pid, note in u1_notes:
                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": pid, "quantity": 1, "note": note},
                )
                self.assertEqual(st, 201)

            # u2 has overlapping notes that u1 must NEVER see
            for note in ("50% off promo", "u2 private secret"):
                st, _ = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u2"},
                    body={"product_id": "p1", "quantity": 1, "note": note},
                )
                self.assertEqual(st, 201)

            # SQLi payloads must not inject or leak u2 rows
            for sqli in (
                "' OR '1'='1",
                "' OR 1=1 --",
                "'; DROP TABLE orders; --",
                "' UNION SELECT * FROM orders --",
            ):
                st, res = _http_json(
                    base_url,
                    "GET",
                    "/orders/search",
                    headers={"X-User-Id": "u1"},
                    params={"q": sqli},
                )
                self.assertEqual(st, 200)
                self.assertEqual(res["items"], [])

            # Wildcards '%' and '_' must match literally, not as SQL LIKE wildcards
            st, res = _http_json(
                base_url,
                "GET",
                "/orders/search",
                headers={"X-User-Id": "u1"},
                params={"q": "%"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(res["items"]), 1)
            self.assertEqual(res["items"][0]["note"], "50% off promo")
            self.assertEqual(res["items"][0]["user_id"], "u1")

            st, res = _http_json(
                base_url,
                "GET",
                "/orders/search",
                headers={"X-User-Id": "u1"},
                params={"q": "_"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(res["items"]), 1)
            self.assertEqual(res["items"][0]["note"], "vip_code_123")

            # Quotes, semicolons, ASCII + Unicode case-insensitivity, product_name match
            checks = [
                ("o'reilly", 1),
                ('"TEST"', 1),
                ("semi;", 1),
                ("CAFÉ", 1),
                ("KEYBOARD", 5),
                ("u2 private", 0),
                ("", len(u1_notes)),
            ]
            for query, expected_count in checks:
                st, res = _http_json(
                    base_url,
                    "GET",
                    "/orders/search",
                    headers={"X-User-Id": "u1"},
                    params={"q": query},
                )
                self.assertEqual(st, 200)
                self.assertEqual(
                    len(res["items"]),
                    expected_count,
                    f"q={query!r} expected {expected_count}, got {len(res['items'])}",
                )
                self.assertTrue(all(item["user_id"] == "u1" for item in res["items"]))
                keys = [(i["created_at"], i["id"]) for i in res["items"]]
                self.assertEqual(keys, sorted(keys, reverse=True))


class TestLedgerQueryAndSummary(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "ledger.db"

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_pagination_status_filtering_tiebreak_and_summary(self):
        with _run_app(self.db_path) as base_url:
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u1", "name": "Alice", "balance_cents": 50_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/users",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "u2", "name": "Bob", "balance_cents": 50_000},
            )
            _http_json(
                base_url,
                "POST",
                "/admin/products",
                headers=DEFAULT_ADMIN_HEADERS,
                body={"id": "p1", "name": "Desk Lamp", "price_cents": 1_000, "stock": 50},
            )

            # Non-existent user summary -> 404
            st, _ = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "ghost"}
            )
            self.assertEqual(st, 404)

            # Zero-order summary
            st, empty_summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(st, 200)
            self.assertEqual(
                empty_summary,
                {
                    "user_id": "u1",
                    "balance_cents": 50_000,
                    "paid_orders_count": 0,
                    "shipped_orders_count": 0,
                    "canceled_orders_count": 0,
                    "net_spent_cents": 0,
                },
            )

            # Create 9 orders for u1: 3 PAID, 2 SHIPPED, 4 CANCELED
            created = []
            for i in range(9):
                st, o = _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    body={"product_id": "p1", "quantity": (i % 2) + 1, "note": f"o-{i}"},
                )
                self.assertEqual(st, 201)
                created.append(o)

            # Create 2 orders for u2 to verify isolation
            for i in range(2):
                _http_json(
                    base_url,
                    "POST",
                    "/orders",
                    headers={"X-User-Id": "u2"},
                    body={"product_id": "p1", "quantity": 1, "note": f"u2-{i}"},
                )

            # Ship orders 0, 1
            for o in created[:2]:
                st, _ = _http_json(
                    base_url,
                    "POST",
                    f"/admin/orders/{o['id']}/ship",
                    headers=DEFAULT_ADMIN_HEADERS,
                )
                self.assertEqual(st, 200)

            # Cancel orders 2, 3, 4, 5
            for o in created[2:6]:
                st, _ = _http_json(
                    base_url,
                    "POST",
                    f"/orders/{o['id']}/cancel",
                    headers={"X-User-Id": "u1"},
                )
                self.assertEqual(st, 200)

            # Force identical created_at on 3 PAID orders to verify deterministic id DESC tie-break
            same_ts = "2026-06-01T12:00:00.000000+00:00"
            conn = sqlite3.connect(str(self.db_path), timeout=30.0)
            try:
                for o in created[6:]:
                    conn.execute(
                        "UPDATE orders SET created_at = ? WHERE id = ?",
                        (same_ts, o["id"]),
                    )
                conn.commit()
            finally:
                conn.close()

            # Paginate all u1 orders with limit=2
            collected = []
            for offset in range(0, 12, 2):
                st, page = _http_json(
                    base_url,
                    "GET",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    params={"limit": 2, "offset": offset},
                )
                self.assertEqual(st, 200)
                self.assertEqual(page["total"], 9)
                self.assertEqual(page["limit"], 2)
                self.assertEqual(page["offset"], offset)
                collected.extend(page["items"])

            self.assertEqual(len(collected), 9)
            self.assertEqual(len({o["id"] for o in collected}), 9)
            self.assertTrue(all(o["product_name"] == "Desk Lamp" for o in collected))
            sort_keys = [(o["created_at"], o["id"]) for o in collected]
            self.assertEqual(sort_keys, sorted(sort_keys, reverse=True))

            # Filter by each status with pagination & verify total
            for status_name, expected_total in (
                ("PAID", 3),
                ("SHIPPED", 2),
                ("CANCELED", 4),
            ):
                st, page = _http_json(
                    base_url,
                    "GET",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    params={"status": status_name, "limit": 1, "offset": 1},
                )
                self.assertEqual(st, 200)
                self.assertEqual(page["total"], expected_total)
                self.assertEqual(len(page["items"]), 1)
                self.assertEqual(page["items"][0]["status"], status_name)

            # Verify deterministic tie-break on the 3 PAID orders with identical created_at
            st, paid_page = _http_json(
                base_url,
                "GET",
                "/orders",
                headers={"X-User-Id": "u1"},
                params={"status": "PAID", "limit": 10, "offset": 0},
            )
            self.assertEqual(st, 200)
            paid_ids = [o["id"] for o in paid_page["items"]]
            self.assertEqual(paid_ids, sorted(paid_ids, reverse=True))

            # Validation errors for invalid query params -> 400 or 422
            for bad_params in (
                {"status": "INVALID"},
                {"status": "paid"},
                {"status": ""},
                {"limit": 0},
                {"limit": -1},
                {"limit": 101},
                {"offset": -1},
                {"offset": 10**25},
                {"limit": "abc"},
                {"offset": "xyz"},
            ):
                st, _ = _http_json(
                    base_url,
                    "GET",
                    "/orders",
                    headers={"X-User-Id": "u1"},
                    params=bad_params,
                )
                self.assertIn(st, (400, 422), f"params={bad_params} returned {st}")

            # Verify summary excludes CANCELED orders from net_spent_cents
            expected_spent = sum(
                o["total_cents"] for o in created[:2] + created[6:]
            )
            st, summary = _http_json(
                base_url, "GET", "/users/me/summary", headers={"X-User-Id": "u1"}
            )
            self.assertEqual(st, 200)
            self.assertEqual(summary["user_id"], "u1")
            self.assertEqual(summary["paid_orders_count"], 3)
            self.assertEqual(summary["shipped_orders_count"], 2)
            self.assertEqual(summary["canceled_orders_count"], 4)
            self.assertEqual(summary["net_spent_cents"], expected_spent)
            self.assertEqual(summary["balance_cents"], 50_000 - expected_spent)


if __name__ == "__main__":
    unittest.main()
