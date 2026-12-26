from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from mvccdb import (
    Connection,
    Database,
    DatabaseError,
    DeadlockError,
    QueryResult,
    SerializationError,
    SyntaxErrorDB,
)


class TestSQLParserAnd3VL(unittest.TestCase):
    def setUp(self) -> None:
        self.db = Database()
        self.conn = self.db.connect()

    def tearDown(self) -> None:
        self.conn.close()
        self.db.close()

    def test_case_insensitivity_semicolons_and_literals(self) -> None:
        self.conn.execute(
            "create table People (id INTEGER primary key, name VARCHAR(50) not null, score REAL);"
        )
        res = self.conn.execute(
            "INSERT INTO people (id, name, score) VALUES (1, 'Alice', 95.5), (2, 'O''Brien', -10.25);"
        )
        self.assertEqual(res.rowcount, 2)
        res = self.conn.execute("sElEcT ID, Name, Score fRoM PEOPLE order by id asc")
        self.assertEqual(res.columns, ["id", "name", "score"])
        self.assertEqual(res.rows, [(1, "Alice", 95.5), (2, "O'Brien", -10.25)])

    def test_constraints_and_statement_atomicity(self) -> None:
        self.conn.execute(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL, note TEXT)"
        )
        # Omitted column defaults to NULL
        self.conn.execute("INSERT INTO t (id, name) VALUES (1, 'a')")
        self.assertEqual(self.conn.execute("SELECT * FROM t").rows, [(1, "a", None)])

        # Duplicate PK raises DatabaseError
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO t VALUES (1, 'dup', 'x')")

        # NOT NULL violation raises DatabaseError
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO t VALUES (2, NULL, 'x')")

        # PK NULL violation raises DatabaseError
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO t VALUES (NULL, 'noname', 'x')")

        # Multi-row INSERT atomicity: 2nd row violates PK -> 1st row must NOT persist
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO t VALUES (2, 'ok', 'y'), (1, 'boom', 'z')")
        self.assertEqual(self.conn.execute("SELECT id FROM t").rows, [(1,)])

        # UPDATE violating NOT NULL rolls back statement atomically
        self.conn.execute("INSERT INTO t VALUES (2, 'b', 'y'), (3, 'c', 'z')")
        with self.assertRaises(DatabaseError):
            self.conn.execute("UPDATE t SET name = NULL WHERE id >= 2")
        self.assertEqual(
            self.conn.execute("SELECT id, name FROM t ORDER BY id").rows,
            [(1, "a"), (2, "b"), (3, "c")],
        )

    def test_update_swap_and_delete(self) -> None:
        self.conn.execute("CREATE TABLE pairs (id INT PRIMARY KEY, a INT, b INT)")
        self.conn.execute("INSERT INTO pairs VALUES (1, 10, 20), (2, 30, 40)")
        res = self.conn.execute("UPDATE pairs SET a = b, b = a WHERE id = 1")
        self.assertEqual(res.rowcount, 1)
        self.assertEqual(
            self.conn.execute("SELECT id, a, b FROM pairs ORDER BY id").rows,
            [(1, 20, 10), (2, 30, 40)],
        )
        res = self.conn.execute("DELETE FROM pairs WHERE a > 25")
        self.assertEqual(res.rowcount, 1)
        self.assertEqual(self.conn.execute("SELECT id FROM pairs").rows, [(1,)])

    def test_strict_three_valued_null_logic(self) -> None:
        # Direct scalar 3VL truth table
        r = self.conn.execute(
            """
            SELECT
                NULL = NULL,
                NULL != 1,
                NULL <> 1,
                NULL < 5,
                NULL <= 5,
                NULL > 5,
                NULL >= 5,
                NULL AND FALSE,
                FALSE AND NULL,
                NULL AND TRUE,
                TRUE AND NULL,
                NULL AND NULL,
                NULL OR TRUE,
                TRUE OR NULL,
                NULL OR FALSE,
                FALSE OR NULL,
                NULL OR NULL,
                NOT NULL,
                NOT (NULL AND FALSE),
                NOT (NULL OR TRUE),
                1 + NULL,
                NULL * 5,
                10 / NULL,
                NULL IS NULL,
                NULL IS NOT NULL,
                1 IS NULL,
                1 IS NOT NULL
            """
        )
        self.assertEqual(
            r.rows[0],
            (
                None,   # NULL = NULL
                None,   # NULL != 1
                None,   # NULL <> 1
                None,   # NULL < 5
                None,   # NULL <= 5
                None,   # NULL > 5
                None,   # NULL >= 5
                False,  # NULL AND FALSE
                False,  # FALSE AND NULL
                None,   # NULL AND TRUE
                None,   # TRUE AND NULL
                None,   # NULL AND NULL
                True,   # NULL OR TRUE
                True,   # TRUE OR NULL
                None,   # NULL OR FALSE
                None,   # FALSE OR NULL
                None,   # NULL OR NULL
                None,   # NOT NULL
                True,   # NOT (NULL AND FALSE)
                False,  # NOT (NULL OR TRUE)
                None,   # 1 + NULL
                None,   # NULL * 5
                None,   # 10 / NULL
                True,   # NULL IS NULL
                False,  # NULL IS NOT NULL
                False,  # 1 IS NULL
                True,   # 1 IS NOT NULL
            ),
        )

        # IN / NOT IN / BETWEEN / LIKE with 3VL NULLs
        r2 = self.conn.execute(
            """
            SELECT
                1 IN (1, NULL),
                2 IN (1, NULL),
                2 NOT IN (1, NULL),
                1 NOT IN (1, NULL),
                NULL IN (1, 2),
                5 BETWEEN NULL AND 3,
                5 BETWEEN NULL AND 10,
                5 NOT BETWEEN NULL AND 3,
                NULL BETWEEN 1 AND 10,
                'hello' LIKE 'h%o',
                'hello' LIKE 'h_llo',
                'hello' LIKE 'h_lo',
                'a.b' LIKE 'a.b',
                'axb' LIKE 'a.b',
                'abc' LIKE NULL,
                NULL LIKE '%'
            """
        )
        self.assertEqual(
            r2.rows[0],
            (
                True,   # 1 IN (1, NULL)
                None,   # 2 IN (1, NULL)
                None,   # 2 NOT IN (1, NULL)
                False,  # 1 NOT IN (1, NULL)
                None,   # NULL IN (1, 2)
                False,  # 5 BETWEEN NULL AND 3
                None,   # 5 BETWEEN NULL AND 10
                True,   # 5 NOT BETWEEN NULL AND 3
                None,   # NULL BETWEEN 1 AND 10
                True,   # 'hello' LIKE 'h%o'
                True,   # 'hello' LIKE 'h_llo'
                False,  # 'hello' LIKE 'h_lo'
                True,   # 'a.b' LIKE 'a.b'
                False,  # 'axb' LIKE 'a.b'
                None,   # 'abc' LIKE NULL
                None,   # NULL LIKE '%'
            ),
        )

        # WHERE clause must exclude both FALSE and UNKNOWN (NULL)
        self.conn.execute("CREATE TABLE vals (id INT PRIMARY KEY, x INT)")
        self.conn.execute("INSERT INTO vals VALUES (1, 10), (2, NULL), (3, 20)")
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE x = NULL").rows, []
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE x != 10").rows, [(3,)]
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE x IS NULL").rows, [(2,)]
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE x IS NOT NULL ORDER BY id").rows,
            [(1,), (3,)],
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE (x = NULL) OR (id = 2)").rows,
            [(2,)],
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM vals WHERE NOT (x = 10) ORDER BY id").rows,
            [(3,)],
        )

    def test_joins_group_by_having_aggregates_distinct_order_limit(self) -> None:
        self.conn.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, dept TEXT)")
        self.conn.execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount FLOAT, tag TEXT)"
        )
        self.conn.execute(
            """
            INSERT INTO users VALUES
                (1, 'Alice', 'eng'),
                (2, 'Bob', 'eng'),
                (3, 'Carol', 'sales'),
                (4, 'Dave', 'sales')
            """
        )
        self.conn.execute(
            """
            INSERT INTO orders VALUES
                (10, 1, 100.0, 'urgent'),
                (11, 1, 200.0, NULL),
                (12, 2, 50.0, 'normal'),
                (13, 3, NULL, 'urgent')
            """
        )

        # INNER JOIN
        res = self.conn.execute(
            """
            SELECT u.name, o.amount
            FROM users AS u
            INNER JOIN orders AS o ON u.id = o.user_id
            WHERE o.amount >= 50
            ORDER BY o.amount DESC, u.name ASC
            """
        )
        self.assertEqual(res.columns, ["name", "amount"])
        self.assertEqual(res.rows, [("Alice", 200.0), ("Alice", 100.0), ("Bob", 50.0)])

        # LEFT JOIN with unmatched user Dave and GROUP BY + aggregates + HAVING
        res = self.conn.execute(
            """
            SELECT u.name, COUNT(*) AS rows_cnt, COUNT(o.amount) AS paid_cnt,
                   SUM(o.amount) AS total, AVG(o.amount) AS avg_amt,
                   MIN(o.amount) AS min_amt, MAX(o.amount) AS max_amt
            FROM users u
            LEFT JOIN orders o ON u.id = o.user_id
            GROUP BY u.name
            ORDER BY u.name ASC
            """
        )
        self.assertEqual(
            res.rows,
            [
                ("Alice", 2, 2, 300.0, 150.0, 100.0, 200.0),
                ("Bob", 1, 1, 50.0, 50.0, 50.0, 50.0),
                ("Carol", 1, 0, None, None, None, None),
                ("Dave", 1, 0, None, None, None, None),
            ],
        )

        # HAVING filtering groups
        res = self.conn.execute(
            """
            SELECT u.dept, SUM(o.amount) AS total
            FROM users u
            LEFT JOIN orders o ON u.id = o.user_id
            GROUP BY u.dept
            HAVING SUM(o.amount) > 100
            """
        )
        self.assertEqual(res.rows, [("eng", 350.0)])

        # DISTINCT + ORDER BY + LIMIT + OFFSET
        res = self.conn.execute(
            "SELECT DISTINCT dept FROM users ORDER BY dept DESC LIMIT 1 OFFSET 1"
        )
        self.assertEqual(res.rows, [("eng",)])

        # Aggregates on empty result set
        res = self.conn.execute(
            "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM orders WHERE id > 999"
        )
        self.assertEqual(res.rows, [(0, 0, None, None, None, None)])

        # GROUP BY on empty result set -> 0 rows
        res = self.conn.execute(
            "SELECT user_id, COUNT(*) FROM orders WHERE id > 999 GROUP BY user_id"
        )
        self.assertEqual(res.rows, [])

    def test_self_join_null_sorting_and_order_by_unprojected_and_alias(self) -> None:
        self.conn.execute(
            "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, mgr_id INT, salary INT)"
        )
        self.conn.execute(
            """
            INSERT INTO emp VALUES
                (1, 'CEO', NULL, 500),
                (2, 'VP', 1, 300),
                (3, 'Dev', 2, NULL),
                (4, 'Intern', 2, 100)
            """
        )
        # Self LEFT JOIN
        res = self.conn.execute(
            """
            SELECT e.name, m.name AS manager
            FROM emp e
            LEFT JOIN emp m ON e.mgr_id = m.id
            ORDER BY e.id ASC
            """
        )
        self.assertEqual(res.columns, ["name", "manager"])
        self.assertEqual(
            res.rows,
            [("CEO", None), ("VP", "CEO"), ("Dev", "VP"), ("Intern", "VP")],
        )

        # NULL-safe ORDER BY (both ASC and DESC without TypeError)
        asc = self.conn.execute("SELECT id, salary FROM emp ORDER BY salary ASC, id ASC").rows
        self.assertEqual(len(asc), 4)
        non_null_asc = [r[1] for r in asc if r[1] is not None]
        self.assertEqual(non_null_asc, [100, 300, 500])

        desc = self.conn.execute("SELECT id, salary FROM emp ORDER BY salary DESC, id ASC").rows
        non_null_desc = [r[1] for r in desc if r[1] is not None]
        self.assertEqual(non_null_desc, [500, 300, 100])

        # ORDER BY unprojected column & alias shadowing
        res2 = self.conn.execute("SELECT name FROM emp WHERE salary IS NOT NULL ORDER BY salary DESC")
        self.assertEqual(res2.rows, [("CEO",), ("VP",), ("Intern",)])

        res3 = self.conn.execute(
            "SELECT mgr_id, COUNT(*) AS cnt FROM emp GROUP BY mgr_id ORDER BY COUNT(*) DESC, mgr_id ASC"
        )
        self.assertEqual(res3.rows[0], (2, 2))

    def test_syntax_and_semantic_errors(self) -> None:
        for bad_sql in [
            "",
            "   ",
            "SELEC * FROM t",
            "SELECT * FROM",
            "SELECT a, FROM t",
            "CREATE TABLE ()",
            "INSERT INTO t VALUES (1, 2",
            "SELECT * FROM t WHERE a = 1 AND",
            "SELECT * FROM t EXTRA GARBAGE",
        ]:
            with self.assertRaises(SyntaxErrorDB, msg=f"Failed to reject: {bad_sql!r}"):
                self.conn.execute(bad_sql)

        with self.assertRaises(DatabaseError):
            self.conn.execute("SELECT * FROM nonexistent_table")


class TestMVCCAndSavepoints(unittest.TestCase):
    def setUp(self) -> None:
        self.db = Database()
        self.c1 = self.db.connect()
        self.c2 = self.db.connect()
        self.c1.execute("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT, bal INT)")
        self.c1.execute("INSERT INTO accounts VALUES (1, 'Alice', 100), (2, 'Bob', 200)")

    def tearDown(self) -> None:
        self.c1.close()
        self.c2.close()
        self.db.close()

    def test_snapshot_isolation_no_dirty_repeatable_no_phantom_ryow(self) -> None:
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")

        # T1 mutates: UPDATE, INSERT, DELETE (uncommitted)
        self.c1.execute("UPDATE accounts SET bal = 999 WHERE id = 1")
        self.c1.execute("INSERT INTO accounts VALUES (3, 'Carol', 300)")
        self.c1.execute("DELETE FROM accounts WHERE id = 2")

        # Read-Your-Own-Writes for T1
        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 999), (3, 300)],
        )

        # No Dirty Read for T2
        self.assertEqual(
            self.c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 100), (2, 200)],
        )

        # T1 commits
        self.c1.execute("COMMIT")

        # Repeatable Read & No Phantom Read for T2 (still sees snapshot!)
        self.assertEqual(
            self.c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 100), (2, 200)],
        )
        self.assertEqual(
            self.c2.execute("SELECT COUNT(*) FROM accounts").rows, [(2,)]
        )
        self.c2.execute("COMMIT")

        # New transaction sees T1's committed state
        self.assertEqual(
            self.c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 999), (3, 300)],
        )

    def test_nested_savepoints_rollback_and_release(self) -> None:
        self.c1.execute("BEGIN")
        self.c1.execute("UPDATE accounts SET bal = 110 WHERE id = 1")
        self.c1.execute("SAVEPOINT sp1")
        self.c1.execute("INSERT INTO accounts VALUES (3, 'Carol', 300)")
        self.c1.execute("UPDATE accounts SET bal = 120 WHERE id = 1")
        self.c1.execute("SAVEPOINT sp2")
        self.c1.execute("DELETE FROM accounts WHERE id = 2")
        self.c1.execute("UPDATE accounts SET bal = 130 WHERE id = 1")
        self.c1.execute("INSERT INTO accounts VALUES (4, 'Dave', 400)")

        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 130), (3, 300), (4, 400)],
        )

        # Rollback to sp2 -> undoes DELETE id=2, UPDATE 130, INSERT id=4; preserves sp1->sp2
        self.c1.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 120), (2, 200), (3, 300)],
        )

        # sp2 still exists after ROLLBACK TO sp2; do more work and rollback to sp2 again
        self.c1.execute("INSERT INTO accounts VALUES (5, 'Eve', 500)")
        self.c1.execute("ROLLBACK TO sp2")
        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 120), (2, 200), (3, 300)],
        )

        # Release sp2, then rollback to sp1 -> undoes everything after sp1!
        self.c1.execute("RELEASE SAVEPOINT sp2")
        with self.assertRaises(DatabaseError):
            self.c1.execute("ROLLBACK TO sp2")

        self.c1.execute("ROLLBACK TO sp1")
        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 110), (2, 200)],
        )
        self.c1.execute("RELEASE sp1")
        self.c1.execute("COMMIT")

        # Other connection verifies exact final committed state
        self.assertEqual(
            self.c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 110), (2, 200)],
        )

    def test_delete_and_reinsert_same_pk_in_single_txn(self) -> None:
        self.c1.execute("BEGIN")
        self.c1.execute("DELETE FROM accounts WHERE id = 1")
        self.c1.execute("INSERT INTO accounts VALUES (1, 'Alice2', 555)")
        self.assertEqual(
            self.c1.execute("SELECT id, name, bal FROM accounts WHERE id = 1").rows,
            [(1, "Alice2", 555)],
        )
        self.c1.execute("COMMIT")
        self.assertEqual(
            self.c2.execute("SELECT id, name, bal FROM accounts WHERE id = 1").rows,
            [(1, "Alice2", 555)],
        )

    def test_first_committer_wins_after_commit(self) -> None:
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")

        # T2 modifies row 2 first (to prove auto-rollback undoes prior writes on conflict!)
        self.c2.execute("UPDATE accounts SET bal = 250 WHERE id = 2")

        # T1 updates row 1 and commits
        self.c1.execute("UPDATE accounts SET bal = 150 WHERE id = 1")
        self.c1.execute("COMMIT")

        # T2 tries to update row 1 -> MUST fail with SerializationError and auto-rollback row 2!
        with self.assertRaises(SerializationError):
            self.c2.execute("UPDATE accounts SET bal = 175 WHERE id = 1")

        # Defensive ROLLBACK after auto-abort should be safe
        self.c2.execute("ROLLBACK")

        # Row 1 has T1's 150, Row 2 MUST remain 200 (T2's partial write rolled back!)
        self.assertEqual(
            self.c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 150), (2, 200)],
        )

    def test_first_committer_wins_while_waiting_commit_vs_rollback(self) -> None:
        # Case 1: T1 holds lock on id=1, T2 waits on id=1, T1 COMMITS -> T2 raises SerializationError
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")
        self.c1.execute("UPDATE accounts SET bal = 111 WHERE id = 1")

        t2_exc: list[BaseException] = []

        def t2_worker() -> None:
            try:
                self.c2.execute("UPDATE accounts SET bal = 222 WHERE id = 1")
            except BaseException as e:
                t2_exc.append(e)

        th = threading.Thread(target=t2_worker)
        th.start()
        time.sleep(0.03)
        self.c1.execute("COMMIT")
        th.join(timeout=2.0)
        self.assertFalse(th.is_alive())
        self.assertEqual(len(t2_exc), 1)
        self.assertIsInstance(t2_exc[0], SerializationError)
        self.assertEqual(
            self.c1.execute("SELECT bal FROM accounts WHERE id = 1").rows, [(111,)]
        )

        # Case 2: T1 holds lock on id=1, T2 waits on id=1, T1 ROLLS BACK -> T2 succeeds!
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")
        self.c1.execute("UPDATE accounts SET bal = 333 WHERE id = 1")

        t2_exc.clear()

        def t2_worker_ok() -> None:
            try:
                self.c2.execute("UPDATE accounts SET bal = 444 WHERE id = 1")
                self.c2.execute("COMMIT")
            except BaseException as e:
                t2_exc.append(e)

        th2 = threading.Thread(target=t2_worker_ok)
        th2.start()
        time.sleep(0.03)
        self.c1.execute("ROLLBACK")
        th2.join(timeout=2.0)
        self.assertFalse(th2.is_alive())
        self.assertEqual(t2_exc, [])
        self.assertEqual(
            self.c1.execute("SELECT bal FROM accounts WHERE id = 1").rows, [(444,)]
        )

    def test_concurrent_duplicate_pk_insert_and_ddl_rollback(self) -> None:
        # Concurrent INSERT of same PK: T1 commits -> T2 raises SerializationError/DatabaseError
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")
        self.c1.execute("INSERT INTO accounts VALUES (99, 'First', 10)")

        t2_err: list[BaseException] = []

        def t2_ins() -> None:
            try:
                self.c2.execute("INSERT INTO accounts VALUES (99, 'Second', 20)")
                self.c2.execute("COMMIT")
            except BaseException as e:
                t2_err.append(e)

        th = threading.Thread(target=t2_ins)
        th.start()
        time.sleep(0.02)
        self.c1.execute("COMMIT")
        th.join(timeout=2.0)
        self.assertFalse(th.is_alive())
        self.assertEqual(len(t2_err), 1)
        self.assertIsInstance(t2_err[0], DatabaseError)
        self.assertEqual(
            self.c1.execute("SELECT name, bal FROM accounts WHERE id = 99").rows,
            [("First", 10)],
        )

        # Rolled-back CREATE TABLE & CREATE INDEX leave catalog clean
        self.c1.execute("BEGIN")
        self.c1.execute("CREATE TABLE ephemeral (id INT PRIMARY KEY)")
        self.c1.execute("CREATE INDEX idx_acc_name ON accounts (name)")
        self.c1.execute("ROLLBACK")
        with self.assertRaises(DatabaseError):
            self.c1.execute("SELECT * FROM ephemeral")
        self.assertNotIn("idx_acc_name", self.db._get_table("accounts").indexes_by_name)


class TestRowLocksAndDeadlocks(unittest.TestCase):
    def setUp(self) -> None:
        self.db = Database()
        c = self.db.connect()
        c.execute("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT)")
        c.execute("INSERT INTO accounts VALUES (1, 100), (2, 200), (3, 300)")
        c.close()

    def tearDown(self) -> None:
        self.db.close()

    def test_disjoint_row_locks_no_blocking(self) -> None:
        """T1 holding FOR UPDATE / UPDATE lock on id=1 MUST NEVER block T2 on id=2."""
        c1 = self.db.connect()
        c2 = self.db.connect()
        c3 = self.db.connect()
        try:
            c1.execute("BEGIN")
            c1.execute("SELECT * FROM accounts WHERE id = 1 FOR UPDATE")

            # T2 updates and commits disjoint row id=2 while T1 still holds id=1
            t0 = time.perf_counter()
            c2.execute("BEGIN")
            c2.execute("UPDATE accounts SET bal = 250 WHERE id = 2")
            c2.execute("COMMIT")
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 50.0, f"Disjoint row update blocked ({elapsed_ms:.1f}ms)!")

            # T1 now also modifies id=1; T3 reads id=1 (MVCC non-blocking reader) and updates id=3
            c1.execute("UPDATE accounts SET bal = 150 WHERE id = 1")
            t1 = time.perf_counter()
            self.assertEqual(c3.execute("SELECT bal FROM accounts WHERE id = 1").rows, [(100,)])
            c3.execute("UPDATE accounts SET bal = 350 WHERE id = 3")
            elapsed2_ms = (time.perf_counter() - t1) * 1000.0
            self.assertLess(elapsed2_ms, 50.0)

            c1.execute("COMMIT")
            self.assertEqual(
                c3.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
                [(1, 150), (2, 250), (3, 350)],
            )
        finally:
            c1.close()
            c2.close()
            c3.close()

    def test_true_parallel_threads_disjoint_rows_no_coarse_lock(self) -> None:
        """T1 holds FOR UPDATE on id=1 and sleeps 150ms in Thread 1; Thread 2 MUST
        update & commit id=2 well before Thread 1 finishes sleeping."""
        t1_locked = threading.Event()
        t2_done_ts: list[float] = []
        t1_done_ts: list[float] = []

        def holder() -> None:
            c = self.db.connect()
            try:
                c.execute("BEGIN")
                c.execute("SELECT * FROM accounts WHERE id = 1 FOR UPDATE")
                c.execute("UPDATE accounts SET bal = 111 WHERE id = 1")
                t1_locked.set()
                time.sleep(0.15)
                c.execute("COMMIT")
                t1_done_ts.append(time.perf_counter())
            finally:
                c.close()

        def disjoint_updater() -> None:
            t1_locked.wait(timeout=2.0)
            c = self.db.connect()
            try:
                c.execute("BEGIN")
                c.execute("UPDATE accounts SET bal = 222 WHERE id = 2")
                c.execute("COMMIT")
                t2_done_ts.append(time.perf_counter())
            finally:
                c.close()

        th1 = threading.Thread(target=holder)
        th2 = threading.Thread(target=disjoint_updater)
        th1.start()
        th2.start()
        th1.join(timeout=3.0)
        th2.join(timeout=3.0)
        self.assertEqual(len(t1_done_ts), 1)
        self.assertEqual(len(t2_done_ts), 1)
        # T2 MUST finish well before T1 finishes its 150ms hold!
        self.assertLess(t2_done_ts[0], t1_done_ts[0] - 0.05)

    def test_two_way_deadlock_detection_under_300ms(self) -> None:
        for iteration in range(5):
            # Reset rows
            rc = self.db.connect()
            rc.execute("UPDATE accounts SET bal = 100 WHERE id = 1")
            rc.execute("UPDATE accounts SET bal = 200 WHERE id = 2")
            rc.close()

            barrier = threading.Barrier(2)
            results: dict[str, tuple[str, float]] = {}

            def worker(name: str, first_id: int, second_id: int, delta: int) -> None:
                conn = self.db.connect()
                try:
                    conn.execute("BEGIN")
                    conn.execute(f"SELECT * FROM accounts WHERE id = {first_id} FOR UPDATE")
                    conn.execute(f"UPDATE accounts SET bal = bal + {delta} WHERE id = {first_id}")
                    barrier.wait(timeout=2.0)
                    t_start = time.perf_counter()
                    conn.execute(f"UPDATE accounts SET bal = bal + {delta} WHERE id = {second_id}")
                    conn.execute("COMMIT")
                    results[name] = ("COMMITTED", (time.perf_counter() - t_start) * 1000.0)
                except DeadlockError:
                    results[name] = ("DEADLOCK", (time.perf_counter() - t_start) * 1000.0)
                finally:
                    conn.close()

            t1 = threading.Thread(target=worker, args=("T1", 1, 2, 10))
            t2 = threading.Thread(target=worker, args=("T2", 2, 1, 50))
            t1.start()
            t2.start()
            t1.join(timeout=3.0)
            t2.join(timeout=3.0)

            self.assertFalse(t1.is_alive(), f"T1 hung on iteration {iteration}")
            self.assertFalse(t2.is_alive(), f"T2 hung on iteration {iteration}")

            statuses = [v[0] for v in results.values()]
            self.assertEqual(sorted(statuses), ["COMMITTED", "DEADLOCK"])
            deadlock_ms = next(v[1] for v in results.values() if v[0] == "DEADLOCK")
            self.assertLess(deadlock_ms, 300.0, f"2-way deadlock took {deadlock_ms:.1f}ms")

            # Verify survivor's updates committed and victim's updates rolled back cleanly
            chk = self.db.connect()
            rows = chk.execute("SELECT id, bal FROM accounts WHERE id IN (1, 2) ORDER BY id").rows
            chk.close()
            if results["T1"][0] == "COMMITTED":
                self.assertEqual(rows, [(1, 110), (2, 210)])
            else:
                self.assertEqual(rows, [(1, 150), (2, 250)])

    def test_three_way_deadlock_cycle_under_300ms(self) -> None:
        for iteration in range(5):
            rc = self.db.connect()
            rc.execute("UPDATE accounts SET bal = 100 WHERE id = 1")
            rc.execute("UPDATE accounts SET bal = 200 WHERE id = 2")
            rc.execute("UPDATE accounts SET bal = 300 WHERE id = 3")
            rc.close()

            barrier = threading.Barrier(3)
            results: dict[str, tuple[str, float]] = {}

            def worker(name: str, hold_id: int, want_id: int, delta: int) -> None:
                conn = self.db.connect()
                try:
                    conn.execute("BEGIN")
                    conn.execute(f"SELECT * FROM accounts WHERE id = {hold_id} FOR UPDATE")
                    barrier.wait(timeout=2.0)
                    t_start = time.perf_counter()
                    conn.execute(f"SELECT * FROM accounts WHERE id = {want_id} FOR UPDATE")
                    conn.execute(f"UPDATE accounts SET bal = bal + {delta} WHERE id = {want_id}")
                    conn.execute("COMMIT")
                    results[name] = ("COMMITTED", (time.perf_counter() - t_start) * 1000.0)
                except DeadlockError:
                    results[name] = ("DEADLOCK", (time.perf_counter() - t_start) * 1000.0)
                finally:
                    conn.close()

            threads = [
                threading.Thread(target=worker, args=("T1", 1, 2, 1)),
                threading.Thread(target=worker, args=("T2", 2, 3, 2)),
                threading.Thread(target=worker, args=("T3", 3, 1, 3)),
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=3.0)
                self.assertFalse(t.is_alive(), f"Thread hung on 3-way deadlock iter {iteration}")

            statuses = [v[0] for v in results.values()]
            # Exactly 1 victim aborts with DeadlockError; the other 2 unblock and commit!
            self.assertEqual(sorted(statuses), ["COMMITTED", "COMMITTED", "DEADLOCK"])
            deadlock_ms = next(v[1] for v in results.values() if v[0] == "DEADLOCK")
            self.assertLess(deadlock_ms, 300.0, f"3-way deadlock took {deadlock_ms:.1f}ms")


class TestSerializableSSI(unittest.TestCase):
    def setUp(self) -> None:
        self.db = Database()
        c = self.db.connect()
        c.execute("CREATE TABLE doctors (id INT PRIMARY KEY, name TEXT, on_call INT)")
        c.execute("INSERT INTO doctors VALUES (1, 'Alice', 1), (2, 'Bob', 1)")
        c.execute("CREATE TABLE bookings (id INT PRIMARY KEY, room TEXT, slot INT)")
        c.execute("CREATE TABLE audit_log (id INT PRIMARY KEY, msg TEXT)")
        c.close()

    def tearDown(self) -> None:
        self.db.close()

    def test_doctor_on_call_write_skew_prevented(self) -> None:
        c1 = self.db.connect()
        c2 = self.db.connect()
        try:
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

            self.assertEqual(
                c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)]
            )
            self.assertEqual(
                c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)]
            )

            c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
            c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")

            c1.execute("COMMIT")
            with self.assertRaises(SerializationError):
                c2.execute("COMMIT")

            # Invariant preserved: at least 1 doctor remains on_call = 1!
            self.assertEqual(
                c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(1,)]
            )
        finally:
            c1.close()
            c2.close()

    def test_doctor_on_call_write_skew_multithreaded(self) -> None:
        barrier = threading.Barrier(2)
        outcomes: list[str] = []
        lock = threading.Lock()

        def try_go_off_call(doc_id: int) -> None:
            conn = self.db.connect()
            try:
                conn.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                cnt = conn.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows[0][0]
                barrier.wait(timeout=2.0)
                if cnt >= 2:
                    conn.execute(f"UPDATE doctors SET on_call = 0 WHERE id = {doc_id}")
                conn.execute("COMMIT")
                with lock:
                    outcomes.append("COMMIT")
            except SerializationError:
                with lock:
                    outcomes.append("ABORT")
            finally:
                conn.close()

        t1 = threading.Thread(target=try_go_off_call, args=(1,))
        t2 = threading.Thread(target=try_go_off_call, args=(2,))
        t1.start()
        t2.start()
        t1.join(timeout=3.0)
        t2.join(timeout=3.0)

        self.assertEqual(sorted(outcomes), ["ABORT", "COMMIT"])
        chk = self.db.connect()
        self.assertEqual(
            chk.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(1,)]
        )
        chk.close()

    def test_phantom_insert_write_skew_prevented(self) -> None:
        c1 = self.db.connect()
        c2 = self.db.connect()
        try:
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

            self.assertEqual(
                c1.execute(
                    "SELECT COUNT(*) FROM bookings WHERE room = 'A' AND slot = 9"
                ).rows,
                [(0,)],
            )
            self.assertEqual(
                c2.execute(
                    "SELECT COUNT(*) FROM bookings WHERE room = 'A' AND slot = 9"
                ).rows,
                [(0,)],
            )

            c1.execute("INSERT INTO bookings VALUES (1, 'A', 9)")
            c2.execute("INSERT INTO bookings VALUES (2, 'A', 9)")

            c1.execute("COMMIT")
            with self.assertRaises(SerializationError):
                c2.execute("COMMIT")

            self.assertEqual(
                c1.execute(
                    "SELECT COUNT(*) FROM bookings WHERE room = 'A' AND slot = 9"
                ).rows,
                [(1,)],
            )
        finally:
            c1.close()
            c2.close()

    def test_read_only_three_txn_anomaly_prevented(self) -> None:
        """Classic Cahill 3-txn read-only SSI anomaly: T3 --rw--> T1 --rw--> T2."""
        c = self.db.connect()
        c.execute("CREATE TABLE bank (id INT PRIMARY KEY, bal INT)")
        c.execute("INSERT INTO bank VALUES (1, 0), (2, 0)")
        c.close()

        c1 = self.db.connect()
        c2 = self.db.connect()
        c3 = self.db.connect()
        try:
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

            # T2 reads row 2 and adds 20, commits
            self.assertEqual(c2.execute("SELECT bal FROM bank WHERE id = 2").rows, [(0,)])
            c2.execute("UPDATE bank SET bal = 20 WHERE id = 2")
            c2.execute("COMMIT")

            # T3 (read-only) starts AFTER T2 commits: sees (1: 0, 2: 20), commits
            c3.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            self.assertEqual(
                c3.execute("SELECT id, bal FROM bank ORDER BY id").rows, [(1, 0), (2, 20)]
            )
            c3.execute("COMMIT")

            # T1 (started before T2) reads row 2 (sees 0 -> T1 --rw--> T2)
            # and updates row 1 (T3 --rw--> T1)!
            self.assertEqual(c1.execute("SELECT bal FROM bank WHERE id = 2").rows, [(0,)])
            c1.execute("UPDATE bank SET bal = -11 WHERE id = 1")

            # T1 MUST abort to prevent the non-serializable read-only anomaly!
            with self.assertRaises(SerializationError):
                c1.execute("COMMIT")
        finally:
            c1.close()
            c2.close()
            c3.close()

    def test_disjoint_serializable_transactions_both_commit(self) -> None:
        c1 = self.db.connect()
        c2 = self.db.connect()
        try:
            # 1. Disjoint rows on the same table
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

            c1.execute("SELECT on_call FROM doctors WHERE id = 1")
            c2.execute("SELECT on_call FROM doctors WHERE id = 2")
            c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
            c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
            c1.execute("COMMIT")
            c2.execute("COMMIT")

            # 2. Disjoint predicates with INSERTs on the same table
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c1.execute("SELECT COUNT(*) FROM bookings WHERE room = 'A'")
            c2.execute("SELECT COUNT(*) FROM bookings WHERE room = 'B'")
            c1.execute("INSERT INTO bookings VALUES (10, 'A', 1)")
            c2.execute("INSERT INTO bookings VALUES (11, 'B', 1)")
            c1.execute("COMMIT")
            c2.execute("COMMIT")

            # 3. Disjoint tables
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c1.execute("SELECT COUNT(*) FROM doctors")
            c1.execute("UPDATE doctors SET on_call = 1 WHERE id = 1")
            c2.execute("SELECT COUNT(*) FROM audit_log")
            c2.execute("INSERT INTO audit_log VALUES (1, 'ok')")
            c1.execute("COMMIT")
            c2.execute("COMMIT")

            # 4. Savepoint rollback removes conflicting write -> T2 becomes read-only -> both commit!
            c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
            c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
            c2.execute("SAVEPOINT sp")
            c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
            c2.execute("ROLLBACK TO sp")
            c1.execute("UPDATE doctors SET on_call = 1 WHERE id = 2")
            c1.execute("COMMIT")
            c2.execute("COMMIT")
        finally:
            c1.close()
            c2.close()


class TestIndexSLAAndWAL(unittest.TestCase):
    def test_secondary_index_15k_rows_200_queries_sla_and_mvcc_consistency(self) -> None:
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        try:
            c1.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
            # Batch insert 15,000 rows in chunks
            c1.execute("BEGIN")
            batch_size = 500
            for start in range(0, 15000, batch_size):
                values_sql = ", ".join(
                    f"({i}, 'cat_{i % 1000}', {i * 3})"
                    for i in range(start, start + batch_size)
                )
                c1.execute(f"INSERT INTO items VALUES {values_sql}")
            c1.execute("COMMIT")

            c1.execute("CREATE INDEX idx_cat ON items (category)")

            # Benchmark 200 indexed equality queries over 15,000 rows
            t0 = time.perf_counter()
            for q in range(200):
                cat = f"cat_{q % 1000}"
                res = c1.execute(f"SELECT id, val FROM items WHERE category = '{cat}'")
                self.assertEqual(len(res.rows), 15)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(
                elapsed_ms,
                150.0,
                f"200 indexed queries over 15,000 rows took {elapsed_ms:.2f}ms (SLA < 150ms)",
            )

            # Verify MVCC consistency of secondary index across UPDATE / DELETE / SAVEPOINT / ROLLBACK
            c2.execute("BEGIN")  # Snapshot BEFORE c1's mutations
            c1.execute("BEGIN")
            c1.execute("SAVEPOINT sp1")
            c1.execute("UPDATE items SET category = 'cat_new' WHERE id = 0")
            c1.execute("DELETE FROM items WHERE id = 1000")
            c1.execute("INSERT INTO items VALUES (99999, 'cat_new', 42)")

            # c1 sees updated index state
            self.assertEqual(
                len(c1.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 13
            )
            self.assertEqual(
                sorted(c1.execute("SELECT id, val FROM items WHERE category = 'cat_new'").rows),
                [(0, 0), (99999, 42)],
            )

            # c2 (earlier snapshot) STILL sees original 15 rows for cat_0 and 0 for cat_new!
            self.assertEqual(
                len(c2.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 15
            )
            self.assertEqual(
                c2.execute("SELECT id FROM items WHERE category = 'cat_new'").rows, []
            )

            # c1 rolls back to sp1 -> index cleanly reverts!
            c1.execute("ROLLBACK TO sp1")
            self.assertEqual(
                len(c1.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 15
            )
            self.assertEqual(
                c1.execute("SELECT id FROM items WHERE category = 'cat_new'").rows, []
            )

            # Now commit an actual change and verify new snapshot vs old snapshot
            c1.execute("UPDATE items SET category = 'cat_final' WHERE id = 0")
            c1.execute("COMMIT")

            self.assertEqual(
                len(c2.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 15
            )
            c2.execute("COMMIT")
            self.assertEqual(
                len(c2.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 14
            )
            self.assertEqual(
                c2.execute("SELECT id, val FROM items WHERE category = 'cat_final'").rows,
                [(0, 0)],
            )
        finally:
            c1.close()
            c2.close()
            db.close()

    def test_wal_persistence_recovery_and_crash_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            wal_file = os.path.join(tmpdir, "test.wal")

            # Phase 1: Create schema, index, committed txns, rolled-back txn, uncommitted txn
            db1 = Database(wal_path=wal_file)
            c1 = db1.connect()
            c2 = db1.connect()

            c1.execute("CREATE TABLE kv (k INT PRIMARY KEY, grp TEXT NOT NULL, v TEXT)")
            c1.execute("CREATE INDEX idx_grp ON kv (grp)")
            c1.execute("INSERT INTO kv VALUES (1, 'g1', 'one'), (2, 'g1', 'two'), (3, 'g2', 'three')")

            # Explicit txn with savepoint + partial rollback + commit
            c1.execute("BEGIN")
            c1.execute("UPDATE kv SET v = 'ONE' WHERE k = 1")
            c1.execute("DELETE FROM kv WHERE k = 2")
            c1.execute("SAVEPOINT sp")
            c1.execute("INSERT INTO kv VALUES (99, 'bad', 'should_not_persist')")
            c1.execute("ROLLBACK TO sp")
            c1.execute("INSERT INTO kv VALUES (4, 'g2', 'four')")
            c1.execute("COMMIT")

            # Rolled-back transaction -> MUST NOT persist
            c1.execute("BEGIN")
            c1.execute("INSERT INTO kv VALUES (50, 'rb', 'rolled_back')")
            c1.execute("UPDATE kv SET v = 'WRONG' WHERE k = 1")
            c1.execute("ROLLBACK")

            # Uncommitted transaction left open on close -> MUST NOT persist
            c2.execute("BEGIN")
            c2.execute("INSERT INTO kv VALUES (60, 'unc', 'uncommitted')")
            c2.execute("DELETE FROM kv WHERE k = 3")

            db1.close()

            # Simulate a torn trailing write at the end of WAL
            with open(wal_file, "a", encoding="utf-8") as fh:
                fh.write('{"txn": 999, "ts": 999, "ops": [["INS", "kv", 99, [99, "x", "y"]]]')

            # Phase 2: Reopen database from WAL and verify exact committed state + index
            db2 = Database(wal_path=wal_file)
            c3 = db2.connect()
            try:
                rows = c3.execute("SELECT k, grp, v FROM kv ORDER BY k").rows
                self.assertEqual(
                    rows,
                    [(1, "g1", "ONE"), (3, "g2", "three"), (4, "g2", "four")],
                )
                # Secondary index recovered and queryable!
                self.assertIn("idx_grp", db2._get_table("kv").indexes_by_name)
                self.assertEqual(
                    c3.execute("SELECT k, v FROM kv WHERE grp = 'g2' ORDER BY k").rows,
                    [(3, "three"), (4, "four")],
                )
                # Continued writes after recovery also persist cleanly
                c3.execute("INSERT INTO kv VALUES (5, 'g1', 'five')")
            finally:
                c3.close()
                db2.close()

            # Phase 3: Reopen a third time to verify post-recovery append & constraints
            db3 = Database(wal_path=wal_file)
            c4 = db3.connect()
            try:
                self.assertEqual(
                    c4.execute("SELECT k, v FROM kv ORDER BY k").rows,
                    [(1, "ONE"), (3, "three"), (4, "four"), (5, "five")],
                )
                # Verify PRIMARY KEY & NOT NULL constraints survived WAL recovery
                with self.assertRaises(DatabaseError):
                    c4.execute("INSERT INTO kv VALUES (1, 'g1', 'dup_pk')")
                with self.assertRaises(DatabaseError):
                    c4.execute("INSERT INTO kv VALUES (9, NULL, 'null_not_null')")
            finally:
                c4.close()
                db3.close()


if __name__ == "__main__":
    unittest.main()
