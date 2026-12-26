import os
import struct
import tempfile
import threading
import time
import unittest
import zlib

from mvccdb import (
    Database,
    DatabaseError,
    DeadlockError,
    QueryResult,
    SerializationError,
    SyntaxErrorDB,
)


class TestSQLParserAnd3VL(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.conn = self.db.connect()

    def tearDown(self):
        self.conn.close()
        self.db.close()

    def test_ddl_dml_basics_and_syntax_edges(self):
        self.conn.execute("""
            -- Leading comment
            CREATE TABLE users (
                id INT PRIMARY KEY,
                name VARCHAR(64) NOT NULL,
                score REAL DEFAULT 1.5,
                email TEXT UNIQUE
            );
        """)
        res = self.conn.execute(
            "INSERT INTO users (id, name, email) VALUES "
            "(1, 'Alice''s Co', 'a@x.com'), "
            "(2, 'Bob, (Jr); FROM WHERE', 'b@x.com'), "
            "(-3, 'Charlie', NULL)"
        )
        self.assertEqual(res.rowcount, 3)

        # Duplicate NULL in UNIQUE column is allowed in SQL
        self.conn.execute("INSERT INTO users (id, name, score, email) VALUES (4, 'Dan', -2.5, NULL)")

        # Multi-row INSERT with error on row 2 must be atomic (no partial row 10!)
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO users (id, name) VALUES (10, 'Ghost'), (1, 'DupPK')")
        self.assertEqual(self.conn.execute("SELECT id FROM users WHERE id = 10").rows, [])

        # NOT NULL violation
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO users (id, name) VALUES (11, NULL)")

        # Duplicate UNIQUE non-NULL
        with self.assertRaises(DatabaseError):
            self.conn.execute("INSERT INTO users (id, name, email) VALUES (12, 'Eve', 'a@x.com')")

        # Comments & trailing semicolon & uppercase/lowercase keywords
        rows = self.conn.execute(
            "select ID as uid, Name, Score from Users /* mid comment */ where id > 0 order by id asc;"
        ).rows
        self.assertEqual(rows, [(1, "Alice's Co", 1.5), (2, "Bob, (Jr); FROM WHERE", 1.5), (4, "Dan", -2.5)])

        # Invalid SQL raises SyntaxErrorDB
        for bad in ["", "SELECT FROM", "SELECT WHERE", "CREATE TABLE ()", "INSERT INTO users VALUES (1, 'unterm", "SELECT 1 /* bad", "SELECT 1 2"]:
            with self.assertRaises(SyntaxErrorDB):
                self.conn.execute(bad)

        # Negative numbers and arithmetic precedence
        res = self.conn.execute("SELECT 1 + 2 * 3, (1 + 2) * 3, -5 + 2, 10 / 4, 7 % 4")
        self.assertEqual(res.rows, [(7, 9, -3, 2.5, 3)])

    def test_three_valued_null_truth_tables(self):
        cases = [
            ("SELECT NULL = NULL", None),
            ("SELECT NULL != NULL", None),
            ("SELECT NULL <> 1", None),
            ("SELECT NULL = 1", None),
            ("SELECT NULL < 5", None),
            ("SELECT NULL >= 5", None),
            ("SELECT NULL AND FALSE", False),
            ("SELECT FALSE AND NULL", False),
            ("SELECT NULL AND TRUE", None),
            ("SELECT TRUE AND NULL", None),
            ("SELECT NULL AND NULL", None),
            ("SELECT NULL OR TRUE", True),
            ("SELECT TRUE OR NULL", True),
            ("SELECT NULL OR FALSE", None),
            ("SELECT FALSE OR NULL", None),
            ("SELECT NULL OR NULL", None),
            ("SELECT NOT NULL", None),
            ("SELECT NOT TRUE", False),
            ("SELECT NOT FALSE", True),
            ("SELECT (NULL = NULL) IS NULL", True),
            ("SELECT (NULL = NULL) IS NOT NULL", False),
            ("SELECT (NULL AND FALSE) IS FALSE", True),
            ("SELECT (NULL OR TRUE) IS TRUE", True),
            ("SELECT (NULL AND TRUE) IS UNKNOWN", True),
            ("SELECT 1 IN (1, NULL)", True),
            ("SELECT 2 IN (1, NULL)", None),
            ("SELECT NULL IN (1, 2)", None),
            ("SELECT 1 NOT IN (1, NULL)", False),
            ("SELECT 2 NOT IN (1, NULL)", None),
            ("SELECT 2 NOT IN (1, 3)", True),
            ("SELECT NULL NOT IN (1, 3)", None),
            ("SELECT 5 BETWEEN NULL AND 10", None),
            ("SELECT 15 BETWEEN NULL AND 10", False),
            ("SELECT -1 BETWEEN 0 AND NULL", False),
            ("SELECT 5 BETWEEN 1 AND 5", True),
            ("SELECT 5 NOT BETWEEN 1 AND 4", True),
            ("SELECT 5 NOT BETWEEN NULL AND 4", True),
            ("SELECT NULL LIKE '%'", None),
            ("SELECT 'abc' LIKE NULL", None),
            ("SELECT 'abc' LIKE 'a_c'", True),
            ("SELECT 'abbbcc' LIKE 'a%c'", True),
            ("SELECT 'ab.c+d' LIKE 'ab.c+%'", True),
            ("SELECT 'abc' NOT LIKE 'x%'", True),
            ("SELECT NOT NULL AND FALSE", False),
            ("SELECT NOT (NULL OR TRUE)", False),
            ("SELECT TRUE OR FALSE AND FALSE", True),  # AND binds tighter than OR
        ]
        for sql, expected in cases:
            with self.subTest(sql=sql):
                self.assertIs(self.conn.execute(sql).rows[0][0], expected)

    def test_where_having_join_groupby_aggregates_order_limit(self):
        self.conn.execute("CREATE TABLE dept (id INT PRIMARY KEY, name TEXT)")
        self.conn.execute("CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept_id INT, salary FLOAT)")
        self.conn.execute("INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales'), (3, 'Empty')")
        self.conn.execute(
            "INSERT INTO emp VALUES "
            "(1, 'Alice', 1, 100.0), "
            "(2, 'Bob', 1, 200.0), "
            "(3, 'Carol', 1, NULL), "
            "(4, 'Dave', 2, NULL), "
            "(5, 'Eve', NULL, 50.0)"
        )

        # WHERE with 3VL
        self.assertEqual(self.conn.execute("SELECT id FROM emp WHERE salary = NULL").rows, [])
        self.assertEqual(self.conn.execute("SELECT id FROM emp WHERE NOT (salary = NULL)").rows, [])
        self.assertEqual(len(self.conn.execute("SELECT id FROM emp WHERE salary IS NULL OR salary > 150").rows), 3)
        self.assertEqual(
            self.conn.execute("SELECT id FROM emp WHERE dept_id NOT IN (1, NULL)").rows,
            [],
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM emp WHERE dept_id NOT IN (1, 99) ORDER BY id").rows,
            [(4,)],
        )
        self.assertEqual(
            self.conn.execute("SELECT id FROM emp WHERE salary BETWEEN 50 AND 100 ORDER BY id").rows,
            [(1,), (5,)],
        )
        self.assertEqual(
            self.conn.execute("SELECT name FROM emp WHERE name LIKE 'A___e'").rows,
            [("Alice",)],
        )

        # Aggregates with NULLs
        agg = self.conn.execute("SELECT COUNT(*), COUNT(salary), SUM(salary), AVG(salary), MIN(salary), MAX(salary) FROM emp")
        self.assertEqual(agg.rows, [(5, 3, 350.0, 350.0 / 3.0, 50.0, 200.0)])

        # Empty filtered aggregate (implicit group)
        empty_agg = self.conn.execute("SELECT COUNT(*), COUNT(salary), SUM(salary), AVG(salary), MIN(salary), MAX(salary) FROM emp WHERE id = 999")
        self.assertEqual(empty_agg.rows, [(0, 0, None, None, None, None)])

        # All-NULL group
        null_grp = self.conn.execute("SELECT COUNT(*), COUNT(salary), SUM(salary), AVG(salary), MIN(salary), MAX(salary) FROM emp WHERE dept_id = 2")
        self.assertEqual(null_grp.rows, [(1, 0, None, None, None, None)])

        # GROUP BY groups NULLs together
        gb = self.conn.execute("SELECT dept_id, COUNT(*) AS cnt FROM emp GROUP BY dept_id ORDER BY dept_id ASC NULLS LAST")
        self.assertEqual(gb.rows, [(1, 3), (2, 1), (None, 1)])

        # GROUP BY with 0 matching rows returns []
        self.assertEqual(self.conn.execute("SELECT dept_id, COUNT(*) FROM emp WHERE id = 999 GROUP BY dept_id").rows, [])

        # INNER JOIN
        ij = self.conn.execute(
            "SELECT e.name, d.name AS dname FROM emp e INNER JOIN dept d ON e.dept_id = d.id ORDER BY e.id"
        )
        self.assertEqual(ij.columns, ["name", "dname"])
        self.assertEqual(ij.rows, [("Alice", "Eng"), ("Bob", "Eng"), ("Carol", "Eng"), ("Dave", "Sales")])

        # LEFT JOIN + GROUP BY + HAVING + ORDER BY + alias
        lj = self.conn.execute(
            "SELECT d.name, COUNT(e.id) AS ecnt, SUM(e.salary) AS tot "
            "FROM dept d LEFT JOIN emp e ON d.id = e.dept_id "
            "GROUP BY d.id, d.name "
            "HAVING COUNT(e.id) >= 0 "
            "ORDER BY ecnt DESC, d.name ASC"
        )
        self.assertEqual(lj.rows, [("Eng", 3, 300.0), ("Sales", 1, None), ("Empty", 0, None)])

        # LEFT JOIN ON extra predicate keeps unmatched left rows
        lj2 = self.conn.execute(
            "SELECT d.name, e.name FROM dept d LEFT JOIN emp e ON d.id = e.dept_id AND e.salary > 150 ORDER BY d.id"
        )
        self.assertEqual(lj2.rows, [("Eng", "Bob"), ("Sales", None), ("Empty", None)])

        # DISTINCT treats NULLs as equal
        self.assertEqual(
            len(self.conn.execute("SELECT DISTINCT salary FROM emp").rows),
            4,  # 100, 200, 50, NULL
        )

        # LIMIT / OFFSET + ORDER BY non-projected column
        pg = self.conn.execute("SELECT name FROM emp ORDER BY id ASC LIMIT 2 OFFSET 1")
        self.assertEqual(pg.rows, [("Bob",), ("Carol",)])

        # UPDATE swap semantics (evaluate RHS against old row)
        self.conn.execute("CREATE TABLE pair (id INT PRIMARY KEY, a INT, b INT)")
        self.conn.execute("INSERT INTO pair VALUES (1, 10, 20)")
        self.conn.execute("UPDATE pair SET a = b, b = a WHERE id = 1")
        self.assertEqual(self.conn.execute("SELECT a, b FROM pair").rows, [(20, 10)])

        # UPDATE PK value
        self.conn.execute("UPDATE pair SET id = 99 WHERE id = 1")
        self.assertEqual(self.conn.execute("SELECT id, a, b FROM pair").rows, [(99, 20, 10)])
        self.assertEqual(self.conn.execute("SELECT id FROM pair WHERE id = 1").rows, [])

    def test_non_pk_table_crud_and_savepoint(self):
        self.conn.execute("CREATE TABLE logs (msg TEXT, lvl INT)")
        self.conn.execute("CREATE INDEX idx_lvl ON logs (lvl)")
        self.conn.execute("INSERT INTO logs VALUES ('a', 1), ('b', 2), ('c', 1)")
        self.conn.execute("BEGIN")
        self.conn.execute("UPDATE logs SET lvl = 3 WHERE msg = 'a'")
        self.conn.execute("SAVEPOINT sp1")
        self.conn.execute("DELETE FROM logs WHERE msg = 'b'")
        self.conn.execute("INSERT INTO logs VALUES ('d', 1)")
        self.assertEqual(len(self.conn.execute("SELECT msg FROM logs WHERE lvl = 1").rows), 2)
        self.conn.execute("ROLLBACK TO sp1")
        self.assertEqual(
            sorted(self.conn.execute("SELECT msg, lvl FROM logs").rows),
            [("a", 3), ("b", 2), ("c", 1)],
        )
        self.assertEqual(self.conn.execute("SELECT msg FROM logs WHERE lvl = 1").rows, [("c",)])
        self.conn.execute("COMMIT")
        self.assertEqual(
            sorted(self.conn.execute("SELECT msg, lvl FROM logs").rows),
            [("a", 3), ("b", 2), ("c", 1)],
        )


class TestMVCCAndSavepoints(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c1 = self.db.connect()
        self.c2 = self.db.connect()
        self.c1.execute("CREATE TABLE acct (id INT PRIMARY KEY, bal INT, tag TEXT)")
        self.c1.execute("CREATE INDEX idx_tag ON acct (tag)")
        self.c1.execute("INSERT INTO acct VALUES (1, 100, 'a'), (2, 200, 'b')")

    def tearDown(self):
        self.c1.close()
        self.c2.close()
        self.db.close()

    def test_snapshot_isolation_no_dirty_repeatable_no_phantom(self):
        self.c1.execute("BEGIN")
        self.assertEqual(self.c1.execute("SELECT id, bal FROM acct ORDER BY id").rows, [(1, 100), (2, 200)])

        self.c2.execute("BEGIN")
        self.c2.execute("UPDATE acct SET bal = 50, tag = 'z' WHERE id = 1")
        self.c2.execute("INSERT INTO acct VALUES (3, 300, 'a')")
        self.c2.execute("DELETE FROM acct WHERE id = 2")

        # No dirty read
        self.assertEqual(self.c1.execute("SELECT id, bal FROM acct ORDER BY id").rows, [(1, 100), (2, 200)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 'a'").rows, [(1,)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 'z'").rows, [])

        # Read-your-own-writes for c2
        self.assertEqual(
            self.c2.execute("SELECT id, bal FROM acct ORDER BY id").rows,
            [(1, 50), (3, 300)],
        )
        self.assertEqual(self.c2.execute("SELECT id FROM acct WHERE tag = 'z'").rows, [(1,)])
        self.assertEqual(self.c2.execute("SELECT id FROM acct WHERE tag = 'a'").rows, [(3,)])

        self.c2.execute("COMMIT")

        # Repeatable read & no phantom read for c1 even AFTER c2 commits
        self.assertEqual(self.c1.execute("SELECT id, bal FROM acct ORDER BY id").rows, [(1, 100), (2, 200)])
        self.assertEqual(self.c1.execute("SELECT COUNT(*) FROM acct").rows, [(2,)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 'a'").rows, [(1,)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 'z'").rows, [])
        self.c1.execute("COMMIT")

        # After c1 ends, fresh read sees c2's committed state
        self.assertEqual(self.c1.execute("SELECT id, bal FROM acct ORDER BY id").rows, [(1, 50), (3, 300)])

    def test_first_committer_wins_write_write_conflict(self):
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")

        # Both read snapshot
        self.c1.execute("SELECT bal FROM acct WHERE id = 1")
        self.c2.execute("SELECT bal FROM acct WHERE id = 1")

        # c1 updates and commits first
        self.c1.execute("UPDATE acct SET bal = 150 WHERE id = 1")
        self.c1.execute("COMMIT")

        # c2 updates same row -> must raise SerializationError and auto-rollback
        with self.assertRaises(SerializationError):
            self.c2.execute("UPDATE acct SET bal = 180 WHERE id = 1")
        # Subsequent ROLLBACK should be harmless after auto-abort
        self.c2.execute("ROLLBACK")
        self.assertEqual(self.c1.execute("SELECT bal FROM acct WHERE id = 1").rows, [(150,)])

    def test_first_committer_wins_concurrent_lock_wait(self):
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")
        self.c1.execute("UPDATE acct SET bal = 111 WHERE id = 1")

        t2_exc = []
        t2_started = threading.Event()

        def worker():
            t2_started.set()
            try:
                self.c2.execute("UPDATE acct SET bal = 222 WHERE id = 1")
                self.c2.execute("COMMIT")
            except Exception as e:
                t2_exc.append(e)

        th = threading.Thread(target=worker)
        th.start()
        t2_started.wait(1)
        time.sleep(0.05)
        self.c1.execute("COMMIT")
        th.join(2)
        self.assertFalse(th.is_alive())
        self.assertEqual(len(t2_exc), 1)
        self.assertIsInstance(t2_exc[0], SerializationError)
        self.assertEqual(self.c1.execute("SELECT bal FROM acct WHERE id = 1").rows, [(111,)])

    def test_nested_savepoints_and_shadowing_and_index_consistency(self):
        self.c1.execute("BEGIN")
        self.c1.execute("INSERT INTO acct VALUES (10, 1000, 's1')")
        self.c1.execute("SAVEPOINT sp1")
        self.c1.execute("UPDATE acct SET bal = 50, tag = 's2' WHERE id = 1")
        self.c1.execute("SAVEPOINT sp2")
        self.c1.execute("DELETE FROM acct WHERE id = 2")
        self.c1.execute("INSERT INTO acct VALUES (11, 2000, 's3')")
        # Shadowed savepoint sp2
        self.c1.execute("SAVEPOINT sp2")
        self.c1.execute("INSERT INTO acct VALUES (12, 3000, 's4')")

        self.c1.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE id = 12").rows, [])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE id = 11").rows, [(11,)])
        # Roll back to inner sp2 again (must still exist)
        self.c1.execute("INSERT INTO acct VALUES (13, 4000, 's4')")
        self.c1.execute("ROLLBACK TO sp2")
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 's4'").rows, [])

        # Release inner sp2 exposes outer sp2
        self.c1.execute("RELEASE SAVEPOINT sp2")
        self.c1.execute("ROLLBACK TO sp2")
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE id = 2").rows, [(2,)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 's3'").rows, [])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 's2'").rows, [(1,)])

        # Rollback to sp1 undoes sp2 update too
        self.c1.execute("ROLLBACK TO sp1")
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 's2'").rows, [])
        self.assertEqual(self.c1.execute("SELECT id, bal FROM acct WHERE id = 1").rows, [(1, 100)])
        self.assertEqual(self.c1.execute("SELECT id FROM acct WHERE tag = 's1'").rows, [(10,)])

        # Releasing sp1 keeps prior writes; outer COMMIT persists them
        self.c1.execute("RELEASE sp1")
        with self.assertRaises(DatabaseError):
            self.c1.execute("ROLLBACK TO sp1")
        self.c1.execute("COMMIT")
        self.assertEqual(self.c2.execute("SELECT id FROM acct WHERE tag = 's1'").rows, [(10,)])

        # Transactional DDL rollback
        self.c1.execute("BEGIN")
        self.c1.execute("CREATE TABLE tmp_t (id INT PRIMARY KEY)")
        self.c1.execute("INSERT INTO tmp_t VALUES (1)")
        self.c1.execute("ROLLBACK")
        with self.assertRaises(DatabaseError):
            self.c1.execute("SELECT * FROM tmp_t")


class TestRowLocksAndDeadlockDetection(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        c = self.db.connect()
        c.execute("CREATE TABLE rows_t (id INT PRIMARY KEY, val INT)")
        c.execute("INSERT INTO rows_t VALUES (1, 10), (2, 20), (3, 30)")
        c.close()

    def tearDown(self):
        self.db.close()

    def test_disjoint_rows_never_block(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT id, val FROM rows_t WHERE id = 1 FOR UPDATE")

        t0 = time.perf_counter()
        c2.execute("BEGIN")
        c2.execute("UPDATE rows_t SET val = 999 WHERE id = 2")
        c2.execute("COMMIT")
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 100.0)

        c1.execute("UPDATE rows_t SET val = 111 WHERE id = 1")
        c1.execute("COMMIT")
        self.assertEqual(
            c1.execute("SELECT id, val FROM rows_t ORDER BY id").rows,
            [(1, 111), (2, 999), (3, 30)],
        )
        c1.close()
        c2.close()

    def test_two_node_deadlock_detected_fast(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        barrier = threading.Barrier(2)
        results = {}

        def tx(name, conn, first_id, second_id):
            t_start = None
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE rows_t SET val = val + 1 WHERE id = {first_id}")
                barrier.wait(timeout=2)
                t_start = time.perf_counter()
                conn.execute(f"UPDATE rows_t SET val = val + 1 WHERE id = {second_id}")
                conn.execute("COMMIT")
                results[name] = ("COMMIT", (time.perf_counter() - t_start) * 1000.0)
            except DeadlockError:
                results[name] = ("DEADLOCK", (time.perf_counter() - t_start) * 1000.0)
            except Exception as e:
                results[name] = (f"ERR:{type(e).__name__}:{e}", 0.0)

        t1 = threading.Thread(target=tx, args=("t1", c1, 1, 2))
        t2 = threading.Thread(target=tx, args=("t2", c2, 2, 1))
        t1.start()
        t2.start()
        t1.join(3)
        t2.join(3)
        self.assertFalse(t1.is_alive() or t2.is_alive(), "Deadlock hung!")

        outcomes = sorted(v[0] for v in results.values())
        self.assertEqual(outcomes, ["COMMIT", "DEADLOCK"], f"Unexpected outcomes: {results}")
        for name, (outcome, ms) in results.items():
            if outcome == "DEADLOCK":
                self.assertLess(ms, 300.0, f"Deadlock detection too slow: {ms:.2f}ms")
        c1.close()
        c2.close()

    def test_three_node_deadlock_detected_fast(self):
        c1, c2, c3 = self.db.connect(), self.db.connect(), self.db.connect()
        barrier = threading.Barrier(3)
        results = {}
        ready_wait = [threading.Event(), threading.Event(), threading.Event()]

        def tx(idx, conn, hold_id, wait_id):
            t_dead = None
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE rows_t SET val = val + 1 WHERE id = {hold_id}")
                barrier.wait(timeout=2)
                if idx > 0:
                    ready_wait[idx - 1].wait(timeout=2)
                ready_wait[idx].set()
                t_dead = time.perf_counter()
                conn.execute(f"UPDATE rows_t SET val = val + 1 WHERE id = {wait_id}")
                conn.execute("COMMIT")
                results[idx] = ("COMMIT", (time.perf_counter() - t_dead) * 1000.0)
            except DeadlockError:
                results[idx] = ("DEADLOCK", (time.perf_counter() - t_dead) * 1000.0)
            except Exception as e:
                results[idx] = (f"ERR:{type(e).__name__}:{e}", 0.0)

        threads = [
            threading.Thread(target=tx, args=(0, c1, 1, 2)),
            threading.Thread(target=tx, args=(1, c2, 2, 3)),
            threading.Thread(target=tx, args=(2, c3, 3, 1)),
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join(3)
        self.assertTrue(all(not th.is_alive() for th in threads), "3-node deadlock hung!")

        # 3-node deadlock with UPDATE: WFG aborts 1 victim (<300ms), 1 commits,
        # and the 3rd gets SerializationError (first-committer-wins on the row committed by the 2nd)
        outcomes = [results[i][0] for i in range(3)]
        self.assertEqual(outcomes.count("DEADLOCK"), 1, f"Expected 1 victim, got {results}")
        self.assertEqual(outcomes.count("COMMIT"), 1, f"Expected 1 commit, got {results}")
        for idx, (outcome, ms) in results.items():
            if outcome == "DEADLOCK":
                self.assertLess(ms, 300.0, f"3-node deadlock detection too slow: {ms:.2f}ms")
            elif outcome != "COMMIT":
                self.assertIn("SerializationError", outcome, f"Unexpected non-SI outcome: {results}")
        c1.close()
        c2.close()
        c3.close()

    def test_three_node_deadlock_for_update_two_commit(self):
        # 3-node deadlock using SELECT ... FOR UPDATE (no write conflict on unblocked survivors!)
        c1, c2, c3 = self.db.connect(), self.db.connect(), self.db.connect()
        barrier = threading.Barrier(3)
        results = {}
        ready_wait = [threading.Event(), threading.Event(), threading.Event()]

        def tx(idx, conn, hold_id, wait_id):
            t_dead = None
            try:
                conn.execute("BEGIN")
                conn.execute(f"SELECT id, val FROM rows_t WHERE id = {hold_id} FOR UPDATE")
                barrier.wait(timeout=2)
                if idx > 0:
                    ready_wait[idx - 1].wait(timeout=2)
                ready_wait[idx].set()
                t_dead = time.perf_counter()
                conn.execute(f"SELECT id, val FROM rows_t WHERE id = {wait_id} FOR UPDATE")
                conn.execute("COMMIT")
                results[idx] = ("COMMIT", (time.perf_counter() - t_dead) * 1000.0)
            except DeadlockError:
                results[idx] = ("DEADLOCK", (time.perf_counter() - t_dead) * 1000.0)
            except Exception as e:
                results[idx] = (f"ERR:{type(e).__name__}:{e}", 0.0)

        threads = [
            threading.Thread(target=tx, args=(0, c1, 1, 2)),
            threading.Thread(target=tx, args=(1, c2, 2, 3)),
            threading.Thread(target=tx, args=(2, c3, 3, 1)),
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join(3)
        self.assertTrue(all(not th.is_alive() for th in threads), "3-node FOR UPDATE deadlock hung!")
        outcomes = [results[i][0] for i in range(3)]
        self.assertEqual(outcomes.count("DEADLOCK"), 1, f"Expected 1 victim, got {results}")
        self.assertEqual(outcomes.count("COMMIT"), 2, f"Expected 2 commits, got {results}")
        for idx, (outcome, ms) in results.items():
            if outcome == "DEADLOCK":
                self.assertLess(ms, 300.0, f"3-node deadlock detection too slow: {ms:.2f}ms")
        c1.close()
        c2.close()
        c3.close()

    def test_autocommit_concurrent_increments_no_lost_update(self):
        c = self.db.connect()
        c.execute("UPDATE rows_t SET val = 0 WHERE id = 1")
        c.close()

        def bump():
            conn = self.db.connect()
            for _ in range(20):
                conn.execute("UPDATE rows_t SET val = val + 1 WHERE id = 1")
            conn.close()

        threads = [threading.Thread(target=bump) for _ in range(6)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(10)

        c = self.db.connect()
        self.assertEqual(c.execute("SELECT val FROM rows_t WHERE id = 1").rows, [(120,)])
        c.close()


class TestSerializableSSI(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        c = self.db.connect()
        c.execute("CREATE TABLE doctors (id INT PRIMARY KEY, dept TEXT, on_call INT)")
        c.execute("INSERT INTO doctors VALUES (1, 'ER', 1), (2, 'ER', 1), (3, 'ICU', 1), (4, 'ICU', 1)")
        c.execute("CREATE TABLE bookings (id INT PRIMARY KEY, room INT, day TEXT)")
        c.execute("CREATE TABLE acc (id INT PRIMARY KEY, owner TEXT, bal INT)")
        c.execute("INSERT INTO acc VALUES (1, 'Alice', 100), (2, 'Alice', 100)")
        c.close()

    def tearDown(self):
        self.db.close()

    def test_doctor_on_call_write_skew_interleaved(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(2,)])

        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")

        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")

        remaining = c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows[0][0]
        self.assertGreaterEqual(remaining, 1)
        c1.close()
        c2.close()

    def test_doctor_on_call_write_skew_sequential_commit(self):
        # T1 commits BEFORE T2 issues its UPDATE!
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1")
        c2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1")

        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c1.execute("COMMIT")

        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")

        remaining = c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows[0][0]
        self.assertEqual(remaining, 1)
        c1.close()
        c2.close()

    def test_dual_account_withdrawal_write_skew(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(c1.execute("SELECT SUM(bal) FROM acc WHERE owner = 'Alice'").rows, [(200,)])
        self.assertEqual(c2.execute("SELECT SUM(bal) FROM acc WHERE owner = 'Alice'").rows, [(200,)])

        c1.execute("UPDATE acc SET bal = bal - 150 WHERE id = 1")
        c2.execute("UPDATE acc SET bal = bal - 150 WHERE id = 2")

        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")

        total = c1.execute("SELECT SUM(bal) FROM acc WHERE owner = 'Alice'").rows[0][0]
        self.assertEqual(total, 50)
        c1.close()
        c2.close()

    def test_phantom_insert_write_skew(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(c1.execute("SELECT COUNT(*) FROM bookings WHERE room = 101 AND day = 'Mon'").rows, [(0,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM bookings WHERE room = 101 AND day = 'Mon'").rows, [(0,)])

        c1.execute("INSERT INTO bookings VALUES (1, 101, 'Mon')")
        c2.execute("INSERT INTO bookings VALUES (2, 101, 'Mon')")

        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")

        cnt = c1.execute("SELECT COUNT(*) FROM bookings WHERE room = 101 AND day = 'Mon'").rows[0][0]
        self.assertEqual(cnt, 1)
        c1.close()
        c2.close()

    def test_disjoint_serializable_transactions_both_commit(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ICU' AND on_call = 1").rows, [(2,)])

        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 3")

        c1.execute("COMMIT")
        c2.execute("COMMIT")

        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        c1.close()
        c2.close()

    def test_read_only_anomaly_3tx_prevented(self):
        # Fekete 2004 classic 3-tx read-only anomaly (both commit orders!)
        # T2 reads k=1, writes k=1 (commits); T1 reads k=1, writes k=2; T3 (RO) sees k=1=1, k=2=0.
        # Note: T2 does NOT read k=2, so T1 vs T2 alone is serializable (T1 -> T2);
        # only adding T3 creates the cycle T3 --rw--> T1 --rw--> T2 --wr--> T3!
        c = self.db.connect()
        c.execute("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
        c.execute("INSERT INTO kv VALUES (1, 0), (2, 0)")
        c.close()

        # Order A: T3 reads k=2 BEFORE T1 commits -> T1 aborts as pivot (T3 -> T1 -> T2)
        t1, t2, t3 = self.db.connect(), self.db.connect(), self.db.connect()
        t1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("SELECT v FROM kv WHERE k = 1")
        t2.execute("UPDATE kv SET v = 1 WHERE k = 1")
        t2.execute("COMMIT")

        t3.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t1.execute("SELECT v FROM kv WHERE k = 1")
        t1.execute("UPDATE kv SET v = 1 WHERE k = 2")
        self.assertEqual(t3.execute("SELECT v FROM kv WHERE k = 1").rows, [(1,)])
        self.assertEqual(t3.execute("SELECT v FROM kv WHERE k = 2").rows, [(0,)])
        with self.assertRaises(SerializationError):
            t1.execute("COMMIT")
        t3.execute("COMMIT")
        t1.close()
        t2.close()
        t3.close()

        # Reset kv
        c = self.db.connect()
        c.execute("UPDATE kv SET v = 0")
        c.close()

        # Order B: T1 commits BEFORE T3 reads k=2 -> T1 commits, T3 aborts (Rule 2: T3 -> T1 -> T2)
        t1, t2, t3 = self.db.connect(), self.db.connect(), self.db.connect()
        t1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("SELECT v FROM kv WHERE k = 1")
        t2.execute("UPDATE kv SET v = 1 WHERE k = 1")
        t2.execute("COMMIT")

        t3.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t1.execute("SELECT v FROM kv WHERE k = 1")
        t1.execute("UPDATE kv SET v = 1 WHERE k = 2")
        t1.execute("COMMIT")
        self.assertEqual(t3.execute("SELECT v FROM kv WHERE k = 1").rows, [(1,)])
        self.assertEqual(t3.execute("SELECT v FROM kv WHERE k = 2").rows, [(0,)])
        with self.assertRaises(SerializationError):
            t3.execute("COMMIT")
        t1.close()
        t2.close()
        t3.close()

    def test_extra_edge_cases_constraints_and_btree_deletes(self):
        c = self.db.connect()
        c.execute("CREATE TABLE comp (a INT, b INT, val TEXT, PRIMARY KEY (a, b))")
        c.execute("CREATE INDEX idx_val ON comp (val)")
        c.execute("INSERT INTO comp VALUES (1, 1, 'k1'), (1, 2, 'k2'), (2, 1, 'k1')")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO comp VALUES (1, 1, 'dup')")
        self.assertEqual(c.execute("SELECT val FROM comp WHERE a = 1 AND b = 2").rows, [("k2",)])

        # Transaction error handling edges
        with self.assertRaises(DatabaseError):
            c.execute("COMMIT")
        with self.assertRaises(DatabaseError):
            c.execute("ROLLBACK")
        with self.assertRaises(DatabaseError):
            c.execute("SAVEPOINT s1")
        c.execute("BEGIN")
        with self.assertRaises(DatabaseError):
            c.execute("BEGIN")
        c.execute("ROLLBACK")

        # B+Tree heavy split + delete of distinct keys (exercises internal node splits & empty leaf unlink)
        c.execute("CREATE TABLE big (id INT PRIMARY KEY, k INT)")
        c.execute("CREATE INDEX idx_k ON big (k)")
        c.execute("BEGIN")
        vals = ", ".join(f"({i}, {i})" for i in range(300))
        c.execute(f"INSERT INTO big VALUES {vals}")
        c.execute("COMMIT")
        self.assertEqual(len(c.execute("SELECT id FROM big WHERE k >= 100 AND k < 150").rows), 50)
        # Rollback 250 distinct keys so leaves empty and collapse cleanly
        c.execute("BEGIN")
        vals2 = ", ".join(f"({i}, {i})" for i in range(1000, 1250))
        c.execute(f"INSERT INTO big VALUES {vals2}")
        self.assertEqual(len(c.execute("SELECT id FROM big WHERE k >= 1000").rows), 250)
        c.execute("ROLLBACK")
        self.assertEqual(c.execute("SELECT id FROM big WHERE k >= 1000").rows, [])
        self.assertEqual(len(c.execute("SELECT id FROM big WHERE k >= 0").rows), 300)
        # Double-quoted reserved keyword identifier works
        c.execute('CREATE TABLE qt ("order" INT PRIMARY KEY, "select" TEXT)')
        c.execute('INSERT INTO qt VALUES (1, \'ok\')')
        self.assertEqual(c.execute('SELECT "order", "select" FROM qt ORDER BY "order"').rows, [(1, "ok")])
        c.close()

    def test_mixed_si_and_serializable_write_skew_and_stress(self):
        # Also verify two disjoint threads + overlapping write-skew threads under concurrency
        c1, c2 = self.db.connect(), self.db.connect()
        barrier = threading.Barrier(2)
        outcomes = []
        lock = threading.Lock()

        def worker(conn, upd_id):
            try:
                conn.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                conn.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1")
                barrier.wait(timeout=2)
                conn.execute(f"UPDATE doctors SET on_call = 0 WHERE id = {upd_id}")
                barrier.wait(timeout=2)
                conn.execute("COMMIT")
                with lock:
                    outcomes.append("COMMIT")
            except SerializationError:
                with lock:
                    outcomes.append("ABORT")

        t1 = threading.Thread(target=worker, args=(c1, 1))
        t2 = threading.Thread(target=worker, args=(c2, 2))
        t1.start()
        t2.start()
        t1.join(3)
        t2.join(3)
        self.assertEqual(sorted(outcomes), ["ABORT", "COMMIT"], f"Got {outcomes}")
        remaining = c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows[0][0]
        self.assertEqual(remaining, 1)
        c1.close()
        c2.close()


class TestSecondaryIndexSLAAndWAL(unittest.TestCase):
    def test_index_sla_15000_rows_200_lookups(self):
        db = Database()
        conn = db.connect()
        conn.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        conn.execute("BEGIN")
        # Batch insert 15,000 rows across 300 categories (50 rows per category)
        batch_size = 500
        for start in range(0, 15000, batch_size):
            vals = ", ".join(
                f"({i}, 'cat_{i % 300}', {i * 2})"
                for i in range(start, start + batch_size)
            )
            conn.execute(f"INSERT INTO items VALUES {vals}")
        conn.execute("COMMIT")

        conn.execute("CREATE INDEX idx_cat ON items (category)")

        t0 = time.perf_counter()
        total_rows = 0
        for q in range(200):
            res = conn.execute(f"SELECT id, val FROM items WHERE category = 'cat_{q % 300}'")
            total_rows += len(res.rows)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertEqual(total_rows, 200 * 50)
        self.assertLess(elapsed_ms, 150.0, f"Index SLA missed: {elapsed_ms:.2f}ms >= 150ms")
        print(f"\n[BENCH] 200 indexed equality queries on 15,000 rows: {elapsed_ms:.2f} ms")

        # Range query via B+Tree index
        conn.execute("CREATE INDEX idx_val ON items (val)")
        rng = conn.execute("SELECT id FROM items WHERE val BETWEEN 100 AND 110 ORDER BY id")
        self.assertEqual(rng.rows, [(50,), (51,), (52,), (53,), (54,), (55,)])

        # Consistency across INSERT / UPDATE / DELETE / ROLLBACK
        conn.execute("BEGIN")
        conn.execute("INSERT INTO items VALUES (20000, 'cat_0', 40000)")
        conn.execute("UPDATE items SET category = 'cat_1' WHERE id = 0")
        conn.execute("DELETE FROM items WHERE id = 300")
        self.assertEqual(len(conn.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 49)
        self.assertEqual(len(conn.execute("SELECT id FROM items WHERE category = 'cat_1'").rows), 51)
        conn.execute("ROLLBACK")
        self.assertEqual(len(conn.execute("SELECT id FROM items WHERE category = 'cat_0'").rows), 50)
        self.assertEqual(len(conn.execute("SELECT id FROM items WHERE category = 'cat_1'").rows), 50)

        conn.close()
        db.close()

    def test_wal_recovery_and_truncation_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            wal_path = os.path.join(tmp, "test.wal")
            db = Database(wal_path=wal_path)
            c = db.connect()
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score FLOAT)")
            c.execute("CREATE INDEX idx_name ON t (name)")
            c.execute("INSERT INTO t VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.0), (3, 'Carol', NULL)")
            c.execute("BEGIN")
            c.execute("UPDATE t SET score = 99.5 WHERE id = 1")
            c.execute("DELETE FROM t WHERE id = 2")
            c.execute("INSERT INTO t VALUES (4, 'Dave', 42.0)")
            c.execute("COMMIT")

            # Rolled-back transaction must never reappear
            c.execute("BEGIN")
            c.execute("INSERT INTO t VALUES (5, 'RolledBack', 0.0)")
            c.execute("UPDATE t SET score = -1.0 WHERE id = 3")
            c.execute("ROLLBACK")

            # Savepoint partial rollback committed
            c.execute("BEGIN")
            c.execute("INSERT INTO t VALUES (6, 'Kept', 6.0)")
            c.execute("SAVEPOINT sp")
            c.execute("INSERT INTO t VALUES (7, 'Undone', 7.0)")
            c.execute("ROLLBACK TO sp")
            c.execute("COMMIT")

            # Uncommitted transaction left open on close
            c2 = db.connect()
            c2.execute("BEGIN")
            c2.execute("INSERT INTO t VALUES (8, 'Uncommitted', 8.0)")
            c.close()
            db.close()

            # Simulate crash: append an uncommitted frame AND a half-truncated garbage frame
            with open(wal_path, "ab") as f:
                uncomm_payload = b'{"t":"INS","tx":999,"table":"t","rid":99,"row":[99,"CrashGhost",1.0]}'
                crc = zlib.crc32(uncomm_payload) & 0xFFFFFFFF
                f.write(struct.pack(">II", len(uncomm_payload), crc) + uncomm_payload)
                f.write(b"\x00\x00\x00\x20\xde\xad\xbe\xefpartial")

            # Reopen and verify exact recovery & rebuilt secondary index
            db2 = Database(wal_path=wal_path)
            r = db2.connect()
            self.assertEqual(
                r.execute("SELECT id, name, score FROM t ORDER BY id").rows,
                [(1, "Alice", 99.5), (3, "Carol", None), (4, "Dave", 42.0), (6, "Kept", 6.0)],
            )
            self.assertEqual(r.execute("SELECT id FROM t WHERE name = 'Kept'").rows, [(6,)])
            self.assertEqual(r.execute("SELECT id FROM t WHERE name = 'Bob'").rows, [])
            self.assertEqual(r.execute("SELECT id FROM t WHERE name = 'CrashGhost'").rows, [])

            # Append new committed row after truncation repair
            r.execute("INSERT INTO t VALUES (10, 'AfterCrash', 100.0)")
            r.close()
            db2.close()

            db3 = Database(wal_path=wal_path)
            r3 = db3.connect()
            self.assertEqual(r3.execute("SELECT id, name FROM t WHERE id = 10").rows, [(10, "AfterCrash")])
            self.assertEqual(r3.execute("SELECT id FROM t WHERE name = 'AfterCrash'").rows, [(10,)])
            r3.close()
            db3.close()


if __name__ == "__main__":
    unittest.main()
