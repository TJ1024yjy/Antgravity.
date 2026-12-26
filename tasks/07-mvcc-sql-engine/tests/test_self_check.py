import os
import tempfile
import threading
import time
import unittest

from mvccdb.engine import Database, QueryResult
from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB


class TestSqlAndNullLogic(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c = self.db.connect()
        self.c.execute(
            "CREATE TABLE emp (id INTEGER PRIMARY KEY, name VARCHAR(32) NOT NULL, "
            "dept TEXT, salary FLOAT, bonus INT);"
        )
        self.c.execute(
            "INSERT INTO emp (id, name, dept, salary, bonus) VALUES "
            "(1, 'Alice', 'eng', 100.0, 10), "
            "(2, 'Bob', 'eng', 80.5, NULL), "
            "(3, 'Carol', 'ops', NULL, 5), "
            "(4, 'Dave', NULL, 50, NULL);"
        )

    def tearDown(self):
        self.db.close()

    def rows(self, sql):
        return self.c.execute(sql).rows

    def test_types_and_defaults_and_constraints(self):
        self.c.execute("INSERT INTO emp (id, name) VALUES (5, 'Eve')")
        self.assertEqual(
            self.rows("SELECT id, dept, salary, bonus FROM emp WHERE id = 5"),
            [(5, None, None, None)],
        )
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO emp (id, name) VALUES (5, 'Dup')")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO emp (id, name) VALUES (6, NULL)")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO emp VALUES (7)")
        with self.assertRaises(SyntaxErrorDB):
            self.c.execute("SELECT FROM WHERE")
        # Multi-row single statement is atomic in autocommit on failure.
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO emp (id, name) VALUES (8, 'Ok'), (1, 'Conflict')")
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id = 8"), [])
        self.assertIsInstance(self.c.execute("SELECT * FROM emp"), QueryResult)

    def test_three_valued_logic(self):
        # NULL comparisons are UNKNOWN -> filtered out.
        self.assertEqual(self.rows("SELECT id FROM emp WHERE bonus = NULL"), [])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE NULL = NULL"), [])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE bonus != 10"), [(3,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE NOT (bonus != 10)"), [(1,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE bonus IS NULL"), [(2,), (4,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE bonus IS NOT NULL"), [(1,), (3,)])

        # Truth table with NULL
        self.assertEqual(self.rows("SELECT id FROM emp WHERE (bonus = NULL) OR id = 1"), [(1,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE (bonus = NULL) AND 1 = 2"), [])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE NOT (bonus = NULL)"), [])
        # NULL OR TRUE -> TRUE ; FALSE AND NULL -> FALSE
        self.assertEqual(self.rows("SELECT id FROM emp WHERE (bonus = NULL) OR TRUE"), [(1,), (2,), (3,), (4,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE (bonus = NULL) AND FALSE"), [])

        # IN / NOT IN with NULL in list
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id IN (1, 3, NULL) ORDER BY id"), [(1,), (3,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id IN (2, NULL)"), [(2,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id NOT IN (1, NULL)"), [])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id NOT IN (1, 3)"), [(2,), (4,)])

        # BETWEEN, LIKE, arithmetic
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id BETWEEN 2 AND 3"), [(2,), (3,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE id NOT BETWEEN 2 AND 3 ORDER BY id"), [(1,), (4,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE name LIKE 'A%'"), [(1,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE name LIKE '_o%' ORDER BY id"), [(2,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE name NOT LIKE '%e%'"), [(2,), (3,)])
        self.assertEqual(self.rows("SELECT id FROM emp WHERE salary / 2 + 10 = 60"), [(1,)])

    def test_aggregates_group_having_distinct_order_limit(self):
        r = self.c.execute(
            "SELECT dept, COUNT(*) AS cnt, COUNT(bonus) AS cb, SUM(bonus) AS s, "
            "AVG(salary) AS av, MIN(bonus) AS mn, MAX(bonus) AS mx FROM emp "
            "GROUP BY dept ORDER BY dept"
        )
        # NULL group sorts last by default
        self.assertEqual(len(r.rows), 3)
        eng = [row for row in r.rows if row[0] == "eng"][0]
        self.assertEqual(eng[:4], ("eng", 2, 1, 10))
        self.assertAlmostEqual(eng[4], 90.25)
        null_grp = [row for row in r.rows if row[0] is None][0]
        self.assertEqual(null_grp[1:], (1, 0, None, 50.0, None, None))

        # All-NULL aggregate group returns COUNT=0 and None for others.
        allnull = self.c.execute(
            "SELECT COUNT(bonus), SUM(bonus), AVG(bonus), MIN(bonus), MAX(bonus) "
            "FROM emp WHERE id = 2"
        ).rows
        self.assertEqual(allnull, [(0, None, None, None, None)])

        # Empty table aggregate without GROUP BY -> single row; with GROUP BY -> zero rows.
        self.assertEqual(self.rows("SELECT COUNT(*), SUM(id) FROM emp WHERE id > 100"), [(0, None)])
        self.assertEqual(self.rows("SELECT dept, COUNT(*) FROM emp WHERE id > 100 GROUP BY dept"), [])

        # HAVING
        self.assertEqual(
            self.rows("SELECT dept FROM emp GROUP BY dept HAVING COUNT(*) >= 1 AND dept IS NOT NULL ORDER BY dept DESC"),
            [("ops",), ("eng",)],
        )

        # DISTINCT, LIMIT/OFFSET, ORDER BY positional & alias
        self.assertEqual(
            self.rows("SELECT DISTINCT dept FROM emp ORDER BY 1 ASC"),
            [("eng",), ("ops",), (None,)],
        )
        self.assertEqual(
            self.rows("SELECT DISTINCT dept FROM emp ORDER BY 1 ASC LIMIT 2 OFFSET 1"),
            [("ops",), (None,)],
        )
        self.assertEqual(
            self.rows("SELECT id AS k FROM emp ORDER BY k DESC LIMIT 2, 1"),
            [(2,)],
        )

    def test_joins(self):
        self.c.execute("CREATE TABLE dept_info (dname TEXT PRIMARY KEY, floor INT)")
        self.c.execute("INSERT INTO dept_info VALUES ('eng', 1), ('hr', 2)")
        rows = self.c.execute(
            "SELECT e.name, d.floor FROM emp AS e INNER JOIN dept_info d ON e.dept = d.dname "
            "ORDER BY e.id"
        ).rows
        self.assertEqual(rows, [("Alice", 1), ("Bob", 1)])

        left = self.c.execute(
            "SELECT e.id, d.floor FROM emp e LEFT JOIN dept_info d ON e.dept = d.dname ORDER BY e.id"
        ).rows
        self.assertEqual(left, [(1, 1), (2, 1), (3, None), (4, None)])

        cross = self.c.execute("SELECT COUNT(*) FROM emp CROSS JOIN dept_info").rows
        self.assertEqual(cross, [(8,)])


class TestMvccAndSavepoints(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c1 = self.db.connect()
        self.c2 = self.db.connect()
        self.c1.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        self.c1.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")

    def tearDown(self):
        self.db.close()

    def test_snapshot_isolation_and_read_own_writes(self):
        self.c1.execute("BEGIN TRANSACTION")
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 1").rows, [("a",)])

        # T2 uncommitted writes are invisible (no dirty read)
        self.c2.execute("BEGIN")
        self.c2.execute("INSERT INTO t VALUES (20, 'uncommitted')")
        self.c2.execute("UPDATE t SET v = 'dirty' WHERE id = 1")
        self.assertEqual(self.c1.execute("SELECT COUNT(*) FROM t").rows, [(4,)])
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 1").rows, [("a",)])
        self.c2.execute("COMMIT")

        # T1 snapshot still isolated after T2 commits insert/update/delete (no phantoms)
        self.c2.execute("DELETE FROM t WHERE id = 4")
        # PK index lookup inside snapshot still finds row 4 before T2's delete!
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 4").rows, [("d",)])
        self.assertEqual(
            self.c1.execute("SELECT id, v FROM t ORDER BY id").rows,
            [(1, "a"), (2, "b"), (3, "c"), (4, "d")],
        )

        # Read your own writes (touch rows 2 and 3 which T2 did not modify)
        self.c1.execute("INSERT INTO t VALUES (10, 'mine')")
        self.c1.execute("UPDATE t SET v = 'self-b' WHERE id = 2")
        self.c1.execute("DELETE FROM t WHERE id = 3")
        self.assertEqual(
            self.c1.execute("SELECT id, v FROM t ORDER BY id").rows,
            [(1, "a"), (2, "self-b"), (4, "d"), (10, "mine")],
        )
        self.c1.execute("COMMIT")
        self.assertEqual(
            self.c2.execute("SELECT id, v FROM t ORDER BY id").rows,
            [(1, "dirty"), (2, "self-b"), (10, "mine"), (20, "uncommitted")],
        )

    def test_first_committer_wins_and_auto_rollback(self):
        # Case 1: T2 blocks on T1's row lock; after T1 commits, T2 fails FCW and auto-aborts.
        self.c1.execute("BEGIN")
        self.c2.execute("BEGIN")
        self.c1.execute("UPDATE t SET v = 't1' WHERE id = 1")
        self.c1.execute("INSERT INTO t VALUES (10, 't1-extra')")
        c2_err = []

        def t2_update():
            try:
                self.c2.execute("UPDATE t SET v = 't2' WHERE id = 1")
            except Exception as e:
                c2_err.append(e)

        t = threading.Thread(target=t2_update)
        t.start()
        time.sleep(0.05)
        self.c1.execute("COMMIT")
        t.join(timeout=2.0)
        self.assertFalse(t.is_alive())
        self.assertTrue(c2_err and isinstance(c2_err[0], SerializationError), f"Expected FCW error, got {c2_err}")
        # T2's transaction was automatically rolled back; c2 is back in clean autocommit mode.
        self.c2.execute("INSERT INTO t VALUES (11, 'after-auto-abort')")
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 1").rows, [("t1",)])
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 10").rows, [("t1-extra",)])

        # Case 2: T2 has older snapshot; T1 updates & commits row 2 first, then T2 tries update.
        a = self.db.connect()
        b = self.db.connect()
        a.execute("BEGIN")
        b.execute("BEGIN")
        a.execute("UPDATE t SET v = 'still-a' WHERE id = 2")
        a.execute("COMMIT")
        with self.assertRaises(SerializationError):
            b.execute("UPDATE t SET v = 'still-b' WHERE id = 2")
        # B auto-rolled back: autocommit works right away
        b.execute("DELETE FROM t WHERE id = 11")
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 2").rows, [("still-a",)])

        # Delete vs update conflict at commit/statement
        d1 = self.db.connect()
        d2 = self.db.connect()
        d1.execute("BEGIN")
        d2.execute("BEGIN")
        d1.execute("DELETE FROM t WHERE id = 2")
        d1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            d2.execute("DELETE FROM t WHERE id = 2")

    def test_savepoint_nested_exact_rollback(self):
        self.c1.execute("BEGIN")
        self.c1.execute("INSERT INTO t VALUES (10, 'before-sp1')")
        self.c1.execute("SAVEPOINT sp1")
        self.c1.execute("INSERT INTO t VALUES (11, 'after-sp1')")
        self.c1.execute("UPDATE t SET v = 'mod1' WHERE id = 1")
        self.c1.execute("SAVEPOINT sp2")
        self.c1.execute("DELETE FROM t WHERE id = 2")
        self.c1.execute("INSERT INTO t VALUES (12, 'after-sp2')")
        self.c1.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(self.c1.execute("SELECT id FROM t WHERE id = 12").rows, [])
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 2").rows, [("b",)])
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 1").rows, [("mod1",)])

        # sp1 still usable, rolling back to sp1 discards mod1 and id=11 and inner sp2
        self.c1.execute("ROLLBACK TO sp1")
        self.assertEqual(self.c1.execute("SELECT v FROM t WHERE id = 1").rows, [("a",)])
        self.assertEqual(self.c1.execute("SELECT id FROM t WHERE id = 11").rows, [])
        with self.assertRaises(DatabaseError):
            self.c1.execute("ROLLBACK TO sp2")
        self.c1.execute("RELEASE SAVEPOINT sp1")
        self.c1.execute("COMMIT")
        self.assertEqual(
            self.c2.execute("SELECT id FROM t ORDER BY id").rows,
            [(1,), (2,), (3,), (4,), (10,)],
        )


class TestRowLocksAndDeadlocks(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        c = self.db.connect()
        c.execute("CREATE TABLE r (id INT PRIMARY KEY, v INT)")
        c.execute("INSERT INTO r VALUES (1, 0), (2, 0), (3, 0)")

    def tearDown(self):
        self.db.close()

    def test_disjoint_rows_not_blocked(self):
        c1 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT * FROM r WHERE id = 1 FOR UPDATE")

        done = threading.Event()
        err = []

        def worker():
            try:
                c2 = self.db.connect()
                c2.execute("UPDATE r SET v = 42 WHERE id = 2")
                # Explicit transaction commit too
                c2.execute("BEGIN")
                c2.execute("UPDATE r SET v = 99 WHERE id = 3")
                c2.execute("COMMIT")
            except Exception as e:  # pragma: no cover
                err.append(e)
            finally:
                done.set()

        t = threading.Thread(target=worker)
        t.start()
        ok = done.wait(timeout=0.3)
        self.assertTrue(ok, "T2 touching disjoint rows was blocked by T1's row lock")
        self.assertEqual(err, [])
        c1.execute("ROLLBACK")

        # Autocommit FOR UPDATE must not leak row locks
        self.c1 = self.db.connect()
        self.c1.execute("SELECT * FROM r WHERE id = 1 FOR UPDATE")
        self.c1.execute("UPDATE r SET v = 7 WHERE id = 1")

    def _run_cycle(self, n):
        holders = [self.db.connect() for _ in range(n)]
        for i in range(n):
            holders[i].execute("BEGIN")
            holders[i].execute(f"UPDATE r SET v = 1 WHERE id = {i + 1}")

        barrier = threading.Barrier(n + 1)
        outcomes = [None] * n
        victim_times = []

        def worker(i):
            c = holders[i]
            next_row = (i + 1) % n + 1
            barrier.wait()
            t0 = time.perf_counter()
            try:
                c.execute(f"UPDATE r SET v = 2 WHERE id = {next_row}")
                # Commit inside the worker immediately to release row locks like a real client.
                c.execute("COMMIT")
                outcomes[i] = ("survived", time.perf_counter())
            except DeadlockError:
                outcomes[i] = ("deadlock", time.perf_counter())
                victim_times.append(time.perf_counter() - t0)
            except SerializationError:
                # Unblocked survivor may later hit a normal FCW conflict on a row
                # committed by another survivor; that is clean SI abort, not deadlock.
                outcomes[i] = ("serialization", time.perf_counter())
            except Exception as e:  # pragma: no cover
                outcomes[i] = ("other_error", e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
        for t in threads:
            t.start()
        barrier.wait()
        for t in threads:
            t.join(timeout=2.0)
            self.assertFalse(t.is_alive(), "Deadlock left a thread permanently blocked")

        deadlocks = [o for o in outcomes if o[0] == "deadlock"]
        self.assertGreaterEqual(len(deadlocks), 1)
        # Victim detection (excluding thread scheduling jitter) must be fast (<300ms).
        self.assertTrue(all(dt < 0.3 for dt in victim_times), f"Detection too slow: {victim_times}")

        # No unexpected errors, no hung threads, and at least (n-1 survivors or unblocked with FCW).
        other_errors = [o for o in outcomes if o[0] == "other_error"]
        self.assertEqual(other_errors, [], f"Unexpected errors: {other_errors}")
        committed = sum(1 for o in outcomes if o[0] == "survived")
        self.assertGreaterEqual(committed, 1)
        if n == 2:
            self.assertGreaterEqual(committed, n - 1)
        self.assertEqual(len(self.db.connect().execute("SELECT id FROM r").rows), 3)

    def test_two_way_deadlock(self):
        self._run_cycle(2)

    def test_three_way_deadlock(self):
        self._run_cycle(3)

    def test_deadlock_hierarchy(self):
        self.assertTrue(issubclass(DeadlockError, SerializationError))
        self.assertTrue(issubclass(SerializationError, DatabaseError))


class TestSerializableSSI(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c1 = self.db.connect()
        self.c2 = self.db.connect()
        self.c1.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT, dept INT)")
        self.c1.execute("INSERT INTO doctors VALUES (1, 1, 10), (2, 1, 20)")

    def tearDown(self):
        self.db.close()

    def test_write_skew_rejected_second_committer(self):
        for first, second in ((self.c1, self.c2), (self.c2, self.c1)):
            # Reset state before each direction
            admin = self.db.connect()
            admin.execute("UPDATE doctors SET on_call = 1")
            first.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            second.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            self.assertEqual(first.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
            self.assertEqual(second.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
            first.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
            second.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
            first.execute("COMMIT")
            with self.assertRaises(SerializationError):
                second.execute("COMMIT")
            # Verify at least one doctor remains on call and failed tx rolled back
            self.assertEqual(
                admin.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows,
                [(1,)],
            )

    def test_disjoint_predicates_both_commit(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 10").rows, [(1,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 20").rows, [(1,)])
        c1.execute("UPDATE doctors SET on_call = 0 WHERE dept = 10")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE dept = 20")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        self.assertEqual(self.c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(0,)])


class TestIndexAndWal(unittest.TestCase):
    def test_index_sla_and_mvcc_consistency(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        for start in range(1, 15001, 1000):
            vals = ",".join(f"({i}, 'cat{i % 50}', {i})" for i in range(start, min(start + 1000, 15001)))
            c.execute(f"INSERT INTO items VALUES {vals}")

        t0 = time.perf_counter()
        c.execute("CREATE INDEX idx_cat ON items (category)")
        idx_ms = (time.perf_counter() - t0) * 1000

        t1 = time.perf_counter()
        for k in range(200):
            cat = f"cat{k % 50}"
            res = c.execute(f"SELECT id, val FROM items WHERE category = '{cat}'")
            self.assertEqual(len(res.rows), 300)
        elapsed = time.perf_counter() - t1
        self.assertLess(elapsed, 0.15, f"200 index queries took {elapsed*1000:.2f}ms (>=150ms, create={idx_ms:.1f}ms)")

        # Consistency across INSERT / UPDATE / DELETE / ROLLBACK
        c.execute("BEGIN")
        c.execute("INSERT INTO items VALUES (20000, 'cat0', 999)")
        c.execute("UPDATE items SET category = 'cat1' WHERE id = 1")
        c.execute("DELETE FROM items WHERE id = 2")
        # cat0 originally 300 rows (id multiples of 50); +20000 makes 301, id=1 & 2 weren't cat0.
        self.assertEqual(len(c.execute("SELECT id FROM items WHERE category = 'cat0'").rows), 301)
        self.assertEqual(c.execute("SELECT category FROM items WHERE id = 2").rows, [])
        self.assertEqual(c.execute("SELECT val FROM items WHERE category = 'cat1' AND id = 1").rows, [(1,)])
        c.execute("ROLLBACK")
        self.assertEqual(len(c.execute("SELECT id FROM items WHERE category = 'cat0'").rows), 300)
        self.assertEqual(c.execute("SELECT category FROM items WHERE id = 1").rows, [("cat1",)])
        self.assertEqual(c.execute("SELECT category FROM items WHERE id = 2").rows, [("cat2",)])
        db.close()

    def test_wal_recovery_and_torn_tail(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "wal.jsonl")
            db = Database(wal_path=path)
            c = db.connect()
            c.execute("CREATE TABLE w (id INT PRIMARY KEY, v TEXT NOT NULL)")
            c.execute("CREATE INDEX idx_w_v ON w (v)")
            c.execute("INSERT INTO w VALUES (1, 'one'), (2, 'two')")
            c.execute("BEGIN")
            c.execute("INSERT INTO w VALUES (3, 'committed-tx')")
            c.execute("COMMIT")

            c.execute("BEGIN")
            c.execute("INSERT INTO w VALUES (99, 'rolled-back')")
            c.execute("ROLLBACK")
            c.execute("BEGIN")
            c.execute("INSERT INTO w VALUES (100, 'uncommitted')")
            # Close database without committing tx -> must never appear
            db.close()

            db2 = Database(wal_path=path)
            c2 = db2.connect()
            self.assertEqual(
                c2.execute("SELECT id, v FROM w ORDER BY id").rows,
                [(1, "one"), (2, "two"), (3, "committed-tx")],
            )
            self.assertEqual(c2.execute("SELECT v FROM w WHERE v = 'two'").rows, [("two",)])
            db2.close()

            # Simulate crash with torn partial line appended to WAL
            with open(path, "a", encoding="utf-8") as f:
                f.write('{"cs": 99, "ops": [{"k": "ins", "t": "w", "ri')
            db3 = Database(wal_path=path)
            c3 = db3.connect()
            self.assertEqual(len(c3.execute("SELECT * FROM w").rows), 3)
            c3.execute("INSERT INTO w VALUES (4, 'four')")
            db3.close()

            db4 = Database(wal_path=path)
            self.assertEqual(db4.connect().execute("SELECT id FROM w ORDER BY id").rows, [(1,), (2,), (3,), (4,)])
            db4.close()


if __name__ == "__main__":
    unittest.main()
