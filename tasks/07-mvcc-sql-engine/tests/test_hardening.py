"""Hardening tests for mvccdb: SQL, 3VL, MVCC, locks, SSI, indexes, WAL."""
from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from mvccdb import Database, DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB


class TestSQLAndThreeValuedLogic(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c = self.db.connect()
        self.c.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, val INT, score FLOAT)")
        self.c.execute("INSERT INTO t (id, name, val, score) VALUES (1, 'alice', 10, 1.5), "
                       "(2, 'bob', NULL, 2.5), (3, 'carol', 10, 3.5), (4, 'dave', 20, NULL)")

    def tearDown(self):
        self.c.close()
        self.db.close()

    def test_expressions_and_three_valued_logic(self):
        # NULL comparisons are UNKNOWN, never TRUE
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val = NULL").rows, [])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val != 1").rows, [(1,), (3,), (4,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val < 15").rows, [(1,), (3,)])
        # Kleene: NULL AND FALSE = FALSE; NULL OR TRUE = TRUE; NOT NULL = UNKNOWN
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE (val = NULL AND id = 999) OR id = 1").rows, [(1,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE (val = NULL OR id = 1) AND id = 1").rows, [(1,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE NOT (val = NULL)").rows, [])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val IS NULL").rows, [(2,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val IS NOT NULL").rows, [(1,), (3,), (4,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val IN (10, NULL)").rows, [(1,), (3,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val BETWEEN 5 AND 15").rows, [(1,), (3,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE name LIKE 'a%e'").rows, [(1,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE name LIKE '_o_'").rows, [(2,)])
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE val + 5 = 15 AND score > 1.0").rows, [(1,), (3,)])

    def test_aggregates_group_having_order_limit_distinct(self):
        r = self.c.execute("SELECT COUNT(*), COUNT(val), SUM(val), AVG(val), MIN(val), MAX(val) FROM t")
        self.assertEqual(r.rows, [(4, 3, 40, 40 / 3, 10, 20)])
        r = self.c.execute("SELECT val, COUNT(*) AS cnt FROM t GROUP BY val HAVING COUNT(*) > 1 ORDER BY val DESC")
        self.assertEqual(r.columns, ["val", "cnt"])
        self.assertEqual(r.rows, [(10, 2)])
        r = self.c.execute("SELECT DISTINCT val FROM t ORDER BY val ASC")
        self.assertEqual(r.rows, [(10,), (20,), (None,)])
        r = self.c.execute("SELECT id FROM t ORDER BY score DESC LIMIT 1 OFFSET 1")
        self.assertEqual(r.rows, [(2,)])

    def test_join_and_dml(self):
        self.c.execute("CREATE TABLE u (id INT PRIMARY KEY, city TEXT)")
        self.c.execute("INSERT INTO u VALUES (1, 'NY'), (2, 'LA')")
        r = self.c.execute("SELECT t.name, u.city FROM t LEFT JOIN u ON t.id = u.id WHERE t.id <= 3 ORDER BY t.id")
        self.assertEqual(r.rows, [("alice", "NY"), ("bob", "LA"), ("carol", None)])
        n = self.c.execute("UPDATE t SET val = val + 1 WHERE id = 1").rowcount
        self.assertEqual(n, 1)
        self.assertEqual(self.c.execute("SELECT val FROM t WHERE id = 1").rows, [(11,)])
        self.assertEqual(self.c.execute("DELETE FROM t WHERE val = 10").rowcount, 1)
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM t").rows, [(3,)])
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM t").rows, [(3,)])

    def test_constraints(self):
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO t VALUES (1, 'dup', 1, 1.0)")
        self.c.execute("CREATE TABLE bad (id INT PRIMARY KEY, n TEXT NOT NULL)")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO bad VALUES (1, NULL)")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO bad VALUES (2, NULL)")
        with self.assertRaises(SyntaxErrorDB):
            self.c.execute("SELEC bad syntax")


class TestMVCCAndTransactions(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c = self.db.connect()
        self.c.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        self.c.execute("INSERT INTO items VALUES (1, 10), (2, 20)")

    def tearDown(self):
        self.c.close()
        self.db.close()

    def test_snapshot_isolation_no_dirty_read_no_phantoms(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM items").rows, [(2,)])
        c2.execute("INSERT INTO items VALUES (3, 30)")
        c2.execute("UPDATE items SET v = 99 WHERE id = 2")
        c2.execute("COMMIT")
        # T1's snapshot must not see T2's insert or update.
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM items").rows, [(2,)])
        self.assertEqual(c1.execute("SELECT v FROM items WHERE id = 2").rows, [(20,)])
        # Read-own-writes
        c1.execute("UPDATE items SET v = 11 WHERE id = 1")
        self.assertEqual(c1.execute("SELECT v FROM items WHERE id = 1").rows, [(11,)])
        c1.execute("COMMIT")
        c2.close()
        c1.close()
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM items").rows, [(3,)])

    def test_first_committer_wins(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE items SET v = 100 WHERE id = 1")
        errors: list[Exception] = []

        def loser():
            try:
                c2.execute("UPDATE items SET v = 200 WHERE id = 1")
                c2.execute("COMMIT")
            except Exception as e:
                errors.append(e)

        th = threading.Thread(target=loser)
        th.start()
        time.sleep(0.03)
        c1.execute("COMMIT")
        th.join(3)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], SerializationError)
        c1.close()
        c2.close()
        self.assertEqual(self.c.execute("SELECT v FROM items WHERE id = 1").rows, [(100,)])

    def test_nested_savepoints(self):
        c = self.db.connect()
        c.execute("BEGIN")
        c.execute("INSERT INTO items VALUES (10, 100)")
        c.execute("SAVEPOINT sp1")
        c.execute("INSERT INTO items VALUES (11, 110)")
        c.execute("SAVEPOINT sp2")
        c.execute("UPDATE items SET v = 999 WHERE id = 10")
        c.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(c.execute("SELECT v FROM items WHERE id = 10").rows, [(100,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items").rows, [(4,)])
        c.execute("RELEASE sp2")
        c.execute("ROLLBACK TO sp1")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items").rows, [(3,)])
        c.execute("COMMIT")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items").rows, [(3,)])
        c.close()

    def test_row_level_lock_disjoint_rows(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT * FROM items WHERE id = 1 FOR UPDATE")
        t0 = time.monotonic()
        c2.execute("BEGIN")
        c2.execute("UPDATE items SET v = 222 WHERE id = 2")
        c2.execute("COMMIT")
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.15, f"disjoint row update was blocked ({elapsed:.3f}s)")
        c1.execute("COMMIT")
        c1.close()
        c2.close()

    def test_two_way_deadlock_detection(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE items SET v = 1 WHERE id = 1")
        c2.execute("UPDATE items SET v = 2 WHERE id = 2")
        errors: list[Exception] = []

        def t1():
            c1.execute("UPDATE items SET v = 3 WHERE id = 2")
            c1.execute("COMMIT")

        def t2():
            try:
                c2.execute("UPDATE items SET v = 4 WHERE id = 1")
                c2.execute("COMMIT")
            except Exception as e:
                errors.append(e)

        th1, th2 = threading.Thread(target=t1), threading.Thread(target=t2)
        th1.start()
        time.sleep(0.03)
        t0 = time.monotonic()
        th2.start()
        th1.join(3)
        th2.join(3)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.3, f"deadlock detection too slow: {elapsed:.3f}s")
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], DeadlockError)
        c1.close()
        c2.close()

    def test_three_way_deadlock_detection(self):
        self.c.execute("INSERT INTO items VALUES (3, 30)")
        conns = [self.db.connect() for _ in range(3)]
        for c in conns:
            c.execute("BEGIN")
        conns[0].execute("SELECT * FROM items WHERE id = 1 FOR UPDATE")
        conns[1].execute("SELECT * FROM items WHERE id = 2 FOR UPDATE")
        conns[2].execute("SELECT * FROM items WHERE id = 3 FOR UPDATE")
        errors: list[Exception] = []

        def step(i, target):
            try:
                conns[i].execute(f"SELECT * FROM items WHERE id = {target} FOR UPDATE")
                conns[i].execute("COMMIT")
            except Exception as e:
                errors.append(e)

        t0 = threading.Thread(target=step, args=(0, 2))
        t1 = threading.Thread(target=step, args=(1, 3))
        t2 = threading.Thread(target=step, args=(2, 1))
        t0.start()
        time.sleep(0.03)
        t1.start()
        time.sleep(0.03)
        start = time.monotonic()
        t2.start()
        for t in (t0, t1, t2):
            t.join(3)
        self.assertLess(time.monotonic() - start, 0.3)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], DeadlockError)
        for c in conns:
            c.close()

    def test_serializable_write_skew_prevented(self):
        self.c.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        self.c.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)")
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c1.execute("COMMIT")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")
        c1.close()
        c2.close()
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(1,)])

    def test_serializable_disjoint_predicates_both_commit(self):
        c1, c2 = self.db.connect(), self.db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT v FROM items WHERE id = 1").rows, [(10,)])
        self.assertEqual(c2.execute("SELECT v FROM items WHERE id = 2").rows, [(20,)])
        c1.execute("UPDATE items SET v = 11 WHERE id = 1")
        c2.execute("UPDATE items SET v = 21 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        c1.close()
        c2.close()


class TestIndexSLAAndWAL(unittest.TestCase):
    def test_secondary_index_sla(self):
        with tempfile.TemporaryDirectory() as td:
            db = Database(wal_path=os.path.join(td, "wal.log"))
            try:
                c = db.connect()
                c.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
                c.execute("BEGIN")
                for i in range(15_000):
                    c.execute(f"INSERT INTO items VALUES ({i}, 'cat{i % 30}', {i})")
                c.execute("COMMIT")
                c.execute("CREATE INDEX idx_cat ON items (category)")
                t0 = time.monotonic()
                for k in range(200):
                    r = c.execute(f"SELECT id, val FROM items WHERE category = 'cat{k % 30}'")
                    self.assertEqual(len(r.rows), 500)
                elapsed = time.monotonic() - t0
                self.assertLess(elapsed, 0.150, f"index query SLA violated: {elapsed:.3f}s")
                # Index stays consistent after UPDATE / DELETE / ROLLBACK
                c.execute("UPDATE items SET category = 'special' WHERE id = 1")
                self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'special'").rows, [(1,)])
                self.assertEqual(len(c.execute("SELECT id FROM items WHERE category = 'cat1'").rows), 499)
                c.execute("BEGIN")
                c.execute("UPDATE items SET category = 'temp' WHERE id = 2")
                c.execute("ROLLBACK")
                self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'temp'").rows, [])
                self.assertEqual(len(c.execute("SELECT id FROM items WHERE category = 'cat2'").rows), 500)
                c.close()
            finally:
                db.close()

    def test_wal_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "wal.log")
            db = Database(wal_path=path)
            c = db.connect()
            c.execute("CREATE TABLE acc (id INT PRIMARY KEY, name TEXT)")
            c.execute("CREATE INDEX idx_name ON acc (name)")
            c.execute("INSERT INTO acc VALUES (1, 'x'), (2, 'y')")
            c.execute("BEGIN")
            c.execute("INSERT INTO acc VALUES (3, 'z')")
            c.execute("ROLLBACK")
            c2 = db.connect()
            c2.execute("BEGIN")
            c2.execute("INSERT INTO acc VALUES (4, 'uncommitted')")
            # connection closes without COMMIT
            c2.close()
            c.close()
            db.close()

            restored = Database(wal_path=path)
            rc = restored.connect()
            self.assertEqual(rc.execute("SELECT id, name FROM acc ORDER BY id").rows, [(1, "x"), (2, "y")])
            self.assertEqual(rc.execute("SELECT id FROM acc WHERE name = 'x'").rows, [(1,)])
            rc.execute("INSERT INTO acc VALUES (5, 'after')")
            rc.close()
            restored.close()
            again = Database(wal_path=path)
            ac = again.connect()
            self.assertEqual(ac.execute("SELECT COUNT(*) FROM acc").rows, [(3,)])
            ac.close()
            again.close()


if __name__ == "__main__":
    unittest.main()
