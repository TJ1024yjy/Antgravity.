"""Hardening tests for the MVCC SQL engine (task-07).

Covers: SQL subset + three-valued NULL logic, MVCC snapshot isolation,
savepoints, first-committer-wins, row-level locking + wait-for-graph deadlock
detection, serializable write-skew prevention, secondary-index SLA, WAL
durability and recovery.  Original smoke test is untouched.
"""
from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from mvccdb.engine import Database, QueryResult
from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB


def make_db():
    db = Database()
    c = db.connect()
    c.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, name TEXT)")
    c.execute("INSERT INTO t VALUES (1, 10, 'alpha'), (2, 20, 'beta'), (3, 30, 'gamma')")
    return db, c


class TestSQLAndNull(unittest.TestCase):
    def test_three_valued_logic(self):
        db, c = make_db()
        c.execute("INSERT INTO t VALUES (4, NULL, NULL)")
        # NULL AND FALSE = FALSE -> row excluded; NULL OR TRUE = TRUE -> included
        r = c.execute("SELECT id FROM t WHERE (v = NULL) AND (1 = 2)")
        self.assertEqual(r.rows, [])
        r = c.execute("SELECT id FROM t WHERE (v = NULL) OR (1 = 1)")
        self.assertEqual(sorted(x[0] for x in r.rows), [1, 2, 3, 4])
        # NOT NULL -> UNKNOWN -> excluded
        r = c.execute("SELECT id FROM t WHERE NOT (v = NULL)")
        self.assertEqual(r.rows, [])
        # IS NULL / IS NOT NULL
        r = c.execute("SELECT id FROM t WHERE v IS NULL")
        self.assertEqual(r.rows, [(4,)])
        r = c.execute("SELECT id FROM t WHERE v IS NOT NULL ORDER BY id")
        self.assertEqual(r.rows, [(1,), (2,), (3,)])
        db.close()

    def test_null_in_like_between(self):
        db, c = make_db()
        c.execute("INSERT INTO t VALUES (4, NULL, NULL)")
        r = c.execute("SELECT id FROM t WHERE name LIKE 'a%'")
        self.assertEqual(r.rows, [(1,)])
        r = c.execute("SELECT id FROM t WHERE name LIKE '%a%' ORDER BY id")
        self.assertEqual(sorted(x[0] for x in r.rows), [1, 2, 3])
        r = c.execute("SELECT id FROM t WHERE v BETWEEN 15 AND 25")
        self.assertEqual(r.rows, [(2,)])
        r = c.execute("SELECT id FROM t WHERE v IN (10, 30) ORDER BY id")
        self.assertEqual(r.rows, [(1,), (3,)])
        # NULL NOT IN (...) with NULL in list -> UNKNOWN -> excluded
        r = c.execute("SELECT id FROM t WHERE v NOT IN (10, NULL)")
        self.assertEqual(r.rows, [])
        db.close()

    def test_aggregates_group_having_order(self):
        db, c = make_db()
        c.execute("CREATE TABLE s (g TEXT, x INT)")
        c.execute("INSERT INTO s VALUES ('a', 1), ('a', 3), ('b', NULL), ('b', NULL)")
        r = c.execute("SELECT g, COUNT(*) AS n, COUNT(x) AS cx, SUM(x) AS s, AVG(x) AS a FROM s GROUP BY g ORDER BY g")
        self.assertEqual(r.columns, ["g", "n", "cx", "s", "a"])
        self.assertEqual(r.rows, [("a", 2, 2, 4, 2.0), ("b", 2, 0, None, None)])
        r = c.execute("SELECT g, SUM(x) AS s FROM s GROUP BY g HAVING SUM(x) > 2")
        self.assertEqual(r.rows, [("a", 4)])
        # all-NULL aggregate over empty set
        r = c.execute("SELECT COUNT(*), COUNT(x), SUM(x), AVG(x), MIN(x), MAX(x) FROM s WHERE 1 = 2")
        self.assertEqual(r.rows, [(0, 0, None, None, None, None)])
        db.close()

    def test_join_distinct_limit_offset(self):
        db, c = make_db()
        c.execute("CREATE TABLE u (id INT PRIMARY KEY, tid INT, tag TEXT)")
        c.execute("INSERT INTO u VALUES (100, 1, 'x'), (101, 1, 'y'), (102, 9, 'z')")
        r = c.execute(
            "SELECT t.name, u.tag FROM t INNER JOIN u ON t.id = u.tid ORDER BY u.id"
        )
        self.assertEqual(r.rows, [("alpha", "x"), ("alpha", "y")])
        r = c.execute(
            "SELECT t.name, u.tag FROM t LEFT JOIN u ON t.id = u.tid ORDER BY t.id, u.id"
        )
        self.assertEqual(r.rows[0], ("alpha", "x"))
        self.assertIn(("beta", None), r.rows)
        self.assertIn(("gamma", None), r.rows)
        r = c.execute("SELECT DISTINCT v FROM t ORDER BY v DESC LIMIT 2 OFFSET 1")
        self.assertEqual(r.rows, [(20,), (10,)])
        db.close()

    def test_syntax_and_constraints(self):
        db, c = make_db()
        with self.assertRaises(SyntaxErrorDB):
            c.execute("SELCT * FROM t")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO t VALUES (1, 99, 'dup')")  # duplicate PK
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO t (id, v) VALUES (NULL, 5)")  # PK NOT NULL
        # failed statement must not poison the connection
        r = c.execute("SELECT COUNT(*) FROM t")
        self.assertEqual(r.rows, [(3,)])
        db.close()


class TestMVCC(unittest.TestCase):
    def test_snapshot_isolation_no_phantom_read_own_writes(self):
        db, c0 = make_db()
        c1 = db.connect()
        c1.execute("BEGIN")
        # concurrent committed insert after c1's snapshot
        c0.execute("INSERT INTO t VALUES (50, 500, 'new')")
        r = c1.execute("SELECT id FROM t ORDER BY id")
        self.assertEqual(r.rows, [(1,), (2,), (3,)])  # no phantom
        # read own writes
        c1.execute("INSERT INTO t VALUES (60, 600, 'own')")
        r = c1.execute("SELECT id FROM t WHERE id >= 50 ORDER BY id")
        self.assertEqual(r.rows, [(60,)])
        # repeatable read: still no phantom
        r = c1.execute("SELECT COUNT(*) FROM t")
        self.assertEqual(r.rows, [(4,)])
        c1.execute("COMMIT")
        r = c0.execute("SELECT id FROM t WHERE id >= 50 ORDER BY id")
        self.assertEqual(r.rows, [(50,), (60,)])
        db.close()

    def test_no_dirty_read_and_repeatable_read(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 999 WHERE id = 1")
        c2.execute("BEGIN")
        r = c2.execute("SELECT v FROM t WHERE id = 1")
        self.assertEqual(r.rows, [(10,)])  # no dirty read
        c1.execute("COMMIT")
        r = c2.execute("SELECT v FROM t WHERE id = 1")
        self.assertEqual(r.rows, [(10,)])  # repeatable read within snapshot
        c2.execute("COMMIT")
        r = c0.execute("SELECT v FROM t WHERE id = 1")
        self.assertEqual(r.rows, [(999,)])
        db.close()

    def test_savepoint_nested_partial_rollback(self):
        db, c = make_db()
        c.execute("BEGIN")
        c.execute("INSERT INTO t VALUES (10, 100, 'a')")
        c.execute("SAVEPOINT s1")
        c.execute("INSERT INTO t VALUES (11, 110, 'b')")
        c.execute("SAVEPOINT s2")
        c.execute("INSERT INTO t VALUES (12, 120, 'c')")
        c.execute("UPDATE t SET v = 1 WHERE id = 1")
        c.execute("ROLLBACK TO s2")
        r = c.execute("SELECT id FROM t WHERE id >= 10 ORDER BY id")
        self.assertEqual(r.rows, [(10,), (11,)])
        r = c.execute("SELECT v FROM t WHERE id = 1")
        self.assertEqual(r.rows, [(10,)])  # update undone
        c.execute("ROLLBACK TO s1")
        r = c.execute("SELECT id FROM t WHERE id >= 10 ORDER BY id")
        self.assertEqual(r.rows, [(10,)])
        c.execute("INSERT INTO t VALUES (13, 130, 'd')")
        c.execute("RELEASE s1")
        c.execute("COMMIT")
        r = c.execute("SELECT id FROM t WHERE id >= 10 ORDER BY id")
        self.assertEqual(r.rows, [(10,), (13,)])
        db.close()

    def test_savepoint_releases_row_locks(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c1.execute("SAVEPOINT sp")
        c1.execute("UPDATE t SET v = 777 WHERE id = 2")  # locks row 2
        c1.execute("ROLLBACK TO sp")  # must release row 2 lock
        done = []

        def other():
            c2.execute("UPDATE t SET v = 888 WHERE id = 2")
            done.append(True)

        th = threading.Thread(target=other)
        th.start()
        th.join(timeout=2)
        self.assertTrue(done, "row lock was not released by ROLLBACK TO")
        c1.execute("COMMIT")
        r = c0.execute("SELECT v FROM t WHERE id = 2")
        self.assertEqual(r.rows, [(888,)])
        db.close()

    def test_rollback_undoes_everything(self):
        db, c0 = make_db()
        c1 = db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 1 WHERE id = 1")
        c1.execute("DELETE FROM t WHERE id = 2")
        c1.execute("INSERT INTO t VALUES (99, 99, 'x')")
        c1.execute("ROLLBACK")
        r = c0.execute("SELECT id, v FROM t ORDER BY id")
        self.assertEqual(r.rows, [(1, 10), (2, 20), (3, 30)])
        db.close()


class TestConflictsAndLocks(unittest.TestCase):
    def test_first_committer_wins(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE t SET v = 111 WHERE id = 1")
        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("UPDATE t SET v = 222 WHERE id = 1")
        # c2 auto-rolled back; its txn is gone, connection usable
        r = c2.execute("SELECT v FROM t WHERE id = 1")
        self.assertEqual(r.rows, [(111,)])
        db.close()

    def test_write_wait_then_conflict(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 111 WHERE id = 1")
        c2.execute("BEGIN")
        outcome = {}

        def blocked():
            try:
                c2.execute("UPDATE t SET v = 222 WHERE id = 1")
                outcome["r"] = "ok"
            except SerializationError:
                outcome["r"] = "conflict"

        th = threading.Thread(target=blocked)
        th.start()
        time.sleep(0.05)
        self.assertNotIn("r", outcome)  # still blocked on row lock
        c1.execute("COMMIT")
        th.join(timeout=3)
        self.assertEqual(outcome.get("r"), "conflict")
        db.close()

    def test_disjoint_rows_no_blocking(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 111 WHERE id = 1")  # holds row 1, txn open
        start = time.perf_counter()
        c2.execute("BEGIN")
        c2.execute("UPDATE t SET v = 222 WHERE id = 2")  # disjoint row: immediate
        c2.execute("COMMIT")
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 0.3)
        c1.execute("COMMIT")
        r = c0.execute("SELECT id, v FROM t WHERE id <= 2 ORDER BY id")
        self.assertEqual(r.rows, [(1, 111), (2, 222)])
        db.close()

    def test_deadlock_two_cycle(self):
        db, c0 = make_db()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE t SET v = 1 WHERE id = 1")
        c2.execute("UPDATE t SET v = 2 WHERE id = 2")
        results = {}

        def t1_cross():
            try:
                c1.execute("UPDATE t SET v = 11 WHERE id = 2")
                c1.execute("COMMIT")
                results["t1"] = "ok"
            except DeadlockError:
                results["t1"] = "deadlock"

        th = threading.Thread(target=t1_cross)
        th.start()
        time.sleep(0.05)  # t1 now blocked waiting for row 2
        start = time.perf_counter()
        try:
            c2.execute("UPDATE t SET v = 22 WHERE id = 1")
            c2.execute("COMMIT")
            results["t2"] = "ok"
        except DeadlockError:
            results["t2"] = "deadlock"
        elapsed = time.perf_counter() - start
        th.join(timeout=5)
        self.assertLess(elapsed, 0.3, "deadlock detection exceeded 300ms")
        self.assertEqual(sorted(results.values()), ["deadlock", "ok"])
        db.close()

    def test_deadlock_three_cycle(self):
        db, c0 = make_db()
        conns = [db.connect() for _ in range(3)]
        for i, c in enumerate(conns):
            c.execute("BEGIN")
            c.execute(f"UPDATE t SET v = {i} WHERE id = {i + 1}")
        results = {}
        threads = []

        def cross(idx, target_id):
            c = conns[idx]
            try:
                c.execute(f"UPDATE t SET v = 9 WHERE id = {target_id}")
                results[idx] = "blocked-ok"
            except DeadlockError:
                results[idx] = "deadlock"

        # t0 -> row2 (held by t1), t1 -> row3 (held by t2)
        th0 = threading.Thread(target=cross, args=(0, 2))
        th1 = threading.Thread(target=cross, args=(1, 3))
        th0.start()
        time.sleep(0.03)
        th1.start()
        time.sleep(0.03)
        # t2 -> row1 (held by t0): closes the 3-cycle
        start = time.perf_counter()
        try:
            conns[2].execute("UPDATE t SET v = 9 WHERE id = 1")
            results[2] = "ok"
        except DeadlockError:
            results[2] = "deadlock"
        elapsed = time.perf_counter() - start
        th0.join(timeout=5)
        th1.join(timeout=5)
        self.assertLess(elapsed, 0.3)
        self.assertIn("deadlock", results.values())
        # survivors can finish
        for i, c in enumerate(conns):
            if results.get(i) != "deadlock":
                try:
                    c.execute("COMMIT")
                except DatabaseError:
                    pass
        db.close()


class TestSerializable(unittest.TestCase):
    def _doctors(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        c.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)")
        return db, c

    def test_write_skew_prevented(self):
        db, c0 = self._doctors()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        r1 = c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        r2 = c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        self.assertEqual(r1.rows, [(2,)])
        self.assertEqual(r2.rows, [(2,)])
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")
        r = c0.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        self.assertEqual(r.rows, [(1,)])  # at least one still on call
        db.close()

    def test_disjoint_serializable_both_commit(self):
        db, c0 = self._doctors()
        c1, c2 = db.connect(), db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT * FROM doctors WHERE id = 1")
        c2.execute("SELECT * FROM doctors WHERE id = 2")
        c1.execute("UPDATE doctors SET on_call = 5 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 6 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")  # must NOT abort
        r = c0.execute("SELECT id, on_call FROM doctors ORDER BY id")
        self.assertEqual(r.rows, [(1, 5), (2, 6)])
        db.close()


class TestIndexSLA(unittest.TestCase):
    def test_index_equality_200_queries_under_150ms(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE big (id INT PRIMARY KEY, cat INT, payload TEXT)")
        for i in range(15000):
            c.execute(f"INSERT INTO big VALUES ({i}, {i % 50}, 'p{i}')")
        c.execute("CREATE INDEX idx_cat ON big (cat)")
        # warm-up
        c.execute("SELECT id FROM big WHERE cat = 7")
        start = time.perf_counter()
        for q in range(200):
            r = c.execute(f"SELECT id, payload FROM big WHERE cat = {q % 50}")
            self.assertEqual(r.rowcount, 300)
        elapsed_ms = (time.perf_counter() - start) * 1000
        self.assertLess(elapsed_ms, 150, f"200 indexed queries took {elapsed_ms:.1f}ms")
        db.close()

    def test_index_consistent_after_dml_and_rollback(self):
        db, c = make_db()
        c.execute("CREATE INDEX idx_v ON t (v)")
        c.execute("UPDATE t SET v = 25 WHERE id = 2")
        c.execute("DELETE FROM t WHERE id = 3")
        c.execute("INSERT INTO t VALUES (4, 25, 'delta')")
        r = c.execute("SELECT id FROM t WHERE v = 25 ORDER BY id")
        self.assertEqual(r.rows, [(2,), (4,)])
        r = c.execute("SELECT id FROM t WHERE v = 30")
        self.assertEqual(r.rows, [])
        # rolled-back insert must not appear in index
        c.execute("BEGIN")
        c.execute("INSERT INTO t VALUES (5, 25, 'ghost')")
        c.execute("ROLLBACK")
        r = c.execute("SELECT id FROM t WHERE v = 25 ORDER BY id")
        self.assertEqual(r.rows, [(2,), (4,)])
        db.close()


class TestWAL(unittest.TestCase):
    def test_recovery_committed_only(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "wal.log")
            db = Database(wal_path=path)
            c = db.connect()
            c.execute("CREATE TABLE w (id INT PRIMARY KEY, v INT, s TEXT)")
            c.execute("CREATE INDEX idx_v ON w (v)")
            c.execute("INSERT INTO w VALUES (1, 10, 'a'), (2, 20, 'b')")
            c.execute("UPDATE w SET v = 25 WHERE id = 2")
            c.execute("DELETE FROM w WHERE id = 1")
            c.execute("INSERT INTO w VALUES (3, 30, 'c')")
            # uncommitted + rolled back data must NOT survive
            c.execute("BEGIN")
            c.execute("INSERT INTO w VALUES (99, 99, 'ghost')")
            c.close()  # aborts open txn
            c2 = db.connect()
            c2.execute("BEGIN")
            c2.execute("INSERT INTO w VALUES (98, 98, 'rb')")
            c2.execute("ROLLBACK")
            db.close()

            db2 = Database(wal_path=path)
            r = db2.connect().execute("SELECT id, v, s FROM w ORDER BY id")
            self.assertEqual(r.rows, [(2, 25, 'b'), (3, 30, 'c')])
            r = db2.connect().execute("SELECT id FROM w WHERE v = 25")
            self.assertEqual(r.rows, [(2,)])
            # continue writing after recovery
            c3 = db2.connect()
            c3.execute("INSERT INTO w VALUES (4, 40, 'd')")
            db2.close()
            db3 = Database(wal_path=path)
            r = db3.connect().execute("SELECT COUNT(*) FROM w")
            self.assertEqual(r.rows, [(3,)])
            db3.close()


if __name__ == "__main__":
    unittest.main()