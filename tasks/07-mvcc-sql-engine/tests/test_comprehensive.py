import os
from pathlib import Path
import tempfile
import threading
import time
import unittest

from mvccdb import Database, DatabaseError, DeadlockError, SerializationError


class TestComprehensive(unittest.TestCase):
    def test_sql_3vl_join_group_having_order_limit(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE dept (id INT PRIMARY KEY, name TEXT NOT NULL)")
        c.execute("CREATE TABLE emp (id INT PRIMARY KEY, dept_id INT, name TEXT, salary FLOAT)")
        c.execute("INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales'), (3, 'Empty')")
        c.execute(
            "INSERT INTO emp VALUES "
            "(1, 1, 'Alice', 100.0), (2, 1, 'Bob', 150.0), "
            "(3, 2, 'Cara', NULL), (4, 1, 'Dave', 50.0)"
        )

        # 3VL NULL checks
        self.assertEqual(c.execute("SELECT id FROM emp WHERE salary = NULL").rows, [])
        self.assertEqual(c.execute("SELECT id FROM emp WHERE salary != 100").rows, [(2,), (4,)])
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE salary IS NULL").rows, [(3,)]
        )
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE salary = NULL OR name = 'Cara'").rows, [(3,)]
        )
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE salary = NULL AND name = 'Cara'").rows, []
        )
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE name LIKE 'A%'").rows, [(1,)]
        )
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE id IN (1, 4) ORDER BY id DESC").rows, [(4,), (1,)]
        )
        self.assertEqual(
            c.execute("SELECT id FROM emp WHERE salary BETWEEN 50 AND 100 ORDER BY id ASC").rows,
            [(1,), (4,)],
        )

        # LEFT JOIN
        lj = c.execute(
            "SELECT d.name, e.name FROM dept d LEFT JOIN emp e ON d.id = e.dept_id "
            "WHERE d.id = 3"
        )
        self.assertEqual(lj.rows, [("Empty", None)])

        # GROUP BY + HAVING + ORDER BY + LIMIT/OFFSET
        gb = c.execute(
            "SELECT d.name, COUNT(*) AS cnt, SUM(e.salary) AS total "
            "FROM dept d INNER JOIN emp e ON d.id = e.dept_id "
            "GROUP BY d.name HAVING COUNT(*) >= 2"
        )
        self.assertEqual(gb.rows, [("Eng", 3, 300.0)])

        # DISTINCT + LIMIT + OFFSET
        self.assertEqual(
            c.execute("SELECT DISTINCT dept_id FROM emp ORDER BY dept_id ASC LIMIT 1 OFFSET 1").rows,
            [(2,)],
        )

    def test_snapshot_isolation_and_savepoints_and_fcw(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE kv (id INT PRIMARY KEY, val TEXT)")
        c1.execute("INSERT INTO kv VALUES (1, 'a'), (2, 'b')")

        # Snapshot isolation & savepoints
        c1.execute("BEGIN")
        c1.execute("UPDATE kv SET val = 'a1' WHERE id = 1")
        c1.execute("SAVEPOINT sp1")
        c1.execute("UPDATE kv SET val = 'a2' WHERE id = 1")
        c1.execute("INSERT INTO kv VALUES (3, 'c')")
        # c2 cannot see uncommitted changes
        self.assertEqual(c2.execute("SELECT val FROM kv WHERE id = 1").rows, [("a",)])
        self.assertEqual(c2.execute("SELECT id FROM kv WHERE id = 3").rows, [])
        # Rollback to sp1 restores a1 and drops id=3
        c1.execute("ROLLBACK TO sp1")
        self.assertEqual(c1.execute("SELECT val FROM kv WHERE id = 1").rows, [("a1",)])
        self.assertEqual(c1.execute("SELECT id FROM kv WHERE id = 3").rows, [])
        c1.execute("RELEASE SAVEPOINT sp1")
        c1.execute("COMMIT")
        self.assertEqual(c2.execute("SELECT val FROM kv WHERE id = 1").rows, [("a1",)])

        # First-Committer-Wins write-write conflict
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE kv SET val = 'c1' WHERE id = 1")
        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("UPDATE kv SET val = 'c2' WHERE id = 1")

        # Snapshot repeatable read & no phantoms
        c1.execute("BEGIN")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM kv").rows, [(2,)])
        c2.execute("INSERT INTO kv VALUES (10, 'phantom')")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM kv").rows, [(2,)])
        c1.execute("COMMIT")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM kv").rows, [(3,)])

    def test_row_lock_concurrency_and_deadlock_detection(self):
        db = Database()
        setup = db.connect()
        setup.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        setup.execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")

        # Disjoint rows must NOT block
        c1 = db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT v FROM t WHERE id = 1 FOR UPDATE")
        c2 = db.connect()
        t0 = time.monotonic()
        c2.execute("BEGIN")
        c2.execute("UPDATE t SET v = 99 WHERE id = 2")
        c2.execute("COMMIT")
        self.assertLess(time.monotonic() - t0, 0.2)
        c1.execute("ROLLBACK")

        # 3-way deadlock cycle (T1->T2->T3->T1) detected < 300ms
        barrier = threading.Barrier(3)
        errors = []
        commits = []
        lock = threading.Lock()

        def worker(my_id: int, next_id: int):
            conn = db.connect()
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE t SET v = {my_id} WHERE id = {my_id}")
                barrier.wait(timeout=2.0)
                conn.execute(f"UPDATE t SET v = {my_id + 10} WHERE id = {next_id}")
                conn.execute("COMMIT")
                with lock:
                    commits.append(my_id)
            except (DeadlockError, SerializationError) as e:
                with lock:
                    errors.append(e)
            finally:
                conn.close()

        ts = [
            threading.Thread(target=worker, args=(1, 2)),
            threading.Thread(target=worker, args=(2, 3)),
            threading.Thread(target=worker, args=(3, 1)),
        ]
        t_start = time.monotonic()
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=2.0)
        elapsed_ms = (time.monotonic() - t_start) * 1000
        self.assertLess(elapsed_ms, 300, f"deadlock detection too slow: {elapsed_ms:.1f}ms")
        self.assertGreaterEqual(len(errors), 1)
        self.assertGreaterEqual(len(commits), 1)

    def test_serializable_write_skew_and_disjoint_ok(self):
        db = Database()
        s = db.connect()
        s.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        s.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)")

        c1 = db.connect()
        c2 = db.connect()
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

        remaining = s.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows[0][0]
        self.assertEqual(remaining, 1)

        # Disjoint SERIALIZABLE transactions must both commit
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT on_call FROM doctors WHERE id = 1")
        c2.execute("SELECT on_call FROM doctors WHERE id = 2")
        c1.execute("UPDATE doctors SET on_call = 1 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 1 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")

    def test_index_sla_and_wal_recovery(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        vals = ", ".join(f"({i}, 'cat-{i % 100}', {i * 2})" for i in range(15_000))
        c.execute(f"INSERT INTO items VALUES {vals}")
        c.execute("CREATE INDEX idx_cat ON items (category)")

        t0 = time.monotonic()
        for i in range(200):
            res = c.execute(f"SELECT id, val FROM items WHERE category = 'cat-{i % 100}'")
            self.assertEqual(len(res.rows), 150)
        elapsed_ms = (time.monotonic() - t0) * 1000
        self.assertLess(elapsed_ms, 150, f"index SLA exceeded: {elapsed_ms:.1f}ms")

        # WAL recovery
        with tempfile.TemporaryDirectory() as tmp:
            wal = str(Path(tmp) / "db.wal")
            d1 = Database(wal_path=wal)
            k1 = d1.connect()
            k1.execute("CREATE TABLE acct (id INT PRIMARY KEY, bal INT)")
            k1.execute("INSERT INTO acct VALUES (1, 100)")
            k1.execute("BEGIN")
            k1.execute("INSERT INTO acct VALUES (2, 200)")
            k1.execute("ROLLBACK")
            k1.execute("BEGIN")
            k1.execute("INSERT INTO acct VALUES (3, 300)")
            # uncommitted!
            d1.close()

            d2 = Database(wal_path=wal)
            k2 = d2.connect()
            self.assertEqual(k2.execute("SELECT id, bal FROM acct").rows, [(1, 100)])
            d2.close()


if __name__ == "__main__":
    unittest.main()
