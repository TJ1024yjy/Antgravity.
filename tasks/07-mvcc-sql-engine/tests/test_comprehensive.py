import os
import tempfile
import threading
import time
import unittest

from mvccdb import (
    Database,
    DatabaseError,
    DeadlockError,
    SerializationError,
    SyntaxErrorDB,
)


class TestMVCCComprehensive(unittest.TestCase):
    def test_sql_grammar_joins_aggregates_and_three_valued_null_logic(self):
        db = Database()
        c = db.connect()

        c.execute("CREATE TABLE depts (id INT PRIMARY KEY, dname TEXT NOT NULL)")
        c.execute("CREATE TABLE emps (id INT PRIMARY KEY, name TEXT NOT NULL, dept_id INT, salary FLOAT)")

        c.execute("INSERT INTO depts VALUES (1, 'Eng'), (2, 'Sales'), (3, 'EmptyDept')")
        c.execute(
            "INSERT INTO emps (id, name, dept_id, salary) VALUES "
            "(10, 'Alice', 1, 100.0), "
            "(11, 'Bob', 1, 150.0), "
            "(12, 'Cara', 2, NULL), "
            "(13, 'Dan', NULL, 80.0)"
        )

        # Constraints & syntax errors
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO depts VALUES (1, 'DupPK')")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO depts VALUES (4, NULL)")
        with self.assertRaises(SyntaxErrorDB):
            c.execute("SELEKT * FROM depts")

        # Strict Three-Valued NULL semantics
        # NULL = NULL, NULL != 100, NULL < 200 are UNKNOWN (filtered out in WHERE)
        r_eq_null = c.execute("SELECT id FROM emps WHERE salary = NULL")
        self.assertEqual(r_eq_null.rows, [])
        r_neq_null = c.execute("SELECT id FROM emps WHERE salary != 100.0 ORDER BY id")
        self.assertEqual(r_neq_null.rows, [(11,), (13,)])  # Cara (NULL) excluded!

        # NULL AND FALSE -> FALSE (so NOT (NULL AND FALSE) -> TRUE)
        r_3vl_and = c.execute("SELECT id FROM emps WHERE id = 12 AND NOT (salary > 50 AND 1 = 0)")
        self.assertEqual(r_3vl_and.rows, [(12,)])
        # NULL OR TRUE -> TRUE
        r_3vl_or = c.execute("SELECT id FROM emps WHERE id = 12 AND (salary > 50 OR 1 = 1)")
        self.assertEqual(r_3vl_or.rows, [(12,)])
        # NOT NULL -> UNKNOWN
        r_3vl_not = c.execute("SELECT id FROM emps WHERE id = 12 AND NOT (salary = 100.0)")
        self.assertEqual(r_3vl_not.rows, [])

        # IN / NOT IN / BETWEEN / LIKE with NULL
        self.assertEqual(c.execute("SELECT id FROM emps WHERE dept_id IN (1, NULL) ORDER BY id").rows, [(10,), (11,)])
        self.assertEqual(c.execute("SELECT id FROM emps WHERE dept_id NOT IN (1, NULL)").rows, [])
        self.assertEqual(c.execute("SELECT id FROM emps WHERE salary BETWEEN 90.0 AND 150.0 ORDER BY id").rows, [(10,), (11,)])
        self.assertEqual(c.execute("SELECT name FROM emps WHERE name LIKE 'A%e'").rows, [("Alice",)])
        self.assertEqual(c.execute("SELECT name FROM emps WHERE name LIKE '_o_'").rows, [("Bob",)])

        # LEFT JOIN + GROUP BY + HAVING + ORDER BY + Aggregates over NULLs
        res = c.execute(
            """
            SELECT d.dname, COUNT(*) AS rows_cnt, COUNT(e.id) AS emp_cnt,
                   COUNT(e.salary) AS sal_cnt, SUM(e.salary) AS total_sal,
                   AVG(e.salary) AS avg_sal
            FROM depts AS d
            LEFT JOIN emps AS e ON d.id = e.dept_id
            GROUP BY d.dname
            ORDER BY d.dname ASC
            """
        )
        self.assertEqual(
            res.rows,
            [
                ("EmptyDept", 1, 0, 0, None, None),
                ("Eng", 2, 2, 2, 250.0, 125.0),
                ("Sales", 1, 1, 0, None, None),
            ],
        )

        # HAVING + DISTINCT + LIMIT/OFFSET
        r_hav = c.execute(
            "SELECT dept_id, COUNT(*) AS c FROM emps WHERE dept_id IS NOT NULL "
            "GROUP BY dept_id HAVING COUNT(*) >= 2"
        )
        self.assertEqual(r_hav.rows, [(1, 2)])

        r_dist = c.execute("SELECT DISTINCT dept_id FROM emps WHERE dept_id IS NOT NULL ORDER BY dept_id DESC LIMIT 1 OFFSET 0")
        self.assertEqual(r_dist.rows, [(2,)])

        c.close()
        db.close()

    def test_mvcc_snapshot_isolation_savepoints_and_first_committer_wins(self):
        db = Database()
        c_init = db.connect()
        c_init.execute("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT NOT NULL)")
        c_init.execute("INSERT INTO accounts VALUES (1, 100), (2, 200)")
        c_init.close()

        c1 = db.connect()
        c2 = db.connect()

        c1.execute("BEGIN")
        c2.execute("BEGIN")

        # Read-your-own-writes + nested savepoints in c1, invisible to c2 (no dirty read)
        c1.execute("UPDATE accounts SET bal = 150 WHERE id = 1")
        c1.execute("SAVEPOINT sp1")
        c1.execute("INSERT INTO accounts VALUES (3, 300)")
        c1.execute("SAVEPOINT sp2")
        c1.execute("DELETE FROM accounts WHERE id = 2")
        self.assertEqual(c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows, [(1, 150), (3, 300)])

        # c2 sees clean snapshot
        self.assertEqual(c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows, [(1, 100), (2, 200)])

        # Rollback to sp2 restores row 2 while keeping row 3 and bal=150
        c1.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(
            c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows,
            [(1, 150), (2, 200), (3, 300)],
        )
        # Rollback to sp1 removes row 3 while keeping bal=150
        c1.execute("ROLLBACK TO sp1")
        c1.execute("RELEASE SAVEPOINT sp1")
        self.assertEqual(c1.execute("SELECT id, bal FROM accounts ORDER BY id").rows, [(1, 150), (2, 200)])

        c1.execute("COMMIT")

        # Snapshot Isolation: c2 STILL sees bal=100 (repeatable read, no phantom)
        self.assertEqual(c2.execute("SELECT id, bal FROM accounts ORDER BY id").rows, [(1, 100), (2, 200)])

        # First-Committer-Wins: c2 tries to update row 1 which c1 committed after c2's start_ts!
        with self.assertRaises(SerializationError):
            c2.execute("UPDATE accounts SET bal = 999 WHERE id = 1")

        # Verify c2 was automatically rolled back and c1's commit stands
        c3 = db.connect()
        self.assertEqual(c3.execute("SELECT id, bal FROM accounts ORDER BY id").rows, [(1, 150), (2, 200)])
        c1.close()
        c2.close()
        c3.close()
        db.close()

    def test_row_level_locks_disjoint_concurrency_and_wait_for_graph_deadlocks(self):
        db = Database()
        setup = db.connect()
        setup.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        setup.execute("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)")
        setup.close()

        # 1. Anti-Coarse-Lock Verification: T1 holds FOR UPDATE lock on id=1, T2 updates & commits id=2 immediately!
        c1 = db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT * FROM items WHERE id = 1 FOR UPDATE")

        t2_done = threading.Event()
        t2_err: list[BaseException] = []

        def run_disjoint_t2():
            try:
                c2 = db.connect()
                c2.execute("BEGIN")
                c2.execute("UPDATE items SET v = 22 WHERE id = 2")
                c2.execute("COMMIT")
                c2.close()
                t2_done.set()
            except BaseException as e:
                t2_err.append(e)
                t2_done.set()

        th = threading.Thread(target=run_disjoint_t2)
        th.start()
        self.assertTrue(t2_done.wait(timeout=0.5), "Disjoint row update blocked by coarse lock!")
        th.join()
        self.assertEqual(t2_err, [])
        c1.execute("ROLLBACK")
        c1.close()

        # 2. 2-way deadlock (T1 <-> T2) detected in < 300ms
        barrier2 = threading.Barrier(2)
        outcomes2: list[str] = []
        mu = threading.Lock()

        def worker_2way(first_id: int, second_id: int):
            conn = db.connect()
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE items SET v = v + 1 WHERE id = {first_id}")
                barrier2.wait(timeout=2.0)
                t0 = time.perf_counter()
                conn.execute(f"UPDATE items SET v = v + 1 WHERE id = {second_id}")
                conn.execute("COMMIT")
                with mu:
                    outcomes2.append("COMMIT")
                _ = t0
            except DeadlockError:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.assertLess(elapsed_ms, 300.0, f"Deadlock detection took {elapsed_ms:.1f}ms >= 300ms")
                with mu:
                    outcomes2.append("DEADLOCK")
            finally:
                conn.close()

        t_a = threading.Thread(target=worker_2way, args=(1, 2))
        t_b = threading.Thread(target=worker_2way, args=(2, 1))
        t_a.start()
        t_b.start()
        t_a.join(timeout=3.0)
        t_b.join(timeout=3.0)
        self.assertEqual(sorted(outcomes2), ["COMMIT", "DEADLOCK"])

        # 3. 3-way deadlock cycle (T1 -> T2 -> T3 -> T1) detected in < 300ms
        barrier3 = threading.Barrier(3)
        outcomes3: list[str] = []

        def worker_3way(hold_id: int, want_id: int):
            conn = db.connect()
            t0 = 0.0
            try:
                conn.execute("BEGIN")
                conn.execute(f"SELECT * FROM items WHERE id = {hold_id} FOR UPDATE")
                barrier3.wait(timeout=2.0)
                t0 = time.perf_counter()
                conn.execute(f"UPDATE items SET v = v + 10 WHERE id = {want_id}")
                conn.execute("COMMIT")
                with mu:
                    outcomes3.append("COMMIT")
            except DeadlockError:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.assertLess(elapsed_ms, 300.0)
                with mu:
                    outcomes3.append("DEADLOCK")
            finally:
                conn.close()

        threads3 = [
            threading.Thread(target=worker_3way, args=(1, 2)),
            threading.Thread(target=worker_3way, args=(2, 3)),
            threading.Thread(target=worker_3way, args=(3, 1)),
        ]
        for t in threads3:
            t.start()
        for t in threads3:
            t.join(timeout=3.0)
        self.assertIn("DEADLOCK", outcomes3)
        self.assertEqual(outcomes3.count("COMMIT"), 2)
        db.close()

    def test_serializable_write_skew_prevention_and_disjoint_serializable_commits(self):
        db = Database()
        s = db.connect()
        s.execute("CREATE TABLE doctors (id INT PRIMARY KEY, dept TEXT, on_call INT)")
        s.execute("INSERT INTO doctors VALUES (1, 'ER', 1), (2, 'ER', 1), (3, 'ICU', 1), (4, 'ICU', 1)")
        s.close()

        # 1. Classic Doctor On-Call Write Skew MUST abort second committer with SerializationError!
        t1 = db.connect()
        t2 = db.connect()
        t1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(t1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(2,)])
        self.assertEqual(t2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(2,)])

        t1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        t2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")

        t1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            t2.execute("COMMIT")

        chk = db.connect()
        self.assertEqual(
            chk.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows,
            [(1,)],
        )

        # 2. Disjoint SERIALIZABLE transactions (ER vs ICU) MUST both commit!
        d1 = db.connect()
        d2 = db.connect()
        d1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        d2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")

        self.assertEqual(d1.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ER' AND on_call = 1").rows, [(1,)])
        self.assertEqual(d2.execute("SELECT COUNT(*) FROM doctors WHERE dept = 'ICU' AND on_call = 1").rows, [(2,)])

        d1.execute("UPDATE doctors SET on_call = 1 WHERE id = 1")
        d2.execute("UPDATE doctors SET on_call = 0 WHERE id = 3")

        d1.execute("COMMIT")
        d2.execute("COMMIT")

        self.assertEqual(chk.execute("SELECT on_call FROM doctors WHERE id = 1").rows, [(1,)])
        self.assertEqual(chk.execute("SELECT on_call FROM doctors WHERE id = 3").rows, [(0,)])

        t1.close()
        t2.close()
        d1.close()
        d2.close()
        chk.close()
        db.close()

    def test_secondary_index_sla_15k_rows_and_wal_persistence(self):
        with tempfile.TemporaryDirectory() as tmp:
            wal_file = os.path.join(tmp, "engine.wal")
            db = Database(wal_path=wal_file)
            c = db.connect()
            c.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT NOT NULL, val INT)")

            # Batch insert 15,000 rows
            c.execute("BEGIN")
            batch_size = 500
            for base in range(0, 15_000, batch_size):
                tuples = ", ".join(
                    f"({i}, 'cat_{i % 300}', {i * 10})"
                    for i in range(base, base + batch_size)
                )
                c.execute(f"INSERT INTO items VALUES {tuples}")
            c.execute("COMMIT")

            c.execute("CREATE INDEX idx_cat ON items (category)")

            # Benchmark 200 indexed equality queries -> SLA < 150ms
            t0 = time.perf_counter()
            for q in range(200):
                res = c.execute(f"SELECT id, val FROM items WHERE category = 'cat_{q % 300}'")
                self.assertEqual(len(res.rows), 50)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 150.0, f"Index query SLA exceeded: {elapsed_ms:.2f}ms >= 150ms")

            # Rolled-back and uncommitted changes must keep index consistent and never persist in WAL
            c.execute("BEGIN")
            c.execute("INSERT INTO items VALUES (99999, 'cat_rolled_back', 1)")
            c.execute("ROLLBACK")

            c_uncommitted = db.connect()
            c_uncommitted.execute("BEGIN")
            c_uncommitted.execute("INSERT INTO items VALUES (88888, 'cat_uncommitted', 2)")
            # Close database without committing c_uncommitted
            c.close()
            db.close()

            # Reopen from WAL and verify committed rows & secondary index survive while uncommitted/rolled-back do not
            db2 = Database(wal_path=wal_file)
            c2 = db2.connect()
            self.assertEqual(c2.execute("SELECT COUNT(*) FROM items").rows, [(15_000,)])
            self.assertEqual(c2.execute("SELECT id FROM items WHERE category = 'cat_rolled_back'").rows, [])
            self.assertEqual(c2.execute("SELECT id FROM items WHERE category = 'cat_uncommitted'").rows, [])
            self.assertEqual(len(c2.execute("SELECT id, val FROM items WHERE category = 'cat_42'").rows), 50)
            c2.close()
            db2.close()


if __name__ == "__main__":
    unittest.main()
