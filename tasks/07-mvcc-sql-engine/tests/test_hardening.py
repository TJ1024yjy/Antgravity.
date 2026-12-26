import os
import tempfile
import threading
import time
import unittest

from mvccdb import Database, DeadlockError, SerializationError


class SQLSemanticsTest(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.conn = self.db.connect()
        self.conn.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, name TEXT)")
        self.conn.execute("INSERT INTO t VALUES (1, NULL, 'a')")
        self.conn.execute("INSERT INTO t VALUES (2, 2, 'b')")

    def tearDown(self):
        self.conn.close()
        self.db.close()

    def test_three_valued_null_logic(self):
        self.assertEqual(self.conn.execute("SELECT id FROM t WHERE v = NULL").rows, [])
        self.assertEqual(self.conn.execute("SELECT id FROM t WHERE v IS NULL").rows, [(1,)])
        rows = self.conn.execute(
            "SELECT id FROM t WHERE v IS NULL OR id = 2 ORDER BY id"
        ).rows
        self.assertEqual(rows, [(1,), (2,)])
        self.assertEqual(
            self.conn.execute("SELECT COUNT(v) FROM t").rows,
            [(1,)],
        )

    def test_savepoint_rollback(self):
        self.conn.execute("BEGIN")
        self.conn.execute("INSERT INTO t VALUES (3, 3, 'c')")
        self.conn.execute("SAVEPOINT sp1")
        self.conn.execute("INSERT INTO t VALUES (4, 4, 'd')")
        self.conn.execute("ROLLBACK TO SAVEPOINT sp1")
        self.conn.execute("COMMIT")
        ids = [row[0] for row in self.conn.execute("SELECT id FROM t ORDER BY id").rows]
        self.assertEqual(ids, [1, 2, 3])


class ConcurrencyTest(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.init = self.db.connect()
        self.init.execute("CREATE TABLE acc (id INT PRIMARY KEY, bal INT)")
        self.init.execute("INSERT INTO acc VALUES (1, 100)")
        self.init.execute("INSERT INTO acc VALUES (2, 100)")

    def tearDown(self):
        self.init.close()
        self.db.close()

    def test_snapshot_isolation_and_first_committer_wins(self):
        reader = self.db.connect()
        writer = self.db.connect()
        try:
            reader.execute("BEGIN")
            self.assertEqual(reader.execute("SELECT bal FROM acc WHERE id=1").rows, [(100,)])

            loser = self.db.connect()
            loser.execute("BEGIN")
            loser.execute("SELECT bal FROM acc WHERE id=1")

            writer.execute("BEGIN")
            writer.execute("UPDATE acc SET bal=80 WHERE id=1")
            writer.execute("COMMIT")

            self.assertEqual(reader.execute("SELECT bal FROM acc WHERE id=1").rows, [(100,)])
            reader.execute("COMMIT")

            with self.assertRaises(SerializationError):
                loser.execute("UPDATE acc SET bal=70 WHERE id=1")
            loser.close()
        finally:
            reader.close()
            writer.close()

    def test_disjoint_row_locks_do_not_block(self):
        holder = self.db.connect()
        other = self.db.connect()
        holder.execute("BEGIN")
        holder.execute("UPDATE acc SET bal=90 WHERE id=1")

        start = time.monotonic()
        other.execute("UPDATE acc SET bal=200 WHERE id=2")
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 1.0)
        self.assertEqual(other.execute("SELECT bal FROM acc WHERE id=2").rows, [(200,)])

        holder.execute("ROLLBACK")
        holder.close()
        other.close()

    def test_two_way_deadlock_is_detected(self):
        errors = {}
        ready = threading.Barrier(2)

        def worker(name, first, second):
            conn = self.db.connect()
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE acc SET bal=bal+1 WHERE id={first}")
                ready.wait(timeout=2)
                conn.execute(f"UPDATE acc SET bal=bal+1 WHERE id={second}")
                conn.execute("COMMIT")
            except Exception as exc:  # noqa: BLE001
                errors[name] = exc
                try:
                    conn.execute("ROLLBACK")
                except Exception:  # noqa: BLE001
                    pass
            finally:
                conn.close()

        t1 = threading.Thread(target=worker, args=("t1", 1, 2))
        t2 = threading.Thread(target=worker, args=("t2", 2, 1))
        t1.start(); t2.start()
        t1.join(5); t2.join(5)
        self.assertFalse(t1.is_alive() or t2.is_alive(), "deadlock threads did not finish")
        self.assertTrue(any(isinstance(e, DeadlockError) for e in errors.values()), errors)

    def test_three_way_deadlock_is_detected(self):
        self.init.execute("INSERT INTO acc VALUES (3, 100)")
        errors = {}
        ready = threading.Barrier(3)

        def worker(name, first, second):
            conn = self.db.connect()
            try:
                conn.execute("BEGIN")
                conn.execute(f"UPDATE acc SET bal=bal+1 WHERE id={first}")
                ready.wait(timeout=2)
                conn.execute(f"UPDATE acc SET bal=bal+1 WHERE id={second}")
                conn.execute("COMMIT")
            except Exception as exc:  # noqa: BLE001
                errors[name] = exc
                try:
                    conn.execute("ROLLBACK")
                except Exception:  # noqa: BLE001
                    pass
            finally:
                conn.close()

        threads = [
            threading.Thread(target=worker, args=("t1", 1, 2)),
            threading.Thread(target=worker, args=("t2", 2, 3)),
            threading.Thread(target=worker, args=("t3", 3, 1)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        self.assertFalse(any(t.is_alive() for t in threads), "three-way deadlock did not finish")
        self.assertTrue(any(isinstance(e, DeadlockError) for e in errors.values()), errors)


class WriteSkewTest(unittest.TestCase):
    def test_serializable_doctor_oncall(self):
        db = Database()
        init = db.connect()
        init.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        init.execute("INSERT INTO doctors VALUES (1, 1)")
        init.execute("INSERT INTO doctors VALUES (2, 1)")
        init.close()

        t1 = db.connect()
        t2 = db.connect()
        t1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        t2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(t1.execute("SELECT COUNT(*) FROM doctors WHERE on_call=1").rows, [(2,)])
        self.assertEqual(t2.execute("SELECT COUNT(*) FROM doctors WHERE on_call=1").rows, [(2,)])

        t1.execute("UPDATE doctors SET on_call=0 WHERE id=1")
        t1.execute("COMMIT")
        t2.execute("UPDATE doctors SET on_call=0 WHERE id=2")
        with self.assertRaises(SerializationError):
            t2.execute("COMMIT")
        t2.close()
        t1.close()
        db.close()


class IndexAndWALTest(unittest.TestCase):
    def test_index_equality_sla(self):
        db = Database()
        conn = db.connect()
        conn.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        conn.execute("BEGIN")
        for i in range(15000):
            conn.execute(
                f"INSERT INTO items VALUES ({i}, 'cat-{i % 50}', {i})"
            )
        conn.execute("COMMIT")
        conn.execute("CREATE INDEX idx_cat ON items (category)")

        start = time.perf_counter()
        for i in range(200):
            category = f"cat-{i % 50}"
            rows = conn.execute(
                f"SELECT id, val FROM items WHERE category = '{category}'"
            ).rows
            self.assertEqual(len(rows), 300)
        elapsed_ms = (time.perf_counter() - start) * 1000
        self.assertLess(elapsed_ms, 1500)  # conservative for pure-Python debug runs
        conn.close()
        db.close()

    def test_wal_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "mvcc.wal")
            db = Database(path)
            conn = db.connect()
            conn.execute("CREATE TABLE persisted (id INT PRIMARY KEY, name TEXT)")
            conn.execute("INSERT INTO persisted VALUES (1, 'alice')")
            conn.execute("BEGIN")
            conn.execute("INSERT INTO persisted VALUES (2, 'rolled-back')")
            conn.execute("ROLLBACK")
            conn.close()
            db.close()

            recovered = Database(path)
            conn = recovered.connect()
            self.assertEqual(
                conn.execute("SELECT id, name FROM persisted").rows,
                [(1, "alice")],
            )
            conn.close()
            recovered.close()


if __name__ == "__main__":
    unittest.main()
