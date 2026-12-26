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


class TestSQLAndThreeValuedLogic(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.c = self.db.connect()
        self.c.execute(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL, score FLOAT, grp TEXT)"
        )
        self.c.execute(
            "INSERT INTO t (id, name, score, grp) VALUES "
            "(1, 'Alice', 90.5, 'A'), (2, 'Bob', NULL, 'A'), "
            "(3, 'Cara', 70, 'B'), (4, 'Dan', NULL, NULL)"
        )

    def tearDown(self):
        try:
            self.c.close()
            self.db.close()
        except Exception:
            pass

    def test_select_expr_null_logic_and_order_limit(self):
        res = self.c.execute("SELECT id, name, score, grp FROM t ORDER BY id")
        self.assertEqual(res.columns, ["id", "name", "score", "grp"])
        self.assertEqual(len(res.rows), 4)
        self.assertEqual(res.rows[0], (1, "Alice", 90.5, "A"))
        self.assertEqual(res.rowcount, 4)

        # three-valued logic
        self.assertEqual(self.c.execute("SELECT id FROM t WHERE score = NULL").rows, [])
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE score IS NULL ORDER BY id").rows],
            [2, 4],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE score IS NOT NULL ORDER BY id").rows],
            [1, 3],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute(
                "SELECT id FROM t WHERE score > 80 OR score IS NULL ORDER BY id").rows],
            [1, 2, 4],
        )
        self.assertEqual(
            self.c.execute("SELECT id FROM t WHERE score > 80 AND score IS NULL").rows, []
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE id IN (1, 3) ORDER BY id").rows],
            [1, 3],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE id IN (1, NULL) ORDER BY id").rows],
            [1],
        )
        self.assertEqual(
            self.c.execute("SELECT id FROM t WHERE id NOT IN (1, NULL)").rows, []
        )
        self.assertEqual(
            [r[0] for r in self.c.execute(
                "SELECT id FROM t WHERE score BETWEEN 70 AND 95 ORDER BY id").rows],
            [1, 3],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE name LIKE 'A%' ORDER BY id").rows],
            [1],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE name LIKE '_ob' ORDER BY id").rows],
            [2],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute(
                "SELECT id FROM t WHERE name NOT LIKE 'A%' ORDER BY id").rows],
            [2, 3, 4],
        )
        self.assertEqual(
            [r[0] for r in self.c.execute("SELECT id FROM t WHERE NOT (id = 1) ORDER BY id").rows],
            [2, 3, 4],
        )
        res = self.c.execute(
            "SELECT NULL AND FALSE, NULL OR TRUE, NOT NULL, NULL = NULL FROM t WHERE id = 1"
        )
        self.assertEqual(res.rows[0], (False, True, None, None))

        res = self.c.execute(
            "SELECT id, score * 2 + 1 AS doubled FROM t WHERE id = 1"
        )
        self.assertEqual(res.columns, ["id", "doubled"])
        self.assertEqual(res.rows, [(1, 182.0)])

        # DISTINCT
        res = self.c.execute("SELECT DISTINCT grp FROM t ORDER BY grp")
        self.assertEqual([r[0] for r in res.rows], [None, "A", "B"])

        # ORDER BY alias, LIMIT, OFFSET
        res = self.c.execute(
            "SELECT grp, COUNT(*) AS cnt FROM t GROUP BY grp ORDER BY cnt DESC, grp ASC LIMIT 2 OFFSET 0"
        )
        self.assertEqual(res.columns, ["grp", "cnt"])
        self.assertEqual(res.rows, [("A", 2), (None, 1)])
        res = self.c.execute("SELECT id FROM t ORDER BY id DESC LIMIT 1 OFFSET 1")
        self.assertEqual(res.rows, [(3,)])

    def test_aggregates_group_having_and_nulls(self):
        res = self.c.execute(
            "SELECT COUNT(*), COUNT(score), SUM(score), AVG(score), MIN(score), MAX(score) FROM t"
        )
        self.assertEqual(res.rows, [(4, 2, 160.5, 80.25, 70.0, 90.5)])

        res = self.c.execute(
            "SELECT grp, COUNT(*), SUM(score) FROM t GROUP BY grp ORDER BY grp"
        )
        self.assertEqual(res.rows, [(None, 1, None), ("A", 2, 90.5), ("B", 1, 70.0)])

        res = self.c.execute(
            "SELECT grp, COUNT(*) AS cnt FROM t GROUP BY grp HAVING COUNT(*) > 1"
        )
        self.assertEqual(res.rows, [("A", 2)])

        # Aggregate over zero rows still produces one row.
        res = self.c.execute(
            "SELECT COUNT(*), COUNT(score), SUM(score), AVG(score), MIN(score), MAX(score) "
            "FROM t WHERE id > 999"
        )
        self.assertEqual(res.rows, [(0, 0, None, None, None, None)])

        # NULLs grouped together; aggregation ignores NULL.
        res = self.c.execute(
            "SELECT COUNT(*), COUNT(score), COUNT(DISTINCT grp) FROM t WHERE score IS NULL"
        )
        self.assertEqual(res.rows, [(2, 0, 1)])

    def test_update_delete_constraints_syntax(self):
        self.c.execute("UPDATE t SET score = score + 5 WHERE grp = 'B'")
        self.assertEqual(self.c.execute("SELECT score FROM t WHERE id = 3").rows, [(75.0,)])
        # arithmetic with NULL stays NULL
        self.c.execute("UPDATE t SET score = score * 2 WHERE id = 2")
        self.assertEqual(self.c.execute("SELECT score FROM t WHERE id = 2").rows, [(None,)])

        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO t VALUES (1, 'Dup', 1, 'A')")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO t VALUES (9, NULL, 1, 'A')")
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO t VALUES (9, 'NoPk', 1, 'A'), (1, 'Dup2', 2, 'B')")
        # Multi-row insert must be atomic: id=9 was not persisted.
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM t WHERE id = 9").rows, [(0,)])
        with self.assertRaises(DatabaseError):
            self.c.execute("INSERT INTO t (id, unknown_col) VALUES (9, 1)")
        with self.assertRaises(SyntaxErrorDB):
            self.c.execute("SELEC * FROM t")
        with self.assertRaises(DatabaseError):
            self.c.execute("SELECT nope FROM t")

        deleted = self.c.execute("DELETE FROM t WHERE grp IS NULL")
        self.assertEqual(deleted.rowcount, 1)
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM t").rows, [(3,)])
        updated = self.c.execute("UPDATE t SET name = name WHERE id = 999")
        self.assertEqual(updated.rowcount, 0)

    def test_joins(self):
        self.c.execute("CREATE TABLE orders (oid INT PRIMARY KEY, uid INT, total INT)")
        self.c.execute(
            "INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50), (12, 3, 70), (13, 99, 5)"
        )
        res = self.c.execute(
            "SELECT t.name, o.total FROM t INNER JOIN orders o ON t.id = o.uid ORDER BY o.oid"
        )
        self.assertEqual(res.rows, [("Alice", 100), ("Alice", 50), ("Cara", 70)])

        res = self.c.execute(
            "SELECT t.name, o.total FROM t LEFT JOIN orders o ON t.id = o.uid ORDER BY t.id, o.oid"
        )
        self.assertEqual(
            res.rows,
            [("Alice", 100), ("Alice", 50), ("Bob", None), ("Cara", 70), ("Dan", None)],
        )
        res = self.c.execute(
            "SELECT a.name, b.name FROM t a INNER JOIN t b ON a.id = b.id + 1 ORDER BY a.id"
        )
        self.assertEqual(res.rows, [("Bob", "Alice"), ("Cara", "Bob"), ("Dan", "Cara")])


class TestMVCCAndSavepoints(unittest.TestCase):
    def test_snapshot_isolation_and_read_your_own_writes(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE acc (id INT PRIMARY KEY, bal INT)")
        c1.execute("INSERT INTO acc VALUES (1, 100), (2, 200), (4, 400)")

        c1.execute("BEGIN")
        self.assertEqual(c1.execute("SELECT id, bal FROM acc ORDER BY id").rows,
                         [(1, 100), (2, 200), (4, 400)])

        # T2 commits changes after T1's snapshot; T1 must not see them.
        c2.execute("UPDATE acc SET bal = 150 WHERE id = 1")
        c2.execute("INSERT INTO acc VALUES (3, 300)")
        c2.execute("DELETE FROM acc WHERE id = 2")

        self.assertEqual(c1.execute("SELECT id, bal FROM acc ORDER BY id").rows,
                         [(1, 100), (2, 200), (4, 400)])
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 1").rows, [(100,)])

        # Read-your-own-writes on an untouched row.
        c1.execute("UPDATE acc SET bal = 450 WHERE id = 4")
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 4").rows, [(450,)])
        self.assertEqual(c2.execute("SELECT bal FROM acc WHERE id = 4").rows, [(400,)])

        # Nested savepoints.
        c1.execute("SAVEPOINT s1")
        c1.execute("UPDATE acc SET bal = 999 WHERE id = 4")
        c1.execute("SAVEPOINT s2")
        c1.execute("INSERT INTO acc VALUES (5, 500)")
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 4").rows, [(999,)])
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM acc").rows, [(4,)])
        c1.execute("ROLLBACK TO SAVEPOINT s2")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM acc").rows, [(3,)])
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 4").rows, [(999,)])
        c1.execute("ROLLBACK TO s1")
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 4").rows, [(450,)])
        with self.assertRaises(DatabaseError):
            c1.execute("ROLLBACK TO SAVEPOINT s2")
        c1.execute("RELEASE SAVEPOINT s1")
        c1.execute("COMMIT")

        # Final committed state.
        self.assertEqual(c2.execute("SELECT id, bal FROM acc ORDER BY id").rows,
                         [(1, 150), (3, 300), (4, 450)])
        c1.close()
        c2.close()
        db.close()

    def test_savepoint_insert_rollback_and_commit(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE sp (id INT PRIMARY KEY, v TEXT)")
        c.execute("BEGIN")
        c.execute("INSERT INTO sp VALUES (1, 'a')")
        c.execute("SAVEPOINT s1")
        c.execute("INSERT INTO sp VALUES (2, 'b')")
        c.execute("SAVEPOINT s2")
        c.execute("INSERT INTO sp VALUES (3, 'c')")
        c.execute("ROLLBACK TO s2")
        self.assertEqual(c.execute("SELECT id FROM sp ORDER BY id").rows, [(1,), (2,)])
        c.execute("INSERT INTO sp VALUES (4, 'd')")
        c.execute("ROLLBACK TO SAVEPOINT s1")
        self.assertEqual(c.execute("SELECT id FROM sp ORDER BY id").rows, [(1,)])
        c.execute("INSERT INTO sp VALUES (5, 'e')")
        c.execute("RELEASE SAVEPOINT s1")
        c.execute("COMMIT")
        self.assertEqual(c.execute("SELECT id FROM sp ORDER BY id").rows, [(1,), (5,)])
        # rolled back rows stayed gone after commit
        c.execute("BEGIN")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM sp").rows, [(2,)])
        c.execute("ROLLBACK")
        c.close()
        db.close()

    def test_first_committer_wins_write_write_conflict(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE acc (id INT PRIMARY KEY, bal INT)")
        c1.execute("INSERT INTO acc VALUES (1, 100), (2, 100)")

        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE acc SET bal = 110 WHERE id = 1")
        result = {}

        def t2():
            try:
                c2.execute("UPDATE acc SET bal = 120 WHERE id = 1")
                c2.execute("COMMIT")
                result["ok"] = True
            except SerializationError as e:
                result["err"] = e

        th = threading.Thread(target=t2)
        th.start()
        time.sleep(0.1)
        self.assertTrue(th.is_alive(), "T2 should wait for T1's row lock")
        c1.execute("COMMIT")
        th.join(3)
        self.assertFalse(th.is_alive(), "T2 should finish after T1 commits")
        self.assertIn("err", result)
        self.assertIsInstance(result["err"], SerializationError)
        self.assertNotIn("ok", result)
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 1").rows, [(110,)])
        # Transaction was auto-rolled back: COMMIT is a no-op and value is unchanged.
        c2.execute("COMMIT")
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 1").rows, [(110,)])

        # If first writer rolls back, the waiting writer can commit its update.
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE acc SET bal = 200 WHERE id = 2")
        result2 = {}

        def t2b():
            try:
                c2.execute("UPDATE acc SET bal = 250 WHERE id = 2")
                c2.execute("COMMIT")
                result2["ok"] = True
            except Exception as e:
                result2["err"] = e

        th2 = threading.Thread(target=t2b)
        th2.start()
        time.sleep(0.1)
        self.assertTrue(th2.is_alive())
        c1.execute("ROLLBACK")
        th2.join(3)
        self.assertFalse(th2.is_alive())
        self.assertIn("ok", result2, f"unexpected error: {result2.get('err')}")
        self.assertEqual(c1.execute("SELECT bal FROM acc WHERE id = 2").rows, [(250,)])
        c1.close()
        c2.close()
        db.close()


class TestRowLocksDeadlocksAndSerializable(unittest.TestCase):
    def _setup(self, n=3):
        db = Database()
        for i in range(n):
            c = db.connect()
            if i == 0:
                c.execute("CREATE TABLE dl (id INT PRIMARY KEY, v INT)")
                c.execute(
                    "INSERT INTO dl VALUES " + ", ".join(f"({j}, 0)" for j in range(1, n + 1))
                )
        conns = [db.connect() for _ in range(n)]
        return db, conns

    def test_disjoint_row_update_not_blocked_by_for_update_lock(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        c1.execute("INSERT INTO items VALUES (1, 10), (2, 20)")

        c1.execute("BEGIN")
        c1.execute("SELECT * FROM items WHERE id = 1 FOR UPDATE")
        start = time.perf_counter()
        c2.execute("UPDATE items SET v = 21 WHERE id = 2")
        c2.execute("COMMIT")
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 0.2, f"disjoint update blocked: {elapsed * 1000:.1f}ms")
        self.assertEqual(c2.execute("SELECT v FROM items WHERE id = 2").rows, [(21,)])
        # T1 still holds its lock until commit; its own view is unchanged.
        c1.execute("UPDATE items SET v = 11 WHERE id = 1")
        c1.execute("COMMIT")
        self.assertEqual(c1.execute("SELECT id, v FROM items ORDER BY id").rows, [(1, 11), (2, 21)])
        c1.close()
        c2.close()
        db.close()

    def test_two_transaction_deadlock_detected_fast(self):
        db, (c1, c2) = self._setup(2)
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("SELECT * FROM dl WHERE id = 1 FOR UPDATE")
        c2.execute("SELECT * FROM dl WHERE id = 2 FOR UPDATE")

        errors = {}

        def waiter():
            try:
                c1.execute("SELECT * FROM dl WHERE id = 2 FOR UPDATE")
                c1.execute("COMMIT")
            except Exception as e:
                errors["c1"] = e

        th = threading.Thread(target=waiter)
        th.start()
        # Give waiter time to block on T2's row lock.
        deadline = time.time() + 1.0
        while not db.waiting and time.time() < deadline:
            time.sleep(0.002)
        self.assertTrue(db.waiting, "first waiter should be waiting")

        start = time.perf_counter()
        victim_err = None
        try:
            c2.execute("SELECT * FROM dl WHERE id = 1 FOR UPDATE")
            c2.execute("COMMIT")
        except DeadlockError as e:
            victim_err = e
        elapsed = time.perf_counter() - start
        self.assertIsInstance(victim_err, DeadlockError, "cycle creator should be victim")
        self.assertLess(elapsed, 0.3, f"deadlock detection too slow: {elapsed * 1000:.1f}ms")
        th.join(3)
        self.assertFalse(th.is_alive())
        self.assertNotIn("c1", errors, f"survivor failed: {errors.get('c1')}")
        # Victim was auto-rolled back and can start a new transaction.
        c2.execute("BEGIN")
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM dl").rows, [(2,)])
        c2.execute("ROLLBACK")
        for c in (c1, c2):
            c.close()
        db.close()

    def test_three_transaction_deadlock_detected_fast(self):
        db = Database()
        cs = [db.connect() for _ in range(3)]
        cs[0].execute("CREATE TABLE dl (id INT PRIMARY KEY, v INT)")
        cs[0].execute("INSERT INTO dl VALUES (1,0),(2,0),(3,0)")
        for c in cs:
            c.execute("BEGIN")
        cs[0].execute("SELECT * FROM dl WHERE id = 1 FOR UPDATE")
        cs[1].execute("SELECT * FROM dl WHERE id = 2 FOR UPDATE")
        cs[2].execute("SELECT * FROM dl WHERE id = 3 FOR UPDATE")

        errors = {}

        def run(idx, target):
            try:
                cs[idx].execute(f"SELECT * FROM dl WHERE id = {target} FOR UPDATE")
                cs[idx].execute("COMMIT")
            except Exception as e:
                errors[idx] = e

        t0 = threading.Thread(target=run, args=(0, 2))
        t0.start()
        deadline = time.time() + 1.0
        while len(db.waiting) < 1 and time.time() < deadline:
            time.sleep(0.002)
        t1 = threading.Thread(target=run, args=(1, 3))
        t1.start()
        deadline = time.time() + 1.0
        while len(db.waiting) < 2 and time.time() < deadline:
            time.sleep(0.002)

        start = time.perf_counter()
        victim_err = None
        try:
            cs[2].execute("SELECT * FROM dl WHERE id = 1 FOR UPDATE")
            cs[2].execute("COMMIT")
        except DeadlockError as e:
            victim_err = e
        elapsed = time.perf_counter() - start
        self.assertIsInstance(victim_err, DeadlockError)
        self.assertLess(elapsed, 0.3, f"3-cycle detection too slow: {elapsed * 1000:.1f}ms")
        t0.join(3)
        t1.join(3)
        self.assertFalse(t0.is_alive() or t1.is_alive())
        self.assertNotIn(0, errors, f"survivor 0 failed: {errors.get(0)}")
        self.assertNotIn(1, errors, f"survivor 1 failed: {errors.get(1)}")
        for c in cs:
            c.close()
        db.close()


class TestSerializableWriteSkew(unittest.TestCase):
    def test_write_skew_on_call_prevented(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        c1.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)")

        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")

        remaining = c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows[0][0]
        self.assertGreaterEqual(remaining, 1, "at least one doctor must remain on call")
        self.assertEqual(
            c1.execute("SELECT id, on_call FROM doctors ORDER BY id").rows,
            [(1, 0), (2, 1)],
        )
        # Loser was rolled back and is usable again.
        c2.execute("BEGIN")
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors").rows, [(2,)])
        c2.execute("ROLLBACK")
        c1.close()
        c2.close()
        db.close()

    def test_disjoint_serializable_transactions_both_commit(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE items (id INT PRIMARY KEY, cat TEXT, val INT)")
        c1.execute("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20)")

        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT val FROM items WHERE cat = 'a'").rows, [(10,)])
        self.assertEqual(c2.execute("SELECT val FROM items WHERE cat = 'b'").rows, [(20,)])
        c1.execute("UPDATE items SET val = 11 WHERE id = 1")
        c2.execute("UPDATE items SET val = 21 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        self.assertEqual(
            c1.execute("SELECT id, val FROM items ORDER BY id").rows,
            [(1, 11), (2, 21)],
        )
        c1.close()
        c2.close()
        db.close()

    def test_serializable_disjoint_tables_both_commit(self):
        db = Database()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("CREATE TABLE a (id INT PRIMARY KEY, x INT)")
        c1.execute("CREATE TABLE b (id INT PRIMARY KEY, y INT)")
        c1.execute("INSERT INTO a VALUES (1, 1)")
        c1.execute("INSERT INTO b VALUES (1, 1)")
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT x FROM a WHERE id = 1")
        c2.execute("SELECT y FROM b WHERE id = 1")
        c1.execute("UPDATE a SET x = 2 WHERE id = 1")
        c2.execute("UPDATE b SET y = 2 WHERE id = 1")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        self.assertEqual(c1.execute("SELECT x FROM a").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT y FROM b").rows, [(2,)])
        c1.close()
        c2.close()
        db.close()


class TestIndexSLAAndWAL(unittest.TestCase):
    def test_index_query_sla_and_mutation_consistency(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        c.execute("BEGIN")
        batch = 250
        total = 15000
        for start in range(0, total, batch):
            values = []
            for i in range(start, min(total, start + batch)):
                values.append(f"({i + 1}, 'cat{i % 100}', {i})")
            c.execute("INSERT INTO items VALUES " + ", ".join(values))
        c.execute("COMMIT")
        c.execute("CREATE INDEX idx_cat ON items (category)")

        start = time.perf_counter()
        for q in range(200):
            cat = f"cat{q % 100}"
            res = c.execute(f"SELECT id, val FROM items WHERE category = '{cat}'")
            if len(res.rows) != 150:
                self.fail(f"expected 150 rows for {cat}, got {len(res.rows)}")
        elapsed_ms = (time.perf_counter() - start) * 1000
        self.assertLess(elapsed_ms, 150, f"indexed query SLA exceeded: {elapsed_ms:.1f}ms")

        # Correctness after index used on empty/unknown and combined predicates
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'missing'").rows, [])
        self.assertEqual(
            c.execute("SELECT id FROM items WHERE category = 'cat1' AND val = 1").rows,
            [(2,)],
        )

        # UPDATE changes indexed column; stale index entries must be filtered.
        c.execute("UPDATE items SET category = 'zzz' WHERE id = 1")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'cat0'").rows, [(149,)])
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'zzz'").rows, [(1,)])

        # Uncommitted update visible to self via index, invisible to others,
        # and index restored after rollback.
        c.execute("BEGIN")
        c.execute("UPDATE items SET category = 'cat0' WHERE id = 2")
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'cat0' AND id = 2").rows,
                         [(2,)])
        c.execute("ROLLBACK")
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'cat1' AND id = 2").rows,
                         [(2,)])

        # DELETE followed by query
        c.execute("DELETE FROM items WHERE id = 3")
        self.assertEqual(c.execute("SELECT id FROM items WHERE id = 3").rows, [])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'cat2'").rows, [(149,)])

        # INSERT after index creation is indexed immediately on commit.
        c.execute("INSERT INTO items VALUES (20000, 'newcat', 9)")
        self.assertEqual(c.execute("SELECT id, val FROM items WHERE category = 'newcat'").rows,
                         [(20000, 9)])
        c.close()
        db.close()

    def test_wal_persistence_crash_recovery(self):
        fd, path = tempfile.mkstemp(prefix="mvcc-wal-", suffix=".jsonl")
        os.close(fd)
        os.unlink(path)
        try:
            db = Database(wal_path=path)
            c = db.connect()
            c.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score FLOAT)")
            c.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
            c.execute("CREATE INDEX idx_name ON users (name)")
            c.execute("INSERT INTO users VALUES (1, 'Alice', 1.5), (2, 'Bob', NULL)")
            c.execute("BEGIN")
            c.execute("INSERT INTO users VALUES (3, 'Cara', 2.5)")
            c.execute("INSERT INTO notes VALUES (1, 'committed note')")
            c.execute("COMMIT")
            c.execute("BEGIN")
            c.execute("INSERT INTO users VALUES (4, 'Rolled', 0)")
            c.execute("ROLLBACK")
            c.execute("BEGIN")
            c.execute("INSERT INTO users VALUES (5, 'Uncommitted', 0)")
            # Simulate abrupt close / restart with an active uncommitted transaction.
            db.close()

            db2 = Database(wal_path=path)
            c2 = db2.connect()
            rows = c2.execute("SELECT id, name, score FROM users ORDER BY id").rows
            self.assertEqual(rows, [(1, "Alice", 1.5), (2, "Bob", None), (3, "Cara", 2.5)])
            self.assertEqual(c2.execute("SELECT COUNT(*) FROM users WHERE id IN (4, 5)").rows, [(0,)])
            self.assertEqual(c2.execute("SELECT body FROM notes").rows, [("committed note",)])
            # Index restored and still usable/correct after restart.
            self.assertEqual(
                c2.execute("SELECT id FROM users WHERE name = 'Cara'").rows, [(3,)]
            )
            # Continue writing after recovery and verify second reopen.
            c2.execute("INSERT INTO users VALUES (6, 'Dan', 3.5)")
            c2.execute("UPDATE users SET name = 'Alice2' WHERE id = 1")
            c2.execute("DELETE FROM users WHERE id = 2")
            c2.execute("COMMIT") if False else None
            c2.close()
            db2.close()

            db3 = Database(wal_path=path)
            c3 = db3.connect()
            self.assertEqual(
                c3.execute("SELECT id, name FROM users ORDER BY id").rows,
                [(1, "Alice2"), (3, "Cara"), (6, "Dan")],
            )
            self.assertEqual(c3.execute("SELECT id FROM users WHERE name = 'Alice2'").rows, [(1,)])
            self.assertEqual(c3.execute("SELECT id FROM users WHERE name = 'Bob'").rows, [])
            c3.close()
            db3.close()
        finally:
            if os.path.exists(path):
                os.unlink(path)


if __name__ == "__main__":
    unittest.main()
