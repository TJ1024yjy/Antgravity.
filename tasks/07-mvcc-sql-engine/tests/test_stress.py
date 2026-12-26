"""Comprehensive self-tests for mvccdb: SQL semantics, 3VL, MVCC, savepoints,
row-level locking, Wait-For-Graph deadlock detection, serializable write-skew
prevention, index SLA and WAL persistence."""
import os
import tempfile
import threading
import time
import unittest

from mvccdb import (Database, DatabaseError, DeadlockError,
                    SerializationError, SyntaxErrorDB)


def _setup_db(*create_stmts):
    db = Database()
    c = db.connect()
    for s in create_stmts:
        c.execute(s)
    return db, c


class TestSQLSemantics(unittest.TestCase):
    def test_smoke_compat(self):
        db = Database()
        conn = db.connect()
        conn.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO users VALUES (1, 'Alice')")
        conn.execute("INSERT INTO users VALUES (2, 'Bob')")
        res = conn.execute("SELECT id, name FROM users")
        self.assertEqual(res.columns, ["id", "name"])
        self.assertEqual(res.rows, [(1, "Alice"), (2, "Bob")])
        self.assertEqual(res.rowcount, 2)
        conn.close()
        db.close()

    def test_insert_multi_row_and_columns(self):
        db, c = _setup_db("CREATE TABLE t (a INT, b TEXT, c FLOAT)")
        c.execute("INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y')")
        res = c.execute("SELECT a, b, c FROM t")
        self.assertEqual(res.rows, [(1, "x", None), (2, "y", None)])
        c.execute("INSERT INTO t VALUES (3, 'z', 1.5)")
        self.assertEqual(c.execute("SELECT c FROM t WHERE a = 3").rows, [(1.5,)])

    def test_primary_key_duplicate_and_null(self):
        db, c = _setup_db("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        c.execute("INSERT INTO t VALUES (1, 'a')")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO t VALUES (1, 'b')")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO t VALUES (NULL, 'c')")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t").rows, [(1,)])

    def test_not_null_violation(self):
        db, c = _setup_db("CREATE TABLE t (id INT, v TEXT NOT NULL)")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO t VALUES (1, NULL)")
        c.execute("INSERT INTO t VALUES (1, 'ok')")
        with self.assertRaises(DatabaseError):
            c.execute("UPDATE t SET v = NULL WHERE id = 1")

    def test_three_valued_logic(self):
        db, c = _setup_db("CREATE TABLE t (a INT)")
        c.execute("INSERT INTO t VALUES (1), (NULL), (5)")
        # NULL = NULL is UNKNOWN -> no match
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a = NULL").rows, [(0,)])
        # NULL < 5 unknown
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a < 5").rows, [(1,)])
        # IS NULL / IS NOT NULL
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a IS NULL").rows, [(1,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a IS NOT NULL").rows, [(2,)])
        # NULL AND FALSE -> FALSE; NULL OR TRUE -> TRUE; NOT NULL -> UNKNOWN
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a IS NULL AND 1 = 2").rows, [(0,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a IS NULL OR 1 = 1").rows, [(3,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE NOT (a IS NULL)").rows, [(2,)])
        # NULL != 1 unknown -> only 1 matches
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a != 1").rows, [(1,)])
        # arithmetic with NULL -> NULL
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a + 1 IS NULL").rows, [(1,)])
        # IN with NULL element
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a IN (1, NULL)").rows, [(1,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a NOT IN (1, NULL)").rows, [(0,)])
        # BETWEEN
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a BETWEEN 1 AND 5").rows, [(2,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE a NOT BETWEEN 1 AND 5").rows, [(0,)])

    def test_like(self):
        db, c = _setup_db("CREATE TABLE t (s TEXT)")
        for v in ("hello", "hallo", "hell", "hel lo", "hexxo"):
            c.execute("INSERT INTO t VALUES (%s)" % repr(v).replace('"', "'"))
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE s LIKE 'he%lo'").rows, [(2,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE s LIKE 'he_lo'").rows, [(1,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE s LIKE 'hell'").rows, [(1,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE s NOT LIKE 'he%'").rows, [(1,)])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t WHERE s LIKE '% lo'").rows, [(1,)])

    def test_aggregates(self):
        db, c = _setup_db("CREATE TABLE t (g TEXT, v INT)")
        c.execute("INSERT INTO t VALUES ('a', 1), ('a', 2), ('a', NULL), ('b', NULL)")
        self.assertEqual(c.execute("SELECT COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) FROM t").rows,
                         [(4, 2, 3, 1.5, 1, 2)])
        self.assertEqual(c.execute("SELECT g, COUNT(*), COUNT(v), SUM(v) FROM t GROUP BY g ORDER BY g").rows,
                         [("a", 3, 2, 3), ("b", 1, 0, None)])
        # aggregates over empty set
        self.assertEqual(c.execute("SELECT COUNT(*), SUM(v), MIN(v) FROM t WHERE 1 = 2").rows,
                         [(0, None, None)])
        # HAVING
        self.assertEqual(c.execute("SELECT g FROM t GROUP BY g HAVING COUNT(v) > 0").rows, [("a",)])
        # AVG returns float
        self.assertEqual(c.execute("SELECT AVG(v) FROM t").rows, [(1.5,)])

    def test_order_limit_offset_distinct(self):
        db, c = _setup_db("CREATE TABLE t (a INT)")
        for v in (3, 1, 3, 2, None, 1):
            c.execute(f"INSERT INTO t VALUES ({'NULL' if v is None else v})")
        self.assertEqual(c.execute("SELECT DISTINCT a FROM t ORDER BY a").rows,
                         [(1,), (2,), (3,), (None,)])
        self.assertEqual(c.execute("SELECT a FROM t ORDER BY a DESC LIMIT 2").rows,
                         [(None,), (3,)])
        self.assertEqual(c.execute("SELECT a FROM t ORDER BY a LIMIT 2 OFFSET 1").rows,
                         [(1,), (2,)])
        self.assertEqual(c.execute("SELECT a FROM t ORDER BY a LIMIT 1, 2").rows,
                         [(1,), (2,)])

    def test_join(self):
        db, c = _setup_db(
            "CREATE TABLE a (id INT PRIMARY KEY, name TEXT)",
            "CREATE TABLE b (id INT PRIMARY KEY, aid INT, val INT)",
        )
        c.execute("INSERT INTO a VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        c.execute("INSERT INTO b VALUES (10, 1, 100), (11, 1, 101), (12, 2, 200)")
        res = c.execute(
            "SELECT a.name, b.val FROM a INNER JOIN b ON a.id = b.aid "
            "ORDER BY a.name, b.val")
        self.assertEqual(res.rows, [("x", 100), ("x", 101), ("y", 200)])
        res = c.execute(
            "SELECT a.name, b.val FROM a LEFT JOIN b ON a.id = b.aid "
            "ORDER BY a.name")
        self.assertEqual(res.rows, [("x", 100), ("x", 101), ("y", 200), ("z", None)])
        res = c.execute("SELECT COUNT(*) FROM a INNER JOIN b ON a.id = b.aid WHERE b.val > 100")
        self.assertEqual(res.rows, [(2,)])

    def test_update_delete_rowcount(self):
        db, c = _setup_db("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        c.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        self.assertEqual(c.execute("UPDATE t SET v = v + 1 WHERE v >= 20").rowcount, 2)
        self.assertEqual(c.execute("SELECT v FROM t WHERE id = 2").rows, [(21,)])
        self.assertEqual(c.execute("DELETE FROM t WHERE id = 1").rowcount, 1)
        self.assertEqual(c.execute("SELECT COUNT(*) FROM t").rows, [(2,)])
        self.assertEqual(c.execute("UPDATE t SET v = 0").rowcount, 2)

    def test_syntax_error(self):
        db, c = _setup_db("CREATE TABLE t (id INT)")
        with self.assertRaises(SyntaxErrorDB):
            c.execute("FROBNICATE t")
        with self.assertRaises(SyntaxErrorDB):
            c.execute("SELECT FROM")
        with self.assertRaises(DatabaseError):
            c.execute("SELECT * FROM missing_table")

    def test_case_insensitive_keywords(self):
        db, c = _setup_db()
        c.execute("create table Tt (Id int primary key, Name text)")
        c.execute("Insert Into TT Values (1, 'x')")
        self.assertEqual(c.execute("select id from tt").columns, ["id"])


class TestMVCC(unittest.TestCase):
    def setUp(self):
        self.db, self.c0 = _setup_db("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")

    def test_snapshot_isolation_no_dirty_read_no_phantom(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        before = c1.execute("SELECT COUNT(*) FROM t").rows[0][0]
        self.assertEqual(before, 0)
        # T2 commits inserts after T1's snapshot
        c2.execute("INSERT INTO t VALUES (1, 'a')")
        c2.execute("INSERT INTO t VALUES (2, 'b')")
        # T1 must not see them (repeatable read, no phantoms)
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM t").rows[0][0], 0)
        # other fresh connection sees them
        self.assertEqual(self.c0.execute("SELECT COUNT(*) FROM t").rows[0][0], 2)
        c1.execute("COMMIT")
        # after commit, T1 sees them
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM t").rows[0][0], 2)

    def test_dirty_read_prevented(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        self.c0.execute("INSERT INTO t VALUES (1, 'orig')")
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 'dirty' WHERE id = 1")
        self.assertEqual(c2.execute("SELECT v FROM t WHERE id = 1").rows, [("orig",)])
        c1.execute("ROLLBACK")
        self.assertEqual(c2.execute("SELECT v FROM t WHERE id = 1").rows, [("orig",)])

    def test_read_your_own_writes(self):
        c1 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("INSERT INTO t VALUES (1, 'a')")
        self.assertEqual(c1.execute("SELECT v FROM t WHERE id = 1").rows, [("a",)])
        c1.execute("UPDATE t SET v = 'b' WHERE id = 1")
        self.assertEqual(c1.execute("SELECT v FROM t WHERE id = 1").rows, [("b",)])
        c1.execute("DELETE FROM t WHERE id = 1")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM t WHERE id = 1").rows, [(0,)])
        c1.execute("ROLLBACK")
        self.assertEqual(self.c0.execute("SELECT COUNT(*) FROM t").rows, [(0,)])

    def test_savepoint_nested_rollback(self):
        c1 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("INSERT INTO t VALUES (1, 'keep1')")
        c1.execute("SAVEPOINT sp1")
        c1.execute("INSERT INTO t VALUES (2, 'keep2')")
        c1.execute("SAVEPOINT sp2")
        c1.execute("INSERT INTO t VALUES (3, 'drop3')")
        c1.execute("INSERT INTO t VALUES (4, 'drop4')")
        c1.execute("ROLLBACK TO SAVEPOINT sp2")
        self.assertEqual(c1.execute("SELECT id FROM t ORDER BY id").rows, [(1,), (2,)])
        # savepoint sp2 still usable
        c1.execute("INSERT INTO t VALUES (5, 'keep5')")
        c1.execute("ROLLBACK TO sp1")
        self.assertEqual(c1.execute("SELECT id FROM t ORDER BY id").rows, [(1,)])
        c1.execute("SAVEPOINT sp1")
        c1.execute("INSERT INTO t VALUES (6, 'keep6')")
        c1.execute("RELEASE SAVEPOINT sp1")
        c1.execute("COMMIT")
        self.assertEqual(self.c0.execute("SELECT id FROM t ORDER BY id").rows,
                         [(1,), (6,)])

    def test_first_committer_wins(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        self.c0.execute("INSERT INTO t VALUES (1, 'orig')")
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        # both snapshot; then T1 updates & commits
        c1.execute("UPDATE t SET v = 'one' WHERE id = 1")
        c1.execute("COMMIT")
        # T2 (older snapshot) must fail with SerializationError
        with self.assertRaises(SerializationError):
            c2.execute("UPDATE t SET v = 'two' WHERE id = 1")
        # T2 auto-rolled-back; value stays 'one'
        self.assertEqual(self.c0.execute("SELECT v FROM t WHERE id = 1").rows,
                         [("one",)])

    def test_delete_conflict_first_committer_wins(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        self.c0.execute("INSERT INTO t VALUES (1, 'orig')")
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c2.execute("DELETE FROM t WHERE id = 1")
        c2.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c1.execute("UPDATE t SET v = 'x' WHERE id = 1")
        self.assertEqual(self.c0.execute("SELECT COUNT(*) FROM t WHERE id = 1").rows,
                         [(0,)])

    def test_disjoint_writes_both_commit(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        self.c0.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c1.execute("UPDATE t SET v = 'one' WHERE id = 1")
        c2.execute("UPDATE t SET v = 'two' WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")  # no conflict: different rows
        self.assertEqual(self.c0.execute("SELECT id, v FROM t ORDER BY id").rows,
                         [(1, "one"), (2, "two")])


class TestLockingAndDeadlock(unittest.TestCase):
    def setUp(self):
        self.db, self.c0 = _setup_db("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        self.c0.execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")

    def test_disjoint_row_update_not_blocked(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("SELECT * FROM t WHERE id = 1 FOR UPDATE")
        t0 = time.perf_counter()
        c2.execute("BEGIN")
        c2.execute("UPDATE t SET v = 2 WHERE id = 2")
        c2.execute("COMMIT")
        elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 0.5, "disjoint row update must not block")
        c1.execute("COMMIT")

    def test_same_row_lock_blocks_then_proceeds_after_rollback(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 1 WHERE id = 1")
        result = {}

        def worker():
            c2.execute("BEGIN")
            c2.execute("UPDATE t SET v = 99 WHERE id = 1")  # blocks
            c2.execute("COMMIT")
            result["done"] = True

        th = threading.Thread(target=worker)
        t0 = time.perf_counter()
        th.start()
        time.sleep(0.15)
        c1.execute("ROLLBACK")  # release lock without committing
        th.join(timeout=5)
        self.assertTrue(result.get("done"), "T2 must finish after T1 rolls back")
        self.assertGreater(time.perf_counter() - t0, 0.14)
        self.assertEqual(self.c0.execute("SELECT v FROM t WHERE id = 1").rows, [(99,)])

    def test_same_row_write_after_commit_conflicts(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        c1.execute("BEGIN")
        c1.execute("UPDATE t SET v = 1 WHERE id = 1")
        errors = []

        def worker():
            c2.execute("BEGIN")  # snapshot before T1 commits
            try:
                c2.execute("UPDATE t SET v = 99 WHERE id = 1")  # blocks
                c2.execute("COMMIT")
                errors.append(None)
            except SerializationError:
                errors.append("serialization")

        th = threading.Thread(target=worker)
        th.start()
        time.sleep(0.15)
        c1.execute("COMMIT")
        th.join(timeout=5)
        self.assertEqual(errors, ["serialization"])
        self.assertEqual(self.c0.execute("SELECT v FROM t WHERE id = 1").rows, [(1,)])

    def test_two_cycle_deadlock_detected(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        barrier = threading.Barrier(2)
        outcome = {}
        start = {}

        def w1():
            c1.execute("BEGIN")
            c1.execute("UPDATE t SET v = 1 WHERE id = 1")
            barrier.wait()  # both now hold their first lock
            start[1] = time.perf_counter()
            try:
                c1.execute("UPDATE t SET v = 2 WHERE id = 2")
                c1.execute("COMMIT")
                outcome[1] = "ok"
            except DeadlockError:
                outcome[1] = "deadlock"
            except SerializationError:
                outcome[1] = "serialization"

        def w2():
            c2.execute("BEGIN")
            c2.execute("UPDATE t SET v = 2 WHERE id = 2")
            barrier.wait()
            start[2] = time.perf_counter()
            try:
                c2.execute("UPDATE t SET v = 1 WHERE id = 1")
                c2.execute("COMMIT")
                outcome[2] = "ok"
            except DeadlockError:
                outcome[2] = "deadlock"
            except SerializationError:
                outcome[2] = "serialization"

        t0 = time.perf_counter()
        t1 = threading.Thread(target=w1)
        t2 = threading.Thread(target=w2)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        self.assertFalse(t1.is_alive(), "w1 hung")
        self.assertFalse(t2.is_alive(), "w2 hung")
        self.assertEqual(sorted(outcome.values()), ["deadlock", "ok"])
        self.assertLess(time.perf_counter() - t0, 3.0)
        # locks released: fresh txn can update both rows
        c0 = self.db.connect()
        c0.execute("UPDATE t SET v = v + 100")
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM t WHERE v >= 100").rows, [(3,)])

    def test_three_cycle_deadlock_detected(self):
        conns = [self.db.connect() for _ in range(3)]
        barrier = threading.Barrier(3)
        outcome = {}

        def worker(i):
            c = conns[i]
            nxt = (i + 1) % 3
            c.execute("BEGIN")
            c.execute(f"UPDATE t SET v = {i} WHERE id = {i + 1}")
            barrier.wait()  # all three now hold their first lock
            try:
                c.execute(f"UPDATE t SET v = {i + 10} WHERE id = {nxt + 1}")
                c.execute("COMMIT")
                outcome[i] = "ok"
            except DeadlockError:
                outcome[i] = "deadlock"
            except SerializationError:
                outcome[i] = "serialization"

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(3)]
        t0 = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=5)
        self.assertEqual(len(outcome), 3)
        # ring of overlapping writes: exactly one victim, ring fully resolved
        self.assertEqual(list(outcome.values()).count("deadlock"), 1)
        self.assertEqual(list(outcome.values()).count("ok") +
                         list(outcome.values()).count("serialization"), 2)
        self.assertLess(time.perf_counter() - t0, 3.0)

    def test_three_cycle_for_update_all_survivors_commit(self):
        conns = [self.db.connect() for _ in range(3)]
        barrier = threading.Barrier(3)
        outcome = {}

        def worker(i):
            c = conns[i]
            nxt = (i + 1) % 3
            c.execute("BEGIN")
            c.execute(f"SELECT * FROM t WHERE id = {i + 1} FOR UPDATE")
            barrier.wait()  # all three now hold their first lock
            try:
                c.execute(f"SELECT * FROM t WHERE id = {nxt + 1} FOR UPDATE")
                c.execute("COMMIT")
                outcome[i] = "ok"
            except DeadlockError:
                outcome[i] = "deadlock"
            except SerializationError:
                outcome[i] = "serialization"

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(3)]
        t0 = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=5)
        self.assertEqual(list(outcome.values()).count("deadlock"), 1)
        self.assertEqual(list(outcome.values()).count("ok"), 2)
        self.assertLess(time.perf_counter() - t0, 3.0)
        # all locks released
        c0 = self.db.connect()
        self.assertEqual(c0.execute("UPDATE t SET v = 7").rowcount, 3)

    def test_deadlock_latency_under_300ms(self):
        c1 = self.db.connect()
        c2 = self.db.connect()
        ev1 = threading.Event()
        ev2 = threading.Event()
        errors = {}
        blocked_at = {}

        def w1():
            c1.execute("BEGIN")
            c1.execute("UPDATE t SET v = 1 WHERE id = 1")
            ev1.set()
            ev2.wait()
            blocked_at[1] = time.perf_counter()
            try:
                c1.execute("UPDATE t SET v = 2 WHERE id = 2")
                c1.execute("COMMIT")
            except DeadlockError:
                errors[1] = time.perf_counter()

        def w2():
            ev1.wait()
            c2.execute("BEGIN")
            c2.execute("UPDATE t SET v = 2 WHERE id = 2")
            ev2.set()
            blocked_at[2] = time.perf_counter()
            try:
                c2.execute("UPDATE t SET v = 1 WHERE id = 1")
                c2.execute("COMMIT")
            except DeadlockError:
                errors[2] = time.perf_counter()

        t1 = threading.Thread(target=w1)
        t2 = threading.Thread(target=w2)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        self.assertEqual(len(errors), 1, "exactly one deadlock victim")
        victim_id = list(errors.keys())[0]
        # the victim detected the cycle quickly after both waiters were blocked
        self.assertLess(errors[victim_id] - blocked_at[victim_id], 0.3)
        self.assertFalse(t1.is_alive() or t2.is_alive())


class TestSerializableWriteSkew(unittest.TestCase):
    def _make_doctors(self):
        db, c = _setup_db("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        c.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)")
        return db, c

    def test_write_skew_prevented(self):
        db, c0 = self._make_doctors()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        self.assertEqual(c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(2,)])
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        c1.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c2.execute("COMMIT")
        # at least one doctor remains on call
        self.assertEqual(
            c0.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(1,)])

    def test_write_skew_reversed_commit_order(self):
        db, c0 = self._make_doctors()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        # T2 commits first here
        c2.execute("COMMIT")
        with self.assertRaises(SerializationError):
            c1.execute("COMMIT")
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(1,)])

    def test_disjoint_serializable_both_commit(self):
        db, c0 = _setup_db(
            "CREATE TABLE a (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE b (id INT PRIMARY KEY, v INT)",
        )
        c0.execute("INSERT INTO a VALUES (1, 0)")
        c0.execute("INSERT INTO b VALUES (1, 0)")
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT * FROM a")
        c2.execute("SELECT * FROM b")
        c1.execute("UPDATE a SET v = 1 WHERE id = 1")
        c2.execute("UPDATE b SET v = 1 WHERE id = 1")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM a WHERE v = 1").rows, [(1,)])
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM b WHERE v = 1").rows, [(1,)])

    def test_serializable_disjoint_rows_same_table_commit(self):
        db, c0 = _setup_db(
            "CREATE TABLE t (id INT PRIMARY KEY, part TEXT, v INT)")
        c0.execute("INSERT INTO t VALUES (1, 'left', 0), (2, 'right', 0)")
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        # disjoint indexed predicates on separate columns values
        c1.execute("SELECT * FROM t WHERE id = 1")
        c2.execute("SELECT * FROM t WHERE id = 2")
        c1.execute("UPDATE t SET v = 1 WHERE id = 1")
        c2.execute("UPDATE t SET v = 1 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM t WHERE v = 1").rows, [(2,)])

    def test_snapshot_isolation_allows_write_skew(self):
        db, c0 = self._make_doctors()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN")  # default snapshot isolation
        c2.execute("BEGIN")
        c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        c1.execute("COMMIT")
        c2.execute("COMMIT")  # SI permits this
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1").rows, [(0,)])

    def test_serializable_read_only_never_aborts(self):
        db, c0 = self._make_doctors()
        c1 = db.connect()
        c2 = db.connect()
        c1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c1.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        c2.execute("SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        c2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
        c2.execute("COMMIT")
        c1.execute("COMMIT")  # read-only: no writeset, must pass


class TestIndexSLA(unittest.TestCase):
    def test_index_sla_15000_rows(self):
        db, c = _setup_db("CREATE TABLE items (id INT PRIMARY KEY, category TEXT, val INT)")
        c.execute("BEGIN")
        chunk = []
        for i in range(15000):
            chunk.append(f"({i}, 'cat{i % 50}', {i})")
            if len(chunk) == 500:
                c.execute("INSERT INTO items VALUES " + ", ".join(chunk))
                chunk = []
        if chunk:
            c.execute("INSERT INTO items VALUES " + ", ".join(chunk))
        c.execute("COMMIT")
        c.execute("CREATE INDEX idx_cat ON items (category)")
        # sanity: correct result
        res = c.execute("SELECT id, val FROM items WHERE category = 'cat7'")
        self.assertEqual(res.rowcount, 300)
        self.assertEqual(res.rows[0], (7, 7))
        t0 = time.perf_counter()
        total = 0
        for k in range(200):
            r = c.execute(f"SELECT id, val FROM items WHERE category = 'cat{k % 50}'")
            total += r.rowcount
        elapsed_ms = (time.perf_counter() - t0) * 1000
        self.assertEqual(total, 200 * 300)
        self.assertLess(elapsed_ms, 150.0, f"200 index queries took {elapsed_ms:.1f}ms")

    def test_index_consistency_with_rollback(self):
        db, c = _setup_db("CREATE TABLE items (id INT PRIMARY KEY, category TEXT)")
        c.execute("CREATE INDEX idx_cat ON items (category)")
        c.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b')")
        # rolled back insert must not appear via index
        c.execute("BEGIN")
        c.execute("INSERT INTO items VALUES (3, 'ghost')")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'ghost'").rows, [(1,)])
        c.execute("ROLLBACK")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'ghost'").rows, [(0,)])
        # rolled back update must restore old index bucket
        c.execute("BEGIN")
        c.execute("UPDATE items SET category = 'a' WHERE id = 2")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'a'").rows, [(2,)])
        c.execute("ROLLBACK")
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'a'").rows, [(1,)])
        self.assertEqual(c.execute("SELECT id FROM items WHERE category = 'b'").rows, [(2,)])
        # rolled back delete
        c.execute("BEGIN")
        c.execute("DELETE FROM items WHERE id = 1")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'a'").rows, [(0,)])
        c.execute("ROLLBACK")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM items WHERE category = 'a'").rows, [(1,)])

    def test_unique_index(self):
        db, c = _setup_db("CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)")
        c.execute("INSERT INTO u VALUES (1, 'a@x')")
        with self.assertRaises(DatabaseError):
            c.execute("INSERT INTO u VALUES (2, 'a@x')")
        # same-value update on the same row is allowed
        c.execute("UPDATE u SET email = 'a@x' WHERE id = 1")
        self.assertEqual(c.execute("SELECT COUNT(*) FROM u").rows, [(1,)])

    def test_unique_index_update_conflict(self):
        db, c = _setup_db("CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)")
        c.execute("INSERT INTO u VALUES (1, 'a@x'), (2, 'b@x')")
        with self.assertRaises(DatabaseError):
            c.execute("UPDATE u SET email = 'b@x' WHERE id = 1")


class TestWALPersistence(unittest.TestCase):
    def test_commit_persistence_and_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            wal = os.path.join(td, "data.wal")
            db = Database(wal_path=wal)
            c = db.connect()
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            c.execute("CREATE INDEX idx_v ON t (v)")
            c.execute("BEGIN")
            c.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            c.execute("COMMIT")
            c.execute("BEGIN")
            c.execute("INSERT INTO t VALUES (3, 'rolledback')")
            c.execute("ROLLBACK")
            # uncommitted at close must not survive
            c.execute("BEGIN")
            c.execute("INSERT INTO t VALUES (9, 'uncommitted')")
            c.close()
            db.close()

            db2 = Database(wal_path=wal)
            c2 = db2.connect()
            self.assertEqual(c2.execute("SELECT id, v FROM t ORDER BY id").rows,
                             [(1, "a"), (2, "b")])
            # index recovered: indexed query works and is correct
            self.assertEqual(c2.execute("SELECT id FROM t WHERE v = 'a'").rows, [(1,)])
            # new writes still persist after reopen
            c2.execute("INSERT INTO t VALUES (4, 'd')")
            db2.close()
            db3 = Database(wal_path=wal)
            c3 = db3.connect()
            self.assertEqual(c3.execute("SELECT id FROM t ORDER BY id").rows,
                             [(1,), (2,), (4,)])
            db3.close()

    def test_torn_last_line_ignored(self):
        with tempfile.TemporaryDirectory() as td:
            wal = os.path.join(td, "data.wal")
            db = Database(wal_path=wal)
            c = db.connect()
            c.execute("CREATE TABLE t (id INT PRIMARY KEY)")
            c.execute("INSERT INTO t VALUES (1)")
            db.close()
            with open(wal, "a", encoding="utf-8") as f:
                f.write('{"statements": ["INSERT INTO t VALUES (2"')  # torn
            db2 = Database(wal_path=wal)
            c2 = db2.connect()
            self.assertEqual(c2.execute("SELECT COUNT(*) FROM t").rows, [(1,)])
            db2.close()

    def test_in_memory_db_no_wal(self):
        db = Database()
        c = db.connect()
        c.execute("CREATE TABLE t (id INT)")
        c.execute("INSERT INTO t VALUES (1)")
        db.close()


class TestProtocolErrors(unittest.TestCase):
    def test_begin_twice(self):
        db, c = _setup_db()
        c.execute("BEGIN")
        with self.assertRaises(DatabaseError):
            c.execute("BEGIN")
        c.execute("ROLLBACK")

    def test_commit_without_begin(self):
        db, c = _setup_db()
        with self.assertRaises(DatabaseError):
            c.execute("COMMIT")
        with self.assertRaises(DatabaseError):
            c.execute("ROLLBACK")

    def test_rollback_to_unknown_savepoint(self):
        db, c = _setup_db()
        c.execute("BEGIN")
        with self.assertRaises(DatabaseError):
            c.execute("ROLLBACK TO nope")
        c.execute("ROLLBACK")

    def test_savepoint_requires_txn(self):
        db, c = _setup_db()
        with self.assertRaises(DatabaseError):
            c.execute("SAVEPOINT s1")

    def test_connection_close_rolls_back(self):
        db, c0 = _setup_db("CREATE TABLE t (id INT)")
        c1 = db.connect()
        c1.execute("BEGIN")
        c1.execute("INSERT INTO t VALUES (1)")
        c1.close()
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM t").rows, [(0,)])

    def test_statement_atomicity_multirow_insert(self):
        db, c0 = _setup_db("CREATE TABLE t (id INT, v TEXT NOT NULL)")
        c1 = db.connect()
        c1.execute("BEGIN")
        with self.assertRaises(DatabaseError):
            c1.execute("INSERT INTO t VALUES (1, 'ok'), (2, NULL)")
        # statement-level undo: first row of the failed statement is gone
        self.assertEqual(c1.execute("SELECT COUNT(*) FROM t").rows, [(0,)])
        c1.execute("INSERT INTO t VALUES (3, 'fine')")
        c1.execute("COMMIT")
        self.assertEqual(c0.execute("SELECT COUNT(*) FROM t").rows, [(1,)])


if __name__ == "__main__":
    unittest.main()
