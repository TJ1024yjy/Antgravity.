"""mvccdb engine: MVCC snapshot isolation, row-level locks with Wait-For-Graph
deadlock detection, serializable SIREAD write-skew prevention, secondary
indexes and WAL persistence.  Pure Python 3.12 stdlib only; no external database engines.
"""
from __future__ import annotations

import itertools
import json
import os
import threading
from dataclasses import dataclass, field

from mvccdb.errors import (
    DatabaseError,
    DeadlockError,
    SerializationError,
    SyntaxErrorDB,
)
from mvccdb.eval import Env, GroupEnv, eval_expr, has_aggregate, truthy
from mvccdb.parser import Parser


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


class Version:
    """One MVCC version of a row.

    begin: commit timestamp of the transaction that created this version
           (None while its creator has not committed).
    end:   commit timestamp of the transaction that superseded (updated or
           deleted) this version (None while it is the current head).
    """

    __slots__ = ("val", "tx", "begin", "end", "deleted")

    def __init__(self, val, tx, begin=None, end=None, deleted=False):
        self.val = val
        self.tx = tx
        self.begin = begin
        self.end = end
        self.deleted = deleted


class Index:
    __slots__ = ("name", "col", "unique", "buckets")

    def __init__(self, name, col, unique=False):
        self.name = name
        self.col = col
        self.unique = unique
        self.buckets = {}  # value -> set(rid)


class Table:
    __slots__ = ("name", "columns", "types", "pk", "notnull", "unique_cols",
                 "defaults", "rows", "next_rid", "indexes")

    def __init__(self, name, columns, types, pk, notnull, unique_cols, defaults):
        self.name = name
        self.columns = list(columns)
        self.types = dict(types)
        self.pk = pk
        self.notnull = set(notnull)
        self.unique_cols = []
        for c in [pk] + list(unique_cols):
            if c is not None and c not in self.unique_cols:
                self.unique_cols.append(c)
        self.defaults = dict(defaults)
        self.rows = {}  # rid -> list[Version] (append ordered)
        self.next_rid = 1
        self.indexes = {}
        if pk is not None:
            self.indexes["__pk__"] = Index("__pk__", pk, unique=True)
        for c in unique_cols:
            if c != pk:
                self.indexes[f"__uq__{c}"] = Index(f"__uq__{c}", c, unique=True)


class Tx:
    __slots__ = ("id", "snap", "serializable", "autocommit", "statements",
                 "new_versions", "superseded", "locks", "aborted", "finished",
                 "savepoints", "siread", "writeset", "ddl", "wait_event")

    def __init__(self, tid, snap, serializable, autocommit):
        self.id = tid
        self.snap = snap
        self.serializable = serializable
        self.autocommit = autocommit
        self.statements = []       # committed SQL text (WAL)
        self.new_versions = []     # (Table, rid, Version)
        self.superseded = []       # Version objects whose .end is set at commit
        self.locks = set()
        self.aborted = False
        self.finished = False
        self.savepoints = []       # (name, mark)
        self.siread = set()        # ("table", t) | ("idx", t, col, val)
        self.writeset = set()      # (tname, rid, old_row|None, new_row|None)
        self.ddl = []              # ("table", name) | ("index", (tname, idx))
        self.wait_event = None


class RowVal:
    """Hashable wrapper around a row dict (for SSI writeset sets)."""
    __slots__ = ("d",)

    def __init__(self, d):
        self.d = d

    def get(self, col):
        return self.d.get(col)

    def __hash__(self):
        return hash(frozenset(self.d.items()))

    def __eq__(self, other):
        return isinstance(other, RowVal) and self.d == other.d


def _rvget(rv, col):
    return None if rv is None else rv.get(col)


class LockManager:
    """Row-level lock table with Wait-For-Graph deadlock detection."""

    def __init__(self, db):
        self.db = db
        self.locks = {}      # key -> txid
        self.waits_for = {}  # txid -> txid
        self.events = {}     # key -> threading.Event (current generation)

    def acquire(self, tx: Tx, key):
        db = self.db
        while True:
            ev = None
            with db.meta:
                if tx.aborted:
                    raise DeadlockError(
                        f"transaction {tx.id} was aborted as a deadlock victim")
                owner = self.locks.get(key)
                if owner is None or owner == tx.id:
                    self.locks[key] = tx.id
                    tx.locks.add(key)
                    self.waits_for.pop(tx.id, None)
                    return
                self.waits_for[tx.id] = owner
                victim_id = self._find_cycle(tx.id)
                if victim_id is not None:
                    victim = db.active[victim_id]
                    self._abort(victim)
                    if victim_id == tx.id:
                        raise DeadlockError(
                            f"transaction {tx.id} was aborted as a deadlock victim")
                    continue
                ev = self.events.get(key)
                if ev is None:
                    ev = threading.Event()
                    self.events[key] = ev
                tx.wait_event = ev
            try:
                ev.wait(0.005)
            finally:
                tx.wait_event = None

    def _find_cycle(self, start):
        """Follow waits_for from start; return youngest member of a cycle
        that contains start, else None."""
        path = [start]
        node = start
        while True:
            nxt = self.waits_for.get(node)
            if nxt is None:
                return None
            if nxt == start:
                return max(path)
            if nxt in path:
                return None  # cycle exists but does not contain start
            path.append(nxt)
            node = nxt

    def _abort(self, tx: Tx):
        """Abort a deadlock victim: flag it, release all of its locks and
        wake everyone (including the victim's own wait)."""
        tx.aborted = True
        self.waits_for.pop(tx.id, None)
        for key in list(tx.locks):
            if self.locks.get(key) == tx.id:
                del self.locks[key]
            ev = self.events.pop(key, None)
            if ev is not None:
                ev.set()
        wev = tx.wait_event
        if wev is not None:
            wev.set()

    def release_tx(self, tx: Tx):
        for key in list(tx.locks):
            if self.locks.get(key) == tx.id:
                del self.locks[key]
            tx.locks.discard(key)
            ev = self.events.pop(key, None)
            if ev is not None:
                ev.set()
        tx.locks.clear()
        self.waits_for.pop(tx.id, None)


def _visible_version(chain, tx):
    """Return the newest version in `chain` visible to `tx`, or None when the
    row is invisible (deleted / not yet created at the snapshot)."""
    txid = tx.id
    snap = tx.snap
    res = None
    for v in chain:
        if v.begin is None:
            # uncommitted: only visible to its own transaction
            if v.tx == txid:
                if v.deleted:
                    return None  # own uncommitted delete hides the row
                res = v
            continue
        if v.begin > snap:
            continue
        if v.end is not None and v.end <= snap:
            continue
        if v.deleted:
            continue
        res = v
    return res


class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self.meta = threading.RLock()
        self.tables = {}
        self.active = {}
        self.lm = LockManager(self)
        self._commit_counter = 0
        self._txid = itertools.count(1)
        self._ssi_log = []  # (txid, siread, writeset, commit_ts)
        self._replaying = False
        self._wal = None
        self._closed = False
        if wal_path is not None:
            self._load_wal(wal_path)
            self._wal = open(wal_path, "a", encoding="utf-8")

    # ---- public API ------------------------------------------------------
    def connect(self) -> "Connection":
        return Connection(self)

    def close(self):
        with self.meta:
            for tx in list(self.active.values()):
                self._rollback_tx(tx)
            if self._wal is not None:
                try:
                    self._wal.flush()
                    os.fsync(self._wal.fileno())
                except (ValueError, OSError):
                    pass
                try:
                    self._wal.close()
                except (ValueError, OSError):
                    pass
                self._wal = None
            self._closed = True

    # ---- internals -------------------------------------------------------
    def _get_table(self, tname: str) -> Table:
        t = self.tables.get(tname)
        if t is None:
            raise DatabaseError(f"unknown table: {tname}")
        return t

    def _load_wal(self, wal_path: str):
        if not os.path.exists(wal_path):
            return
        with open(wal_path, "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
        self._replaying = True
        try:
            conn = Connection(self)
            for line in lines:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue  # torn write: ignore trailing partial record
                for sql in rec.get("statements", []):
                    conn.execute(sql)
        finally:
            self._replaying = False

    def _commit_tx(self, tx: Tx):
        with self.meta:
            if tx.finished:
                return
            if tx.aborted:
                self._rollback_tx(tx)
                raise DeadlockError(
                    f"transaction {tx.id} was aborted as a deadlock victim")
            if tx.serializable and tx.writeset:
                self._ssi_check(tx)
            c = self._commit_counter + 1
            for (_t, _rid, ver) in tx.new_versions:
                ver.begin = c
            for ver in tx.superseded:
                ver.end = c
            self._commit_counter = c
            if tx.serializable:
                self._ssi_log.append((tx.id, frozenset(tx.siread),
                                      frozenset(tx.writeset), c))
                self._prune_ssi()
            if tx.statements and self._wal is not None and not self._replaying \
                    and not self._closed:
                self._wal.write(json.dumps({"statements": tx.statements}) + "\n")
                self._wal.flush()
            tx.finished = True
            self.active.pop(tx.id, None)
            self.lm.release_tx(tx)

    def _rollback_tx(self, tx: Tx):
        with self.meta:
            if tx.finished:
                return
            tx.finished = True
            for (table, rid, ver) in reversed(tx.new_versions):
                self._remove_version(table, rid, ver)
            for (kind, name) in tx.ddl:
                if kind == "table":
                    self.tables.pop(name, None)
                elif kind == "index":
                    t = self.tables.get(name[0])
                    if t is not None:
                        t.indexes.pop(name[1], None)
            tx.savepoints.clear()
            self.active.pop(tx.id, None)
            self.lm.release_tx(tx)

    def _undo_versions(self, tx: Tx, mark: int):
        """Roll back versions appended after `mark` (savepoint / statement undo)."""
        with self.meta:
            while len(tx.new_versions) > mark:
                (table, rid, ver) = tx.new_versions.pop()
                self._remove_version(table, rid, ver)

    def _remove_version(self, table: Table, rid, ver: Version):
        chain = table.rows.get(rid)
        if chain is not None:
            try:
                chain.remove(ver)
            except ValueError:
                pass
            if not chain:
                table.rows.pop(rid, None)
        for idx in table.indexes.values():
            v = ver.val.get(idx.col)
            if v is None:
                continue
            bucket = idx.buckets.get(v)
            if not bucket or rid not in bucket:
                continue
            still = any((not vv.deleted) and vv.val.get(idx.col) == v
                        for vv in (chain or ()))
            if not still:
                bucket.discard(rid)
                if not bucket:
                    idx.buckets.pop(v, None)

    def _write_check(self, tx: Tx, table: Table, rid):
        """First-Committer-Wins: fail if a concurrent transaction already
        committed a newer version of this row after our snapshot."""
        chain = table.rows.get(rid)
        if not chain:
            return
        head = chain[-1]
        if head.tx != tx.id and head.begin is not None and head.begin > tx.snap:
            raise SerializationError(
                f"write-write conflict on {table.name}.row {rid}: "
                f"transaction {head.tx} committed first")

    def _index_add(self, tx: Tx, table: Table, rid, row: dict):
        for idx in table.indexes.values():
            val = row.get(idx.col)
            if val is None:
                continue
            idx.buckets.setdefault(val, set()).add(rid)

    def _check_unique_free(self, tx: Tx, table: Table, col: str, value,
                           exclude_rid=None):
        with self.meta:
            idx = None
            for i in table.indexes.values():
                if i.col == col and i.unique:
                    idx = i
                    break
            if idx is None:
                return
            for rid in idx.buckets.get(value, ()):
                if rid == exclude_rid:
                    continue
                chain = table.rows.get(rid)
                if not chain:
                    continue
                if _visible_version(chain, tx) is not None:
                    raise DatabaseError(
                        f"duplicate key value {value!r} violates unique "
                        f"constraint on {table.name}.{col}")

    # ---- serializable (SSI) ---------------------------------------------
    def _ssi_check(self, tx: Tx):
        """Detect read-write antidependency cycles among serializable
        transactions using committed records (the later committer fails)."""
        edges = {}
        others = []
        for (tid, siread, writeset, commit) in self._ssi_log:
            if commit > tx.snap:
                others.append((tid, siread, writeset))
        for (oid, o_siread, o_writeset) in others:
            if self._ssi_overlap(o_siread, tx.writeset):
                edges.setdefault(oid, set()).add(tx.id)
            if self._ssi_overlap(tx.siread, o_writeset):
                edges.setdefault(tx.id, set()).add(oid)
        if edges and self._ssi_reachable(tx.id, tx.id, edges):
            raise SerializationError(
                f"serializable verification failed for transaction {tx.id}: "
                f"write-skew / rw-antidependency cycle detected")

    @staticmethod
    def _ssi_overlap(siread, writeset) -> bool:
        for entry in siread:
            if entry[0] == "table":
                st = entry[1]
                for (wt, _rid, _o, _n) in writeset:
                    if wt == st:
                        return True
            else:  # ("idx", tname, col, value)
                _, st, col, val = entry
                for (wt, _rid, oldv, newv) in writeset:
                    if wt != st:
                        continue
                    if _rvget(oldv, col) == val or _rvget(newv, col) == val:
                        return True
        return False

    @staticmethod
    def _ssi_reachable(start, target, edges) -> bool:
        stack = [start]
        seen = {start}
        while stack:
            node = stack.pop()
            for nxt in edges.get(node, ()):
                if nxt == target:
                    return True
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        return False

    def _prune_ssi(self):
        snaps = [t.snap for t in self.active.values() if t.serializable]
        if snaps:
            mn = min(snaps)
            self._ssi_log = [r for r in self._ssi_log if r[3] > mn]
        else:
            self._ssi_log.clear()


class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._tx: Tx | None = None

    def close(self):
        if self._tx is not None:
            tx = self._tx
            self._tx = None
            self._db._rollback_tx(tx)

    def execute(self, sql: str) -> QueryResult:
        if not isinstance(sql, str):
            raise DatabaseError("SQL must be a string")
        if not sql.strip():
            raise SyntaxErrorDB("empty SQL statement")
        stmt = Parser(sql).parse_statement()
        try:
            return self._run(stmt, sql)
        except (DeadlockError, SerializationError):
            # conflict/deadlock: auto-rollback the whole transaction
            if self._tx is not None:
                tx = self._tx
                self._tx = None
                self._db._rollback_tx(tx)
            raise

    # ---- statement dispatch ---------------------------------------------
    def _run(self, stmt, sql: str) -> QueryResult:
        db = self._db
        kind = stmt["kind"]
        if kind == "begin":
            if self._tx is not None:
                raise DatabaseError("transaction already active")
            tx = Tx(next(db._txid), db._commit_counter,
                    stmt["serializable"], autocommit=False)
            db.active[tx.id] = tx
            self._tx = tx
            return QueryResult()
        if kind == "commit":
            if self._tx is None:
                raise DatabaseError("no active transaction")
            tx = self._tx
            self._tx = None
            db._commit_tx(tx)
            return QueryResult()
        if kind == "rollback":
            if self._tx is None:
                raise DatabaseError("no active transaction")
            if stmt.get("savepoint") is not None:
                self._rollback_to(stmt["savepoint"])
                return QueryResult()
            tx = self._tx
            self._tx = None
            db._rollback_tx(tx)
            return QueryResult()
        if kind == "savepoint":
            if self._tx is None:
                raise DatabaseError("SAVEPOINT requires an active transaction")
            self._tx.savepoints.append((stmt["name"], len(self._tx.new_versions)))
            return QueryResult()
        if kind == "release":
            if self._tx is None:
                raise DatabaseError("RELEASE requires an active transaction")
            tx = self._tx
            name = stmt["name"]
            idx = None
            for i in range(len(tx.savepoints) - 1, -1, -1):
                if tx.savepoints[i][0] == name:
                    idx = i
                    break
            if idx is None:
                raise DatabaseError(f"unknown savepoint: {name}")
            del tx.savepoints[idx:]
            return QueryResult()

        if self._tx is not None:
            tx = self._tx
            mark = len(tx.new_versions)
            try:
                res = self._exec(stmt, tx)
            except DatabaseError:
                # statement-level atomicity: undo this statement's changes
                db._undo_versions(tx, mark)
                raise
            tx.statements.append(sql)
            return res

        # autocommit: implicit single-statement transaction
        tx = Tx(next(db._txid), db._commit_counter, serializable=False,
                autocommit=True)
        db.active[tx.id] = tx
        try:
            res = self._exec(stmt, tx)
            tx.statements.append(sql)
            db._commit_tx(tx)
        except BaseException:
            db._rollback_tx(tx)
            raise
        return res

    def _rollback_to(self, name: str):
        tx = self._tx
        idx = None
        for i in range(len(tx.savepoints) - 1, -1, -1):
            if tx.savepoints[i][0] == name:
                idx = i
                break
        if idx is None:
            raise DatabaseError(f"unknown savepoint: {name}")
        mark = tx.savepoints[idx][1]
        self._db._undo_versions(tx, mark)
        del tx.savepoints[idx + 1:]  # keep the savepoint itself

    def _exec(self, stmt, tx: Tx) -> QueryResult:
        kind = stmt["kind"]
        if kind == "select":
            return self._exec_select(tx, stmt)
        if kind == "insert":
            return self._exec_insert(tx, stmt)
        if kind == "update":
            return self._exec_update(tx, stmt)
        if kind == "delete":
            return self._exec_delete(tx, stmt)
        if kind == "create_table":
            return self._exec_create_table(tx, stmt)
        if kind == "create_index":
            return self._exec_create_index(tx, stmt)
        raise SyntaxErrorDB(f"unsupported statement kind: {kind}")

    # ---- DDL --------------------------------------------------------------
    def _exec_create_table(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        name = stmt["name"]
        columns = []
        types = {}
        notnull = []
        uniques = []
        defaults = {}
        pk = None
        for (cname, ty, cpk, cnotnull, cunique, cdefault) in stmt["columns"]:
            if cname in types:
                raise DatabaseError(f"duplicate column: {cname}")
            columns.append(cname)
            types[cname] = ty
            if cpk:
                pk = cname
            if cnotnull:
                notnull.append(cname)
            if cunique:
                uniques.append(cname)
            if cdefault is not None:
                defaults[cname] = cdefault
        with db.meta:
            if name in db.tables:
                raise DatabaseError(f"table already exists: {name}")
            table = Table(name, columns, types, pk, notnull, uniques, defaults)
            db.tables[name] = table
            tx.ddl.append(("table", name))
        return QueryResult()

    def _exec_create_index(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        name = stmt["name"]
        tname = stmt["table"]
        col = stmt["col"]
        with db.meta:
            table = db._get_table(tname)
            if col not in table.columns:
                raise DatabaseError(f"unknown column: {col}")
            if name in table.indexes:
                raise DatabaseError(f"index already exists: {name}")
            idx = Index(name, col, unique=stmt["unique"])
            for rid, chain in table.rows.items():
                for v in chain:
                    if v.deleted:
                        continue
                    val = v.val.get(col)
                    if val is None:
                        continue
                    idx.buckets.setdefault(val, set()).add(rid)
            table.indexes[name] = idx
            tx.ddl.append(("index", (tname, name)))
        return QueryResult()

    # ---- scanning ----------------------------------------------------------
    @staticmethod
    def _and_tree(conjuncts):
        if not conjuncts:
            return None
        e = conjuncts[0]
        for c in conjuncts[1:]:
            e = ("bin", "AND", e, c)
        return e

    def _pick_index(self, where, tname: str):
        """Find an equality conjunct usable with a secondary/PK index.

        Returns (index, value, residual_where) where residual_where is the
        original predicate minus the conjunct satisfied by the index lookup
        (None when nothing remains), or None when no index applies.
        """
        if where is None:
            return None
        table = self._db.tables.get(tname)
        if table is None or not table.indexes:
            return None
        conjuncts = []
        stack = [where]
        while stack:
            e = stack.pop()
            if isinstance(e, tuple) and e[0] == "bin" and e[1] == "AND":
                stack.append(e[2])
                stack.append(e[3])
            else:
                conjuncts.append(e)
        for i, c in enumerate(conjuncts):
            if not (isinstance(c, tuple) and c[0] == "bin" and c[1] == "="):
                continue
            left, right = c[2], c[3]
            if left[0] == "col" and right[0] == "lit":
                col, val = left[1], right[1]
            elif right[0] == "col" and left[0] == "lit":
                col, val = right[1], left[1]
            else:
                continue
            if "." in col:
                alias, base = col.split(".", 1)
                if alias != tname:
                    continue
                col = base
            if val is None:
                continue
            for idx in table.indexes.values():
                if idx.col == col:
                    remaining = conjuncts[:i] + conjuncts[i + 1:]
                    return (idx, val, self._and_tree(remaining))
        return None

    def _scan(self, tx: Tx, tname: str, index_pair=None, register_siread=True):
        db = self._db
        with db.meta:
            table = db._get_table(tname)
            if index_pair is not None:
                idx, val = index_pair[0], index_pair[1]
                rids = sorted(idx.buckets.get(val, ()))
                if tx.serializable and register_siread:
                    tx.siread.add(("idx", tname, idx.col, val))
            else:
                rids = list(table.rows.keys())
                if tx.serializable and register_siread:
                    tx.siread.add(("table", tname))
            out = []
            for rid in rids:
                chain = table.rows.get(rid)
                if not chain:
                    continue
                v = _visible_version(chain, tx)
                if v is None:
                    continue
                if index_pair is not None and v.val.get(index_pair[0].col) != index_pair[1]:
                    continue  # stale over-inclusive index entry
                out.append((rid, v.val))
            return out

    # ---- DML ---------------------------------------------------------------
    def _exec_insert(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        tname = stmt["table"]
        with db.meta:
            table = db._get_table(tname)
        cols = stmt["cols"]
        if cols is not None:
            for c in cols:
                if c not in table.columns:
                    raise DatabaseError(f"unknown column: {c}")
        target_cols = cols if cols is not None else table.columns
        count = 0
        empty_env = Env([])
        for value_exprs in stmt["rows"]:
            if len(value_exprs) != len(target_cols):
                raise DatabaseError(
                    f"INSERT expects {len(target_cols)} values, "
                    f"got {len(value_exprs)}")
            row = {}
            for c in table.columns:
                if c in target_cols:
                    row[c] = eval_expr(value_exprs[target_cols.index(c)], empty_env)
                else:
                    row[c] = table.defaults.get(c)
            for c in table.notnull:
                if row.get(c) is None:
                    raise DatabaseError(
                        f"NOT NULL constraint failed: {tname}.{c}")
            if table.pk is not None and row.get(table.pk) is None:
                raise DatabaseError(f"primary key cannot be NULL: {tname}.{table.pk}")
            for c in table.unique_cols:
                val = row.get(c)
                if val is None:
                    continue
                db.lm.acquire(tx, (tname, ("uniq", c, val)))
                self._db._check_unique_free(tx, table, c, val)
            rid = 0
            with db.meta:
                rid = table.next_rid
                table.next_rid += 1
                ver = Version(row, tx.id)
                table.rows[rid] = [ver]
            tx.new_versions.append((table, rid, ver))
            tx.writeset.add((tname, rid, None, RowVal(row)))
            self._db._index_add(tx, table, rid, row)
            count += 1
        return QueryResult(rowcount=count)

    def _exec_update(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        tname = stmt["table"]
        with db.meta:
            table = db._get_table(tname)
        for (c, _e) in stmt["sets"]:
            if c not in table.columns:
                raise DatabaseError(f"unknown column: {c}")
        index_pair = self._pick_index(stmt["where"], tname)
        matched = self._scan(tx, tname, index_pair, register_siread=False)
        effective_where = index_pair[2] if index_pair else stmt["where"]
        if effective_where is not None:
            matched = [(rid, row) for (rid, row) in matched
                       if truthy(eval_expr(effective_where, Env([(tname, row)])))]
        count = 0
        for (rid, row) in matched:
            db.lm.acquire(tx, (tname, rid))
            db._write_check(tx, table, rid)
            env = Env([(tname, row)])
            new = dict(row)
            for (c, e) in stmt["sets"]:
                new[c] = eval_expr(e, env)
            for c in table.notnull:
                if new.get(c) is None:
                    raise DatabaseError(f"NOT NULL constraint failed: {tname}.{c}")
            if table.pk is not None and new.get(table.pk) is None:
                raise DatabaseError(f"primary key cannot be NULL: {tname}.{table.pk}")
            for c in table.unique_cols:
                nval = new.get(c)
                if nval is None or nval == row.get(c):
                    continue
                db.lm.acquire(tx, (tname, ("uniq", c, nval)))
                self._db._check_unique_free(tx, table, c, nval, exclude_rid=rid)
            with db.meta:
                chain = table.rows[rid]
                prev = chain[-1] if chain else None
                ver = Version(new, tx.id)
                chain.append(ver)
            if prev is not None:
                tx.superseded.append(prev)
            tx.new_versions.append((table, rid, ver))
            tx.writeset.add((tname, rid, RowVal(row), RowVal(new)))
            self._db._index_add(tx, table, rid, new)
            count += 1
        return QueryResult(rowcount=count)

    def _exec_delete(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        tname = stmt["table"]
        with db.meta:
            table = db._get_table(tname)
        index_pair = self._pick_index(stmt["where"], tname)
        matched = self._scan(tx, tname, index_pair, register_siread=False)
        effective_where = index_pair[2] if index_pair else stmt["where"]
        if effective_where is not None:
            matched = [(rid, row) for (rid, row) in matched
                       if truthy(eval_expr(effective_where, Env([(tname, row)])))]
        count = 0
        for (rid, row) in matched:
            db.lm.acquire(tx, (tname, rid))
            db._write_check(tx, table, rid)
            with db.meta:
                chain = table.rows[rid]
                prev = chain[-1] if chain else None
                ver = Version(dict(row), tx.id, deleted=True)
                chain.append(ver)
            if prev is not None:
                tx.superseded.append(prev)
            tx.new_versions.append((table, rid, ver))
            tx.writeset.add((tname, rid, RowVal(row), None))
            count += 1
        return QueryResult(rowcount=count)

    # ---- SELECT -------------------------------------------------------------
    def _exec_select(self, tx: Tx, stmt) -> QueryResult:
        db = self._db
        tables = stmt["tables"]
        joins = stmt["joins"]
        t0name, t0alias = tables[0]
        index_pair = self._pick_index(stmt["where"], t0name) if not joins else None

        # ---- fast path: simple single-table scan (no joins/group/order) ----
        if not joins and not stmt["group_by"] and stmt["having"] is None \
                and not stmt["order_by"] and not stmt["distinct"] \
                and not stmt["for_update"]:
            with db.meta:
                t0 = db._get_table(t0name)
            tcols = set(t0.columns)
            spec = []
            out_cols = []
            ok = True
            if stmt["items"] and stmt["items"][0][0] == "star" and len(stmt["items"]) == 1:
                spec = [("c", c) for c in t0.columns]
                out_cols = list(t0.columns)
            else:
                for (e, alias, text) in stmt["items"]:
                    if isinstance(e, tuple) and e[0] == "col":
                        name = e[1]
                        base = name.split(".")[-1]
                        if "." in name and name.split(".", 1)[0] not in (t0name, t0alias):
                            ok = False
                            break
                        if base not in tcols:
                            ok = False
                            break
                        spec.append(("c", base))
                        out_cols.append(alias or base)
                    elif isinstance(e, tuple) and e[0] == "lit":
                        spec.append(("v", e[1]))
                        out_cols.append(alias or text)
                    else:
                        ok = False
                        break
            if ok:
                effective_where = index_pair[2] if index_pair else stmt["where"]
                matched = self._scan(tx, t0name, index_pair)
                rows_out = []
                for (_rid, row) in matched:
                    if effective_where is not None and not truthy(
                            eval_expr(effective_where, Env([(t0alias, row)]))):
                        continue
                    rows_out.append(tuple(row[x] if k == "c" else x
                                          for (k, x) in spec))
                return QueryResult(columns=out_cols, rows=rows_out,
                                   rowcount=len(rows_out))

        base = self._scan(tx, t0name, index_pair)
        combined = [[(t0name, t0alias, rid, row)] for (rid, row) in base]
        for (jtype, tname, alias, on) in joins:
            with db.meta:
                t2 = db._get_table(tname)
                nullrow = {c: None for c in t2.columns}
            rows2 = self._scan(tx, tname, None)
            newc = []
            for left in combined:
                matched = False
                for (rid2, row2) in rows2:
                    cand = left + [(tname, alias, rid2, row2)]
                    env = Env([(a, r) for (_t, a, _r_id, r) in cand])
                    if on is None or truthy(eval_expr(on, env)):
                        newc.append(cand)
                        matched = True
                if jtype == "left" and not matched:
                    newc.append(left + [(tname, alias, None, nullrow)])
            combined = newc
        effective_where = index_pair[2] if index_pair else stmt["where"]
        if effective_where is not None:
            combined = [cand for cand in combined
                        if truthy(eval_expr(effective_where,
                                            Env([(a, r) for (_t, a, _ri, r) in cand])))]

        if stmt["for_update"]:
            locked = set()
            for cand in combined:
                for (tname, _alias, rid, _row) in cand:
                    if rid is None or (tname, rid) in locked:
                        continue
                    locked.add((tname, rid))
                    db.lm.acquire(tx, (tname, rid))
                    db._write_check(tx, db._get_table(tname), rid)

        # expand star items
        exp_items = []
        if stmt["items"] and stmt["items"][0][0] == "star" and len(stmt["items"]) == 1:
            all_t = tables + [(j[1], j[2]) for j in joins]
            seen = set()
            for (tname, alias) in all_t:
                with db.meta:
                    t = db._get_table(tname)
                    cols = list(t.columns)
                for c in cols:
                    out_name = c if c not in seen else f"{alias}.{c}"
                    seen.add(c)
                    exp_items.append((("col", f"{alias}.{c}"), None, out_name))
        else:
            for (e, alias, text) in stmt["items"]:
                if e == "star":
                    raise SyntaxErrorDB("'*' is only supported as the sole "
                                        "select item")
                exp_items.append((e, alias, text))

        out_cols = []
        for (e, alias, text) in exp_items:
            if alias:
                out_cols.append(alias)
            elif isinstance(e, tuple) and e[0] == "col":
                out_cols.append(e[1].split(".")[-1])
            else:
                out_cols.append(text)

        has_agg = any(isinstance(it[0], tuple) and has_aggregate(it[0])
                      for it in exp_items) or \
            (stmt["having"] is not None and has_aggregate(stmt["having"]))

        def env_of(cand):
            return Env([(a, r) for (_t, a, _ri, r) in cand])

        def group_env_of(group):
            envs = [env_of(c) for c in group]
            return GroupEnv(envs[0] if envs else None, envs)

        results = []  # (values_tuple, ctx)
        if stmt["group_by"] or has_agg:
            if stmt["group_by"]:
                groups = {}
                order = []
                for cand in combined:
                    env = env_of(cand)
                    key = tuple(eval_expr(e, env) for e in stmt["group_by"])
                    if key not in groups:
                        groups[key] = []
                        order.append(key)
                    groups[key].append(cand)
                group_list = [groups[k] for k in order]
            else:
                group_list = [combined]
            if stmt["having"] is not None:
                kept = []
                for g in group_list:
                    genv = group_env_of(g)
                    if truthy(eval_expr(stmt["having"], genv)):
                        kept.append(g)
                group_list = kept
            for g in group_list:
                genv = group_env_of(g)
                vals = tuple(eval_expr(it[0], genv) for it in exp_items)
                results.append((vals, genv))
        else:
            for cand in combined:
                env = env_of(cand)
                vals = tuple(eval_expr(it[0], env) for it in exp_items)
                results.append((vals, env))

        if stmt["distinct"]:
            seen = set()
            dedup = []
            for (vals, ctx) in results:
                try:
                    key = vals
                    if key in seen:
                        continue
                    seen.add(key)
                except TypeError:
                    pass
                dedup.append((vals, ctx))
            results = dedup

        if stmt["order_by"]:
            colmap = {}
            for i, c in enumerate(out_cols):
                colmap.setdefault(c.lower(), i)
            keyed = []
            for (vals, ctx) in results:
                ks = []
                for (e, _desc) in stmt["order_by"]:
                    if e[0] == "col" and "." not in e[1] and e[1] in colmap:
                        ks.append(vals[colmap[e[1]]])
                    else:
                        ks.append(eval_expr(e, ctx))
                keyed.append((vals, ctx, ks))
            for i in reversed(range(len(stmt["order_by"]))):
                desc = stmt["order_by"][i][1]

                def sort_key(rec, _i=i):
                    v = rec[2][_i]
                    return (v is None, v)

                try:
                    keyed.sort(key=sort_key, reverse=desc)
                except TypeError:
                    raise DatabaseError("cannot ORDER BY mixed types")
            results = [(v, c) for (v, c, _k) in keyed]

        offset = stmt["offset"] or 0
        if offset > 0:
            results = results[offset:]
        if stmt["limit"] is not None:
            results = results[:stmt["limit"]]

        rows = [vals for (vals, _ctx) in results]
        return QueryResult(columns=out_cols, rows=rows, rowcount=len(rows))
