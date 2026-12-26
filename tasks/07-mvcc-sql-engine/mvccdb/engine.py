"""Transactional MVCC SQL database engine (Python stdlib only, no sqlite3)."""
from __future__ import annotations

from dataclasses import dataclass, field
import functools
import json
import os
import re
import threading
import time
from typing import Any

from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB
from mvccdb.sql import (
    Between, Begin, Binary, ColRef, ColumnDef, Commit, CreateIndex, CreateTable,
    Delete, Expr, FuncCall, InList, Insert, IsNull, Like, Literal, Release,
    Rollback, Savepoint, Select, Star, Statement, Unary, Update, parse,
)


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# ---------------------------------------------------------------------------
# Storage structures
# ---------------------------------------------------------------------------

@dataclass
class Version:
    vid: int
    txn_id: int
    values: dict[str, Any]
    begin_ts: int | None = None   # None while uncommitted
    end_ts: int | None = None     # None while current (or uncommitted)
    deleted: bool = False


@dataclass
class SecondaryIndex:
    column: str
    # value -> {row_id: set(vid)} over committed versions
    entries: dict[Any, dict[int, set[int]]] = field(default_factory=dict)

    def add(self, value: Any, row_id: int, vid: int) -> None:
        if value is None:
            return
        self.entries.setdefault(value, {}).setdefault(row_id, set()).add(vid)

    def candidates(self, value: Any) -> dict[int, set[int]]:
        return self.entries.get(value, {})


@dataclass
class Table:
    name: str
    columns: list[ColumnDef]
    versions: dict[int, list[Version]] = field(default_factory=dict)
    pk_index: dict[tuple, int] = field(default_factory=dict)
    indexes: dict[str, SecondaryIndex] = field(default_factory=dict)
    next_row_id: int = 1


@dataclass
class Predicate:
    table: str
    column: str
    op: str
    value: Any

    def matches(self, table: str, values: dict[str, Any]) -> bool:
        if table != self.table or self.column not in values:
            return False
        v = values[self.column]
        if v is None:
            return False
        return _cmp(self.op, v, self.value) is True


@dataclass
class CommitInfo:
    txn_id: int
    commit_ts: int
    read_rows: set[tuple[int, int]]
    read_row_ids: set[int]
    write_rows: set[int]
    read_predicates: list[Predicate]
    written_values: dict[int, dict[str, Any]]


class LockManager:
    """Row-level exclusive locks with wait-for graph cycle detection."""

    def __init__(self) -> None:
        self.cv = threading.Condition()
        self.holders: dict[int, int] = {}
        self.waits: dict[int, int] = {}  # waiting txn_id -> holder txn_id

    def _has_cycle(self, start: int) -> bool:
        seen: set[int] = set()
        cur: int | None = start
        while cur is not None:
            if cur in seen:
                return False
            seen.add(cur)
            nxt = self.waits.get(cur)
            if nxt == start:
                return True
            cur = nxt
        return False

    def acquire(self, key: tuple[str, int], txn_id: int, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        with self.cv:
            while True:
                holder = self.holders.get(key)
                if holder is None or holder == txn_id:
                    self.holders[key] = txn_id
                    self.waits.pop(txn_id, None)
                    self.cv.notify_all()
                    return
                self.waits[txn_id] = holder
                if self._has_cycle(txn_id):
                    self.waits.pop(txn_id, None)
                    raise DeadlockError(f"deadlock detected: transaction {txn_id} chosen as victim")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.waits.pop(txn_id, None)
                    raise SerializationError("row lock acquisition timed out")
                self.cv.wait(timeout=min(0.01, remaining))

    def release_all(self, txn_id: int) -> None:
        with self.cv:
            for rid in [r for r, h in self.holders.items() if h == txn_id]:
                del self.holders[rid]
            self.waits.pop(txn_id, None)
            self.cv.notify_all()


@dataclass
class WriteRecord:
    row_id: int
    version: Version
    is_insert: bool = False
    old_pk: tuple | None = None
    new_pk: tuple | None = None
    table: str = ""


@dataclass
class SavepointState:
    name: str
    write_len: int
    read_rows_len: int
    predicates_len: int


class Transaction:
    def __init__(self, db: Database, read_ts: int, serializable: bool):
        self.db = db
        self.txn_id = db._next_txn_id()
        self.read_ts = read_ts
        self.serializable = serializable
        self.writes: list[WriteRecord] = []
        self.locked_rows: set[int] = set()
        self.read_rows: set[tuple[int, int]] = set()
        self.read_predicates: list[Predicate] = []
        self.savepoints: list[SavepointState] = []
        self.pending_pk: dict[tuple, int] = {}
        self.pending_old_pk: dict[int, tuple] = {}
        self.active = True
        self.statements: list[str] = []

    def lock_row(self, row_id: int, table: str = "") -> None:
        key = (table, row_id)
        if key in self.locked_rows:
            return
        self.db._locks.acquire(key, self.txn_id)
        self.locked_rows.add(key)


# ---------------------------------------------------------------------------
# Three-valued logic helpers
# ---------------------------------------------------------------------------

def _and3(a: Any, b: Any) -> Any:
    if a is False or b is False:
        return False
    if a is None or b is None:
        return None
    return True


def _or3(a: Any, b: Any) -> Any:
    if a is True or b is True:
        return True
    if a is None or b is None:
        return None
    return False


def _not3(a: Any) -> Any:
    return None if a is None else (not a)


def _cmp(op: str, a: Any, b: Any) -> Any:
    if a is None or b is None:
        return None
    try:
        if op == "=":
            return a == b
        if op == "!=":
            return a != b
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        if op == ">=":
            return a >= b
    except TypeError as exc:
        raise DatabaseError(f"incompatible types for comparison: {exc}") from exc
    raise SyntaxErrorDB(f"unknown comparison operator {op}")


def _like(value: str, pattern: str) -> bool:
    parts: list[str] = []
    for ch in pattern:
        if ch == "%":
            parts.append(".*")
        elif ch == "_":
            parts.append(".")
        else:
            parts.append(re.escape(ch))
    return re.fullmatch("".join(parts), str(value), re.DOTALL) is not None


def _truthy(v: Any) -> bool:
    return v is True or (isinstance(v, (int, float)) and not isinstance(v, bool) and v != 0)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._lock = threading.RLock()
        self._locks = LockManager()
        self._tables: dict[str, Table] = {}
        self._ts = 0
        self._vid = 0
        self._txn_seq = 0
        self._history: list[CommitInfo] = []
        self._wal_fp = None
        self._replaying = False
        self._closed = False
        if wal_path:
            self._replay_wal(wal_path)
            self._wal_fp = open(wal_path, "a", encoding="utf-8")

    def _next_vid(self) -> int:
        self._vid += 1
        return self._vid

    def _next_txn_id(self) -> int:
        self._txn_seq += 1
        return self._txn_seq

    def _require_table(self, name: str) -> Table:
        key = name.lower()
        if key not in self._tables:
            raise DatabaseError(f"unknown table: {key}")
        return self._tables[key]

    def _table_name_for_row(self, row_id: int) -> str | None:
        for t in self._tables.values():
            if row_id in t.versions:
                return t.name
        return None

    def _replay_wal(self, path: str) -> None:
        if not os.path.exists(path):
            return
        self._replaying = True
        try:
            with open(path, "r", encoding="utf-8") as fp:
                for line in fp:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                        stmts = obj.get("stmts", [])
                        if not isinstance(stmts, list):
                            break
                    except (ValueError, AttributeError):
                        break  # torn trailing record from crash
                    for s in stmts:
                        conn = self.connect()
                        try:
                            conn.execute(s)
                        finally:
                            conn.close()
        finally:
            self._replaying = False

    def _append_wal(self, stmts: list[str]) -> None:
        if self._wal_fp is not None and not self._replaying and stmts:
            self._wal_fp.write(json.dumps({"stmts": stmts}, ensure_ascii=False) + "\n")
            self._wal_fp.flush()

    def connect(self) -> Connection:
        return Connection(self)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._wal_fp is not None:
                self._wal_fp.flush()
                self._wal_fp.close()
                self._wal_fp = None


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._txn: Transaction | None = None

    def close(self) -> None:
        if self._txn is not None and self._txn.active:
            self._rollback(self._txn)
        self._txn = None

    def execute(self, sql: str) -> QueryResult:
        stmt = parse(sql)
        if isinstance(stmt, Begin):
            if self._txn is not None and self._txn.active:
                raise DatabaseError("transaction already active")
            with self._db._lock:
                txn = Transaction(self._db, self._db._ts, stmt.serializable)
            self._txn = txn
            return QueryResult()
        if isinstance(stmt, Commit):
            if self._txn is None or not self._txn.active:
                raise DatabaseError("no active transaction")
            txn = self._txn
            self._txn = None
            self._commit(txn)
            return QueryResult()
        if isinstance(stmt, Rollback):
            if stmt.savepoint is not None:
                if self._txn is None or not self._txn.active:
                    raise DatabaseError("no active transaction")
                self._rollback_to(self._txn, stmt.savepoint)
                return QueryResult()
            if self._txn is None or not self._txn.active:
                raise DatabaseError("no active transaction")
            txn = self._txn
            self._txn = None
            self._rollback(txn)
            return QueryResult()
        if isinstance(stmt, Savepoint):
            if self._txn is None or not self._txn.active:
                raise DatabaseError("no active transaction")
            self._txn.savepoints.append(SavepointState(
                stmt.name, len(self._txn.writes), len(self._txn.read_rows),
                len(self._txn.read_predicates)))
            return QueryResult()
        if isinstance(stmt, Release):
            if self._txn is None or not self._txn.active:
                raise DatabaseError("no active transaction")
            for i in range(len(self._txn.savepoints) - 1, -1, -1):
                if self._txn.savepoints[i].name == stmt.name:
                    del self._txn.savepoints[i:]
                    break
            else:
                raise DatabaseError(f"unknown savepoint {stmt.name}")
            return QueryResult()

        if self._txn is not None and self._txn.active:
            txn = self._txn
            txn.statements.append(sql)
            try:
                return self._execute(stmt, txn)
            except Exception:
                self._rollback(txn)
                self._txn = None
                raise

        with self._db._lock:
            txn = Transaction(self._db, self._db._ts, False)
        txn.statements.append(sql)
        try:
            res = self._execute(stmt, txn)
            self._commit(txn)
            return res
        except Exception:
            self._rollback(txn)
            raise

    # ---- statement dispatch ----

    def _execute(self, stmt: Statement, txn: Transaction) -> QueryResult:
        db = self._db
        if isinstance(stmt, CreateTable):
            with db._lock:
                name = stmt.name.lower()
                if name in db._tables:
                    raise DatabaseError(f"table already exists: {name}")
                if not any(c.primary_key for c in stmt.columns):
                    raise SyntaxErrorDB("table must declare a PRIMARY KEY")
                db._tables[name] = Table(name, stmt.columns)
            return QueryResult()
        if isinstance(stmt, CreateIndex):
            with db._lock:
                table = db._require_table(stmt.table)
                col = stmt.column.lower()
                if col not in [c.name for c in table.columns]:
                    raise DatabaseError(f"unknown column {col} in index")
                idx = SecondaryIndex(col)
                for rid, chain in table.versions.items():
                    for v in chain:
                        if v.begin_ts is not None and not v.deleted:
                            idx.add(v.values.get(col), rid, v.vid)
                table.indexes[stmt.name.lower()] = idx
            return QueryResult()
        if isinstance(stmt, Insert):
            return self._exec_insert(stmt, txn)
        if isinstance(stmt, Select):
            return self._exec_select(stmt, txn)
        if isinstance(stmt, Update):
            return self._exec_update(stmt, txn)
        if isinstance(stmt, Delete):
            return self._exec_delete(stmt, txn)
        raise SyntaxErrorDB(f"unsupported statement: {type(stmt).__name__}")

    # ---- MVCC helpers ----

    def _visible_version(self, table: Table, row_id: int, txn: Transaction) -> Version | None:
        chain = table.versions.get(row_id)
        if not chain:
            return None
        if len(chain) == 1:
            v = chain[0]
            if v.txn_id == txn.txn_id and v.begin_ts is None:
                return v
            if v.begin_ts is not None and v.begin_ts <= txn.read_ts and \
                    (v.end_ts is None or v.end_ts > txn.read_ts):
                return v
            return None
        for v in reversed(chain):
            if v.txn_id == txn.txn_id and v.begin_ts is None:
                return v
            if v.begin_ts is not None and v.begin_ts <= txn.read_ts and \
                    (v.end_ts is None or v.end_ts > txn.read_ts):
                return v
        return None

    def _table_rows(self, table: Table, txn: Transaction,
                    index_hint: tuple[str, Any] | None = None) -> list[tuple[int, Version]]:
        out: list[tuple[int, Version]] = []
        if index_hint is not None:
            col, val = index_hint
            idx = next((i for i in table.indexes.values() if i.column == col), None)
            if idx is not None:
                seen: set[int] = set()
                for rid, vids in idx.candidates(val).items():
                    v = self._visible_version(table, rid, txn)
                    if v is not None and not v.deleted and v.vid in vids and \
                            v.values.get(col) == val:
                        out.append((rid, v))
                        seen.add(rid)
                for w in txn.writes:
                    if w.table != table.name or w.row_id in seen:
                        continue
                    v = self._visible_version(table, w.row_id, txn)
                    if v is not None and not v.deleted and v.values.get(col) == val:
                        out.append((w.row_id, v))
                        seen.add(w.row_id)
                return out
        for rid in table.versions:
            v = self._visible_version(table, rid, txn)
            if v is not None and not v.deleted:
                out.append((rid, v))
        return out

    # ---- DML ----

    def _coerce(self, value: Any, col: ColumnDef) -> Any:
        if value is None:
            if col.not_null:
                raise DatabaseError(f"NOT NULL constraint violated for column {col.name}")
            return None
        if col.type_name == "INT":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise DatabaseError(f"type error: {col.name} expects INT")
            return int(value)
        if col.type_name == "FLOAT":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise DatabaseError(f"type error: {col.name} expects FLOAT")
            return float(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return str(value)
        return value

    def _pk_of(self, table: Table, values: dict[str, Any]) -> tuple:
        return tuple(values.get(c.name) for c in table.columns if c.primary_key)

    def _check_pk(self, table: Table, pk: tuple, txn: Transaction, exclude_row: int | None) -> None:
        if any(v is None for v in pk):
            return
        owner = table.pk_index.get(pk)
        if owner is not None and owner != exclude_row:
            raise DatabaseError(f"duplicate primary key {pk!r} in {table.name}")
        pending = txn.pending_pk.get(pk)
        if pending is not None and pending != exclude_row:
            raise DatabaseError(f"duplicate primary key {pk!r} in {table.name}")

    def _exec_insert(self, stmt: Insert, txn: Transaction) -> QueryResult:
        db = self._db
        table = db._require_table(stmt.table)
        col_names = [c.name for c in table.columns]
        target = [c.lower() for c in stmt.columns] if stmt.columns else col_names
        for c in target:
            if c not in col_names:
                raise DatabaseError(f"unknown column {c} in {table.name}")
        count = 0
        with db._lock:
            for row_exprs in stmt.rows:
                if len(row_exprs) != len(target):
                    raise SyntaxErrorDB("insert column/value count mismatch")
                vals = {c: None for c in col_names}
                for cname, expr in zip(target, row_exprs):
                    vals[cname] = self._eval(expr, {}, [], txn)
                for c in table.columns:
                    vals[c.name] = self._coerce(vals[c.name], c)
                pk = self._pk_of(table, vals)
                rid = table.next_row_id
                self._check_pk(table, pk, txn, None)
                v = Version(db._next_vid(), txn.txn_id, vals)
                table.versions[rid] = [v]
                table.next_row_id += 1
                txn.writes.append(WriteRecord(rid, v, True, None, pk, table.name))
                txn.pending_pk[pk] = rid
                txn.lock_row(rid, table.name)
                count += 1
        return QueryResult(rowcount=count)

    def _index_hint(self, where: Expr | None, table_alias: str, table: Table) -> tuple[str, Any] | None:
        if where is None:
            return None
        candidates: list[tuple[str, Any]] = []

        def walk(e: Expr) -> None:
            if isinstance(e, Binary) and e.op == "AND":
                walk(e.left)
                walk(e.right)
            elif isinstance(e, Binary) and e.op == "=":
                for a, b in ((e.left, e.right), (e.right, e.left)):
                    if isinstance(a, ColRef) and isinstance(b, Literal) and \
                            (a.table is None or a.table == table_alias) and \
                            a.name in {idx.column for idx in table.indexes.values()} and \
                            b.value is not None:
                        candidates.append((a.name, b.value))

        walk(where)
        return candidates[0] if candidates else None

    def _predicates(self, where: Expr | None, table: str) -> list[Predicate]:
        out: list[Predicate] = []

        def walk(e: Expr) -> None:
            if isinstance(e, Binary) and e.op == "AND":
                walk(e.left)
                walk(e.right)
            elif isinstance(e, Binary) and e.op in ("=", "!=", "<", "<=", ">", ">="):
                for a, b in ((e.left, e.right), (e.right, e.left)):
                    if isinstance(a, ColRef) and a.table is None and isinstance(b, Literal):
                        if b.value is not None:
                            out.append(Predicate(table, a.name, e.op, b.value))
                        return

        if where is not None:
            walk(where)
        return out

    def _exec_update(self, stmt: Update, txn: Transaction) -> QueryResult:
        db = self._db
        table = db._require_table(stmt.table)
        hint = self._index_hint(stmt.where, stmt.table, table)
        rows = self._table_rows(table, txn, hint)
        affected = 0
        for rid, v in sorted(rows, key=lambda x: x[0]):
            cur = self._visible_version(table, rid, txn)
            if cur is None or cur.deleted:
                continue
            if cur.vid != v.vid:
                raise SerializationError("write-write conflict (first-committer-wins)")
            if stmt.where is not None and \
                    self._eval(stmt.where, {table.name: cur.values}, [], txn) is not True:
                continue
            txn.lock_row(rid, table.name)
            cur = self._visible_version(table, rid, txn)
            if cur is None or cur.deleted:
                raise SerializationError("write-write conflict (first-committer-wins)")
            row = dict(cur.values)
            for col, expr in stmt.assignments:
                if col not in row:
                    raise DatabaseError(f"unknown column {col}")
                row[col] = self._eval(expr, {stmt.table: cur.values}, [], txn)
            for c in table.columns:
                row[c.name] = self._coerce(row[c.name], c)
            new_pk = self._pk_of(table, row)
            old_pk = self._pk_of(table, cur.values)
            with db._lock:
                self._check_pk(table, new_pk, txn, rid)
                nv = Version(db._next_vid(), txn.txn_id, row)
                table.versions[rid].append(nv)
                txn.writes.append(WriteRecord(rid, nv, False, old_pk, new_pk, table.name))
                prev_pk = txn.pending_old_pk.get(rid, old_pk)
                if txn.pending_pk.get(prev_pk) == rid:
                    del txn.pending_pk[prev_pk]
                txn.pending_old_pk[rid] = prev_pk
                if all(x is not None for x in new_pk):
                    txn.pending_pk[new_pk] = rid
            affected += 1
        if txn.serializable and stmt.where is not None:
            txn.read_predicates.extend(self._predicates(stmt.where, table.name))
        return QueryResult(rowcount=affected)

    def _exec_delete(self, stmt: Delete, txn: Transaction) -> QueryResult:
        db = self._db
        table = db._require_table(stmt.table)
        hint = self._index_hint(stmt.where, stmt.table, table)
        rows = self._table_rows(table, txn, hint)
        affected = 0
        for rid, v in sorted(rows, key=lambda x: x[0]):
            cur = self._visible_version(table, rid, txn)
            if cur is None or cur.deleted:
                continue
            if cur.vid != v.vid:
                raise SerializationError("write-write conflict (first-committer-wins)")
            if stmt.where is not None and \
                    self._eval(stmt.where, {table.name: cur.values}, [], txn) is not True:
                continue
            txn.lock_row(rid, table.name)
            cur = self._visible_version(table, rid, txn)
            if cur is None or cur.deleted:
                raise SerializationError("write-write conflict (first-committer-wins)")
            old_pk = self._pk_of(table, cur.values)
            nv = Version(db._next_vid(), txn.txn_id, dict(cur.values), deleted=True)
            with db._lock:
                table.versions[rid].append(nv)
                txn.writes.append(WriteRecord(rid, nv, False, old_pk, None, table.name))
                prev_pk = txn.pending_old_pk.get(rid, old_pk)
                if txn.pending_pk.get(prev_pk) == rid:
                    del txn.pending_pk[prev_pk]
                txn.pending_old_pk[rid] = prev_pk
            affected += 1
        if txn.serializable and stmt.where is not None:
            txn.read_predicates.extend(self._predicates(stmt.where, table.name))
        return QueryResult(rowcount=affected)

    # ---- SELECT & expressions ----

    def _exec_select(self, stmt: Select, txn: Transaction) -> QueryResult:
        db = self._db
        tables = {stmt.alias: db._require_table(stmt.table)}
        for j in stmt.joins:
            if j.alias in tables:
                raise DatabaseError(f"duplicate table alias {j.alias}")
            tables[j.alias] = db._require_table(j.table)

        hint = self._index_hint(stmt.where, stmt.alias, tables[stmt.alias]) if not stmt.joins else None
        base_rows = self._table_rows(tables[stmt.alias], txn, hint)
        contexts: list[tuple[dict[str, dict[str, Any]], dict[str, int]]] = [
            ({stmt.alias: v.values}, {stmt.alias: rid}) for rid, v in base_rows
        ]
        for j in stmt.joins:
            jrows = self._table_rows(tables[j.alias], txn)
            new_contexts: list[tuple[dict[str, dict[str, Any]], dict[str, int]]] = []
            for cm, rids in contexts:
                matched = False
                for rid, v in jrows:
                    combined = dict(cm)
                    combined[j.alias] = v.values
                    if _truthy(self._eval(j.on, combined, [], txn)):
                        new_contexts.append((combined, {**rids, j.alias: rid}))
                        matched = True
                if not matched and j.kind == "LEFT":
                    combined = dict(cm)
                    combined[j.alias] = {c.name: None for c in tables[j.alias].columns}
                    new_contexts.append((combined, dict(rids)))
            contexts = new_contexts

        def filtered(e: Expr | None, cm: dict[str, dict[str, Any]]) -> bool:
            if e is None:
                return True
            return self._eval(e, cm, [], txn) is True

        fast_eq = None
        if isinstance(stmt.where, Binary) and stmt.where.op == "=" and \
                isinstance(stmt.where.left, ColRef) and isinstance(stmt.where.right, Literal) and \
                (stmt.where.left.table is None or stmt.where.left.table == stmt.alias):
            fast_eq = (stmt.where.left.name, stmt.where.right.value)
        elif isinstance(stmt.where, Binary) and stmt.where.op == "=" and \
                isinstance(stmt.where.right, ColRef) and isinstance(stmt.where.left, Literal) and \
                (stmt.where.right.table is None or stmt.where.right.table == stmt.alias):
            fast_eq = (stmt.where.right.name, stmt.where.left.value)
        if fast_eq is not None and len(tables) == 1 and fast_eq[1] is not None:
            col, val = fast_eq
            contexts = [(cm, rids) for cm, rids in contexts
                        if cm[stmt.alias].get(col) == val]
        else:
            contexts = [(cm, rids) for cm, rids in contexts if filtered(stmt.where, cm)]
        if stmt.for_update:
            for _cm, rids in sorted(contexts, key=lambda x: tuple(sorted(x[1].values()))):
                for alias, rid in sorted(rids.items()):
                    txn.lock_row(rid, tables[alias].name)

        if txn.serializable:
            for aname, tbl in tables.items():
                txn.read_predicates.extend(self._predicates(stmt.where, tbl.name))
                for _cm, rids in contexts:
                    if aname in rids:
                        v = self._visible_version(tbl, rids[aname], txn)
                        if v is not None:
                            txn.read_rows.add((rids[aname], v.vid))

        has_agg = bool(stmt.group_by) or any(self._has_agg(e) for e, _ in stmt.items) or \
            (stmt.having is not None and self._has_agg(stmt.having)) or \
            any(self._has_agg(o.expr) for o in stmt.order_by)

        out_cols = self._select_columns(stmt, tables)
        order_ctxs: list[dict[str, dict[str, Any]]] = []
        rows_out: list[tuple] = []
        if has_agg:
            groups: dict[tuple, list[dict[str, dict[str, Any]]]] = {}
            group_order: list[tuple] = []
            for cm, _rids in contexts:
                key = tuple(self._eval(ge, cm, [], txn) for ge in stmt.group_by)
                if key not in groups:
                    groups[key] = []
                    group_order.append(key)
                groups[key].append(cm)
            if not group_order:
                group_order.append(())
                groups[()] = []
            for key in group_order:
                members = groups[key]
                rep = members[0] if members else {}
                if stmt.having is not None and self._eval(stmt.having, rep, members, txn) is not True:
                    continue
                vals: list[Any] = []
                for e, _ in stmt.items:
                    if isinstance(e, Star):
                        vals.extend(self._project(e, rep, txn))
                    else:
                        vals.append(self._eval(e, rep, members, txn))
                order_ctxs.append(rep)
                rows_out.append(tuple(vals))
        else:
            fast_cols = [e.name for e, _ in stmt.items] if len(tables) == 1 and \
                all(isinstance(e, ColRef) and (e.table is None or e.table == stmt.alias)
                    for e, _ in stmt.items) else None
            for cm, _rids in contexts:
                order_ctxs.append(cm)
                if fast_cols is not None:
                    vals = [cm[stmt.alias].get(c) for c in fast_cols]
                else:
                    vals = []
                    for e, _ in stmt.items:
                        vals.extend(self._project(e, cm, txn))
                rows_out.append(tuple(vals))
        result = QueryResult(columns=out_cols, rows=rows_out, rowcount=len(rows_out))

        if stmt.order_by:
            col_index = {name.lower(): i for i, name in enumerate(result.columns)}
            decorated: list[tuple[list[Any], tuple]] = []
            for cm, row in zip(order_ctxs, result.rows):
                keys: list[Any] = []
                for o in stmt.order_by:
                    if isinstance(o.expr, ColRef) and o.expr.name.lower() in col_index:
                        keys.append(row[col_index[o.expr.name.lower()]])
                    else:
                        keys.append(self._eval(o.expr, cm, [], txn))
                decorated.append((keys, row))
            for kpos, o in reversed(list(enumerate(stmt.order_by))):
                def _cmp_rows(a, b, pos=kpos, desc=o.desc):
                    va, vb = a[0][pos], b[0][pos]
                    if va is None or vb is None:
                        return 0 if va is None and vb is None else (1 if va is None else -1)
                    try:
                        r = (va > vb) - (va < vb)
                    except TypeError:
                        r = 0
                    return -r if desc else r
                decorated.sort(key=functools.cmp_to_key(_cmp_rows))
            result.rows = [d[1] for d in decorated]

        if stmt.distinct:
            seen: set[tuple] = set()
            dedup: list[tuple] = []
            for r in result.rows:
                if r not in seen:
                    seen.add(r)
                    dedup.append(r)
            result.rows = dedup
        if stmt.offset:
            result.rows = result.rows[stmt.offset:]
        if stmt.limit is not None:
            result.rows = result.rows[:stmt.limit]
        result.rowcount = len(result.rows)
        return result

    def _has_agg(self, expr: Expr) -> bool:
        if isinstance(expr, FuncCall):
            return expr.name in ("COUNT", "SUM", "AVG", "MIN", "MAX")
        if isinstance(expr, Binary):
            return self._has_agg(expr.left) or self._has_agg(expr.right)
        if isinstance(expr, Unary):
            return self._has_agg(expr.operand)
        if isinstance(expr, (IsNull, InList, Between, Like)):
            return self._has_agg(expr.operand)
        return False

    def _project(self, expr: Expr, cm: dict[str, dict[str, Any]], txn: Transaction) -> list[Any]:
        if isinstance(expr, Star):
            names = [expr.table] if expr.table is not None else list(cm.keys())
            out: list[Any] = []
            for name in names:
                out.extend(cm.get(name, {}).values())
            return out
        return [self._eval(expr, cm, [], txn)]

    def _select_columns(self, stmt: Select, tables: dict[str, Table]) -> list[str]:
        cols: list[str] = []
        for expr, alias in stmt.items:
            if alias is not None:
                cols.append(alias.lower())
            elif isinstance(expr, Star):
                if expr.table is not None:
                    cols.extend(c.name for c in tables[expr.table].columns)
                else:
                    for tname in tables:
                        cols.extend(c.name for c in tables[tname].columns)
            elif isinstance(expr, ColRef):
                cols.append(expr.name)
            else:
                cols.append(_expr_name(expr))
        return cols

    def _eval(self, expr: Expr, cm: dict[str, dict[str, Any]],
              group: list[dict[str, dict[str, Any]]], txn: Transaction) -> Any:
        if isinstance(expr, Literal):
            return expr.value
        if isinstance(expr, Star):
            raise SyntaxErrorDB("'*' is only valid in COUNT(*) or SELECT *")
        if isinstance(expr, ColRef):
            if expr.table is not None:
                if expr.table not in cm:
                    raise DatabaseError(f"unknown table alias {expr.table}")
                return cm[expr.table].get(expr.name)
            for vals in cm.values():
                if expr.name in vals:
                    return vals[expr.name]
            return None
        if isinstance(expr, Unary):
            v = self._eval(expr.operand, cm, group, txn)
            if expr.op == "NOT":
                return _not3(v)
            if v is None:
                return None
            return -v if expr.op == "-" else +v
        if isinstance(expr, Binary):
            op = expr.op
            if op == "AND":
                return _and3(self._eval(expr.left, cm, group, txn),
                             self._eval(expr.right, cm, group, txn))
            if op == "OR":
                return _or3(self._eval(expr.left, cm, group, txn),
                            self._eval(expr.right, cm, group, txn))
            a = self._eval(expr.left, cm, group, txn)
            b = self._eval(expr.right, cm, group, txn)
            if op in ("=", "!=", "<", "<=", ">", ">="):
                return _cmp(op, a, b)
            if a is None or b is None:
                return None
            try:
                if op == "+":
                    return a + b
                if op == "-":
                    return a - b
                if op == "*":
                    return a * b
                if op == "/":
                    if b == 0:
                        raise DatabaseError("division by zero")
                    return a / b
                if op == "%":
                    if b == 0:
                        raise DatabaseError("division by zero")
                    return a % b
            except TypeError as exc:
                raise DatabaseError(f"invalid arithmetic: {exc}") from exc
            raise SyntaxErrorDB(f"unknown operator {op}")
        if isinstance(expr, IsNull):
            v = self._eval(expr.operand, cm, group, txn)
            return (v is not None) if expr.negated else (v is None)
        if isinstance(expr, InList):
            v = self._eval(expr.operand, cm, group, txn)
            if v is None:
                return None
            found = False
            unknown = False
            for item in expr.items:
                iv = self._eval(item, cm, group, txn)
                if iv is None:
                    unknown = True
                elif iv == v:
                    found = True
            res: Any = True if found else (None if unknown else False)
            return _not3(res) if expr.negated else res
        if isinstance(expr, Between):
            v = self._eval(expr.operand, cm, group, txn)
            lo = self._eval(expr.low, cm, group, txn)
            hi = self._eval(expr.high, cm, group, txn)
            res = _and3(_cmp(">=", v, lo), _cmp("<=", v, hi))
            return _not3(res) if expr.negated else res
        if isinstance(expr, Like):
            v = self._eval(expr.operand, cm, group, txn)
            p = self._eval(expr.pattern, cm, group, txn)
            res = None if (v is None or p is None) else _like(v, p)
            return _not3(res) if expr.negated else res
        if isinstance(expr, FuncCall):
            return self._eval_func(expr, cm, group, txn)
        raise SyntaxErrorDB(f"unsupported expression {type(expr).__name__}")

    def _eval_func(self, fn: FuncCall, cm: dict[str, dict[str, Any]],
                   group: list[dict[str, dict[str, Any]]], txn: Transaction) -> Any:
        name = fn.name
        if name not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
            raise SyntaxErrorDB(f"unknown function {name}")
        if isinstance(fn.args[0], Star):
            if name != "COUNT":
                raise SyntaxErrorDB("'*' is only allowed in COUNT(*)")
            return len(group)
        vals: list[Any] = []
        for member in group:
            vals.append(self._eval(fn.args[0], member, [], txn))
        if fn.distinct:
            vals = list(dict.fromkeys(vals))
        non_null = [v for v in vals if v is not None]
        if name == "COUNT":
            return len(non_null)
        if not non_null:
            return None
        if name == "SUM":
            return sum(non_null)
        if name == "AVG":
            return sum(non_null) / len(non_null)
        if name == "MIN":
            return min(non_null)
        if name == "MAX":
            return max(non_null)
        return None

    # ---- commit / rollback / SSI / WAL ----

    def _ssi_conflict(self, db: Database, txn: Transaction) -> bool:
        if not txn.serializable:
            return False
        txn_writes = {w.row_id: w for w in txn.writes}
        txn_read_ids = {r for r, _ in txn.read_rows}
        for u in reversed(db._history):
            if u.commit_ts <= txn.read_ts:
                continue
            # U -> T rw anti-dependency: U overwrote a row or predicate T read.
            rw_u_t = bool(u.write_rows & txn_read_ids)
            if not rw_u_t:
                for rid, vals in u.written_values.items():
                    tbl = db._table_name_for_row(rid)
                    if tbl and any(p.matches(tbl, vals) for p in txn.read_predicates):
                        rw_u_t = True
                        break
            # T -> U rw anti-dependency: T wrote a row or predicate U read.
            rw_t_u = bool(txn_writes.keys() & u.read_row_ids)
            if not rw_t_u:
                for w in txn.writes:
                    if any(p.matches(w.table, w.version.values) for p in u.read_predicates):
                        rw_t_u = True
                        break
            if rw_u_t and rw_t_u:
                return True
        return False

    def _commit(self, txn: Transaction) -> None:
        db = self._db
        try:
            with db._lock:
                if not txn.active:
                    raise DatabaseError("transaction is not active")
                self._verify_write_conflicts(txn)
                if self._ssi_conflict(db, txn):
                    raise SerializationError("serializable isolation violation (rw dependency cycle)")
                commit_ts = db._ts + 1
                db._ts = commit_ts
                for w in txn.writes:
                    v = w.version
                    v.begin_ts = commit_ts
                    table = db._tables[w.table]
                    chain = table.versions[w.row_id]
                    for prev in reversed(chain):
                        if prev is v:
                            continue
                        if prev.begin_ts is not None and prev.begin_ts <= txn.read_ts and \
                                (prev.end_ts is None or prev.end_ts > txn.read_ts):
                            if prev.end_ts is None or prev.end_ts > commit_ts:
                                prev.end_ts = commit_ts
                            break
                    if w.old_pk is not None:
                        if table.pk_index.get(w.old_pk) == w.row_id:
                            del table.pk_index[w.old_pk]
                    if not v.deleted:
                        pk = self._pk_of(table, v.values)
                        if all(x is not None for x in pk):
                            table.pk_index[pk] = w.row_id
                        for idx in table.indexes.values():
                            idx.add(v.values.get(idx.column), w.row_id, v.vid)
                read_row_ids = {r for r, _ in txn.read_rows}
                db._history.append(CommitInfo(
                    txn.txn_id, commit_ts, set(txn.read_rows), read_row_ids,
                    {w.row_id for w in txn.writes}, list(txn.read_predicates),
                    {w.row_id: ({} if w.version.deleted else dict(w.version.values))
                     for w in txn.writes},
                ))
                if len(db._history) > 512:
                    del db._history[:len(db._history) - 512]
                txn.active = False
                txn.pending_pk.clear()
                txn.pending_old_pk.clear()
                db._append_wal(txn.statements)
        finally:
            db._locks.release_all(txn.txn_id)

    def _verify_write_conflicts(self, txn: Transaction) -> None:
        db = self._db
        seen: set[int] = set()
        for w in txn.writes:
            if w.row_id in seen:
                continue
            seen.add(w.row_id)
            chain = db._tables[w.table].versions.get(w.row_id, [])
            latest_committed = None
            base = None
            for v in chain:
                if v.begin_ts is not None:
                    latest_committed = v
                    if v.begin_ts <= txn.read_ts and (v.end_ts is None or v.end_ts > txn.read_ts):
                        base = v
            if w.is_insert:
                if latest_committed is not None and latest_committed.txn_id != txn.txn_id:
                    raise SerializationError("insert conflict: primary key concurrently committed")
            elif base is not None and latest_committed is not None and \
                    latest_committed.vid != base.vid:
                raise SerializationError("write-write conflict (first-committer-wins)")

    def _undo_write(self, txn: Transaction, w: WriteRecord) -> None:
        db = self._db
        chain = db._tables[w.table].versions.get(w.row_id)
        if chain is not None and w.version in chain:
            chain.remove(w.version)
            if not chain:
                del db._tables[w.table].versions[w.row_id]
        if w.new_pk is not None and txn.pending_pk.get(w.new_pk) == w.row_id:
            del txn.pending_pk[w.new_pk]
        if w.row_id in txn.pending_old_pk:
            old = txn.pending_old_pk.pop(w.row_id)
            if all(x is not None for x in old):
                txn.pending_pk[old] = w.row_id

    def _rollback_to(self, txn: Transaction, name: str) -> None:
        db = self._db
        idx = None
        for i in range(len(txn.savepoints) - 1, -1, -1):
            if txn.savepoints[i].name == name:
                idx = i
                break
        if idx is None:
            raise DatabaseError(f"unknown savepoint {name}")
        sp = txn.savepoints[idx]
        with db._lock:
            while len(txn.writes) > sp.write_len:
                self._undo_write(txn, txn.writes.pop())
            txn.read_rows = set(list(txn.read_rows)[:sp.read_rows_len])
            del txn.read_predicates[sp.predicates_len:]
            del txn.savepoints[idx + 1:]

    def _rollback(self, txn: Transaction) -> None:
        db = self._db
        try:
            with db._lock:
                txn.active = False
                while txn.writes:
                    self._undo_write(txn, txn.writes.pop())
                txn.pending_pk.clear()
                txn.pending_old_pk.clear()
        finally:
            db._locks.release_all(txn.txn_id)


def _expr_name(expr: Expr) -> str:
    if isinstance(expr, ColRef):
        return expr.name
    if isinstance(expr, FuncCall):
        return f"{expr.name.lower()}({'*' if isinstance(expr.args[0], Star) else _expr_name(expr.args[0])})"
    if isinstance(expr, Literal):
        return str(expr.value)
    if isinstance(expr, Binary):
        return f"{_expr_name(expr.left)}{expr.op}{_expr_name(expr.right)}"
    return "expr"
