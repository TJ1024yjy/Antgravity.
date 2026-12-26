from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
import re
import threading
from typing import Any

from mvccdb.errors import (
    DatabaseError,
    DeadlockError,
    SerializationError,
    SyntaxErrorDB,
)
from mvccdb.lock_manager import LockManager
from mvccdb.sql_parser import (
    BeginStmt,
    BetweenExpr,
    BinaryOp,
    ColumnDef,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    FuncCall,
    InExpr,
    InsertStmt,
    IsNull,
    LikeExpr,
    Literal,
    ReleaseStmt,
    RollbackStmt,
    RollbackToStmt,
    SavepointStmt,
    SelectStmt,
    Star,
    UnaryOp,
    UpdateStmt,
    parse_sql,
)


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


class Version:
    __slots__ = ("row_id", "data", "created_by", "created_ts", "deleted_by", "deleted_ts")

    def __init__(
        self,
        row_id: int,
        data: dict[str, Any],
        created_by: int,
        created_ts: int | None = None,
    ):
        self.row_id = row_id
        self.data = data
        self.created_by = created_by
        self.created_ts = created_ts
        self.deleted_by: int | None = None
        self.deleted_ts: int | None = None

    def is_visible(self, tx_id: int, snapshot_ts: int) -> bool:
        if self.created_by != tx_id:
            if self.created_ts is None or self.created_ts > snapshot_ts:
                return False
        if self.deleted_by == tx_id:
            return False
        if self.deleted_ts is not None and self.deleted_ts <= snapshot_ts:
            return False
        return True


class Table:
    def __init__(self, name: str, columns: list[ColumnDef]):
        self.name = name
        self.columns = columns
        self.col_names = [c.name for c in columns]
        self.col_map = {c.name: c for c in columns}
        self.pk_col: str | None = None
        for c in columns:
            if c.primary_key:
                self.pk_col = c.name
                break
        self.rows: dict[int, list[Version]] = {}
        self.next_row_id = 1
        self.pk_buckets: dict[Any, set[int]] = {}
        self.indexes: dict[str, tuple[str, dict[Any, set[int]]]] = {}  # idx_name -> (col, buckets)
        self.col_to_index: dict[str, str] = {}
        self.lock = threading.RLock()

    def create_index(self, idx_name: str, col_name: str) -> None:
        if col_name not in self.col_map:
            raise DatabaseError(f"Unknown column {col_name} on table {self.name}")
        with self.lock:
            if idx_name in self.indexes:
                raise DatabaseError(f"Index already exists: {idx_name}")
            buckets: dict[Any, set[int]] = {}
            for rid, chain in self.rows.items():
                for v in chain:
                    val = v.data.get(col_name)
                    if val is not None:
                        buckets.setdefault(val, set()).add(rid)
            self.indexes[idx_name] = (col_name, buckets)
            self.col_to_index[col_name] = idx_name

    def add_to_indexes(self, rid: int, data: dict[str, Any]) -> None:
        if self.pk_col is not None:
            pk_val = data.get(self.pk_col)
            if pk_val is not None:
                self.pk_buckets.setdefault(pk_val, set()).add(rid)
        for _, (col, buckets) in self.indexes.items():
            val = data.get(col)
            if val is not None:
                buckets.setdefault(val, set()).add(rid)

    def get_index_buckets(self, col_name: str) -> dict[Any, set[int]] | None:
        if col_name == self.pk_col:
            return self.pk_buckets
        idx_name = self.col_to_index.get(col_name)
        if idx_name is not None:
            return self.indexes[idx_name][1]
        return None


class Transaction:
    def __init__(self, tx_id: int, snapshot_ts: int, isolation: str, autocommit: bool = False):
        self.tx_id = tx_id
        self.snapshot_ts = snapshot_ts
        self.isolation = isolation
        self.autocommit = autocommit
        self.created_versions: list[Version] = []
        self.deleted_versions: list[Version] = []
        self.undo_log: list[tuple] = []
        self.savepoints: list[tuple[str, int, int]] = []  # (name, undo_len, read_pred_len)
        self.read_predicates: list[tuple[str, Any]] = []
        self.write_summaries: list[tuple[str, dict | None, dict | None]] = []
        self.wal_ops: list[dict] = []
        self.has_writes = False


# ---------------------------------------------------------------------------
# Three-valued logic expression evaluation
# ---------------------------------------------------------------------------


def _like_match(text: str, pattern: str) -> bool:
    regex_parts = ["^"]
    for ch in pattern:
        if ch == "%":
            regex_parts.append(".*")
        elif ch == "_":
            regex_parts.append(".")
        else:
            regex_parts.append(re.escape(ch))
    regex_parts.append("$")
    return re.match("".join(regex_parts), text, re.DOTALL) is not None


def _coerce_value(val: Any, col_def: ColumnDef) -> Any:
    if val is None:
        if col_def.not_null:
            raise DatabaseError(f"NOT NULL constraint failed: {col_def.name}")
        return None
    ct = col_def.col_type
    if ct == "INT":
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, int):
            return val
        if isinstance(val, float) and val.is_integer():
            return int(val)
        try:
            return int(val)
        except (ValueError, TypeError) as exc:
            raise DatabaseError(f"Expected INT for column {col_def.name}, got {val!r}") from exc
    if ct == "FLOAT":
        try:
            return float(val)
        except (ValueError, TypeError) as exc:
            raise DatabaseError(f"Expected FLOAT for column {col_def.name}, got {val!r}") from exc
    if ct == "TEXT":
        return str(val)
    return val


def _eval_expr(expr: Any, env: dict[str, Any], agg_cache: dict[int, Any] | None = None) -> Any:
    if isinstance(expr, Literal):
        return expr.value
    if isinstance(expr, ColumnRef):
        if expr.table is not None:
            key = f"{expr.table}.{expr.name}"
            if key in env:
                return env[key]
            raise DatabaseError(f"Unknown column: {key}")
        if expr.name in env:
            return env[expr.name]
        raise DatabaseError(f"Unknown column: {expr.name}")
    if isinstance(expr, FuncCall):
        if agg_cache is not None and id(expr) in agg_cache:
            return agg_cache[id(expr)]
        raise DatabaseError(f"Aggregate function {expr.name} not allowed here")
    if isinstance(expr, UnaryOp):
        v = _eval_expr(expr.operand, env, agg_cache)
        if expr.op == "NOT":
            if v is None:
                return None
            return not bool(v)
        if v is None:
            return None
        return -v if expr.op == "-" else +v
    if isinstance(expr, IsNull):
        v = _eval_expr(expr.expr, env, agg_cache)
        res = v is None
        return (not res) if expr.negated else res
    if isinstance(expr, InExpr):
        lhs = _eval_expr(expr.expr, env, agg_cache)
        has_null = False
        matched = False
        for ve in expr.values:
            rv = _eval_expr(ve, env, agg_cache)
            if lhs is None or rv is None:
                has_null = True
            elif lhs == rv:
                matched = True
                break
        if matched:
            res: bool | None = True
        elif has_null:
            res = None
        else:
            res = False
        if res is None:
            return None
        return (not res) if expr.negated else res
    if isinstance(expr, BetweenExpr):
        v = _eval_expr(expr.expr, env, agg_cache)
        lo = _eval_expr(expr.low, env, agg_cache)
        hi = _eval_expr(expr.high, env, agg_cache)
        ge = None if (v is None or lo is None) else (v >= lo)
        le = None if (v is None or hi is None) else (v <= hi)
        if ge is False or le is False:
            res = False
        elif ge is None or le is None:
            res = None
        else:
            res = True
        if res is None:
            return None
        return (not res) if expr.negated else res
    if isinstance(expr, LikeExpr):
        v = _eval_expr(expr.expr, env, agg_cache)
        pat = _eval_expr(expr.pattern, env, agg_cache)
        if v is None or pat is None:
            return None
        res = _like_match(str(v), str(pat))
        return (not res) if expr.negated else res
    if isinstance(expr, BinaryOp):
        op = expr.op
        if op == "AND":
            lv = _eval_expr(expr.left, env, agg_cache)
            if lv is False:
                return False
            rv = _eval_expr(expr.right, env, agg_cache)
            if rv is False:
                return False
            if lv is None or rv is None:
                return None
            return True
        if op == "OR":
            lv = _eval_expr(expr.left, env, agg_cache)
            if lv is True:
                return True
            rv = _eval_expr(expr.right, env, agg_cache)
            if rv is True:
                return True
            if lv is None or rv is None:
                return None
            return False

        lv = _eval_expr(expr.left, env, agg_cache)
        rv = _eval_expr(expr.right, env, agg_cache)
        if lv is None or rv is None:
            return None
        if op == "+":
            return lv + rv
        if op == "-":
            return lv - rv
        if op == "*":
            return lv * rv
        if op == "/":
            if rv == 0:
                raise DatabaseError("Division by zero")
            return lv / rv
        if op == "=":
            return lv == rv
        if op == "!=":
            return lv != rv
        if op == "<":
            return lv < rv
        if op == "<=":
            return lv <= rv
        if op == ">":
            return lv > rv
        if op == ">=":
            return lv >= rv
    raise SyntaxErrorDB(f"Unsupported expression node: {expr!r}")


def _collect_aggs(expr: Any, out: list[FuncCall]) -> None:
    if isinstance(expr, FuncCall):
        out.append(expr)
        return
    if isinstance(expr, BinaryOp):
        _collect_aggs(expr.left, out)
        _collect_aggs(expr.right, out)
    elif isinstance(expr, UnaryOp):
        _collect_aggs(expr.operand, out)
    elif isinstance(expr, IsNull):
        _collect_aggs(expr.expr, out)
    elif isinstance(expr, InExpr):
        _collect_aggs(expr.expr, out)
        for v in expr.values:
            _collect_aggs(v, out)
    elif isinstance(expr, BetweenExpr):
        _collect_aggs(expr.expr, out)
        _collect_aggs(expr.low, out)
        _collect_aggs(expr.high, out)
    elif isinstance(expr, LikeExpr):
        _collect_aggs(expr.expr, out)
        _collect_aggs(expr.pattern, out)


def _compute_agg(fn: FuncCall, envs: list[dict[str, Any]]) -> Any:
    name = fn.name.upper()
    if name == "COUNT":
        if fn.is_star:
            return len(envs)
        return sum(1 for e in envs if _eval_expr(fn.arg, e) is not None)
    vals = []
    for e in envs:
        v = _eval_expr(fn.arg, e)
        if v is not None:
            vals.append(v)
    if not vals:
        return None
    if name == "SUM":
        return sum(vals)
    if name == "AVG":
        return sum(vals) / len(vals)
    if name == "MIN":
        return min(vals)
    if name == "MAX":
        return max(vals)
    raise SyntaxErrorDB(f"Unknown aggregate function: {name}")


def _expr_label(expr: Any, alias: str | None) -> str:
    if alias:
        return alias
    if isinstance(expr, ColumnRef):
        return expr.name
    if isinstance(expr, FuncCall):
        if expr.is_star:
            return f"{expr.name.lower()}(*)"
        if isinstance(expr.arg, ColumnRef):
            return f"{expr.name.lower()}({expr.arg.name})"
        return expr.name.lower()
    return "expr"


def _extract_conjuncts(expr: Any) -> list[Any]:
    if expr is None:
        return []
    if isinstance(expr, BinaryOp) and expr.op == "AND":
        return _extract_conjuncts(expr.left) + _extract_conjuncts(expr.right)
    return [expr]


# ---------------------------------------------------------------------------
# Database & Connection
# ---------------------------------------------------------------------------


class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._meta_lock = threading.RLock()
        self._commit_lock = threading.Lock()
        self._tables: dict[str, Table] = {}
        self._lock_manager = LockManager()
        self._next_tx_id = 1
        self._commit_ts = 0
        self._active_serializable: dict[int, int] = {}  # tx_id -> snapshot_ts
        self._committed_writes: list[tuple[int, str, dict | None, dict | None]] = []
        self._wal_lock = threading.Lock()
        self._replaying = False

        if self.wal_path and os.path.exists(self.wal_path):
            self._replay_wal()

    def connect(self) -> "Connection":
        return Connection(self)

    def close(self) -> None:
        pass

    def _next_id(self) -> int:
        with self._meta_lock:
            tid = self._next_tx_id
            self._next_tx_id += 1
            return tid

    def _current_ts(self) -> int:
        with self._meta_lock:
            return self._commit_ts

    def _get_table(self, name: str) -> Table:
        with self._meta_lock:
            tbl = self._tables.get(name)
            if tbl is None:
                raise DatabaseError(f"Unknown table: {name}")
            return tbl

    def _append_wal(self, record: dict) -> None:
        if not self.wal_path or self._replaying:
            return
        parent = os.path.dirname(os.path.abspath(self.wal_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        line = json.dumps(record) + "\n"
        with self._wal_lock:
            with open(self.wal_path, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())

    def _replay_wal(self) -> None:
        assert self.wal_path is not None
        self._replaying = True
        try:
            with open(self.wal_path, "r", encoding="utf-8") as f:
                for raw in f:
                    line = raw.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        # Ignore torn trailing WAL line
                        break
                    kind = rec.get("kind")
                    if kind == "create_table":
                        cols = [
                            ColumnDef(
                                c["name"],
                                c["col_type"],
                                primary_key=c.get("primary_key", False),
                                not_null=c.get("not_null", False),
                            )
                            for c in rec["columns"]
                        ]
                        tname = rec["name"]
                        if tname not in self._tables:
                            self._tables[tname] = Table(tname, cols)
                    elif kind == "create_index":
                        tbl = self._tables.get(rec["table"])
                        if tbl and rec["name"] not in tbl.indexes:
                            tbl.create_index(rec["name"], rec["column"])
                    elif kind == "tx_commit":
                        self._commit_ts += 1
                        cts = self._commit_ts
                        tx_id = self._next_id()
                        for op in rec["ops"]:
                            tbl = self._tables.get(op["table"])
                            if not tbl:
                                continue
                            if op["op"] == "insert":
                                rid = op["row_id"]
                                if rid >= tbl.next_row_id:
                                    tbl.next_row_id = rid + 1
                                ver = Version(rid, dict(op["data"]), created_by=tx_id, created_ts=cts)
                                tbl.rows.setdefault(rid, []).append(ver)
                                tbl.add_to_indexes(rid, ver.data)
                            elif op["op"] == "delete":
                                rid = op["row_id"]
                                chain = tbl.rows.get(rid, ())
                                for v in reversed(chain):
                                    if v.deleted_ts is None:
                                        v.deleted_by = tx_id
                                        v.deleted_ts = cts
                                        break
        finally:
            self._replaying = False

    def _begin_tx(self, isolation: str, autocommit: bool = False) -> Transaction:
        with self._meta_lock:
            tid = self._next_tx_id
            self._next_tx_id += 1
            snap = self._commit_ts
            if isolation == "SERIALIZABLE":
                self._active_serializable[tid] = snap
        return Transaction(tid, snap, isolation, autocommit=autocommit)

    def _rollback_tx(self, tx: Transaction) -> None:
        self._undo_to(tx, 0)
        with self._meta_lock:
            self._active_serializable.pop(tx.tx_id, None)
        self._lock_manager.release_all(tx.tx_id)

    def _undo_to(self, tx: Transaction, target_len: int) -> None:
        while len(tx.undo_log) > target_len:
            entry = tx.undo_log.pop()
            kind = entry[0]
            if kind == "insert":
                _, tbl, rid, ver = entry
                with tbl.lock:
                    chain = tbl.rows.get(rid)
                    if chain and ver in chain:
                        chain.remove(ver)
                    if chain is not None and not chain:
                        del tbl.rows[rid]
                if ver in tx.created_versions:
                    tx.created_versions.remove(ver)
            elif kind == "delete":
                _, tbl, ver = entry
                with tbl.lock:
                    ver.deleted_by = None
                if ver in tx.deleted_versions:
                    tx.deleted_versions.remove(ver)

    def _predicate_matches(self, table_name: str, where_expr: Any, data: dict[str, Any]) -> bool:
        if where_expr is None:
            return True
        env = dict(data)
        for k, v in data.items():
            env[f"{table_name}.{k}"] = v
        try:
            return _eval_expr(where_expr, env) is True
        except DatabaseError:
            return True

    def _commit_tx(self, tx: Transaction) -> None:
        try:
            with self._commit_lock:
                # Serializable write-skew check (RW anti-dependency detection)
                if tx.isolation == "SERIALIZABLE" and tx.has_writes:
                    for cts, w_tbl, old_d, new_d in self._committed_writes:
                        if cts <= tx.snapshot_ts:
                            continue
                        for r_tbl, r_where in tx.read_predicates:
                            if r_tbl != w_tbl:
                                continue
                            if old_d is not None and self._predicate_matches(w_tbl, r_where, old_d):
                                raise SerializationError("Write skew / serialization conflict detected")
                            if new_d is not None and self._predicate_matches(w_tbl, r_where, new_d):
                                raise SerializationError("Write skew / phantom serialization conflict detected")

                with self._meta_lock:
                    self._commit_ts += 1
                    cts = self._commit_ts

                for ver in tx.created_versions:
                    ver.created_ts = cts
                for ver in tx.deleted_versions:
                    ver.deleted_ts = cts

                if tx.wal_ops:
                    self._append_wal({"kind": "tx_commit", "ops": tx.wal_ops})

                with self._meta_lock:
                    self._active_serializable.pop(tx.tx_id, None)
                    if self._active_serializable:
                        for w_tbl, old_d, new_d in tx.write_summaries:
                            self._committed_writes.append((cts, w_tbl, old_d, new_d))
                        min_snap = min(self._active_serializable.values())
                        if len(self._committed_writes) > 64:
                            self._committed_writes = [
                                w for w in self._committed_writes if w[0] > min_snap
                            ]
                    else:
                        if self._committed_writes:
                            self._committed_writes.clear()
        except SerializationError:
            self._rollback_tx(tx)
            raise
        finally:
            self._lock_manager.release_all(tx.tx_id)


class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._tx: Transaction | None = None

    def close(self) -> None:
        if self._tx is not None:
            tx = self._tx
            self._tx = None
            self._db._rollback_tx(tx)

    def _scan_table_versions(
        self, tbl: Table, tx: Transaction, where_expr: Any = None, use_alias: str | None = None
    ) -> list[Version]:
        # Only use single-table index lookup when no alias mismatch
        candidate_ids: set[int] | None = None
        if where_expr is not None:
            for conj in _extract_conjuncts(where_expr):
                if isinstance(conj, BinaryOp) and conj.op == "=":
                    col_ref = None
                    lit = None
                    if isinstance(conj.left, ColumnRef) and isinstance(conj.right, Literal):
                        col_ref, lit = conj.left, conj.right
                    elif isinstance(conj.right, ColumnRef) and isinstance(conj.left, Literal):
                        col_ref, lit = conj.right, conj.left
                    if col_ref is not None and lit is not None:
                        if col_ref.table is None or col_ref.table in (tbl.name, use_alias):
                            buckets = tbl.get_index_buckets(col_ref.name)
                            if buckets is not None:
                                ids = buckets.get(lit.value, set())
                                if candidate_ids is None:
                                    candidate_ids = set(ids)
                                else:
                                    candidate_ids &= ids

        visible: list[Version] = []
        with tbl.lock:
            if candidate_ids is not None:
                for rid in candidate_ids:
                    chain = tbl.rows.get(rid)
                    if not chain:
                        continue
                    for v in chain:
                        if v.is_visible(tx.tx_id, tx.snapshot_ts):
                            visible.append(v)
            else:
                for chain in tbl.rows.values():
                    for v in chain:
                        if v.is_visible(tx.tx_id, tx.snapshot_ts):
                            visible.append(v)
        return visible

    def _row_env(self, alias: str, tbl_name: str, data: dict[str, Any]) -> dict[str, Any]:
        env = dict(data)
        for k, v in data.items():
            env[f"{alias}.{k}"] = v
            if alias != tbl_name:
                env[f"{tbl_name}.{k}"] = v
        return env

    def _exec_in_tx(self, stmt, tx: Transaction) -> QueryResult:
        if isinstance(stmt, InsertStmt):
            return self._exec_insert(stmt, tx)
        if isinstance(stmt, SelectStmt):
            return self._exec_select(stmt, tx)
        if isinstance(stmt, UpdateStmt):
            return self._exec_update(stmt, tx)
        if isinstance(stmt, DeleteStmt):
            return self._exec_delete(stmt, tx)
        raise SyntaxErrorDB(f"Unsupported statement: {stmt!r}")

    def _exec_insert(self, stmt: InsertStmt, tx: Transaction) -> QueryResult:
        tbl = self._db._get_table(stmt.table)
        target_cols = stmt.columns if stmt.columns is not None else tbl.col_names
        for c in target_cols:
            if c not in tbl.col_map:
                raise DatabaseError(f"Unknown column: {c}")

        stmt_undo_mark = len(tx.undo_log)
        stmt_wal_mark = len(tx.wal_ops)
        stmt_ws_mark = len(tx.write_summaries)
        inserted = 0

        try:
            for val_exprs in stmt.values:
                if len(val_exprs) != len(target_cols):
                    raise DatabaseError("Column count does not match value count")
                raw_map = {
                    col: _eval_expr(expr, {}) for col, expr in zip(target_cols, val_exprs)
                }
                row_data: dict[str, Any] = {}
                for cdef in tbl.columns:
                    val = raw_map.get(cdef.name, None)
                    row_data[cdef.name] = _coerce_value(val, cdef)

                # Primary key uniqueness check
                if tbl.pk_col is not None:
                    pk_val = row_data[tbl.pk_col]
                    if pk_val is None:
                        raise DatabaseError(f"PRIMARY KEY cannot be NULL: {tbl.pk_col}")
                    with tbl.lock:
                        for rid in tbl.pk_buckets.get(pk_val, ()):
                            for v in tbl.rows.get(rid, ()):
                                if v.is_visible(tx.tx_id, tx.snapshot_ts):
                                    raise DatabaseError(f"Duplicate PRIMARY KEY: {pk_val!r}")
                                if (
                                    v.created_ts is not None
                                    and v.created_ts > tx.snapshot_ts
                                    and v.deleted_ts is None
                                ):
                                    raise SerializationError(
                                        f"Concurrent PRIMARY KEY insert conflict: {pk_val!r}"
                                    )

                with tbl.lock:
                    rid = tbl.next_row_id
                    tbl.next_row_id += 1
                    ver = Version(rid, row_data, created_by=tx.tx_id, created_ts=None)
                    tbl.rows.setdefault(rid, []).append(ver)
                    tbl.add_to_indexes(rid, row_data)

                tx.created_versions.append(ver)
                tx.undo_log.append(("insert", tbl, rid, ver))
                tx.wal_ops.append({"op": "insert", "table": tbl.name, "row_id": rid, "data": row_data})
                tx.write_summaries.append((tbl.name, None, row_data))
                tx.has_writes = True
                inserted += 1
        except (SerializationError, DeadlockError):
            raise
        except DatabaseError:
            self._db._undo_to(tx, stmt_undo_mark)
            del tx.wal_ops[stmt_wal_mark:]
            del tx.write_summaries[stmt_ws_mark:]
            raise

        return QueryResult(rowcount=inserted)

    def _exec_select(self, stmt: SelectStmt, tx: Transaction) -> QueryResult:
        base_tbl = self._db._get_table(stmt.table)
        base_alias = stmt.alias or base_tbl.name

        if tx.isolation == "SERIALIZABLE":
            if stmt.joins:
                tx.read_predicates.append((base_tbl.name, None))
                for j in stmt.joins:
                    tx.read_predicates.append((j.table, None))
            else:
                tx.read_predicates.append((base_tbl.name, stmt.where))

        # Initial rows (use index when single-table query)
        where_for_scan = stmt.where if not stmt.joins else None
        base_versions = self._scan_table_versions(base_tbl, tx, where_for_scan, use_alias=base_alias)

        if stmt.for_update and not stmt.joins:
            locked_vers: list[Version] = []
            for v in base_versions:
                env = self._row_env(base_alias, base_tbl.name, v.data)
                if stmt.where is None or _eval_expr(stmt.where, env) is True:
                    self._db._lock_manager.acquire(tx.tx_id, base_tbl.name, v.row_id)
                    if v.deleted_ts is not None and v.deleted_ts > tx.snapshot_ts:
                        raise SerializationError("Row modified by concurrent transaction")
                    locked_vers.append(v)
            base_versions = locked_vers

        envs: list[dict[str, Any]] = [
            self._row_env(base_alias, base_tbl.name, v.data) for v in base_versions
        ]
        all_tables_cols: list[tuple[str, list[str]]] = [(base_alias, base_tbl.col_names)]

        # Execute JOINs
        for j in stmt.joins:
            jt = self._db._get_table(j.table)
            ja = j.alias or jt.name
            j_vers = self._scan_table_versions(jt, tx)
            all_tables_cols.append((ja, jt.col_names))
            new_envs: list[dict[str, Any]] = []
            for left_env in envs:
                matched_any = False
                for rv in j_vers:
                    combined = dict(left_env)
                    for k, v in rv.data.items():
                        combined[k] = v
                        combined[f"{ja}.{k}"] = v
                        if ja != jt.name:
                            combined[f"{jt.name}.{k}"] = v
                    if _eval_expr(j.on_expr, combined) is True:
                        new_envs.append(combined)
                        matched_any = True
                if not matched_any and j.kind == "LEFT":
                    padded = dict(left_env)
                    for c in jt.col_names:
                        padded.setdefault(c, None)
                        padded[f"{ja}.{c}"] = None
                        if ja != jt.name:
                            padded[f"{jt.name}.{c}"] = None
                    new_envs.append(padded)
            envs = new_envs

        # WHERE filtering (3VL: keep only True)
        if stmt.where is not None:
            envs = [e for e in envs if _eval_expr(stmt.where, e) is True]

        # Expand SELECT *
        select_items: list[tuple[Any, str | None]] = []
        for expr, alias in stmt.items:
            if isinstance(expr, Star):
                for t_alias, cols in all_tables_cols:
                    for c in cols:
                        select_items.append((ColumnRef(t_alias, c), c))
            elif isinstance(expr, ColumnRef) and expr.name == "*":
                for t_alias, cols in all_tables_cols:
                    if t_alias == expr.table:
                        for c in cols:
                            select_items.append((ColumnRef(t_alias, c), c))
            else:
                select_items.append((expr, alias))

        out_cols = [_expr_label(expr, alias) for expr, alias in select_items]

        # Detect aggregates
        agg_nodes: list[FuncCall] = []
        for expr, _ in select_items:
            _collect_aggs(expr, agg_nodes)
        if stmt.having is not None:
            _collect_aggs(stmt.having, agg_nodes)
        for oe, _ in stmt.order_by:
            _collect_aggs(oe, agg_nodes)

        has_agg = bool(agg_nodes) or bool(stmt.group_by)

        result_pairs: list[tuple[tuple, dict[str, Any]]] = []
        if has_agg:
            groups: dict[tuple, list[dict[str, Any]]] = {}
            if stmt.group_by:
                for e in envs:
                    gkey = tuple(_eval_expr(ge, e) for ge in stmt.group_by)
                    groups.setdefault(gkey, []).append(e)
            else:
                groups[()] = envs

            for group_envs in groups.values():
                if not group_envs and stmt.group_by:
                    continue
                rep_env = group_envs[0] if group_envs else {}
                agg_cache = {id(fn): _compute_agg(fn, group_envs) for fn in agg_nodes}
                if stmt.having is not None:
                    if _eval_expr(stmt.having, rep_env, agg_cache) is not True:
                        continue
                row_vals = tuple(_eval_expr(expr, rep_env, agg_cache) for expr, _ in select_items)
                sort_env = dict(rep_env)
                for col, val in zip(out_cols, row_vals):
                    sort_env[col] = val
                sort_env["__agg__"] = agg_cache
                result_pairs.append((row_vals, sort_env))
        else:
            for e in envs:
                row_vals = tuple(_eval_expr(expr, e) for expr, _ in select_items)
                sort_env = dict(e)
                for col, val in zip(out_cols, row_vals):
                    sort_env[col] = val
                result_pairs.append((row_vals, sort_env))

        # DISTINCT
        if stmt.distinct:
            seen: set[tuple] = set()
            deduped = []
            for row_vals, sort_env in result_pairs:
                if row_vals not in seen:
                    seen.add(row_vals)
                    deduped.append((row_vals, sort_env))
            result_pairs = deduped

        # ORDER BY
        if stmt.order_by:
            for oe, desc in reversed(stmt.order_by):
                def _key(pair, expr=oe):
                    _, senv = pair
                    ac = senv.get("__agg__")
                    v = _eval_expr(expr, senv, ac)
                    return (1, None) if v is None else (0, v)

                non_null = [p for p in result_pairs if _key(p)[0] == 0]
                nulls = [p for p in result_pairs if _key(p)[0] == 1]
                non_null.sort(key=lambda p: _key(p)[1], reverse=desc)
                result_pairs = non_null + nulls

        out_rows = [p[0] for p in result_pairs]
        if stmt.offset:
            out_rows = out_rows[stmt.offset :]
        if stmt.limit is not None:
            out_rows = out_rows[: stmt.limit]

        return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

    def _exec_update(self, stmt: UpdateStmt, tx: Transaction) -> QueryResult:
        tbl = self._db._get_table(stmt.table)
        alias = stmt.alias or tbl.name
        for col, _ in stmt.assignments:
            if col not in tbl.col_map:
                raise DatabaseError(f"Unknown column: {col}")

        if tx.isolation == "SERIALIZABLE":
            tx.read_predicates.append((tbl.name, stmt.where))

        candidates = self._scan_table_versions(tbl, tx, stmt.where, use_alias=alias)
        updated = 0
        stmt_undo_mark = len(tx.undo_log)
        stmt_wal_mark = len(tx.wal_ops)
        stmt_ws_mark = len(tx.write_summaries)

        try:
            for ver in candidates:
                env = self._row_env(alias, tbl.name, ver.data)
                if stmt.where is not None and _eval_expr(stmt.where, env) is not True:
                    continue

                self._db._lock_manager.acquire(tx.tx_id, tbl.name, ver.row_id)

                # First-Committer-Wins check
                with tbl.lock:
                    if ver.deleted_ts is not None and ver.deleted_ts > tx.snapshot_ts:
                        raise SerializationError("Write-write conflict on UPDATE")
                    if ver.deleted_by is not None and ver.deleted_by != tx.tx_id:
                        raise SerializationError("Row already modified by another transaction")

                new_data = dict(ver.data)
                for col, expr in stmt.assignments:
                    val = _eval_expr(expr, env)
                    new_data[col] = _coerce_value(val, tbl.col_map[col])

                # Check PK uniqueness if PK changed
                if tbl.pk_col is not None and new_data[tbl.pk_col] != ver.data[tbl.pk_col]:
                    new_pk = new_data[tbl.pk_col]
                    with tbl.lock:
                        for rid in tbl.pk_buckets.get(new_pk, ()):
                            for ov in tbl.rows.get(rid, ()):
                                if ov is not ver and ov.is_visible(tx.tx_id, tx.snapshot_ts):
                                    raise DatabaseError(f"Duplicate PRIMARY KEY: {new_pk!r}")

                with tbl.lock:
                    ver.deleted_by = tx.tx_id
                    new_ver = Version(ver.row_id, new_data, created_by=tx.tx_id, created_ts=None)
                    tbl.rows[ver.row_id].append(new_ver)
                    tbl.add_to_indexes(ver.row_id, new_data)

                tx.deleted_versions.append(ver)
                tx.created_versions.append(new_ver)
                tx.undo_log.append(("delete", tbl, ver))
                tx.undo_log.append(("insert", tbl, ver.row_id, new_ver))
                tx.wal_ops.append({"op": "delete", "table": tbl.name, "row_id": ver.row_id})
                tx.wal_ops.append({"op": "insert", "table": tbl.name, "row_id": ver.row_id, "data": new_data})
                tx.write_summaries.append((tbl.name, ver.data, new_data))
                tx.has_writes = True
                updated += 1
        except (SerializationError, DeadlockError):
            raise
        except DatabaseError:
            self._db._undo_to(tx, stmt_undo_mark)
            del tx.wal_ops[stmt_wal_mark:]
            del tx.write_summaries[stmt_ws_mark:]
            raise

        return QueryResult(rowcount=updated)

    def _exec_delete(self, stmt: DeleteStmt, tx: Transaction) -> QueryResult:
        tbl = self._db._get_table(stmt.table)
        if tx.isolation == "SERIALIZABLE":
            tx.read_predicates.append((tbl.name, stmt.where))

        candidates = self._scan_table_versions(tbl, tx, stmt.where)
        deleted = 0

        for ver in candidates:
            env = self._row_env(tbl.name, tbl.name, ver.data)
            if stmt.where is not None and _eval_expr(stmt.where, env) is not True:
                continue

            self._db._lock_manager.acquire(tx.tx_id, tbl.name, ver.row_id)

            with tbl.lock:
                if ver.deleted_ts is not None and ver.deleted_ts > tx.snapshot_ts:
                    raise SerializationError("Write-write conflict on DELETE")
                if ver.deleted_by is not None and ver.deleted_by != tx.tx_id:
                    raise SerializationError("Row already deleted by another transaction")
                ver.deleted_by = tx.tx_id

            tx.deleted_versions.append(ver)
            tx.undo_log.append(("delete", tbl, ver))
            tx.wal_ops.append({"op": "delete", "table": tbl.name, "row_id": ver.row_id})
            tx.write_summaries.append((tbl.name, ver.data, None))
            tx.has_writes = True
            deleted += 1

        return QueryResult(rowcount=deleted)

    def execute(self, sql: str) -> QueryResult:
        stmt = parse_sql(sql)

        if isinstance(stmt, CreateTableStmt):
            with self._db._meta_lock:
                if stmt.name in self._db._tables:
                    raise DatabaseError(f"Table already exists: {stmt.name}")
                self._db._tables[stmt.name] = Table(stmt.name, stmt.columns)
            self._db._append_wal(
                {
                    "kind": "create_table",
                    "name": stmt.name,
                    "columns": [
                        {
                            "name": c.name,
                            "col_type": c.col_type,
                            "primary_key": c.primary_key,
                            "not_null": c.not_null,
                        }
                        for c in stmt.columns
                    ],
                }
            )
            return QueryResult()

        if isinstance(stmt, CreateIndexStmt):
            tbl = self._db._get_table(stmt.table)
            tbl.create_index(stmt.name, stmt.column)
            self._db._append_wal(
                {
                    "kind": "create_index",
                    "name": stmt.name,
                    "table": stmt.table,
                    "column": stmt.column,
                }
            )
            return QueryResult()

        if isinstance(stmt, BeginStmt):
            if self._tx is not None:
                raise DatabaseError("Transaction already active")
            self._tx = self._db._begin_tx(stmt.isolation, autocommit=False)
            return QueryResult()

        if isinstance(stmt, CommitStmt):
            if self._tx is None:
                raise DatabaseError("No active transaction")
            tx = self._tx
            self._tx = None
            self._db._commit_tx(tx)
            return QueryResult()

        if isinstance(stmt, RollbackStmt):
            if self._tx is None:
                raise DatabaseError("No active transaction")
            tx = self._tx
            self._tx = None
            self._db._rollback_tx(tx)
            return QueryResult()

        if isinstance(stmt, SavepointStmt):
            if self._tx is None:
                raise DatabaseError("No active transaction")
            self._tx.savepoints.append(
                (stmt.name, len(self._tx.undo_log), len(self._tx.read_predicates))
            )
            return QueryResult()

        if isinstance(stmt, RollbackToStmt):
            if self._tx is None:
                raise DatabaseError("No active transaction")
            for i in range(len(self._tx.savepoints) - 1, -1, -1):
                sp_name, undo_len, pred_len = self._tx.savepoints[i]
                if sp_name == stmt.name:
                    self._db._undo_to(self._tx, undo_len)
                    del self._tx.read_predicates[pred_len:]
                    # Keep the savepoint itself, pop nested ones after it
                    del self._tx.savepoints[i + 1 :]
                    # Trim WAL ops & write_summaries to match rollback cleanly
                    self._rebuild_tx_logs(self._tx)
                    return QueryResult()
            raise DatabaseError(f"Unknown savepoint: {stmt.name}")

        if isinstance(stmt, ReleaseStmt):
            if self._tx is None:
                raise DatabaseError("No active transaction")
            for i in range(len(self._tx.savepoints) - 1, -1, -1):
                if self._tx.savepoints[i][0] == stmt.name:
                    del self._tx.savepoints[i:]
                    return QueryResult()
            raise DatabaseError(f"Unknown savepoint: {stmt.name}")

        if self._tx is not None:
            try:
                return self._exec_in_tx(stmt, self._tx)
            except (SerializationError, DeadlockError):
                tx = self._tx
                self._tx = None
                self._db._rollback_tx(tx)
                raise

        # Autocommit mode
        tx = self._db._begin_tx("SNAPSHOT", autocommit=True)
        try:
            res = self._exec_in_tx(stmt, tx)
            self._db._commit_tx(tx)
            return res
        except BaseException:
            self._db._rollback_tx(tx)
            raise

    def _rebuild_tx_logs(self, tx: Transaction) -> None:
        wal_ops: list[dict] = []
        write_summaries: list[tuple[str, dict | None, dict | None]] = []
        for entry in tx.undo_log:
            if entry[0] == "insert":
                _, tbl, rid, ver = entry
                wal_ops.append({"op": "insert", "table": tbl.name, "row_id": rid, "data": ver.data})
                write_summaries.append((tbl.name, None, ver.data))
            elif entry[0] == "delete":
                _, tbl, ver = entry
                wal_ops.append({"op": "delete", "table": tbl.name, "row_id": ver.row_id})
                write_summaries.append((tbl.name, ver.data, None))
        tx.wal_ops = wal_ops
        tx.write_summaries = write_summaries
        tx.has_writes = bool(wal_ops)
