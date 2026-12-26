from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from functools import lru_cache
import re
import threading
from typing import Any, Callable

from mvccdb.ast_nodes import (
    AggCall,
    BeginStmt,
    BetweenExpr,
    BinaryOp,
    CaseExpr,
    ColumnDef,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    DropIndexStmt,
    DropTableStmt,
    Expr,
    FuncCall,
    InExpr,
    InSubqueryExpr,
    InsertStmt,
    IsNullExpr,
    IsTruthExpr,
    LikeExpr,
    Literal,
    OrderByItem,
    ReleaseSavepointStmt,
    RollbackStmt,
    SavepointStmt,
    SelectItem,
    SelectStmt,
    SetTransactionStmt,
    StarExpr,
    Stmt,
    TableRef,
    UnaryOp,
    UpdateStmt,
)
from mvccdb.errors import (
    DatabaseError,
    DeadlockError,
    SerializationError,
    SyntaxErrorDB,
)
from mvccdb.lock_manager import LockManager
from mvccdb.parser import parse_sql
from mvccdb.storage import (
    CommittedTxnHistory,
    CommittedVersion,
    CommittedWriteRecord,
    CreateIndexUndo,
    CreateTableUndo,
    DropIndexUndo,
    DropTableUndo,
    LockAcquireUndo,
    LogicalRow,
    RowMutationUndo,
    SavepointState,
    SecondaryIndex,
    Table,
    Transaction,
    coerce_column_value,
)
from mvccdb.wal import WALManager


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# --- Helpers for SQL LIKE & Expression Evaluation ---

@lru_cache(maxsize=512)
def _compile_like_regex(pattern: str, case_insensitive: bool) -> re.Pattern[str]:
    buf: list[str] = ["^"]
    for ch in pattern:
        if ch == "%":
            buf.append(".*")
        elif ch == "_":
            buf.append(".")
        else:
            buf.append(re.escape(ch))
    buf.append("$")
    flags = re.DOTALL | (re.IGNORECASE if case_insensitive else 0)
    return re.compile("".join(buf), flags)


def _truth_not(val: bool | None) -> bool | None:
    if val is None:
        return None
    return not val


def _compare_values(op: str, left: Any, right: Any) -> bool | None:
    if left is None or right is None:
        return None

    # Normalize bool vs int/numeric carefully
    l_is_num = isinstance(left, (int, float)) and not isinstance(left, bool)
    r_is_num = isinstance(right, (int, float)) and not isinstance(right, bool)

    if l_is_num and isinstance(right, str):
        try:
            right = float(right) if "." in right else int(right)
            r_is_num = True
        except ValueError:
            pass
    elif r_is_num and isinstance(left, str):
        try:
            left = float(left) if "." in left else int(left)
            l_is_num = True
        except ValueError:
            pass

    if op == "=":
        if l_is_num and r_is_num:
            return left == right
        if type(left) is type(right):
            return left == right
        return False
    if op == "!=":
        if l_is_num and r_is_num:
            return left != right
        if type(left) is type(right):
            return left != right
        return True

    if not ((l_is_num and r_is_num) or (type(left) is type(right) and isinstance(left, (str, bool)))):
        raise DatabaseError(f"Cannot compare incompatible values {left!r} and {right!r}")

    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    if op == ">":
        return left > right
    if op == ">=":
        return left >= right
    raise DatabaseError(f"Unknown comparison operator {op}")


def _sort_key_val(val: Any) -> tuple[int, Any]:
    if val is None:
        return (0, 0)
    if isinstance(val, bool):
        return (1, int(val))
    if isinstance(val, (int, float)):
        return (1, float(val))
    if isinstance(val, str):
        return (2, val)
    return (3, str(val))


class _DescWrapper:
    __slots__ = ("val",)

    def __init__(self, val: Any) -> None:
        self.val = val

    def __lt__(self, other: "_DescWrapper") -> bool:
        return _sort_key_val(other.val) < _sort_key_val(self.val)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _DescWrapper):
            return False
        return _sort_key_val(self.val) == _sort_key_val(other.val)


class _JoinedScope:
    """Multi-table row scope for JOIN / GROUP BY / HAVING evaluation."""
    __slots__ = ("by_qualifier", "table_order")

    def __init__(
        self,
        by_qualifier: dict[str, dict[str, Any]],
        table_order: list[tuple[str, Table]],
    ) -> None:
        self.by_qualifier = by_qualifier
        self.table_order = table_order

    def resolve(self, table_qual: str | None, col: str) -> Any:
        if table_qual is not None:
            tmap = self.by_qualifier.get(table_qual)
            if tmap is None:
                raise DatabaseError(f"Unknown table/alias qualifier: {table_qual}")
            if col not in tmap:
                raise DatabaseError(f"Unknown column: {table_qual}.{col}")
            return tmap[col]

        found = False
        val: Any = None
        seen_dicts: list[int] = []
        for _, tbl in self.table_order:
            # Find the row dict associated with this table instance
            pass
        # Use ordered qualifiers corresponding to table instances
        for qual_key, _ in self.table_order:
            rmap = self.by_qualifier[qual_key]
            rid_obj = id(rmap)
            if rid_obj in seen_dicts:
                continue
            seen_dicts.append(rid_obj)
            if col in rmap:
                if found:
                    raise DatabaseError(f"Ambiguous column reference: {col}")
                found = True
                val = rmap[col]
        if not found:
            raise DatabaseError(f"Unknown column: {col}")
        return val


def _expr_has_agg(expr: Expr | None) -> bool:
    if expr is None:
        return False
    if isinstance(expr, AggCall):
        return True
    if isinstance(expr, UnaryOp):
        return _expr_has_agg(expr.operand)
    if isinstance(expr, BinaryOp):
        return _expr_has_agg(expr.left) or _expr_has_agg(expr.right)
    if isinstance(expr, (IsNullExpr, IsTruthExpr)):
        return _expr_has_agg(expr.expr)
    if isinstance(expr, InExpr):
        return _expr_has_agg(expr.expr) or any(_expr_has_agg(x) for x in expr.items)
    if isinstance(expr, BetweenExpr):
        return _expr_has_agg(expr.expr) or _expr_has_agg(expr.low) or _expr_has_agg(expr.high)
    if isinstance(expr, LikeExpr):
        return _expr_has_agg(expr.expr) or _expr_has_agg(expr.pattern)
    if isinstance(expr, FuncCall):
        return any(_expr_has_agg(a) for a in expr.args)
    if isinstance(expr, CaseExpr):
        if _expr_has_agg(expr.operand) or _expr_has_agg(expr.else_expr):
            return True
        return any(_expr_has_agg(w) or _expr_has_agg(t) for w, t in expr.whens)
    return False


class Database:
    """MVCC Transactional SQL Database Engine with SSI, Wait-For Graph Deadlock Detection,
    Secondary Indexes, and Crash-Safe WAL."""

    def __init__(self, wal_path: str | None = None) -> None:
        self.wal_path = wal_path
        self._meta_lock = threading.RLock()
        self._lock_mgr = LockManager()
        self._tables: dict[str, Table] = {}
        self._index_to_table: dict[str, str] = {}
        self._next_txn_id: int = 1
        self._ts_counter: int = 0
        self._active_txns: dict[int, Transaction] = {}
        self._committed_history: list[CommittedTxnHistory] = []
        self._closed = False

        self._wal = WALManager(wal_path)
        self._replay_wal()

    def _replay_wal(self) -> None:
        batches = self._wal.open_and_load()
        for batch in batches:
            commit_ts = int(batch["ts"])
            if commit_ts > self._ts_counter:
                self._ts_counter = commit_ts
            for op in batch.get("ops", ()):
                kind = op["op"]
                if kind == "create_table":
                    cols = [
                        ColumnDef(
                            name=c["name"],
                            col_type=c["col_type"],
                            primary_key=c.get("primary_key", False),
                            not_null=c.get("not_null", False),
                            unique=c.get("unique", False),
                            default=c.get("default"),
                            has_default=c.get("has_default", False),
                        )
                        for c in op["columns"]
                    ]
                    tbl = Table(op["table"], cols, op["pk_columns"])
                    self._tables[tbl.name] = tbl
                elif kind == "drop_table":
                    tname = op["table"]
                    tbl = self._tables.pop(tname, None)
                    if tbl is not None:
                        for iname in list(tbl.indexes.keys()):
                            self._index_to_table.pop(iname, None)
                elif kind == "create_index":
                    tbl = self._tables.get(op["table"])
                    if tbl is not None:
                        idx = SecondaryIndex(
                            op["name"],
                            tbl.name,
                            tuple(op["columns"]),
                            unique=op.get("unique", False),
                        )
                        tbl.register_index(idx)
                        self._index_to_table[idx.name] = tbl.name
                elif kind == "drop_index":
                    iname = op["name"]
                    tname = self._index_to_table.pop(iname, None)
                    if tname and tname in self._tables:
                        self._tables[tname].unregister_index(iname)
                elif kind == "insert":
                    tbl = self._tables[op["table"]]
                    rid = int(op["rid"])
                    if rid >= tbl.next_rid:
                        tbl.next_rid = rid + 1
                    data = dict(op["data"])
                    row = LogicalRow(rid)
                    row.committed_versions.append(CommittedVersion(commit_ts, None, data))
                    row.latest_commit_ts = commit_ts
                    tbl.rows[rid] = row
                    tbl.add_pk_entry(data, rid)
                    for idx in tbl.indexes.values():
                        idx.add(data, rid)
                elif kind == "update":
                    tbl = self._tables[op["table"]]
                    rid = int(op["rid"])
                    data = dict(op["data"])
                    row = tbl.rows[rid]
                    if row.committed_versions and row.committed_versions[-1].xmax_ts is None:
                        row.committed_versions[-1].xmax_ts = commit_ts
                    row.committed_versions.append(CommittedVersion(commit_ts, None, data))
                    row.latest_commit_ts = commit_ts
                    tbl.add_pk_entry(data, rid)
                    for idx in tbl.indexes.values():
                        idx.add(data, rid)
                elif kind == "delete":
                    tbl = self._tables[op["table"]]
                    rid = int(op["rid"])
                    row = tbl.rows[rid]
                    if row.committed_versions and row.committed_versions[-1].xmax_ts is None:
                        row.committed_versions[-1].xmax_ts = commit_ts
                    row.latest_commit_ts = commit_ts

    def connect(self) -> "Connection":
        if self._closed:
            raise DatabaseError("Database is closed")
        return Connection(self)

    def close(self) -> None:
        with self._meta_lock:
            if self._closed:
                return
            self._closed = True
            for txn in list(self._active_txns.values()):
                self._rollback_txn_locked(txn)
            self._wal.close()

    # --- Transaction Lifecycle ---

    def _begin_txn(self, isolation_level: str = "SNAPSHOT", autocommit: bool = False) -> Transaction:
        with self._meta_lock:
            txn_id = self._next_txn_id
            self._next_txn_id += 1
            start_ts = self._ts_counter
            txn = Transaction(
                txn_id=txn_id,
                start_ts=start_ts,
                isolation_level=isolation_level,
                autocommit=autocommit,
            )
            self._active_txns[txn_id] = txn
            return txn

    def _apply_undo_range_locked(self, txn: Transaction, target_len: int) -> None:
        while len(txn.undo_log) > target_len:
            u = txn.undo_log.pop()
            if isinstance(u, RowMutationUndo):
                row = u.table.rows.get(u.rid)
                if row is not None:
                    row.dirty_txn_id = u.prev_dirty_txn_id
                    row.dirty_data = u.prev_dirty_data
                    if u.has_added_pk:
                        u.table.remove_pk_if_unused(u.added_pk_key, u.rid, row)
                    for idx, key in u.added_index_keys:
                        idx.remove_if_unused(key, u.rid, row)
                    if u.created_new_row and u.prev_dirty_txn_id is None and not row.committed_versions:
                        u.table.rows.pop(u.rid, None)
                    if row.dirty_txn_id != txn.txn_id:
                        txn.touched_rows.pop((u.table.name, u.rid), None)
            elif isinstance(u, LockAcquireUndo):
                self._lock_mgr.release(txn.txn_id, u.lock_key)
            elif isinstance(u, CreateTableUndo):
                tbl = self._tables.pop(u.table_name, None)
                if tbl is not None:
                    for iname in list(tbl.indexes.keys()):
                        self._index_to_table.pop(iname, None)
            elif isinstance(u, DropTableUndo):
                self._tables[u.table_obj.name] = u.table_obj
                for iname in u.table_obj.indexes:
                    self._index_to_table[iname] = u.table_obj.name
            elif isinstance(u, CreateIndexUndo):
                u.table.unregister_index(u.index_name)
                self._index_to_table.pop(u.index_name, None)
            elif isinstance(u, DropIndexUndo):
                u.table.indexes[u.index_obj.name] = u.index_obj
                if u.index_obj.single_col is not None:
                    u.table.single_col_indexes[u.index_obj.single_col] = u.index_obj
                self._index_to_table[u.index_obj.name] = u.table.name

    def _rollback_txn_locked(self, txn: Transaction) -> None:
        if txn.status != "ACTIVE":
            self._lock_mgr.release_all(txn.txn_id)
            self._active_txns.pop(txn.txn_id, None)
            return
        self._apply_undo_range_locked(txn, 0)
        txn.touched_rows.clear()
        txn.wal_ops.clear()
        txn.savepoints.clear()
        txn.status = "ABORTED"
        self._active_txns.pop(txn.txn_id, None)
        self._lock_mgr.release_all(txn.txn_id)
        self._prune_history_locked()

    def _commit_txn(self, txn: Transaction) -> None:
        with self._meta_lock:
            if txn.status != "ACTIVE":
                raise DatabaseError("Transaction is no longer active")

            # Serializable Snapshot Isolation (SSI) commit certification
            if txn.isolation_level == "SERIALIZABLE" and (txn.touched_rows or txn.wal_ops):
                for hist in self._committed_history:
                    if hist.commit_ts <= txn.start_ts:
                        continue
                    for w in hist.writes:
                        if (w.table_name, w.rid) in txn.siread_rids:
                            self._rollback_txn_locked(txn)
                            raise SerializationError(
                                f"Serializable write-skew conflict on {w.table_name} row {w.rid}"
                            )
                        for p_table, pred_fn in txn.siread_predicates:
                            if p_table != w.table_name:
                                continue
                            if (w.old_data is not None and pred_fn(w.old_data)) or (
                                w.new_data is not None and pred_fn(w.new_data)
                            ):
                                self._rollback_txn_locked(txn)
                                raise SerializationError(
                                    f"Serializable predicate write-skew conflict on {w.table_name}"
                                )

            # Final write-write conflict verification on all touched rows
            for (_, _), (_, row) in txn.touched_rows.items():
                if row.latest_commit_ts > txn.start_ts:
                    self._rollback_txn_locked(txn)
                    raise SerializationError("Write-write conflict at commit")

            has_mutations = bool(txn.touched_rows or txn.wal_ops)
            if not has_mutations:
                txn.status = "COMMITTED"
                self._active_txns.pop(txn.txn_id, None)
                self._lock_mgr.release_all(txn.txn_id)
                self._prune_history_locked()
                return

            self._ts_counter += 1
            commit_ts = self._ts_counter
            txn.commit_ts = commit_ts

            writes_history: list[CommittedWriteRecord] = []
            for (tname, rid), (tbl, row) in txn.touched_rows.items():
                prev_live = row.get_latest_committed_live()
                old_data = prev_live.data if prev_live is not None else None
                new_data = row.dirty_data

                if prev_live is not None:
                    prev_live.xmax_ts = commit_ts
                if new_data is not None:
                    row.committed_versions.append(
                        CommittedVersion(xmin_ts=commit_ts, xmax_ts=None, data=new_data)
                    )
                row.latest_commit_ts = commit_ts
                row.dirty_txn_id = None
                row.dirty_data = None

                if old_data != new_data:
                    writes_history.append(
                        CommittedWriteRecord(
                            table_name=tname,
                            rid=rid,
                            old_data=old_data,
                            new_data=new_data,
                        )
                    )

            if txn.wal_ops:
                self._wal.append_commit(commit_ts, txn.wal_ops)

            if writes_history:
                self._committed_history.append(
                    CommittedTxnHistory(
                        txn_id=txn.txn_id,
                        commit_ts=commit_ts,
                        writes=writes_history,
                    )
                )

            txn.status = "COMMITTED"
            txn.undo_log.clear()
            txn.touched_rows.clear()
            txn.savepoints.clear()
            self._active_txns.pop(txn.txn_id, None)
            self._lock_mgr.release_all(txn.txn_id)
            self._prune_history_locked()

    def _prune_history_locked(self) -> None:
        if len(self._committed_history) < 64:
            return
        if not self._active_txns:
            self._committed_history.clear()
            return
        min_start = min(t.start_ts for t in self._active_txns.values())
        self._committed_history = [h for h in self._committed_history if h.commit_ts > min_start]


class Connection:
    def __init__(self, db: Database) -> None:
        self._db = db
        self._txn: Transaction | None = None
        self._pending_isolation: str | None = None
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._txn is not None:
            with self._db._meta_lock:
                self._db._rollback_txn_locked(self._txn)
            self._txn = None

    def execute(self, sql: str) -> QueryResult:
        if self._closed or self._db._closed:
            raise DatabaseError("Connection is closed")
        stmts = parse_sql(sql)
        last_result = QueryResult()
        for stmt in stmts:
            last_result = self._execute_stmt(stmt)
        return last_result

    def _execute_stmt(self, stmt: Stmt) -> QueryResult:
        # Transaction control statements
        if isinstance(stmt, SetTransactionStmt):
            if self._txn is not None:
                self._txn.isolation_level = stmt.isolation_level
            else:
                self._pending_isolation = stmt.isolation_level
            return QueryResult()

        if isinstance(stmt, BeginStmt):
            if self._txn is not None:
                raise DatabaseError("Transaction already active")
            iso = stmt.isolation_level
            if self._pending_isolation is not None:
                if iso == "SNAPSHOT":
                    iso = self._pending_isolation
                self._pending_isolation = None
            self._txn = self._db._begin_txn(isolation_level=iso, autocommit=False)
            return QueryResult()

        if isinstance(stmt, CommitStmt):
            if self._txn is None:
                return QueryResult()
            txn = self._txn
            self._txn = None
            self._db._commit_txn(txn)
            return QueryResult()

        if isinstance(stmt, RollbackStmt):
            if stmt.savepoint is not None:
                if self._txn is None:
                    raise DatabaseError(f"No active transaction for ROLLBACK TO {stmt.savepoint}")
                self._rollback_to_savepoint(self._txn, stmt.savepoint)
                return QueryResult()
            if self._txn is not None:
                txn = self._txn
                self._txn = None
                with self._db._meta_lock:
                    self._db._rollback_txn_locked(txn)
            return QueryResult()

        if isinstance(stmt, SavepointStmt):
            if self._txn is None:
                raise DatabaseError("SAVEPOINT requires an active transaction")
            self._create_savepoint(self._txn, stmt.name)
            return QueryResult()

        if isinstance(stmt, ReleaseSavepointStmt):
            if self._txn is None:
                raise DatabaseError("RELEASE SAVEPOINT requires an active transaction")
            self._release_savepoint(self._txn, stmt.name)
            return QueryResult()

        # Regular DDL / DML statement
        is_autocommit = self._txn is None
        if is_autocommit:
            iso = self._pending_isolation or "SNAPSHOT"
            self._pending_isolation = None
            txn = self._db._begin_txn(isolation_level=iso, autocommit=True)
        else:
            txn = self._txn
            assert txn is not None

        # Create implicit statement-level savepoint so non-fatal DatabaseError
        # rolls back partial statement mutations cleanly.
        stmt_undo_mark = len(txn.undo_log)
        stmt_wal_mark = len(txn.wal_ops)
        stmt_preds_mark = len(txn.siread_predicates)
        stmt_rids_snap = set(txn.siread_rids) if txn.isolation_level == "SERIALIZABLE" else None

        try:
            res = self._dispatch_data_stmt(txn, stmt)
            if is_autocommit:
                self._db._commit_txn(txn)
            return res
        except (SerializationError, DeadlockError):
            # Per PROBLEM.md: SerializationError & DeadlockError automatically abort & roll back the transaction!
            with self._db._meta_lock:
                self._db._rollback_txn_locked(txn)
            if not is_autocommit:
                self._txn = None
            raise
        except Exception:
            with self._db._meta_lock:
                if is_autocommit:
                    self._db._rollback_txn_locked(txn)
                elif txn.status == "ACTIVE":
                    self._db._apply_undo_range_locked(txn, stmt_undo_mark)
                    del txn.wal_ops[stmt_wal_mark:]
                    del txn.siread_predicates[stmt_preds_mark:]
                    if stmt_rids_snap is not None:
                        txn.siread_rids = stmt_rids_snap
            raise

    # --- Savepoints ---

    def _create_savepoint(self, txn: Transaction, name: str) -> None:
        with self._db._meta_lock:
            txn.savepoints.append(
                SavepointState(
                    name=name,
                    undo_len=len(txn.undo_log),
                    wal_ops_len=len(txn.wal_ops),
                    siread_preds_len=len(txn.siread_predicates),
                    siread_rids_snapshot=(
                        set(txn.siread_rids) if txn.isolation_level == "SERIALIZABLE" else None
                    ),
                )
            )

    def _rollback_to_savepoint(self, txn: Transaction, name: str) -> None:
        with self._db._meta_lock:
            found_idx = -1
            for i in range(len(txn.savepoints) - 1, -1, -1):
                if txn.savepoints[i].name == name:
                    found_idx = i
                    break
            if found_idx < 0:
                raise DatabaseError(f"Savepoint does not exist: {name}")
            sp = txn.savepoints[found_idx]
            # Discard inner savepoints created after sp, keep sp active
            del txn.savepoints[found_idx + 1 :]
            self._db._apply_undo_range_locked(txn, sp.undo_len)
            del txn.wal_ops[sp.wal_ops_len :]
            del txn.siread_predicates[sp.siread_preds_len :]
            if sp.siread_rids_snapshot is not None:
                txn.siread_rids = set(sp.siread_rids_snapshot)

    def _release_savepoint(self, txn: Transaction, name: str) -> None:
        with self._db._meta_lock:
            found_idx = -1
            for i in range(len(txn.savepoints) - 1, -1, -1):
                if txn.savepoints[i].name == name:
                    found_idx = i
                    break
            if found_idx < 0:
                raise DatabaseError(f"Savepoint does not exist: {name}")
            del txn.savepoints[found_idx:]

    # --- Lock Acquisition Outside _meta_lock ---

    def _acquire_lock(self, txn: Transaction, lock_key: Any) -> None:
        newly = self._db._lock_mgr.acquire(txn.txn_id, lock_key)
        if newly:
            with self._db._meta_lock:
                txn.undo_log.append(LockAcquireUndo(lock_key))

    # --- DDL & DML Dispatch ---

    def _dispatch_data_stmt(self, txn: Transaction, stmt: Stmt) -> QueryResult:
        if isinstance(stmt, CreateTableStmt):
            return self._exec_create_table(txn, stmt)
        if isinstance(stmt, DropTableStmt):
            return self._exec_drop_table(txn, stmt)
        if isinstance(stmt, CreateIndexStmt):
            return self._exec_create_index(txn, stmt)
        if isinstance(stmt, DropIndexStmt):
            return self._exec_drop_index(txn, stmt)
        if isinstance(stmt, InsertStmt):
            return self._exec_insert(txn, stmt)
        if isinstance(stmt, UpdateStmt):
            return self._exec_update(txn, stmt)
        if isinstance(stmt, DeleteStmt):
            return self._exec_delete(txn, stmt)
        if isinstance(stmt, SelectStmt):
            return self._exec_select(txn, stmt)
        raise SyntaxErrorDB(f"Unsupported statement {type(stmt).__name__}")

    def _get_table(self, name: str) -> Table:
        with self._db._meta_lock:
            tbl = self._db._tables.get(name)
            if tbl is None:
                raise DatabaseError(f"Table does not exist: {name}")
            return tbl

    def _exec_create_table(self, txn: Transaction, stmt: CreateTableStmt) -> QueryResult:
        self._acquire_lock(txn, ("ddl", "table", stmt.table))
        with self._db._meta_lock:
            if stmt.table in self._db._tables:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Table already exists: {stmt.table}")
            tbl = Table(stmt.table, list(stmt.columns), list(stmt.pk_columns))
            self._db._tables[stmt.table] = tbl
            txn.undo_log.append(CreateTableUndo(stmt.table))
            txn.wal_ops.append(
                {
                    "op": "create_table",
                    "table": stmt.table,
                    "columns": [
                        {
                            "name": c.name,
                            "col_type": c.col_type,
                            "primary_key": c.primary_key,
                            "not_null": c.not_null,
                            "unique": c.unique,
                            "default": c.default,
                            "has_default": c.has_default,
                        }
                        for c in stmt.columns
                    ],
                    "pk_columns": list(stmt.pk_columns),
                }
            )
            return QueryResult()

    def _exec_drop_table(self, txn: Transaction, stmt: DropTableStmt) -> QueryResult:
        self._acquire_lock(txn, ("ddl", "table", stmt.table))
        with self._db._meta_lock:
            tbl = self._db._tables.pop(stmt.table, None)
            if tbl is None:
                if stmt.if_exists:
                    return QueryResult()
                raise DatabaseError(f"Table does not exist: {stmt.table}")
            for iname in tbl.indexes:
                self._db._index_to_table.pop(iname, None)
            txn.undo_log.append(DropTableUndo(tbl))
            txn.wal_ops.append({"op": "drop_table", "table": stmt.table})
            return QueryResult()

    def _exec_create_index(self, txn: Transaction, stmt: CreateIndexStmt) -> QueryResult:
        self._acquire_lock(txn, ("ddl", "index", stmt.name))
        with self._db._meta_lock:
            if stmt.name in self._db._index_to_table:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Index already exists: {stmt.name}")
            tbl = self._db._tables.get(stmt.table)
            if tbl is None:
                raise DatabaseError(f"Table does not exist: {stmt.table}")
            for c in stmt.columns:
                if c not in tbl.col_map:
                    raise DatabaseError(f"Column {c} does not exist in table {stmt.table}")

            idx = SecondaryIndex(stmt.name, tbl.name, tuple(stmt.columns), unique=stmt.unique)
            if stmt.unique:
                # Verify existing visible/live rows satisfy uniqueness
                seen: set[Any] = set()
                for rid, row in tbl.rows.items():
                    v = row.get_visible(txn.txn_id, txn.start_ts)
                    if v is not None:
                        k = idx.extract_key(v)
                        if k is not None and not (isinstance(k, tuple) and any(x is None for x in k)):
                            if k in seen:
                                raise DatabaseError(f"Duplicate value {k!r} for UNIQUE index {stmt.name}")
                            seen.add(k)

            tbl.register_index(idx)
            self._db._index_to_table[stmt.name] = tbl.name
            txn.undo_log.append(CreateIndexUndo(tbl, stmt.name))
            txn.wal_ops.append(
                {
                    "op": "create_index",
                    "name": stmt.name,
                    "table": tbl.name,
                    "columns": list(stmt.columns),
                    "unique": stmt.unique,
                }
            )
            return QueryResult()

    def _exec_drop_index(self, txn: Transaction, stmt: DropIndexStmt) -> QueryResult:
        self._acquire_lock(txn, ("ddl", "index", stmt.name))
        with self._db._meta_lock:
            tname = self._db._index_to_table.pop(stmt.name, None)
            if tname is None:
                if stmt.if_exists:
                    return QueryResult()
                raise DatabaseError(f"Index does not exist: {stmt.name}")
            tbl = self._db._tables[tname]
            idx_obj = tbl.indexes[stmt.name]
            tbl.unregister_index(stmt.name)
            txn.undo_log.append(DropIndexUndo(tbl, idx_obj))
            txn.wal_ops.append({"op": "drop_index", "name": stmt.name})
            return QueryResult()

    def _check_uniqueness_and_lock(
        self,
        txn: Transaction,
        tbl: Table,
        row_data: dict[str, Any],
        exclude_rid: int | None = None,
    ) -> None:
        # 1. Primary Key lock & check
        if tbl.pk_columns:
            pk_val = tbl.extract_pk(row_data)
            self._acquire_lock(txn, ("pk", tbl.name, pk_val))
            with self._db._meta_lock:
                for cand_rid in tuple(tbl.pk_buckets.get(pk_val, ())):
                    if cand_rid == exclude_rid:
                        continue
                    cand_row = tbl.rows.get(cand_rid)
                    if cand_row is None:
                        continue
                    vis = cand_row.get_visible(txn.txn_id, txn.start_ts)
                    if vis is not None and tbl.extract_pk(vis) == pk_val:
                        raise DatabaseError(
                            f"PRIMARY KEY constraint failed on {tbl.name}: duplicate key {pk_val!r}"
                        )
                    live = cand_row.get_latest_committed_live()
                    if (
                        live is not None
                        and cand_row.latest_commit_ts > txn.start_ts
                        and tbl.extract_pk(live.data) == pk_val
                    ):
                        raise SerializationError(
                            f"Write-write conflict on PRIMARY KEY {pk_val!r} in {tbl.name}"
                        )

        # 2. Single-column UNIQUE constraints
        for ucol in tbl.unique_cols:
            uval = row_data[ucol]
            if uval is None:
                continue
            self._acquire_lock(txn, ("uniq_col", tbl.name, ucol, uval))
            with self._db._meta_lock:
                for cand_rid, cand_row in tbl.rows.items():
                    if cand_rid == exclude_rid:
                        continue
                    vis = cand_row.get_visible(txn.txn_id, txn.start_ts)
                    if vis is not None and vis.get(ucol) == uval:
                        raise DatabaseError(f"UNIQUE constraint failed: {tbl.name}.{ucol}")
                    live = cand_row.get_latest_committed_live()
                    if (
                        live is not None
                        and cand_row.latest_commit_ts > txn.start_ts
                        and live.data.get(ucol) == uval
                    ):
                        raise SerializationError(f"Write-write conflict on UNIQUE {tbl.name}.{ucol}")

        # 3. UNIQUE secondary indexes
        with self._db._meta_lock:
            unique_indexes = [idx for idx in tbl.indexes.values() if idx.unique]
        for idx in unique_indexes:
            ikey = idx.extract_key(row_data)
            if ikey is None or (isinstance(ikey, tuple) and any(x is None for x in ikey)):
                continue
            self._acquire_lock(txn, ("uniq_idx", tbl.name, idx.name, ikey))
            with self._db._meta_lock:
                for cand_rid in tuple(idx.buckets.get(ikey, ())):
                    if cand_rid == exclude_rid:
                        continue
                    cand_row = tbl.rows.get(cand_rid)
                    if cand_row is None:
                        continue
                    vis = cand_row.get_visible(txn.txn_id, txn.start_ts)
                    if vis is not None and idx.extract_key(vis) == ikey:
                        raise DatabaseError(f"UNIQUE index constraint failed: {idx.name}")
                    live = cand_row.get_latest_committed_live()
                    if (
                        live is not None
                        and cand_row.latest_commit_ts > txn.start_ts
                        and idx.extract_key(live.data) == ikey
                    ):
                        raise SerializationError(f"Write-write conflict on UNIQUE index {idx.name}")

    def _exec_insert(self, txn: Transaction, stmt: InsertStmt) -> QueryResult:
        tbl = self._get_table(stmt.table)

        if stmt.columns is not None:
            seen_cols: set[str] = set()
            for c in stmt.columns:
                if c not in tbl.col_map:
                    raise DatabaseError(f"Column {c} does not exist in table {tbl.name}")
                if c in seen_cols:
                    raise DatabaseError(f"Duplicate column {c} in INSERT")
                seen_cols.add(c)
            target_cols = stmt.columns
        else:
            target_cols = tbl.col_names

        inserted = 0
        for row_exprs in stmt.values_list:
            if len(row_exprs) != len(target_cols):
                raise DatabaseError(
                    f"INSERT has {len(row_exprs)} values for {len(target_cols)} columns"
                )
            raw_map: dict[str, Any] = {}
            for cname, expr in zip(target_cols, row_exprs):
                raw_map[cname] = self._eval_flat(txn, expr, None, tbl.name, None)

            coerced = tbl.coerce_row(raw_map)
            self._check_uniqueness_and_lock(txn, tbl, coerced, exclude_rid=None)

            with self._db._meta_lock:
                rid = tbl.alloc_rid()
            self._acquire_lock(txn, ("row", tbl.name, rid))

            with self._db._meta_lock:
                row = LogicalRow(rid)
                row.dirty_txn_id = txn.txn_id
                row.dirty_data = coerced
                tbl.rows[rid] = row

                has_pk = bool(tbl.pk_columns)
                pk_key = tbl.add_pk_entry(coerced, rid) if has_pk else None
                added_idx: list[tuple[SecondaryIndex, Any]] = []
                for idx in tbl.indexes.values():
                    ikey = idx.add(coerced, rid)
                    added_idx.append((idx, ikey))

                txn.undo_log.append(
                    RowMutationUndo(
                        table=tbl,
                        rid=rid,
                        created_new_row=True,
                        prev_dirty_txn_id=None,
                        prev_dirty_data=None,
                        added_pk_key=pk_key,
                        has_added_pk=has_pk,
                        added_index_keys=added_idx,
                    )
                )
                txn.touched_rows[(tbl.name, rid)] = (tbl, row)
                txn.wal_ops.append(
                    {"op": "insert", "table": tbl.name, "rid": rid, "data": coerced}
                )
                inserted += 1

        return QueryResult(rowcount=inserted)

    def _lock_row_for_write(self, txn: Transaction, tbl: Table, rid: int) -> LogicalRow | None:
        with self._db._meta_lock:
            row = tbl.rows.get(rid)
            if row is None:
                return None
            if row.latest_commit_ts > txn.start_ts:
                raise SerializationError(
                    f"First-Committer-Wins conflict on {tbl.name} row {rid}"
                )

        self._acquire_lock(txn, ("row", tbl.name, rid))

        with self._db._meta_lock:
            row = tbl.rows.get(rid)
            if row is None:
                return None
            if row.latest_commit_ts > txn.start_ts:
                raise SerializationError(
                    f"First-Committer-Wins conflict after lock wait on {tbl.name} row {rid}"
                )
            return row

    def _exec_update(self, txn: Transaction, stmt: UpdateStmt) -> QueryResult:
        tbl = self._get_table(stmt.table)
        for col, _ in stmt.assignments:
            if col not in tbl.col_map:
                raise DatabaseError(f"Unknown column {col} in UPDATE {tbl.name}")

        matches = self._scan_single_table(txn, tbl, stmt.alias, stmt.where)
        updated = 0
        for rid, _ in matches:
            row = self._lock_row_for_write(txn, tbl, rid)
            if row is None:
                continue
            with self._db._meta_lock:
                cur_data = row.get_visible(txn.txn_id, txn.start_ts)
            if cur_data is None:
                continue
            if stmt.where is not None:
                if self._eval_flat(txn, stmt.where, cur_data, tbl.name, stmt.alias) is not True:
                    continue

            new_data = dict(cur_data)
            for col, val_expr in stmt.assignments:
                val = self._eval_flat(txn, val_expr, cur_data, tbl.name, stmt.alias)
                new_data[col] = coerce_column_value(tbl.name, tbl.col_map[col], val)

            self._check_uniqueness_and_lock(txn, tbl, new_data, exclude_rid=rid)

            with self._db._meta_lock:
                prev_dirty_txn = row.dirty_txn_id
                prev_dirty_data = row.dirty_data
                row.dirty_txn_id = txn.txn_id
                row.dirty_data = new_data

                has_pk = bool(tbl.pk_columns)
                pk_key = tbl.add_pk_entry(new_data, rid) if has_pk else None
                added_idx: list[tuple[SecondaryIndex, Any]] = []
                for idx in tbl.indexes.values():
                    ikey = idx.add(new_data, rid)
                    added_idx.append((idx, ikey))

                txn.undo_log.append(
                    RowMutationUndo(
                        table=tbl,
                        rid=rid,
                        created_new_row=False,
                        prev_dirty_txn_id=prev_dirty_txn,
                        prev_dirty_data=prev_dirty_data,
                        added_pk_key=pk_key,
                        has_added_pk=has_pk,
                        added_index_keys=added_idx,
                    )
                )
                txn.touched_rows[(tbl.name, rid)] = (tbl, row)
                txn.wal_ops.append(
                    {"op": "update", "table": tbl.name, "rid": rid, "data": new_data}
                )
                updated += 1

        return QueryResult(rowcount=updated)

    def _exec_delete(self, txn: Transaction, stmt: DeleteStmt) -> QueryResult:
        tbl = self._get_table(stmt.table)
        matches = self._scan_single_table(txn, tbl, stmt.alias, stmt.where)
        deleted = 0
        for rid, _ in matches:
            row = self._lock_row_for_write(txn, tbl, rid)
            if row is None:
                continue
            with self._db._meta_lock:
                cur_data = row.get_visible(txn.txn_id, txn.start_ts)
            if cur_data is None:
                continue
            if stmt.where is not None:
                if self._eval_flat(txn, stmt.where, cur_data, tbl.name, stmt.alias) is not True:
                    continue

            with self._db._meta_lock:
                prev_dirty_txn = row.dirty_txn_id
                prev_dirty_data = row.dirty_data
                row.dirty_txn_id = txn.txn_id
                row.dirty_data = None

                txn.undo_log.append(
                    RowMutationUndo(
                        table=tbl,
                        rid=rid,
                        created_new_row=False,
                        prev_dirty_txn_id=prev_dirty_txn,
                        prev_dirty_data=prev_dirty_data,
                        added_pk_key=None,
                        has_added_pk=False,
                        added_index_keys=[],
                    )
                )
                txn.touched_rows[(tbl.name, rid)] = (tbl, row)
                txn.wal_ops.append({"op": "delete", "table": tbl.name, "rid": rid})
                deleted += 1

        return QueryResult(rowcount=deleted)

    # --- Index-Accelerated Single-Table Scan & SSI Read Recording ---

    def _extract_eq_constraints(
        self,
        txn: Transaction,
        tbl: Table,
        alias: str | None,
        where: Expr | None,
    ) -> dict[str, list[Any]] | None:
        """Extract conjunctive column equality/IN constraints; returns None if contradiction (e.g. col = NULL)."""
        if where is None:
            return {}
        constraints: dict[str, list[Any]] = {}
        conjuncts: list[Expr] = []
        stack = [where]
        while stack:
            cur = stack.pop()
            if isinstance(cur, BinaryOp) and cur.op == "AND":
                stack.append(cur.right)
                stack.append(cur.left)
            else:
                conjuncts.append(cur)

        valid_quals = {tbl.name}
        if alias:
            valid_quals.add(alias)

        for cond in conjuncts:
            if isinstance(cond, BinaryOp) and cond.op == "=":
                col_expr: ColumnRef | None = None
                val_expr: Expr | None = None
                if isinstance(cond.left, ColumnRef) and self._is_const_expr(cond.right):
                    col_expr, val_expr = cond.left, cond.right
                elif isinstance(cond.right, ColumnRef) and self._is_const_expr(cond.left):
                    col_expr, val_expr = cond.right, cond.left

                if col_expr is not None and val_expr is not None:
                    if col_expr.table is not None and col_expr.table not in valid_quals:
                        continue
                    cname = col_expr.column
                    if cname not in tbl.col_map:
                        continue
                    raw_val = self._eval_flat(txn, val_expr, None, tbl.name, alias)
                    if raw_val is None:
                        return None  # col = NULL is always UNKNOWN!
                    try:
                        cval = coerce_column_value(tbl.name, tbl.col_map[cname], raw_val)
                    except DatabaseError:
                        continue
                    if cname in constraints:
                        constraints[cname] = [v for v in constraints[cname] if v == cval]
                        if not constraints[cname]:
                            return None
                    else:
                        constraints[cname] = [cval]

            elif isinstance(cond, InExpr) and not cond.negated and isinstance(cond.expr, ColumnRef):
                if cond.expr.table is not None and cond.expr.table not in valid_quals:
                    continue
                cname = cond.expr.column
                if cname not in tbl.col_map:
                    continue
                if all(self._is_const_expr(it) for it in cond.items):
                    cvals: list[Any] = []
                    for it in cond.items:
                        rv = self._eval_flat(txn, it, None, tbl.name, alias)
                        if rv is not None:
                            try:
                                cvals.append(coerce_column_value(tbl.name, tbl.col_map[cname], rv))
                            except DatabaseError:
                                pass
                    if not cvals:
                        return None
                    if cname in constraints:
                        constraints[cname] = [v for v in constraints[cname] if v in cvals]
                        if not constraints[cname]:
                            return None
                    else:
                        constraints[cname] = cvals

        return constraints

    def _is_const_expr(self, expr: Expr) -> bool:
        if isinstance(expr, Literal):
            return True
        if isinstance(expr, UnaryOp):
            return self._is_const_expr(expr.operand)
        return False

    def _scan_single_table(
        self,
        txn: Transaction,
        tbl: Table,
        alias: str | None,
        where: Expr | None,
    ) -> list[tuple[int, dict[str, Any]]]:
        if txn.isolation_level == "SERIALIZABLE":
            if where is None:
                txn.siread_predicates.append((tbl.name, lambda _r: True))
            else:
                tname = tbl.name
                talias = alias

                def _pred(row_dict: dict[str, Any], _w: Expr = where) -> bool:
                    try:
                        return self._eval_flat(txn, _w, row_dict, tname, talias) is True
                    except DatabaseError:
                        return True

                txn.siread_predicates.append((tbl.name, _pred))

        eq_map = self._extract_eq_constraints(txn, tbl, alias, where)
        if eq_map is None:
            return []

        with self._db._meta_lock:
            candidate_rids: list[int] | set[int] | None = None

            # 1. Check Primary Key index
            if tbl.pk_single_col is not None and tbl.pk_single_col in eq_map:
                vals = eq_map[tbl.pk_single_col]
                if len(vals) == 1:
                    bucket = tbl.pk_buckets.get(vals[0])
                    candidate_rids = tuple(bucket) if bucket else ()
                else:
                    acc: set[int] = set()
                    for v in vals:
                        b = tbl.pk_buckets.get(v)
                        if b:
                            acc.update(b)
                    candidate_rids = acc
            elif len(tbl.pk_columns) > 1 and all(
                c in eq_map and len(eq_map[c]) == 1 for c in tbl.pk_columns
            ):
                pk_tuple = tuple(eq_map[c][0] for c in tbl.pk_columns)
                bucket = tbl.pk_buckets.get(pk_tuple)
                candidate_rids = tuple(bucket) if bucket else ()

            # 2. Check Secondary Indexes (pick smallest candidate bucket)
            if candidate_rids is None:
                best_set: set[int] | tuple[int, ...] | None = None
                for col, vals in eq_map.items():
                    sidx = tbl.single_col_indexes.get(col)
                    if sidx is not None:
                        if len(vals) == 1:
                            b = sidx.buckets.get(vals[0])
                            cand: set[int] | tuple[int, ...] = tuple(b) if b else ()
                        else:
                            acc = set()
                            for v in vals:
                                b = sidx.buckets.get(v)
                                if b:
                                    acc.update(b)
                            cand = acc
                        if best_set is None or len(cand) < len(best_set):
                            best_set = cand
                            if len(best_set) == 0:
                                break

                if best_set is None and tbl.indexes:
                    for idx in tbl.indexes.values():
                        if len(idx.columns) > 1 and all(
                            c in eq_map and len(eq_map[c]) == 1 for c in idx.columns
                        ):
                            ktup = tuple(eq_map[c][0] for c in idx.columns)
                            b = idx.buckets.get(ktup)
                            cand = tuple(b) if b else ()
                            if best_set is None or len(cand) < len(best_set):
                                best_set = cand

                candidate_rids = best_set

            results: list[tuple[int, dict[str, Any]]] = []
            txn_id = txn.txn_id
            start_ts = txn.start_ts
            is_ser = txn.isolation_level == "SERIALIZABLE"

            if candidate_rids is not None:
                rows_map = tbl.rows
                for rid in candidate_rids:
                    lrow = rows_map.get(rid)
                    if lrow is None:
                        continue
                    vis = lrow.get_visible(txn_id, start_ts)
                    if vis is not None:
                        results.append((rid, vis))
            else:
                for rid, lrow in tbl.rows.items():
                    vis = lrow.get_visible(txn_id, start_ts)
                    if vis is not None:
                        results.append((rid, vis))

        if where is not None and results:
            filtered: list[tuple[int, dict[str, Any]]] = []
            tname = tbl.name
            for rid, rdata in results:
                if self._eval_flat(txn, where, rdata, tname, alias) is True:
                    filtered.append((rid, rdata))
            results = filtered

        if txn.isolation_level == "SERIALIZABLE" and results:
            tname = tbl.name
            siread = txn.siread_rids
            for rid, _ in results:
                siread.add((tname, rid))

        return results

    # --- SELECT Execution (Fast Single-Table Path + Full Multi-Table/Join/Group Path) ---

    def _exec_select(self, txn: Transaction, stmt: SelectStmt) -> QueryResult:
        # Constant SELECT without FROM (e.g. SELECT 1 + 2)
        if stmt.from_table is None:
            cols = [it.alias or it.default_label for it in stmt.items]
            vals = tuple(self._eval_flat(txn, it.expr, None, "", None) for it in stmt.items)
            return QueryResult(columns=cols, rows=[vals], rowcount=1)

        has_agg = (
            bool(stmt.group_by)
            or stmt.having is not None
            or any(_expr_has_agg(it.expr) for it in stmt.items)
            or any(_expr_has_agg(ob.expr) for ob in stmt.order_by)
        )

        # Fast path: single-table non-aggregated SELECT
        if not stmt.joins and not has_agg:
            return self._exec_select_single_fast(txn, stmt)

        return self._exec_select_full(txn, stmt, has_agg)

    def _exec_select_single_fast(self, txn: Transaction, stmt: SelectStmt) -> QueryResult:
        assert stmt.from_table is not None
        tbl = self._get_table(stmt.from_table.name)
        alias = stmt.from_table.alias

        scanned = self._scan_single_table(txn, tbl, alias, stmt.where)

        if stmt.for_update and scanned:
            locked_scanned: list[tuple[int, dict[str, Any]]] = []
            for rid, _ in scanned:
                lrow = self._lock_row_for_write(txn, tbl, rid)
                if lrow is None:
                    continue
                with self._db._meta_lock:
                    vis = lrow.get_visible(txn.txn_id, txn.start_ts)
                if vis is None:
                    continue
                if stmt.where is None or self._eval_flat(txn, stmt.where, vis, tbl.name, alias) is True:
                    if txn.isolation_level == "SERIALIZABLE":
                        txn.siread_rids.add((tbl.name, rid))
                    locked_scanned.append((rid, vis))
            scanned = locked_scanned

        # Expand projection items (supporting SELECT * and tbl.*)
        proj_cols: list[str] = []
        proj_exprs: list[Expr] = []
        simple_col_names: list[str] | None = []
        valid_quals = {tbl.name}
        if alias:
            valid_quals.add(alias)

        for it in stmt.items:
            if isinstance(it.expr, StarExpr):
                if it.expr.table is not None and it.expr.table not in valid_quals:
                    raise DatabaseError(f"Unknown table qualifier {it.expr.table}.*")
                for cname in tbl.col_names:
                    proj_cols.append(cname)
                    proj_exprs.append(ColumnRef(None, cname))
                    if simple_col_names is not None:
                        simple_col_names.append(cname)
            else:
                label = it.alias or it.default_label
                proj_cols.append(label)
                proj_exprs.append(it.expr)
                if simple_col_names is not None:
                    if isinstance(it.expr, ColumnRef) and (
                        it.expr.table is None or it.expr.table in valid_quals
                    ):
                        if it.expr.column not in tbl.col_map:
                            raise DatabaseError(f"Unknown column: {it.expr.column}")
                        simple_col_names.append(it.expr.column)
                    else:
                        simple_col_names = None

        # Validate any ColumnRef in proj_exprs even if scanned is empty
        if not scanned and simple_col_names is None:
            dummy = {c: None for c in tbl.col_names}
            for pe in proj_exprs:
                self._validate_flat_cols(pe, tbl, alias)
            _ = dummy

        # ORDER BY before projection (supports both SELECT aliases and underlying columns!)
        if stmt.order_by and len(scanned) > 1:
            alias_map: dict[str, Expr] = {}
            for it in stmt.items:
                if it.alias:
                    alias_map[it.alias.lower()] = it.expr

            def _row_order_key(item: tuple[int, dict[str, Any]]) -> tuple:
                rdata = item[1]
                key_parts: list[Any] = []
                for ob in stmt.order_by:
                    target_expr = ob.expr
                    if (
                        isinstance(target_expr, ColumnRef)
                        and target_expr.table is None
                        and target_expr.column not in tbl.col_map
                        and target_expr.column in alias_map
                    ):
                        target_expr = alias_map[target_expr.column]
                    val = self._eval_flat(txn, target_expr, rdata, tbl.name, alias)
                    key_parts.append(_DescWrapper(val) if ob.desc else _sort_key_val(val))
                return tuple(key_parts)

            scanned.sort(key=_row_order_key)
        elif stmt.order_by and len(scanned) <= 1:
            alias_map = {it.alias.lower(): it.expr for it in stmt.items if it.alias}
            for ob in stmt.order_by:
                texpr = ob.expr
                if (
                    isinstance(texpr, ColumnRef)
                    and texpr.table is None
                    and texpr.column not in tbl.col_map
                    and texpr.column in alias_map
                ):
                    texpr = alias_map[texpr.column]
                if scanned:
                    self._eval_flat(txn, texpr, scanned[0][1], tbl.name, alias)
                else:
                    self._validate_flat_cols(texpr, tbl, alias)

        # Project rows
        if simple_col_names is not None:
            out_rows = [tuple(rdata[c] for c in simple_col_names) for _, rdata in scanned]
        else:
            tname = tbl.name
            out_rows = [
                tuple(self._eval_flat(txn, pe, rdata, tname, alias) for pe in proj_exprs)
                for _, rdata in scanned
            ]

        if stmt.distinct and out_rows:
            out_rows = list(OrderedDict.fromkeys(out_rows))

        out_rows = self._apply_limit_offset(txn, out_rows, stmt.limit, stmt.offset)
        return QueryResult(columns=proj_cols, rows=out_rows, rowcount=len(out_rows))

    def _validate_flat_cols(self, expr: Expr, tbl: Table, alias: str | None) -> None:
        valid_quals = {tbl.name}
        if alias:
            valid_quals.add(alias)
        if isinstance(expr, ColumnRef):
            if expr.table is not None and expr.table not in valid_quals:
                raise DatabaseError(f"Unknown table qualifier: {expr.table}")
            if expr.column not in tbl.col_map:
                raise DatabaseError(f"Unknown column: {expr.column}")
        elif isinstance(expr, UnaryOp):
            self._validate_flat_cols(expr.operand, tbl, alias)
        elif isinstance(expr, BinaryOp):
            self._validate_flat_cols(expr.left, tbl, alias)
            self._validate_flat_cols(expr.right, tbl, alias)
        elif isinstance(expr, (IsNullExpr, IsTruthExpr)):
            self._validate_flat_cols(expr.expr, tbl, alias)
        elif isinstance(expr, InExpr):
            self._validate_flat_cols(expr.expr, tbl, alias)
            for x in expr.items:
                self._validate_flat_cols(x, tbl, alias)
        elif isinstance(expr, BetweenExpr):
            self._validate_flat_cols(expr.expr, tbl, alias)
            self._validate_flat_cols(expr.low, tbl, alias)
            self._validate_flat_cols(expr.high, tbl, alias)
        elif isinstance(expr, LikeExpr):
            self._validate_flat_cols(expr.expr, tbl, alias)
            self._validate_flat_cols(expr.pattern, tbl, alias)
        elif isinstance(expr, FuncCall):
            for a in expr.args:
                self._validate_flat_cols(a, tbl, alias)
        elif isinstance(expr, CaseExpr):
            if expr.operand:
                self._validate_flat_cols(expr.operand, tbl, alias)
            for w, t in expr.whens:
                self._validate_flat_cols(w, tbl, alias)
                self._validate_flat_cols(t, tbl, alias)
            if expr.else_expr:
                self._validate_flat_cols(expr.else_expr, tbl, alias)

    def _exec_select_full(self, txn: Transaction, stmt: SelectStmt, has_agg: bool) -> QueryResult:
        assert stmt.from_table is not None
        base_tbl = self._get_table(stmt.from_table.name)
        base_qual = stmt.from_table.alias or base_tbl.name

        table_order: list[tuple[str, Table]] = [(base_qual, base_tbl)]
        pushed_where = stmt.where if not stmt.joins else None
        base_rows = self._scan_single_table(txn, base_tbl, stmt.from_table.alias, pushed_where)

        if stmt.for_update and not stmt.joins:
            locked_base: list[tuple[int, dict[str, Any]]] = []
            for rid, _ in base_rows:
                lrow = self._lock_row_for_write(txn, base_tbl, rid)
                if lrow is not None:
                    with self._db._meta_lock:
                        vis = lrow.get_visible(txn.txn_id, txn.start_ts)
                    if vis is not None:
                        locked_base.append((rid, vis))
            base_rows = locked_base

        scopes: list[_JoinedScope] = []
        for _, rdata in base_rows:
            qmap: dict[str, dict[str, Any]] = {base_qual: rdata}
            if stmt.from_table.alias is None:
                qmap[base_tbl.name] = rdata
            elif base_tbl.name not in qmap:
                qmap[base_tbl.name] = rdata
            scopes.append(_JoinedScope(qmap, list(table_order)))

        # Execute JOINs
        for j in stmt.joins:
            j_tbl = self._get_table(j.table.name)
            j_qual = j.table.alias or j_tbl.name
            if any(q == j_qual for q, _ in table_order):
                raise DatabaseError(f"Duplicate table name/alias in JOIN: {j_qual}")
            table_order.append((j_qual, j_tbl))
            right_rows = self._scan_single_table(txn, j_tbl, j.table.alias, None)
            null_right = {c: None for c in j_tbl.col_names}

            next_scopes: list[_JoinedScope] = []
            for left_scope in scopes:
                matched_any = False
                for _, r_data in right_rows:
                    merged = dict(left_scope.by_qualifier)
                    merged[j_qual] = r_data
                    if j.table.alias is not None and j_tbl.name not in merged:
                        merged[j_tbl.name] = r_data
                    cand_scope = _JoinedScope(merged, list(table_order))
                    if j.on_expr is None or self._eval_joined(txn, j.on_expr, cand_scope) is True:
                        matched_any = True
                        next_scopes.append(cand_scope)

                if not matched_any and j.join_type == "LEFT":
                    merged = dict(left_scope.by_qualifier)
                    merged[j_qual] = null_right
                    if j.table.alias is not None and j_tbl.name not in merged:
                        merged[j_tbl.name] = null_right
                    next_scopes.append(_JoinedScope(merged, list(table_order)))

            scopes = next_scopes

        # Filter WHERE
        if stmt.where is not None:
            filtered_scopes = [
                sc for sc in scopes if self._eval_joined(txn, stmt.where, sc) is True
            ]
            if stmt.for_update and stmt.joins:
                # Lock base rows if FOR UPDATE with JOIN
                pass
            scopes = filtered_scopes

        # Expand SELECT items
        expanded_items: list[tuple[str, Expr]] = []
        for it in stmt.items:
            if isinstance(it.expr, StarExpr):
                if it.expr.table is not None:
                    target_tbl = None
                    for q, t in table_order:
                        if q == it.expr.table or t.name == it.expr.table:
                            target_tbl = (q, t)
                            break
                    if target_tbl is None:
                        raise DatabaseError(f"Unknown table qualifier {it.expr.table}.*")
                    q, t = target_tbl
                    for c in t.col_names:
                        expanded_items.append((c, ColumnRef(q, c)))
                else:
                    for q, t in table_order:
                        for c in t.col_names:
                            expanded_items.append((c, ColumnRef(q, c)))
            else:
                expanded_items.append((it.alias or it.default_label, it.expr))

        out_cols = [lbl for lbl, _ in expanded_items]

        if not has_agg:
            alias_expr_map = {
                it.alias.lower(): it.expr for it in stmt.items if it.alias is not None
            }
            if stmt.order_by and len(scopes) > 1:
                def _j_order_key(sc: _JoinedScope) -> tuple:
                    parts: list[Any] = []
                    for ob in stmt.order_by:
                        texpr = ob.expr
                        if (
                            isinstance(texpr, ColumnRef)
                            and texpr.table is None
                            and texpr.column in alias_expr_map
                        ):
                            try:
                                val = self._eval_joined(txn, texpr, sc)
                            except DatabaseError:
                                val = self._eval_joined(txn, alias_expr_map[texpr.column], sc)
                        else:
                            val = self._eval_joined(txn, texpr, sc)
                        parts.append(_DescWrapper(val) if ob.desc else _sort_key_val(val))
                    return tuple(parts)

                scopes.sort(key=_j_order_key)

            out_rows = [
                tuple(self._eval_joined(txn, e, sc) for _, e in expanded_items)
                for sc in scopes
            ]
            if stmt.distinct and out_rows:
                out_rows = list(OrderedDict.fromkeys(out_rows))
            out_rows = self._apply_limit_offset(txn, out_rows, stmt.limit, stmt.offset)
            return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

        # --- Aggregation & GROUP BY / HAVING ---
        alias_expr_map = {
            it.alias.lower(): it.expr for it in stmt.items if it.alias is not None
        }

        groups: OrderedDict[tuple, list[_JoinedScope]] = OrderedDict()
        if stmt.group_by:
            for sc in scopes:
                gkey_vals: list[Any] = []
                for gexpr in stmt.group_by:
                    texpr = gexpr
                    if (
                        isinstance(texpr, ColumnRef)
                        and texpr.table is None
                        and texpr.column in alias_expr_map
                    ):
                        try:
                            gv = self._eval_joined(txn, texpr, sc)
                        except DatabaseError:
                            gv = self._eval_joined(txn, alias_expr_map[texpr.column], sc)
                    else:
                        gv = self._eval_joined(txn, texpr, sc)
                    gkey_vals.append((type(gv), gv) if isinstance(gv, bool) else gv)
                gkey = tuple(gkey_vals)
                if gkey not in groups:
                    groups[gkey] = [sc]
                else:
                    groups[gkey].append(sc)
            group_list = list(groups.values())
        else:
            # Implicit single group (even when scopes is empty -> 1 row for COUNT(*)=0!)
            group_list = [scopes]

        if stmt.having is not None:
            group_list = [
                grp
                for grp in group_list
                if self._eval_group_expr(txn, stmt.having, grp, alias_expr_map) is True
            ]

        if stmt.order_by and len(group_list) > 1:
            def _grp_order_key(grp: list[_JoinedScope]) -> tuple:
                parts: list[Any] = []
                for ob in stmt.order_by:
                    val = self._eval_group_expr(txn, ob.expr, grp, alias_expr_map)
                    parts.append(_DescWrapper(val) if ob.desc else _sort_key_val(val))
                return tuple(parts)

            group_list.sort(key=_grp_order_key)

        out_rows = [
            tuple(
                self._eval_group_expr(txn, expr, grp, alias_expr_map, allow_alias=False)
                for _, expr in expanded_items
            )
            for grp in group_list
        ]

        if stmt.distinct and out_rows:
            out_rows = list(OrderedDict.fromkeys(out_rows))

        out_rows = self._apply_limit_offset(txn, out_rows, stmt.limit, stmt.offset)
        return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

    def _apply_limit_offset(
        self,
        txn: Transaction,
        rows: list[tuple],
        limit_expr: Expr | None,
        offset_expr: Expr | None,
    ) -> list[tuple]:
        if offset_expr is not None:
            off_val = self._eval_flat(txn, offset_expr, None, "", None)
            if not isinstance(off_val, int) or isinstance(off_val, bool) or off_val < 0:
                raise DatabaseError(f"Invalid OFFSET value: {off_val!r}")
            if off_val > 0:
                rows = rows[off_val:]
        if limit_expr is not None:
            lim_val = self._eval_flat(txn, limit_expr, None, "", None)
            if not isinstance(lim_val, int) or isinstance(lim_val, bool) or lim_val < 0:
                raise DatabaseError(f"Invalid LIMIT value: {lim_val!r}")
            rows = rows[:lim_val]
        return rows

    # --- Expression Evaluators (3-Valued Logic) ---

    def _eval_flat(
        self,
        txn: Transaction,
        expr: Expr,
        row: dict[str, Any] | None,
        table_name: str,
        alias: str | None,
    ) -> Any:
        if isinstance(expr, Literal):
            return expr.value

        if isinstance(expr, ColumnRef):
            if row is None:
                raise DatabaseError(f"Column reference {expr.column!r} not allowed here")
            if expr.table is not None and expr.table != table_name and expr.table != alias:
                raise DatabaseError(f"Unknown table qualifier: {expr.table}")
            if expr.column not in row:
                raise DatabaseError(f"Unknown column: {expr.column}")
            return row[expr.column]

        return self._eval_common(
            txn,
            expr,
            lambda sub: self._eval_flat(txn, sub, row, table_name, alias),
        )

    def _eval_joined(self, txn: Transaction, expr: Expr, scope: _JoinedScope) -> Any:
        if isinstance(expr, Literal):
            return expr.value
        if isinstance(expr, ColumnRef):
            return scope.resolve(expr.table, expr.column)
        return self._eval_common(txn, expr, lambda sub: self._eval_joined(txn, sub, scope))

    def _eval_group_expr(
        self,
        txn: Transaction,
        expr: Expr,
        group_rows: list[_JoinedScope],
        alias_map: dict[str, Expr],
        allow_alias: bool = True,
    ) -> Any:
        if isinstance(expr, Literal):
            return expr.value

        if isinstance(expr, AggCall):
            return self._compute_aggregate(txn, expr, group_rows)

        if isinstance(expr, ColumnRef):
            if allow_alias and expr.table is None and expr.column in alias_map:
                target = alias_map[expr.column]
                if target is not expr:
                    return self._eval_group_expr(
                        txn, target, group_rows, alias_map, allow_alias=False
                    )
            if not group_rows:
                return None
            return group_rows[0].resolve(expr.table, expr.column)

        return self._eval_common(
            txn,
            expr,
            lambda sub: self._eval_group_expr(txn, sub, group_rows, alias_map, allow_alias),
        )

    def _compute_aggregate(
        self,
        txn: Transaction,
        agg: AggCall,
        group_rows: list[_JoinedScope],
    ) -> Any:
        fn = agg.name
        if fn == "COUNT" and agg.arg is None:
            return len(group_rows)

        assert agg.arg is not None
        vals: list[Any] = []
        for sc in group_rows:
            v = self._eval_joined(txn, agg.arg, sc)
            if v is not None:
                vals.append(v)

        if agg.distinct and vals:
            deduped: list[Any] = []
            seen: set[Any] = set()
            for v in vals:
                key = (type(v), v) if isinstance(v, bool) else v
                if key not in seen:
                    seen.add(key)
                    deduped.append(v)
            vals = deduped

        if fn == "COUNT":
            return len(vals)
        if not vals:
            return None
        if fn == "SUM":
            return sum(vals)
        if fn == "AVG":
            return sum(vals) / len(vals)
        if fn == "MIN":
            best = vals[0]
            for v in vals[1:]:
                if _compare_values("<", v, best) is True:
                    best = v
            return best
        if fn == "MAX":
            best = vals[0]
            for v in vals[1:]:
                if _compare_values(">", v, best) is True:
                    best = v
            return best
        raise DatabaseError(f"Unsupported aggregate function: {fn}")

    def _eval_common(
        self,
        txn: Transaction,
        expr: Expr,
        rec: Callable[[Expr], Any],
    ) -> Any:
        if isinstance(expr, UnaryOp):
            op = expr.op
            val = rec(expr.operand)
            if op == "NOT":
                if val is None:
                    return None
                return not bool(val)
            if val is None:
                return None
            if not isinstance(val, (int, float)) or isinstance(val, bool):
                raise DatabaseError(f"Invalid unary {op} operand: {val!r}")
            return -val if op == "-" else +val

        if isinstance(expr, BinaryOp):
            op = expr.op
            # Short-circuit 3-valued boolean logic
            if op == "AND":
                lval = rec(expr.left)
                if lval is False:
                    return False
                rval = rec(expr.right)
                if rval is False:
                    return False
                if lval is None or rval is None:
                    return None
                return bool(lval) and bool(rval)

            if op == "OR":
                lval = rec(expr.left)
                if lval is True:
                    return True
                rval = rec(expr.right)
                if rval is True:
                    return True
                if lval is None or rval is None:
                    return None
                return bool(lval) or bool(rval)

            lval = rec(expr.left)
            rval = rec(expr.right)

            if op in ("=", "!=", "<", "<=", ">", ">="):
                return _compare_values(op, lval, rval)

            if lval is None or rval is None:
                return None

            if op == "||":
                return str(lval) + str(rval)

            if not isinstance(lval, (int, float)) or isinstance(lval, bool) or not isinstance(
                rval, (int, float)
            ) or isinstance(rval, bool):
                raise DatabaseError(f"Invalid arithmetic operands for {op}: {lval!r}, {rval!r}")

            if op == "+":
                return lval + rval
            if op == "-":
                return lval - rval
            if op == "*":
                return lval * rval
            if op == "/":
                if rval == 0:
                    raise DatabaseError("Division by zero")
                return lval / rval
            if op == "%":
                if rval == 0:
                    raise DatabaseError("Modulo by zero")
                return lval % rval
            raise DatabaseError(f"Unknown binary operator {op}")

        if isinstance(expr, IsNullExpr):
            val = rec(expr.expr)
            res = val is None
            return (not res) if expr.negated else res

        if isinstance(expr, IsTruthExpr):
            val = rec(expr.expr)
            bval = None if val is None else bool(val)
            res = bval is expr.truth
            return (not res) if expr.negated else res

        if isinstance(expr, InExpr):
            if not expr.items:
                return True if expr.negated else False
            lhs = rec(expr.expr)
            saw_unknown = False
            for item_expr in expr.items:
                rhs = rec(item_expr)
                cmp = _compare_values("=", lhs, rhs)
                if cmp is True:
                    return False if expr.negated else True
                if cmp is None:
                    saw_unknown = True
            res_3vl: bool | None = None if saw_unknown else False
            return _truth_not(res_3vl) if expr.negated else res_3vl

        if isinstance(expr, InSubqueryExpr):
            sub_res = self._exec_select(txn, expr.subquery)
            if sub_res.columns and len(sub_res.columns) != 1:
                raise DatabaseError("IN subquery must return a single column")
            if not sub_res.rows:
                return True if expr.negated else False
            lhs = rec(expr.expr)
            saw_unknown = False
            for r in sub_res.rows:
                cmp = _compare_values("=", lhs, r[0])
                if cmp is True:
                    return False if expr.negated else True
                if cmp is None:
                    saw_unknown = True
            res_3vl = None if saw_unknown else False
            return _truth_not(res_3vl) if expr.negated else res_3vl

        if isinstance(expr, BetweenExpr):
            val = rec(expr.expr)
            low = rec(expr.low)
            high = rec(expr.high)
            ge = _compare_values(">=", val, low)
            le = _compare_values("<=", val, high)
            if ge is False or le is False:
                res_b: bool | None = False
            elif ge is True and le is True:
                res_b = True
            else:
                res_b = None
            return _truth_not(res_b) if expr.negated else res_b

        if isinstance(expr, LikeExpr):
            val = rec(expr.expr)
            pat = rec(expr.pattern)
            if val is None or pat is None:
                return None
            regex = _compile_like_regex(str(pat), expr.case_insensitive)
            matched = regex.match(str(val)) is not None
            return (not matched) if expr.negated else matched

        if isinstance(expr, CaseExpr):
            base_val = rec(expr.operand) if expr.operand is not None else None
            for w_expr, t_expr in expr.whens:
                if expr.operand is not None:
                    cond = _compare_values("=", base_val, rec(w_expr))
                else:
                    cond = rec(w_expr)
                if cond is True:
                    return rec(t_expr)
            return rec(expr.else_expr) if expr.else_expr is not None else None

        if isinstance(expr, FuncCall):
            return self._eval_scalar_func(expr.name, [rec(a) for a in expr.args])

        raise DatabaseError(f"Unsupported expression node {type(expr).__name__}")

    def _eval_scalar_func(self, name: str, args: list[Any]) -> Any:
        if name == "COALESCE":
            for a in args:
                if a is not None:
                    return a
            return None
        if name == "NULLIF":
            if len(args) != 2:
                raise DatabaseError("NULLIF expects 2 arguments")
            return None if _compare_values("=", args[0], args[1]) is True else args[0]
        if name == "LOWER":
            if len(args) != 1:
                raise DatabaseError("LOWER expects 1 argument")
            return None if args[0] is None else str(args[0]).lower()
        if name == "UPPER":
            if len(args) != 1:
                raise DatabaseError("UPPER expects 1 argument")
            return None if args[0] is None else str(args[0]).upper()
        if name == "LENGTH":
            if len(args) != 1:
                raise DatabaseError("LENGTH expects 1 argument")
            return None if args[0] is None else len(str(args[0]))
        if name == "ABS":
            if len(args) != 1:
                raise DatabaseError("ABS expects 1 argument")
            return None if args[0] is None else abs(args[0])
        if name == "ROUND":
            if len(args) not in (1, 2):
                raise DatabaseError("ROUND expects 1 or 2 arguments")
            if args[0] is None:
                return None
            return round(args[0], int(args[1])) if len(args) == 2 and args[1] is not None else round(args[0])
        raise DatabaseError(f"Unknown function: {name}")
