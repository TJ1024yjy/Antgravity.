from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Any

from mvccdb.ast_nodes import (
    BeginStmt,
    BinaryOpExpr,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    Expr,
    InExpr,
    InsertStmt,
    LiteralExpr,
    ReleaseSavepointStmt,
    RollbackStmt,
    RollbackToStmt,
    SavepointStmt,
    SelectStmt,
    SetIsolationStmt,
    StarExpr,
    Statement,
    UpdateStmt,
)
from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB
from mvccdb.eval_expr import (
    RowContext,
    contains_aggregate,
    eval_expr,
    expr_label,
    extract_table_predicate,
    make_sort_key_part,
)
from mvccdb.lock_manager import LockManager
from mvccdb.parser import parse_sql
from mvccdb.storage import ColumnDef, RowSlot, RowVersion, Table
from mvccdb.txn import (
    Transaction,
    TransactionManager,
    UndoCreateIndex,
    UndoCreateTable,
    UndoInsertVersion,
    UndoSetXmax,
)
from mvccdb.wal import WALManager


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# ---------------------------------------------------------------------------
# Index Candidate Extraction Helpers
# ---------------------------------------------------------------------------


def _is_constant_expr(expr: Expr) -> bool:
    t = type(expr)
    if t is LiteralExpr:
        return True
    if t is ColumnRef or t is StarExpr:
        return False
    if t is BinaryOpExpr:
        return _is_constant_expr(expr.left) and _is_constant_expr(expr.right)
    if t is InExpr:
        return _is_constant_expr(expr.operand) and all(_is_constant_expr(v) for v in expr.values)
    if hasattr(expr, "operand") and t.__name__ in ("UnaryOpExpr", "IsNullExpr", "IsBoolExpr"):
        return _is_constant_expr(expr.operand)
    return False


def _matching_col_ref(expr: Expr, table_name: str, alias: str) -> str | None:
    if type(expr) is ColumnRef:
        if expr.table is None or expr.table == alias or expr.table == table_name:
            return expr.column
    return None


def _coerce_index_lookup_value(table: Table, col_name: str, val: Any) -> tuple[bool, Any]:
    """Check if `val` is type-compatible with `col_name` for direct hash index lookup."""
    if val is None:
        return (True, None)
    idx = table.col_index.get(col_name)
    if idx is None:
        return (False, val)
    ctype = table.columns[idx].col_type
    if ctype == "INT":
        if type(val) is bool:
            return (False, val)
        if isinstance(val, int):
            return (True, val)
        if isinstance(val, float) and val.is_integer():
            return (True, int(val))
        return (False, val)
    if ctype == "FLOAT":
        if type(val) is bool:
            return (False, val)
        if isinstance(val, (int, float)):
            return (True, float(val))
        return (False, val)
    if ctype == "TEXT":
        if isinstance(val, str):
            return (True, val)
        return (False, val)
    if ctype == "BOOL":
        if isinstance(val, bool):
            return (True, val)
        return (False, val)
    return (True, val)


def _find_index_candidates(table: Table, expr: Expr | None, alias: str) -> set[int] | None:
    """Return a superset of candidate `row_id`s using PK/secondary hash indexes,
    or `None` if a full table scan is required."""
    if expr is None:
        return None
    t = type(expr)

    if t is BinaryOpExpr:
        op = expr.op
        if op == "=":
            col = _matching_col_ref(expr.left, table.name, alias)
            const_expr: Expr | None = expr.right if col is not None else None
            if col is None:
                col = _matching_col_ref(expr.right, table.name, alias)
                const_expr = expr.left if col is not None else None
            if col is not None and const_expr is not None and _is_constant_expr(const_expr):
                val = eval_expr(const_expr, None)
                if val is None:
                    # col = NULL is always UNKNOWN -> 0 rows
                    return set()
                if col in table.indexes_by_col:
                    ok, cval = _coerce_index_lookup_value(table, col, val)
                    if ok:
                        return table.lookup_index_candidates(col, cval)
            return None

        if op == "AND":
            lc = _find_index_candidates(table, expr.left, alias)
            rc = _find_index_candidates(table, expr.right, alias)
            if lc is not None and rc is not None:
                return lc & rc
            if lc is not None:
                return lc
            return rc

        if op == "OR":
            lc = _find_index_candidates(table, expr.left, alias)
            if lc is None:
                return None
            rc = _find_index_candidates(table, expr.right, alias)
            if rc is None:
                return None
            return lc | rc

    if t is InExpr and not expr.negated:
        col = _matching_col_ref(expr.operand, table.name, alias)
        if col is not None and col in table.indexes_by_col:
            if all(_is_constant_expr(v) for v in expr.values):
                out: set[int] = set()
                for vexpr in expr.values:
                    val = eval_expr(vexpr, None)
                    if val is None:
                        continue
                    ok, cval = _coerce_index_lookup_value(table, col, val)
                    if not ok:
                        return None
                    cands = table.lookup_index_candidates(col, cval)
                    if cands is not None:
                        out.update(cands)
                return out

    return None


def _extract_equijoin_pair(
    on_expr: Expr | None,
    left_aliases: set[str],
    left_cols: set[str],
    right_alias: str,
    right_table: str,
    right_cols: set[str],
) -> tuple[Expr, Expr] | None:
    """If `on_expr` is `left_expr = right_expr` where `right_expr` only references the
    right table and `left_expr` only references left tables, return `(left_expr, right_expr)`
    to enable O(N + M) Hash Join."""
    if not isinstance(on_expr, BinaryOpExpr) or on_expr.op != "=":
        return None
    l_ref = on_expr.left
    r_ref = on_expr.right
    if not (isinstance(l_ref, ColumnRef) and isinstance(r_ref, ColumnRef)):
        return None

    def is_right(ref: ColumnRef) -> bool:
        if ref.table is not None:
            return ref.table == right_alias or (
                ref.table == right_table and right_table not in left_aliases
            )
        return ref.column in right_cols and ref.column not in left_cols

    def is_left(ref: ColumnRef) -> bool:
        if ref.table is not None:
            return ref.table in left_aliases
        return ref.column in left_cols and ref.column not in right_cols

    if is_left(l_ref) and is_right(r_ref):
        return (l_ref, r_ref)
    if is_left(r_ref) and is_right(l_ref):
        return (r_ref, l_ref)
    return None


# ---------------------------------------------------------------------------
# Database & Connection
# ---------------------------------------------------------------------------


class Database:
    """Pure-Python 3.12 MVCC transactional SQL database engine with:
    - Hand-written SQL lexer, recursive-descent parser, and strict 3VL NULL evaluator
    - True MVCC Snapshot Isolation with nested SAVEPOINTs and First-Committer-Wins
    - Per-row LockManager with immediate Wait-For Graph DFS deadlock detection
    - Full Serializable Snapshot Isolation (SSI) preventing write skew
    - MVCC-consistent secondary hash indexes and crash-safe WAL persistence
    """

    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._catalog_lock = threading.RLock()
        self._tables: dict[str, Table] = {}
        self._lock_manager = LockManager()
        self._txn_manager = TransactionManager(self._lock_manager)
        self._wal = WALManager(wal_path)
        self._connections_lock = threading.Lock()
        self._connections: set[Connection] = set()
        self._closed = False

        if wal_path is not None:
            self._recover_from_wal()
            self._wal.open_append()

    def _recover_from_wal(self) -> None:
        records = self._wal.read_committed_records()
        max_ts = 0
        for rec in records:
            ts = int(rec.get("ts", 0))
            if ts > max_ts:
                max_ts = ts
            for op in rec.get("ops", []):
                tag = op[0]
                if tag == "CTBL":
                    _, tname, col_specs = op
                    cols = [
                        ColumnDef(
                            name=c[0],
                            col_type=c[1],
                            primary_key=bool(c[2]),
                            not_null=bool(c[3]),
                            default=c[4],
                            has_default=bool(c[5]) if len(c) > 5 else (c[4] is not None),
                        )
                        for c in col_specs
                    ]
                    self._tables[tname] = Table(tname, cols)
                elif tag == "CIDX":
                    idx_name, tname, col_name = op[1], op[2], op[3]
                    unique = bool(op[4]) if len(op) > 4 else False
                    tbl = self._tables.get(tname)
                    if tbl is not None and idx_name not in tbl.indexes_by_name:
                        tbl.create_index(idx_name, col_name, unique=unique)
                elif tag == "INS":
                    _, tname, row_id, vals = op
                    tbl = self._tables.get(tname)
                    if tbl is not None:
                        tbl.replay_insert(int(row_id), tuple(vals))
                elif tag == "UPD":
                    _, tname, row_id, vals = op
                    tbl = self._tables.get(tname)
                    if tbl is not None:
                        tbl.replay_update(int(row_id), tuple(vals))
                elif tag == "DEL":
                    _, tname, row_id = op
                    tbl = self._tables.get(tname)
                    if tbl is not None:
                        tbl.replay_delete(int(row_id))
        self._txn_manager.set_recovered_commit_ts(max_ts)

    def _get_table(self, name: str) -> Table:
        with self._catalog_lock:
            tbl = self._tables.get(name)
            if tbl is None:
                raise DatabaseError(f"Unknown table: {name}")
            return tbl

    def connect(self) -> Connection:
        if self._closed:
            raise DatabaseError("Database is closed")
        conn = Connection(self)
        with self._connections_lock:
            self._connections.add(conn)
        return conn

    def _unregister_connection(self, conn: Connection) -> None:
        with self._connections_lock:
            self._connections.discard(conn)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with self._connections_lock:
            conns = list(self._connections)
        for conn in conns:
            conn.close()
        self._wal.close()


class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._conn_lock = threading.Lock()
        self._active_txn: Transaction | None = None
        self._closed = False

    def close(self) -> None:
        with self._conn_lock:
            if self._closed:
                return
            self._closed = True
            if self._active_txn is not None:
                self._abort_txn(self._active_txn)
                self._active_txn = None
        self._db._unregister_connection(self)

    # ------------------------------------------------------------------
    # Undo / Abort Helpers
    # ------------------------------------------------------------------

    def _apply_undo_entries(self, txn: Transaction, undo_pos: int) -> None:
        """Undo `txn.undo_log[undo_pos:]` in reverse order. Must run BEFORE releasing locks."""
        while len(txn.undo_log) > undo_pos:
            entry = txn.undo_log.pop()
            if isinstance(entry, UndoInsertVersion):
                tbl = entry.table
                with tbl.meta_lock:
                    try:
                        entry.slot.versions.remove(entry.version)
                    except ValueError:
                        pass
                    tbl.unindex_version_if_unused(entry.slot, entry.version.values)
                    if entry.created_slot and not entry.slot.versions:
                        tbl.rows.pop(entry.slot.row_id, None)
            elif isinstance(entry, UndoSetXmax):
                with entry.table.meta_lock:
                    entry.version.xmax = entry.old_xmax
            elif isinstance(entry, UndoCreateTable):
                with self._db._catalog_lock:
                    self._db._tables.pop(entry.table_name, None)
            elif isinstance(entry, UndoCreateIndex):
                entry.table.drop_index(entry.index_name)

    def _rollback_to_positions(
        self,
        txn: Transaction,
        undo_pos: int,
        wal_pos: int,
        lock_pos: int,
        write_pos: int,
    ) -> None:
        self._apply_undo_entries(txn, undo_pos)
        del txn.wal_ops[wal_pos:]
        del txn.write_records[write_pos:]
        to_release = txn.lock_order[lock_pos:]
        del txn.lock_order[lock_pos:]
        lm = self._db._lock_manager
        for key in reversed(to_release):
            txn.held_lock_set.discard(key)
            lm.release(txn.txn_id, key)

    def _abort_txn(self, txn: Transaction) -> None:
        if txn.status == "COMMITTED":
            return
        # Undo ALL storage mutations BEFORE releasing row locks!
        self._apply_undo_entries(txn, 0)
        self._db._txn_manager.finish_abort(txn)

    def _acquire_lock(self, txn: Transaction, key: tuple[Any, ...]) -> None:
        newly = self._db._lock_manager.acquire(txn.txn_id, key)
        txn.record_acquired_lock(key, newly)

    # ------------------------------------------------------------------
    # Main Entry Point
    # ------------------------------------------------------------------

    def execute(self, sql: str) -> QueryResult:
        with self._conn_lock:
            if self._closed:
                raise DatabaseError("Connection is closed")
            if self._db._closed:
                raise DatabaseError("Database is closed")

            stmt = parse_sql(sql)

            # Transaction control statements
            if isinstance(stmt, BeginStmt):
                if self._active_txn is not None:
                    raise DatabaseError("Transaction already active")
                self._active_txn = self._db._txn_manager.begin(
                    isolation_level=stmt.isolation_level, explicit=True
                )
                return QueryResult()

            if isinstance(stmt, SetIsolationStmt):
                if self._active_txn is None:
                    raise DatabaseError("SET TRANSACTION must be inside an active transaction")
                self._db._txn_manager.upgrade_isolation_level(
                    self._active_txn, stmt.isolation_level
                )
                return QueryResult()

            if isinstance(stmt, CommitStmt):
                if self._active_txn is None:
                    return QueryResult()
                txn = self._active_txn
                try:
                    self._db._txn_manager.commit(txn, wal_commit_cb=self._db._wal.append_commit)
                except SerializationError:
                    self._abort_txn(txn)
                    self._active_txn = None
                    raise
                self._active_txn = None
                return QueryResult()

            if isinstance(stmt, RollbackStmt):
                if self._active_txn is None:
                    return QueryResult()
                txn = self._active_txn
                self._abort_txn(txn)
                self._active_txn = None
                return QueryResult()

            if isinstance(stmt, SavepointStmt):
                if self._active_txn is None:
                    raise DatabaseError("SAVEPOINT can only be used inside a transaction")
                self._active_txn.push_savepoint(stmt.name)
                return QueryResult()

            if isinstance(stmt, RollbackToStmt):
                if self._active_txn is None:
                    raise DatabaseError("ROLLBACK TO SAVEPOINT can only be used inside a transaction")
                txn = self._active_txn
                target_idx = -1
                for i in range(len(txn.savepoints) - 1, -1, -1):
                    if txn.savepoints[i].name == stmt.name:
                        target_idx = i
                        break
                if target_idx < 0:
                    raise DatabaseError(f"Savepoint {stmt.name!r} does not exist")
                sp = txn.savepoints[target_idx]
                # Pop savepoints nested above `sp`, keeping `sp` itself per SQL standard
                del txn.savepoints[target_idx + 1 :]
                self._rollback_to_positions(
                    txn, sp.undo_pos, sp.wal_pos, sp.lock_pos, sp.write_pos
                )
                return QueryResult()

            if isinstance(stmt, ReleaseSavepointStmt):
                if self._active_txn is None:
                    raise DatabaseError("RELEASE SAVEPOINT can only be used inside a transaction")
                txn = self._active_txn
                target_idx = -1
                for i in range(len(txn.savepoints) - 1, -1, -1):
                    if txn.savepoints[i].name == stmt.name:
                        target_idx = i
                        break
                if target_idx < 0:
                    raise DatabaseError(f"Savepoint {stmt.name!r} does not exist")
                del txn.savepoints[target_idx:]
                return QueryResult()

            # Data / DDL statement: explicit transaction vs autocommit
            if self._active_txn is not None:
                txn = self._active_txn
                # Statement-level atomicity positions
                u_pos = len(txn.undo_log)
                w_pos = len(txn.wal_ops)
                l_pos = len(txn.lock_order)
                wr_pos = len(txn.write_records)
                try:
                    return self._execute_in_txn(stmt, txn)
                except SerializationError:
                    # DeadlockError & SerializationError ALWAYS abort the full transaction
                    self._abort_txn(txn)
                    self._active_txn = None
                    raise
                except Exception:
                    # Roll back only the failed statement cleanly
                    self._rollback_to_positions(txn, u_pos, w_pos, l_pos, wr_pos)
                    raise
            else:
                # Autocommit single-statement transaction
                txn = self._db._txn_manager.begin(isolation_level="SNAPSHOT", explicit=False)
                try:
                    res = self._execute_in_txn(stmt, txn)
                    self._db._txn_manager.commit(txn, wal_commit_cb=self._db._wal.append_commit)
                    return res
                except Exception:
                    self._abort_txn(txn)
                    raise

    def _execute_in_txn(self, stmt: Statement, txn: Transaction) -> QueryResult:
        if isinstance(stmt, CreateTableStmt):
            return self._exec_create_table(stmt, txn)
        if isinstance(stmt, CreateIndexStmt):
            return self._exec_create_index(stmt, txn)
        if isinstance(stmt, InsertStmt):
            return self._exec_insert(stmt, txn)
        if isinstance(stmt, SelectStmt):
            return self._exec_select(stmt, txn)
        if isinstance(stmt, UpdateStmt):
            return self._exec_update(stmt, txn)
        if isinstance(stmt, DeleteStmt):
            return self._exec_delete(stmt, txn)
        raise SyntaxErrorDB(f"Unsupported statement type: {type(stmt).__name__}")

    # ------------------------------------------------------------------
    # DDL Execution
    # ------------------------------------------------------------------

    def _exec_create_table(self, stmt: CreateTableStmt, txn: Transaction) -> QueryResult:
        seen_cols: set[str] = set()
        pk_count = 0
        col_defs: list[ColumnDef] = []
        for c in stmt.columns:
            if c.name in seen_cols:
                raise DatabaseError(f"Duplicate column name {c.name!r} in CREATE TABLE {stmt.table}")
            seen_cols.add(c.name)
            if c.primary_key:
                pk_count += 1
            col_defs.append(
                ColumnDef(
                    name=c.name,
                    col_type=c.col_type,
                    primary_key=c.primary_key,
                    not_null=c.not_null or c.primary_key,
                    default=c.default,
                    has_default=c.has_default,
                )
            )
        if pk_count > 1:
            raise DatabaseError(f"Multiple PRIMARY KEY columns defined on {stmt.table}")

        with self._db._catalog_lock:
            if stmt.table in self._db._tables:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Table {stmt.table!r} already exists")
            tbl = Table(stmt.table, col_defs)
            self._db._tables[stmt.table] = tbl

        txn.undo_log.append(UndoCreateTable(stmt.table))
        col_specs = [
            [c.name, c.col_type, c.primary_key, c.not_null, c.default, c.has_default]
            for c in col_defs
        ]
        txn.wal_ops.append(["CTBL", stmt.table, col_specs])
        return QueryResult()

    def _exec_create_index(self, stmt: CreateIndexStmt, txn: Transaction) -> QueryResult:
        tbl = self._db._get_table(stmt.table)
        with tbl.meta_lock:
            if stmt.index_name in tbl.indexes_by_name:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Index {stmt.index_name!r} already exists")
            tbl.create_index(stmt.index_name, stmt.column, unique=stmt.unique)

        txn.undo_log.append(UndoCreateIndex(tbl, stmt.index_name))
        txn.wal_ops.append(["CIDX", stmt.index_name, stmt.table, stmt.column, stmt.unique])
        return QueryResult()

    # ------------------------------------------------------------------
    # PK Uniqueness Check Helper
    # ------------------------------------------------------------------

    def _check_pk_unique(
        self,
        table: Table,
        pk_val: Any,
        txn: Transaction,
        exclude_row_id: int | None = None,
    ) -> None:
        if table.pk_index is None or table.pk_idx is None:
            return
        pk_idx = table.pk_idx
        txn_mgr = self._db._txn_manager

        with table.meta_lock:
            cands = table.pk_index.lookup(pk_val)
            slots = [table.rows[rid] for rid in cands if rid in table.rows and rid != exclude_row_id]

        for slot in slots:
            # Check visible version first (standard duplicate PK error)
            vis = txn_mgr.get_visible_version(slot, txn)
            if vis is not None and vis.values[pk_idx] == pk_val:
                raise DatabaseError(
                    f"PRIMARY KEY constraint failed: duplicate value {pk_val!r} in {table.name}.{table.pk_col}"
                )
            # Check concurrently committed live version (First-Committer-Wins on PK insert)
            with table.meta_lock:
                latest = slot.versions[-1] if slot.versions else None
            if latest is not None and latest.values[pk_idx] == pk_val:
                if latest.xmax == txn.txn_id:
                    continue
                tx_min = txn_mgr.get_txn(latest.xmin)
                if (
                    tx_min is not None
                    and tx_min.status == "COMMITTED"
                    and tx_min.commit_ts is not None
                    and tx_min.commit_ts > txn.snapshot_ts
                ):
                    is_deleted = False
                    if latest.xmax is not None:
                        tx_max = txn_mgr.get_txn(latest.xmax)
                        if tx_max is not None and tx_max.status == "COMMITTED":
                            is_deleted = True
                    if not is_deleted:
                        raise SerializationError(
                            f"Concurrent PRIMARY KEY conflict for {pk_val!r} in {table.name}.{table.pk_col}"
                        )

    # ------------------------------------------------------------------
    # INSERT Execution
    # ------------------------------------------------------------------

    def _exec_insert(self, stmt: InsertStmt, txn: Transaction) -> QueryResult:
        table = self._db._get_table(stmt.table)
        num_cols = len(table.columns)

        if stmt.columns is not None:
            col_positions: list[int] = []
            seen: set[str] = set()
            for cname in stmt.columns:
                if cname not in table.col_index:
                    raise DatabaseError(f"Unknown column {cname!r} in table {table.name!r}")
                if cname in seen:
                    raise DatabaseError(f"Duplicate column {cname!r} in INSERT")
                seen.add(cname)
                col_positions.append(table.col_index[cname])
        else:
            col_positions = list(range(num_cols))

        inserted = 0
        for expr_row in stmt.rows:
            if len(expr_row) != len(col_positions):
                raise DatabaseError(
                    f"INSERT into {table.name!r}: expected {len(col_positions)} values, got {len(expr_row)}"
                )

            raw_row: list[Any] = [
                col.default if col.has_default else None for col in table.columns
            ]
            for pos, expr in zip(col_positions, expr_row):
                raw_row[pos] = eval_expr(expr, None)

            values = table.coerce_row(raw_row)

            # Lock & validate PRIMARY KEY uniqueness
            if table.pk_idx is not None:
                pk_val = values[table.pk_idx]
                self._acquire_lock(txn, ("pk", table.name, pk_val))
                self._check_pk_unique(table, pk_val, txn)

            row_id = table.alloc_row_id()
            self._acquire_lock(txn, ("row", table.name, row_id))

            ver = RowVersion(values, xmin=txn.txn_id, xmax=None)
            slot = RowSlot(row_id, ver)
            with table.meta_lock:
                table.rows[row_id] = slot
                table.index_version(row_id, values)

            txn.undo_log.append(UndoInsertVersion(table, slot, ver, created_slot=True))
            txn.wal_ops.append(["INS", table.name, row_id, list(values)])
            txn.add_write_record(table.name, row_id, None, values)
            inserted += 1

        return QueryResult(columns=[], rows=[], rowcount=inserted)

    # ------------------------------------------------------------------
    # UPDATE Execution
    # ------------------------------------------------------------------

    def _exec_update(self, stmt: UpdateStmt, txn: Transaction) -> QueryResult:
        table = self._db._get_table(stmt.table)
        alias = stmt.alias or table.name
        txn_mgr = self._db._txn_manager

        # Validate assignment columns up front
        assign_indices: list[tuple[int, Expr]] = []
        for cname, expr in stmt.assignments:
            idx = table.col_index.get(cname)
            if idx is None:
                raise DatabaseError(f"Unknown column {cname!r} in UPDATE {table.name!r}")
            assign_indices.append((idx, expr))

        # SSI predicate lock for WHERE scan
        txn.add_predicate_lock(table.name, alias, table.col_index, stmt.where)

        # Candidate selection via PK/secondary index if possible
        cands = _find_index_candidates(table, stmt.where, alias)
        slots = table.get_slots_by_ids(cands) if cands is not None else table.snapshot_slots()

        matched: list[tuple[RowSlot, RowVersion]] = []
        where_expr = stmt.where
        col_index = table.col_index
        tname = table.name

        for slot in slots:
            vis = txn_mgr.get_visible_version(slot, txn)
            if vis is None:
                continue
            if where_expr is not None:
                ctx = RowContext([(alias, tname, col_index, vis.values)])
                if eval_expr(where_expr, ctx) is not True:
                    continue
            matched.append((slot, vis))
            txn.add_read_row(tname, slot.row_id)

        updated = 0
        for slot, vis in matched:
            self._acquire_lock(txn, ("row", tname, slot.row_id))
            # First-Committer-Wins check
            txn_mgr.check_write_write_conflict(slot, vis, txn)

            ctx = RowContext([(alias, tname, col_index, vis.values)])
            new_vals_list = list(vis.values)
            for idx, expr in assign_indices:
                new_vals_list[idx] = eval_expr(expr, ctx)
            new_values = table.coerce_row(new_vals_list)

            # If PK changed, lock & check new PK uniqueness
            if table.pk_idx is not None:
                old_pk = vis.values[table.pk_idx]
                new_pk = new_values[table.pk_idx]
                if new_pk != old_pk:
                    self._acquire_lock(txn, ("pk", tname, new_pk))
                    self._check_pk_unique(table, new_pk, txn, exclude_row_id=slot.row_id)

            new_ver = RowVersion(new_values, xmin=txn.txn_id, xmax=None)
            with table.meta_lock:
                old_xmax = vis.xmax
                vis.xmax = txn.txn_id
                slot.versions.append(new_ver)
                table.index_version(slot.row_id, new_values)

            txn.undo_log.append(UndoSetXmax(table, vis, old_xmax))
            txn.undo_log.append(UndoInsertVersion(table, slot, new_ver, created_slot=False))
            txn.wal_ops.append(["UPD", tname, slot.row_id, list(new_values)])
            txn.add_write_record(tname, slot.row_id, vis.values, new_values)
            updated += 1

        return QueryResult(columns=[], rows=[], rowcount=updated)

    # ------------------------------------------------------------------
    # DELETE Execution
    # ------------------------------------------------------------------

    def _exec_delete(self, stmt: DeleteStmt, txn: Transaction) -> QueryResult:
        table = self._db._get_table(stmt.table)
        alias = stmt.alias or table.name
        txn_mgr = self._db._txn_manager

        txn.add_predicate_lock(table.name, alias, table.col_index, stmt.where)

        cands = _find_index_candidates(table, stmt.where, alias)
        slots = table.get_slots_by_ids(cands) if cands is not None else table.snapshot_slots()

        matched: list[tuple[RowSlot, RowVersion]] = []
        where_expr = stmt.where
        col_index = table.col_index
        tname = table.name

        for slot in slots:
            vis = txn_mgr.get_visible_version(slot, txn)
            if vis is None:
                continue
            if where_expr is not None:
                ctx = RowContext([(alias, tname, col_index, vis.values)])
                if eval_expr(where_expr, ctx) is not True:
                    continue
            matched.append((slot, vis))
            txn.add_read_row(tname, slot.row_id)

        deleted = 0
        for slot, vis in matched:
            self._acquire_lock(txn, ("row", tname, slot.row_id))
            if table.pk_idx is not None:
                self._acquire_lock(txn, ("pk", tname, vis.values[table.pk_idx]))
            txn_mgr.check_write_write_conflict(slot, vis, txn)

            with table.meta_lock:
                old_xmax = vis.xmax
                vis.xmax = txn.txn_id

            txn.undo_log.append(UndoSetXmax(table, vis, old_xmax))
            txn.wal_ops.append(["DEL", tname, slot.row_id])
            txn.add_write_record(tname, slot.row_id, vis.values, None)
            deleted += 1

        return QueryResult(columns=[], rows=[], rowcount=deleted)

    # ------------------------------------------------------------------
    # SELECT Execution
    # ------------------------------------------------------------------

    def _exec_select(self, stmt: SelectStmt, txn: Transaction) -> QueryResult:
        txn_mgr = self._db._txn_manager

        # 1. FROM + JOINs + WHERE
        if stmt.from_table is None:
            # Table-less SELECT (e.g. SELECT 1 + 1, SELECT NULL AND FALSE)
            if stmt.where is not None and eval_expr(stmt.where, None) is not True:
                row_ctxs: list[RowContext] = []
            else:
                row_ctxs = [RowContext([])]
            table_schemas: list[tuple[str, str, Table]] = []
        elif not stmt.joins:
            # Fast single-table path with PK/Secondary Index acceleration!
            table = self._db._get_table(stmt.from_table.table)
            alias = stmt.from_table.alias or table.name
            table_schemas = [(alias, table.name, table)]

            is_ser = txn.isolation_level == "SERIALIZABLE"
            if is_ser:
                txn.add_predicate_lock(table.name, alias, table.col_index, stmt.where)

            cands = _find_index_candidates(table, stmt.where, alias)
            slots = table.get_slots_by_ids(cands) if cands is not None else table.snapshot_slots()

            where_expr = stmt.where
            col_index = table.col_index
            tname = table.name
            for_update = stmt.for_update

            # Ultra-fast direct path for simple single-table equality SELECTs without
            # GROUP BY / HAVING / ORDER BY / DISTINCT / FOR UPDATE / aggregates
            if (
                not for_update
                and not stmt.group_by
                and stmt.having is None
                and not stmt.order_by
                and not stmt.distinct
                and type(where_expr) is BinaryOpExpr
                and where_expr.op == "="
            ):
                eq_col = _matching_col_ref(where_expr.left, tname, alias)
                eq_const: Expr | None = where_expr.right if eq_col is not None else None
                if eq_col is None:
                    eq_col = _matching_col_ref(where_expr.right, tname, alias)
                    eq_const = where_expr.left if eq_col is not None else None
                if (
                    eq_col is not None
                    and eq_col in col_index
                    and eq_const is not None
                    and _is_constant_expr(eq_const)
                ):
                    target_val = eval_expr(eq_const, None)
                    # Check if all SELECT items are simple column refs or *
                    fast_cols: list[tuple[int, str]] | None = []
                    for item in stmt.items:
                        if isinstance(item.expr, StarExpr):
                            st = item.expr.table
                            if st is None or st == alias or st == tname:
                                for ci, cn in enumerate(table.col_names):
                                    fast_cols.append((ci, cn))
                            else:
                                fast_cols = None
                                break
                        elif type(item.expr) is ColumnRef and (
                            item.expr.table is None
                            or item.expr.table == alias
                            or item.expr.table == tname
                        ):
                            ci = col_index.get(item.expr.column)
                            if ci is None:
                                fast_cols = None
                                break
                            lbl = item.alias if item.alias is not None else item.expr.column
                            fast_cols.append((ci, lbl))
                        else:
                            fast_cols = None
                            break

                    if fast_cols is not None:
                        out_columns = [lbl for _, lbl in fast_cols]
                        if target_val is None:
                            return QueryResult(columns=out_columns, rows=[], rowcount=0)
                        eq_cidx = col_index[eq_col]
                        proj_idxs = tuple(ci for ci, _ in fast_cols)
                        t_is_bool = type(target_val) is bool
                        get_vis = txn_mgr.get_visible_version
                        out_rows: list[tuple[Any, ...]] = []
                        for slot in slots:
                            vis = get_vis(slot, txn)
                            if vis is None:
                                continue
                            rv = vis.values[eq_cidx]
                            if rv is None:
                                continue
                            if (type(rv) is bool) != t_is_bool:
                                continue
                            if rv != target_val:
                                continue
                            if is_ser:
                                txn.add_read_row(tname, slot.row_id)
                            vals = vis.values
                            out_rows.append(tuple(vals[i] for i in proj_idxs))
                        if stmt.offset is not None:
                            out_rows = out_rows[stmt.offset :]
                        if stmt.limit is not None:
                            out_rows = out_rows[: stmt.limit]
                        return QueryResult(
                            columns=out_columns, rows=out_rows, rowcount=len(out_rows)
                        )

            row_ctxs = []
            for slot in slots:
                vis = txn_mgr.get_visible_version(slot, txn)
                if vis is None:
                    continue
                ctx = RowContext([(alias, tname, col_index, vis.values)])
                if where_expr is not None and eval_expr(where_expr, ctx) is not True:
                    continue
                if for_update:
                    self._acquire_lock(txn, ("row", tname, slot.row_id))
                    txn_mgr.check_write_write_conflict(slot, vis, txn)
                if is_ser:
                    txn.add_read_row(tname, slot.row_id)
                row_ctxs.append(ctx)
        else:
            # Multi-table JOIN path (INNER, LEFT, CROSS)
            row_ctxs, table_schemas = self._exec_from_joins(stmt, txn)

        # 2. Expand SELECT items (handling * and table.*)
        expanded_items: list[tuple[Expr, str]] = []
        for item in stmt.items:
            if isinstance(item.expr, StarExpr):
                target_tbl = item.expr.table
                matched_any = False
                for alias, orig_name, tbl in table_schemas:
                    if target_tbl is None or target_tbl == alias or target_tbl == orig_name:
                        matched_any = True
                        for cname in tbl.col_names:
                            expanded_items.append((ColumnRef(cname, alias), cname))
                if not matched_any:
                    if target_tbl is None:
                        raise DatabaseError("SELECT * requires a FROM clause")
                    raise DatabaseError(f"Unknown table or alias {target_tbl!r} in {target_tbl}.*")
            else:
                label = item.alias if item.alias is not None else expr_label(item.expr, item.raw_label)
                expanded_items.append((item.expr, label))

        out_columns = [label for _, label in expanded_items]

        # 3. Check if aggregation / GROUP BY applies
        has_agg = (
            bool(stmt.group_by)
            or any(contains_aggregate(e) for e, _ in expanded_items)
            or (stmt.having is not None and contains_aggregate(stmt.having))
            or any(contains_aggregate(o.expr) for o in stmt.order_by)
        )

        # Each projected record is (row_tuple, order_key_or_none)
        projected: list[tuple[tuple[Any, ...], tuple[Any, ...] | None]] = []

        if has_agg:
            if stmt.group_by:
                # Resolve any SELECT alias references or positional ints in GROUP BY
                select_alias_exprs = {
                    item.alias: item.expr for item in stmt.items if item.alias is not None
                }
                resolved_gb: list[Expr] = []
                for gexpr in stmt.group_by:
                    if isinstance(gexpr, LiteralExpr) and type(gexpr.value) is int:
                        pos = gexpr.value
                        if 1 <= pos <= len(expanded_items):
                            resolved_gb.append(expanded_items[pos - 1][0])
                        else:
                            raise DatabaseError(f"GROUP BY position {pos} out of range")
                    elif (
                        isinstance(gexpr, ColumnRef)
                        and gexpr.table is None
                        and gexpr.column in select_alias_exprs
                    ):
                        # Only substitute if not a direct table column
                        is_tbl_col = any(
                            gexpr.column in tbl.col_index for _, _, tbl in table_schemas
                        )
                        resolved_gb.append(
                            gexpr if is_tbl_col else select_alias_exprs[gexpr.column]
                        )
                    else:
                        resolved_gb.append(gexpr)

                groups: dict[tuple[Any, ...], list[RowContext]] = {}
                for rctx in row_ctxs:
                    gkey = tuple(
                        ("__b__", gv) if type(gv) is bool else gv
                        for gv in (eval_expr(gexpr, rctx) for gexpr in resolved_gb)
                    )
                    grp = groups.get(gkey)
                    if grp is None:
                        groups[gkey] = [rctx]
                    else:
                        grp.append(rctx)
                group_list: list[list[RowContext]] = list(groups.values())
            else:
                # Aggregate without GROUP BY always produces 1 group (even when 0 input rows!)
                group_list = [row_ctxs]

            for grp in group_list:
                rep_ctx = grp[0] if grp else RowContext([])
                vals: list[Any] = []
                alias_map: dict[str, Any] = {}
                for expr, label in expanded_items:
                    v = eval_expr(expr, rep_ctx, grp)
                    vals.append(v)
                    alias_map[label] = v

                having_ctx = RowContext(
                    rep_ctx.tables, extra_aliases=alias_map, prefer_aliases=True
                )
                if stmt.having is not None:
                    if eval_expr(stmt.having, having_ctx, grp) is not True:
                        continue

                sort_key = (
                    self._compute_sort_key(stmt, vals, having_ctx, grp)
                    if stmt.order_by
                    else None
                )
                projected.append((tuple(vals), sort_key))
        else:
            need_alias_ctx = stmt.having is not None or bool(stmt.order_by)
            # Ultra-fast direct column projection path for simple single-table SELECTs
            fast_col_indices: list[int] | None = None
            if not need_alias_ctx and len(table_schemas) == 1:
                only_alias, only_tname, only_tbl = table_schemas[0]
                cidxs: list[int] = []
                all_simple = True
                for expr, _ in expanded_items:
                    if type(expr) is ColumnRef and (
                        expr.table is None
                        or expr.table == only_alias
                        or expr.table == only_tname
                    ):
                        ci = only_tbl.col_index.get(expr.column)
                        if ci is None:
                            all_simple = False
                            break
                        cidxs.append(ci)
                    else:
                        all_simple = False
                        break
                if all_simple:
                    fast_col_indices = cidxs

            if fast_col_indices is not None:
                for rctx in row_ctxs:
                    row_vals = rctx.tables[0][3]
                    projected.append((tuple(row_vals[i] for i in fast_col_indices), None))
            elif not need_alias_ctx:
                for rctx in row_ctxs:
                    projected.append(
                        (tuple(eval_expr(expr, rctx) for expr, _ in expanded_items), None)
                    )
            else:
                for rctx in row_ctxs:
                    vals = []
                    alias_map = {}
                    for expr, label in expanded_items:
                        v = eval_expr(expr, rctx)
                        vals.append(v)
                        alias_map[label] = v

                    aux_ctx = RowContext(
                        rctx.tables, extra_aliases=alias_map, prefer_aliases=True
                    )
                    if stmt.having is not None:
                        if eval_expr(stmt.having, aux_ctx) is not True:
                            continue

                    sort_key = (
                        self._compute_sort_key(stmt, vals, aux_ctx, None)
                        if stmt.order_by
                        else None
                    )
                    projected.append((tuple(vals), sort_key))

        # 4. ORDER BY
        if stmt.order_by:
            projected.sort(key=lambda pair: pair[1])  # type: ignore[arg-type,return-value]

        # 5. DISTINCT (after sorting so ORDER BY keys remain respected)
        if stmt.distinct:
            seen_rows: set[tuple[Any, ...]] = set()
            deduped: list[tuple[Any, ...]] = []
            for row_t, _ in projected:
                # Distinguish bool vs int in DISTINCT deduplication
                dkey = tuple(("__b__", x) if type(x) is bool else x for x in row_t)
                if dkey not in seen_rows:
                    seen_rows.add(dkey)
                    deduped.append(row_t)
            out_rows = deduped
        else:
            out_rows = [row_t for row_t, _ in projected]

        # 6. OFFSET & LIMIT
        if stmt.offset is not None:
            out_rows = out_rows[stmt.offset :]
        if stmt.limit is not None:
            out_rows = out_rows[: stmt.limit]

        return QueryResult(columns=out_columns, rows=out_rows, rowcount=len(out_rows))

    def _compute_sort_key(
        self,
        stmt: SelectStmt,
        projected_vals: list[Any],
        ctx: RowContext,
        group_rows: list[RowContext] | None,
    ) -> tuple[Any, ...]:
        parts: list[Any] = []
        for ob in stmt.order_by:
            # Support 1-based positional ORDER BY (e.g. ORDER BY 1 DESC)
            if isinstance(ob.expr, LiteralExpr) and type(ob.expr.value) is int:
                pos = ob.expr.value
                if 1 <= pos <= len(projected_vals):
                    val = projected_vals[pos - 1]
                else:
                    raise DatabaseError(f"ORDER BY position {pos} out of range")
            else:
                val = eval_expr(ob.expr, ctx, group_rows)
            parts.append(make_sort_key_part(val, ob.desc, ob.nulls_first))
        return tuple(parts)

    def _exec_from_joins(
        self, stmt: SelectStmt, txn: Transaction
    ) -> tuple[list[RowContext], list[tuple[str, str, Table]]]:
        assert stmt.from_table is not None
        txn_mgr = self._db._txn_manager
        is_ser = txn.isolation_level == "SERIALIZABLE"

        base_table = self._db._get_table(stmt.from_table.table)
        base_alias = stmt.from_table.alias or base_table.name
        table_schemas: list[tuple[str, str, Table]] = [(base_alias, base_table.name, base_table)]

        if is_ser:
            pred = extract_table_predicate(
                stmt.where, base_alias, base_table.name, base_table.col_name_set
            )
            txn.add_predicate_lock(base_table.name, base_alias, base_table.col_index, pred)

        # Each combined row holds:
        # (list of (alias, orig_name, col_index, vals_tuple), list of (table_name, slot, vis))
        combined: list[
            tuple[
                list[tuple[str, str, dict[str, int], tuple[Any, ...]]],
                list[tuple[str, RowSlot, RowVersion]],
            ]
        ] = []

        for slot in base_table.snapshot_slots():
            vis = txn_mgr.get_visible_version(slot, txn)
            if vis is None:
                continue
            combined.append(
                (
                    [(base_alias, base_table.name, base_table.col_index, vis.values)],
                    [(base_table.name, slot, vis)],
                )
            )
            if is_ser:
                txn.add_read_row(base_table.name, slot.row_id)

        seen_aliases: set[str] = {base_alias, base_table.name}
        seen_cols: set[str] = set(base_table.col_name_set)

        for jclause in stmt.joins:
            rtbl = self._db._get_table(jclause.table.table)
            ralias = jclause.table.alias or rtbl.name
            table_schemas.append((ralias, rtbl.name, rtbl))

            if is_ser:
                rpred = extract_table_predicate(
                    stmt.where, ralias, rtbl.name, rtbl.col_name_set
                )
                txn.add_predicate_lock(rtbl.name, ralias, rtbl.col_index, rpred)

            right_rows: list[tuple[RowSlot, RowVersion]] = []
            for rslot in rtbl.snapshot_slots():
                rvis = txn_mgr.get_visible_version(rslot, txn)
                if rvis is None:
                    continue
                right_rows.append((rslot, rvis))
                if is_ser:
                    txn.add_read_row(rtbl.name, rslot.row_id)

            null_right_tuple = tuple(None for _ in rtbl.columns)
            next_combined: list[
                tuple[
                    list[tuple[str, str, dict[str, int], tuple[Any, ...]]],
                    list[tuple[str, RowSlot, RowVersion]],
                ]
            ] = []

            equi = (
                _extract_equijoin_pair(
                    jclause.on_expr,
                    seen_aliases,
                    seen_cols,
                    ralias,
                    rtbl.name,
                    rtbl.col_name_set,
                )
                if jclause.join_type in ("INNER", "LEFT")
                else None
            )

            if equi is not None:
                left_key_expr, right_key_expr = equi
                # Build hash table on right rows
                hash_map: dict[Any, list[tuple[RowSlot, RowVersion]]] = {}
                for rslot, rvis in right_rows:
                    rctx = RowContext([(ralias, rtbl.name, rtbl.col_index, rvis.values)])
                    k = eval_expr(right_key_expr, rctx)
                    if k is None:
                        continue
                    hkey = ("__b__", k) if type(k) is bool else k
                    bucket = hash_map.get(hkey)
                    if bucket is None:
                        hash_map[hkey] = [(rslot, rvis)]
                    else:
                        bucket.append((rslot, rvis))

                for l_tables, l_locks in combined:
                    lctx = RowContext(l_tables)
                    lk = eval_expr(left_key_expr, lctx)
                    matches: list[tuple[RowSlot, RowVersion]] = []
                    if lk is not None:
                        hkey = ("__b__", lk) if type(lk) is bool else lk
                        matches = hash_map.get(hkey, [])
                    if matches:
                        for rslot, rvis in matches:
                            next_combined.append(
                                (
                                    l_tables + [(ralias, rtbl.name, rtbl.col_index, rvis.values)],
                                    l_locks + [(rtbl.name, rslot, rvis)],
                                )
                            )
                    elif jclause.join_type == "LEFT":
                        next_combined.append(
                            (
                                l_tables + [(ralias, rtbl.name, rtbl.col_index, null_right_tuple)],
                                l_locks,
                            )
                        )
            else:
                # General nested-loop join for arbitrary ON predicates or CROSS JOIN
                for l_tables, l_locks in combined:
                    matched_any = False
                    for rslot, rvis in right_rows:
                        cand_tables = l_tables + [(ralias, rtbl.name, rtbl.col_index, rvis.values)]
                        if jclause.on_expr is None or eval_expr(jclause.on_expr, RowContext(cand_tables)) is True:
                            matched_any = True
                            next_combined.append(
                                (cand_tables, l_locks + [(rtbl.name, rslot, rvis)])
                            )
                    if not matched_any and jclause.join_type == "LEFT":
                        next_combined.append(
                            (
                                l_tables + [(ralias, rtbl.name, rtbl.col_index, null_right_tuple)],
                                l_locks,
                            )
                        )

            combined = next_combined
            seen_aliases.add(ralias)
            seen_aliases.add(rtbl.name)
            seen_cols.update(rtbl.col_name_set)

        # Apply post-JOIN WHERE and FOR UPDATE row locks
        out_ctxs: list[RowContext] = []
        where_expr = stmt.where
        for tables_list, lock_targets in combined:
            ctx = RowContext(tables_list)
            if where_expr is not None and eval_expr(where_expr, ctx) is not True:
                continue
            if stmt.for_update:
                for tname, slot, vis in lock_targets:
                    self._acquire_lock(txn, ("row", tname, slot.row_id))
                    txn_mgr.check_write_write_conflict(slot, vis, txn)
            out_ctxs.append(ctx)

        return out_ctxs, table_schemas
