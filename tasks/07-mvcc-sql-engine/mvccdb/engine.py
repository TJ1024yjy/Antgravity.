from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Any

from mvccdb.ast_nodes import (
    BeginStmt,
    Between,
    BinaryOp,
    ColumnRef,
    CommitStmt,
    CompiledCol,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    Expr,
    FuncCall,
    InList,
    InsertStmt,
    IsTest,
    Literal,
    ReleaseSavepointStmt,
    RollbackStmt,
    RollbackToStmt,
    SavepointStmt,
    SelectStmt,
    Star,
    Stmt,
    TableRef,
    UpdateStmt,
)
from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB
from mvccdb.expr import (
    AGG_FUNCS,
    combine_conjuncts,
    compile_single_table_expr,
    eval_aggregate,
    eval_compiled,
    eval_expr,
    expr_display_name,
    has_aggregate,
    make_order_tuple,
    split_conjuncts,
    sql_key,
)
from mvccdb.lock_manager import LockManager
from mvccdb.parser import parse_sql
from mvccdb.storage import ColumnSpec, RowSlot, Table, Version, coerce_value
from mvccdb.tx import Savepoint, Transaction, UndoEntry
from mvccdb.wal import WAL

_MAX_AUTOCOMMIT_RETRIES = 16


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


class _ColumnLayout:
    """Maps qualified and unqualified column references to positions in a joined row tuple."""

    __slots__ = ("entries", "qualified", "unqualified", "table_slices")

    def __init__(self) -> None:
        self.entries: list[tuple[str, str]] = []  # (alias, col_name)
        self.qualified: dict[tuple[str, str], int] = {}
        self.unqualified: dict[str, int] = {}  # -1 marks ambiguous column
        self.table_slices: dict[str, tuple[int, int]] = {}

    def add_table(self, alias: str, table: Table) -> tuple[int, int]:
        start = len(self.entries)
        for col_name in table.col_names:
            idx = len(self.entries)
            self.entries.append((alias, col_name))
            self.qualified[(alias, col_name)] = idx
            if col_name in self.unqualified:
                self.unqualified[col_name] = -1
            else:
                self.unqualified[col_name] = idx
        end = len(self.entries)
        self.table_slices[alias] = (start, end)
        return start, end

    def resolve_index(self, ref: ColumnRef) -> int:
        if ref.table is not None:
            idx = self.qualified.get((ref.table, ref.name))
            if idx is None:
                raise DatabaseError(f"Unknown column '{ref.table}.{ref.name}'")
            return idx
        idx = self.unqualified.get(ref.name)
        if idx is None:
            raise DatabaseError(f"Unknown column '{ref.name}'")
        if idx == -1:
            raise DatabaseError(f"Ambiguous column reference '{ref.name}'")
        return idx

    def resolve_value(self, ref: ColumnRef, row: tuple) -> Any:
        return row[self.resolve_index(ref)]


class Database:
    """MVCC Transactional SQL Database Engine with SSI & Deadlock Detection."""

    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._closed = False
        self._catalog_lock = threading.RLock()
        self._ts_lock = threading.Lock()
        self._commit_lock = threading.Lock()
        self._ssi_lock = threading.Lock()
        self._lock_mgr = LockManager()

        self._tables: dict[str, Table] = {}
        self._indexes: dict[str, tuple[Table, str]] = {}
        self._next_table_id = 1
        self._next_tx_id = 1
        self._next_ts = 0
        self._active_txs: dict[int, Transaction] = {}

        # SSI state (active SERIALIZABLE txs, tracked writers, unpruned committed txs)
        self._ssi_txs: dict[int, Transaction] = {}
        self._active_ssi_count = 0

        self._wal: WAL | None = None
        if wal_path is not None:
            self._wal = WAL(wal_path)
            committed_ops, max_tx_id = self._wal.recover()
            if max_tx_id >= self._next_tx_id:
                self._next_tx_id = max_tx_id + 1
            self._replay_wal(committed_ops)

    def connect(self) -> "Connection":
        if self._closed:
            raise DatabaseError("Database is closed")
        return Connection(self)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._lock_mgr.close()
        if self._wal is not None:
            self._wal.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ------------------------------------------------------------------
    # WAL Recovery
    # ------------------------------------------------------------------

    def _replay_wal(self, ops: list[dict[str, Any]]) -> None:
        for rec in ops:
            rtype = rec["t"]
            if rtype == "CT":
                tname = rec["name"]
                if tname in self._tables:
                    continue
                cols = [
                    ColumnSpec(
                        name=c[0],
                        col_type=c[1],
                        not_null=c[2],
                        primary_key=c[3],
                        unique=c[4],
                        has_default=c[5],
                        default=c[6],
                    )
                    for c in rec["cols"]
                ]
                tbl = Table(
                    table_id=self._next_table_id,
                    name=tname,
                    columns=cols,
                    pk_cols=list(rec["pk"]),
                    unique_cols=list(rec["uniq"]),
                )
                self._next_table_id += 1
                self._tables[tname] = tbl
            elif rtype == "CI":
                tname = rec["table"]
                idx_name = rec["name"]
                tbl = self._tables.get(tname)
                if tbl is None or idx_name in tbl.indexes:
                    continue
                tbl.add_index(idx_name, rec["col"], unique=rec.get("unique", False), rebuild=False)
                self._indexes[idx_name] = (tbl, tname)
            elif rtype in ("INS", "UPD"):
                tbl = self._tables.get(rec["table"])
                if tbl is None:
                    continue
                data = tuple(rec["row"])
                pk_key = tbl.extract_pk_key(data)
                rid = rec["rid"]
                slot = tbl.ensure_slot_at_rid(rid, pk_key=pk_key)
                slot.head = Version(rid=rid, data=data, tx_id=0, tx=None, commit_ts=0, prev=None)
            elif rtype == "DEL":
                tbl = self._tables.get(rec["table"])
                if tbl is None:
                    continue
                rid = rec["rid"]
                if 0 <= rid < len(tbl.rows):
                    slot = tbl.rows[rid]
                    if slot is not None:
                        slot.head = Version(rid=rid, data=None, tx_id=0, tx=None, commit_ts=0, prev=None)

        for tbl in self._tables.values():
            tbl.rebuild_all_indexes()

    def _serialize_undo_for_wal(self, undo_log: list[UndoEntry]) -> list[dict[str, Any]]:
        ops: list[dict[str, Any]] = []
        for entry in undo_log:
            k = entry.kind
            if k == "create_table":
                tbl = entry.table
                assert tbl is not None
                ops.append({
                    "t": "CT",
                    "name": tbl.name,
                    "cols": [
                        [c.name, c.col_type, c.not_null, c.primary_key, c.unique, c.has_default, c.default]
                        for c in tbl.columns
                    ],
                    "pk": tbl.pk_cols,
                    "uniq": [tbl.columns[i].name for i in tbl.unique_indices],
                })
            elif k == "create_index":
                tbl = entry.table
                assert tbl is not None
                idx = tbl.indexes.get(entry.meta)
                if idx is not None:
                    ops.append({
                        "t": "CI",
                        "name": idx.name,
                        "table": tbl.name,
                        "col": idx.col_name,
                        "unique": idx.unique,
                    })
            elif k == "ins":
                tbl = entry.table
                assert tbl is not None and entry.new_data is not None
                ops.append({
                    "t": "INS",
                    "table": tbl.name,
                    "rid": entry.rid,
                    "row": list(entry.new_data),
                })
            elif k == "upd":
                tbl = entry.table
                assert tbl is not None and entry.new_data is not None
                ops.append({
                    "t": "UPD",
                    "table": tbl.name,
                    "rid": entry.rid,
                    "row": list(entry.new_data),
                })
            elif k == "del":
                tbl = entry.table
                assert tbl is not None
                ops.append({
                    "t": "DEL",
                    "table": tbl.name,
                    "rid": entry.rid,
                })
        return ops

    # ------------------------------------------------------------------
    # Transaction Lifecycle
    # ------------------------------------------------------------------

    def _begin_tx(self, isolation_level: str = "SNAPSHOT", explicit: bool = False) -> Transaction:
        with self._ts_lock:
            tx_id = self._next_tx_id
            self._next_tx_id += 1
            begin_ts = self._next_ts
            tx = Transaction(
                tx_id=tx_id,
                begin_ts=begin_ts,
                isolation_level=isolation_level,
                explicit=explicit,
            )
            self._active_txs[tx_id] = tx
        if isolation_level == "SERIALIZABLE":
            with self._ssi_lock:
                self._active_ssi_count += 1
                self._ssi_txs[tx_id] = tx
        else:
            with self._ssi_lock:
                if self._active_ssi_count > 0:
                    tx.ssi_tracked = True
                    self._ssi_txs[tx_id] = tx
        return tx

    def _undo_entry(self, entry: UndoEntry) -> None:
        k = entry.kind
        if k == "create_table":
            with self._catalog_lock:
                self._tables.pop(entry.meta, None)
        elif k == "create_index":
            tbl = entry.table
            if tbl is not None:
                with self._catalog_lock:
                    with tbl._rows_lock:
                        tbl.remove_index(entry.meta)
                    self._indexes.pop(entry.meta, None)
        elif k in ("ins", "upd", "del"):
            tbl = entry.table
            slot = entry.slot
            if tbl is not None and slot is not None:
                with tbl._rows_lock:
                    slot.head = entry.prev_version
                    if entry.new_data is not None:
                        tbl.index_remove_row(entry.rid, entry.new_data)

    def _undo_to(self, tx: Transaction, target_len: int) -> None:
        while len(tx.undo_log) > target_len:
            entry = tx.undo_log.pop()
            self._undo_entry(entry)

    def _abort_tx(self, tx: Transaction) -> None:
        if tx.commit_ts == -1:
            return
        # Undo all writes while STILL holding exclusive row locks so no waiter sees partial undo
        self._undo_to(tx, 0)
        tx.savepoints.clear()
        tx.commit_ts = -1

        with self._ts_lock:
            self._active_txs.pop(tx.tx_id, None)
            min_active_ts = min((t.begin_ts for t in self._active_txs.values()), default=self._next_ts)

        with self._ssi_lock:
            if tx.isolation_level == "SERIALIZABLE":
                self._active_ssi_count = max(0, self._active_ssi_count - 1)
            self._remove_ssi_tx_locked(tx)
            self._prune_ssi_locked(min_active_ts)

        # Release locks last so woken waiters observe clean rolled-back state
        self._lock_mgr.release_all(tx.tx_id)

    def _commit_tx(self, tx: Transaction) -> None:
        with self._commit_lock:
            # 1. Serializable Snapshot Isolation validation
            if tx.isolation_level == "SERIALIZABLE":
                with self._ssi_lock:
                    conflict_msg = self._check_ssi_commit_locked(tx)
                if conflict_msg is not None:
                    self._abort_tx(tx)
                    raise SerializationError(conflict_msg)

            # 2. Durable WAL write + fsync before publishing commit_ts
            if self._wal is not None and tx.undo_log:
                wal_ops = self._serialize_undo_for_wal(tx.undo_log)
                if wal_ops:
                    self._wal.append_commit(tx.tx_id, wal_ops)

            # 3. Atomically assign and publish commit timestamp
            with self._ts_lock:
                c_ts = self._next_ts + 1
                self._next_ts = c_ts
                tx.commit_ts = c_ts
                self._active_txs.pop(tx.tx_id, None)
                min_active_ts = min((t.begin_ts for t in self._active_txs.values()), default=c_ts)

            # 4. Update SSI tracking & prune old committed SSI metadata
            with self._ssi_lock:
                if tx.isolation_level == "SERIALIZABLE":
                    self._active_ssi_count = max(0, self._active_ssi_count - 1)
                self._prune_ssi_locked(min_active_ts)

        # 5. Release row locks AFTER commit_ts is visible so waiters detect First-Committer-Wins
        self._lock_mgr.release_all(tx.tx_id)

    # ------------------------------------------------------------------
    # SSI (Serializable Snapshot Isolation) Conflict Graph Management
    # ------------------------------------------------------------------

    @staticmethod
    def _pred_matches(pred: Expr | None, row: tuple | None) -> bool:
        if row is None:
            return False
        if pred is None:
            return True
        return eval_compiled(pred, row) is True

    @staticmethod
    def _txs_concurrent(t1: Transaction, t2: Transaction) -> bool:
        if t1.tx_id == t2.tx_id:
            return False
        if t1.commit_ts == -1 or t2.commit_ts == -1:
            return False
        if t1.commit_ts is not None and t1.commit_ts > 0 and t1.commit_ts <= t2.begin_ts:
            return False
        if t2.commit_ts is not None and t2.commit_ts > 0 and t2.commit_ts <= t1.begin_ts:
            return False
        return True

    def _ensure_ssi_tracked(self, tx: Transaction) -> None:
        if tx.ssi_tracked:
            return
        with self._ssi_lock:
            if self._active_ssi_count > 0:
                tx.ssi_tracked = True
                self._ssi_txs[tx.tx_id] = tx

    def _ssi_record_siread(self, tx: Transaction, table_id: int, pred: Expr | None) -> None:
        if tx.isolation_level != "SERIALIZABLE":
            return
        with self._ssi_lock:
            tx.siread_predicates.append((table_id, pred))
            for other in self._ssi_txs.values():
                if not self._txs_concurrent(tx, other):
                    continue
                if not other.ssi_writes:
                    continue
                for w_tid, old_row, new_row in other.ssi_writes:
                    if w_tid != table_id:
                        continue
                    if self._pred_matches(pred, old_row) or self._pred_matches(pred, new_row):
                        # tx --rw--> other
                        tx.out_conflict.add(other.tx_id)
                        other.in_conflict.add(tx.tx_id)
                        break

    def _ssi_record_write(
        self,
        tx: Transaction,
        table_id: int,
        old_row: tuple | None,
        new_row: tuple | None,
    ) -> None:
        with self._ssi_lock:
            if not tx.ssi_tracked:
                if self._active_ssi_count == 0:
                    return
                tx.ssi_tracked = True
                self._ssi_txs[tx.tx_id] = tx
            tx.ssi_writes.append((table_id, old_row, new_row))
            for other in self._ssi_txs.values():
                if other.isolation_level != "SERIALIZABLE":
                    continue
                if not self._txs_concurrent(other, tx):
                    continue
                if not other.siread_predicates:
                    continue
                for r_tid, pred in other.siread_predicates:
                    if r_tid != table_id:
                        continue
                    if self._pred_matches(pred, old_row) or self._pred_matches(pred, new_row):
                        # other --rw--> tx
                        other.out_conflict.add(tx.tx_id)
                        tx.in_conflict.add(other.tx_id)
                        break

    def _check_ssi_commit_locked(self, tx: Transaction) -> str | None:
        """Cahill et al. dangerous-structure check (T1 --rw--> T2 --rw--> T3).

        Checks all 3 positions tx can occupy in a dangerous structure so every
        commit order (including 2-tx write skew and 3-tx read-only anomaly)
        aborts at least one transaction with SerializationError.
        """
        ssi = self._ssi_txs
        # Filter non-aborted neighbors
        active_or_committed_in = []
        committed_in = []
        for in_id in tx.in_conflict:
            other = ssi.get(in_id)
            if other is None or other.commit_ts == -1:
                continue
            active_or_committed_in.append(other)
            if other.commit_ts is not None and other.commit_ts > 0:
                committed_in.append(other)

        committed_out = []
        for out_id in tx.out_conflict:
            other = ssi.get(out_id)
            if other is None or other.commit_ts == -1:
                continue
            if other.commit_ts is not None and other.commit_ts > 0:
                committed_out.append(other)

        # Rule 1: tx is pivot (t_in --rw--> tx --rw--> t_out, with t_out committed)
        if (active_or_committed_in or tx.committed_in_rw) and (committed_out or tx.committed_out_rw):
            return f"Could not serialize access due to read/write dependencies (tx {tx.tx_id})"

        # Rule 2: t_out is committed pivot (tx --rw--> t_out --rw--> t_end, with t_end committed)
        for t_out in committed_out:
            if t_out.committed_out_rw:
                return f"Could not serialize access due to read/write dependencies (tx {tx.tx_id})"
            for end_id in t_out.out_conflict:
                t_end = ssi.get(end_id)
                if t_end is not None and t_end.commit_ts is not None and t_end.commit_ts > 0:
                    return f"Could not serialize access due to read/write dependencies (tx {tx.tx_id})"

        # Rule 3: t_in is committed pivot (t_start --rw--> t_in --rw--> tx, with t_start committed)
        for t_in in committed_in:
            if t_in.committed_in_rw:
                return f"Could not serialize access due to read/write dependencies (tx {tx.tx_id})"
            for start_id in t_in.in_conflict:
                t_start = ssi.get(start_id)
                if t_start is not None and t_start.commit_ts is not None and t_start.commit_ts > 0:
                    return f"Could not serialize access due to read/write dependencies (tx {tx.tx_id})"

        return None

    def _remove_ssi_tx_locked(self, tx: Transaction) -> None:
        tid = tx.tx_id
        self._ssi_txs.pop(tid, None)
        for in_id in tx.in_conflict:
            other = self._ssi_txs.get(in_id)
            if other is not None:
                other.out_conflict.discard(tid)
        for out_id in tx.out_conflict:
            other = self._ssi_txs.get(out_id)
            if other is not None:
                other.in_conflict.discard(tid)
        tx.in_conflict.clear()
        tx.out_conflict.clear()

    def _prune_ssi_locked(self, min_active_ts: int) -> None:
        if not self._ssi_txs:
            return
        to_remove = [
            tid
            for tid, t in self._ssi_txs.items()
            if t.commit_ts is not None and t.commit_ts > 0 and t.commit_ts <= min_active_ts
        ]
        for tid in to_remove:
            t = self._ssi_txs.pop(tid)
            # Preserve committed rw-antidependency summary flags on surviving concurrent txs
            # before dropping the pruned committed tx (Cahill et al. / PostgreSQL SSI rule).
            for in_id in t.in_conflict:
                other = self._ssi_txs.get(in_id)
                if other is not None:
                    other.committed_out_rw = True
                    other.out_conflict.discard(tid)
            for out_id in t.out_conflict:
                other = self._ssi_txs.get(out_id)
                if other is not None:
                    other.committed_in_rw = True
                    other.in_conflict.discard(tid)


class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._active_tx: Transaction | None = None
        self._just_aborted = False
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._active_tx is not None:
            tx = self._active_tx
            self._active_tx = None
            self._db._abort_tx(tx)

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def execute(self, sql: str) -> QueryResult:
        if self._closed:
            raise DatabaseError("Connection is closed")
        if self._db._closed:
            raise DatabaseError("Database is closed")

        stmt = parse_sql(sql)

        # Transaction control statements
        if isinstance(stmt, BeginStmt):
            self._just_aborted = False
            if self._active_tx is not None:
                raise DatabaseError("Transaction already active")
            self._active_tx = self._db._begin_tx(isolation_level=stmt.isolation_level, explicit=True)
            return QueryResult()

        if isinstance(stmt, CommitStmt):
            if self._active_tx is None:
                if self._just_aborted:
                    self._just_aborted = False
                    raise SerializationError("Transaction was already aborted")
                raise DatabaseError("No active transaction to commit")
            self._just_aborted = False
            tx = self._active_tx
            self._active_tx = None
            try:
                self._db._commit_tx(tx)
            except SerializationError:
                self._just_aborted = True
                raise
            return QueryResult()

        if isinstance(stmt, RollbackStmt):
            if self._active_tx is None:
                if self._just_aborted:
                    self._just_aborted = False
                    return QueryResult()
                raise DatabaseError("No active transaction to roll back")
            self._just_aborted = False
            tx = self._active_tx
            self._active_tx = None
            self._db._abort_tx(tx)
            return QueryResult()

        if isinstance(stmt, SavepointStmt):
            self._just_aborted = False
            if self._active_tx is None:
                raise DatabaseError("SAVEPOINT requires an active transaction")
            tx = self._active_tx
            tx.savepoints.append(Savepoint(name=stmt.name, undo_len=len(tx.undo_log)))
            return QueryResult()

        if isinstance(stmt, RollbackToStmt):
            self._just_aborted = False
            if self._active_tx is None:
                raise DatabaseError("ROLLBACK TO SAVEPOINT requires an active transaction")
            tx = self._active_tx
            sp_idx = self._find_savepoint(tx, stmt.name)
            if sp_idx is None:
                raise DatabaseError(f"Unknown savepoint '{stmt.name}'")
            sp = tx.savepoints[sp_idx]
            self._db._undo_to(tx, sp.undo_len)
            # Keep the target savepoint itself, discard inner savepoints
            del tx.savepoints[sp_idx + 1:]
            return QueryResult()

        if isinstance(stmt, ReleaseSavepointStmt):
            self._just_aborted = False
            if self._active_tx is None:
                raise DatabaseError("RELEASE SAVEPOINT requires an active transaction")
            tx = self._active_tx
            sp_idx = self._find_savepoint(tx, stmt.name)
            if sp_idx is None:
                raise DatabaseError(f"Unknown savepoint '{stmt.name}'")
            del tx.savepoints[sp_idx:]
            return QueryResult()

        # Regular DDL/DML statement
        self._just_aborted = False
        if self._active_tx is not None:
            tx = self._active_tx
            stmt_undo_len = len(tx.undo_log)
            try:
                return self._exec_stmt(tx, stmt)
            except SerializationError:
                # Both SerializationError and DeadlockError abort the entire transaction
                self._active_tx = None
                self._just_aborted = True
                self._db._abort_tx(tx)
                raise
            except DatabaseError:
                # Statement-level atomicity: undo partial statement changes, keep explicit tx alive
                self._db._undo_to(tx, stmt_undo_len)
                raise

        # Autocommit mode: retry transient write-write SerializationError (never DeadlockError)
        for attempt in range(_MAX_AUTOCOMMIT_RETRIES):
            tx = self._db._begin_tx(isolation_level="SNAPSHOT", explicit=False)
            try:
                res = self._exec_stmt(tx, stmt)
                self._db._commit_tx(tx)
                return res
            except DeadlockError:
                self._db._abort_tx(tx)
                raise
            except SerializationError:
                self._db._abort_tx(tx)
                if attempt + 1 == _MAX_AUTOCOMMIT_RETRIES:
                    raise
            except Exception:
                self._db._abort_tx(tx)
                raise
        raise SerializationError("Autocommit retry limit exceeded")

    @staticmethod
    def _find_savepoint(tx: Transaction, name: str) -> int | None:
        for i in range(len(tx.savepoints) - 1, -1, -1):
            if tx.savepoints[i].name == name:
                return i
        return None

    # ------------------------------------------------------------------
    # Statement Dispatch
    # ------------------------------------------------------------------

    def _exec_stmt(self, tx: Transaction, stmt: Stmt) -> QueryResult:
        if isinstance(stmt, CreateTableStmt):
            return self._exec_create_table(tx, stmt)
        if isinstance(stmt, CreateIndexStmt):
            return self._exec_create_index(tx, stmt)
        if isinstance(stmt, InsertStmt):
            return self._exec_insert(tx, stmt)
        if isinstance(stmt, SelectStmt):
            return self._exec_select(tx, stmt)
        if isinstance(stmt, UpdateStmt):
            return self._exec_update(tx, stmt)
        if isinstance(stmt, DeleteStmt):
            return self._exec_delete(tx, stmt)
        raise SyntaxErrorDB(f"Unsupported statement: {stmt!r}")

    def _get_table(self, name: str) -> Table:
        with self._db._catalog_lock:
            tbl = self._db._tables.get(name)
        if tbl is None:
            raise DatabaseError(f"Unknown table '{name}'")
        return tbl

    # ------------------------------------------------------------------
    # DDL Execution
    # ------------------------------------------------------------------

    def _exec_create_table(self, tx: Transaction, stmt: CreateTableStmt) -> QueryResult:
        with self._db._catalog_lock:
            if stmt.name in self._db._tables:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Table '{stmt.name}' already exists")

            seen_cols: set[str] = set()
            col_defs_map = {}
            for cd in stmt.columns:
                if cd.name in seen_cols:
                    raise DatabaseError(f"Duplicate column '{cd.name}' in table '{stmt.name}'")
                seen_cols.add(cd.name)
                col_defs_map[cd.name] = cd

            pk_cols: list[str] = []
            for pc in stmt.pk_cols:
                if pc not in seen_cols:
                    raise DatabaseError(f"PRIMARY KEY column '{pc}' not found in table '{stmt.name}'")
                if pc not in pk_cols:
                    pk_cols.append(pc)

            unique_cols: list[str] = []
            for cd in stmt.columns:
                if cd.unique and cd.name not in unique_cols and (len(pk_cols) != 1 or pk_cols[0] != cd.name):
                    unique_cols.append(cd.name)
            for uc in stmt.unique_cols:
                if uc not in seen_cols:
                    raise DatabaseError(f"UNIQUE column '{uc}' not found in table '{stmt.name}'")
                if uc not in unique_cols:
                    unique_cols.append(uc)

            col_specs: list[ColumnSpec] = []
            pk_set = set(pk_cols)
            for cd in stmt.columns:
                default_val = None
                spec = ColumnSpec(
                    name=cd.name,
                    col_type=cd.col_type,
                    not_null=cd.not_null or (cd.name in pk_set),
                    primary_key=cd.name in pk_set,
                    unique=cd.unique,
                    has_default=cd.has_default,
                    default=cd.default,
                )
                if cd.has_default:
                    default_val = coerce_value(cd.default, spec)
                    spec = ColumnSpec(
                        name=spec.name,
                        col_type=spec.col_type,
                        not_null=spec.not_null,
                        primary_key=spec.primary_key,
                        unique=spec.unique,
                        has_default=True,
                        default=default_val,
                    )
                col_specs.append(spec)

            tbl = Table(
                table_id=self._db._next_table_id,
                name=stmt.name,
                columns=col_specs,
                pk_cols=pk_cols,
                unique_cols=unique_cols,
            )
            self._db._next_table_id += 1
            self._db._tables[stmt.name] = tbl
            tx.undo_log.append(UndoEntry(kind="create_table", table=tbl, meta=stmt.name))
        return QueryResult()

    def _exec_create_index(self, tx: Transaction, stmt: CreateIndexStmt) -> QueryResult:
        with self._db._catalog_lock:
            if stmt.name in self._db._indexes:
                if stmt.if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Index '{stmt.name}' already exists")
            tbl = self._db._tables.get(stmt.table)
            if tbl is None:
                raise DatabaseError(f"Unknown table '{stmt.table}'")
            col_idx = tbl.col_map.get(stmt.column)
            if col_idx is None:
                raise DatabaseError(f"Unknown column '{stmt.column}' on table '{tbl.name}'")

            if stmt.unique:
                # Verify existing visible rows have no duplicate non-NULL values
                with tbl._rows_lock:
                    seen = set()
                    for slot in tbl.rows:
                        if slot is None:
                            continue
                        v = tbl.visible_version(slot, tx.tx_id, tx.begin_ts)
                        if v is not None and v.data is not None:
                            val = v.data[col_idx]
                            if val is not None:
                                k = sql_key(val)
                                if k in seen:
                                    raise DatabaseError(
                                        f"Cannot create UNIQUE index '{stmt.name}': duplicate value {val!r}"
                                    )
                                seen.add(k)

            with tbl._rows_lock:
                # Hold _rows_lock while rebuilding & registering so concurrent writes cannot double-count or miss
                tbl.add_index(stmt.name, stmt.column, unique=stmt.unique, rebuild=False)
                idx = tbl.indexes[stmt.name]
                for rid, slot in enumerate(tbl.rows):
                    if slot is None:
                        continue
                    v = slot.head
                    while v is not None:
                        vtx = v.tx
                        if v.data is not None and (vtx is None or vtx.commit_ts != -1):
                            idx.add(v.data[col_idx], rid)
                        v = v.prev
            self._db._indexes[stmt.name] = (tbl, tbl.name)
            tx.undo_log.append(UndoEntry(kind="create_index", table=tbl, meta=stmt.name))
        return QueryResult()

    # ------------------------------------------------------------------
    # Index-assisted Candidate Lookup Planner
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_literal_eq(expr: Expr, tbl: Table) -> tuple[int, Any] | None:
        if not isinstance(expr, BinaryOp) or expr.op != "=":
            return None
        l, r = expr.left, expr.right
        if isinstance(l, ColumnRef) and isinstance(r, Literal):
            col_idx = tbl.col_map.get(l.name)
            return (col_idx, r.value) if col_idx is not None else None
        if isinstance(l, Literal) and isinstance(r, ColumnRef):
            col_idx = tbl.col_map.get(r.name)
            return (col_idx, l.value) if col_idx is not None else None
        return None

    @staticmethod
    def _type_compatible_for_eq(col_type: str, lit_val: Any) -> bool:
        if lit_val is None:
            return False
        if col_type in ("INT", "FLOAT"):
            return isinstance(lit_val, (int, float)) and not isinstance(lit_val, bool)
        if col_type == "TEXT":
            return isinstance(lit_val, str)
        if col_type == "BOOL":
            return isinstance(lit_val, bool)
        return True

    def _plan_candidates(self, tbl: Table, where: Expr | None, alias: str) -> list[RowSlot] | None:
        """Return candidate RowSlots using PK map or SecondaryIndex if possible, else None for full scan."""
        if where is None:
            return None
        conjuncts = split_conjuncts(where)

        # 1. Exact single-column PK equality lookup
        if len(tbl.pk_indices) == 1:
            pk_idx = tbl.pk_indices[0]
            pk_col = tbl.columns[pk_idx]
            for c in conjuncts:
                eq = self._extract_literal_eq(c, tbl)
                if eq is not None and eq[0] == pk_idx:
                    val = eq[1]
                    if not self._type_compatible_for_eq(pk_col.col_type, val):
                        return []
                    slot = tbl.get_pk_slot(val)
                    return [slot] if slot is not None else []

        # 2. Secondary index equality / IS NULL / IN / range lookup
        if not tbl.col_indexes:
            return None

        # Check equality first (O(1))
        for c in conjuncts:
            eq = self._extract_literal_eq(c, tbl)
            if eq is not None:
                col_idx, val = eq
                idx = tbl.col_indexes.get(col_idx)
                if idx is not None:
                    if not self._type_compatible_for_eq(tbl.columns[col_idx].col_type, val):
                        return []
                    rids = idx.lookup_eq(val)
                    rows_ref = tbl.rows
                    return [rows_ref[r] for r in rids if r < len(rows_ref) and rows_ref[r] is not None]

        # Check IS NULL
        for c in conjuncts:
            if isinstance(c, IsTest) and c.test in ("NULL", "UNKNOWN") and not c.negated and isinstance(c.operand, ColumnRef):
                col_idx = tbl.col_map.get(c.operand.name)
                if col_idx is not None and col_idx in tbl.col_indexes:
                    rids = tbl.col_indexes[col_idx].lookup_null()
                    rows_ref = tbl.rows
                    return [rows_ref[r] for r in rids if r < len(rows_ref) and rows_ref[r] is not None]

        # Check IN (lit1, lit2, ...)
        for c in conjuncts:
            if isinstance(c, InList) and not c.negated and isinstance(c.operand, ColumnRef):
                col_idx = tbl.col_map.get(c.operand.name)
                if col_idx is not None and col_idx in tbl.col_indexes:
                    if all(isinstance(it, Literal) for it in c.items):
                        col_type = tbl.columns[col_idx].col_type
                        vals = [it.value for it in c.items if self._type_compatible_for_eq(col_type, it.value)]
                        rids = tbl.col_indexes[col_idx].lookup_in(vals)
                        rows_ref = tbl.rows
                        return [rows_ref[r] for r in rids if r < len(rows_ref) and rows_ref[r] is not None]

        # Check B+Tree range predicates (<, <=, >, >=, BETWEEN)
        bounds: dict[int, list] = {}  # col_idx -> [has_low, low, low_inc, has_high, high, high_inc]
        for c in conjuncts:
            if isinstance(c, Between) and not c.negated and isinstance(c.operand, ColumnRef):
                if isinstance(c.low, Literal) and isinstance(c.high, Literal):
                    col_idx = tbl.col_map.get(c.operand.name)
                    if col_idx is not None and col_idx in tbl.col_indexes:
                        col_type = tbl.columns[col_idx].col_type
                        if c.low.value is None or c.high.value is None:
                            return []
                        if not (self._type_compatible_for_eq(col_type, c.low.value) and self._type_compatible_for_eq(col_type, c.high.value)):
                            return None
                        b = bounds.setdefault(col_idx, [False, None, True, False, None, True])
                        if not b[0] or c.low.value > b[1] or (c.low.value == b[1] and not b[2]):
                            b[0], b[1], b[2] = True, c.low.value, True
                        if not b[3] or c.high.value < b[4] or (c.high.value == b[4] and not b[5]):
                            b[3], b[4], b[5] = True, c.high.value, True
            elif isinstance(c, BinaryOp) and c.op in ("<", "<=", ">", ">="):
                col_idx = None
                lit_val = None
                op = c.op
                if isinstance(c.left, ColumnRef) and isinstance(c.right, Literal):
                    col_idx = tbl.col_map.get(c.left.name)
                    lit_val = c.right.value
                elif isinstance(c.left, Literal) and isinstance(c.right, ColumnRef):
                    col_idx = tbl.col_map.get(c.right.name)
                    lit_val = c.left.value
                    op = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}[op]
                if col_idx is not None and col_idx in tbl.col_indexes:
                    if lit_val is None:
                        return []
                    if not self._type_compatible_for_eq(tbl.columns[col_idx].col_type, lit_val):
                        return None
                    b = bounds.setdefault(col_idx, [False, None, True, False, None, True])
                    if op in (">", ">="):
                        inc = op == ">="
                        if not b[0] or lit_val > b[1] or (lit_val == b[1] and not inc):
                            b[0], b[1], b[2] = True, lit_val, inc
                    else:
                        inc = op == "<="
                        if not b[3] or lit_val < b[4] or (lit_val == b[4] and not inc):
                            b[3], b[4], b[5] = True, lit_val, inc

        if bounds:
            col_idx, (has_low, low, low_inc, has_high, high, high_inc) = next(iter(bounds.items()))
            if has_low and has_high and (low > high or (low == high and not (low_inc and high_inc))):
                return []
            rids = tbl.col_indexes[col_idx].lookup_range(
                low=low,
                low_inclusive=low_inc,
                high=high,
                high_inclusive=high_inc,
                has_low=has_low,
                has_high=has_high,
            )
            rows_ref = tbl.rows
            return [rows_ref[r] for r in rids if r < len(rows_ref) and rows_ref[r] is not None]

        return None

    # ------------------------------------------------------------------
    # Unique constraint helper
    # ------------------------------------------------------------------

    def _check_and_lock_unique(
        self,
        tx: Transaction,
        tbl: Table,
        data: tuple,
        exclude_rid: int = -1,
    ) -> None:
        if not tbl.unique_indices:
            return
        for col_idx in tbl.unique_indices:
            val = data[col_idx]
            if val is None:
                continue
            self._db._lock_mgr.acquire(tbl.unique_lock_key(col_idx, val), tx.tx_id)
            idx = tbl.col_indexes.get(col_idx)
            if idx is not None:
                rids = idx.lookup_eq(val)
                rows_ref = tbl.rows
                for r in rids:
                    if r == exclude_rid or r >= len(rows_ref):
                        continue
                    slot = rows_ref[r]
                    if slot is None:
                        continue
                    if tbl.has_write_conflict(slot, tx.tx_id, tx.begin_ts):
                        vv = slot.head
                        while vv is not None:
                            if vv.data is not None and vv.data[col_idx] == val and vv.tx is not None and vv.tx.commit_ts is not None and vv.tx.commit_ts > tx.begin_ts:
                                raise SerializationError(
                                    f"Concurrent UNIQUE conflict on '{tbl.columns[col_idx].name}' = {val!r}"
                                )
                            vv = vv.prev
                    v = tbl.visible_version(slot, tx.tx_id, tx.begin_ts)
                    if v is not None and v.data is not None and v.data[col_idx] == val:
                        raise DatabaseError(
                            f"UNIQUE constraint violated for column '{tbl.columns[col_idx].name}': {val!r}"
                        )
            else:
                rows_ref = tbl.rows
                for r in range(len(rows_ref)):
                    if r == exclude_rid:
                        continue
                    slot = rows_ref[r]
                    if slot is None:
                        continue
                    v = tbl.visible_version(slot, tx.tx_id, tx.begin_ts)
                    if v is not None and v.data is not None and v.data[col_idx] == val:
                        raise DatabaseError(
                            f"UNIQUE constraint violated for column '{tbl.columns[col_idx].name}': {val!r}"
                        )

    # ------------------------------------------------------------------
    # INSERT Execution
    # ------------------------------------------------------------------

    def _exec_insert(self, tx: Transaction, stmt: InsertStmt) -> QueryResult:
        tbl = self._get_table(stmt.table)
        ncols = len(tbl.columns)

        if stmt.columns is not None:
            target_indices: list[int] = []
            seen: set[int] = set()
            for cname in stmt.columns:
                cidx = tbl.col_map.get(cname)
                if cidx is None:
                    raise DatabaseError(f"Unknown column '{cname}' in table '{tbl.name}'")
                if cidx in seen:
                    raise DatabaseError(f"Duplicate column '{cname}' in INSERT")
                seen.add(cidx)
                target_indices.append(cidx)
        else:
            target_indices = list(range(ncols))

        inserted = 0
        for val_exprs in stmt.values_list:
            if len(val_exprs) != len(target_indices):
                raise DatabaseError(
                    f"INSERT column count ({len(target_indices)}) does not match values count ({len(val_exprs)})"
                )
            row_vals: list[Any] = [c.default if c.has_default else None for c in tbl.columns]
            for cidx, expr in zip(target_indices, val_exprs):
                row_vals[cidx] = eval_expr(expr, lambda ref: (_ for _ in ()).throw(
                    DatabaseError(f"Column reference not allowed in INSERT VALUES: {ref}")
                ))
            # Coerce types & enforce NOT NULL
            data = tuple(coerce_value(row_vals[i], tbl.columns[i]) for i in range(ncols))

            pk_key = tbl.extract_pk_key(data)
            if pk_key is not None:
                self._db._lock_mgr.acquire(tbl.pk_lock_key(pk_key), tx.tx_id)
                slot = tbl.get_or_create_pk_slot(pk_key)
                if tbl.has_write_conflict(slot, tx.tx_id, tx.begin_ts):
                    raise SerializationError(f"Concurrent primary key conflict on '{tbl.name}': {pk_key!r}")
                vis = tbl.visible_version(slot, tx.tx_id, tx.begin_ts)
                if vis is not None and vis.data is not None:
                    raise DatabaseError(f"Duplicate PRIMARY KEY on '{tbl.name}': {pk_key!r}")
            else:
                slot = tbl.allocate_slot(pk_key=None)
                self._db._lock_mgr.acquire(tbl.rid_lock_key(slot.rid), tx.tx_id)

            self._check_and_lock_unique(tx, tbl, data, exclude_rid=slot.rid)

            with tbl._rows_lock:
                prev_v = slot.head
                new_v = Version(rid=slot.rid, data=data, tx_id=tx.tx_id, tx=tx, commit_ts=0, prev=prev_v)
                slot.head = new_v
                tbl.index_add_row(slot.rid, data)

            tx.undo_log.append(UndoEntry(
                kind="ins",
                table=tbl,
                rid=slot.rid,
                slot=slot,
                prev_version=prev_v,
                old_data=None,
                new_data=data,
            ))
            if self._db._active_ssi_count > 0 or tx.ssi_tracked:
                self._db._ssi_record_write(tx, tbl.table_id, None, data)
            inserted += 1

        return QueryResult(rowcount=inserted)

    # ------------------------------------------------------------------
    # UPDATE Execution
    # ------------------------------------------------------------------

    def _exec_update(self, tx: Transaction, stmt: UpdateStmt) -> QueryResult:
        tbl = self._get_table(stmt.table.name)
        alias = stmt.table.alias or tbl.name
        allowed_tables = {alias}
        if stmt.table.alias is None:
            allowed_tables.add(tbl.name)

        assign_indices: list[tuple[int, Expr]] = []
        for col_name, expr in stmt.assignments:
            cidx = tbl.col_map.get(col_name)
            if cidx is None:
                raise DatabaseError(f"Unknown column '{col_name}' on table '{tbl.name}'")
            assign_indices.append((cidx, expr))

        # Validate WHERE references
        layout = _ColumnLayout()
        layout.add_table(alias, tbl)
        compiled_where: Expr | None = None
        if stmt.where is not None:
            compiled_where = compile_single_table_expr(stmt.where, tbl.col_map, allowed_tables)

        if tx.isolation_level == "SERIALIZABLE":
            self._db._ssi_record_siread(tx, tbl.table_id, compiled_where)

        candidates = self._plan_candidates(tbl, stmt.where, alias)
        if candidates is None:
            with tbl._rows_lock:
                candidates = [s for s in tbl.rows if s is not None]

        # Collect matching slots from snapshot
        matched: list[tuple[RowSlot, tuple]] = []
        tx_id = tx.tx_id
        begin_ts = tx.begin_ts
        where_expr = stmt.where
        for slot in candidates:
            vis = tbl.visible_version(slot, tx_id, begin_ts)
            if vis is None or vis.data is None:
                continue
            row = vis.data
            if where_expr is not None:
                if compiled_where is not None:
                    if eval_compiled(compiled_where, row) is not True:
                        continue
                else:
                    if eval_expr(where_expr, lambda ref, r=row: layout.resolve_value(ref, r)) is not True:
                        continue
            matched.append((slot, row))

        # Apply updates while acquiring row locks
        updated = 0
        has_pk = bool(tbl.pk_indices)
        for slot, old_row in matched:
            self._db._lock_mgr.acquire(tbl.row_lock_key(slot), tx_id)
            if tbl.has_write_conflict(slot, tx_id, begin_ts):
                raise SerializationError(
                    f"Write-write conflict (first-committer-wins) on table '{tbl.name}'"
                )
            # Re-read own visible version (in case lock wait happened before we modified it — unchanged if no conflict)
            vis = tbl.visible_version(slot, tx_id, begin_ts)
            if vis is None or vis.data is None:
                continue
            cur_row = vis.data

            new_vals = list(cur_row)
            for cidx, expr in assign_indices:
                val = eval_expr(expr, lambda ref, r=cur_row: layout.resolve_value(ref, r))
                new_vals[cidx] = coerce_value(val, tbl.columns[cidx])
            new_row = tuple(new_vals)

            old_pk = tbl.extract_pk_key(cur_row) if has_pk else None
            new_pk = tbl.extract_pk_key(new_row) if has_pk else None

            if has_pk and new_pk != old_pk:
                # PK changed: lock new PK slot, check conflict/duplicate, tombstone old slot, insert new slot
                self._db._lock_mgr.acquire(tbl.pk_lock_key(new_pk), tx_id)
                new_slot = tbl.get_or_create_pk_slot(new_pk)
                if tbl.has_write_conflict(new_slot, tx_id, begin_ts):
                    raise SerializationError(f"Concurrent primary key conflict on '{tbl.name}': {new_pk!r}")
                nvis = tbl.visible_version(new_slot, tx_id, begin_ts)
                if nvis is not None and nvis.data is not None:
                    raise DatabaseError(f"Duplicate PRIMARY KEY on '{tbl.name}': {new_pk!r}")
                self._check_and_lock_unique(tx, tbl, new_row, exclude_rid=slot.rid)

                with tbl._rows_lock:
                    prev_old = slot.head
                    slot.head = Version(rid=slot.rid, data=None, tx_id=tx_id, tx=tx, commit_ts=0, prev=prev_old)
                    prev_new = new_slot.head
                    new_slot.head = Version(rid=new_slot.rid, data=new_row, tx_id=tx_id, tx=tx, commit_ts=0, prev=prev_new)
                    tbl.index_add_row(new_slot.rid, new_row)

                tx.undo_log.append(UndoEntry(
                    kind="del", table=tbl, rid=slot.rid, slot=slot,
                    prev_version=prev_old, old_data=cur_row, new_data=None,
                ))
                tx.undo_log.append(UndoEntry(
                    kind="ins", table=tbl, rid=new_slot.rid, slot=new_slot,
                    prev_version=prev_new, old_data=None, new_data=new_row,
                ))
                if self._db._active_ssi_count > 0 or tx.ssi_tracked:
                    self._db._ssi_record_write(tx, tbl.table_id, cur_row, None)
                    self._db._ssi_record_write(tx, tbl.table_id, None, new_row)
            else:
                self._check_and_lock_unique(tx, tbl, new_row, exclude_rid=slot.rid)
                with tbl._rows_lock:
                    prev_v = slot.head
                    slot.head = Version(rid=slot.rid, data=new_row, tx_id=tx_id, tx=tx, commit_ts=0, prev=prev_v)
                    tbl.index_add_row(slot.rid, new_row)
                tx.undo_log.append(UndoEntry(
                    kind="upd", table=tbl, rid=slot.rid, slot=slot,
                    prev_version=prev_v, old_data=cur_row, new_data=new_row,
                ))
                if self._db._active_ssi_count > 0 or tx.ssi_tracked:
                    self._db._ssi_record_write(tx, tbl.table_id, cur_row, new_row)
            updated += 1

        return QueryResult(rowcount=updated)

    # ------------------------------------------------------------------
    # DELETE Execution
    # ------------------------------------------------------------------

    def _exec_delete(self, tx: Transaction, stmt: DeleteStmt) -> QueryResult:
        tbl = self._get_table(stmt.table.name)
        alias = stmt.table.alias or tbl.name
        allowed_tables = {alias}
        if stmt.table.alias is None:
            allowed_tables.add(tbl.name)

        layout = _ColumnLayout()
        layout.add_table(alias, tbl)
        compiled_where: Expr | None = None
        if stmt.where is not None:
            compiled_where = compile_single_table_expr(stmt.where, tbl.col_map, allowed_tables)

        if tx.isolation_level == "SERIALIZABLE":
            self._db._ssi_record_siread(tx, tbl.table_id, compiled_where)

        candidates = self._plan_candidates(tbl, stmt.where, alias)
        if candidates is None:
            with tbl._rows_lock:
                candidates = [s for s in tbl.rows if s is not None]

        matched: list[RowSlot] = []
        tx_id = tx.tx_id
        begin_ts = tx.begin_ts
        where_expr = stmt.where
        for slot in candidates:
            vis = tbl.visible_version(slot, tx_id, begin_ts)
            if vis is None or vis.data is None:
                continue
            row = vis.data
            if where_expr is not None:
                if compiled_where is not None:
                    if eval_compiled(compiled_where, row) is not True:
                        continue
                else:
                    if eval_expr(where_expr, lambda ref, r=row: layout.resolve_value(ref, r)) is not True:
                        continue
            matched.append(slot)

        deleted = 0
        for slot in matched:
            self._db._lock_mgr.acquire(tbl.row_lock_key(slot), tx_id)
            if tbl.has_write_conflict(slot, tx_id, begin_ts):
                raise SerializationError(
                    f"Write-write conflict (first-committer-wins) on table '{tbl.name}'"
                )
            vis = tbl.visible_version(slot, tx_id, begin_ts)
            if vis is None or vis.data is None:
                continue
            old_row = vis.data
            with tbl._rows_lock:
                prev_v = slot.head
                slot.head = Version(rid=slot.rid, data=None, tx_id=tx_id, tx=tx, commit_ts=0, prev=prev_v)
            tx.undo_log.append(UndoEntry(
                kind="del", table=tbl, rid=slot.rid, slot=slot,
                prev_version=prev_v, old_data=old_row, new_data=None,
            ))
            if self._db._active_ssi_count > 0 or tx.ssi_tracked:
                self._db._ssi_record_write(tx, tbl.table_id, old_row, None)
            deleted += 1

        return QueryResult(rowcount=deleted)

    # ------------------------------------------------------------------
    # SELECT Execution (Fast Index Path + Full SQL Pipeline)
    # ------------------------------------------------------------------

    def _try_fast_eq_select(self, tx: Transaction, stmt: SelectStmt) -> QueryResult | None:
        """Hot path for simple single-table `SELECT col1, col2 FROM tbl WHERE idx_col = lit`."""
        if (
            stmt.from_table is None
            or stmt.joins
            or stmt.group_by
            or stmt.having
            or stmt.order_by
            or stmt.distinct
            or stmt.for_update
            or stmt.limit is not None
            or stmt.offset is not None
            or stmt.where is None
        ):
            return None
        w = stmt.where
        if not isinstance(w, BinaryOp) or w.op != "=":
            return None

        tbl = self._get_table(stmt.from_table.name)
        alias = stmt.from_table.alias or tbl.name
        eq = self._extract_literal_eq(w, tbl)
        if eq is None:
            return None
        filter_idx, filter_val = eq
        # Ensure qualifier (if present) matches table alias
        col_ref = w.left if isinstance(w.left, ColumnRef) else w.right
        if isinstance(col_ref, ColumnRef) and col_ref.table is not None and col_ref.table != alias:
            return None

        # Must have PK or secondary index on filter_idx
        is_pk = len(tbl.pk_indices) == 1 and tbl.pk_indices[0] == filter_idx
        sec_idx = None if is_pk else tbl.col_indexes.get(filter_idx)
        if not is_pk and sec_idx is None:
            return None

        # Projection must be bare columns or *
        proj_indices: list[int] = []
        out_cols: list[str] = []
        for item in stmt.items:
            if isinstance(item.expr, Star):
                if item.expr.table is not None and item.expr.table != alias:
                    return None
                for i, cname in enumerate(tbl.col_names):
                    proj_indices.append(i)
                    out_cols.append(cname)
            elif isinstance(item.expr, ColumnRef):
                if item.expr.table is not None and item.expr.table != alias:
                    return None
                ci = tbl.col_map.get(item.expr.name)
                if ci is None:
                    return None
                proj_indices.append(ci)
                out_cols.append(item.alias or item.expr.name)
            else:
                return None

        if tx.isolation_level == "SERIALIZABLE":
            pred = BinaryOp("=", CompiledCol(filter_idx), Literal(filter_val))
            self._db._ssi_record_siread(tx, tbl.table_id, pred)

        if not self._type_compatible_for_eq(tbl.columns[filter_idx].col_type, filter_val):
            return QueryResult(columns=out_cols, rows=[], rowcount=0)

        tx_id = tx.tx_id
        begin_ts = tx.begin_ts
        out_rows: list[tuple] = []
        nproj = len(proj_indices)

        if is_pk:
            slot = tbl.get_pk_slot(filter_val)
            if slot is not None:
                v = tbl.visible_version(slot, tx_id, begin_ts)
                if v is not None and v.data is not None and v.data[filter_idx] == filter_val:
                    d = v.data
                    if nproj == 1:
                        out_rows.append((d[proj_indices[0]],))
                    elif nproj == 2:
                        out_rows.append((d[proj_indices[0]], d[proj_indices[1]]))
                    elif nproj == 3:
                        out_rows.append((d[proj_indices[0]], d[proj_indices[1]], d[proj_indices[2]]))
                    else:
                        out_rows.append(tuple(d[i] for i in proj_indices))
            return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

        assert sec_idx is not None
        rids = sec_idx.lookup_eq(filter_val)
        if not rids:
            return QueryResult(columns=out_cols, rows=[], rowcount=0)

        rows_ref = tbl.rows
        n_rows = len(rows_ref)
        if nproj == 1:
            p0 = proj_indices[0]
            for rid in rids:
                if rid >= n_rows:
                    continue
                slot = rows_ref[rid]
                if slot is None:
                    continue
                v = slot.head
                while v is not None:
                    if v.tx_id == tx_id:
                        break
                    vtx = v.tx
                    if vtx is None:
                        if v.commit_ts <= begin_ts:
                            break
                    else:
                        cts = vtx.commit_ts
                        if cts is not None and cts > 0 and cts <= begin_ts:
                            break
                    v = v.prev
                if v is not None and v.data is not None and v.data[filter_idx] == filter_val:
                    out_rows.append((v.data[p0],))
        elif nproj == 2:
            p0, p1 = proj_indices[0], proj_indices[1]
            for rid in rids:
                if rid >= n_rows:
                    continue
                slot = rows_ref[rid]
                if slot is None:
                    continue
                v = slot.head
                while v is not None:
                    if v.tx_id == tx_id:
                        break
                    vtx = v.tx
                    if vtx is None:
                        if v.commit_ts <= begin_ts:
                            break
                    else:
                        cts = vtx.commit_ts
                        if cts is not None and cts > 0 and cts <= begin_ts:
                            break
                    v = v.prev
                if v is not None and v.data is not None and v.data[filter_idx] == filter_val:
                    d = v.data
                    out_rows.append((d[p0], d[p1]))
        else:
            for rid in rids:
                if rid >= n_rows:
                    continue
                slot = rows_ref[rid]
                if slot is None:
                    continue
                v = slot.head
                while v is not None:
                    if v.tx_id == tx_id:
                        break
                    vtx = v.tx
                    if vtx is None:
                        if v.commit_ts <= begin_ts:
                            break
                    else:
                        cts = vtx.commit_ts
                        if cts is not None and cts > 0 and cts <= begin_ts:
                            break
                    v = v.prev
                if v is not None and v.data is not None and v.data[filter_idx] == filter_val:
                    d = v.data
                    out_rows.append(tuple(d[i] for i in proj_indices))

        return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

    def _scan_table(self, tx: Transaction, tbl: Table, where: Expr | None, alias: str) -> list[tuple[RowSlot, tuple]]:
        candidates = self._plan_candidates(tbl, where, alias)
        if candidates is None:
            with tbl._rows_lock:
                candidates = [s for s in tbl.rows if s is not None]
        tx_id = tx.tx_id
        begin_ts = tx.begin_ts
        out: list[tuple[RowSlot, tuple]] = []
        for slot in candidates:
            v = tbl.visible_version(slot, tx_id, begin_ts)
            if v is not None and v.data is not None:
                out.append((slot, v.data))
        return out

    def _record_join_siread(
        self,
        tx: Transaction,
        base_tables: list[tuple[str, Table, str]],  # (alias, table, join_type)
        where: Expr | None,
    ) -> None:
        if tx.isolation_level != "SERIALIZABLE":
            return
        conjuncts = split_conjuncts(where)
        for alias, tbl, join_type in base_tables:
            # For RIGHT/outer-nullable tables of LEFT JOIN, stay conservative (table-level predicate)
            # so anti-join `WHERE b.id IS NULL` never misses concurrent inserts into b.
            if join_type == "LEFT":
                self._db._ssi_record_siread(tx, tbl.table_id, None)
                continue
            table_conjuncts: list[Expr] = []
            allowed = {alias}
            for c in conjuncts:
                compiled = compile_single_table_expr(c, tbl.col_map, allowed)
                if compiled is not None:
                    # Ensure unqualified refs don't belong ambiguously to another table
                    table_conjuncts.append(compiled)
            pred = combine_conjuncts(table_conjuncts) if table_conjuncts else None
            # For single-table queries, always use full compiled WHERE (if compilable)
            if len(base_tables) == 1:
                pred = compile_single_table_expr(where, tbl.col_map, allowed) if where is not None else None
            self._db._ssi_record_siread(tx, tbl.table_id, pred)

    def _exec_select(self, tx: Transaction, stmt: SelectStmt) -> QueryResult:
        # Ultra-fast indexed equality lookup path
        fast = self._try_fast_eq_select(tx, stmt)
        if fast is not None:
            return fast

        # SELECT without FROM (e.g. SELECT NULL AND FALSE, SELECT 1 + 2)
        if stmt.from_table is None:
            return self._exec_select_no_from(stmt)

        layout = _ColumnLayout()
        base_tbl = self._get_table(stmt.from_table.name)
        base_alias = stmt.from_table.alias or base_tbl.name
        layout.add_table(base_alias, base_tbl)

        base_tables_meta: list[tuple[str, Table, str]] = [(base_alias, base_tbl, "BASE")]
        seen_aliases = {base_alias}

        # SSI predicate tracking
        if not stmt.joins:
            if tx.isolation_level == "SERIALIZABLE":
                pred = (
                    compile_single_table_expr(stmt.where, base_tbl.col_map, {base_alias})
                    if stmt.where is not None
                    else None
                )
                self._db._ssi_record_siread(tx, base_tbl.table_id, pred)
            scanned = self._scan_table(tx, base_tbl, stmt.where, base_alias)
            # Each entry: (row_tuple, list_of_(table, slot))
            combined: list[tuple[tuple, list[tuple[Table, RowSlot]]]] = [
                (data, [(base_tbl, slot)]) for slot, data in scanned
            ]
        else:
            # Scan base table (push single-table conjuncts safely? Just full scan on base for join simplicity & safety)
            left_scanned = self._scan_table(tx, base_tbl, None, base_alias)
            combined = [(data, [(base_tbl, slot)]) for slot, data in left_scanned]

            for join in stmt.joins:
                rtbl = self._get_table(join.table.name)
                ralias = join.table.alias or rtbl.name
                if ralias in seen_aliases:
                    raise DatabaseError(f"Duplicate table alias '{ralias}' in FROM/JOIN")
                seen_aliases.add(ralias)
                r_start, _ = layout.add_table(ralias, rtbl)
                base_tables_meta.append((ralias, rtbl, join.join_type))
                r_scanned = self._scan_table(tx, rtbl, None, ralias)
                null_pad = (None,) * len(rtbl.col_names)

                next_combined: list[tuple[tuple, list[tuple[Table, RowSlot]]]] = []
                if join.join_type == "CROSS":
                    for lrow, lslots in combined:
                        for rslot, rdata in r_scanned:
                            next_combined.append((lrow + rdata, lslots + [(rtbl, rslot)]))
                else:
                    on_expr = join.on
                    assert on_expr is not None
                    # Optional hash-join acceleration for equality conjunct `l.col = r.col`
                    eq_pair = self._extract_join_eq(on_expr, layout, r_start, ralias, rtbl)
                    if eq_pair is not None:
                        l_idx, r_idx, rest_on = eq_pair
                        hash_r: dict[Any, list[tuple[RowSlot, tuple]]] = {}
                        for rslot, rdata in r_scanned:
                            kv = rdata[r_idx]
                            if kv is not None:
                                hash_r.setdefault(sql_key(kv), []).append((rslot, rdata))
                        for lrow, lslots in combined:
                            lv = lrow[l_idx]
                            matched_any = False
                            if lv is not None:
                                bucket = hash_r.get(sql_key(lv))
                                if bucket:
                                    for rslot, rdata in bucket:
                                        merged = lrow + rdata
                                        if rest_on is None or eval_expr(
                                            rest_on, lambda ref, r=merged: layout.resolve_value(ref, r)
                                        ) is True:
                                            next_combined.append((merged, lslots + [(rtbl, rslot)]))
                                            matched_any = True
                            if join.join_type == "LEFT" and not matched_any:
                                next_combined.append((lrow + null_pad, lslots))
                    else:
                        for lrow, lslots in combined:
                            matched_any = False
                            for rslot, rdata in r_scanned:
                                merged = lrow + rdata
                                if eval_expr(on_expr, lambda ref, r=merged: layout.resolve_value(ref, r)) is True:
                                    next_combined.append((merged, lslots + [(rtbl, rslot)]))
                                    matched_any = True
                            if join.join_type == "LEFT" and not matched_any:
                                next_combined.append((lrow + null_pad, lslots))
                combined = next_combined

            if tx.isolation_level == "SERIALIZABLE":
                self._record_join_siread(tx, base_tables_meta, stmt.where)

        # WHERE filter (strict 3VL: only True passes)
        if stmt.where is not None:
            where_expr = stmt.where
            if not stmt.joins:
                cwhere = compile_single_table_expr(where_expr, base_tbl.col_map, {base_alias})
            else:
                cwhere = None
            if cwhere is not None:
                filtered = [pair for pair in combined if eval_compiled(cwhere, pair[0]) is True]
            else:
                filtered = [
                    pair for pair in combined
                    if eval_expr(where_expr, lambda ref, r=pair[0]: layout.resolve_value(ref, r)) is True
                ]
        else:
            filtered = combined

        # Expand SELECT * / tbl.* items into concrete expressions + column names
        expanded_items: list[tuple[Expr, str, str | None]] = []  # (expr, col_name, explicit_alias)
        for item in stmt.items:
            if isinstance(item.expr, Star):
                if item.expr.table is not None:
                    rng = layout.table_slices.get(item.expr.table)
                    if rng is None:
                        raise DatabaseError(f"Unknown table '{item.expr.table}' in SELECT *")
                    for idx in range(rng[0], rng[1]):
                        talias, cname = layout.entries[idx]
                        expanded_items.append((ColumnRef(name=cname, table=talias), cname, None))
                else:
                    for talias, cname in layout.entries:
                        expanded_items.append((ColumnRef(name=cname, table=talias), cname, None))
            else:
                out_name = item.alias if item.alias is not None else expr_display_name(item.expr)
                expanded_items.append((item.expr, out_name, item.alias))

        out_cols = [name for _, name, _ in expanded_items]
        select_alias_expr: dict[str, Expr] = {
            alias: expr for expr, _, alias in expanded_items if alias is not None
        }
        select_alias_idx: dict[str, int] = {
            alias: i for i, (_, _, alias) in enumerate(expanded_items) if alias is not None
        }

        is_grouped = (
            bool(stmt.group_by)
            or stmt.having is not None
            or any(has_aggregate(e) for e, _, _ in expanded_items)
        )

        # Build groups or flat rows
        # Each result entry before slicing: (out_tuple, order_key_tuple, slots_list)
        if is_grouped:
            if stmt.group_by:
                groups: dict[tuple, list[tuple[tuple, list[tuple[Table, RowSlot]]]]] = {}
                gb_exprs = [
                    select_alias_expr.get(e.name, e) if isinstance(e, ColumnRef) and e.table is None and e.name in select_alias_expr and e.name not in layout.unqualified
                    else e
                    for e in stmt.group_by
                ]
                for pair in filtered:
                    row = pair[0]
                    gk = tuple(
                        sql_key(eval_expr(ge, lambda ref, r=row: layout.resolve_value(ref, r)))
                        for ge in gb_exprs
                    )
                    groups.setdefault(gk, []).append(pair)
                group_list = list(groups.values())
            else:
                # Implicit single group (even when filtered is empty!)
                group_list = [filtered]

            materialized: list[tuple[tuple, list[tuple[Table, RowSlot]], list[tuple]]] = []
            for grp in group_list:
                grp_rows = [p[0] for p in grp]
                grp_slots: list[tuple[Table, RowSlot]] = []
                for p in grp:
                    grp_slots.extend(p[1])

                def make_grp_resolver(g_rows=grp_rows):
                    def resolve(node):
                        if isinstance(node, FuncCall) and node.name in AGG_FUNCS:
                            return eval_aggregate(
                                node,
                                g_rows,
                                lambda rr: (lambda ref, r=rr: layout.resolve_value(ref, r)),
                            )
                        if isinstance(node, ColumnRef):
                            if not g_rows:
                                return None
                            return layout.resolve_value(node, g_rows[0])
                        raise DatabaseError(f"Unsupported node in group expression: {node!r}")
                    return resolve

                gresolver = make_grp_resolver()
                if stmt.having is not None:
                    # Allow HAVING to reference SELECT aliases if not directly a column
                    def having_resolver(node, gr=gresolver):
                        if isinstance(node, ColumnRef) and node.table is None and node.name in select_alias_expr and node.name not in layout.unqualified:
                            return eval_expr(select_alias_expr[node.name], gr)
                        return gr(node)
                    if eval_expr(stmt.having, having_resolver) is not True:
                        continue

                proj = tuple(eval_expr(e, gresolver) for e, _, _ in expanded_items)
                # Store raw order vals if ORDER BY present
                if stmt.order_by:
                    order_vals = []
                    for oi in stmt.order_by:
                        oe = oi.expr
                        if isinstance(oe, ColumnRef) and oe.table is None and oe.name in select_alias_idx:
                            order_vals.append(proj[select_alias_idx[oe.name]])
                        else:
                            order_vals.append(eval_expr(oe, gresolver))
                else:
                    order_vals = []
                materialized.append((proj, grp_slots, order_vals))
        else:
            materialized = []
            for row, slots in filtered:
                resolver = lambda ref, r=row: layout.resolve_value(ref, r)
                proj = tuple(eval_expr(e, resolver) for e, _, _ in expanded_items)
                if stmt.order_by:
                    order_vals = []
                    for oi in stmt.order_by:
                        oe = oi.expr
                        if isinstance(oe, ColumnRef) and oe.table is None and oe.name in select_alias_idx:
                            order_vals.append(proj[select_alias_idx[oe.name]])
                        else:
                            order_vals.append(eval_expr(oe, resolver))
                else:
                    order_vals = []
                materialized.append((proj, slots, order_vals))

        # DISTINCT (treats NULL == NULL)
        if stmt.distinct:
            seen_rows: set[tuple] = set()
            deduped = []
            for item in materialized:
                k = tuple(sql_key(v) for v in item[0])
                if k not in seen_rows:
                    seen_rows.add(k)
                    deduped.append(item)
            materialized = deduped

        # ORDER BY
        if stmt.order_by:
            specs = [(oi.desc, oi.nulls_first) for oi in stmt.order_by]
            materialized.sort(key=lambda it: make_order_tuple(it[2], specs))

        # OFFSET / LIMIT
        if stmt.offset is not None:
            if stmt.offset < 0:
                raise DatabaseError("OFFSET must be non-negative")
            materialized = materialized[stmt.offset:]
        if stmt.limit is not None:
            if stmt.limit < 0:
                raise DatabaseError("LIMIT must be non-negative")
            materialized = materialized[:stmt.limit]

        # FOR UPDATE: lock selected base-table rows & detect concurrent writes
        if stmt.for_update:
            locked_keys: set[tuple] = set()
            tx_id = tx.tx_id
            begin_ts = tx.begin_ts
            for _, slots, _ in materialized:
                for tbl, slot in slots:
                    lk = tbl.row_lock_key(slot)
                    if lk in locked_keys:
                        continue
                    locked_keys.add(lk)
                    self._db._lock_mgr.acquire(lk, tx_id)
                    if tbl.has_write_conflict(slot, tx_id, begin_ts):
                        raise SerializationError(
                            f"Concurrent update conflict during SELECT FOR UPDATE on table '{tbl.name}'"
                        )

        rows = [it[0] for it in materialized]
        return QueryResult(columns=out_cols, rows=rows, rowcount=len(rows))

    def _exec_select_no_from(self, stmt: SelectStmt) -> QueryResult:
        def no_col_resolver(ref):
            raise DatabaseError(f"Unknown column '{ref}' (no FROM clause)")

        out_cols = [item.alias or expr_display_name(item.expr) for item in stmt.items]
        row = tuple(eval_expr(item.expr, no_col_resolver) for item in stmt.items)
        rows = [row]
        if stmt.offset is not None:
            if stmt.offset < 0:
                raise DatabaseError("OFFSET must be non-negative")
            rows = rows[stmt.offset:]
        if stmt.limit is not None:
            if stmt.limit < 0:
                raise DatabaseError("LIMIT must be non-negative")
            rows = rows[:stmt.limit]
        return QueryResult(columns=out_cols, rows=rows, rowcount=len(rows))

    @staticmethod
    def _extract_join_eq(
        on_expr: Expr,
        layout: _ColumnLayout,
        r_start: int,
        ralias: str,
        rtbl: Table,
    ) -> tuple[int, int, Expr | None] | None:
        conjuncts = split_conjuncts(on_expr)
        for i, c in enumerate(conjuncts):
            if isinstance(c, BinaryOp) and c.op == "=" and isinstance(c.left, ColumnRef) and isinstance(c.right, ColumnRef):
                li = layout.resolve_index(c.left)
                ri = layout.resolve_index(c.right)
                l_is_r = li >= r_start
                r_is_r = ri >= r_start
                if l_is_r != r_is_r:
                    left_idx = ri if l_is_r else li
                    right_idx = (li if l_is_r else ri) - r_start
                    rest = conjuncts[:i] + conjuncts[i + 1:]
                    return left_idx, right_idx, combine_conjuncts(rest)
        return None
