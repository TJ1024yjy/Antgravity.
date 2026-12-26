from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Any

from mvccdb.ast_nodes import Expr
from mvccdb.errors import DatabaseError, SerializationError
from mvccdb.eval_expr import RowContext, eval_expr
from mvccdb.lock_manager import LockKey, LockManager
from mvccdb.storage import RowSlot, RowVersion, Table


# ---------------------------------------------------------------------------
# Undo & Savepoint Structures
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class UndoInsertVersion:
    table: Table
    slot: RowSlot
    version: RowVersion
    created_slot: bool


@dataclass(slots=True)
class UndoSetXmax:
    table: Table
    version: RowVersion
    old_xmax: int | None


@dataclass(slots=True)
class UndoCreateTable:
    table_name: str


@dataclass(slots=True)
class UndoCreateIndex:
    table: Table
    index_name: str


UndoEntry = UndoInsertVersion | UndoSetXmax | UndoCreateTable | UndoCreateIndex


@dataclass(slots=True)
class Savepoint:
    name: str
    undo_pos: int
    wal_pos: int
    lock_pos: int
    write_pos: int


# ---------------------------------------------------------------------------
# SSI (Serializable Snapshot Isolation) Read/Write Tracking
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class PredicateLock:
    """SIREAD predicate lock on a single table."""

    table_name: str
    alias: str
    col_index: dict[str, int]
    where_expr: Expr | None  # None means whole-table predicate


@dataclass(slots=True)
class WriteRecord:
    """Row-level write performed by a transaction, used for SSI rw-conflict detection."""

    table_name: str
    row_id: int
    old_values: tuple[Any, ...] | None  # None for INSERT
    new_values: tuple[Any, ...] | None  # None for DELETE


def _matches_predicate(pred: PredicateLock, values: tuple[Any, ...] | None) -> bool:
    if values is None:
        return False
    if pred.where_expr is None:
        return True
    ctx = RowContext([(pred.alias, pred.table_name, pred.col_index, values)])
    try:
        return eval_expr(pred.where_expr, ctx) is True
    except DatabaseError:
        # Conservative fallback if predicate evaluation encounters an unexpected error
        return True


def _write_conflicts_with_reader(reader: Transaction, write: WriteRecord) -> bool:
    """Return True if `write` introduces an rw-antidependency `reader --rw--> writer`."""
    tbl = write.table_name
    read_rids = reader.read_rows.get(tbl)
    if read_rids is not None and write.row_id in read_rids:
        return True
    preds = reader.predicates.get(tbl)
    if preds:
        for pred in preds:
            if _matches_predicate(pred, write.old_values) or _matches_predicate(pred, write.new_values):
                return True
    return False


# ---------------------------------------------------------------------------
# Transaction Object
# ---------------------------------------------------------------------------


class Transaction:
    __slots__ = (
        "txn_id",
        "snapshot_ts",
        "isolation_level",
        "explicit",
        "status",
        "commit_ts",
        "undo_log",
        "wal_ops",
        "lock_order",
        "held_lock_set",
        "savepoints",
        "read_rows",
        "predicates",
        "write_records",
        "in_rw",
        "out_rw",
    )

    def __init__(
        self,
        txn_id: int,
        snapshot_ts: int,
        isolation_level: str = "SNAPSHOT",
        explicit: bool = False,
    ):
        self.txn_id = txn_id
        self.snapshot_ts = snapshot_ts
        self.isolation_level = isolation_level
        self.explicit = explicit
        self.status: str = "ACTIVE"  # 'ACTIVE', 'COMMITTED', 'ABORTED'
        self.commit_ts: int | None = None

        self.undo_log: list[UndoEntry] = []
        self.wal_ops: list[list[Any]] = []
        self.lock_order: list[LockKey] = []
        self.held_lock_set: set[LockKey] = set()
        self.savepoints: list[Savepoint] = []

        # SSI tracking (populated when SERIALIZABLE or when concurrent SERIALIZABLE txns exist)
        self.read_rows: dict[str, set[int]] = {}
        self.predicates: dict[str, list[PredicateLock]] = {}
        self.write_records: list[WriteRecord] = []
        # rw-antidependency graph edges (sets of txn_ids)
        self.in_rw: set[int] = set()
        self.out_rw: set[int] = set()

    def record_acquired_lock(self, key: LockKey, newly_acquired: bool) -> None:
        if newly_acquired and key not in self.held_lock_set:
            self.held_lock_set.add(key)
            self.lock_order.append(key)

    def add_read_row(self, table_name: str, row_id: int) -> None:
        if self.isolation_level != "SERIALIZABLE":
            return
        s = self.read_rows.get(table_name)
        if s is None:
            self.read_rows[table_name] = {row_id}
        else:
            s.add(row_id)

    def add_predicate_lock(
        self,
        table_name: str,
        alias: str,
        col_index: dict[str, int],
        where_expr: Expr | None,
    ) -> None:
        if self.isolation_level != "SERIALIZABLE":
            return
        pl = PredicateLock(table_name, alias, col_index, where_expr)
        lst = self.predicates.get(table_name)
        if lst is None:
            self.predicates[table_name] = [pl]
        else:
            lst.append(pl)

    def add_write_record(
        self,
        table_name: str,
        row_id: int,
        old_values: tuple[Any, ...] | None,
        new_values: tuple[Any, ...] | None,
    ) -> None:
        self.write_records.append(WriteRecord(table_name, row_id, old_values, new_values))

    def push_savepoint(self, name: str) -> None:
        self.savepoints.append(
            Savepoint(
                name=name,
                undo_pos=len(self.undo_log),
                wal_pos=len(self.wal_ops),
                lock_pos=len(self.lock_order),
                write_pos=len(self.write_records),
            )
        )


# ---------------------------------------------------------------------------
# Transaction Manager (MVCC Timestamps, Visibility, & Full Cahill SSI)
# ---------------------------------------------------------------------------


class TransactionManager:
    """Coordinates monotonic transaction IDs, snapshot timestamps, MVCC visibility,
    commit serialization, and Serializable Snapshot Isolation (SSI) conflict tracking."""

    def __init__(self, lock_manager: LockManager):
        self.lock_manager = lock_manager
        self._meta_lock = threading.Lock()
        self._commit_lock = threading.Lock()

        self._next_txn_id: int = 1
        self._latest_commit_ts: int = 0

        # Built-in sentinel txn 0 for WAL-recovered rows
        sentinel = Transaction(0, 0, "SNAPSHOT", explicit=False)
        sentinel.status = "COMMITTED"
        sentinel.commit_ts = 0

        # txn_id -> Transaction (lightweight status/commit_ts lookup for MVCC visibility)
        self._txns: dict[int, Transaction] = {0: sentinel}
        # Currently ACTIVE transactions
        self._active_txns: dict[int, Transaction] = {}
        # Active SERIALIZABLE transactions count (for zero-overhead fast path when 0)
        self._active_serializable_ids: set[int] = set()
        # Committed transactions still retained for SSI concurrent conflict checking
        self._ssi_committed: dict[int, Transaction] = {}

    def set_recovered_commit_ts(self, ts: int) -> None:
        with self._meta_lock:
            if ts > self._latest_commit_ts:
                self._latest_commit_ts = ts

    def has_active_serializable(self) -> bool:
        return bool(self._active_serializable_ids)

    def begin(self, isolation_level: str = "SNAPSHOT", explicit: bool = False) -> Transaction:
        with self._meta_lock:
            tid = self._next_txn_id
            self._next_txn_id += 1
            snap_ts = self._latest_commit_ts
            txn = Transaction(tid, snap_ts, isolation_level=isolation_level, explicit=explicit)
            self._txns[tid] = txn
            self._active_txns[tid] = txn
            if isolation_level == "SERIALIZABLE":
                self._active_serializable_ids.add(tid)
            return txn

    def upgrade_isolation_level(self, txn: Transaction, isolation_level: str) -> None:
        with self._meta_lock:
            txn.isolation_level = isolation_level
            if isolation_level == "SERIALIZABLE":
                self._active_serializable_ids.add(txn.txn_id)

    def get_txn(self, txn_id: int) -> Transaction | None:
        return self._txns.get(txn_id)

    def is_version_visible(self, version: RowVersion, txn: Transaction) -> bool:
        """Exact MVCC Snapshot Isolation visibility predicate."""
        tid = txn.txn_id
        snap_ts = txn.snapshot_ts

        # 1. Check creator (xmin)
        xmin = version.xmin
        if xmin != tid:
            tx_min = self._txns.get(xmin)
            if tx_min is None or tx_min.status != "COMMITTED":
                return False
            cts = tx_min.commit_ts
            if cts is None or cts > snap_ts:
                return False

        # 2. Check deleter/updater (xmax)
        xmax = version.xmax
        if xmax is None:
            return True
        if xmax == tid:
            return False
        tx_max = self._txns.get(xmax)
        if tx_max is not None and tx_max.status == "COMMITTED":
            cts = tx_max.commit_ts
            if cts is not None and cts <= snap_ts:
                return False
        return True

    def get_visible_version(self, slot: RowSlot, txn: Transaction) -> RowVersion | None:
        """Return the version of `slot` visible to `txn`, or None if invisible/deleted."""
        # Walk newest -> oldest (usually hits on the very last element!)
        versions = slot.versions
        for i in range(len(versions) - 1, -1, -1):
            ver = versions[i]
            if self.is_version_visible(ver, txn):
                return ver
        return None

    def check_write_write_conflict(self, slot: RowSlot, visible_ver: RowVersion, txn: Transaction) -> None:
        """First-Committer-Wins check (called AFTER acquiring the exclusive lock on `slot`).

        Raises SerializationError if another transaction committed a newer version or
        deletion of `slot` after `txn.snapshot_ts`.
        """
        xmax = visible_ver.xmax
        if xmax is not None and xmax != txn.txn_id:
            tx_other = self._txns.get(xmax)
            if tx_other is not None and tx_other.status == "COMMITTED":
                raise SerializationError(
                    f"Write-write conflict on row {slot.row_id}: concurrently modified by committed txn {xmax}"
                )
        # Also verify visible_ver is indeed the latest live version on slot
        if slot.versions and slot.versions[-1] is not visible_ver:
            latest = slot.versions[-1]
            if latest.xmin != txn.txn_id:
                tx_other = self._txns.get(latest.xmin)
                if tx_other is not None and tx_other.status == "COMMITTED":
                    raise SerializationError(
                        f"Write-write conflict on row {slot.row_id}: concurrently updated by committed txn {latest.xmin}"
                    )

    # ------------------------------------------------------------------
    # SSI Conflict Graph & Dangerous Structure Detection (Cahill et al.)
    # ------------------------------------------------------------------

    @staticmethod
    def _are_concurrent(t1: Transaction, t2: Transaction) -> bool:
        if t1.txn_id == t2.txn_id:
            return False
        if t1.status == "COMMITTED" and t1.commit_ts is not None and t1.commit_ts <= t2.snapshot_ts:
            return False
        if t2.status == "COMMITTED" and t2.commit_ts is not None and t2.commit_ts <= t1.snapshot_ts:
            return False
        return True

    def _add_rw_edge(self, reader: Transaction, writer: Transaction) -> None:
        reader.out_rw.add(writer.txn_id)
        writer.in_rw.add(reader.txn_id)

    def _has_dangerous_structure_on_commit(self, txn: Transaction) -> bool:
        """Check all 3 commit-order cases of a dangerous structure A --rw--> P --rw--> C
        involving `txn` when `txn` is about to commit.

        Must be called under `self._commit_lock`.
        """
        txns = self._txns

        def has_alive_in(t: Transaction) -> bool:
            for u_id in t.in_rw:
                u = txns.get(u_id)
                if u is not None and u.status != "ABORTED":
                    return True
            return False

        def has_committed_out(t: Transaction) -> bool:
            for v_id in t.out_rw:
                v = txns.get(v_id)
                if v is not None and v.status == "COMMITTED":
                    return True
            return False

        # Case 1: txn is pivot P with alive_in(txn) and committed_out(txn)
        # (Includes 2-cycle: T1 --rw--> T2 --rw--> T1 where T1 already committed!)
        if has_alive_in(txn) and has_committed_out(txn):
            return True

        # Case 2: txn is A in txn --rw--> P --rw--> C where both P and C are COMMITTED
        for p_id in txn.out_rw:
            p = txns.get(p_id)
            if p is not None and p.status == "COMMITTED":
                if has_committed_out(p):
                    return True

        # Case 3: txn is C in A --rw--> P --rw--> txn where P is COMMITTED and A is alive
        for p_id in txn.in_rw:
            p = txns.get(p_id)
            if p is not None and p.status == "COMMITTED":
                if has_alive_in(p):
                    return True

        return False

    def _update_ssi_edges_for_committing(self, txn: Transaction) -> None:
        """Discover all concurrent rw-antidependencies involving `txn` against both
        active and recently committed transactions. Called under `_commit_lock`."""
        with self._meta_lock:
            candidates = list(self._active_txns.values()) + list(self._ssi_committed.values())

        has_writes = bool(txn.write_records)
        is_serializable = txn.isolation_level == "SERIALIZABLE"
        has_reads = is_serializable and (bool(txn.read_rows) or bool(txn.predicates))

        for other in candidates:
            if other.txn_id == txn.txn_id or other.status == "ABORTED":
                continue
            if not self._are_concurrent(txn, other):
                continue

            # Direction 1: other (SERIALIZABLE reader) --rw--> txn (writer)
            if has_writes and other.isolation_level == "SERIALIZABLE":
                if other.read_rows or other.predicates:
                    for w in txn.write_records:
                        if _write_conflicts_with_reader(other, w):
                            self._add_rw_edge(other, txn)
                            break

            # Direction 2: txn (SERIALIZABLE reader) --rw--> other (COMMITTED writer)
            # Only match against already-committed writers whose writes are final
            # (active writers will be checked in Direction 1 when they commit, and
            # may still undo tentative writes via ROLLBACK TO SAVEPOINT).
            if has_reads and other.status == "COMMITTED" and other.write_records:
                for w in other.write_records:
                    if _write_conflicts_with_reader(txn, w):
                        self._add_rw_edge(txn, other)
                        break

    def _gc_ssi_committed(self) -> None:
        """Evict committed SSI history once no active SERIALIZABLE txn can overlap with it.
        Must be called under `_commit_lock` and `_meta_lock`."""
        if not self._active_serializable_ids:
            self._ssi_committed.clear()
            return
        min_snap = min(self._active_txns[tid].snapshot_ts for tid in self._active_serializable_ids)
        stale = [
            tid
            for tid, t in self._ssi_committed.items()
            if t.commit_ts is not None and t.commit_ts <= min_snap
        ]
        for tid in stale:
            del self._ssi_committed[tid]

    def commit(self, txn: Transaction, wal_commit_cb: Any = None) -> int:
        """Atomically validate SSI, persist WAL, assign commit_ts, mark COMMITTED,
        and release all row locks.

        Raises SerializationError (without committing) if SSI detects a dangerous structure.
        """
        if txn.status != "ACTIVE":
            return txn.commit_ts or 0

        with self._commit_lock:
            need_ssi = txn.isolation_level == "SERIALIZABLE" or bool(self._active_serializable_ids)

            if need_ssi:
                self._update_ssi_edges_for_committing(txn)
                if txn.isolation_level == "SERIALIZABLE":
                    if self._has_dangerous_structure_on_commit(txn):
                        # Immediately clean up SSI state & edges under _commit_lock
                        # so no concurrent txn observes stale edges before caller undoes writes.
                        with self._meta_lock:
                            txn.status = "ABORTED"
                            self._active_txns.pop(txn.txn_id, None)
                            self._active_serializable_ids.discard(txn.txn_id)
                            for u_id in txn.in_rw:
                                u = self._txns.get(u_id)
                                if u is not None:
                                    u.out_rw.discard(txn.txn_id)
                            for v_id in txn.out_rw:
                                v = self._txns.get(v_id)
                                if v is not None:
                                    v.in_rw.discard(txn.txn_id)
                            txn.in_rw.clear()
                            txn.out_rw.clear()
                            txn.read_rows.clear()
                            txn.predicates.clear()
                            txn.write_records.clear()
                            txn.wal_ops.clear()
                            txn.savepoints.clear()
                            self._gc_ssi_committed()
                        raise SerializationError(
                            f"Could not serialize access due to read/write dependencies in txn {txn.txn_id}"
                        )

            with self._meta_lock:
                has_writes = bool(txn.write_records) or bool(txn.wal_ops)
                if has_writes:
                    new_ts = self._latest_commit_ts + 1
                    if wal_commit_cb is not None and txn.wal_ops:
                        wal_commit_cb(txn.txn_id, new_ts, txn.wal_ops)
                    txn.commit_ts = new_ts
                    txn.status = "COMMITTED"
                    self._latest_commit_ts = new_ts
                else:
                    new_ts = self._latest_commit_ts
                    txn.commit_ts = new_ts
                    txn.status = "COMMITTED"

                self._active_txns.pop(txn.txn_id, None)
                self._active_serializable_ids.discard(txn.txn_id)

                # Retain for SSI only if another SERIALIZABLE txn is still active
                # and this txn either wrote data or was SERIALIZABLE
                keep_for_ssi = bool(self._active_serializable_ids) and (
                    has_writes or txn.isolation_level == "SERIALIZABLE"
                )
                if keep_for_ssi:
                    self._ssi_committed[txn.txn_id] = txn
                self._gc_ssi_committed()

                # Free heavy per-txn undo/wal buffers now that commit succeeded
                txn.undo_log.clear()
                txn.wal_ops.clear()
                txn.savepoints.clear()
                if txn.txn_id not in self._ssi_committed:
                    txn.read_rows.clear()
                    txn.predicates.clear()
                    txn.write_records.clear()
                    # Prune read-only non-serializable txns from _txns (no version references them)
                    if not has_writes and txn.isolation_level != "SERIALIZABLE":
                        self._txns.pop(txn.txn_id, None)

        # Release all row/PK locks outside `_commit_lock`
        self.lock_manager.release_all(txn.txn_id)
        txn.lock_order.clear()
        txn.held_lock_set.clear()
        return new_ts

    def finish_abort(self, txn: Transaction) -> None:
        """Mark `txn` ABORTED, clean up SSI edges, and release all its locks.
        Caller must undo `txn.undo_log` BEFORE calling this method!"""
        with self._commit_lock:
            with self._meta_lock:
                txn.status = "ABORTED"
                self._active_txns.pop(txn.txn_id, None)
                self._active_serializable_ids.discard(txn.txn_id)
                # Clean up rw-edges pointing to/from this aborted txn
                for u_id in txn.in_rw:
                    u = self._txns.get(u_id)
                    if u is not None:
                        u.out_rw.discard(txn.txn_id)
                for v_id in txn.out_rw:
                    v = self._txns.get(v_id)
                    if v is not None:
                        v.in_rw.discard(txn.txn_id)
                txn.in_rw.clear()
                txn.out_rw.clear()
                txn.read_rows.clear()
                txn.predicates.clear()
                txn.write_records.clear()
                txn.wal_ops.clear()
                txn.savepoints.clear()
                self._gc_ssi_committed()

        self.lock_manager.release_all(txn.txn_id)
        txn.lock_order.clear()
        txn.held_lock_set.clear()
