from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Any, Callable, Hashable

from mvccdb.ast_nodes import ColumnDef
from mvccdb.errors import DatabaseError


@dataclass(slots=True)
class CommittedVersion:
    xmin_ts: int
    xmax_ts: int | None
    data: dict[str, Any]


class LogicalRow:
    __slots__ = (
        "rid",
        "committed_versions",
        "latest_commit_ts",
        "dirty_txn_id",
        "dirty_data",
    )

    def __init__(self, rid: int) -> None:
        self.rid = rid
        self.committed_versions: list[CommittedVersion] = []
        self.latest_commit_ts: int = 0
        self.dirty_txn_id: int | None = None
        self.dirty_data: dict[str, Any] | None = None

    def get_visible(self, txn_id: int, start_ts: int) -> dict[str, Any] | None:
        """Return visible row dict for (txn_id, start_ts) under MVCC Snapshot Isolation."""
        if self.dirty_txn_id == txn_id:
            return self.dirty_data
        cvers = self.committed_versions
        for i in range(len(cvers) - 1, -1, -1):
            v = cvers[i]
            if v.xmin_ts <= start_ts and (v.xmax_ts is None or v.xmax_ts > start_ts):
                return v.data
        return None

    def get_latest_committed_live(self) -> CommittedVersion | None:
        if self.committed_versions:
            last = self.committed_versions[-1]
            if last.xmax_ts is None:
                return last
        return None

    def still_references_value(self, extractor: Callable[[dict[str, Any]], Any], key: Any) -> bool:
        if self.dirty_txn_id is not None and self.dirty_data is not None:
            if extractor(self.dirty_data) == key:
                return True
        for v in self.committed_versions:
            if extractor(v.data) == key:
                return True
        return False


class SecondaryIndex:
    __slots__ = ("name", "table_name", "columns", "unique", "single_col", "buckets")

    def __init__(
        self,
        name: str,
        table_name: str,
        columns: tuple[str, ...],
        unique: bool = False,
    ) -> None:
        self.name = name
        self.table_name = table_name
        self.columns = columns
        self.unique = unique
        self.single_col: str | None = columns[0] if len(columns) == 1 else None
        self.buckets: dict[Any, set[int]] = {}

    def extract_key(self, data: dict[str, Any]) -> Any:
        if self.single_col is not None:
            return data[self.single_col]
        return tuple(data[c] for c in self.columns)

    def add(self, data: dict[str, Any], rid: int) -> Any:
        key = self.extract_key(data)
        bucket = self.buckets.get(key)
        if bucket is None:
            self.buckets[key] = {rid}
        else:
            bucket.add(rid)
        return key

    def remove_if_unused(self, key: Any, rid: int, row: LogicalRow) -> None:
        bucket = self.buckets.get(key)
        if bucket is None or rid not in bucket:
            return
        if not row.still_references_value(self.extract_key, key):
            bucket.discard(rid)
            if not bucket:
                self.buckets.pop(key, None)


class Table:
    def __init__(
        self,
        name: str,
        columns: list[ColumnDef],
        pk_columns: list[str],
    ) -> None:
        self.name = name
        self.columns = columns
        self.col_names: list[str] = [c.name for c in columns]
        self.col_map: dict[str, ColumnDef] = {c.name: c for c in columns}
        self.pk_columns: tuple[str, ...] = tuple(pk_columns)
        self.pk_single_col: str | None = pk_columns[0] if len(pk_columns) == 1 else None
        self.unique_cols: list[str] = [c.name for c in columns if c.unique and not c.primary_key]

        self.rows: dict[int, LogicalRow] = {}
        self.next_rid: int = 1
        self.pk_buckets: dict[Any, set[int]] = {}
        self.indexes: dict[str, SecondaryIndex] = {}
        self.single_col_indexes: dict[str, SecondaryIndex] = {}

    def alloc_rid(self) -> int:
        rid = self.next_rid
        self.next_rid += 1
        return rid

    def extract_pk(self, data: dict[str, Any]) -> Any:
        if self.pk_single_col is not None:
            return data[self.pk_single_col]
        if self.pk_columns:
            return tuple(data[c] for c in self.pk_columns)
        return None

    def add_pk_entry(self, data: dict[str, Any], rid: int) -> Any:
        if not self.pk_columns:
            return None
        key = self.extract_pk(data)
        bucket = self.pk_buckets.get(key)
        if bucket is None:
            self.pk_buckets[key] = {rid}
        else:
            bucket.add(rid)
        return key

    def remove_pk_if_unused(self, key: Any, rid: int, row: LogicalRow) -> None:
        if not self.pk_columns:
            return
        bucket = self.pk_buckets.get(key)
        if bucket is None or rid not in bucket:
            return
        if not row.still_references_value(self.extract_pk, key):
            bucket.discard(rid)
            if not bucket:
                self.pk_buckets.pop(key, None)

    def register_index(self, idx: SecondaryIndex) -> None:
        self.indexes[idx.name] = idx
        if idx.single_col is not None:
            self.single_col_indexes[idx.single_col] = idx
        for rid, row in self.rows.items():
            for cv in row.committed_versions:
                idx.add(cv.data, rid)
            if row.dirty_txn_id is not None and row.dirty_data is not None:
                idx.add(row.dirty_data, rid)

    def unregister_index(self, idx_name: str) -> None:
        idx = self.indexes.pop(idx_name, None)
        if idx is not None and idx.single_col is not None:
            if self.single_col_indexes.get(idx.single_col) is idx:
                self.single_col_indexes.pop(idx.single_col, None)
            for other in self.indexes.values():
                if other.single_col == idx.single_col:
                    self.single_col_indexes[idx.single_col] = other
                    break

    def coerce_row(self, raw_data: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for cdef in self.columns:
            cname = cdef.name
            if cname in raw_data:
                val = raw_data[cname]
            elif cdef.has_default:
                val = cdef.default
            else:
                val = None
            out[cname] = coerce_column_value(self.name, cdef, val)
        return out


def coerce_column_value(table_name: str, cdef: ColumnDef, val: Any) -> Any:
    if val is None:
        if cdef.not_null or cdef.primary_key:
            raise DatabaseError(f"NOT NULL constraint failed: {table_name}.{cdef.name}")
        return None

    ctype = cdef.col_type
    if ctype == "INT":
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, int):
            return val
        if isinstance(val, float):
            if math.isnan(val) or math.isinf(val):
                raise DatabaseError(f"Invalid INT value {val!r} for {table_name}.{cdef.name}")
            return int(val)
        if isinstance(val, str):
            s = val.strip()
            try:
                return int(s)
            except ValueError as exc:
                raise DatabaseError(
                    f"Type mismatch for INT column {table_name}.{cdef.name}: {val!r}"
                ) from exc
        raise DatabaseError(f"Invalid INT value {val!r} for {table_name}.{cdef.name}")

    if ctype == "FLOAT":
        if isinstance(val, bool):
            return float(int(val))
        if isinstance(val, (int, float)):
            fval = float(val)
            if math.isnan(fval) or math.isinf(fval):
                raise DatabaseError(f"Invalid FLOAT value {val!r} for {table_name}.{cdef.name}")
            return fval
        if isinstance(val, str):
            try:
                fval = float(val.strip())
            except ValueError as exc:
                raise DatabaseError(
                    f"Type mismatch for FLOAT column {table_name}.{cdef.name}: {val!r}"
                ) from exc
            if math.isnan(fval) or math.isinf(fval):
                raise DatabaseError(f"Invalid FLOAT value {val!r} for {table_name}.{cdef.name}")
            return fval
        raise DatabaseError(f"Invalid FLOAT value {val!r} for {table_name}.{cdef.name}")

    if ctype == "TEXT":
        if isinstance(val, str):
            return val
        return str(val)

    if ctype == "BOOL":
        if isinstance(val, bool):
            return val
        if isinstance(val, int):
            return bool(val)
        if isinstance(val, str):
            up = val.strip().upper()
            if up in ("TRUE", "1", "T", "YES"):
                return True
            if up in ("FALSE", "0", "F", "NO"):
                return False
        raise DatabaseError(f"Invalid BOOL value {val!r} for {table_name}.{cdef.name}")

    return val


# --- Transaction Undo Log & SSI Records ---

class UndoEntry:
    __slots__ = ()


@dataclass(slots=True)
class RowMutationUndo(UndoEntry):
    table: Table
    rid: int
    created_new_row: bool
    prev_dirty_txn_id: int | None
    prev_dirty_data: dict[str, Any] | None
    added_pk_key: Any
    has_added_pk: bool
    added_index_keys: list[tuple[SecondaryIndex, Any]]


@dataclass(slots=True)
class LockAcquireUndo(UndoEntry):
    lock_key: Hashable


@dataclass(slots=True)
class CreateTableUndo(UndoEntry):
    table_name: str


@dataclass(slots=True)
class DropTableUndo(UndoEntry):
    table_obj: Table


@dataclass(slots=True)
class CreateIndexUndo(UndoEntry):
    table: Table
    index_name: str


@dataclass(slots=True)
class DropIndexUndo(UndoEntry):
    table: Table
    index_obj: SecondaryIndex


@dataclass(slots=True)
class CommittedWriteRecord:
    table_name: str
    rid: int
    old_data: dict[str, Any] | None
    new_data: dict[str, Any] | None


@dataclass(slots=True)
class CommittedTxnHistory:
    txn_id: int
    commit_ts: int
    writes: list[CommittedWriteRecord]


@dataclass
class SavepointState:
    name: str
    undo_len: int
    wal_ops_len: int
    siread_preds_len: int
    siread_rids_snapshot: set[tuple[str, int]] | None


class Transaction:
    def __init__(
        self,
        txn_id: int,
        start_ts: int,
        isolation_level: str = "SNAPSHOT",
        autocommit: bool = False,
    ) -> None:
        self.txn_id = txn_id
        self.start_ts = start_ts
        self.commit_ts: int | None = None
        self.isolation_level = isolation_level  # 'SNAPSHOT' or 'SERIALIZABLE'
        self.autocommit = autocommit
        self.status = "ACTIVE"  # 'ACTIVE', 'COMMITTED', 'ABORTED'

        self.undo_log: list[UndoEntry] = []
        self.touched_rows: dict[tuple[str, int], tuple[Table, LogicalRow]] = {}
        self.wal_ops: list[dict[str, Any]] = []
        self.savepoints: list[SavepointState] = []

        # Serializable Snapshot Isolation (SSI) tracking
        self.siread_predicates: list[tuple[str, Callable[[dict[str, Any]], bool]]] = []
        self.siread_rids: set[tuple[str, int]] = set()
