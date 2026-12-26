from __future__ import annotations

from dataclasses import dataclass
import threading
from typing import TYPE_CHECKING, Any

from mvccdb.errors import DatabaseError
from mvccdb.index import SecondaryIndex

if TYPE_CHECKING:
    from mvccdb.tx import Transaction


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    name: str
    col_type: str  # 'INT', 'TEXT', 'FLOAT', 'BOOL'
    not_null: bool = False
    primary_key: bool = False
    unique: bool = False
    has_default: bool = False
    default: Any = None


def coerce_value(val: Any, col: ColumnSpec) -> Any:
    if val is None:
        if col.not_null:
            raise DatabaseError(f"NOT NULL constraint violated for column '{col.name}'")
        return None
    ctype = col.col_type
    if ctype == "INT":
        if isinstance(val, bool):
            raise DatabaseError(f"Expected INT for column '{col.name}', got bool")
        if isinstance(val, int):
            return val
        if isinstance(val, float):
            if val.is_integer():
                return int(val)
            raise DatabaseError(f"Expected INT for column '{col.name}', got non-integer float {val!r}")
        raise DatabaseError(f"Expected INT for column '{col.name}', got {type(val).__name__}")
    if ctype == "FLOAT":
        if isinstance(val, bool):
            raise DatabaseError(f"Expected FLOAT for column '{col.name}', got bool")
        if isinstance(val, (int, float)):
            return float(val)
        raise DatabaseError(f"Expected FLOAT for column '{col.name}', got {type(val).__name__}")
    if ctype == "TEXT":
        if isinstance(val, str):
            return val
        raise DatabaseError(f"Expected TEXT for column '{col.name}', got {type(val).__name__}")
    if ctype == "BOOL":
        if isinstance(val, bool):
            return val
        raise DatabaseError(f"Expected BOOL for column '{col.name}', got {type(val).__name__}")
    return val


class Version:
    __slots__ = ("rid", "data", "tx_id", "tx", "commit_ts", "prev")

    def __init__(
        self,
        rid: int,
        data: tuple | None,
        tx_id: int,
        tx: Transaction | None,
        commit_ts: int,
        prev: Version | None = None,
    ):
        self.rid = rid
        self.data = data          # tuple of column values, or None for delete tombstone
        self.tx_id = tx_id
        self.tx = tx              # None for pre-committed WAL-replayed versions
        self.commit_ts = commit_ts  # Used only when tx is None (always 0 for WAL replay)
        self.prev = prev


class RowSlot:
    __slots__ = ("rid", "head", "pk_key")

    def __init__(self, rid: int, pk_key: Any = None, head: Version | None = None):
        self.rid = rid
        self.pk_key = pk_key
        self.head = head


class Table:
    def __init__(
        self,
        table_id: int,
        name: str,
        columns: list[ColumnSpec],
        pk_cols: list[str],
        unique_cols: list[str],
    ):
        self.table_id = table_id
        self.name = name
        self.columns = columns
        self.col_names = [c.name for c in columns]
        self.col_map: dict[str, int] = {c.name: i for i, c in enumerate(columns)}
        self.pk_cols = pk_cols
        self.pk_indices: list[int] = [self.col_map[c] for c in pk_cols]
        self.unique_indices: list[int] = [self.col_map[c] for c in unique_cols]
        self._rows_lock = threading.Lock()
        self.rows: list[RowSlot | None] = []  # Indexed by rid (append-only)
        self.pk_map: dict[Any, RowSlot] = {}
        self.indexes: dict[str, SecondaryIndex] = {}
        self.col_indexes: dict[int, SecondaryIndex] = {}

    def extract_pk_key(self, data: tuple) -> Any:
        pk_idx = self.pk_indices
        if not pk_idx:
            return None
        if len(pk_idx) == 1:
            return data[pk_idx[0]]
        return tuple(data[i] for i in pk_idx)

    def pk_lock_key(self, pk_key: Any) -> tuple:
        return (self.table_id, "pk", pk_key)

    def rid_lock_key(self, rid: int) -> tuple:
        return (self.table_id, "rid", rid)

    def row_lock_key(self, slot: RowSlot) -> tuple:
        if self.pk_indices:
            return (self.table_id, "pk", slot.pk_key)
        return (self.table_id, "rid", slot.rid)

    def unique_lock_key(self, col_idx: int, val: Any) -> tuple:
        return (self.table_id, "uniq", col_idx, val)

    def allocate_slot(self, pk_key: Any = None) -> RowSlot:
        with self._rows_lock:
            if pk_key is not None:
                existing = self.pk_map.get(pk_key)
                if existing is not None:
                    return existing
            rid = len(self.rows)
            slot = RowSlot(rid=rid, pk_key=pk_key)
            self.rows.append(slot)
            if pk_key is not None:
                self.pk_map[pk_key] = slot
            return slot

    def get_or_create_pk_slot(self, pk_key: Any) -> RowSlot:
        with self._rows_lock:
            existing = self.pk_map.get(pk_key)
            if existing is not None:
                return existing
            rid = len(self.rows)
            slot = RowSlot(rid=rid, pk_key=pk_key)
            self.rows.append(slot)
            self.pk_map[pk_key] = slot
            return slot

    def ensure_slot_at_rid(self, rid: int, pk_key: Any = None) -> RowSlot:
        with self._rows_lock:
            if rid >= len(self.rows):
                self.rows.extend([None] * (rid - len(self.rows) + 1))
            slot = self.rows[rid]
            if slot is None:
                slot = RowSlot(rid=rid, pk_key=pk_key)
                self.rows[rid] = slot
            else:
                slot.pk_key = pk_key
            if pk_key is not None:
                self.pk_map[pk_key] = slot
            return slot

    def get_pk_slot(self, pk_key: Any) -> RowSlot | None:
        with self._rows_lock:
            return self.pk_map.get(pk_key)

    def visible_version(self, slot: RowSlot, tx_id: int, begin_ts: int) -> Version | None:
        v = slot.head
        while v is not None:
            if v.tx_id == tx_id:
                return v
            tx = v.tx
            if tx is None:
                if v.commit_ts <= begin_ts:
                    return v
            else:
                c_ts = tx.commit_ts
                if c_ts is not None and c_ts > 0 and c_ts <= begin_ts:
                    return v
            v = v.prev
        return None

    def has_write_conflict(self, slot: RowSlot, tx_id: int, begin_ts: int) -> bool:
        """First-Committer-Wins check (caller holds row's exclusive lock)."""
        v = slot.head
        while v is not None:
            if v.tx_id == tx_id:
                v = v.prev
                continue
            tx = v.tx
            if tx is None:
                # Pre-committed WAL version at ts=0 <= begin_ts
                return False
            c_ts = tx.commit_ts
            if c_ts is not None and c_ts > 0:
                return c_ts > begin_ts
            v = v.prev
        return False

    def index_add_row(self, rid: int, data: tuple) -> None:
        for idx in self.indexes.values():
            idx.add(data[idx.col_idx], rid)

    def index_remove_row(self, rid: int, data: tuple) -> None:
        for idx in self.indexes.values():
            idx.remove(data[idx.col_idx], rid)

    def add_index(self, name: str, col_name: str, unique: bool = False, rebuild: bool = True) -> SecondaryIndex:
        if name in self.indexes:
            raise DatabaseError(f"Index '{name}' already exists on table '{self.name}'")
        col_idx = self.col_map.get(col_name)
        if col_idx is None:
            raise DatabaseError(f"Unknown column '{col_name}' on table '{self.name}'")
        idx = SecondaryIndex(name=name, col_idx=col_idx, col_name=col_name, unique=unique)
        if rebuild:
            with self._rows_lock:
                snapshot_len = len(self.rows)
                rows_ref = self.rows
            # Walk all non-aborted versions so concurrent older snapshots find historical keys
            for rid in range(snapshot_len):
                slot = rows_ref[rid]
                if slot is None:
                    continue
                v = slot.head
                while v is not None:
                    tx = v.tx
                    if v.data is not None and (tx is None or tx.commit_ts != -1):
                        idx.add(v.data[col_idx], rid)
                    v = v.prev
        self.indexes[name] = idx
        if col_idx not in self.col_indexes:
            self.col_indexes[col_idx] = idx
        if unique and col_idx not in self.unique_indices:
            self.unique_indices.append(col_idx)
        return idx

    def remove_index(self, name: str) -> None:
        idx = self.indexes.pop(name, None)
        if idx is None:
            return
        if self.col_indexes.get(idx.col_idx) is idx:
            del self.col_indexes[idx.col_idx]
            for other in self.indexes.values():
                if other.col_idx == idx.col_idx:
                    self.col_indexes[idx.col_idx] = other
                    break
        if idx.unique:
            # Remove from unique_indices only if column isn't inherently unique & no other unique index
            col_spec = self.columns[idx.col_idx]
            if not col_spec.unique and not any(o.unique and o.col_idx == idx.col_idx for o in self.indexes.values()):
                if idx.col_idx in self.unique_indices:
                    self.unique_indices.remove(idx.col_idx)

    def rebuild_all_indexes(self) -> None:
        """Rebuild all indexes from current live head versions (used after WAL recovery)."""
        for name, old_idx in list(self.indexes.items()):
            new_idx = SecondaryIndex(
                name=name,
                col_idx=old_idx.col_idx,
                col_name=old_idx.col_name,
                unique=old_idx.unique,
            )
            col_idx = old_idx.col_idx
            for slot in self.rows:
                if slot is None:
                    continue
                v = slot.head
                if v is not None and v.data is not None:
                    new_idx.add(v.data[col_idx], slot.rid)
            self.indexes[name] = new_idx
            if self.col_indexes.get(col_idx) is old_idx:
                self.col_indexes[col_idx] = new_idx
