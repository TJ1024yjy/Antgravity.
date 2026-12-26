from __future__ import annotations

from dataclasses import dataclass
import threading
from typing import Any

from mvccdb.errors import DatabaseError


@dataclass(slots=True)
class ColumnDef:
    name: str
    col_type: str  # 'INT', 'TEXT', 'FLOAT', 'BOOL'
    primary_key: bool = False
    not_null: bool = False
    default: Any = None
    has_default: bool = False


class RowVersion:
    """Single immutable MVCC version of a logical row."""

    __slots__ = ("values", "xmin", "xmax")

    def __init__(self, values: tuple[Any, ...], xmin: int, xmax: int | None = None):
        self.values = values
        self.xmin = xmin
        self.xmax = xmax


class RowSlot:
    """Logical row container holding its MVCC version chain (oldest -> newest)."""

    __slots__ = ("row_id", "versions")

    def __init__(self, row_id: int, initial_version: RowVersion | None = None):
        self.row_id = row_id
        self.versions: list[RowVersion] = [initial_version] if initial_version is not None else []


class SecondaryIndex:
    """MVCC-consistent hash index mapping column value -> set of candidate row_ids.

    Multi-version rule:
    - Any value written by a live or uncommitted version is added to `buckets[val]`.
    - Lookup returns candidate `row_id`s; the query executor filters candidates via
      MVCC visibility AND re-evaluates the WHERE predicate on the visible version.
    - On rollback/undo, entries are cleaned up when no surviving version in the slot
      still carries that value.
    """

    __slots__ = ("name", "table_name", "col_name", "col_idx", "unique", "buckets")

    def __init__(
        self,
        name: str,
        table_name: str,
        col_name: str,
        col_idx: int,
        unique: bool = False,
    ):
        self.name = name
        self.table_name = table_name
        self.col_name = col_name
        self.col_idx = col_idx
        self.unique = unique
        self.buckets: dict[Any, set[int]] = {}

    def add(self, val: Any, row_id: int) -> None:
        if val is None:
            return
        key = _index_key(val)
        b = self.buckets.get(key)
        if b is None:
            self.buckets[key] = {row_id}
        else:
            b.add(row_id)

    def remove(self, val: Any, row_id: int) -> None:
        if val is None:
            return
        key = _index_key(val)
        b = self.buckets.get(key)
        if b is not None:
            b.discard(row_id)
            if not b:
                del self.buckets[key]

    def lookup(self, val: Any) -> set[int]:
        if val is None:
            return set()
        b = self.buckets.get(_index_key(val))
        return set(b) if b else set()


def _index_key(val: Any) -> Any:
    """Normalize index lookup keys so bools don't collide with ints while int/float align."""
    if type(val) is bool:
        return ("__bool__", val)
    return val


class Table:
    """In-memory MVCC versioned table with primary key index and secondary hash indexes."""

    def __init__(self, name: str, columns: list[ColumnDef]):
        self.name = name
        self.columns = columns
        self.col_index: dict[str, int] = {c.name: i for i, c in enumerate(columns)}
        self.col_names: list[str] = [c.name for c in columns]
        self.col_name_set: set[str] = set(self.col_names)

        self.pk_col: str | None = None
        self.pk_idx: int | None = None
        for i, c in enumerate(columns):
            if c.primary_key:
                self.pk_col = c.name
                self.pk_idx = i
                break

        # Fine-grained structural lock protecting row dict / version list / index mutations
        # (NEVER held across LockManager waits!)
        self.meta_lock = threading.RLock()
        self.rows: dict[int, RowSlot] = {}
        self._next_row_id: int = 1

        # Indexes: col_name -> list[SecondaryIndex], and index_name -> SecondaryIndex
        self.indexes_by_name: dict[str, SecondaryIndex] = {}
        self.indexes_by_col: dict[str, SecondaryIndex] = {}

        # Always create an internal primary key index for O(1) PK lookups & uniqueness checks
        if self.pk_col is not None and self.pk_idx is not None:
            pk_idx_obj = SecondaryIndex(
                name=f"__pk_{name}_{self.pk_col}",
                table_name=name,
                col_name=self.pk_col,
                col_idx=self.pk_idx,
                unique=True,
            )
            self.pk_index: SecondaryIndex | None = pk_idx_obj
            self.indexes_by_col[self.pk_col] = pk_idx_obj
        else:
            self.pk_index = None

    def alloc_row_id(self) -> int:
        with self.meta_lock:
            rid = self._next_row_id
            self._next_row_id += 1
            return rid

    def coerce_row(self, values: list[Any]) -> tuple[Any, ...]:
        """Validate & coerce a full row tuple according to column definitions."""
        out: list[Any] = []
        for col, val in zip(self.columns, values):
            if val is None:
                if col.not_null or col.primary_key:
                    raise DatabaseError(
                        f"NOT NULL constraint failed: {self.name}.{col.name}"
                    )
                out.append(None)
                continue

            ctype = col.col_type
            if ctype == "INT":
                if type(val) is bool:
                    raise DatabaseError(f"Invalid INT value for {self.name}.{col.name}: {val!r}")
                if isinstance(val, int):
                    out.append(val)
                elif isinstance(val, float) and val.is_integer():
                    out.append(int(val))
                else:
                    raise DatabaseError(f"Invalid INT value for {self.name}.{col.name}: {val!r}")
            elif ctype == "FLOAT":
                if type(val) is bool:
                    raise DatabaseError(f"Invalid FLOAT value for {self.name}.{col.name}: {val!r}")
                if isinstance(val, (int, float)):
                    out.append(float(val))
                else:
                    raise DatabaseError(f"Invalid FLOAT value for {self.name}.{col.name}: {val!r}")
            elif ctype == "TEXT":
                if isinstance(val, str):
                    out.append(val)
                else:
                    raise DatabaseError(f"Invalid TEXT value for {self.name}.{col.name}: {val!r}")
            elif ctype == "BOOL":
                if isinstance(val, bool):
                    out.append(val)
                elif isinstance(val, int) and val in (0, 1):
                    out.append(bool(val))
                else:
                    raise DatabaseError(f"Invalid BOOL value for {self.name}.{col.name}: {val!r}")
            else:
                out.append(val)
        return tuple(out)

    def create_index(self, index_name: str, col_name: str, unique: bool = False) -> SecondaryIndex:
        if col_name not in self.col_index:
            raise DatabaseError(f"Unknown column {col_name!r} on table {self.name!r}")
        col_idx = self.col_index[col_name]
        with self.meta_lock:
            if index_name in self.indexes_by_name:
                raise DatabaseError(f"Index {index_name!r} already exists on table {self.name!r}")
            idx = SecondaryIndex(index_name, self.name, col_name, col_idx, unique=unique)
            for rid, slot in self.rows.items():
                for ver in slot.versions:
                    idx.add(ver.values[col_idx], rid)
            self.indexes_by_name[index_name] = idx
            self.indexes_by_col[col_name] = idx
            return idx

    def drop_index(self, index_name: str) -> None:
        with self.meta_lock:
            idx = self.indexes_by_name.pop(index_name, None)
            if idx is not None:
                if self.indexes_by_col.get(idx.col_name) is idx:
                    if self.pk_index is not None and idx.col_name == self.pk_col:
                        self.indexes_by_col[idx.col_name] = self.pk_index
                    else:
                        # Fallback to any remaining index on same column
                        replacement = None
                        for other in self.indexes_by_name.values():
                            if other.col_name == idx.col_name:
                                replacement = other
                                break
                        if replacement is not None:
                            self.indexes_by_col[idx.col_name] = replacement
                        else:
                            self.indexes_by_col.pop(idx.col_name, None)

    def index_version(self, row_id: int, values: tuple[Any, ...]) -> None:
        """Register `values` of `row_id` in PK index and all secondary indexes.
        Caller must hold `self.meta_lock`."""
        if self.pk_index is not None:
            self.pk_index.add(values[self.pk_index.col_idx], row_id)
        for idx in self.indexes_by_name.values():
            idx.add(values[idx.col_idx], row_id)

    def unindex_version_if_unused(self, slot: RowSlot, removed_values: tuple[Any, ...]) -> None:
        """Remove `slot.row_id` from any index bucket whose value no longer appears
        in any surviving version of `slot`. Caller must hold `self.meta_lock`."""
        if self.pk_index is not None:
            ci = self.pk_index.col_idx
            v = removed_values[ci]
            if v is not None and not any(ver.values[ci] == v for ver in slot.versions):
                self.pk_index.remove(v, slot.row_id)
        for idx in self.indexes_by_name.values():
            ci = idx.col_idx
            v = removed_values[ci]
            if v is not None and not any(ver.values[ci] == v for ver in slot.versions):
                idx.remove(v, slot.row_id)

    def snapshot_slots(self) -> list[RowSlot]:
        with self.meta_lock:
            return list(self.rows.values())

    def get_slots_by_ids(self, row_ids: set[int]) -> list[RowSlot]:
        with self.meta_lock:
            rows = self.rows
            return [rows[rid] for rid in row_ids if rid in rows]

    def lookup_index_candidates(self, col_name: str, val: Any) -> set[int] | None:
        """Return candidate row_ids if `col_name` has an index, else None."""
        with self.meta_lock:
            idx = self.indexes_by_col.get(col_name)
            if idx is None:
                return None
            return idx.lookup(val)

    # ------------------------------------------------------------------
    # Direct Recovery Helpers (WAL replay before concurrent access)
    # ------------------------------------------------------------------

    def replay_insert(self, row_id: int, values: tuple[Any, ...]) -> None:
        ver = RowVersion(values, xmin=0, xmax=None)
        slot = RowSlot(row_id, ver)
        self.rows[row_id] = slot
        if row_id >= self._next_row_id:
            self._next_row_id = row_id + 1
        self.index_version(row_id, values)

    def replay_update(self, row_id: int, new_values: tuple[Any, ...]) -> None:
        slot = self.rows.get(row_id)
        if slot is None:
            self.replay_insert(row_id, new_values)
            return
        old_values = slot.versions[-1].values if slot.versions else None
        slot.versions = [RowVersion(new_values, xmin=0, xmax=None)]
        if old_values is not None:
            self.unindex_version_if_unused(slot, old_values)
        self.index_version(row_id, new_values)

    def replay_delete(self, row_id: int) -> None:
        slot = self.rows.pop(row_id, None)
        if slot is not None:
            old_versions = slot.versions
            slot.versions = []
            for ver in old_versions:
                self.unindex_version_if_unused(slot, ver.values)
