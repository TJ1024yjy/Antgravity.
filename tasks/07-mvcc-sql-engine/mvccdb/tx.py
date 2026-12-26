from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from mvccdb.ast_nodes import Expr
    from mvccdb.storage import RowSlot, Table, Version


@dataclass(slots=True)
class UndoEntry:
    kind: str                    # 'ins', 'upd', 'del', 'create_table', 'create_index'
    table: Table | None = None
    rid: int = -1
    slot: RowSlot | None = None
    prev_version: Version | None = None
    old_data: tuple | None = None
    new_data: tuple | None = None
    meta: Any = None             # index name or table name for DDL


@dataclass(slots=True)
class Savepoint:
    name: str
    undo_len: int


class Transaction:
    __slots__ = (
        "tx_id",
        "begin_ts",
        "commit_ts",
        "isolation_level",
        "explicit",
        "undo_log",
        "savepoints",
        "siread_predicates",
        "ssi_writes",
        "in_conflict",
        "out_conflict",
        "committed_in_rw",
        "committed_out_rw",
        "ssi_tracked",
    )

    def __init__(
        self,
        tx_id: int,
        begin_ts: int,
        isolation_level: str = "SNAPSHOT",
        explicit: bool = False,
    ):
        self.tx_id = tx_id
        self.begin_ts = begin_ts
        # None = active, -1 = aborted, >0 = committed at commit_ts
        self.commit_ts: int | None = None
        self.isolation_level = isolation_level
        self.explicit = explicit
        self.undo_log: list[UndoEntry] = []
        self.savepoints: list[Savepoint] = []
        # SSI tracking
        self.siread_predicates: list[tuple[int, Expr | None]] = []
        self.ssi_writes: list[tuple[int, tuple | None, tuple | None]] = []
        self.in_conflict: set[int] = set()
        self.out_conflict: set[int] = set()
        self.committed_in_rw: bool = False
        self.committed_out_rw: bool = False
        self.ssi_tracked: bool = isolation_level == "SERIALIZABLE"
