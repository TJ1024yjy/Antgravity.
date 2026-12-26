from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
import threading

from mvccdb._sql import (
    NullOrderKey,
    Parser,
    eval_expr,
    expr_has_col,
    has_agg,
    pred_true,
    split_conjuncts,
)
from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# ===========================================================================
# MVCC storage structures
# ===========================================================================

class VersionRec:
    __slots__ = ("values", "commit_seq", "deleted")

    def __init__(self, values, commit_seq: int, deleted: bool = False):
        self.values = values
        self.commit_seq = commit_seq
        self.deleted = deleted


class IndexInfo:
    __slots__ = ("name", "col_names", "col_indices", "buckets", "pk")

    def __init__(self, name: str, col_names: list[str], col_indices: list[int], pk: bool = False):
        self.name = name
        self.col_names = col_names
        self.col_indices = col_indices
        self.buckets: dict = {}
        self.pk = pk


class Table:
    def __init__(self, name: str, cols: list[dict]):
        self.name = name
        self.columns = [c["name"] for c in cols]
        self.col_index = {c: i for i, c in enumerate(self.columns)}
        self.types = [c["type"] for c in cols]
        self.notnull = {i for i, c in enumerate(cols) if c["notnull"]}
        self.pk_cols = [i for i, c in enumerate(cols) if c["primary"]]
        self.pk_col = self.pk_cols[0] if len(self.pk_cols) == 1 else None
        self.versions: dict[int, list[VersionRec]] = {}
        self.all_row_ids: dict[int, None] = {}
        self.pk_map: dict = {}
        self.pk_hist: dict = {}
        self.row_pk_of: dict[int, object] = {}
        self.indexes: dict[str, IndexInfo] = {}

    def latest_committed(self, row_id: int) -> VersionRec | None:
        lst = self.versions.get(row_id)
        return lst[-1] if lst else None

    def visible_at(self, row_id: int, snapshot_commit: int):
        lst = self.versions.get(row_id)
        if not lst:
            return None
        lo, hi = 0, len(lst) - 1
        ans = -1
        while lo <= hi:
            mid = (lo + hi) // 2
            if lst[mid].commit_seq <= snapshot_commit:
                ans = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if ans < 0:
            return None
        v = lst[ans]
        return None if v.deleted else v.values

    def make_col_map(self, alias: str | None = None) -> dict:
        m = {}
        prefix = (alias or self.name).lower()
        for i, c in enumerate(self.columns):
            m.setdefault(c, i)
            m[(prefix, c)] = i
            m[(self.name, c)] = i
        return m


def _build_index_info(idx_name: str, table: Table, col_names: list[str], populate: bool = True) -> IndexInfo:
    cis = []
    for c in col_names:
        if c not in table.col_index:
            raise DatabaseError(f"Unknown column {c} in CREATE INDEX")
        cis.append(table.col_index[c])
    is_pk = len(cis) == 1 and cis[0] == table.pk_col
    idx = IndexInfo(idx_name, list(col_names), cis, is_pk)
    if populate and not is_pk:
        for rid, lst in table.versions.items():
            v = lst[-1]
            if not v.deleted and v.values[cis[0]] is not None:
                idx.buckets.setdefault(v.values[cis[0]], set()).add(rid)
    return idx


# ===========================================================================
# Transaction context
# ===========================================================================

class TxContext:
    __slots__ = (
        "tx_id", "isolation", "snapshot_commit", "savepoints",
        "inserted", "updated", "deleted", "locked_rows",
        "read_preds", "write_details", "commit_seq", "committed",
        "created_tables", "created_indexes", "wal_ddl",
    )

    def __init__(self, tx_id: int, isolation: str, snapshot_commit: int):
        self.tx_id = tx_id
        self.isolation = isolation
        self.snapshot_commit = snapshot_commit
        self.savepoints: list[tuple] = []
        self.inserted: dict[str, dict[int, tuple]] = {}
        self.updated: dict[str, dict[int, tuple]] = {}
        self.deleted: dict[str, set[int]] = {}
        self.locked_rows: set[int] = set()
        self.read_preds: list[tuple] = []  # (tname, where_ast, col_map)
        self.write_details: dict[str, dict[int, tuple]] = {}  # tname -> {row_id: (old_vals, new_vals)}
        self.commit_seq: int | None = None
        self.committed = False
        self.created_tables: list[str] = []
        self.created_indexes: list[tuple[str, str]] = []  # (tname, idx_name)
        self.wal_ddl: list[dict] = []

    def snapshot_state(self):
        return (
            {t: d.copy() for t, d in self.inserted.items()},
            {t: d.copy() for t, d in self.updated.items()},
            {t: s.copy() for t, s in self.deleted.items()},
            list(self.read_preds),
            {t: d.copy() for t, d in self.write_details.items()},
            list(self.wal_ddl),
            list(self.created_tables),
            list(self.created_indexes),
        )

    def restore_state(self, snap) -> None:
        self.inserted = {t: d.copy() for t, d in snap[0].items()}
        self.updated = {t: d.copy() for t, d in snap[1].items()}
        self.deleted = {t: s.copy() for t, s in snap[2].items()}
        self.read_preds = list(snap[3])
        self.write_details = {t: d.copy() for t, d in snap[4].items()}
        self.wal_ddl = list(snap[5])
        self.created_tables = list(snap[6])
        self.created_indexes = list(snap[7])


# ===========================================================================
# Database
# ===========================================================================

class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._tables: dict[str, Table] = {}
        self._next_tx_id = 1
        self._next_row_id = 1
        self._commit_counter = 0

        self._commit_lock = threading.Lock()
        self._catalog_lock = threading.RLock()
        self._lmgr_cond = threading.Condition(threading.Lock())
        self._row_locks: dict[int, int] = {}
        self._wfg: dict[int, set[int]] = {}
        self._active_txs: dict[int, TxContext] = {}
        self._committed_serializable: list[TxContext] = []
        self._conns: list[Connection] = []
        self._closed = False

        self._wal_file = None
        if wal_path is not None:
            parent = os.path.dirname(os.path.abspath(wal_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            self._recover_wal(wal_path)
            self._wal_file = open(wal_path, "a", encoding="utf-8")

    # ------------------------- Lifecycle -------------------------

    def connect(self) -> "Connection":
        if self._closed:
            raise DatabaseError("Database is closed")
        c = Connection(self)
        self._conns.append(c)
        return c

    def close(self) -> None:
        if self._closed:
            return
        for c in list(self._conns):
            try:
                c.close()
            except Exception:
                pass
        self._closed = True
        if self._wal_file is not None:
            try:
                self._wal_file.flush()
                self._wal_file.close()
            except OSError:
                pass
            self._wal_file = None

    # ------------------------- Allocation & locks -------------------------

    def _alloc_tx_id(self) -> int:
        with self._commit_lock:
            tid = self._next_tx_id
            self._next_tx_id += 1
            return tid

    def _alloc_row_id(self) -> int:
        with self._commit_lock:
            rid = self._next_row_id
            self._next_row_id += 1
            return rid

    def _register_tx(self, tx: TxContext) -> None:
        with self._lmgr_cond:
            self._active_txs[tx.tx_id] = tx

    def _release_tx_locks(self, tx: TxContext) -> None:
        with self._lmgr_cond:
            for rid in list(tx.locked_rows):
                if self._row_locks.get(rid) == tx.tx_id:
                    del self._row_locks[rid]
            tx.locked_rows.clear()
            self._wfg.pop(tx.tx_id, None)
            for k in list(self._wfg.keys()):
                self._wfg[k].discard(tx.tx_id)
                if not self._wfg[k]:
                    del self._wfg[k]
            self._lmgr_cond.notify_all()

    def _abort_tx(self, tx: TxContext) -> None:
        self._release_tx_locks(tx)
        with self._lmgr_cond:
            self._active_txs.pop(tx.tx_id, None)
        for tname in tx.created_tables:
            self._tables.pop(tname, None)
        for tname, idx_name in tx.created_indexes:
            tbl = self._tables.get(tname)
            if tbl is not None:
                tbl.indexes.pop(idx_name, None)
        tx.inserted.clear()
        tx.updated.clear()
        tx.deleted.clear()
        tx.savepoints.clear()

    def _wfg_path_exists(self, start: int, target: int, active_holders: set[int]) -> bool:
        stack = [start]
        visited = {start}
        while stack:
            cur = stack.pop()
            if cur == target:
                return True
            for nxt in self._wfg.get(cur, ()):
                if nxt == target:
                    return True
                if nxt in active_holders and nxt not in visited:
                    visited.add(nxt)
                    stack.append(nxt)
        return False

    def _acquire_row_lock(self, row_id: int, tx: TxContext) -> None:
        with self._lmgr_cond:
            while True:
                holder = self._row_locks.get(row_id)
                if holder is None or holder == tx.tx_id:
                    self._row_locks[row_id] = tx.tx_id
                    tx.locked_rows.add(row_id)
                    self._wfg.pop(tx.tx_id, None)
                    return
                self._wfg[tx.tx_id] = {holder}
                active_holders = set(self._row_locks.values())
                if self._wfg_path_exists(holder, tx.tx_id, active_holders):
                    self._wfg.pop(tx.tx_id, None)
                    raise DeadlockError(f"Deadlock detected: transaction {tx.tx_id} aborted")
                self._lmgr_cond.wait(timeout=0.05)

    # ------------------------- Visibility -------------------------

    def _visible_rows_for_tx(self, table: Table, tx: TxContext, snapshot_commit: int, candidates=None):
        tname = table.name
        own_ins = tx.inserted.get(tname, {}) if tx is not None else {}
        own_upd = tx.updated.get(tname, {}) if tx is not None else {}
        own_del = tx.deleted.get(tname, set()) if tx is not None else set()

        cand_list = list(candidates) if candidates is not None else list(table.all_row_ids.keys())
        for rid in cand_list:
            if rid in own_del:
                continue
            if rid in own_upd:
                yield rid, own_upd[rid]
            else:
                vals = table.visible_at(rid, snapshot_commit)
                if vals is not None:
                    yield rid, vals
        for rid, vals in own_ins.items():
            yield rid, vals

    def _index_candidates(self, table: Table, where_expr):
        if where_expr is None:
            return None
        for c in split_conjuncts(where_expr):
            if c[0] != "cmp" or c[1] != "=":
                continue
            l, r = c[2], c[3]
            col_name = None
            val_node = None
            if l[0] == "col" and l[1] is None:
                col_name, val_node = l[2], r
            elif r[0] == "col" and r[1] is None:
                col_name, val_node = r[2], l
            if col_name is None or col_name not in table.col_index or expr_has_col(val_node):
                continue
            val = eval_expr(val_node, (), {}, None)
            if val is None:
                return set()
            ci = table.col_index[col_name]
            if ci == table.pk_col and table.pk_col is not None:
                # Use historical PK buckets (not latest-only pk_map) so MVCC snapshots
                # still find rows whose PK was deleted or changed after the snapshot.
                return set(table.pk_hist.get(val, ()))
            for idx in table.indexes.values():
                if not idx.pk and idx.col_indices == [ci]:
                    bucket = idx.buckets.get(val)
                    return set(bucket) if bucket else set()
        return None

    # ------------------------- Commit & WAL -------------------------

    def _write_wal_commit(self, tx: TxContext, commit_seq: int) -> None:
        if self._wal_file is None:
            return
        ops = list(tx.wal_ddl)
        for tname, rows in tx.inserted.items():
            for rid, vals in rows.items():
                ops.append({"k": "ins", "t": tname, "rid": rid, "v": list(vals), "cs": commit_seq})
        for tname, rows in tx.updated.items():
            for rid, vals in rows.items():
                ops.append({"k": "upd", "t": tname, "rid": rid, "v": list(vals), "cs": commit_seq})
        for tname, rids in tx.deleted.items():
            for rid in rids:
                ops.append({"k": "del", "t": tname, "rid": rid, "cs": commit_seq})
        if not ops:
            return
        line = json.dumps({"cs": commit_seq, "ops": ops}, separators=(",", ":")) + "\n"
        self._wal_file.write(line)
        self._wal_file.flush()

    def _commit_tx(self, tx: TxContext) -> None:
        try:
            with self._commit_lock:
                # 1. Write-write first-committer-wins.
                for tname, rows in tx.updated.items():
                    table = self._tables[tname]
                    for rid in rows:
                        latest = table.latest_committed(rid)
                        if latest is not None and latest.commit_seq > tx.snapshot_commit:
                            raise SerializationError(f"Write-write conflict on row {rid} in table {tname}")
                for tname, rids in tx.deleted.items():
                    table = self._tables[tname]
                    for rid in rids:
                        latest = table.latest_committed(rid)
                        if latest is not None and latest.commit_seq > tx.snapshot_commit:
                            raise SerializationError(f"Write-delete conflict on row {rid} in table {tname}")

                # 2. PRIMARY KEY uniqueness.
                touched_tables = set(tx.inserted) | set(tx.updated)
                for tname in touched_tables:
                    table = self._tables[tname]
                    if table.pk_col is not None:
                        new_pk_owner: dict = {}
                        for rid in list(tx.inserted.get(tname, {})) + list(tx.updated.get(tname, {})):
                            if rid in tx.deleted.get(tname, set()):
                                continue
                            vals = tx.inserted.get(tname, {}).get(rid)
                            if vals is None:
                                vals = tx.updated.get(tname, {}).get(rid)
                            pk_val = vals[table.pk_col]
                            if pk_val in new_pk_owner and new_pk_owner[pk_val] != rid:
                                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")
                            new_pk_owner[pk_val] = rid
                            owner = table.pk_map.get(pk_val)
                            if owner is not None and owner != rid and owner not in new_pk_owner.values():
                                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")

                # 3. SSI write-skew protection.
                if tx.isolation == "SERIALIZABLE":
                    self._check_ssi(tx)

                # 4. WAL record before applying to memory.
                next_cs = self._commit_counter + 1
                self._write_wal_commit(tx, next_cs)

                # 5. Apply committed changes, publishing commit counter LAST.
                for tname, rows in tx.inserted.items():
                    table = self._tables[tname]
                    for rid, vals in rows.items():
                        table.versions.setdefault(rid, []).append(VersionRec(tuple(vals), next_cs, False))
                        table.all_row_ids.setdefault(rid, None)
                        self._index_insert_row(table, rid, vals)
                for tname, rows in tx.updated.items():
                    table = self._tables[tname]
                    for rid, vals in rows.items():
                        table.versions.setdefault(rid, []).append(VersionRec(tuple(vals), next_cs, False))
                        self._index_insert_row(table, rid, vals)
                for tname, rids in tx.deleted.items():
                    table = self._tables[tname]
                    for rid in rids:
                        table.versions.setdefault(rid, []).append(VersionRec(None, next_cs, True))
                        self._remove_pk_map_entry(table, rid)

                if tx.inserted or tx.updated or tx.deleted or tx.wal_ddl:
                    self._commit_counter = next_cs

                tx.commit_seq = next_cs
                tx.committed = True
                if tx.isolation == "SERIALIZABLE":
                    self._committed_serializable.append(tx)
        finally:
            self._release_tx_locks(tx)
            with self._lmgr_cond:
                self._active_txs.pop(tx.tx_id, None)

    def _remove_pk_map_entry(self, table: Table, row_id: int) -> None:
        old_pk = table.row_pk_of.pop(row_id, None)
        if old_pk is not None and table.pk_map.get(old_pk) == row_id:
            del table.pk_map[old_pk]

    def _index_insert_row(self, table: Table, row_id: int, vals: tuple) -> None:
        if table.pk_col is not None:
            pk_val = vals[table.pk_col]
            self._remove_pk_map_entry(table, row_id)
            table.pk_map[pk_val] = row_id
            table.row_pk_of[row_id] = pk_val
            table.pk_hist.setdefault(pk_val, set()).add(row_id)
        for idx in table.indexes.values():
            if not idx.pk and len(idx.col_indices) == 1:
                v = vals[idx.col_indices[0]]
                if v is not None:
                    idx.buckets.setdefault(v, set()).add(row_id)

    def _check_ssi(self, tx: TxContext) -> None:
        with self._lmgr_cond:
            active_serializable = [
                t for t in self._active_txs.values()
                if t.isolation == "SERIALIZABLE" and t.tx_id != tx.tx_id
            ]
        candidates_u = list(active_serializable)
        for u in self._committed_serializable:
            if u.commit_seq is not None and u.commit_seq > tx.snapshot_commit and u.tx_id != tx.tx_id:
                candidates_u.append(u)

        for u in candidates_u:
            u_to_t = _predicates_affected(u.read_preds, tx.write_details)
            t_to_u = _predicates_affected(tx.read_preds, u.write_details)
            if u_to_t and t_to_u and (u.committed or u.commit_seq is not None):
                raise SerializationError("Serializable write-skew anomaly detected")

    def _recover_wal(self, path: str) -> None:
        if not os.path.exists(path):
            return
        records = []
        valid_bytes = 0
        with open(path, "rb") as f:
            for raw_line in f:
                if not raw_line.endswith(b"\n"):
                    break  # torn tail: partial write not terminated by newline
                stripped = raw_line.strip()
                if stripped:
                    try:
                        rec = json.loads(stripped.decode("utf-8"))
                        if not (isinstance(rec, dict) and "ops" in rec and "cs" in rec):
                            break
                        records.append(rec)
                    except Exception:
                        break
                valid_bytes += len(raw_line)
        # Truncate any torn partial tail so subsequent appends start on a clean boundary.
        if os.path.getsize(path) > valid_bytes:
            with open(path, "r+b") as f:
                f.truncate(valid_bytes)
                f.flush()
        for rec in records:
            cs = int(rec["cs"])
            for op in rec["ops"]:
                k = op["k"]
                if k == "ddl_table":
                    tname = op["t"]
                    if tname not in self._tables:
                        tbl = Table(tname, op["cols"])
                        pk_cis = tbl.pk_cols
                        if pk_cis:
                            pk_idx = IndexInfo("__pk_" + tname, [tbl.columns[pk_cis[0]]], [pk_cis[0]], True)
                            tbl.indexes[pk_idx.name] = pk_idx
                        self._tables[tname] = tbl
                elif k == "ddl_index":
                    tname = op["t"]
                    table = self._tables.get(tname)
                    if table is not None and op["idx"] not in table.indexes:
                        table.indexes[op["idx"]] = _build_index_info(op["idx"], table, op["cols"], populate=False)
                elif k == "ins":
                    table = self._tables[op["t"]]
                    rid = int(op["rid"])
                    table.versions.setdefault(rid, []).append(VersionRec(tuple(op["v"]), cs, False))
                    table.all_row_ids.setdefault(rid, None)
                    if rid >= self._next_row_id:
                        self._next_row_id = rid + 1
                elif k == "upd":
                    table = self._tables[op["t"]]
                    rid = int(op["rid"])
                    table.versions.setdefault(rid, []).append(VersionRec(tuple(op["v"]), cs, False))
                    if rid >= self._next_row_id:
                        self._next_row_id = rid + 1
                elif k == "del":
                    table = self._tables[op["t"]]
                    rid = int(op["rid"])
                    table.versions.setdefault(rid, []).append(VersionRec(None, cs, True))
            if cs > self._commit_counter:
                self._commit_counter = cs

        for table in self._tables.values():
            for rid, lst in table.versions.items():
                v = lst[-1]
                if not v.deleted:
                    self._index_insert_row(table, rid, v.values)


# ---------------------------------------------------------------------------
# SSI helpers
# ---------------------------------------------------------------------------

def _predicates_affected(read_preds: list, write_details: dict) -> bool:
    if not read_preds or not write_details:
        return False
    for tname, where_ast, cmap in read_preds:
        wr_map = write_details.get(tname)
        if not wr_map:
            continue
        if where_ast is None:
            return True
        for old_vals, new_vals in wr_map.values():
            try:
                if old_vals is not None and eval_expr(where_ast, old_vals, cmap) is True:
                    return True
                if new_vals is not None and eval_expr(where_ast, new_vals, cmap) is True:
                    return True
            except Exception:
                continue
    return False


# ===========================================================================
# Connection
# ===========================================================================

class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._tx: TxContext | None = None
        self._closed = False
        self._exec_lock = threading.RLock()

    def close(self) -> None:
        with self._exec_lock:
            if self._closed:
                return
            if self._tx is not None:
                self._db._abort_tx(self._tx)
                self._tx = None
            self._closed = True

    def execute(self, sql: str) -> QueryResult:
        if not isinstance(sql, str):
            raise SyntaxErrorDB("SQL must be a string")
        with self._exec_lock:
            if self._closed:
                raise DatabaseError("Connection is closed")
            if self._db._closed:
                raise DatabaseError("Database is closed")
            stmt = Parser(sql).parse_statement()
            return self._run_statement(stmt)

    # ------------------------- Tx control -------------------------

    def _begin(self, iso: str) -> None:
        if self._tx is not None:
            raise DatabaseError("Transaction already in progress")
        tx_id = self._db._alloc_tx_id()
        tx = TxContext(tx_id, iso, self._db._commit_counter)
        self._db._register_tx(tx)
        self._tx = tx

    def _require_tx(self) -> TxContext:
        if self._tx is None:
            raise DatabaseError("No active transaction")
        return self._tx

    def _run_statement(self, stmt) -> QueryResult:
        kind = stmt[0]
        if kind == "begin":
            self._begin(stmt[1])
            return QueryResult()
        if kind == "commit":
            tx = self._require_tx()
            try:
                self._db._commit_tx(tx)
            except Exception:
                self._db._abort_tx(tx)
                self._tx = None
                raise
            self._tx = None
            return QueryResult()
        if kind == "rollback":
            tx = self._require_tx()
            self._db._abort_tx(tx)
            self._tx = None
            return QueryResult()
        if kind == "savepoint":
            tx = self._require_tx()
            tx.savepoints.append((stmt[1], tx.snapshot_state()))
            return QueryResult()
        if kind == "rollback_to":
            tx = self._require_tx()
            self._rollback_to_sp(tx, stmt[1])
            return QueryResult()
        if kind == "release":
            tx = self._require_tx()
            found_idx = None
            for i in range(len(tx.savepoints) - 1, -1, -1):
                if tx.savepoints[i][0] == stmt[1]:
                    found_idx = i
                    break
            if found_idx is None:
                raise DatabaseError(f"Unknown savepoint: {stmt[1]}")
            del tx.savepoints[found_idx:]
            return QueryResult()

        # Read-only SELECT in autocommit mode needs no registration or commit lock.
        if kind == "select" and self._tx is None:
            tx = TxContext(0, "SI", self._db._commit_counter)
            if not stmt[11]:
                return self._exec_select(stmt, tx)
            # SELECT ... FOR UPDATE in autocommit: lock, read, release immediately.
            tx_id = self._db._alloc_tx_id()
            tx.tx_id = tx_id
            self._db._register_tx(tx)
            try:
                return self._exec_select(stmt, tx)
            finally:
                self._db._release_tx_locks(tx)
                with self._db._lmgr_cond:
                    self._db._active_txs.pop(tx.tx_id, None)

        explicit = self._tx is not None
        if explicit:
            tx = self._tx
        else:
            tx = TxContext(self._db._alloc_tx_id(), "SI", self._db._commit_counter)
            if kind != "select":
                self._db._register_tx(tx)

        pre_snap = tx.snapshot_state() if kind in ("insert", "update", "delete") else None

        try:
            if kind == "create_table":
                res = self._exec_create_table(stmt[1], stmt[2], tx)
            elif kind == "create_index":
                res = self._exec_create_index(stmt[1], stmt[2], stmt[3], tx)
            elif kind == "insert":
                res = self._exec_insert(stmt, tx)
            elif kind == "select":
                res = self._exec_select(stmt, tx)
            elif kind == "update":
                res = self._exec_update(stmt, tx)
            elif kind == "delete":
                res = self._exec_delete(stmt, tx)
            else:
                raise SyntaxErrorDB(f"Unsupported statement kind: {kind}")

            if not explicit:
                self._db._commit_tx(tx)
            return res
        except SerializationError:
            if self._tx is tx:
                self._tx = None
            self._db._abort_tx(tx)
            raise
        except Exception:
            if not explicit:
                self._db._abort_tx(tx)
            else:
                if pre_snap is not None:
                    # Also clean DDL created during failed statement (none for DML).
                    tx.restore_state(pre_snap)
            raise

    def _rollback_to_sp(self, tx: TxContext, name: str) -> None:
        found_idx = None
        for i in range(len(tx.savepoints) - 1, -1, -1):
            if tx.savepoints[i][0] == name:
                found_idx = i
                break
        if found_idx is None:
            raise DatabaseError(f"Unknown savepoint: {name}")
        snap = tx.savepoints[found_idx][1]
        # Undo DDL created after savepoint.
        for tname in tx.created_tables[len(snap[6]):]:
            self._db._tables.pop(tname, None)
        for tname, idx_name in tx.created_indexes[len(snap[7]):]:
            tbl = self._db._tables.get(tname)
            if tbl is not None:
                tbl.indexes.pop(idx_name, None)
        tx.restore_state(snap)
        del tx.savepoints[found_idx + 1:]

    # ------------------------- DDL -------------------------

    def _exec_create_table(self, tname: str, cols: list[dict], tx: TxContext) -> QueryResult:
        names = [c["name"] for c in cols]
        if len(set(names)) != len(names):
            raise DatabaseError(f"Duplicate column name in table {tname}")
        with self._db._catalog_lock:
            if tname in self._db._tables:
                raise DatabaseError(f"Table already exists: {tname}")
            table = Table(tname, cols)
            self._db._tables[tname] = table
            if table.pk_cols:
                pci = table.pk_cols[0]
                pk_idx = IndexInfo("__pk_" + tname, [table.columns[pci]], [pci], True)
                table.indexes[pk_idx.name] = pk_idx
            tx.created_tables.append(tname)
            tx.wal_ddl.append({"k": "ddl_table", "t": tname, "cols": cols})
        return QueryResult()

    def _exec_create_index(self, idx_name: str, tname: str, col_names: list[str], tx: TxContext) -> QueryResult:
        with self._db._catalog_lock:
            table = self._db._tables.get(tname)
            if table is None:
                raise DatabaseError(f"Unknown table: {tname}")
            if idx_name in table.indexes:
                raise DatabaseError(f"Index already exists: {idx_name}")
            idx = _build_index_info(idx_name, table, col_names)
            table.indexes[idx_name] = idx
            tx.created_indexes.append((tname, idx_name))
            tx.wal_ddl.append({"k": "ddl_index", "t": tname, "idx": idx_name, "cols": list(col_names)})
        return QueryResult()

    # ------------------------- DML -------------------------

    def _validate_row(self, table: Table, vals: tuple) -> None:
        for ci in table.notnull:
            if vals[ci] is None:
                raise DatabaseError(f"NOT NULL constraint violated on column {table.columns[ci]}")

    def _record_write_detail(self, tx: TxContext, tname: str, rid: int, old_vals, new_vals) -> None:
        wr = tx.write_details.setdefault(tname, {})
        if rid in wr:
            wr[rid] = (wr[rid][0], new_vals)
        else:
            wr[rid] = (old_vals, new_vals)

    def _record_pred_read(self, tx: TxContext, tname: str, where_ast, col_map: dict) -> None:
        if tx.isolation == "SERIALIZABLE":
            tx.read_preds.append((tname, where_ast, dict(col_map)))

    def _check_pk_statement(self, table: Table, tx: TxContext, pk_val, exclude_rid) -> None:
        """Fast pre-check for PRIMARY KEY uniqueness; commit-time check is authoritative."""
        tname = table.name
        own_del = tx.deleted.get(tname, set())
        own_ins = tx.inserted.get(tname, {})
        own_upd = tx.updated.get(tname, {})
        owner = table.pk_map.get(pk_val)
        if owner is not None and owner != exclude_rid and owner not in own_del:
            cur_owner_vals = own_upd.get(owner)
            if cur_owner_vals is None or cur_owner_vals[table.pk_col] == pk_val:
                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")
        for rid, rvals in own_ins.items():
            if rid != exclude_rid and rvals[table.pk_col] == pk_val:
                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")
        for rid, rvals in own_upd.items():
            if rid != exclude_rid and rid not in own_ins and rvals[table.pk_col] == pk_val:
                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")

    def _exec_insert(self, stmt, tx: TxContext) -> QueryResult:
        _, tname, col_names, row_exprs = stmt
        table = self._db._tables.get(tname)
        if table is None:
            raise DatabaseError(f"Unknown table: {tname}")
        ncols = len(table.columns)
        if col_names is not None:
            cis = []
            for cn in col_names:
                if cn not in table.col_index:
                    raise DatabaseError(f"Unknown column {cn} in INSERT into {tname}")
                cis.append(table.col_index[cn])
        else:
            cis = list(range(ncols))

        count = 0
        for exprs in row_exprs:
            if len(exprs) != len(cis):
                raise DatabaseError("Column count mismatch in INSERT")
            vals = [None] * ncols
            for ci, ex in zip(cis, exprs):
                vals[ci] = eval_expr(ex, (), {}, None)
            tvals = tuple(vals)
            self._validate_row(table, tvals)
            if table.pk_col is not None:
                pk_val = tvals[table.pk_col]
                self._check_pk_statement(table, tx, pk_val, exclude_rid=None)
            rid = self._db._alloc_row_id()
            tx.inserted.setdefault(tname, {})[rid] = tvals
            self._record_write_detail(tx, tname, rid, None, tvals)
            count += 1
        return QueryResult(rowcount=count)

    def _exec_update(self, stmt, tx: TxContext) -> QueryResult:
        _, tname, alias, assignments, where = stmt
        table = self._db._tables.get(tname)
        if table is None:
            raise DatabaseError(f"Unknown table: {tname}")
        col_map = table.make_col_map(alias or table.name)
        for i, cn in enumerate(table.columns):
            col_map.setdefault(cn, i)

        candidates = self._db._index_candidates(table, where)
        matched = [
            (rid, vals)
            for rid, vals in self._db._visible_rows_for_tx(table, tx, tx.snapshot_commit, candidates)
            if pred_true(where, vals, col_map)
        ]
        self._record_pred_read(tx, tname, where, col_map)

        for cn, _ in assignments:
            if cn not in table.col_index:
                raise DatabaseError(f"Unknown column {cn} in UPDATE")

        updated_count = 0
        for rid, _ in matched:
            self._db._acquire_row_lock(rid, tx)
            latest = table.latest_committed(rid)
            if latest is not None and latest.commit_seq > tx.snapshot_commit:
                raise SerializationError(f"Write-write conflict on row {rid} in table {tname}")

            # Fetch latest own/snapshot values after lock acquisition.
            cur_vals = None
            for rr, vv in self._db._visible_rows_for_tx(table, tx, tx.snapshot_commit, [rid]):
                if rr == rid:
                    cur_vals = vv
                    break
            if cur_vals is None:
                continue

            new_list = list(cur_vals)
            for cn, expr in assignments:
                ci = table.col_index[cn]
                new_list[ci] = eval_expr(expr, cur_vals, col_map, None)
            new_vals = tuple(new_list)
            self._validate_row(table, new_vals)

            if table.pk_col is not None:
                self._check_pk_statement(table, tx, new_vals[table.pk_col], exclude_rid=rid)

            if rid in tx.inserted.get(tname, {}):
                # Old committed values for SSI should stay original None (inserted by us).
                self._record_write_detail(tx, tname, rid, None, new_vals)
                tx.inserted[tname][rid] = new_vals
            else:
                self._record_write_detail(tx, tname, rid, cur_vals, new_vals)
                tx.updated.setdefault(tname, {})[rid] = new_vals
            updated_count += 1

        return QueryResult(rowcount=updated_count)

    def _exec_delete(self, stmt, tx: TxContext) -> QueryResult:
        _, tname, where = stmt
        table = self._db._tables.get(tname)
        if table is None:
            raise DatabaseError(f"Unknown table: {tname}")
        col_map = table.make_col_map()
        candidates = self._db._index_candidates(table, where)
        matched = [
            (rid, vals)
            for rid, vals in self._db._visible_rows_for_tx(table, tx, tx.snapshot_commit, candidates)
            if pred_true(where, vals, col_map)
        ]
        self._record_pred_read(tx, tname, where, col_map)

        deleted_count = 0
        for rid, old_vals in matched:
            self._db._acquire_row_lock(rid, tx)
            latest = table.latest_committed(rid)
            if latest is not None and latest.commit_seq > tx.snapshot_commit:
                raise SerializationError(f"Write-delete conflict on row {rid} in table {tname}")

            if rid in tx.inserted.get(tname, {}):
                del tx.inserted[tname][rid]
                self._record_write_detail(tx, tname, rid, None, None)
            else:
                tx.deleted.setdefault(tname, set()).add(rid)
                tx.updated.get(tname, {}).pop(rid, None)
                self._record_write_detail(tx, tname, rid, old_vals, None)
            deleted_count += 1
        return QueryResult(rowcount=deleted_count)

    # ------------------------- SELECT -------------------------

    def _exec_select(self, stmt, tx: TxContext) -> QueryResult:
        _, distinct, items, from_clause, joins, where, group_by, having, order_by, limit_e, offset_e, for_update = stmt

        _, base_tname, base_alias = from_clause
        base_table = self._db._tables.get(base_tname)
        if base_table is None:
            raise DatabaseError(f"Unknown table: {base_tname}")

        base_candidates = self._db._index_candidates(base_table, where) if not joins else None
        base_col_map = base_table.make_col_map(base_alias)
        if not joins:
            self._record_pred_read(tx, base_tname, where, base_col_map)

        col_map: dict = dict(base_col_map)
        col_entries = [(base_alias, base_tname, cn) for cn in base_table.columns]
        cur_width = len(base_table.columns)

        rows_env = [vals for _, vals in self._db._visible_rows_for_tx(base_table, tx, tx.snapshot_commit, base_candidates)]

        for kind, j_tname, j_alias, on in joins:
            j_table = self._db._tables.get(j_tname)
            if j_table is None:
                raise DatabaseError(f"Unknown table: {j_tname}")
            right_rows = [vals for _, vals in self._db._visible_rows_for_tx(j_table, tx, tx.snapshot_commit, None)]
            new_map = dict(col_map)
            for i, cn in enumerate(j_table.columns):
                pos = cur_width + i
                new_map.setdefault(cn, pos)
                new_map[(j_alias, cn)] = pos
                new_map[(j_tname, cn)] = pos

            if kind == "cross":
                combined = [lrow + rrow for lrow in rows_env for rrow in right_rows]
            else:
                combined = []
                right_ref = None
                left_ref = None
                if on is not None and on[0] == "cmp" and on[1] == "=" and on[2][0] == "col" and on[3][0] == "col":
                    if on[2][1] in (j_alias, j_tname):
                        right_ref, left_ref = on[2], on[3]
                    elif on[3][1] in (j_alias, j_tname):
                        right_ref, left_ref = on[3], on[2]
                if right_ref is not None:
                    r_col_idx = j_table.col_index.get(right_ref[2])
                    if r_col_idx is not None:
                        hash_tbl: dict = {}
                        for rrow in right_rows:
                            k = rrow[r_col_idx]
                            if k is not None:
                                hash_tbl.setdefault(k, []).append(rrow)
                        for lrow in rows_env:
                            lk = eval_expr(left_ref, lrow, col_map, None)
                            matched_any = False
                            if lk is not None:
                                for rrow in hash_tbl.get(lk, ()):
                                    cand = lrow + rrow
                                    if pred_true(on, cand, new_map):
                                        combined.append(cand)
                                        matched_any = True
                            if not matched_any and kind == "left":
                                combined.append(lrow + (None,) * len(j_table.columns))
                    else:
                        combined = _nested_loop_join(rows_env, right_rows, kind, on, new_map, len(j_table.columns))
                else:
                    combined = _nested_loop_join(rows_env, right_rows, kind, on, new_map, len(j_table.columns))

            rows_env = combined
            col_map = new_map
            cur_width += len(j_table.columns)
            col_entries.extend((j_alias, j_tname, cn) for cn in j_table.columns)

        if for_update:
            if not joins:
                matched_pairs = [
                    (rid, vals) for rid, vals in self._db._visible_rows_for_tx(base_table, tx, tx.snapshot_commit, base_candidates)
                    if pred_true(where, vals, base_col_map)
                ]
                for rid, _ in matched_pairs:
                    self._db._acquire_row_lock(rid, tx)
                    latest = base_table.latest_committed(rid)
                    if latest is not None and latest.commit_seq > tx.snapshot_commit:
                        raise SerializationError("SELECT FOR UPDATE conflict with concurrent commit")

        filtered = [r for r in rows_env if pred_true(where, r, col_map)]

        out_cols: list[str] = []
        proj_plan: list = []
        for kind_i, spec, label in items:
            if kind_i == "star":
                matched = False
                for idx, (al, _tn, cn) in enumerate(col_entries):
                    if spec is None or al == spec:
                        proj_plan.append(idx)
                        out_cols.append(cn)
                        matched = True
                if not matched:
                    raise DatabaseError(f"Unknown table alias in {spec}.*")
            else:
                if spec[0] == "col" and label == spec[3]:
                    out_cols.append(spec[3])
                else:
                    out_cols.append(label)
                proj_plan.append(spec)

        has_aggregate = any(_has_agg_spec(it) for it in items) or (having is not None and has_agg(having))
        output_pairs: list[tuple] = []

        if group_by is not None or has_aggregate:
            groups: dict = {}
            if group_by is not None:
                for r in filtered:
                    gkey = tuple(eval_expr(g, r, col_map, None) for g in group_by)
                    groups.setdefault(gkey, []).append(r)
            else:
                groups[()] = filtered

            for grows in groups.values():
                first_row = grows[0] if grows else (None,) * cur_width
                if having is not None and eval_expr(having, first_row, col_map, grows) is not True:
                    continue
                out_t = tuple(
                    eval_expr(p, first_row, col_map, grows) if isinstance(p, tuple) else first_row[p]
                    for p in proj_plan
                )
                output_pairs.append((out_t, first_row, grows))
        else:
            for r in filtered:
                out_t = tuple(r[p] if isinstance(p, int) else eval_expr(p, r, col_map, None) for p in proj_plan)
                output_pairs.append((out_t, r, None))

        if distinct:
            seen = set()
            dedup = []
            for tup in output_pairs:
                if tup[0] not in seen:
                    seen.add(tup[0])
                    dedup.append(tup)
            output_pairs = dedup

        if order_by is not None:
            out_lower = [c.lower() for c in out_cols]
            order_specs = []
            for expr, desc in order_by:
                if expr[0] == "lit" and isinstance(expr[1], int):
                    order_specs.append(("pos", expr[1] - 1, desc))
                elif expr[0] == "col" and expr[1] is None and expr[2] in out_lower:
                    order_specs.append(("pos", out_lower.index(expr[2]), desc))
                else:
                    order_specs.append(("expr", expr, desc))
            for key_kind, spec, desc in reversed(order_specs):
                if key_kind == "pos":
                    output_pairs.sort(key=lambda t, i=spec, d=desc: NullOrderKey(t[0][i], d))
                else:
                    output_pairs.sort(
                        key=lambda t, e=spec, d=desc: NullOrderKey(eval_expr(e, t[1], col_map, t[2]), d)
                    )

        offset_n = 0
        if offset_e is not None:
            offset_n = int(eval_expr(offset_e, (), {}, None))
            if offset_n < 0:
                raise DatabaseError("OFFSET must be non-negative")
        limit_n = None
        if limit_e is not None:
            limit_n = int(eval_expr(limit_e, (), {}, None))
            if limit_n < 0:
                raise DatabaseError("LIMIT must be non-negative")

        sliced = output_pairs[offset_n: (offset_n + limit_n) if limit_n is not None else None]
        result_rows = [t[0] for t in sliced]
        return QueryResult(columns=out_cols, rows=result_rows, rowcount=len(result_rows))


def _has_agg_spec(item) -> bool:
    return item[0] == "expr" and has_agg(item[1])


def _nested_loop_join(left_rows, right_rows, kind, on, col_map, right_width):
    out = []
    for lrow in left_rows:
        matched_any = False
        for rrow in right_rows:
            cand = lrow + rrow
            if pred_true(on, cand, col_map):
                out.append(cand)
                matched_any = True
        if not matched_any and kind == "left":
            out.append(lrow + (None,) * right_width)
    return out
