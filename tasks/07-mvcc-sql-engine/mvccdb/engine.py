from __future__ import annotations

from dataclasses import dataclass, field
import itertools
import json
import os
import re
import threading

from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB
from mvccdb.parser import (
    has_aggregate,
    is_const_expr,
    parse_sql,
    walk_expr,
)


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# ----------------------------------------------------------------------
# SQL expression evaluation (with strict three-valued NULL logic)
# ----------------------------------------------------------------------

_LIKE_CACHE: dict[str, re.Pattern] = {}
_PARSE_CACHE: dict[str, object] = {}


def _truth(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    return bool(v)


def _and3(a, b):
    a = _truth(a)
    b = _truth(b)
    if a is False or b is False:
        return False
    if a is True and b is True:
        return True
    return None


def _or3(a, b):
    a = _truth(a)
    b = _truth(b)
    if a is True or b is True:
        return True
    if a is False and b is False:
        return False
    return None


def _not3(a):
    a = _truth(a)
    return None if a is None else (not a)


def _cmp3(op, left, right):
    if left is None or right is None:
        return None
    try:
        if op == "=":
            return left == right
        if op in ("!=", "<>"):
            return left != right
        if op == "<":
            return left < right
        if op == "<=":
            return left <= right
        if op == ">":
            return left > right
        if op == ">=":
            return left >= right
    except TypeError:
        raise DatabaseError(f"Cannot compare {left!r} and {right!r}")
    raise DatabaseError(f"Unknown comparison operator: {op}")


def _like_match(value, pattern):
    if value is None or pattern is None:
        return None
    s = value if isinstance(value, str) else str(value)
    p = pattern if isinstance(pattern, str) else str(pattern)
    rx = _LIKE_CACHE.get(p)
    if rx is None:
        out = []
        for ch in p:
            if ch == "%":
                out.append(".*")
            elif ch == "_":
                out.append(".")
            else:
                out.append(re.escape(ch))
        rx = re.compile("".join(out) + r"\Z", re.DOTALL)
        _LIKE_CACHE[p] = rx
    return rx.match(s) is not None


def eval_expr(expr, ctx, group_rows=None):
    tag = expr[0]
    if tag == "lit":
        return expr[1]
    if tag == "col":
        qual, name = expr[1], expr[2]
        if qual is not None:
            key = qual + "." + name
            if key in ctx:
                return ctx[key]
            # For single-table contexts only unqualified keys are populated;
            # column validation guarantees qualifier meaning.
            if name in ctx:
                return ctx[name]
            raise DatabaseError(f"Unknown column: {qual}.{name}")
        if name in ctx:
            return ctx[name]
        raise DatabaseError(f"Unknown column: {name}")
    if tag == "unary":
        v = eval_expr(expr[2], ctx, group_rows)
        if v is None:
            return None
        try:
            return -v if expr[1] == "-" else +v
        except TypeError:
            raise DatabaseError("Invalid unary operand")
    if tag == "arith":
        op = expr[1]
        left = eval_expr(expr[2], ctx, group_rows)
        right = eval_expr(expr[3], ctx, group_rows)
        if left is None or right is None:
            return None
        try:
            if op == "+":
                return left + right
            if op == "-":
                return left - right
            if op == "*":
                return left * right
            if op == "/":
                if right == 0:
                    raise DatabaseError("Division by zero")
                return left / right
        except DatabaseError:
            raise
        except TypeError:
            raise DatabaseError("Invalid arithmetic operands")
    if tag == "cmp":
        left = eval_expr(expr[2], ctx, group_rows)
        right = eval_expr(expr[3], ctx, group_rows)
        return _cmp3(expr[1], left, right)
    if tag == "and":
        left = eval_expr(expr[1], ctx, group_rows)
        right = eval_expr(expr[2], ctx, group_rows)
        return _and3(left, right)
    if tag == "or":
        left = eval_expr(expr[1], ctx, group_rows)
        right = eval_expr(expr[2], ctx, group_rows)
        return _or3(left, right)
    if tag == "not":
        return _not3(eval_expr(expr[1], ctx, group_rows))
    if tag == "isnull":
        v = eval_expr(expr[1], ctx, group_rows)
        res = v is None
        return (not res) if expr[2] else res
    if tag == "in":
        v = eval_expr(expr[1], ctx, group_rows)
        vals = [eval_expr(x, ctx, group_rows) for x in expr[2]]
        if v is None:
            res = None
        else:
            res = False
            unknown = False
            for x in vals:
                if x is None:
                    unknown = True
                elif _cmp3("=", v, x) is True:
                    res = True
                    break
            if res is False and unknown:
                res = None
        return _not3(res) if expr[3] else res
    if tag == "between":
        v = eval_expr(expr[1], ctx, group_rows)
        lo = eval_expr(expr[2], ctx, group_rows)
        hi = eval_expr(expr[3], ctx, group_rows)
        res = _and3(_cmp3(">=", v, lo), _cmp3("<=", v, hi))
        return _not3(res) if expr[4] else res
    if tag == "like":
        v = eval_expr(expr[1], ctx, group_rows)
        p = eval_expr(expr[2], ctx, group_rows)
        res = _like_match(v, p)
        return _not3(res) if expr[3] else res
    if tag == "func":
        if group_rows is None:
            raise DatabaseError("Aggregate function used outside aggregate context")
        name = expr[1]
        arg = expr[2]
        distinct = expr[3]
        if name == "count" and isinstance(arg, tuple) and arg and arg[0] == "star":
            return len(group_rows)
        vals = []
        for rctx in group_rows:
            v = eval_expr(arg, rctx, None)
            if v is not None:
                vals.append(v)
        if distinct:
            uniq = []
            seen = set()
            for v in vals:
                try:
                    if v in seen:
                        continue
                    seen.add(v)
                except TypeError:
                    if v in uniq:
                        continue
                uniq.append(v)
            vals = uniq
        if name == "count":
            return len(vals)
        if not vals:
            return None
        try:
            if name == "sum":
                return sum(vals)
            if name == "avg":
                return sum(vals) / len(vals)
            if name == "min":
                return min(vals)
            if name == "max":
                return max(vals)
        except TypeError:
            raise DatabaseError(f"Invalid values for aggregate {name}")
        raise DatabaseError(f"Unknown aggregate: {name}")
    raise DatabaseError(f"Unsupported expression: {expr!r}")


def _expr_name(expr):
    if expr is None:
        return ""
    tag = expr[0]
    if tag == "col":
        return expr[2]
    if tag == "func":
        arg = expr[2]
        if isinstance(arg, tuple) and arg and arg[0] == "star":
            arg_s = "*"
        else:
            arg_s = _expr_name(arg)
        return f"{expr[1]}({arg_s})"
    if tag == "lit":
        return str(expr[1])
    return "expr"


# ----------------------------------------------------------------------
# Storage objects
# ----------------------------------------------------------------------

class Table:
    def __init__(self, name: str, columns):
        self.name = name
        # columns: list of (name, type, pk, notnull)
        self.columns = list(columns)
        self.col_index = {c[0]: i for i, c in enumerate(self.columns)}
        self.pk_idx = None
        for i, c in enumerate(self.columns):
            if c[2]:
                if self.pk_idx is not None:
                    raise DatabaseError("Multiple PRIMARY KEY columns are not supported")
                self.pk_idx = i
        # row_id -> list[(commit_ts, deleted, values_tuple)]
        self.rows: dict[int, list] = {}
        self.next_row_id = 1
        # index name -> Index
        self.indexes: dict[str, Index] = {}
        self.index_for_col: dict[int, Index] = {}
        # pk value -> set[row_id] (append-only superset; visibility filters)
        self.pk_map: dict = {}
        # row_id -> owner txid (only present while locked)
        self.row_locks: dict[int, int] = {}


class Index:
    def __init__(self, name: str, table: str, col_index: int, created_ts: int):
        self.name = name
        self.table = table
        self.col_index = col_index
        self.created_ts = created_ts
        self.mapping: dict = {}


class ReadPred:
    __slots__ = ("table_name", "alias", "where", "columns")

    def __init__(self, table_name, alias, where, columns):
        self.table_name = table_name
        self.alias = alias
        self.where = where
        self.columns = columns

    def matches(self, vals) -> bool:
        if vals is None:
            return False
        if self.where is None:
            return True
        ctx = {self.columns[i][0]: vals[i] for i in range(len(self.columns))}
        try:
            return _truth(eval_expr(self.where, ctx)) is True
        except DatabaseError:
            return True


class Txn:
    __slots__ = (
        "txid", "snapshot_ts", "isolation", "explicit", "status",
        "overlay", "undo", "savepoints", "held_locks", "read_predicates",
    )

    def __init__(self, txid, snapshot_ts, isolation, explicit):
        self.txid = txid
        self.snapshot_ts = snapshot_ts
        self.isolation = isolation
        self.explicit = explicit
        self.status = "active"
        # table_name -> {row_id: (deleted: bool, values: tuple | None)}
        self.overlay: dict[str, dict[int, tuple]] = {}
        # [(table_name, row_id, previous_overlay_entry_or_None)]
        self.undo: list = []
        # [(savepoint_name, undo_marker)]
        self.savepoints: list = []
        # {(table_name, row_id)}
        self.held_locks: set = set()
        self.read_predicates: list[ReadPred] = []


class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.tables: dict[str, Table] = {}
        self.current_ts = 0
        self._tx_seq = itertools.count(1)
        # [(ts, [(table_name, old_values_or_None, new_values_or_None)])]
        self.commit_history = []
        self.active_txns: set = set()
        self.waiting: dict[int, int] = {}
        self._connections: list[Connection] = []
        self._wal_file = None
        self._closed = False
        if wal_path is not None:
            self._replay_wal(wal_path)
            parent = os.path.dirname(os.path.abspath(str(wal_path)))
            if parent and not os.path.isdir(parent):
                os.makedirs(parent, exist_ok=True)
            self._wal_file = open(wal_path, "a", encoding="utf-8")

    # ------------------------------------------------------------------
    # WAL
    # ------------------------------------------------------------------

    def _replay_wal(self, wal_path):
        import os
        if not os.path.exists(wal_path):
            return
        try:
            with open(wal_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        break
                    ops = rec.get("ops", [])
                    if not ops:
                        continue
                    self.current_ts += 1
                    ts = self.current_ts
                    self._apply_wal_ops(ops, ts)
        except OSError as e:
            raise DatabaseError(f"Failed to read WAL: {e}")

    def _apply_wal_ops(self, ops, ts):
        for op in ops:
            t = op.get("t")
            if t == "create_table":
                name = op["name"]
                cols = [tuple(c) for c in op["cols"]]
                table = Table(name, cols)
                self.tables[name] = table
            elif t == "create_index":
                tname = op["table"]
                table = self.tables.get(tname)
                if table is None:
                    continue
                col_idx = table.col_index.get(op["col"])
                if col_idx is None:
                    continue
                idx = Index(op["name"], tname, col_idx, ts)
                for rid, chain in table.rows.items():
                    if chain:
                        _, deleted, vals = chain[-1]
                        if not deleted and vals is not None:
                            idx.mapping.setdefault(vals[col_idx], set()).add(rid)
                table.indexes[idx.name] = idx
                table.index_for_col.setdefault(col_idx, idx)
            elif t == "put":
                table = self.tables.get(op["table"])
                if table is None:
                    continue
                rid = int(op["row_id"])
                deleted = bool(op["deleted"])
                vals = tuple(op["values"]) if op.get("values") is not None else None
                chain = table.rows.setdefault(rid, [])
                chain.append((ts, deleted, vals))
                if rid + 1 > table.next_row_id:
                    table.next_row_id = rid + 1
                if not deleted and vals is not None:
                    for idx in table.indexes.values():
                        idx.mapping.setdefault(vals[idx.col_index], set()).add(rid)
                    if table.pk_idx is not None:
                        table.pk_map.setdefault(vals[table.pk_idx], set()).add(rid)

    def _append_wal(self, record):
        if self._wal_file is not None:
            self._wal_file.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
            self._wal_file.flush()

    # ------------------------------------------------------------------
    # Transaction lifecycle
    # ------------------------------------------------------------------

    def _new_txn(self, explicit: bool, isolation: str = "SI") -> Txn:
        with self.cond:
            txn = Txn(next(self._tx_seq), self.current_ts, isolation, explicit)
            if explicit:
                self.active_txns.add(txn)
            return txn

    def _cleanup_txn_locked(self, txn: Txn):
        for tname, rid in list(txn.held_locks):
            table = self.tables.get(tname)
            if table is not None and table.row_locks.get(rid) == txn.txid:
                del table.row_locks[rid]
        txn.held_locks.clear()
        self.waiting.pop(txn.txid, None)
        self.active_txns.discard(txn)
        txn.overlay.clear()
        txn.undo.clear()
        txn.savepoints.clear()
        txn.read_predicates.clear()
        self.cond.notify_all()

    def _rollback_txn(self, txn: Txn):
        with self.cond:
            if txn.status != "active":
                return
            txn.status = "aborted"
            self._cleanup_txn_locked(txn)
            self._prune_history_locked()

    def _rollback_to_marker_locked(self, txn: Txn, marker: int):
        while len(txn.undo) > marker:
            tname, rid, prev = txn.undo.pop()
            ov = txn.overlay.get(tname)
            if ov is None:
                continue
            if prev is None:
                ov.pop(rid, None)
            else:
                ov[rid] = prev
            if not ov:
                txn.overlay.pop(tname, None)

    def _prune_history_locked(self):
        snaps = [t.snapshot_ts for t in self.active_txns
                 if t.status == "active" and t.isolation == "SERIALIZABLE"]
        if not snaps:
            self.commit_history.clear()
            return
        minimum = min(snaps)
        if self.commit_history:
            self.commit_history = [(ts, w) for ts, w in self.commit_history if ts > minimum]

    def _set_overlay(self, txn: Txn, table: Table, rid: int, deleted: bool, vals):
        ov = txn.overlay.setdefault(table.name, {})
        prev = ov.get(rid)
        txn.undo.append((table.name, rid, prev))
        ov[rid] = (deleted, tuple(vals) if vals is not None else None)

    def _visible_version_locked(self, table: Table, rid: int, txn: Txn):
        ov = txn.overlay.get(table.name)
        if ov is not None:
            w = ov.get(rid)
            if w is not None:
                return None if w[0] else w[1]
        chain = table.rows.get(rid)
        if not chain:
            return None
        snap = txn.snapshot_ts
        for ts, deleted, vals in reversed(chain):
            if ts <= snap:
                return None if deleted else vals
        return None

    def _visible_rows_locked(self, table: Table, txn: Txn):
        ids = set(table.rows.keys())
        ov = txn.overlay.get(table.name)
        if ov:
            ids.update(ov.keys())
        res = []
        for rid in sorted(ids):
            vals = self._visible_version_locked(table, rid, txn)
            if vals is not None:
                res.append((rid, vals))
        return res

    def _has_cycle_locked(self, start: int) -> bool:
        seen = set()
        cur = start
        while cur in self.waiting:
            if cur in seen:
                return True
            seen.add(cur)
            cur = self.waiting[cur]
        return False

    def _acquire_row_lock(self, txn: Txn, table: Table, rid: int):
        with self.cond:
            while True:
                if txn.status != "active":
                    raise SerializationError("transaction is not active")
                owner = table.row_locks.get(rid)
                if owner is None or owner == txn.txid:
                    table.row_locks[rid] = txn.txid
                    txn.held_locks.add((table.name, rid))
                    self.waiting.pop(txn.txid, None)
                    return
                self.waiting[txn.txid] = owner
                if self._has_cycle_locked(txn.txid):
                    self.waiting.pop(txn.txid, None)
                    raise DeadlockError("deadlock detected by wait-for graph")
                self.cond.wait(timeout=0.05)

    def _commit_txn(self, txn: Txn):
        with self.cond:
            if txn.status != "active":
                raise SerializationError("transaction is not active")

            # First-committer-wins: validate write set against commits newer than snapshot.
            for tname, ov in txn.overlay.items():
                table = self.tables.get(tname)
                if table is None:
                    self._rollback_txn_locked_internal(txn)
                    raise DatabaseError(f"Unknown table: {tname}")
                for rid, (deleted, vals) in ov.items():
                    chain = table.rows.get(rid)
                    if chain and chain[-1][0] > txn.snapshot_ts:
                        self._rollback_txn_locked_internal(txn)
                        raise SerializationError(
                            "write-write conflict: row modified by a committed transaction")

            # Serializable snapshot isolation: validate read predicates against
            # writes committed since this transaction took its snapshot.
            if txn.isolation == "SERIALIZABLE" and txn.read_predicates:
                for rec_ts, writes in self.commit_history:
                    if rec_ts <= txn.snapshot_ts:
                        continue
                    for wtable, old_vals, new_vals in writes:
                        for pred in txn.read_predicates:
                            if pred.table_name != wtable:
                                continue
                            if pred.matches(old_vals) or pred.matches(new_vals):
                                self._rollback_txn_locked_internal(txn)
                                raise SerializationError(
                                    "serialization failure: read predicate invalidated by concurrent write")

            ts = self.current_ts + 1
            self.current_ts = ts
            ops_for_wal = []
            write_history = []
            for tname, ov in txn.overlay.items():
                table = self.tables[tname]
                for rid, (deleted, vals) in ov.items():
                    chain = table.rows.setdefault(rid, [])
                    old_vals = None
                    if chain:
                        last = chain[-1]
                        if not last[1]:
                            old_vals = last[2]
                    chain.append((ts, deleted, vals))
                    if not deleted and vals is not None:
                        for idx in table.indexes.values():
                            idx.mapping.setdefault(vals[idx.col_index], set()).add(rid)
                        if table.pk_idx is not None:
                            table.pk_map.setdefault(vals[table.pk_idx], set()).add(rid)
                    ops_for_wal.append({
                        "t": "put",
                        "table": tname,
                        "row_id": rid,
                        "deleted": bool(deleted),
                        "values": list(vals) if vals is not None else None,
                    })
                    write_history.append((tname, old_vals, vals if not deleted else None))
            if ops_for_wal:
                self._append_wal({"ops": ops_for_wal})
                self.commit_history.append((ts, write_history))
            txn.status = "committed"
            self._cleanup_txn_locked(txn)
            self._prune_history_locked()

    def _rollback_txn_locked_internal(self, txn: Txn):
        txn.status = "aborted"
        self._cleanup_txn_locked(txn)
        self._prune_history_locked()

    # ------------------------------------------------------------------
    # Index helpers
    # ------------------------------------------------------------------

    def _extract_index_lookup(self, table: Table, alias: str, expr):
        if expr is None:
            return None
        tag = expr[0]
        if tag == "and":
            found = self._extract_index_lookup(table, alias, expr[1])
            if found is not None:
                return found
            return self._extract_index_lookup(table, alias, expr[2])
        if tag == "cmp" and expr[1] == "=":
            left, right = expr[2], expr[3]
            for col_node, const_node in ((left, right), (right, left)):
                if col_node[0] == "col":
                    qual, name = col_node[1], col_node[2]
                    if qual is not None and qual not in (alias, table.name):
                        continue
                    cidx = table.col_index.get(name)
                    if cidx is None:
                        continue
                    idx = table.index_for_col.get(cidx)
                    if idx is None:
                        continue
                    if not is_const_expr(const_node):
                        continue
                    try:
                        val = eval_expr(const_node, {})
                    except DatabaseError:
                        continue
                    if val is None:
                        continue
                    try:
                        hash(val)
                    except TypeError:
                        continue
                    return idx, val
        return None

    def _candidate_row_ids_locked(self, table: Table, alias: str, where_expr, txn: Txn):
        lookup = self._extract_index_lookup(table, alias, where_expr)
        if lookup is not None:
            idx, key = lookup
            if txn.snapshot_ts >= idx.created_ts:
                cands = set(idx.mapping.get(key, ()))
                ov = txn.overlay.get(table.name)
                if ov:
                    for rid, w in ov.items():
                        if not w[0] and w[1] is not None and w[1][idx.col_index] == key:
                            cands.add(rid)
                return sorted(cands)
        ids = set(table.rows.keys())
        ov = txn.overlay.get(table.name)
        if ov:
            ids.update(ov.keys())
        return sorted(ids)

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------

    def _validate_columns(self, expr, refs):
        if expr is None:
            return
        for node in walk_expr(expr):
            if node[0] == "col":
                qual, name = node[1], node[2]
                if qual is not None:
                    matched = None
                    for table, alias in refs:
                        if qual == alias or qual == table.name:
                            matched = table
                            break
                    if matched is None:
                        raise DatabaseError(f"Unknown table or alias: {qual}")
                    if name not in matched.col_index:
                        raise DatabaseError(f"Unknown column: {qual}.{name}")
                else:
                    if not any(name in table.col_index for table, _ in refs):
                        raise DatabaseError(f"Unknown column: {name}")

    def _make_ctx(self, refs, vals_list):
        ctx = {}
        for (table, alias), vals in zip(refs, vals_list):
            for idx, col in enumerate(table.columns):
                cname = col[0]
                v = vals[idx] if vals is not None else None
                ctx[cname] = v
                ctx[f"{alias}.{cname}"] = v
                ctx[f"{table.name}.{cname}"] = v
        return ctx

    def _empty_ctx(self, refs):
        return self._make_ctx(refs, [None] * len(refs))

    def _build_ctx_single(self, table, alias, vals):
        return {table.columns[i][0]: vals[i] for i in range(len(table.columns))}

    def _coerce_value(self, value, col, table_name):
        cname, ctype, pk, notnull = col
        if value is None:
            if pk:
                raise DatabaseError(f"PRIMARY KEY column {cname} cannot be NULL")
            if notnull:
                raise DatabaseError(f"NOT NULL constraint failed: {table_name}.{cname}")
            return None
        try:
            if ctype in ("int", "integer"):
                if isinstance(value, bool):
                    return int(value)
                if isinstance(value, int):
                    return value
                if isinstance(value, float) and value.is_integer():
                    return int(value)
                raise DatabaseError(f"Type mismatch for INT column {table_name}.{cname}")
            if ctype in ("text", "varchar"):
                if isinstance(value, str):
                    return value
                raise DatabaseError(f"Type mismatch for TEXT column {table_name}.{cname}")
            if ctype in ("float", "real"):
                if isinstance(value, bool):
                    return float(value)
                if isinstance(value, (int, float)):
                    return float(value)
                raise DatabaseError(f"Type mismatch for FLOAT column {table_name}.{cname}")
        except DatabaseError:
            raise
        return value

    def _check_pk_unique_locked(self, txn, table: Table, pk_val, exclude_rid=None):
        if table.pk_idx is None:
            return
        if pk_val is None:
            raise DatabaseError(f"PRIMARY KEY column {table.columns[table.pk_idx][0]} cannot be NULL")
        cands = set(table.pk_map.get(pk_val, ()))
        ov = txn.overlay.get(table.name)
        if ov:
            for rid, w in ov.items():
                if not w[0] and w[1] is not None and w[1][table.pk_idx] == pk_val:
                    cands.add(rid)
        for rid in cands:
            if rid == exclude_rid:
                continue
            vis = self._visible_version_locked(table, rid, txn)
            if vis is not None and vis[table.pk_idx] == pk_val:
                raise DatabaseError(f"Duplicate PRIMARY KEY value: {pk_val!r}")

    # ------------------------------------------------------------------
    # Statement execution
    # ------------------------------------------------------------------

    def _exec_stmt(self, stmt, txn: Txn) -> QueryResult:
        kind = stmt[0]
        if kind == "create_table":
            return self._exec_create_table(stmt)
        if kind == "create_index":
            return self._exec_create_index(stmt)
        if kind == "insert":
            return self._exec_insert(stmt, txn)
        if kind == "select":
            return self._exec_select(stmt[1], txn)
        if kind == "update":
            return self._exec_update(stmt, txn)
        if kind == "delete":
            return self._exec_delete(stmt, txn)
        raise SyntaxErrorDB(f"Unsupported statement: {kind}")

    def _exec_create_table(self, stmt):
        _, name, cols, if_not_exists = stmt
        with self.lock:
            if name in self.tables:
                if if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Table already exists: {name}")
            seen = set()
            for c in cols:
                if c[0] in seen:
                    raise DatabaseError(f"Duplicate column: {c[0]}")
                seen.add(c[0])
            table = Table(name, cols)
            self.tables[name] = table
            self._append_wal({"ops": [{"t": "create_table", "name": name, "cols": [list(c) for c in cols]}]})
            return QueryResult()

    def _exec_create_index(self, stmt):
        _, idx_name, tname, col, if_not_exists = stmt
        with self.lock:
            table = self.tables.get(tname)
            if table is None:
                raise DatabaseError(f"Unknown table: {tname}")
            if idx_name in table.indexes:
                if if_not_exists:
                    return QueryResult()
                raise DatabaseError(f"Index already exists: {idx_name}")
            cidx = table.col_index.get(col)
            if cidx is None:
                raise DatabaseError(f"Unknown column: {col}")
            idx = Index(idx_name, tname, cidx, self.current_ts)
            for rid, chain in table.rows.items():
                if chain:
                    _, deleted, vals = chain[-1]
                    if not deleted and vals is not None:
                        idx.mapping.setdefault(vals[cidx], set()).add(rid)
            table.indexes[idx_name] = idx
            table.index_for_col.setdefault(cidx, idx)
            self._append_wal({"ops": [{
                "t": "create_index", "name": idx_name, "table": tname, "col": col,
            }]})
            return QueryResult()

    def _exec_insert(self, stmt, txn: Txn):
        _, tname, colnames, rows = stmt
        with self.lock:
            table = self.tables.get(tname)
            if table is None:
                raise DatabaseError(f"Unknown table: {tname}")
            ncols = len(table.columns)
            if colnames is None:
                target_indices = list(range(ncols))
            else:
                target_indices = []
                seen = set()
                for cname in colnames:
                    cidx = table.col_index.get(cname)
                    if cidx is None:
                        raise DatabaseError(f"Unknown column: {cname}")
                    if cidx in seen:
                        raise DatabaseError(f"Duplicate column in INSERT: {cname}")
                    seen.add(cidx)
                    target_indices.append(cidx)
            inserted = 0
            for value_exprs in rows:
                if len(value_exprs) != len(target_indices):
                    raise DatabaseError("INSERT column/value count mismatch")
                vals = [None] * ncols
                for cidx, expr in zip(target_indices, value_exprs):
                    if not is_const_expr(expr):
                        raise DatabaseError("Column references are not allowed in VALUES")
                    raw = eval_expr(expr, {})
                    vals[cidx] = self._coerce_value(raw, table.columns[cidx], tname)
                # Constraints
                for idx, col in enumerate(table.columns):
                    cname, ctype, pk, notnull = col
                    if (pk or notnull) and vals[idx] is None:
                        raise DatabaseError(f"NOT NULL constraint failed: {tname}.{cname}")
                if table.pk_idx is not None:
                    self._check_pk_unique_locked(txn, table, vals[table.pk_idx], None)
                rid = table.next_row_id
                table.next_row_id += 1
                table.rows.setdefault(rid, [])
                self._set_overlay(txn, table, rid, False, vals)
                inserted += 1
            return QueryResult(rowcount=inserted)

    def _find_target_rows_locked(self, table, alias, where, txn):
        target = []
        if where is not None:
            self._validate_columns(where, [(table, alias)])
        cands = self._candidate_row_ids_locked(table, alias, where, txn)
        for rid in cands:
            vals = self._visible_version_locked(table, rid, txn)
            if vals is None:
                continue
            ctx = self._build_ctx_single(table, alias, vals)
            if where is None or _truth(eval_expr(where, ctx)) is True:
                target.append((rid, vals))
        return target

    def _row_changed_since_snapshot_locked(self, table, rid, txn):
        chain = table.rows.get(rid)
        if chain and chain[-1][0] > txn.snapshot_ts:
            return True
        return False

    def _exec_update(self, stmt, txn: Txn):
        _, tname, alias, assignments, where = stmt
        with self.lock:
            table = self.tables.get(tname)
            if table is None:
                raise DatabaseError(f"Unknown table: {tname}")
            if not assignments:
                raise DatabaseError("UPDATE requires SET assignments")
            for col, expr in assignments:
                if col not in table.col_index:
                    raise DatabaseError(f"Unknown column: {col}")
                self._validate_columns(expr, [(table, alias)])
            self._validate_columns(where, [(table, alias)])
            if txn.isolation == "SERIALIZABLE":
                txn.read_predicates.append(ReadPred(tname, alias, where, table.columns))
            targets = self._find_target_rows_locked(table, alias, where, txn)
            target_ids = [rid for rid, _ in targets]

        for rid in target_ids:
            self._acquire_row_lock(txn, table, rid)
            with self.lock:
                if self._row_changed_since_snapshot_locked(table, rid, txn):
                    raise SerializationError("write-write conflict: row changed while waiting for lock")

        with self.lock:
            count = 0
            for rid in target_ids:
                vals = self._visible_version_locked(table, rid, txn)
                if vals is None:
                    continue
                ctx = self._build_ctx_single(table, alias, vals)
                if where is not None and _truth(eval_expr(where, ctx)) is not True:
                    continue
                newvals = list(vals)
                for col, expr in assignments:
                    cidx = table.col_index[col]
                    raw = eval_expr(expr, ctx)
                    newvals[cidx] = self._coerce_value(raw, table.columns[cidx], tname)
                for idx, col in enumerate(table.columns):
                    if col[3] and newvals[idx] is None:
                        raise DatabaseError(f"NOT NULL constraint failed: {tname}.{col[0]}")
                if table.pk_idx is not None:
                    self._check_pk_unique_locked(txn, table, newvals[table.pk_idx], rid)
                self._set_overlay(txn, table, rid, False, newvals)
                count += 1
            return QueryResult(rowcount=count)

    def _exec_delete(self, stmt, txn: Txn):
        _, tname, alias, where = stmt
        with self.lock:
            table = self.tables.get(tname)
            if table is None:
                raise DatabaseError(f"Unknown table: {tname}")
            self._validate_columns(where, [(table, alias)])
            if txn.isolation == "SERIALIZABLE":
                txn.read_predicates.append(ReadPred(tname, alias, where, table.columns))
            targets = self._find_target_rows_locked(table, alias, where, txn)
            target_ids = [rid for rid, _ in targets]

        for rid in target_ids:
            self._acquire_row_lock(txn, table, rid)
            with self.lock:
                if self._row_changed_since_snapshot_locked(table, rid, txn):
                    raise SerializationError("write-write conflict: row changed while waiting for lock")

        with self.lock:
            count = 0
            for rid in target_ids:
                vals = self._visible_version_locked(table, rid, txn)
                if vals is None:
                    continue
                ctx = self._build_ctx_single(table, alias, vals)
                if where is not None and _truth(eval_expr(where, ctx)) is not True:
                    continue
                self._set_overlay(txn, table, rid, True, None)
                count += 1
            return QueryResult(rowcount=count)

    def _exec_select(self, d, txn: Txn) -> QueryResult:
        for_update = d["for_update"]
        with self.lock:
            base_name, base_alias = d["base"]
            base_table = self.tables.get(base_name)
            if base_table is None:
                raise DatabaseError(f"Unknown table: {base_name}")
            refs = [(base_table, base_alias)]
            join_specs = []
            for jtype, (jname, jalias), cond in d["joins"]:
                jtable = self.tables.get(jname)
                if jtable is None:
                    raise DatabaseError(f"Unknown table: {jname}")
                refs.append((jtable, jalias))
                join_specs.append((jtype, jtable, jalias, cond))

            # Validate all column references and star qualifiers.
            for jtype, jtable, jalias, cond in join_specs:
                self._validate_columns(cond, refs)
            self._validate_columns(d["where"], refs)
            for g in d["group_by"]:
                self._validate_columns(g, refs)
            self._validate_columns(d["having"], refs)
            out_specs = []
            output_columns = []
            output_aliases = {}
            for item in d["items"]:
                if item[0] == "star":
                    qual = item[1]
                    matched_refs = []
                    for ri, (table, alias) in enumerate(refs):
                        if qual is None or qual == alias or qual == table.name:
                            matched_refs.append((ri, table))
                    if qual is not None and not matched_refs:
                        raise DatabaseError(f"Unknown table or alias: {qual}")
                    for ri, table in matched_refs:
                        for ci, col in enumerate(table.columns):
                            cname = col[0]
                            output_columns.append(cname)
                            out_specs.append(("col", ri, ci))
                else:
                    expr, alias = item[1], item[2]
                    self._validate_columns(expr, refs)
                    cname = alias if alias is not None else _expr_name(expr)
                    if alias is not None:
                        output_aliases[alias] = len(output_columns)
                    output_columns.append(cname)
                    out_specs.append(("expr", expr))

            for ob, _desc in d["order_by"]:
                if ob[0] == "col" and ob[1] is None and ob[2] in output_aliases:
                    continue
                if ob[0] == "lit" and isinstance(ob[1], int) and not isinstance(ob[1], bool):
                    continue
                self._validate_columns(ob, refs)

            # Record read predicates for Serializable transactions.
            if txn.isolation == "SERIALIZABLE":
                if len(refs) == 1:
                    txn.read_predicates.append(
                        ReadPred(base_name, base_alias, d["where"], base_table.columns))
                else:
                    for table, alias in refs:
                        txn.read_predicates.append(ReadPred(table.name, alias, None, table.columns))

            # Build source combinations: each combo = (ctx, vals_list, rid_list)
            combos = []
            if len(refs) == 1:
                cands = self._candidate_row_ids_locked(base_table, base_alias, d["where"], txn)
                for rid in cands:
                    vals = self._visible_version_locked(base_table, rid, txn)
                    if vals is None:
                        continue
                    ctx = self._build_ctx_single(base_table, base_alias, vals)
                    if d["where"] is not None and _truth(eval_expr(d["where"], ctx)) is not True:
                        continue
                    combos.append((ctx, [vals], [rid]))
            else:
                base_rows = self._visible_rows_locked(base_table, txn)
                combos = []
                for rid, vals in base_rows:
                    ctx = self._make_ctx(refs[:1], [vals])
                    combos.append((ctx, [vals], [rid]))
                for join_idx, (jtype, jtable, jalias, cond) in enumerate(join_specs):
                    right_rows = self._visible_rows_locked(jtable, txn)
                    new_combos = []
                    prefix_refs = refs[:join_idx + 2]
                    for ctx, vals_list, rid_list in combos:
                        matched = False
                        for rrid, rvals in right_rows:
                            new_vals = vals_list + [rvals]
                            new_ctx = self._make_ctx(prefix_refs, new_vals)
                            if _truth(eval_expr(cond, new_ctx)) is True:
                                new_combos.append((new_ctx, new_vals, rid_list + [rrid]))
                                matched = True
                        if jtype == "left" and not matched:
                            new_vals = vals_list + [None]
                            new_ctx = self._make_ctx(prefix_refs, new_vals)
                            new_combos.append((new_ctx, new_vals, rid_list + [None]))
                    combos = new_combos
                # Final WHERE after joins
                if d["where"] is not None:
                    combos = [c for c in combos if _truth(eval_expr(d["where"], c[0])) is True]

            # Determine aggregation/grouping.
            agg_present = False
            for item in d["items"]:
                if item[0] == "expr" and has_aggregate(item[1]):
                    agg_present = True
                    break
            if not agg_present and d["having"] is not None:
                agg_present = True
            if not agg_present:
                for ob, _ in d["order_by"]:
                    if has_aggregate(ob):
                        agg_present = True
                        break
            group_by = d["group_by"]
            grouped = bool(group_by) or agg_present or d["having"] is not None

            # Build evaluation units: (base_ctx, group_ctxs_or_None, vals_list)
            units = []
            if grouped:
                if group_by:
                    groups = {}
                    order_keys = []
                    for ctx, vals_list, rid_list in combos:
                        key = tuple(eval_expr(g, ctx) for g in group_by)
                        if key not in groups:
                            groups[key] = []
                            order_keys.append(key)
                        groups[key].append((ctx, vals_list, rid_list))
                    for key in order_keys:
                        grp = groups[key]
                        grp_ctxs = [c[0] for c in grp]
                        base_ctx = grp[0][0]
                        base_vals = grp[0][1]
                        if d["having"] is not None:
                            hav = eval_expr(d["having"], base_ctx, grp_ctxs)
                            if _truth(hav) is not True:
                                continue
                        units.append((base_ctx, grp_ctxs, base_vals))
                else:
                    grp = combos
                    grp_ctxs = [c[0] for c in grp]
                    if grp:
                        base_ctx = grp[0][0]
                        base_vals = grp[0][1]
                    else:
                        base_ctx = self._empty_ctx(refs)
                        base_vals = [None] * len(refs)
                    include = True
                    if d["having"] is not None:
                        hav = eval_expr(d["having"], base_ctx, grp_ctxs)
                        include = _truth(hav) is True
                    if include:
                        units.append((base_ctx, grp_ctxs, base_vals))
            else:
                for ctx, vals_list, rid_list in combos:
                    units.append((ctx, None, vals_list))

            # Evaluate projection and order keys.
            entries = []  # (out_row, order_keys)
            seen = set()
            for base_ctx, grp_ctxs, base_vals in units:
                row_vals = []
                for spec in out_specs:
                    if spec[0] == "col":
                        ri, ci = spec[1], spec[2]
                        vals = base_vals[ri] if ri < len(base_vals) else None
                        val = vals[ci] if vals is not None else None
                    else:
                        val = eval_expr(spec[1], base_ctx, grp_ctxs)
                    row_vals.append(val)
                out_row = tuple(row_vals)
                if d["distinct"]:
                    try:
                        if out_row in seen:
                            continue
                        seen.add(out_row)
                    except TypeError:
                        if out_row in entries:
                            continue
                okeys = []
                for ob, desc in d["order_by"]:
                    key_val = None
                    if ob[0] == "lit" and isinstance(ob[1], int) and not isinstance(ob[1], bool):
                        pos = ob[1]
                        if 1 <= pos <= len(out_row):
                            key_val = out_row[pos - 1]
                    elif ob[0] == "col" and ob[1] is None and ob[2] in output_aliases:
                        key_val = out_row[output_aliases[ob[2]]]
                    else:
                        key_val = eval_expr(ob, base_ctx, grp_ctxs)
                    okeys.append(key_val)
                entries.append((out_row, okeys))

            if d["order_by"]:
                for idx in range(len(d["order_by"]) - 1, -1, -1):
                    desc = d["order_by"][idx][1]

                    def sk(item, idx=idx):
                        v = item[1][idx]
                        if v is None:
                            return (0, 0)
                        return (1, v)

                    entries.sort(key=sk, reverse=desc)

            rows = [e[0] for e in entries]

            # LIMIT / OFFSET
            offset = 0
            if d["offset"] is not None:
                if not is_const_expr(d["offset"]):
                    raise DatabaseError("OFFSET must be a constant expression")
                offset = int(eval_expr(d["offset"], {}))
                if offset < 0:
                    offset = 0
            limit = None
            if d["limit"] is not None:
                if not is_const_expr(d["limit"]):
                    raise DatabaseError("LIMIT must be a constant expression")
                limit = int(eval_expr(d["limit"], {}))
                if limit < 0:
                    limit = 0
            if offset:
                rows = rows[offset:]
            if limit is not None:
                rows = rows[:limit]

            lock_targets = []
            if for_update:
                seen_targets = set()
                for _ctx, vals_list, rid_list in combos:
                    for ri, rid in enumerate(rid_list):
                        if rid is None:
                            continue
                        table = refs[ri][0]
                        key = (table.name, rid)
                        if key not in seen_targets:
                            seen_targets.add(key)
                            lock_targets.append((table, rid))
                lock_targets.sort(key=lambda tr: (tr[0].name, tr[1]))

            result = QueryResult(columns=output_columns, rows=rows, rowcount=len(rows))

        if for_update:
            for table, rid in lock_targets:
                self._acquire_row_lock(txn, table, rid)
                with self.lock:
                    if self._row_changed_since_snapshot_locked(table, rid, txn):
                        raise SerializationError("row changed since snapshot while locking FOR UPDATE")
        return result

    # ------------------------------------------------------------------
    # Public lifecycle
    # ------------------------------------------------------------------

    def connect(self) -> "Connection":
        with self.cond:
            if self._closed:
                raise DatabaseError("Database is closed")
            conn = Connection(self)
            self._connections.append(conn)
            return conn

    def close(self):
        with self.cond:
            for conn in list(self._connections):
                if conn._txn is not None:
                    self._rollback_txn(conn._txn)
                    conn._txn = None
            self._closed = True
            if self._wal_file is not None:
                try:
                    self._wal_file.flush()
                    self._wal_file.close()
                finally:
                    self._wal_file = None
            self.cond.notify_all()


class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._txn: Txn | None = None
        self._closed = False

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._txn is not None:
            self._db._rollback_txn(self._txn)
            self._txn = None
        try:
            self._db._connections.remove(self)
        except ValueError:
            pass

    def execute(self, sql: str) -> QueryResult:
        if self._closed:
            raise DatabaseError("Connection is closed")
        stmt = _PARSE_CACHE.get(sql)
        if stmt is None:
            stmt = parse_sql(sql)
            if len(_PARSE_CACHE) < 4096:
                _PARSE_CACHE[sql] = stmt
        kind = stmt[0]

        if kind == "begin":
            if self._txn is not None and self._txn.status == "active":
                raise DatabaseError("Transaction already active")
            self._txn = self._db._new_txn(True, stmt[1])
            return QueryResult()

        if kind == "commit":
            if self._txn is None:
                return QueryResult()
            txn = self._txn
            self._txn = None
            self._db._commit_txn(txn)
            return QueryResult()

        if kind == "rollback":
            if self._txn is None:
                return QueryResult()
            txn = self._txn
            self._txn = None
            self._db._rollback_txn(txn)
            return QueryResult()

        if kind == "savepoint":
            txn = self._require_txn()
            with self._db.lock:
                txn.savepoints.append((stmt[1], len(txn.undo)))
            return QueryResult()

        if kind == "rollback_to":
            txn = self._require_txn()
            name = stmt[1]
            with self._db.lock:
                idx = -1
                for i in range(len(txn.savepoints) - 1, -1, -1):
                    if txn.savepoints[i][0] == name:
                        idx = i
                        break
                if idx < 0:
                    raise DatabaseError(f"Unknown savepoint: {name}")
                marker = txn.savepoints[idx][1]
                self._db._rollback_to_marker_locked(txn, marker)
                txn.savepoints = txn.savepoints[:idx + 1]
            return QueryResult()

        if kind == "release":
            txn = self._require_txn()
            name = stmt[1]
            with self._db.lock:
                idx = -1
                for i in range(len(txn.savepoints) - 1, -1, -1):
                    if txn.savepoints[i][0] == name:
                        idx = i
                        break
                if idx < 0:
                    raise DatabaseError(f"Unknown savepoint: {name}")
                txn.savepoints = txn.savepoints[:idx]
            return QueryResult()

        # Regular statement
        if self._txn is not None:
            txn = self._txn
            marker = len(txn.undo)
            try:
                return self._db._exec_stmt(stmt, txn)
            except SerializationError:
                self._txn = None
                self._db._rollback_txn(txn)
                raise
            except DatabaseError:
                with self._db.lock:
                    self._db._rollback_to_marker_locked(txn, marker)
                raise
        else:
            txn = self._db._new_txn(False, "SI")
            try:
                result = self._db._exec_stmt(stmt, txn)
                self._db._commit_txn(txn)
                return result
            except Exception:
                self._db._rollback_txn(txn)
                raise

    def _require_txn(self) -> Txn:
        if self._txn is None or self._txn.status != "active":
            raise DatabaseError("No active transaction")
        return self._txn
