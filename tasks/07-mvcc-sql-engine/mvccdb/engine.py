from __future__ import annotations

import json
import os
import re
import threading
import time
from dataclasses import dataclass, field

from mvccdb.errors import (
    DatabaseError,
    DeadlockError,
    SerializationError,
    SyntaxErrorDB,
)
from mvccdb.sql_parser import parse_sql

UNKNOWN = object()


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


def _is_truthy(value) -> bool:
    return value is not UNKNOWN and value is not None and bool(value)


def _compare(op: str, left, right):
    if left is None or right is None or left is UNKNOWN or right is UNKNOWN:
        return UNKNOWN
    try:
        if op == "=":
            return left == right
        if op in {"!=", "<>"}:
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
        return UNKNOWN
    raise DatabaseError(f"unsupported comparison {op}")


def _like_to_regex(pattern: str) -> re.Pattern:
    regex = ["^"]
    for ch in pattern:
        if ch == "%":
            regex.append(".*")
        elif ch == "_":
            regex.append(".")
        else:
            regex.append(re.escape(ch))
    regex.append("$")
    return re.compile("".join(regex), re.IGNORECASE | re.DOTALL)


def eval_expr(expr, row: dict, agg_cache: dict | None = None):
    if expr is None:
        return None
    kind = expr[0]

    if kind == "lit":
        return expr[1]
    if kind == "star":
        return "*"
    if kind == "col":
        _, qualifier, name = expr
        if qualifier:
            for prefix in (f"{qualifier}.{name}", name):
                if prefix in row:
                    return row[prefix]
            return None
        if name in row:
            return row[name]
        # Aliases and qualified names are stored directly.
        for key, value in row.items():
            if key.endswith(f".{name}"):
                return value
        raise DatabaseError(f"unknown column: {name}")
    if kind == "not":
        value = eval_expr(expr[1], row, agg_cache)
        if value is UNKNOWN or value is None:
            return UNKNOWN
        return not _is_truthy(value)
    if kind == "bin":
        op = expr[1]
        if op == "AND":
            left = eval_expr(expr[2], row, agg_cache)
            if left is False:
                return False
            right = eval_expr(expr[3], row, agg_cache)
            if right is False:
                return False
            if left is UNKNOWN or right is UNKNOWN or left is None or right is None:
                return UNKNOWN
            return _is_truthy(left) and _is_truthy(right)
        if op == "OR":
            left = eval_expr(expr[2], row, agg_cache)
            if left is True:
                return True
            right = eval_expr(expr[3], row, agg_cache)
            if right is True:
                return True
            if left is False and right is False:
                return False
            return UNKNOWN

        left = eval_expr(expr[2], row, agg_cache)
        right = eval_expr(expr[3], row, agg_cache)
        if op in {"+", "-", "*", "/"}:
            if left is None or right is None or left is UNKNOWN or right is UNKNOWN:
                return None
            if op == "+":
                return left + right
            if op == "-":
                return left - right
            if op == "*":
                return left * right
            if right == 0:
                raise DatabaseError("division by zero")
            return left / right
        return _compare(op, left, right)
    if kind == "isnull":
        value = eval_expr(expr[1], row, agg_cache)
        is_null = value is None or value is UNKNOWN
        return (not is_null) if expr[2] else is_null
    if kind == "in":
        value = eval_expr(expr[1], row, agg_cache)
        if value is None or value is UNKNOWN:
            return UNKNOWN
        has_unknown = False
        for item_expr in expr[2]:
            item = eval_expr(item_expr, row, agg_cache)
            compared = _compare("=", value, item)
            if compared is True:
                result = True
                return (not result) if expr[3] else result
            if compared is UNKNOWN:
                has_unknown = True
        if has_unknown:
            return UNKNOWN
        return expr[3]
    if kind == "between":
        value = eval_expr(expr[1], row, agg_cache)
        low = eval_expr(expr[2], row, agg_cache)
        high = eval_expr(expr[3], row, agg_cache)
        lower = _compare(">=", value, low)
        upper = _compare("<=", value, high)
        if lower is UNKNOWN or upper is UNKNOWN:
            return UNKNOWN
        return lower and upper
    if kind == "like":
        value = eval_expr(expr[1], row, agg_cache)
        pattern = eval_expr(expr[2], row, agg_cache)
        if value is None or pattern is None:
            return UNKNOWN
        return _like_to_regex(str(pattern)).fullmatch(str(value)) is not None
    if kind == "func":
        if agg_cache is not None:
            cache_key = repr(expr)
            if cache_key in agg_cache:
                return agg_cache[cache_key]
        name = expr[1]
        if name in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
            return None
        args = [eval_expr(arg, row, agg_cache) for arg in expr[2]]
        if name == "LOWER":
            return str(args[0]).lower() if args[0] is not None else None
        if name == "UPPER":
            return str(args[0]).upper() if args[0] is not None else None
        if name == "COALESCE":
            for arg in args:
                if arg is not None:
                    return arg
            return None
        raise DatabaseError(f"unsupported function {name}")
    raise DatabaseError(f"unsupported expression {expr}")


def expression_columns(expr) -> list[tuple[str | None, str]]:
    result = []
    if not isinstance(expr, tuple):
        return result
    if expr[0] == "col":
        return [(expr[1], expr[2])]
    for child in expr[1:]:
        if isinstance(child, tuple):
            result.extend(expression_columns(child))
        elif isinstance(child, list):
            for item in child:
                result.extend(expression_columns(item))
    return result


def collect_aggregates(expr, found: list | None = None):
    if found is None:
        found = []
    if not isinstance(expr, tuple):
        return found
    if expr[0] == "func" and expr[1] in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
        found.append(expr)
        return found
    for child in expr[1:]:
        if isinstance(child, tuple):
            collect_aggregates(child, found)
        elif isinstance(child, list):
            for item in child:
                if isinstance(item, tuple):
                    collect_aggregates(item, found)
    return found


class LockManager:
    def __init__(self, database: "Database"):
        self.db = database
        self.condition = threading.Condition()
        self.owners: dict[tuple[str, str], int] = {}
        self.wait_for: dict[int, int] = {}

    def acquire(self, tx: "Transaction", key: tuple[str, str]):
        with self.condition:
            while True:
                if tx.deadlock_error is not None:
                    raise tx.deadlock_error
                owner = self.owners.get(key)
                if owner is None or owner == tx.txid:
                    self.owners[key] = tx.txid
                    if key not in tx.locks:
                        tx.locks.append(key)
                    return

                self.wait_for[tx.txid] = owner
                cycle = self._cycle_from(tx.txid)
                if cycle:
                    victim_id = max(cycle)
                    self.db.request_deadlock(victim_id)
                    if victim_id == tx.txid:
                        raise DeadlockError("deadlock victim")
                self.condition.wait(timeout=0.025)

    def release_transaction(self, txid: int, keys: list[tuple[str, str]] | None = None):
        with self.condition:
            target_keys = keys if keys is not None else [
                key for key, owner in self.owners.items() if owner == txid
            ]
            for key in target_keys:
                if self.owners.get(key) == txid:
                    del self.owners[key]
            self.wait_for.pop(txid, None)
            self.condition.notify_all()

    def _cycle_from(self, start: int) -> list[int] | None:
        seen = {}
        current = start
        path = []
        while current in self.wait_for:
            if current in seen:
                begin = seen[current]
                return path[begin:]
            seen[current] = len(path)
            path.append(current)
            current = self.wait_for[current]
        return None


class Transaction:
    def __init__(self, txid: int, snapshot_seq: int, isolation: str):
        self.txid = txid
        self.snapshot_seq = snapshot_seq
        self.isolation = isolation
        self.active = True
        self.locks: list[tuple[str, str]] = []
        self.new_locks: list[tuple[str, str]] = []
        self.undo: list[tuple] = []
        self.savepoints: dict[str, int] = {}
        self.lock_marks: dict[str, int] = {}
        self.events: list[dict] = []
        self.ddl_events: list[dict] = []
        self.read_predicates: list[tuple[str, object]] = []
        self.write_olds: dict[tuple[str, str], dict] = {}
        self.deadlock_error: DeadlockError | None = None


class Database:
    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self.lock = threading.RLock()
        self.tables: dict[str, dict] = {}
        self.next_txid = 1
        self.commit_counter = 0
        self.commit_seq: dict[int, int] = {}
        self.tx_status: dict[int, str] = {}
        self.active_txs: dict[int, Transaction] = {}
        self.committed_reads: list[dict] = []
        self.lock_manager = LockManager(self)
        self.wal_file = None

        if wal_path:
            directory = os.path.dirname(os.path.abspath(wal_path))
            os.makedirs(directory, exist_ok=True)
            if os.path.exists(wal_path):
                self._replay_wal(wal_path)
            self.wal_file = open(wal_path, "a", encoding="utf-8")

    def connect(self) -> "Connection":
        return Connection(self)

    def close(self) -> None:
        with self.lock:
            if self.wal_file is not None:
                self.wal_file.flush()
                self.wal_file.close()
                self.wal_file = None

    def request_deadlock(self, txid: int):
        tx = self.active_txs.get(txid)
        if tx is not None and tx.deadlock_error is None:
            tx.deadlock_error = DeadlockError(f"transaction {txid} chosen as deadlock victim")

    def _new_tx(self, isolation: str = "snapshot") -> Transaction:
        with self.lock:
            txid = self.next_txid
            self.next_txid += 1
            tx = Transaction(txid, self.commit_counter, isolation)
            self.tx_status[txid] = "active"
            self.active_txs[txid] = tx
            return tx

    def _commit_tx(self, tx: Transaction):
        with self.lock:
            if not tx.active:
                return
            if tx.isolation == "serializable":
                self._validate_write_skew(tx)

            self.commit_counter += 1
            seq = self.commit_counter
            self.commit_seq[tx.txid] = seq
            self.tx_status[tx.txid] = "committed"
            tx.active = False

            if tx.isolation == "serializable":
                for table, predicate in tx.read_predicates:
                    self.committed_reads.append({
                        "snapshot_seq": tx.snapshot_seq,
                        "commit_seq": seq,
                        "table": table,
                        "predicate": predicate,
                        "txid": tx.txid,
                    })

            self._append_wal(tx)
            self.lock_manager.release_transaction(tx.txid, tx.locks)
            self.active_txs.pop(tx.txid, None)

    def _rollback_tx(self, tx: Transaction):
        with self.lock:
            if not tx.active and self.tx_status.get(tx.txid) == "aborted":
                self.lock_manager.release_transaction(tx.txid, tx.locks)
                self.active_txs.pop(tx.txid, None)
                return
            self._reverse_undo(tx, len(tx.undo))
            tx.active = False
            self.tx_status[tx.txid] = "aborted"
            self.lock_manager.release_transaction(tx.txid, tx.locks)
            self.active_txs.pop(tx.txid, None)

    def _reverse_undo(self, tx: Transaction, target_len: int):
        while len(tx.undo) > target_len:
            action = tx.undo.pop()
            kind = action[0]
            table_name = action[1]
            table = self.tables[table_name]
            key = action[2]
            if kind == "insert":
                versions = table["rows"].get(key, [])
                table["rows"][key] = [v for v in versions if v["xmin"] != tx.txid]
                if not table["rows"][key]:
                    del table["rows"][key]
            elif kind == "update":
                old_version, new_version, old_xmax = action[3], action[4], action[5]
                versions = table["rows"].get(key, [])
                table["rows"][key] = [v for v in versions if v is not new_version]
                old_version["xmax"] = old_xmax
            elif kind == "delete":
                old_version, old_xmax = action[3], action[4]
                old_version["xmax"] = old_xmax

    def _validate_write_skew(self, tx: Transaction):
        for (table_name, key), old_row in tx.write_olds.items():
            for reader in self.committed_reads:
                if reader["table"] != table_name:
                    continue
                if reader["txid"] == tx.txid:
                    continue
                # Reader committed while this transaction was active.
                if reader["commit_seq"] <= tx.snapshot_seq:
                    continue
                predicate = reader["predicate"]
                if predicate is None or _is_truthy(eval_expr(predicate, old_row)):
                    raise SerializationError("serializable write-skew conflict")

    def _append_wal(self, tx: Transaction):
        if self.wal_file is None:
            return
        payload = {
            "txid": tx.txid,
            "ddl": tx.ddl_events,
            "events": tx.events,
        }
        self.wal_file.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
        self.wal_file.flush()
        os.fsync(self.wal_file.fileno())

    def _replay_wal(self, path: str):
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                payload = json.loads(line)
                for ddl in payload.get("ddl", []):
                    self._apply_ddl(ddl)
                for event in payload.get("events", []):
                    self._apply_log_event(event)

    def _apply_ddl(self, ddl: dict):
        if ddl["kind"] == "table":
            self._create_table(ddl["name"], ddl["columns"], ddl["pk"], replay=True)
        elif ddl["kind"] == "index":
            table = self.tables.get(ddl["table"])
            if table is not None:
                self._create_index(table, ddl["name"], ddl["column"], replay=True)

    def _apply_log_event(self, event: dict):
        table = self.tables[event["table"]]
        key = event["key"]
        if event["op"] == "insert":
            table["rows"][key] = [self._material_version(event["row"])]
        elif event["op"] == "update":
            table["rows"][key] = [self._material_version(event["row"])]
        elif event["op"] == "delete":
            table["rows"].pop(key, None)

    @staticmethod
    def _material_version(values: dict) -> dict:
        return {"values": dict(values), "xmin": 1, "xmax": 0}

    def _create_table(self, name: str, columns: list[dict], pk: str | None, replay: bool = False):
        if name in self.tables:
            raise DatabaseError(f"table already exists: {name}")
        self.tables[name] = {
            "columns": [c["name"] for c in columns],
            "defs": columns,
            "pk": pk,
            "rows": {},
            "indexes": {},
            "index_names": {},
            "rowid": 0,
        }

    def _create_index(self, table: dict, name: str, column: str, replay: bool = False):
        if column not in table["columns"]:
            raise DatabaseError(f"unknown index column {column}")
        index: dict[object, set] = {}
        for key, versions in table["rows"].items():
            if versions:
                value = versions[-1]["values"].get(column)
                index.setdefault(value, set()).add(key)
        table["indexes"][column] = index
        table["index_names"][name] = column

    def is_version_visible(self, version: dict, tx: Transaction) -> bool:
        if version["xmax"] == tx.txid:
            return False

        if version["xmin"] != tx.txid:
            xmin_status = self.tx_status.get(version["xmin"])
            if xmin_status != "committed":
                return False
            if self.commit_seq.get(version["xmin"], 0) > tx.snapshot_seq:
                return False

        xmax = version["xmax"]
        if xmax and xmax != tx.txid:
            xmax_status = self.tx_status.get(xmax)
            if xmax_status == "committed":
                if self.commit_seq.get(xmax, 0) <= tx.snapshot_seq:
                    return False
            # Active or committed-after-snapshot deletions remain visible.
        return True

    def visible_versions(self, table: dict, tx: Transaction):
        for key, versions in table["rows"].items():
            for version in reversed(versions):
                if self.is_version_visible(version, tx):
                    yield key, version
                    break

    def latest_physical(self, table: dict, key) -> dict | None:
        versions = table["rows"].get(key)
        return versions[-1] if versions else None

    def visible_version(self, table: dict, key, tx: Transaction) -> dict | None:
        versions = table["rows"].get(key)
        if not versions:
            return None
        for version in reversed(versions):
            if self.is_version_visible(version, tx):
                return version
        return None


class Connection:
    def __init__(self, db: Database):
        self.db = db
        self.tx: Transaction | None = None
        self._ast_cache: dict[str, dict] = {}

    def close(self):
        if self.tx is not None and self.tx.active:
            self.db._rollback_tx(self.tx)
        self.tx = None

    def execute(self, sql: str) -> QueryResult:
        try:
            parsed = self._ast_cache.get(sql)
            if parsed is None:
                parsed = parse_sql(sql)
                if len(self._ast_cache) >= 1024:
                    self._ast_cache.clear()
                self._ast_cache[sql] = parsed
        except SyntaxErrorDB:
            raise
        except Exception as exc:
            raise SyntaxErrorDB(str(exc)) from exc

        kind = parsed["type"]
        if kind in {"begin", "commit", "rollback", "savepoint", "rollback_to", "release"}:
            return self._transaction_control(parsed)

        autocommit = self.tx is None
        if autocommit:
            self.tx = self.db._new_tx()

        try:
            result = self._dispatch(parsed)
            if autocommit:
                self.db._commit_tx(self.tx)
                self.tx = None
            return result
        except (SerializationError, DeadlockError):
            if self.tx is not None:
                self.db._rollback_tx(self.tx)
                self.tx = None
            raise
        except Exception:
            if autocommit and self.tx is not None:
                self.db._rollback_tx(self.tx)
                self.tx = None
            raise

    def _transaction_control(self, parsed: dict) -> QueryResult:
        kind = parsed["type"]
        if kind == "begin":
            if self.tx is not None and self.tx.active:
                raise DatabaseError("transaction already active")
            self.tx = self.db._new_tx(parsed["isolation"])
            return QueryResult()
        if self.tx is None:
            if kind == "commit":
                return QueryResult()
            if kind == "rollback":
                return QueryResult()
            raise DatabaseError("no active transaction")

        tx = self.tx
        if kind == "commit":
            self.db._commit_tx(tx)
            self.tx = None
        elif kind == "rollback":
            self.db._rollback_tx(tx)
            self.tx = None
        elif kind == "savepoint":
            tx.savepoints[parsed["name"]] = len(tx.undo)
            tx.lock_marks[parsed["name"]] = len(tx.new_locks)
        elif kind == "rollback_to":
            name = parsed["name"]
            if name not in tx.savepoints:
                raise DatabaseError(f"unknown savepoint {name}")
            undo_len = tx.savepoints[name]
            self.db._reverse_undo(tx, undo_len)
            lock_len = tx.lock_marks.get(name, 0)
            locks_to_release = tx.new_locks[lock_len:]
            if locks_to_release:
                self.db.lock_manager.release_transaction(tx.txid, locks_to_release)
                for lock_key in locks_to_release:
                    if lock_key in tx.locks:
                        tx.locks.remove(lock_key)
            tx.new_locks = tx.new_locks[:lock_len]
            tx.undo = tx.undo[:undo_len]
            for sp_name, mark in list(tx.savepoints.items()):
                if mark > undo_len:
                    del tx.savepoints[sp_name]
                    tx.lock_marks.pop(sp_name, None)
        elif kind == "release":
            tx.savepoints.pop(parsed["name"], None)
            tx.lock_marks.pop(parsed["name"], None)
        return QueryResult()

    def _dispatch(self, stmt: dict) -> QueryResult:
        kind = stmt["type"]
        if kind == "create_table":
            return self._create_table(stmt)
        if kind == "create_index":
            return self._create_index(stmt)
        if kind == "insert":
            return self._insert(stmt)
        if kind == "select":
            return self._select(stmt)
        if kind == "update":
            return self._update(stmt)
        if kind == "delete":
            return self._delete(stmt)
        raise DatabaseError(f"unsupported statement {kind}")

    def _create_table(self, stmt: dict) -> QueryResult:
        with self.db.lock:
            self.db._create_table(stmt["name"], stmt["columns"], stmt["pk"])
            self.tx.ddl_events.append({
                "kind": "table",
                "name": stmt["name"],
                "columns": stmt["columns"],
                "pk": stmt["pk"],
            })
        return QueryResult()

    def _create_index(self, stmt: dict) -> QueryResult:
        with self.db.lock:
            table = self._table(stmt["table"])
            self.db._create_index(table, stmt["name"], stmt["column"])
            self.tx.ddl_events.append({
                "kind": "index",
                "name": stmt["name"],
                "table": stmt["table"],
                "column": stmt["column"],
            })
        return QueryResult()

    def _table(self, name: str) -> dict:
        if name not in self.db.tables:
            raise DatabaseError(f"unknown table {name}")
        return self.db.tables[name]

    def _row_context(self, refs: list[tuple[dict, dict, object, dict]]) -> dict:
        context = {}
        for table_ref, table, key, version in refs:
            alias = table_ref["alias"]
            tname = table_ref["table"]
            values = version["values"]
            for column in table["columns"]:
                value = values.get(column)
                context[column] = value
                context[f"{alias}.{column}"] = value
                context[f"{tname}.{column}"] = value
            context["__key__"] = key
            context["__table__"] = tname
        return context

    def _row_matches_predicate(self, table_ref, table, key, version, where) -> bool:
        if where is None:
            return True
        context = self._row_context([(table_ref, table, key, version)])
        return _is_truthy(eval_expr(where, context))

    def _candidate_refs(self, table_ref: dict, stmt_where, lock_rows: bool = False):
        table = self._table(table_ref["table"])
        tx = self.tx
        refs = []
        indexed = self._index_equality(table, stmt_where)
        with self.db.lock:
            if indexed is not None:
                column, expected = indexed
                keys = set(table["indexes"].get(column, {}).get(expected, set()))
                for key in keys:
                    version = self.db.latest_physical(table, key)
                    if (
                        version is not None
                        and self.db.is_version_visible(version, tx)
                        and self._row_matches_predicate(
                            table_ref, table, key, version, stmt_where
                        )
                    ):
                        refs.append((table_ref, table, key, version))
            else:
                for key, version in self.db.visible_versions(table, tx):
                    if self._row_matches_predicate(
                        table_ref, table, key, version, stmt_where
                    ):
                        refs.append((table_ref, table, key, version))

        if lock_rows:
            for _, _, key, _ in refs:
                self._lock_row(table_ref["table"], key)
            # Re-read after waiting and re-check visibility, predicate and conflict.
            refreshed = []
            with self.db.lock:
                for table_ref2, table2, key, _ in refs:
                    version = self.db.visible_version(table2, key, tx)
                    if (
                        version is not None
                        and self._row_matches_predicate(
                            table_ref2, table2, key, version, stmt_where
                        )
                    ):
                        self._check_write_conflict(version)
                        refreshed.append((table_ref2, table2, key, version))
            refs = refreshed
        return refs

    def _index_equality(self, table: dict, where):
        if where is None or not table["indexes"]:
            return None
        found = []

        def walk(expr):
            if not isinstance(expr, tuple):
                return
            if expr[0] == "bin" and expr[1] == "=":
                left, right = expr[2], expr[3]
                if left[0] == "col" and right[0] == "lit":
                    col = left[2]
                    if col in table["indexes"]:
                        found.append((col, right[1]))
                elif right[0] == "col" and left[0] == "lit":
                    col = right[2]
                    if col in table["indexes"]:
                        found.append((col, left[1]))
            for child in expr[1:]:
                if isinstance(child, tuple):
                    walk(child)

        walk(where)
        return found[0] if found else None

    def _lock_row(self, table_name: str, key):
        lock_key = (table_name, str(key))
        before = len(self.tx.locks)
        self.db.lock_manager.acquire(self.tx, lock_key)
        if len(self.tx.new_locks) < len(self.tx.locks):
            self.tx.new_locks.append(lock_key)

    def _check_write_conflict(self, version: dict):
        xmax = version["xmax"]
        if xmax and xmax != self.tx.txid and self.db.tx_status.get(xmax) == "committed":
            if self.db.commit_seq.get(xmax, 0) > self.tx.snapshot_seq:
                raise SerializationError("write-write conflict")

    def _record_read(self, table_name: str, where):
        if self.tx.isolation == "serializable":
            self.tx.read_predicates.append((table_name, where))

    def _fast_index_select(self, stmt: dict):
        if (
            stmt["joins"]
            or stmt["group_by"]
            or stmt["having"] is not None
            or stmt["order_by"]
            or stmt["distinct"]
            or stmt["for_update"]
        ):
            return None

        where = stmt["where"]
        if not (
            isinstance(where, tuple)
            and where[0] == "bin"
            and where[1] == "="
            and where[2][0] == "col"
            and where[3][0] == "lit"
        ):
            return None

        from_ref = stmt["from"]
        table = self._table(from_ref["table"])
        column = where[2][2]
        expected = where[3][1]
        if column not in table["indexes"]:
            return None

        output_sources = []
        output_columns = []
        for expr, alias in stmt["items"]:
            if expr[0] == "star":
                output_sources.extend(table["columns"])
                output_columns.extend(table["columns"])
            elif expr[0] == "col":
                source_column = expr[2]
                if source_column not in table["columns"]:
                    return None
                output_sources.append(source_column)
                output_columns.append(alias or source_column)
            else:
                return None

        self._record_read(from_ref["table"], where)
        rows = []
        tx = self.tx
        db = self.db
        status = db.tx_status
        commit_seq = db.commit_seq
        snapshot_seq = tx.snapshot_seq
        current_txid = tx.txid
        physical_rows = table["rows"]
        with db.lock:
            keys = table["indexes"][column].get(expected, ())
            for key in keys:
                versions = physical_rows.get(key)
                if not versions:
                    continue
                visible = None
                for version in reversed(versions):
                    xmin = version["xmin"]
                    xmin_visible = xmin == current_txid or (
                        status.get(xmin) == "committed"
                        and commit_seq.get(xmin, 0) <= snapshot_seq
                    )
                    if not xmin_visible:
                        continue
                    xmax = version["xmax"]
                    if (
                        xmax != 0
                        and xmax != current_txid
                        and status.get(xmax) != "aborted"
                        and not (
                            status.get(xmax) == "committed"
                            and commit_seq.get(xmax, 0) > snapshot_seq
                        )
                    ):
                        continue
                    visible = version
                    break
                if visible is None:
                    continue
                values = visible["values"]
                if len(output_sources) == 1:
                    first = output_sources[0]
                    rows.append((values.get(first),))
                elif len(output_sources) == 2:
                    first, second = output_sources
                    rows.append((values.get(first), values.get(second)))
                else:
                    rows.append(tuple(values.get(name) for name in output_sources))

        if stmt["offset"]:
            rows = rows[stmt["offset"]:]
        if stmt["limit"] is not None:
            rows = rows[:stmt["limit"]]
        return QueryResult(columns=output_columns, rows=rows, rowcount=len(rows))

    def _select(self, stmt: dict) -> QueryResult:
        fast_result = self._fast_index_select(stmt)
        if fast_result is not None:
            return fast_result

        from_ref = stmt["from"]
        left_refs = self._candidate_refs(
            from_ref, stmt["where"], lock_rows=stmt["for_update"]
        )
        self._record_read(from_ref["table"], stmt["where"])

        joined = []
        for left in left_refs:
            matches = [[left]]
            for join in stmt["joins"]:
                right_ref = join["right"]
                right_table = self._table(right_ref["table"])
                right_matches = []
                for key, version in self.db.visible_versions(right_table, self.tx):
                    right = (right_ref, right_table, key, version)
                    context = self._row_context([left, right])
                    if _is_truthy(eval_expr(join["on"], context)):
                        right_matches.append(right)
                if not right_matches:
                    if join["type"] == "left":
                        null_version = {"values": {c: None for c in right_table["columns"]}}
                        right_matches = [(right_ref, right_table, None, null_version)]
                    else:
                        matches = []
                new_matches = []
                for current_left in matches:
                    for right in right_matches:
                        new_matches.append(current_left + [right])
                matches = new_matches
            joined.extend(matches)

        filtered = []
        source_rows = []
        for refs in joined:
            context = self._row_context(refs)
            if stmt["where"] is None or _is_truthy(eval_expr(stmt["where"], context)):
                filtered.append(context)
                source_rows.append(refs)

        if stmt["for_update"]:
            for refs in source_rows:
                table_ref, _, key, _ = refs[0]
                if key is not None:
                    self._lock_row(table_ref["table"], key)

        has_aggregate = any(
            collect_aggregates(item[0]) for item in stmt["items"]
        ) or any(collect_aggregates(stmt["having"]) for _ in [0])
        groups: dict[tuple, list[int]] = {}
        group_keys = []
        if stmt["group_by"]:
            for index, context in enumerate(filtered):
                key = tuple(eval_expr(expr, context) for expr in stmt["group_by"])
                if key not in groups:
                    groups[key] = []
                    group_keys.append(key)
                groups[key].append(index)
        elif has_aggregate:
            group_keys.append(())
            groups[()] = list(range(len(filtered)))
        else:
            group_keys = [(index,) for index in range(len(filtered))]
            groups = {key: [key[0]] for key in group_keys}

        output_columns = []
        for expr, alias in stmt["items"]:
            if alias:
                output_columns.append(alias)
            elif expr[0] == "star":
                output_columns.extend(self._table(from_ref["table"])["columns"])
            elif expr[0] == "col":
                output_columns.append(expr[2])
            elif expr[0] == "func":
                output_columns.append(expr[1].lower() + (f"({expr[2][0][2]})" if len(expr) > 2 and expr[2] and isinstance(expr[2][0], tuple) and expr[2][0][0] == "col" else "(*)"))
            else:
                output_columns.append(repr(expr))

        result_rows = []
        result_sources = []
        for group_key in group_keys:
            indexes = groups[group_key]
            first_context = filtered[indexes[0]] if indexes else {}
            agg_cache = self._aggregate_cache(stmt["items"], stmt["having"], filtered, indexes)
            values = []
            for expr, _alias in stmt["items"]:
                if expr[0] == "star":
                    table = self._table(from_ref["table"])
                    values.extend(first_context.get(col) for col in table["columns"])
                else:
                    values.append(eval_expr(expr, first_context, agg_cache))
            output_context = {
                output_columns[i]: values[i] for i in range(len(output_columns))
                if i < len(values)
            }
            if stmt["having"] is not None:
                having_value = eval_expr(stmt["having"], output_context, agg_cache)
                if not _is_truthy(having_value):
                    continue
            result_rows.append(tuple(values))
            result_sources.append(source_rows[indexes[0]] if indexes else [])

        if stmt["distinct"]:
            seen = set()
            distinct_rows = []
            distinct_sources = []
            for row, source in zip(result_rows, result_sources):
                if row not in seen:
                    seen.add(row)
                    distinct_rows.append(row)
                    distinct_sources.append(source)
            result_rows = distinct_rows
            result_sources = distinct_sources

        if stmt["order_by"]:
            from functools import cmp_to_key

            def order_value(pair, order_expr):
                row, source = pair
                if order_expr[0] == "col" and order_expr[2] in output_columns:
                    return row[output_columns.index(order_expr[2])]
                if source:
                    return eval_expr(order_expr, self._row_context(source))
                return eval_expr(order_expr, {})

            def compare(left_pair, right_pair):
                for order_expr, direction in stmt["order_by"]:
                    left = order_value(left_pair, order_expr)
                    right = order_value(right_pair, order_expr)
                    if left is None and right is None:
                        continue
                    if left is None:
                        return -1 if direction == "asc" else 1
                    if right is None:
                        return 1 if direction == "asc" else -1
                    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
                        cmp_result = (left > right) - (left < right)
                    else:
                        left_text, right_text = str(left), str(right)
                        cmp_result = (left_text > right_text) - (left_text < right_text)
                    if direction == "desc":
                        cmp_result = -cmp_result
                    if cmp_result != 0:
                        return cmp_result
                return 0

            paired = sorted(
                zip(result_rows, result_sources),
                key=cmp_to_key(compare),
            )
            result_rows = [row for row, _ in paired]

        if stmt["offset"]:
            result_rows = result_rows[stmt["offset"]:]
        if stmt["limit"] is not None:
            result_rows = result_rows[:stmt["limit"]]

        return QueryResult(columns=output_columns, rows=result_rows, rowcount=len(result_rows))

    def _aggregate_cache(self, items, having, filtered, indexes):
        cache = {}
        aggregate_exprs = []
        for expr, _ in items:
            aggregate_exprs.extend(collect_aggregates(expr))
        if having is not None:
            aggregate_exprs.extend(collect_aggregates(having))
        for agg in aggregate_exprs:
            cache_key = repr(agg)
            _, name, args, distinct = agg
            values = []
            for index in indexes:
                context = filtered[index]
                if name == "COUNT" and isinstance(args[0], tuple) and args[0][0] == "star":
                    values.append(1)
                else:
                    value = eval_expr(args[0], context)
                    if value is not None:
                        values.append(value)
            if distinct:
                values = list(dict.fromkeys(values))
            if name == "COUNT":
                result = len(values)
            elif not values:
                result = None
            elif name == "SUM":
                result = sum(values)
            elif name == "AVG":
                result = sum(values) / len(values)
            elif name == "MIN":
                result = min(values)
            elif name == "MAX":
                result = max(values)
            else:
                result = None
            cache[cache_key] = result
        return cache

    def _insert(self, stmt: dict) -> QueryResult:
        table_name = stmt["table"]
        table = self._table(table_name)
        tx = self.tx
        columns = stmt["columns"] or table["columns"]
        if len(columns) != len(set(columns)):
            raise DatabaseError("duplicate insert columns")
        for col in columns:
            if col not in table["columns"]:
                raise DatabaseError(f"unknown column {col}")

        count = 0
        with self.db.lock:
            for row_exprs in stmt["rows"]:
                if len(row_exprs) != len(columns):
                    raise DatabaseError("column count mismatch")
                values = {col: eval_expr(expr, {}) for col, expr in zip(columns, row_exprs)}
                for col in table["columns"]:
                    values.setdefault(col, None)
                for definition in table["defs"]:
                    if definition["not_null"] and values.get(definition["name"]) is None:
                        raise DatabaseError(f"NOT NULL violation: {definition['name']}")

                if table["pk"]:
                    key = values[table["pk"]]
                    if key is None:
                        raise DatabaseError("primary key cannot be NULL")
                    self._lock_row(table_name, key)
                    latest = self.db.latest_physical(table, key)
                    if latest is not None and self.db.is_version_visible(latest, tx):
                        raise DatabaseError(f"duplicate primary key: {key}")
                else:
                    table["rowid"] += 1
                    key = table["rowid"]

                version = {"values": values, "xmin": tx.txid, "xmax": 0}
                table["rows"].setdefault(key, []).append(version)
                for col, index in table["indexes"].items():
                    index.setdefault(values.get(col), set()).add(key)

                tx.undo.append(("insert", table_name, key))
                tx.events.append({
                    "op": "insert", "table": table_name, "key": key, "row": values,
                })
                count += 1
        return QueryResult(rowcount=count)

    def _update(self, stmt: dict) -> QueryResult:
        table_name = stmt["table"]
        table = self._table(table_name)
        tx = self.tx
        refs = self._candidate_refs({"table": table_name, "alias": table_name}, stmt["where"], lock_rows=True)
        self._record_read(table_name, stmt["where"])
        count = 0

        with self.db.lock:
            for _, _, key, current in refs:
                if current is None or not self.db.is_version_visible(current, tx):
                    continue
                self._check_write_conflict(current)
                old_values = dict(current["values"])
                tx.write_olds[(table_name, str(key))] = old_values

                new_values = dict(old_values)
                context = self._row_context([({"table": table_name, "alias": table_name}, table, key, current)])
                for column, expr in stmt["set"]:
                    if column not in table["columns"]:
                        raise DatabaseError(f"unknown column {column}")
                    new_values[column] = eval_expr(expr, context)
                for definition in table["defs"]:
                    if definition["not_null"] and new_values.get(definition["name"]) is None:
                        raise DatabaseError(f"NOT NULL violation: {definition['name']}")
                if table["pk"] and new_values[table["pk"]] != key:
                    raise DatabaseError("updating primary key is not supported")

                old_xmax = current["xmax"]
                current["xmax"] = tx.txid
                new_version = {"values": new_values, "xmin": tx.txid, "xmax": 0}
                table["rows"][key].append(new_version)
                for col, index in table["indexes"].items():
                    index.setdefault(new_values.get(col), set()).add(key)

                tx.undo.append(("update", table_name, key, current, new_version, old_xmax))
                tx.events.append({
                    "op": "update", "table": table_name, "key": key, "row": new_values,
                })
                count += 1
        return QueryResult(rowcount=count)

    def _delete(self, stmt: dict) -> QueryResult:
        table_name = stmt["table"]
        table = self._table(table_name)
        tx = self.tx
        refs = self._candidate_refs({"table": table_name, "alias": table_name}, stmt["where"], lock_rows=True)
        self._record_read(table_name, stmt["where"])
        count = 0

        with self.db.lock:
            for _, _, key, current in refs:
                if current is None or not self.db.is_version_visible(current, tx):
                    continue
                self._check_write_conflict(current)
                tx.write_olds[(table_name, str(key))] = dict(current["values"])
                old_xmax = current["xmax"]
                current["xmax"] = tx.txid
                tx.undo.append(("delete", table_name, key, current, old_xmax))
                tx.events.append({"op": "delete", "table": table_name, "key": key})
                count += 1
        return QueryResult(rowcount=count)


class _SortValue:
    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        if not isinstance(other, _SortValue):
            return NotImplemented
        a, b = self.value, other.value
        if a is None or b is None:
            return False
        if isinstance(a, (int, float)) and isinstance(b, (int, float)):
            return a < b
        return str(a) < str(b)
