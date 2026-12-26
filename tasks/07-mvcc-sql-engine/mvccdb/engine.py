from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
import re
import threading

from mvccdb.errors import DatabaseError, DeadlockError, SerializationError, SyntaxErrorDB


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


# ---------------------------------------------------------------------------
# Tokenizer
# ---------------------------------------------------------------------------

_TOKEN_RE = re.compile(
    r"""
    \s*(?:
      (?P<num>\d+\.\d+|\.\d+|\d+)
    | (?P<str>'(?:[^']|'')*')
    | (?P<word>[A-Za-z_][A-Za-z_0-9]*)
    | (?P<op><=|>=|<>|!=|=|<|>|\+|-|\*|/|\(|\)|,|\.|;)
    )
    """,
    re.VERBOSE,
)


def _tokenize(sql: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    pos = 0
    n = len(sql)
    while pos < n:
        if sql[pos].isspace():
            pos += 1
            continue
        m = _TOKEN_RE.match(sql, pos)
        if not m or m.end() == pos:
            raise SyntaxErrorDB(f"Cannot tokenize near: {sql[pos:pos+20]!r}")
        if m.group("num") is not None:
            tokens.append(("num", m.group("num")))
        elif m.group("str") is not None:
            tokens.append(("str", m.group("str")[1:-1].replace("''", "'")))
        elif m.group("word") is not None:
            tokens.append(("word", m.group("word")))
        else:
            tokens.append(("op", m.group("op")))
        pos = m.end()
    tokens.append(("eof", ""))
    return tokens


# ---------------------------------------------------------------------------
# AST helpers: expressions are plain tuples
#   ('lit', v) ('col', qual|None, name) ('bin', op, l, r) ('un', op, e)
#   ('and', l, r) ('or', l, r) ('not', e) ('isnull', e, neg)
#   ('in', e, items, neg) ('between', e, lo, hi, neg) ('like', e, pat, neg)
#   ('func', name, args, star) ('star',)
# ---------------------------------------------------------------------------

_AGG_FUNCS = {"COUNT", "SUM", "AVG", "MIN", "MAX"}


def _has_agg(node) -> bool:
    if not isinstance(node, tuple):
        return False
    if node[0] == "func" and node[1] in _AGG_FUNCS:
        return True
    return any(_has_agg(x) for x in node[1:] if isinstance(x, (tuple, list))) or (
        node[0] == "func" and any(_has_agg(a) for a in node[2])
    ) or (node[0] == "in" and any(_has_agg(a) for a in node[2]))


def _expr_text(node) -> str:
    t = node[0]
    if t == "lit":
        v = node[1]
        if v is None:
            return "NULL"
        if isinstance(v, str):
            return "'" + v.replace("'", "''") + "'"
        return str(v)
    if t == "col":
        return f"{node[1]}.{node[2]}" if node[1] else node[2]
    if t == "star":
        return "*"
    if t == "bin":
        return f"{_expr_text(node[2])} {node[1]} {_expr_text(node[3])}"
    if t == "un":
        return f"{node[1]}{_expr_text(node[2])}"
    if t in ("and", "or"):
        return f"{_expr_text(node[1])} {t.upper()} {_expr_text(node[2])}"
    if t == "not":
        return f"NOT {_expr_text(node[1])}"
    if t == "isnull":
        return f"{_expr_text(node[1])} IS {'NOT ' if node[2] else ''}NULL"
    if t == "in":
        items = ", ".join(_expr_text(a) for a in node[2])
        return f"{_expr_text(node[1])} {'NOT ' if node[3] else ''}IN ({items})"
    if t == "between":
        return f"{_expr_text(node[1])} {'NOT ' if node[4] else ''}BETWEEN {_expr_text(node[2])} AND {_expr_text(node[3])}"
    if t == "like":
        return f"{_expr_text(node[1])} {'NOT ' if node[3] else ''}LIKE {_expr_text(node[2])}"
    if t == "func":
        if node[3]:
            return f"{node[1]}(*)"
        return f"{node[1]}({', '.join(_expr_text(a) for a in node[2])})"
    return "?"


class _Parser:
    def __init__(self, sql: str):
        self.tokens = _tokenize(sql)
        self.i = 0

    def peek(self, offset: int = 0) -> tuple[str, str]:
        j = self.i + offset
        return self.tokens[j] if j < len(self.tokens) else ("eof", "")

    def next(self) -> tuple[str, str]:
        tok = self.peek()
        self.i += 1
        return tok

    def at_kw(self, *kws: str) -> bool:
        k, v = self.peek()
        return k == "word" and v.upper() in kws

    def accept_kw(self, *kws: str) -> bool:
        if self.at_kw(*kws):
            self.i += 1
            return True
        return False

    def expect_kw(self, *kws: str) -> str:
        if not self.at_kw(*kws):
            raise SyntaxErrorDB(f"Expected {'/'.join(kws)}, got {self.peek()!r}")
        return self.next()[1].upper()

    def at_op(self, *ops: str) -> bool:
        k, v = self.peek()
        return k == "op" and v in ops

    def accept_op(self, *ops: str) -> bool:
        if self.at_op(*ops):
            self.i += 1
            return True
        return False

    def expect_op(self, op: str) -> None:
        if not self.accept_op(op):
            raise SyntaxErrorDB(f"Expected {op!r}, got {self.peek()!r}")

    def ident(self) -> str:
        k, v = self.next()
        if k != "word":
            raise SyntaxErrorDB(f"Expected identifier, got {(k, v)!r}")
        return v

    # ---- statements ----

    def parse_statement(self) -> tuple:
        if self.at_kw("CREATE"):
            return self.parse_create()
        if self.at_kw("INSERT"):
            return self.parse_insert()
        if self.at_kw("SELECT"):
            return self.parse_select()
        if self.at_kw("UPDATE"):
            return self.parse_update()
        if self.at_kw("DELETE"):
            return self.parse_delete()
        if self.at_kw("BEGIN", "START"):
            self.next()
            self.accept_kw("TRANSACTION")
            serializable = False
            if self.accept_kw("ISOLATION"):
                self.expect_kw("LEVEL")
                if self.accept_kw("SERIALIZABLE"):
                    serializable = True
                elif self.accept_kw("SNAPSHOT"):
                    self.accept_kw("ISOLATION")
                else:
                    raise SyntaxErrorDB("Unknown isolation level")
            return ("begin", serializable)
        if self.at_kw("COMMIT"):
            self.next()
            self.accept_kw("TRANSACTION")
            return ("commit",)
        if self.at_kw("ROLLBACK"):
            self.next()
            self.accept_kw("TRANSACTION")
            if self.accept_kw("TO"):
                self.accept_kw("SAVEPOINT")
                return ("rollback_to", self.ident().lower())
            return ("rollback",)
        if self.at_kw("SAVEPOINT"):
            self.next()
            return ("savepoint", self.ident().lower())
        if self.at_kw("RELEASE"):
            self.next()
            self.accept_kw("SAVEPOINT")
            return ("release", self.ident().lower())
        raise SyntaxErrorDB(f"Unsupported statement near {self.peek()!r}")

    def parse_create(self) -> tuple:
        self.expect_kw("CREATE")
        if self.accept_kw("TABLE"):
            name = self.ident().lower()
            self.expect_op("(")
            cols: list[tuple[str, str, bool, bool]] = []
            while True:
                cname = self.ident().lower()
                ctype = self.expect_kw("INT", "INTEGER", "TEXT", "VARCHAR", "FLOAT", "REAL")
                if ctype in ("INT", "INTEGER"):
                    ctype = "INT"
                elif ctype in ("TEXT", "VARCHAR"):
                    ctype = "TEXT"
                else:
                    ctype = "FLOAT"
                if self.at_op("("):  # VARCHAR(n)
                    self.next()
                    self.next()
                    self.expect_op(")")
                pk = False
                nn = False
                while True:
                    if self.at_kw("PRIMARY"):
                        self.next()
                        self.expect_kw("KEY")
                        pk = True
                    elif self.at_kw("NOT"):
                        self.next()
                        self.expect_kw("NULL")
                        nn = True
                    else:
                        break
                cols.append((cname, ctype, pk, nn))
                if self.accept_op(","):
                    continue
                break
            self.expect_op(")")
            return ("create_table", name, cols)
        if self.accept_kw("INDEX"):
            iname = self.ident().lower()
            self.expect_kw("ON")
            tname = self.ident().lower()
            self.expect_op("(")
            col = self.ident().lower()
            self.expect_op(")")
            return ("create_index", iname, tname, col)
        raise SyntaxErrorDB("Expected TABLE or INDEX after CREATE")

    def parse_insert(self) -> tuple:
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        tname = self.ident().lower()
        cols = None
        if self.accept_op("("):
            cols = [self.ident().lower()]
            while self.accept_op(","):
                cols.append(self.ident().lower())
            self.expect_op(")")
        self.expect_kw("VALUES")
        rows = []
        while True:
            self.expect_op("(")
            vals = [self.parse_expr()]
            while self.accept_op(","):
                vals.append(self.parse_expr())
            self.expect_op(")")
            rows.append(vals)
            if self.accept_op(","):
                continue
            break
        return ("insert", tname, cols, rows)

    def parse_update(self) -> tuple:
        self.expect_kw("UPDATE")
        tname = self.ident().lower()
        self.expect_kw("SET")
        assigns = []
        while True:
            col = self.ident().lower()
            self.expect_op("=")
            assigns.append((col, self.parse_expr()))
            if self.accept_op(","):
                continue
            break
        where = None
        if self.accept_kw("WHERE"):
            where = self.parse_expr()
        return ("update", tname, assigns, where)

    def parse_delete(self) -> tuple:
        self.expect_kw("DELETE")
        self.expect_kw("FROM")
        tname = self.ident().lower()
        where = None
        if self.accept_kw("WHERE"):
            where = self.parse_expr()
        return ("delete", tname, where)

    def parse_select(self) -> tuple:
        self.expect_kw("SELECT")
        distinct = self.accept_kw("DISTINCT")
        items = []
        while True:
            if self.at_op("*"):
                self.next()
                items.append((("star",), None))
            else:
                e = self.parse_expr()
                alias = None
                if self.accept_kw("AS"):
                    alias = self.ident()
                elif self.peek()[0] == "word" and not self.at_kw(
                    "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET",
                    "FOR", "INNER", "LEFT", "JOIN", "ON", "ASC", "DESC",
                ):
                    alias = self.ident()
                items.append((e, alias))
            if self.accept_op(","):
                continue
            break
        self.expect_kw("FROM")
        table = self.ident().lower()
        alias = None
        if self.accept_kw("AS"):
            alias = self.ident().lower()
        elif self.peek()[0] == "word" and not self.at_kw(
            "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FOR",
            "INNER", "LEFT", "JOIN", "ON", "SET",
        ):
            alias = self.ident().lower()
        joins = []
        while True:
            kind = None
            if self.accept_kw("INNER"):
                self.expect_kw("JOIN")
                kind = "inner"
            elif self.accept_kw("LEFT"):
                self.accept_kw("OUTER")
                self.expect_kw("JOIN")
                kind = "left"
            elif self.accept_kw("JOIN"):
                kind = "inner"
            else:
                break
            jt = self.ident().lower()
            ja = None
            if self.accept_kw("AS"):
                ja = self.ident().lower()
            elif self.peek()[0] == "word" and not self.at_kw("ON", "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING"):
                ja = self.ident().lower()
            self.expect_kw("ON")
            cond = self.parse_expr()
            joins.append((kind, jt, ja, cond))
        where = None
        if self.accept_kw("WHERE"):
            where = self.parse_expr()
        group_by = None
        if self.accept_kw("GROUP"):
            self.expect_kw("BY")
            group_by = [self.parse_expr()]
            while self.accept_op(","):
                group_by.append(self.parse_expr())
        having = None
        if self.accept_kw("HAVING"):
            having = self.parse_expr()
        order_by = None
        if self.accept_kw("ORDER"):
            self.expect_kw("BY")
            order_by = []
            while True:
                e = self.parse_expr()
                desc = False
                if self.accept_kw("DESC"):
                    desc = True
                else:
                    self.accept_kw("ASC")
                order_by.append((e, desc))
                if self.accept_op(","):
                    continue
                break
        limit = None
        offset = None
        if self.accept_kw("LIMIT"):
            limit = int(self.next()[1])
        if self.accept_kw("OFFSET"):
            offset = int(self.next()[1])
        for_update = False
        if self.accept_kw("FOR"):
            self.expect_kw("UPDATE")
            for_update = True
        return ("select", {
            "distinct": distinct, "items": items, "table": table, "alias": alias,
            "joins": joins, "where": where, "group_by": group_by, "having": having,
            "order_by": order_by, "limit": limit, "offset": offset,
            "for_update": for_update,
        })

    # ---- expressions (precedence climbing) ----

    def parse_expr(self):
        return self.parse_or()

    def parse_or(self):
        left = self.parse_and()
        while self.accept_kw("OR"):
            left = ("or", left, self.parse_and())
        return left

    def parse_and(self):
        left = self.parse_not()
        while self.accept_kw("AND"):
            left = ("and", left, self.parse_not())
        return left

    def parse_not(self):
        if self.accept_kw("NOT"):
            return ("not", self.parse_not())
        return self.parse_predicate()

    def parse_predicate(self):
        left = self.parse_additive()
        while True:
            if self.at_op("=", "!=", "<>", "<", "<=", ">", ">="):
                op = self.next()[1]
                if op == "<>":
                    op = "!="
                left = ("bin", op, left, self.parse_additive())
                continue
            if self.at_kw("IS"):
                self.next()
                neg = self.accept_kw("NOT")
                self.expect_kw("NULL")
                left = ("isnull", left, neg)
                continue
            neg = False
            save = self.i
            if self.accept_kw("NOT"):
                neg = True
            if self.accept_kw("IN"):
                self.expect_op("(")
                items = [self.parse_expr()]
                while self.accept_op(","):
                    items.append(self.parse_expr())
                self.expect_op(")")
                left = ("in", left, items, neg)
                continue
            if self.accept_kw("BETWEEN"):
                lo = self.parse_additive()
                self.expect_kw("AND")
                hi = self.parse_additive()
                left = ("between", left, lo, hi, neg)
                continue
            if self.accept_kw("LIKE"):
                pat = self.parse_additive()
                left = ("like", left, pat, neg)
                continue
            if neg:
                self.i = save
            break
        return left

    def parse_additive(self):
        left = self.parse_multiplicative()
        while self.at_op("+", "-"):
            op = self.next()[1]
            left = ("bin", op, left, self.parse_multiplicative())
        return left

    def parse_multiplicative(self):
        left = self.parse_unary()
        while self.at_op("*", "/"):
            op = self.next()[1]
            left = ("bin", op, left, self.parse_unary())
        return left

    def parse_unary(self):
        if self.accept_op("-"):
            return ("un", "-", self.parse_unary())
        if self.accept_op("+"):
            return self.parse_unary()
        return self.parse_primary()

    def parse_primary(self):
        k, v = self.peek()
        if k == "num":
            self.next()
            if "." in v:
                return ("lit", float(v))
            return ("lit", int(v))
        if k == "str":
            self.next()
            return ("lit", v)
        if k == "op" and v == "(":
            self.next()
            e = self.parse_expr()
            self.expect_op(")")
            return e
        if k == "word":
            up = v.upper()
            if up == "NULL":
                self.next()
                return ("lit", None)
            if up == "TRUE":
                self.next()
                return ("lit", True)
            if up == "FALSE":
                self.next()
                return ("lit", False)
            self.next()
            if self.at_op("("):
                self.next()
                fname = up
                star = False
                args = []
                if self.at_op("*"):
                    self.next()
                    star = True
                elif not self.at_op(")"):
                    args.append(self.parse_expr())
                    while self.accept_op(","):
                        args.append(self.parse_expr())
                self.expect_op(")")
                return ("func", fname, args, star)
            if self.at_op("."):
                self.next()
                k2, v2 = self.next()
                if k2 != "word":
                    raise SyntaxErrorDB("Expected column name after '.'")
                return ("col", v.lower(), v2.lower())
            return ("col", None, v.lower())
        raise SyntaxErrorDB(f"Unexpected token {(k, v)!r} in expression")


# ---------------------------------------------------------------------------
# Three-valued evaluation
# ---------------------------------------------------------------------------

def _truth(v) -> bool:
    return v is True


def _and3(a, b):
    if a is False or b is False:
        return False
    if a is True and b is True:
        return True
    return None


def _or3(a, b):
    if a is True or b is True:
        return True
    if a is False and b is False:
        return False
    return None


def _not3(a):
    if a is None:
        return None
    return not a


def _like_to_regex(pattern: str) -> re.Pattern:
    out = []
    for ch in pattern:
        if ch == "%":
            out.append(".*")
        elif ch == "_":
            out.append(".")
        else:
            out.append(re.escape(ch))
    return re.compile("".join(out), re.DOTALL)


class _Eval:
    """Expression evaluator over a row environment (and optional group)."""

    def __init__(self, env: dict, group: list[dict] | None = None):
        self.env = env
        self.group = group

    def eval(self, node):
        t = node[0]
        if t == "lit":
            return node[1]
        if t == "col":
            qual, name = node[1], node[2]
            key = f"{qual}.{name}" if qual else name
            if key in self.env:
                return self.env[key]
            if qual is None:
                # try qualified suffix match
                matches = [v for k, v in self.env.items() if k.endswith("." + name)]
                if len(matches) == 1:
                    return matches[0]
            raise DatabaseError(f"Unknown column: {key}")
        if t == "bin":
            op = node[1]
            a = self.eval(node[2])
            b = self.eval(node[3])
            if op in ("+", "-", "*", "/"):
                if a is None or b is None:
                    return None
                if op == "+":
                    return a + b
                if op == "-":
                    return a - b
                if op == "*":
                    return a * b
                if b == 0:
                    return None
                return a / b
            if a is None or b is None:
                return None
            if op == "=":
                return a == b
            if op == "!=":
                return a != b
            try:
                if op == "<":
                    return a < b
                if op == "<=":
                    return a <= b
                if op == ">":
                    return a > b
                return a >= b
            except TypeError:
                raise DatabaseError(f"Cannot compare {a!r} and {b!r}")
        if t == "un":
            a = self.eval(node[2])
            if a is None:
                return None
            return -a
        if t == "and":
            return _and3(self.eval(node[1]), self.eval(node[2]))
        if t == "or":
            return _or3(self.eval(node[1]), self.eval(node[2]))
        if t == "not":
            return _not3(self.eval(node[1]))
        if t == "isnull":
            a = self.eval(node[1])
            return (a is not None) if node[2] else (a is None)
        if t == "in":
            a = self.eval(node[1])
            if a is None:
                return None
            vals = [self.eval(x) for x in node[2]]
            if a in vals:
                res = True
            elif any(v is None for v in vals):
                res = None
            else:
                res = False
            return _not3(res) if node[3] else res
        if t == "between":
            a = self.eval(node[1])
            lo = self.eval(node[2])
            hi = self.eval(node[3])
            res = _and3(
                None if a is None or lo is None else a >= lo,
                None if a is None or hi is None else a <= hi,
            )
            return _not3(res) if node[4] else res
        if t == "like":
            a = self.eval(node[1])
            p = self.eval(node[2])
            if a is None or p is None:
                return None
            res = _like_to_regex(str(p)).fullmatch(str(a)) is not None
            return (not res) if node[3] else res
        if t == "func":
            return self.eval_func(node)
        raise DatabaseError(f"Cannot evaluate node {node!r}")

    def eval_func(self, node):
        fname, args, star = node[1], node[2], node[3]
        if fname in _AGG_FUNCS:
            if self.group is None:
                raise DatabaseError(f"Aggregate {fname} outside aggregate context")
            if fname == "COUNT":
                if star:
                    return len(self.group)
                vals = [_Eval(env).eval(args[0]) for env in self.group]
                return sum(1 for v in vals if v is not None)
            vals = [_Eval(env).eval(args[0]) for env in self.group]
            vals = [v for v in vals if v is not None]
            if not vals:
                return None
            if fname == "SUM":
                return sum(vals)
            if fname == "AVG":
                return sum(vals) / len(vals)
            if fname == "MIN":
                return min(vals)
            return max(vals)
        vals = [self.eval(a) for a in args]
        if fname in ("ABS", "ROUND", "UPPER", "LOWER", "LENGTH", "COALESCE"):
            if fname == "COALESCE":
                for v in vals:
                    if v is not None:
                        return v
                return None
            if vals[0] is None:
                return None
            if fname == "ABS":
                return abs(vals[0])
            if fname == "ROUND":
                return round(vals[0], int(vals[1]) if len(vals) > 1 else 0)
            if fname == "UPPER":
                return str(vals[0]).upper()
            if fname == "LOWER":
                return str(vals[0]).lower()
            return len(str(vals[0]))
        raise DatabaseError(f"Unknown function: {fname}")


# ---------------------------------------------------------------------------
# Storage: MVCC version chains, tables, secondary indexes
# ---------------------------------------------------------------------------

class _Version:
    __slots__ = ("data", "xmin", "xmax")

    def __init__(self, data: tuple, xmin: int):
        self.data = data
        self.xmin = xmin
        self.xmax: int | None = None


class _Row:
    __slots__ = ("versions", "committed")

    def __init__(self):
        self.versions: list[_Version] = []
        self.committed: _Version | None = None


class _Table:
    def __init__(self, name: str, cols: list[tuple[str, str, bool, bool]]):
        self.name = name
        self.columns = [c[0] for c in cols]
        self.types = {c[0]: c[1] for c in cols}
        self.pk = next((c[0] for c in cols if c[2]), None)
        self.not_null = {c[0] for c in cols if c[3]}
        if self.pk:
            self.not_null.add(self.pk)
        self.col_idx = {c: i for i, c in enumerate(self.columns)}
        self.rows: dict[object, _Row] = {}
        self.indexes: dict[str, dict[object, set]] = {}
        self.index_names: dict[str, str] = {}
        self.next_rowid = 1


class _Txn:
    def __init__(self, tid: int, snapshot_seq: int, serializable: bool):
        self.tid = tid
        self.status = "active"
        self.commit_seq = -1
        self.snapshot_seq = snapshot_seq
        self.serializable = serializable
        self.journal: list[tuple] = []
        self.locks: list[tuple[str, object]] = []
        self.reads: list[tuple[str, object]] = []
        self.writes_meta: list[tuple] = []  # (table, key, old_data, new_data, new_version)
        self.savepoints: list[tuple] = []
        self.tables_written: set[str] = set()


def _coerce(val, ctype: str):
    if val is None:
        return None
    if ctype == "INT":
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, int):
            return val
        if isinstance(val, float) and val.is_integer():
            return int(val)
        raise DatabaseError(f"Value {val!r} is not an INT")
    if ctype == "FLOAT":
        if isinstance(val, (int, float)):
            return float(val)
        raise DatabaseError(f"Value {val!r} is not a FLOAT")
    if isinstance(val, str):
        return val
    if isinstance(val, (int, float)):
        return str(val)
    raise DatabaseError(f"Value {val!r} is not TEXT")


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

class Database:
    """Pure-Python MVCC transactional SQL engine (stdlib only, no sqlite3)."""

    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._latch = threading.Condition(threading.RLock())
        self._tables: dict[str, _Table] = {}
        self._txns: dict[int, _Txn] = {}
        self._tid_counter = 0
        self._commit_counter = 0
        self._row_locks: dict[tuple[str, object], int] = {}
        self._waits: dict[int, int] = {}
        self._committed_meta: list[_Txn] = []
        self._wal_file = None
        self._closed = False
        if wal_path:
            self._replay_wal(wal_path)
            self._wal_file = open(wal_path, "a", encoding="utf-8")

    def connect(self) -> "Connection":
        return Connection(self)

    def close(self) -> None:
        with self._latch:
            if self._wal_file is not None:
                try:
                    self._wal_file.flush()
                    os.fsync(self._wal_file.fileno())
                except OSError:
                    pass
                self._wal_file.close()
                self._wal_file = None
            self._closed = True

    # ---- txn lifecycle ----

    def _new_tid(self) -> int:
        self._tid_counter += 1
        return self._tid_counter

    def _begin_txn(self, serializable: bool = False) -> _Txn:
        txn = _Txn(self._new_tid(), self._commit_counter, serializable)
        self._txns[txn.tid] = txn
        return txn

    def _has_cycle(self, start: int) -> bool:
        cur = self._waits.get(start)
        seen = 0
        while cur is not None and seen <= len(self._waits) + 1:
            if cur == start:
                return True
            cur = self._waits.get(cur)
            seen += 1
        return False

    def _release_locks(self, txn: _Txn) -> None:
        for lk in txn.locks:
            if self._row_locks.get(lk) == txn.tid:
                del self._row_locks[lk]
        txn.locks.clear()
        self._waits.pop(txn.tid, None)
        self._latch.notify_all()

    def _undo_to(self, txn: _Txn, jmark: int, lmark: int, rmark: int, wmark: int) -> None:
        while len(txn.journal) > jmark:
            kind, tname, key, newv, oldv = txn.journal.pop()
            table = self._tables.get(tname)
            if table is None:
                continue
            row = table.rows.get(key)
            if kind == "i":
                if row is not None:
                    if newv in row.versions:
                        row.versions.remove(newv)
                    if not row.versions:
                        del table.rows[key]
            elif kind == "d":
                if oldv is not None:
                    oldv.xmax = None
            else:  # 'u'
                if row is not None and newv in row.versions:
                    row.versions.remove(newv)
                if oldv is not None:
                    oldv.xmax = None
        while len(txn.locks) > lmark:
            lk = txn.locks.pop()
            if self._row_locks.get(lk) == txn.tid:
                del self._row_locks[lk]
        del txn.reads[rmark:]
        del txn.writes_meta[wmark:]
        txn.tables_written = {w[0] for w in txn.writes_meta}
        self._latch.notify_all()

    def _abort_txn(self, txn: _Txn) -> None:
        if txn.status != "active":
            return
        self._undo_to(txn, 0, 0, 0, 0)
        txn.status = "aborted"
        txn.savepoints.clear()
        self._release_locks(txn)

    def _acquire_lock(self, txn: _Txn, tname: str, key) -> None:
        lk = (tname, key)
        while True:
            owner = self._row_locks.get(lk)
            if owner is None:
                self._row_locks[lk] = txn.tid
                txn.locks.append(lk)
                return
            if owner == txn.tid:
                return
            ot = self._txns.get(owner)
            if ot is None or ot.status != "active":
                del self._row_locks[lk]
                continue
            # register wait edge and detect cycles immediately (<300ms)
            self._waits[txn.tid] = owner
            if self._has_cycle(txn.tid):
                del self._waits[txn.tid]
                self._abort_txn(txn)
                raise DeadlockError("Wait-for graph cycle: transaction chosen as victim")
            self._latch.wait_for(
                lambda: self._row_locks.get(lk) in (None, txn.tid) or txn.status != "active"
            )
            self._waits.pop(txn.tid, None)
            if txn.status != "active":
                raise DeadlockError("Transaction aborted while waiting for row lock")

    # ---- visibility ----

    def _creator_visible(self, v: _Version, txn: _Txn) -> bool:
        if v.xmin == txn.tid:
            return True
        ct = self._txns.get(v.xmin)
        return ct is not None and ct.status == "committed" and ct.commit_seq <= txn.snapshot_seq

    def _deleted_for(self, v: _Version, txn: _Txn) -> bool:
        if v.xmax is None:
            return False
        if v.xmax == txn.tid:
            return True
        dt = self._txns.get(v.xmax)
        return dt is not None and dt.status == "committed" and dt.commit_seq <= txn.snapshot_seq

    def _visible_version(self, row: _Row, txn: _Txn) -> _Version | None:
        for v in reversed(row.versions):
            if self._creator_visible(v, txn) and not self._deleted_for(v, txn):
                return v
        return None

    # ---- indexes ----

    def _index_add(self, table: _Table, key, data: tuple) -> None:
        for col, bucket in table.indexes.items():
            val = data[table.col_idx[col]]
            bucket.setdefault(val, set()).add(key)

    def _index_remove(self, table: _Table, key, data: tuple) -> None:
        for col, bucket in table.indexes.items():
            val = data[table.col_idx[col]]
            s = bucket.get(val)
            if s is not None:
                s.discard(key)
                if not s:
                    del bucket[val]

    @staticmethod
    def _and_conjuncts(node):
        if node is None:
            return []
        if node[0] == "and":
            return Database._and_conjuncts(node[1]) + Database._and_conjuncts(node[2])
        return [node]

    def _index_lookup(self, table: _Table, where):
        """Return (candidate_keys, exact_single_equality) or (None, False)."""
        if where is None:
            return None, False
        conjuncts = self._and_conjuncts(where)
        for c in conjuncts:
            if c[0] != "bin" or c[1] != "=":
                continue
            l, r = c[2], c[3]
            col = None
            lit = None
            if l[0] == "col" and r[0] == "lit":
                col, lit = l[2], r[1]
            elif r[0] == "col" and l[0] == "lit":
                col, lit = r[2], l[1]
            if col is None or lit is None or col not in table.indexes:
                continue
            keys = list(table.indexes[col].get(lit, ()))
            exact = len(conjuncts) == 1
            return keys, exact
        return None, False

    # ---- scans ----

    def _env(self, table: _Table, v: _Version) -> dict:
        return dict(zip(table.columns, v.data))

    def _scan(self, txn: _Txn, table: _Table, where, record_read: bool = True):
        fast = txn.snapshot_seq == self._commit_counter and table.name not in txn.tables_written
        candidates = None
        if fast:
            candidates, _exact = self._index_lookup(table, where)
        out = []
        if candidates is not None:
            for key in candidates:
                row = table.rows.get(key)
                if row is None or row.committed is None:
                    continue
                v = row.committed
                env = self._env(table, v)
                if where is None or _truth(_Eval(env).eval(where)):
                    out.append((key, v, env))
        else:
            for key, row in table.rows.items():
                if fast and table.name not in txn.tables_written:
                    v = row.committed
                else:
                    v = self._visible_version(row, txn)
                if v is None:
                    continue
                env = self._env(table, v)
                if where is None or _truth(_Eval(env).eval(where)):
                    out.append((key, v, env))
        if record_read and txn.serializable:
            txn.reads.append((table.name, where))
        return out

    # ---- SSI ----

    def _intersects(self, reads, writes_meta) -> bool:
        for tname, pred in reads:
            for w in writes_meta:
                if w[0] != tname:
                    continue
                if pred is None:
                    return True
                table = self._tables.get(tname)
                if table is None:
                    continue
                for data in (w[2], w[3]):
                    if data is None:
                        continue
                    env = dict(zip(table.columns, data))
                    try:
                        if _truth(_Eval(env).eval(pred)):
                            return True
                    except DatabaseError:
                        return True
        return False

    def _prune_meta(self) -> None:
        active_snaps = [t.snapshot_seq for t in self._txns.values() if t.status == "active"]
        min_snap = min(active_snaps) if active_snaps else self._commit_counter
        self._committed_meta = [c for c in self._committed_meta if c.commit_seq > min_snap]

    # ---- commit / WAL ----

    def _wal_append(self, record: dict) -> None:
        if self._wal_file is not None:
            self._wal_file.write(json.dumps(record, separators=(",", ":")) + "\n")
            self._wal_file.flush()

    def _commit_txn(self, txn: _Txn) -> None:
        if txn.serializable:
            for c in self._committed_meta:
                if c.tid != txn.tid and c.commit_seq > txn.snapshot_seq:
                    if self._intersects(txn.reads, c.writes_meta) and self._intersects(
                        c.reads, txn.writes_meta
                    ):
                        self._abort_txn(txn)
                        raise SerializationError("Serializable write-skew conflict")
        self._commit_counter += 1
        txn.commit_seq = self._commit_counter
        txn.status = "committed"
        writes = []
        for tname, key, old, new, newv in txn.writes_meta:
            table = self._tables[tname]
            row = table.rows.get(key)
            if old is not None:
                self._index_remove(table, key, old)
            if new is not None:
                self._index_add(table, key, new)
            if row is not None:
                if new is None:
                    row.committed = None
                else:
                    row.committed = newv
            writes.append({
                "t": tname, "k": key,
                "op": "d" if new is None else ("i" if old is None else "u"),
                "d": list(new) if new is not None else None,
            })
        if writes:
            self._wal_append({"writes": writes})
        self._release_locks(txn)
        if txn.reads or txn.writes_meta:
            self._committed_meta.append(txn)
        self._prune_meta()

    def _replay_wal(self, path: str) -> None:
        if not os.path.exists(path):
            return
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    break  # torn tail: ignore
                for ddl in rec.get("ddl", []):
                    if ddl["kind"] == "table":
                        t = _Table(ddl["name"], [tuple(c) for c in ddl["cols"]])
                        self._tables[t.name] = t
                    elif ddl["kind"] == "index":
                        t = self._tables[ddl["table"]]
                        t.indexes[ddl["column"]] = {}
                        t.index_names[ddl["column"]] = ddl["name"]
                        for key, row in t.rows.items():
                            if row.committed is not None:
                                self._index_add(t, key, row.committed.data)
                writes = rec.get("writes", [])
                if not writes:
                    continue
                self._commit_counter += 1
                tid = self._new_tid()
                t = _Txn(tid, self._commit_counter - 1, False)
                t.status = "committed"
                t.commit_seq = self._commit_counter
                self._txns[tid] = t
                for w in writes:
                    table = self._tables[w["t"]]
                    key = w["k"]
                    row = table.rows.get(key)
                    if row is None:
                        row = _Row()
                        table.rows[key] = row
                    if row.committed is not None:
                        self._index_remove(table, key, row.committed.data)
                    if w["op"] == "d":
                        if row.committed is not None:
                            row.committed.xmax = tid
                        row.committed = None
                    else:
                        v = _Version(tuple(w["d"]), tid)
                        if row.committed is not None:
                            row.committed.xmax = tid
                        row.versions.append(v)
                        row.committed = v
                        self._index_add(table, key, v.data)
                    if table.pk is None and isinstance(key, int) and key >= table.next_rowid:
                        table.next_rowid = key + 1

    # ---- statement execution ----

    def _get_table(self, name: str) -> _Table:
        t = self._tables.get(name)
        if t is None:
            raise DatabaseError(f"Unknown table: {name}")
        return t

    def _exec_create_table(self, stmt) -> QueryResult:
        _, name, cols = stmt
        if name in self._tables:
            raise DatabaseError(f"Table already exists: {name}")
        if len({c[0] for c in cols}) != len(cols):
            raise DatabaseError("Duplicate column name")
        pks = [c for c in cols if c[2]]
        if len(pks) > 1:
            raise DatabaseError("Multiple primary keys")
        self._tables[name] = _Table(name, cols)
        self._wal_append({"ddl": [{"kind": "table", "name": name, "cols": cols}]})
        return QueryResult()

    def _exec_create_index(self, stmt) -> QueryResult:
        _, iname, tname, col = stmt
        table = self._get_table(tname)
        if col not in table.col_idx:
            raise DatabaseError(f"Unknown column: {col}")
        if col in table.indexes:
            raise DatabaseError(f"Index already exists on {tname}.{col}")
        table.indexes[col] = {}
        table.index_names[col] = iname
        for key, row in table.rows.items():
            if row.committed is not None:
                self._index_add(table, key, row.committed.data)
        self._wal_append({"ddl": [{"kind": "index", "name": iname, "table": tname, "column": col}]})
        return QueryResult()

    def _row_key(self, table: _Table, data: tuple):
        if table.pk is not None:
            return data[table.col_idx[table.pk]]
        key = table.next_rowid
        table.next_rowid += 1
        return key

    def _check_constraints(self, table: _Table, data: tuple) -> None:
        for col in table.not_null:
            if data[table.col_idx[col]] is None:
                raise DatabaseError(f"NOT NULL constraint failed: {table.name}.{col}")

    def _exec_insert(self, txn: _Txn, stmt) -> QueryResult:
        _, tname, cols, rows_vals = stmt
        table = self._get_table(tname)
        if cols is None:
            cols = table.columns
        for c in cols:
            if c not in table.col_idx:
                raise DatabaseError(f"Unknown column: {c}")
        count = 0
        for vals in rows_vals:
            if len(vals) != len(cols):
                raise DatabaseError("Column count does not match value count")
            env = {}
            row_dict = dict.fromkeys(table.columns)
            for c, expr in zip(cols, vals):
                v = _Eval(env).eval(expr)
                row_dict[c] = _coerce(v, table.types[c])
            data = tuple(row_dict[c] for c in table.columns)
            self._check_constraints(table, data)
            if table.pk is not None:
                key = data[table.col_idx[table.pk]]
                self._insert_with_key(txn, table, key, data)
            else:
                key = self._row_key(table, data)
                row = _Row()
                table.rows[key] = row
                v = _Version(data, txn.tid)
                row.versions.append(v)
                txn.journal.append(("i", tname, key, v, None))
                txn.writes_meta.append((tname, key, None, data, v))
                txn.tables_written.add(tname)
                self._acquire_lock(txn, tname, key)
            count += 1
        return QueryResult(rowcount=count)

    def _insert_with_key(self, txn: _Txn, table: _Table, key, data: tuple) -> None:
        while True:
            row = table.rows.get(key)
            if row is None:
                row = _Row()
                table.rows[key] = row
                v = _Version(data, txn.tid)
                row.versions.append(v)
                txn.journal.append(("i", table.name, key, v, None))
                txn.writes_meta.append((table.name, key, None, data, v))
                txn.tables_written.add(table.name)
                self._acquire_lock(txn, table.name, key)
                return
            vis = self._visible_version(row, txn)
            if vis is not None:
                raise DatabaseError(f"Duplicate primary key: {key!r}")
            latest = row.versions[-1]
            # a concurrent transaction already committed a live version of this key
            ct = self._txns.get(latest.xmin)
            if (
                latest.xmin != txn.tid
                and latest.xmax is None
                and ct is not None
                and ct.status == "committed"
                and ct.commit_seq > txn.snapshot_seq
            ):
                raise SerializationError("Concurrent insert of same primary key")
            blocker = None
            if latest.xmin != txn.tid:
                ct = self._txns.get(latest.xmin)
                if ct is not None and ct.status == "active":
                    blocker = latest.xmin
            if blocker is None and latest.xmax is not None and latest.xmax != txn.tid:
                dt = self._txns.get(latest.xmax)
                if dt is not None and dt.status == "active":
                    blocker = latest.xmax
            if blocker is not None:
                self._acquire_lock(txn, table.name, key)
                # re-check after the blocker finished
                vis = self._visible_version(row, txn)
                if vis is not None:
                    raise DatabaseError(f"Duplicate primary key: {key!r}")
                continue
            v = _Version(data, txn.tid)
            row.versions.append(v)
            txn.journal.append(("i", table.name, key, v, None))
            txn.writes_meta.append((table.name, key, None, data, v))
            txn.tables_written.add(table.name)
            self._acquire_lock(txn, table.name, key)
            return

    def _check_write_conflict(self, txn: _Txn, v: _Version) -> None:
        if v.xmax is not None and v.xmax != txn.tid:
            dt = self._txns.get(v.xmax)
            if dt is not None and dt.status == "committed" and dt.commit_seq > txn.snapshot_seq:
                raise SerializationError("Write-write conflict (first committer wins)")

    def _exec_update(self, txn: _Txn, stmt) -> QueryResult:
        _, tname, assigns, where = stmt
        table = self._get_table(tname)
        for c, _e in assigns:
            if c not in table.col_idx:
                raise DatabaseError(f"Unknown column: {c}")
        matched = self._scan(txn, table, where)
        count = 0
        for key, v, env in matched:
            self._acquire_lock(txn, tname, key)
            row = table.rows.get(key)
            cur = self._visible_version(row, txn) if row is not None else None
            if cur is None:
                raise SerializationError("Row concurrently deleted (first committer wins)")
            self._check_write_conflict(txn, cur)
            new_dict = dict(zip(table.columns, cur.data))
            for c, expr in assigns:
                new_dict[c] = _coerce(_Eval(env).eval(expr), table.types[c])
            new_data = tuple(new_dict[c] for c in table.columns)
            self._check_constraints(table, new_data)
            old_data = cur.data
            if table.pk is not None:
                new_key = new_data[table.col_idx[table.pk]]
                if new_key != key:
                    # primary key move: delete old + insert new
                    cur.xmax = txn.tid
                    txn.journal.append(("d", tname, key, None, cur))
                    txn.writes_meta.append((tname, key, old_data, None, None))
                    self._insert_with_key(txn, table, new_key, new_data)
                    count += 1
                    continue
            cur.xmax = txn.tid
            nv = _Version(new_data, txn.tid)
            row.versions.append(nv)
            txn.journal.append(("u", tname, key, nv, cur))
            txn.writes_meta.append((tname, key, old_data, new_data, nv))
            txn.tables_written.add(tname)
            count += 1
        return QueryResult(rowcount=count)

    def _exec_delete(self, txn: _Txn, stmt) -> QueryResult:
        _, tname, where = stmt
        table = self._get_table(tname)
        matched = self._scan(txn, table, where)
        count = 0
        for key, v, env in matched:
            self._acquire_lock(txn, tname, key)
            row = table.rows.get(key)
            cur = self._visible_version(row, txn) if row is not None else None
            if cur is None:
                raise SerializationError("Row concurrently deleted (first committer wins)")
            self._check_write_conflict(txn, cur)
            cur.xmax = txn.tid
            txn.journal.append(("d", tname, key, None, cur))
            txn.writes_meta.append((tname, key, cur.data, None, None))
            txn.tables_written.add(tname)
            count += 1
        return QueryResult(rowcount=count)

    # ---- SELECT ----

    @staticmethod
    def _qualify(env: dict, alias: str, table: _Table) -> dict:
        out = dict(env)
        for c in table.columns:
            out[f"{alias}.{c}"] = env[c]
        return out

    @staticmethod
    def _null_env(table: _Table, alias: str) -> dict:
        out = {}
        for c in table.columns:
            out[c] = None
            out[f"{alias}.{c}"] = None
        return out

    def _exec_select(self, txn: _Txn, stmt) -> QueryResult:
        q = stmt[1]
        table = self._get_table(q["table"])
        alias = q["alias"] or table.name
        joins = q["joins"]
        where = q["where"]

        # Fast path: single table, latest snapshot, pure indexed equality.
        if (
            not joins and q["group_by"] is None and not q["for_update"]
            and q["having"] is None
            and txn.snapshot_seq == self._commit_counter
            and table.name not in txn.tables_written
        ):
            keys, exact = self._index_lookup(table, where)
            if keys is not None and exact:
                return self._select_indexed_fast(txn, q, table, keys)

        base = self._scan(txn, table, None if joins else where)
        ctx = [(self._qualify(env, alias, table), [(table.name, key)]) for key, v, env in base]
        involved = [table.name]
        for kind, jt, ja, cond in joins:
            jtable = self._get_table(jt)
            jalias = ja or jt
            involved.append(jtable.name)
            right = self._scan(txn, jtable, None)
            new_ctx = []
            for lenv, lkeys in ctx:
                matched = False
                for rk, rv, renv in right:
                    merged = {**lenv, **self._qualify(renv, jalias, jtable)}
                    if _truth(_Eval(merged).eval(cond)):
                        new_ctx.append((merged, lkeys + [(jtable.name, rk)]))
                        matched = True
                if kind == "left" and not matched:
                    new_ctx.append(({**lenv, **self._null_env(jtable, jalias)}, lkeys))
            ctx = new_ctx
        if joins:
            if where is not None:
                ctx = [(env, ks) for env, ks in ctx if _truth(_Eval(env).eval(where))]
            if txn.serializable:
                for tn in involved:
                    txn.reads.append((tn, None))

        if q["for_update"]:
            for env, ks in ctx:
                for tn, k in ks:
                    self._acquire_lock(txn, tn, k)

        # expand select items
        expanded: list[tuple] = []
        for e, al in q["items"]:
            if e[0] == "star":
                alias_map = {table.name: alias}
                for kind, jt, ja, _c in joins:
                    alias_map[jt] = ja or jt
                for tname in involved:
                    t = self._tables[tname]
                    a = alias_map[tname]
                    for c in t.columns:
                        expanded.append((("col", a, c), c))
            else:
                expanded.append((e, al))

        def col_name(e, al):
            if al is not None:
                return al
            if e[0] == "col":
                return e[2]
            return _expr_text(e)

        columns = [col_name(e, al) for e, al in expanded]
        agg_present = any(_has_agg(e) for e, _ in expanded) or (
            q["having"] is not None and _has_agg(q["having"])
        )

        out_rows: list[tuple] = []
        out_ctx: list[tuple[dict, list[dict] | None]] = []
        if q["group_by"] is not None or agg_present:
            groups: dict[tuple, list[dict]] = {}
            if q["group_by"] is not None:
                for env, _ks in ctx:
                    gkey = tuple(_Eval(env).eval(g) for g in q["group_by"])
                    groups.setdefault(gkey, []).append(env)
            else:
                groups[()] = [env for env, _ks in ctx]
            for gkey, envs in groups.items():
                first = envs[0] if envs else {}
                ev = _Eval(first, envs)
                if q["having"] is not None and not _truth(ev.eval(q["having"])):
                    continue
                out_rows.append(tuple(ev.eval(e) for e, _ in expanded))
                out_ctx.append((first, envs))
        else:
            for env, _ks in ctx:
                ev = _Eval(env)
                out_rows.append(tuple(ev.eval(e) for e, _ in expanded))
                out_ctx.append((env, None))

        if q["order_by"]:
            name_to_idx = {c: i for i, c in enumerate(columns)}
            keyed = []
            for i, (row, (env, grp)) in enumerate(zip(out_rows, out_ctx)):
                ev = _Eval(env, grp)
                keys = []
                for e, desc in q["order_by"]:
                    if e[0] == "col" and e[1] is None and e[2] in name_to_idx:
                        val = row[name_to_idx[e[2]]]
                    else:
                        val = ev.eval(e)
                    keys.append((val, desc))
                keyed.append((keys, i, row))
            nkeys = len(q["order_by"])
            for k in range(nkeys - 1, -1, -1):
                desc = keyed[0][0][k][1] if keyed else False
                keyed.sort(key=lambda item: (item[0][k][0] is None, item[0][k][0]), reverse=desc)
            out_rows = [row for _keys, _i, row in keyed]

        if q["distinct"]:
            out_rows = list(dict.fromkeys(out_rows))
        offset = q["offset"] or 0
        if offset:
            out_rows = out_rows[offset:]
        if q["limit"] is not None:
            out_rows = out_rows[: q["limit"]]
        return QueryResult(columns=columns, rows=out_rows, rowcount=len(out_rows))

    def _select_indexed_fast(self, txn: _Txn, q: dict, table: _Table, keys: list) -> QueryResult:
        """Optimized equality-index scan for latest-snapshot readers."""
        import operator

        expanded = []
        for e, al in q["items"]:
            if e[0] == "star":
                for c in table.columns:
                    expanded.append((("col", None, c), c))
            else:
                expanded.append((e, al))
        # only simple column projections qualify for the ultra-fast path
        simple = all(e[0] == "col" for e, _ in expanded)
        columns = []
        for e, al in expanded:
            columns.append(al if al is not None else (e[2] if e[0] == "col" else _expr_text(e)))
        rows = []
        if simple and not q["order_by"] and not q["distinct"]:
            idxs = [table.col_idx[e[2]] for e, _ in expanded]
            getter = operator.itemgetter(*idxs) if len(idxs) > 1 else (lambda d: (d[idxs[0]],))
            for key in keys:
                row = table.rows.get(key)
                if row is None or row.committed is None:
                    continue
                rows.append(getter(row.committed.data))
        else:
            for key in keys:
                row = table.rows.get(key)
                if row is None or row.committed is None:
                    continue
                env = self._env(table, row.committed)
                rows.append(tuple(_Eval(env).eval(e) for e, _ in expanded))
            if q["order_by"]:
                name_to_idx = {c: i for i, c in enumerate(columns)}
                keyed = []
                for i, row in enumerate(rows):
                    env = dict(zip(columns, row))
                    keys_vals = []
                    for e, desc in q["order_by"]:
                        if e[0] == "col" and e[1] is None and e[2] in name_to_idx:
                            val = row[name_to_idx[e[2]]]
                        else:
                            val = _Eval(env).eval(e)
                        keys_vals.append((val, desc))
                    keyed.append((keys_vals, i, row))
                for k in range(len(q["order_by"]) - 1, -1, -1):
                    desc = keyed[0][0][k][1] if keyed else False
                    keyed.sort(key=lambda item: (item[0][k][0] is None, item[0][k][0]), reverse=desc)
                rows = [r for _kv, _i, r in keyed]
            if q["distinct"]:
                rows = list(dict.fromkeys(rows))
        offset = q["offset"] or 0
        if offset:
            rows = rows[offset:]
        if q["limit"] is not None:
            rows = rows[: q["limit"]]
        if txn.serializable:
            txn.reads.append((table.name, q["where"]))
        return QueryResult(columns=columns, rows=rows, rowcount=len(rows))


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

class Connection:
    def __init__(self, db: Database):
        self._db = db
        self._txn: _Txn | None = None
        self._closed = False

    def close(self) -> None:
        with self._db._latch:
            if self._txn is not None and self._txn.status == "active":
                self._db._abort_txn(self._txn)
            self._txn = None
            self._closed = True

    def execute(self, sql: str) -> QueryResult:
        db = self._db
        with db._latch:
            if self._closed or db._closed:
                raise DatabaseError("Connection or database is closed")
            parser = _Parser(sql)
            stmt = parser.parse_statement()
            parser.accept_op(";")
            if parser.peek()[0] != "eof":
                raise SyntaxErrorDB(f"Trailing tokens near {parser.peek()!r}")
            kind = stmt[0]

            if kind == "begin":
                if self._txn is not None and self._txn.status == "active":
                    raise DatabaseError("Transaction already active")
                self._txn = db._begin_txn(serializable=stmt[1])
                return QueryResult()
            if kind == "commit":
                if self._txn is not None and self._txn.status == "active":
                    txn = self._txn
                    try:
                        db._commit_txn(txn)
                    finally:
                        self._txn = None
                return QueryResult()
            if kind == "rollback":
                if self._txn is not None and self._txn.status == "active":
                    db._abort_txn(self._txn)
                self._txn = None
                return QueryResult()
            if kind in ("savepoint", "rollback_to", "release"):
                txn = self._txn
                if txn is None or txn.status != "active":
                    raise DatabaseError("SAVEPOINT requires an active transaction")
                name = stmt[1]
                if kind == "savepoint":
                    txn.savepoints = [s for s in txn.savepoints if s[0] != name]
                    txn.savepoints.append(
                        (name, len(txn.journal), len(txn.locks), len(txn.reads), len(txn.writes_meta))
                    )
                elif kind == "rollback_to":
                    idx = next((i for i in range(len(txn.savepoints) - 1, -1, -1)
                                if txn.savepoints[i][0] == name), None)
                    if idx is None:
                        raise DatabaseError(f"No such savepoint: {name}")
                    _n, jm, lm, rm, wm = txn.savepoints[idx]
                    db._undo_to(txn, jm, lm, rm, wm)
                    txn.savepoints = txn.savepoints[: idx + 1]
                else:  # release
                    idx = next((i for i in range(len(txn.savepoints) - 1, -1, -1)
                                if txn.savepoints[i][0] == name), None)
                    if idx is None:
                        raise DatabaseError(f"No such savepoint: {name}")
                    txn.savepoints = txn.savepoints[:idx]
                return QueryResult()

            if kind == "create_table":
                return db._exec_create_table(stmt)
            if kind == "create_index":
                return db._exec_create_index(stmt)

            auto = self._txn is None or self._txn.status != "active"
            txn = self._txn if not auto else db._begin_txn(False)
            jm, lm, rm, wm = len(txn.journal), len(txn.locks), len(txn.reads), len(txn.writes_meta)
            try:
                if kind == "insert":
                    result = db._exec_insert(txn, stmt)
                elif kind == "update":
                    result = db._exec_update(txn, stmt)
                elif kind == "delete":
                    result = db._exec_delete(txn, stmt)
                elif kind == "select":
                    result = db._exec_select(txn, stmt)
                else:
                    raise SyntaxErrorDB(f"Unsupported statement: {kind}")
                if auto:
                    db._commit_txn(txn)
                return result
            except (SerializationError, DeadlockError):
                db._abort_txn(txn)
                if self._txn is txn:
                    self._txn = None
                raise
            except DatabaseError:
                if auto:
                    db._abort_txn(txn)
                else:
                    db._undo_to(txn, jm, lm, rm, wm)
                raise
            except Exception:
                db._abort_txn(txn)
                if self._txn is txn:
                    self._txn = None
                raise