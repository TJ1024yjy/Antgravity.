from __future__ import annotations

import re

from mvccdb.errors import DatabaseError, SyntaxErrorDB

_TOKEN_RE = re.compile(
    r"""
    (?P<WS>\s+)
  | (?P<COMMENT>--[^\n]*)
  | (?P<STR>'(?:[^']|'')*')
  | (?P<NUM>(?:\d+\.\d+|\.\d+|\d+))
  | (?P<QID>"[^"]+")
  | (?P<WORD>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<OP><>|!=|<=|>=|[=<>+\-*/(),.;])
    """,
    re.VERBOSE,
)

_CLAUSE_KEYWORDS = {
    "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "OFFSET",
    "FOR", "JOIN", "INNER", "LEFT", "RIGHT", "OUTER", "CROSS", "ON",
    "ASC", "DESC", "AS", "SET", "VALUES", "INTO", "SELECT", "UPDATE",
    "INSERT", "DELETE", "CREATE", "TABLE", "INDEX", "BEGIN", "COMMIT",
    "ROLLBACK", "SAVEPOINT", "RELEASE", "ISOLATION", "LEVEL", "PRIMARY",
}

_AGG_FUNCS = {"count", "sum", "avg", "min", "max"}
_COMPARE_OPS = {"=", "!=", "<>", "<", "<=", ">", ">="}


class Tok:
    __slots__ = ("kind", "val", "start", "end")

    def __init__(self, kind: str, val, start: int, end: int):
        self.kind = kind
        self.val = val
        self.start = start
        self.end = end


def tokenize(sql: str) -> list[Tok]:
    out: list[Tok] = []
    pos = 0
    n = len(sql)
    while pos < n:
        m = _TOKEN_RE.match(sql, pos)
        if not m:
            raise SyntaxErrorDB(f"Unexpected character in SQL at {pos}: {sql[pos:pos+20]!r}")
        kind = m.lastgroup or ""
        text = m.group(0)
        if kind == "WS" or kind == "COMMENT":
            pos = m.end()
            continue
        if kind == "STR":
            out.append(Tok("STR", text[1:-1].replace("''", "'"), pos, m.end()))
        elif kind == "NUM":
            val = float(text) if "." in text else int(text)
            out.append(Tok("NUM", val, pos, m.end()))
        elif kind == "QID":
            out.append(Tok("WORD", text[1:-1], pos, m.end()))
        elif kind == "WORD":
            out.append(Tok("WORD", text, pos, m.end()))
        else:
            out.append(Tok("OP", text, pos, m.end()))
        pos = m.end()
    out.append(Tok("EOF", None, n, n))
    return out


class Parser:
    def __init__(self, sql: str):
        self.sql = sql.strip()
        self.toks = tokenize(self.sql)
        self.i = 0

    def peek(self, offset: int = 0) -> Tok:
        idx = self.i + offset
        return self.toks[idx] if idx < len(self.toks) else self.toks[-1]

    def next(self) -> Tok:
        t = self.toks[self.i]
        if t.kind != "EOF":
            self.i += 1
        return t

    def is_kw(self, kw: str, offset: int = 0) -> bool:
        t = self.peek(offset)
        return t.kind == "WORD" and t.val.upper() == kw

    def accept_kw(self, kw: str) -> bool:
        if self.is_kw(kw):
            self.next()
            return True
        return False

    def expect_kw(self, kw: str) -> None:
        if not self.accept_kw(kw):
            raise SyntaxErrorDB(f"Expected keyword {kw} in SQL: {self.sql}")

    def accept_op(self, op: str) -> bool:
        t = self.peek()
        if t.kind == "OP" and t.val == op:
            self.next()
            return True
        return False

    def expect_op(self, op: str) -> None:
        if not self.accept_op(op):
            raise SyntaxErrorDB(f"Expected {op!r} in SQL: {self.sql}")

    def parse_ident(self) -> tuple[str, str]:
        t = self.peek()
        if t.kind != "WORD":
            raise SyntaxErrorDB(f"Expected identifier in SQL: {self.sql}")
        self.next()
        return t.val.lower(), t.val

    def finish(self) -> None:
        self.accept_op(";")
        if self.peek().kind != "EOF":
            raise SyntaxErrorDB(f"Unexpected trailing tokens in SQL: {self.sql}")

    # ------------------------- Statements -------------------------

    def parse_statement(self):
        if self.accept_kw("CREATE"):
            if self.accept_kw("TABLE"):
                return self._parse_create_table()
            if self.accept_kw("INDEX"):
                return self._parse_create_index()
            raise SyntaxErrorDB(f"Expected TABLE or INDEX after CREATE: {self.sql}")
        if self.accept_kw("INSERT"):
            return self._parse_insert()
        if self.accept_kw("SELECT"):
            return self._parse_select()
        if self.accept_kw("UPDATE"):
            return self._parse_update()
        if self.accept_kw("DELETE"):
            return self._parse_delete()
        if self.accept_kw("BEGIN"):
            self.accept_kw("TRANSACTION")
            iso = "SI"
            if self.accept_kw("ISOLATION"):
                self.expect_kw("LEVEL")
                if self.accept_kw("SERIALIZABLE"):
                    iso = "SERIALIZABLE"
                elif self.accept_kw("REPEATABLE"):
                    self.accept_kw("READ")
                elif self.accept_kw("READ"):
                    self.accept_kw("COMMITTED")
            self.finish()
            return ("begin", iso)
        if self.accept_kw("COMMIT"):
            self.accept_kw("TRANSACTION")
            self.finish()
            return ("commit",)
        if self.accept_kw("ROLLBACK"):
            self.accept_kw("TRANSACTION")
            if self.accept_kw("TO"):
                self.accept_kw("SAVEPOINT")
                name = self.parse_ident()[0]
                self.finish()
                return ("rollback_to", name)
            self.finish()
            return ("rollback",)
        if self.accept_kw("SAVEPOINT"):
            name = self.parse_ident()[0]
            self.finish()
            return ("savepoint", name)
        if self.accept_kw("RELEASE"):
            self.accept_kw("SAVEPOINT")
            name = self.parse_ident()[0]
            self.finish()
            return ("release", name)
        raise SyntaxErrorDB(f"Unsupported SQL statement: {self.sql}")

    def _parse_create_table(self):
        tname = self.parse_ident()[0]
        self.expect_op("(")
        cols = []
        table_pk = None
        while True:
            if self.accept_kw("CONSTRAINT"):
                self.parse_ident()
                self.expect_kw("PRIMARY")
                self.expect_kw("KEY")
                self.expect_op("(")
                table_pk = self.parse_ident()[0]
                self.expect_op(")")
            elif self.is_kw("PRIMARY"):
                self.next()
                self.expect_kw("KEY")
                self.expect_op("(")
                table_pk = self.parse_ident()[0]
                self.expect_op(")")
            else:
                cname = self.parse_ident()[0]
                ctype_tok = self.parse_ident()[0]
                ctype_map = {
                    "int": "int", "integer": "int", "bigint": "int", "smallint": "int",
                    "text": "text", "varchar": "text", "char": "text", "string": "text",
                    "float": "float", "real": "float", "double": "float",
                    "numeric": "float", "decimal": "float",
                }
                ctype = ctype_map.get(ctype_tok)
                if ctype is None:
                    raise SyntaxErrorDB(f"Unsupported column type: {ctype_tok}")
                if self.accept_op("("):
                    while not self.accept_op(")"):
                        if self.peek().kind == "EOF":
                            raise SyntaxErrorDB(f"Unclosed type parens: {self.sql}")
                        self.next()
                notnull = False
                primary = False
                while True:
                    if self.accept_kw("PRIMARY"):
                        self.expect_kw("KEY")
                        primary = True
                        notnull = True
                    elif self.accept_kw("NOT"):
                        self.expect_kw("NULL")
                        notnull = True
                    elif self.accept_kw("NULL"):
                        pass
                    elif self.accept_kw("DEFAULT"):
                        self.parse_expr()
                    else:
                        break
                cols.append({"name": cname, "type": ctype, "notnull": notnull, "primary": primary})
            if self.accept_op(","):
                continue
            self.expect_op(")")
            break
        if table_pk is not None:
            found = False
            for c in cols:
                if c["name"] == table_pk:
                    c["primary"] = True
                    c["notnull"] = True
                    found = True
            if not found:
                raise DatabaseError(f"Unknown PRIMARY KEY column {table_pk}")
        self.finish()
        return ("create_table", tname, cols)

    def _parse_create_index(self):
        idx_name = self.parse_ident()[0]
        self.expect_kw("ON")
        tname = self.parse_ident()[0]
        self.expect_op("(")
        col_names = [self.parse_ident()[0]]
        while self.accept_op(","):
            col_names.append(self.parse_ident()[0])
        self.expect_op(")")
        self.finish()
        return ("create_index", idx_name, tname, col_names)

    def _parse_insert(self):
        self.expect_kw("INTO")
        tname = self.parse_ident()[0]
        col_names = None
        if self.accept_op("("):
            col_names = [self.parse_ident()[0]]
            while self.accept_op(","):
                col_names.append(self.parse_ident()[0])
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
            if not self.accept_op(","):
                break
        self.finish()
        return ("insert", tname, col_names, rows)

    def _parse_update(self):
        tname = self.parse_ident()[0]
        alias = None
        if self.accept_kw("AS"):
            alias = self.parse_ident()[0]
        elif self.peek().kind == "WORD" and self.peek().val.upper() != "SET" and self.peek().val.upper() not in _CLAUSE_KEYWORDS:
            alias = self.parse_ident()[0]
        self.expect_kw("SET")
        assignments = []
        while True:
            col = self.parse_ident()[0]
            self.expect_op("=")
            assignments.append((col, self.parse_expr()))
            if not self.accept_op(","):
                break
        where = None
        if self.accept_kw("WHERE"):
            where = self.parse_expr()
        self.finish()
        return ("update", tname, alias, assignments, where)

    def _parse_delete(self):
        self.expect_kw("FROM")
        tname = self.parse_ident()[0]
        where = None
        if self.accept_kw("WHERE"):
            where = self.parse_expr()
        self.finish()
        return ("delete", tname, where)

    def _parse_table_ref(self):
        tname = self.parse_ident()[0]
        alias = tname
        if self.accept_kw("AS"):
            alias = self.parse_ident()[0]
        elif self.peek().kind == "WORD" and self.peek().val.upper() not in _CLAUSE_KEYWORDS and self.peek().val.upper() != "ON":
            alias = self.parse_ident()[0]
        return tname, alias

    def _parse_select(self):
        distinct = self.accept_kw("DISTINCT")
        if not distinct:
            self.accept_kw("ALL")
        items = []
        while True:
            start_tok = self.peek()
            if self.accept_op("*"):
                items.append(("star", None, "*"))
            elif self.peek().kind == "WORD" and self.peek(1).kind == "OP" and self.peek(1).val == "." and self.peek(2).val == "*":
                qname = self.parse_ident()[0]
                self.next()
                self.next()
                items.append(("star", qname, "*"))
            else:
                expr = self.parse_expr()
                alias = None
                if self.accept_kw("AS"):
                    alias = self.parse_ident()[1]
                elif self.peek().kind == "WORD" and self.peek().val.upper() not in _CLAUSE_KEYWORDS and self.peek().val.upper() not in ("ASC", "DESC"):
                    alias = self.parse_ident()[1]
                end_pos = self.peek().start
                label = alias if alias is not None else self.sql[start_tok.start:end_pos].strip()
                items.append(("expr", expr, label))
            if not self.accept_op(","):
                break

        self.expect_kw("FROM")
        base_name, base_alias = self._parse_table_ref()
        from_clause = ("table", base_name, base_alias)
        joins = []
        while True:
            if self.accept_op(","):
                tname, alias = self._parse_table_ref()
                joins.append(("cross", tname, alias, None))
                continue
            kind = None
            if self.accept_kw("INNER"):
                self.expect_kw("JOIN")
                kind = "inner"
            elif self.accept_kw("LEFT"):
                self.accept_kw("OUTER")
                self.expect_kw("JOIN")
                kind = "left"
            elif self.accept_kw("CROSS"):
                self.expect_kw("JOIN")
                kind = "cross"
            elif self.accept_kw("JOIN"):
                kind = "inner"
            else:
                break
            tname, alias = self._parse_table_ref()
            on = None
            if kind in ("inner", "left"):
                self.expect_kw("ON")
                on = self.parse_expr()
            elif kind == "cross" and self.accept_kw("ON"):
                on = self.parse_expr()
            joins.append((kind, tname, alias, on))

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
                desc = self.accept_kw("DESC")
                if not desc:
                    self.accept_kw("ASC")
                order_by.append((e, desc))
                if not self.accept_op(","):
                    break
        limit = None
        offset = None
        if self.accept_kw("LIMIT"):
            limit = self.parse_expr()
            if self.accept_op(","):
                offset = limit
                limit = self.parse_expr()
        if self.accept_kw("OFFSET"):
            offset = self.parse_expr()
        for_update = False
        if self.accept_kw("FOR"):
            self.expect_kw("UPDATE")
            for_update = True
        self.finish()
        return ("select", distinct, items, from_clause, joins, where, group_by, having, order_by, limit, offset, for_update)

    # ------------------------- Expressions -------------------------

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
        return self.parse_pred()

    def parse_pred(self):
        left = self.parse_add()
        while True:
            t = self.peek()
            if t.kind == "OP" and t.val in _COMPARE_OPS:
                self.next()
                left = ("cmp", t.val, left, self.parse_add())
            elif self.accept_kw("IS"):
                neg = self.accept_kw("NOT")
                if self.accept_kw("NULL"):
                    left = ("isnotnull", left) if neg else ("isnull", left)
                else:
                    raise SyntaxErrorDB(f"Only IS NULL / IS NOT NULL supported: {self.sql}")
            elif self.is_kw("NOT") and self.peek(1).kind == "WORD" and self.peek(1).val.upper() in ("IN", "BETWEEN", "LIKE"):
                self.next()
                kw = self.next().val.upper()
                left = self._parse_special_pred(left, kw, True)
            elif t.kind == "WORD" and t.val.upper() in ("IN", "BETWEEN", "LIKE"):
                self.next()
                left = self._parse_special_pred(left, t.val.upper(), False)
            else:
                break
        return left

    def _parse_special_pred(self, left, kw: str, neg: bool):
        if kw == "IN":
            self.expect_op("(")
            items = []
            if not self.accept_op(")"):
                items.append(self.parse_expr())
                while self.accept_op(","):
                    items.append(self.parse_expr())
                self.expect_op(")")
            return ("in", left, items, neg)
        if kw == "BETWEEN":
            lo = self.parse_add()
            self.expect_kw("AND")
            hi = self.parse_add()
            return ("between", left, lo, hi, neg)
        pat = self.parse_add()
        return ("like", left, pat, neg)

    def parse_add(self):
        left = self.parse_mul()
        while self.peek().kind == "OP" and self.peek().val in ("+", "-"):
            op = self.next().val
            right = self.parse_mul()
            left = ("add", left, right) if op == "+" else ("sub", left, right)
        return left

    def parse_mul(self):
        left = self.parse_unary()
        while self.peek().kind == "OP" and self.peek().val in ("*", "/"):
            op = self.next().val
            right = self.parse_unary()
            left = ("mul", left, right) if op == "*" else ("div", left, right)
        return left

    def parse_unary(self):
        if self.accept_op("-"):
            return ("neg", self.parse_unary())
        if self.accept_op("+"):
            return self.parse_unary()
        return self.parse_primary()

    def parse_primary(self):
        t = self.peek()
        if t.kind == "NUM":
            self.next()
            return ("lit", t.val)
        if t.kind == "STR":
            self.next()
            return ("lit", t.val)
        if t.kind == "OP" and t.val == "(":
            self.next()
            e = self.parse_expr()
            self.expect_op(")")
            return e
        if t.kind == "WORD":
            up = t.val.upper()
            if up == "NULL":
                self.next()
                return ("lit", None)
            if up == "TRUE":
                self.next()
                return ("lit", True)
            if up == "FALSE":
                self.next()
                return ("lit", False)
            if self.peek(1).kind == "OP" and self.peek(1).val == "(":
                fname = t.val.lower()
                self.next()
                self.next()
                if self.accept_op("*"):
                    self.expect_op(")")
                    if fname not in _AGG_FUNCS:
                        raise DatabaseError(f"Unsupported function: {fname}")
                    return ("agg", fname, None, True)
                args = []
                if not self.accept_op(")"):
                    args.append(self.parse_expr())
                    while self.accept_op(","):
                        args.append(self.parse_expr())
                    self.expect_op(")")
                if fname not in _AGG_FUNCS or len(args) != 1:
                    raise DatabaseError(f"Unsupported function or arity: {fname}")
                return ("agg", fname, args[0], False)
            if up in _CLAUSE_KEYWORDS:
                raise SyntaxErrorDB(f"Unexpected keyword {up} in expression: {self.sql}")
            self.next()
            col_lower = t.val.lower()
            col_disp = t.val
            if self.accept_op("."):
                nt = self.peek()
                if nt.kind != "WORD":
                    raise SyntaxErrorDB(f"Expected column after '.' in {self.sql}")
                self.next()
                return ("col", col_lower, nt.val.lower(), nt.val)
            return ("col", None, col_lower, col_disp)
        raise SyntaxErrorDB(f"Unexpected token {t.val!r} in SQL: {self.sql}")


# ===========================================================================
# Three-Valued Logic & AST evaluation
# ===========================================================================

def _like_match(val, pat) -> bool:
    s = val if isinstance(val, str) else str(val)
    p = pat if isinstance(pat, str) else str(pat)
    parts = []
    for ch in p:
        if ch == "%":
            parts.append(".*")
        elif ch == "_":
            parts.append(".")
        else:
            parts.append(re.escape(ch))
    return re.fullmatch("".join(parts), s, re.DOTALL) is not None


def _to_bool3(v):
    return None if v is None else bool(v)


def _sql_and(a, b):
    if a is False or b is False:
        return False
    if a is None or b is None:
        return None
    return True


def _sql_or(a, b):
    if a is True or b is True:
        return True
    if a is None or b is None:
        return None
    return False


def eval_expr(node, row, col_map, group_rows=None):
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "col":
        if node[1] is None:
            idx = col_map.get(node[2])
            if idx is None:
                raise DatabaseError(f"Unknown column: {node[2]}")
        else:
            idx = col_map.get((node[1], node[2]))
            if idx is None:
                raise DatabaseError(f"Unknown column: {node[1]}.{node[2]}")
        return row[idx] if row is not None else None
    if kind in ("add", "sub", "mul", "div"):
        l = eval_expr(node[1], row, col_map, group_rows)
        if l is None:
            return None
        r = eval_expr(node[2], row, col_map, group_rows)
        if r is None:
            return None
        if kind == "add":
            return l + r
        if kind == "sub":
            return l - r
        if kind == "mul":
            return l * r
        if r == 0:
            return None
        return l / r
    if kind == "neg":
        v = eval_expr(node[1], row, col_map, group_rows)
        return None if v is None else -v
    if kind == "cmp":
        op = node[1]
        l = eval_expr(node[2], row, col_map, group_rows)
        r = eval_expr(node[3], row, col_map, group_rows)
        if l is None or r is None:
            return None
        if op == "=":
            return l == r
        if op in ("!=", "<>"):
            return l != r
        if op == "<":
            return l < r
        if op == "<=":
            return l <= r
        if op == ">":
            return l > r
        if op == ">=":
            return l >= r
    if kind == "isnull":
        return eval_expr(node[1], row, col_map, group_rows) is None
    if kind == "isnotnull":
        return eval_expr(node[1], row, col_map, group_rows) is not None
    if kind == "in":
        v = eval_expr(node[1], row, col_map, group_rows)
        neg = node[3]
        if v is None:
            return None
        has_null = False
        found = False
        for item in node[2]:
            iv = eval_expr(item, row, col_map, group_rows)
            if iv is None:
                has_null = True
            elif iv == v:
                found = True
                break
        if not found and has_null:
            return None
        res = True if found else False
        return (not res) if neg else res
    if kind == "between":
        v = eval_expr(node[1], row, col_map, group_rows)
        lo = eval_expr(node[2], row, col_map, group_rows)
        hi = eval_expr(node[3], row, col_map, group_rows)
        a = None if (v is None or lo is None) else (v >= lo)
        b = None if (v is None or hi is None) else (v <= hi)
        res = _sql_and(a, b)
        if res is None:
            return None
        return (not res) if node[4] else res
    if kind == "like":
        v = eval_expr(node[1], row, col_map, group_rows)
        p = eval_expr(node[2], row, col_map, group_rows)
        if v is None or p is None:
            return None
        res = _like_match(v, p)
        return (not res) if node[3] else res
    if kind == "and":
        l = _to_bool3(eval_expr(node[1], row, col_map, group_rows))
        if l is False:
            return False
        r = _to_bool3(eval_expr(node[2], row, col_map, group_rows))
        return _sql_and(l, r)
    if kind == "or":
        l = _to_bool3(eval_expr(node[1], row, col_map, group_rows))
        if l is True:
            return True
        r = _to_bool3(eval_expr(node[2], row, col_map, group_rows))
        return _sql_or(l, r)
    if kind == "not":
        v = _to_bool3(eval_expr(node[1], row, col_map, group_rows))
        return None if v is None else (not v)
    if kind == "agg":
        fname = node[1]
        rows = group_rows or []
        if node[3]:
            return len(rows)
        vals = []
        for gr in rows:
            v = eval_expr(node[2], gr, col_map, None)
            if v is not None:
                vals.append(v)
        if fname == "count":
            return len(vals)
        if not vals:
            return None
        if fname == "sum":
            return sum(vals)
        if fname == "avg":
            return sum(vals) / len(vals)
        if fname == "min":
            return min(vals)
        if fname == "max":
            return max(vals)
        raise DatabaseError(f"Unknown aggregate {fname}")
    raise DatabaseError(f"Unknown AST node kind: {kind}")


def pred_true(expr, row, col_map) -> bool:
    if expr is None:
        return True
    return eval_expr(expr, row, col_map) is True


def has_agg(node) -> bool:
    if not isinstance(node, tuple):
        return False
    if node[0] == "agg":
        return True
    for sub in node[1:]:
        if isinstance(sub, tuple) and has_agg(sub):
            return True
        if isinstance(sub, list):
            for s in sub:
                if isinstance(s, tuple) and has_agg(s):
                    return True
    return False


def split_conjuncts(expr):
    if expr is None:
        return []
    if expr[0] == "and":
        return split_conjuncts(expr[1]) + split_conjuncts(expr[2])
    return [expr]


def expr_has_col(node) -> bool:
    if not isinstance(node, tuple):
        return False
    if node[0] == "col":
        return True
    for sub in node[1:]:
        if isinstance(sub, tuple) and expr_has_col(sub):
            return True
        if isinstance(sub, list):
            for s in sub:
                if isinstance(s, tuple) and expr_has_col(s):
                    return True
    return False


class NullOrderKey:
    __slots__ = ("v", "desc")

    def __init__(self, v, desc: bool):
        self.v = v
        self.desc = desc

    def __lt__(self, other: "NullOrderKey") -> bool:
        a, b = self.v, other.v
        if a is None and b is None:
            return False
        if a is None:
            return self.desc
        if b is None:
            return not self.desc
        return (b < a) if self.desc else (a < b)
