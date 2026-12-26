"""Tokenizer and recursive-descent parser for the mvccdb SQL subset."""
from __future__ import annotations

from mvccdb.errors import SyntaxErrorDB

RESERVED = {
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT",
    "OFFSET", "AS", "DISTINCT", "ALL", "JOIN", "INNER", "LEFT", "RIGHT",
    "FULL", "OUTER", "CROSS", "ON", "FOR", "UPDATE", "INSERT", "INTO",
    "VALUES", "SET", "DELETE", "CREATE", "TABLE", "INDEX", "UNIQUE",
    "PRIMARY", "KEY", "NOT", "NULL", "IS", "IN", "BETWEEN", "LIKE", "AND",
    "OR", "BEGIN", "START", "TRANSACTION", "COMMIT", "END", "ROLLBACK",
    "SAVEPOINT", "RELEASE", "TO", "ISOLATION", "LEVEL", "ASC", "DESC",
    "TRUE", "FALSE", "DEFAULT", "WORK", "EXCEPT", "UNION",
}


class Token:
    __slots__ = ("type", "value", "pos")

    def __init__(self, type_: str, value, pos: int):
        self.type = type_
        self.value = value
        self.pos = pos

    def __repr__(self):  # pragma: no cover
        return f"Token({self.type}, {self.value!r})"


def tokenize(sql: str):
    toks = []
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
            continue
        if c == "'":
            j = i + 1
            buf = []
            while True:
                if j >= n:
                    raise SyntaxErrorDB("unterminated string literal")
                ch = sql[j]
                if ch == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        buf.append("'")
                        j += 2
                        continue
                    j += 1
                    break
                buf.append(ch)
                j += 1
            toks.append(Token("str", "".join(buf), i))
            i = j
            continue
        if c.isdigit() or (c == "." and i + 1 < n and sql[i + 1].isdigit()):
            j = i
            seen_dot = False
            while j < n and (sql[j].isdigit() or (sql[j] == "." and not seen_dot)):
                if sql[j] == ".":
                    seen_dot = True
                j += 1
            text = sql[i:j]
            toks.append(Token("num", float(text) if "." in text else int(text), i))
            i = j
            continue
        if c.isalpha() or c == "_":
            j = i
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            toks.append(Token("ident", sql[i:j], i))
            i = j
            continue
        two = sql[i:i + 2]
        if two in ("<=", ">=", "!=", "<>", "=="):
            val = {"<>": "!=", "==": "="}.get(two, two)
            toks.append(Token("op", val, i))
            i += 2
            continue
        if c in "+-*/%=<>()!,.;":
            toks.append(Token("op", c, i))
            i += 1
            continue
        raise SyntaxErrorDB(f"unexpected character {c!r} in SQL")
    toks.append(Token("eof", None, n))
    return toks


class Parser:
    def __init__(self, sql: str):
        self.sql = sql
        self.toks = tokenize(sql)
        self.i = 0

    # ---- token helpers -------------------------------------------------
    def peek(self, k: int = 0) -> Token:
        j = self.i + k
        if j < len(self.toks):
            return self.toks[j]
        return self.toks[-1]

    def advance(self) -> Token:
        t = self.peek()
        if t.type != "eof":
            self.i += 1
        return t

    def at_kw(self, *words) -> bool:
        t = self.peek()
        return t.type == "ident" and t.value.upper() in words

    def accept_kw(self, *words):
        if self.at_kw(*words):
            return self.advance().value.upper()
        return None

    def expect_kw(self, word):
        if not self.accept_kw(word):
            t = self.peek()
            raise SyntaxErrorDB(f"expected {word}, got {t.value!r}")

    def at_op(self, op) -> bool:
        t = self.peek()
        return t.type == "op" and t.value == op

    def accept_op(self, op):
        if self.at_op(op):
            self.advance()
            return True
        return False

    def expect_op(self, op):
        if not self.accept_op(op):
            t = self.peek()
            raise SyntaxErrorDB(f"expected {op!r}, got {t.value!r}")

    def expect_ident(self) -> str:
        t = self.peek()
        if t.type != "ident":
            raise SyntaxErrorDB(f"expected identifier, got {t.value!r}")
        self.advance()
        return t.value.lower()

    def expect_int(self) -> int:
        t = self.peek()
        if t.type == "num" and isinstance(t.value, int):
            self.advance()
            return t.value
        if t.type == "op" and t.value == "-" and self.peek(1).type == "num":
            self.advance()
            v = self.advance().value
            return -v
        raise SyntaxErrorDB(f"expected integer, got {t.value!r}")

    # ---- statements ----------------------------------------------------
    def parse_statement(self):
        t = self.peek()
        if t.type != "ident":
            raise SyntaxErrorDB(f"unsupported statement starting with {t.value!r}")
        up = t.value.upper()
        if up == "SELECT":
            st = self.parse_select()
        elif up == "INSERT":
            st = self.parse_insert()
        elif up == "UPDATE":
            st = self.parse_update()
        elif up == "DELETE":
            st = self.parse_delete()
        elif up == "CREATE":
            st = self.parse_create()
        elif up in ("BEGIN", "START"):
            st = self.parse_begin()
        elif up == "COMMIT":
            st = self.parse_commit()
        elif up == "ROLLBACK":
            st = self.parse_rollback()
        elif up == "SAVEPOINT":
            st = self.parse_savepoint()
        elif up == "RELEASE":
            st = self.parse_release()
        else:
            raise SyntaxErrorDB(f"unsupported statement: {up}")
        while self.accept_op(";"):
            pass
        if self.peek().type != "eof":
            raise SyntaxErrorDB(f"unexpected token {self.peek().value!r} after statement")
        return st

    def parse_select(self):
        self.expect_kw("SELECT")
        distinct = False
        if self.accept_kw("DISTINCT"):
            distinct = True
        else:
            self.accept_kw("ALL")
        items = []
        while True:
            if self.at_op("*"):
                self.advance()
                items.append(("star", None, "*"))
            else:
                start = self.peek().pos
                e = self.parse_expr()
                end = self.peek().pos
                text = self.sql[start:end].strip()
                alias = None
                if self.accept_kw("AS"):
                    alias = self.expect_ident()
                elif self.peek().type == "ident" and self.peek().value.upper() not in RESERVED:
                    alias = self.advance().value.lower()
                items.append((e, alias, text))
            if not self.accept_op(","):
                break
        self.expect_kw("FROM")
        tables = [self.parse_table_ref()]
        joins = []
        while True:
            jtype = None
            if self.at_kw("JOIN"):
                self.advance()
                jtype = "inner"
            elif self.at_kw("INNER"):
                self.advance()
                self.expect_kw("JOIN")
                jtype = "inner"
            elif self.at_kw("LEFT"):
                self.advance()
                self.accept_kw("OUTER")
                self.expect_kw("JOIN")
                jtype = "left"
            elif self.at_kw("CROSS"):
                self.advance()
                self.expect_kw("JOIN")
                jtype = "cross"
            else:
                break
            tname, alias = self.parse_table_ref()
            on = None
            if jtype != "cross":
                self.expect_kw("ON")
                on = self.parse_expr()
            joins.append((jtype, tname, alias, on))
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        group_by = []
        if self.accept_kw("GROUP"):
            self.expect_kw("BY")
            group_by.append(self.parse_expr())
            while self.accept_op(","):
                group_by.append(self.parse_expr())
        having = self.parse_expr() if self.accept_kw("HAVING") else None
        order_by = []
        if self.accept_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                e = self.parse_expr()
                desc = False
                if self.accept_kw("DESC"):
                    desc = True
                else:
                    self.accept_kw("ASC")
                order_by.append((e, desc))
                if not self.accept_op(","):
                    break
        limit = None
        offset = None
        if self.accept_kw("LIMIT"):
            n1 = self.expect_int()
            if self.accept_op(","):
                offset = n1
                limit = self.expect_int()
            else:
                limit = n1
                if self.accept_kw("OFFSET"):
                    offset = self.expect_int()
        elif self.accept_kw("OFFSET"):
            offset = self.expect_int()
        for_update = False
        if self.accept_kw("FOR"):
            self.expect_kw("UPDATE")
            for_update = True
        return {
            "kind": "select",
            "distinct": distinct,
            "items": items,
            "tables": tables,
            "joins": joins,
            "where": where,
            "group_by": group_by,
            "having": having,
            "order_by": order_by,
            "limit": limit,
            "offset": offset,
            "for_update": for_update,
        }

    def parse_table_ref(self):
        name = self.expect_ident()
        alias = name
        if self.accept_kw("AS"):
            alias = self.expect_ident()
        elif self.peek().type == "ident" and self.peek().value.upper() not in RESERVED:
            alias = self.advance().value.lower()
        return name, alias

    def parse_insert(self):
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        name = self.expect_ident()
        cols = None
        if self.accept_op("("):
            cols = [self.expect_ident()]
            while self.accept_op(","):
                cols.append(self.expect_ident())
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
        return {"kind": "insert", "table": name, "cols": cols, "rows": rows}

    def parse_update(self):
        self.expect_kw("UPDATE")
        name = self.expect_ident()
        self.expect_kw("SET")
        sets = []
        while True:
            col = self.expect_ident()
            self.expect_op("=")
            e = self.parse_expr()
            sets.append((col, e))
            if not self.accept_op(","):
                break
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        return {"kind": "update", "table": name, "sets": sets, "where": where}

    def parse_delete(self):
        self.expect_kw("DELETE")
        self.expect_kw("FROM")
        name = self.expect_ident()
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        return {"kind": "delete", "table": name, "where": where}

    def parse_create(self):
        self.expect_kw("CREATE")
        unique = bool(self.accept_kw("UNIQUE"))
        if self.accept_kw("TABLE"):
            if unique:
                raise SyntaxErrorDB("unexpected UNIQUE in CREATE TABLE")
            return self.parse_create_table()
        self.expect_kw("INDEX")
        name = self.expect_ident()
        self.expect_kw("ON")
        tname = self.expect_ident()
        self.expect_op("(")
        col = self.expect_ident()
        extra = []
        while self.accept_op(","):
            extra.append(self.expect_ident())
        self.expect_op(")")
        if extra:
            raise SyntaxErrorDB("multi-column indexes are not supported")
        return {"kind": "create_index", "name": name, "table": tname, "col": col, "unique": unique}

    def parse_create_table(self):
        name = self.expect_ident()
        self.expect_op("(")
        cols = []
        pk_col = None
        while True:
            cname = self.expect_ident()
            ty = self._parse_type()
            pk = False
            notnull = False
            unique = False
            default = None
            while True:
                if self.accept_kw("PRIMARY"):
                    self.expect_kw("KEY")
                    pk = True
                elif self.accept_kw("NOT"):
                    self.expect_kw("NULL")
                    notnull = True
                elif self.accept_kw("NULL"):
                    pass
                elif self.accept_kw("UNIQUE"):
                    unique = True
                elif self.accept_kw("DEFAULT"):
                    default = self._parse_literal()
                else:
                    break
            if pk:
                if pk_col is not None:
                    raise SyntaxErrorDB("multiple PRIMARY KEY columns are not supported")
                pk_col = cname
            cols.append((cname, ty, pk, notnull or pk, unique, default))
            if self.accept_op(","):
                continue
            break
        self.expect_op(")")
        return {"kind": "create_table", "name": name, "columns": cols}

    def _parse_type(self) -> str:
        up = self.expect_ident_raw().upper()
        if up in ("INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "BOOLEAN", "BOOL"):
            return "INT"
        if up in ("TEXT", "VARCHAR", "CHAR", "STRING", "NVARCHAR"):
            self._skip_type_args()
            return "TEXT"
        if up in ("FLOAT", "REAL", "DOUBLE", "NUMERIC", "DECIMAL"):
            self._skip_type_args()
            if up == "DOUBLE":
                self.accept_kw("PRECISION")
            return "FLOAT"
        # lenient: unknown type name
        self._skip_type_args()
        return "TEXT"

    def _skip_type_args(self):
        if self.accept_op("("):
            depth = 1
            while depth:
                t = self.advance()
                if t.type == "eof":
                    raise SyntaxErrorDB("unbalanced parenthesis in type")
                if t.type == "op" and t.value == "(":
                    depth += 1
                elif t.type == "op" and t.value == ")":
                    depth -= 1

    def _parse_literal(self):
        t = self.peek()
        if t.type == "num":
            self.advance()
            return t.value
        if t.type == "str":
            self.advance()
            return t.value
        if t.type == "op" and t.value == "-" and self.peek(1).type == "num":
            self.advance()
            return -self.advance().value
        if t.type == "ident":
            up = t.value.upper()
            if up == "NULL":
                self.advance()
                return None
            if up == "TRUE":
                self.advance()
                return True
            if up == "FALSE":
                self.advance()
                return False
        raise SyntaxErrorDB(f"expected literal, got {t.value!r}")

    def parse_begin(self):
        self.accept_kw("START")
        self.expect_kw("BEGIN")
        self.accept_kw("TRANSACTION")
        self.accept_kw("WORK")
        serializable = False
        if self.accept_kw("ISOLATION"):
            self.expect_kw("LEVEL")
            lvl = self.expect_ident_raw().upper()
            if lvl in ("REPEATABLE", "READ"):
                self.accept_ident_word()
            if lvl == "SERIALIZABLE":
                serializable = True
        return {"kind": "begin", "serializable": serializable}

    def accept_ident_word(self):
        if self.peek().type == "ident":
            self.advance()

    def expect_ident_raw(self) -> str:
        t = self.peek()
        if t.type != "ident":
            raise SyntaxErrorDB(f"expected identifier, got {t.value!r}")
        self.advance()
        return t.value

    def parse_commit(self):
        self.expect_kw("COMMIT")
        self.accept_kw("TRANSACTION")
        self.accept_kw("WORK")
        return {"kind": "commit"}

    def parse_rollback(self):
        self.expect_kw("ROLLBACK")
        self.accept_kw("TRANSACTION")
        self.accept_kw("WORK")
        sp = None
        if self.accept_kw("TO"):
            self.accept_kw("SAVEPOINT")
            sp = self.expect_ident()
        return {"kind": "rollback", "savepoint": sp}

    def parse_savepoint(self):
        self.expect_kw("SAVEPOINT")
        name = self.expect_ident()
        return {"kind": "savepoint", "name": name}

    def parse_release(self):
        self.expect_kw("RELEASE")
        self.accept_kw("SAVEPOINT")
        name = self.expect_ident()
        return {"kind": "release", "name": name}

    # ---- expressions ---------------------------------------------------
    def parse_expr(self):
        return self.parse_or()

    def parse_or(self):
        left = self.parse_and()
        while self.accept_kw("OR"):
            right = self.parse_and()
            left = ("bin", "OR", left, right)
        return left

    def parse_and(self):
        left = self.parse_not()
        while self.accept_kw("AND"):
            right = self.parse_not()
            left = ("bin", "AND", left, right)
        return left

    def parse_not(self):
        if self.at_kw("NOT") and not self._not_op_ahead():
            self.advance()
            return ("not", self.parse_not())
        return self.parse_predicate()

    def _not_op_ahead(self):
        """True when NOT is followed by IN/LIKE/BETWEEN (postfix negation)."""
        nxt = self.peek(1)
        return nxt.type == "ident" and nxt.value.upper() in ("IN", "LIKE", "BETWEEN")

    def parse_predicate(self):
        left = self.parse_additive()
        while True:
            t = self.peek()
            if t.type == "op" and t.value in ("=", "!=", "<", "<=", ">", ">="):
                self.advance()
                right = self.parse_additive()
                left = ("bin", t.value, left, right)
                continue
            if self.at_kw("IS"):
                self.advance()
                neg = bool(self.accept_kw("NOT"))
                self.expect_kw("NULL")
                left = ("isnull", left, neg)
                continue
            neg = False
            if self._not_op_ahead():
                self.advance()
                neg = True
            if self.accept_kw("IN"):
                self.expect_op("(")
                elems = [self.parse_expr()]
                while self.accept_op(","):
                    elems.append(self.parse_expr())
                self.expect_op(")")
                left = ("in", left, elems, neg)
                continue
            if self.accept_kw("LIKE"):
                right = self.parse_additive()
                left = ("like", left, right, neg)
                continue
            if self.accept_kw("BETWEEN"):
                lo = self.parse_additive()
                self.expect_kw("AND")
                hi = self.parse_additive()
                left = ("between", left, lo, hi, neg)
                continue
            return left

    def parse_additive(self):
        left = self.parse_mult()
        while True:
            t = self.peek()
            if t.type == "op" and t.value in ("+", "-"):
                self.advance()
                right = self.parse_mult()
                left = ("bin", t.value, left, right)
            else:
                return left

    def parse_mult(self):
        left = self.parse_unary()
        while True:
            t = self.peek()
            if t.type == "op" and t.value in ("*", "/", "%"):
                self.advance()
                right = self.parse_unary()
                left = ("bin", t.value, left, right)
            else:
                return left

    def parse_unary(self):
        t = self.peek()
        if t.type == "op" and t.value == "-":
            self.advance()
            return ("neg", self.parse_unary())
        if t.type == "op" and t.value == "+":
            self.advance()
            return self.parse_unary()
        return self.parse_primary()

    def parse_primary(self):
        t = self.peek()
        if t.type == "num":
            self.advance()
            return ("lit", t.value)
        if t.type == "str":
            self.advance()
            return ("lit", t.value)
        if t.type == "op" and t.value == "(":
            self.advance()
            e = self.parse_expr()
            self.expect_op(")")
            return e
        if t.type == "ident":
            up = t.value.upper()
            if up == "NULL":
                self.advance()
                return ("lit", None)
            if up == "TRUE":
                self.advance()
                return ("lit", True)
            if up == "FALSE":
                self.advance()
                return ("lit", False)
            nxt = self.peek(1)
            if nxt.type == "op" and nxt.value == "(":
                fname = self.advance().value
                self.advance()  # (
                if up == "COUNT" and self.at_op("*"):
                    self.advance()
                    self.expect_op(")")
                    return ("agg", "COUNT", "*")
                args = []
                if not self.at_op(")"):
                    args.append(self.parse_expr())
                    while self.accept_op(","):
                        args.append(self.parse_expr())
                self.expect_op(")")
                if up in ("COUNT", "SUM", "AVG", "MIN", "MAX") and len(args) == 1:
                    return ("agg", up, args[0])
                if up in ("UPPER", "LOWER", "LENGTH", "ABS", "ROUND", "COALESCE", "IFNULL", "NULLIF") and args:
                    return ("func", up, args)
                raise SyntaxErrorDB(f"unknown function: {fname}")
            name = self.advance().value.lower()
            if self.at_op(".") and self.peek(1).type == "ident":
                self.advance()
                col = self.advance().value.lower()
                return ("col", f"{name}.{col}")
            return ("col", name)
        raise SyntaxErrorDB(f"unexpected token {t.value!r} in expression")
