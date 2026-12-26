from __future__ import annotations

from mvccdb.errors import SyntaxErrorDB

KEYWORDS = {
    "select", "distinct", "from", "where", "group", "by", "having", "order",
    "asc", "desc", "limit", "offset", "for", "update", "inner", "left",
    "outer", "join", "on", "as", "create", "table", "index", "on", "insert",
    "into", "values", "set", "delete", "and", "or", "not", "is", "null",
    "in", "between", "like", "begin", "transaction", "commit", "rollback",
    "to", "savepoint", "release", "isolation", "level", "serializable",
    "read", "committed", "repeatable", "primary", "key", "int", "integer",
    "text", "varchar", "float", "real", "count", "sum", "avg", "min", "max",
    "true", "false", "if", "exists",
}


class Token:
    __slots__ = ("kind", "value")

    def __init__(self, kind: str, value):
        self.kind = kind
        self.value = value

    def __repr__(self):
        return f"Token({self.kind!r}, {self.value!r})"


def tokenize(sql: str) -> list[Token]:
    if not isinstance(sql, str):
        raise SyntaxErrorDB("SQL must be a string")
    tokens: list[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
            continue
        if c.isalpha() or c == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            tokens.append(Token("IDENT", sql[i:j].lower()))
            i = j
            continue
        if c.isdigit() or (c == "." and i + 1 < n and sql[i + 1].isdigit()):
            j = i
            has_dot = False
            while j < n and (sql[j].isdigit() or (sql[j] == "." and not has_dot)):
                if sql[j] == ".":
                    has_dot = True
                j += 1
            text = sql[i:j]
            try:
                val = float(text) if has_dot else int(text)
            except ValueError:
                raise SyntaxErrorDB(f"Invalid number: {text}")
            tokens.append(Token("NUMBER", val))
            i = j
            continue
        if c == "'":
            j = i + 1
            buf = []
            closed = False
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        buf.append("'")
                        j += 2
                        continue
                    closed = True
                    j += 1
                    break
                buf.append(sql[j])
                j += 1
            if not closed:
                raise SyntaxErrorDB("Unterminated string literal")
            tokens.append(Token("STRING", "".join(buf)))
            i = j
            continue
        two = sql[i:i + 2]
        if two in ("<=", ">=", "<>", "!="):
            tokens.append(Token("OP", two))
            i += 2
            continue
        if c in "=<>+-*/(),;.":
            tokens.append(Token("OP", c))
            i += 1
            continue
        raise SyntaxErrorDB(f"Unexpected character in SQL: {c!r}")
    tokens.append(Token("EOF", None))
    return tokens


class Parser:
    def __init__(self, tokens: list[Token]):
        self.tokens = tokens
        self.pos = 0

    def peek(self, offset: int = 0) -> Token:
        idx = self.pos + offset
        if idx >= len(self.tokens):
            return self.tokens[-1]
        return self.tokens[idx]

    def next(self) -> Token:
        tok = self.peek()
        self.pos += 1
        return tok

    def at_kw(self, kw: str, offset: int = 0) -> bool:
        tok = self.peek(offset)
        return tok.kind == "IDENT" and tok.value == kw

    def match_kw(self, kw: str) -> bool:
        if self.at_kw(kw):
            self.pos += 1
            return True
        return False

    def expect_kw(self, kw: str) -> None:
        if not self.match_kw(kw):
            raise SyntaxErrorDB(f"Expected keyword {kw.upper()} near {self.peek()!r}")

    def at_op(self, op: str, offset: int = 0) -> bool:
        tok = self.peek(offset)
        return tok.kind == "OP" and tok.value == op

    def match_op(self, op: str) -> bool:
        if self.at_op(op):
            self.pos += 1
            return True
        return False

    def expect_op(self, op: str) -> None:
        if not self.match_op(op):
            raise SyntaxErrorDB(f"Expected {op!r} near {self.peek()!r}")

    def expect_ident(self) -> str:
        tok = self.peek()
        if tok.kind != "IDENT":
            raise SyntaxErrorDB(f"Expected identifier near {tok!r}")
        self.pos += 1
        return tok.value

    def maybe_alias(self):
        if self.match_kw("as"):
            return self.expect_ident()
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value not in KEYWORDS:
            self.pos += 1
            return tok.value
        return None

    def parse(self):
        stmt = self.parse_statement()
        while self.match_op(";"):
            pass
        if self.peek().kind != "EOF":
            raise SyntaxErrorDB(f"Unexpected token after statement: {self.peek()!r}")
        return stmt

    def parse_statement(self):
        tok = self.peek()
        if tok.kind != "IDENT":
            raise SyntaxErrorDB(f"Expected statement near {tok!r}")
        kw = tok.value
        if kw == "create":
            return self.parse_create()
        if kw == "insert":
            return self.parse_insert()
        if kw == "select":
            return self.parse_select()
        if kw == "update":
            return self.parse_update()
        if kw == "delete":
            return self.parse_delete()
        if kw == "begin":
            return self.parse_begin()
        if kw == "commit":
            self.next()
            self.match_kw("transaction")
            self.match_kw("work")
            return ("commit",)
        if kw == "rollback":
            self.next()
            self.match_kw("transaction")
            self.match_kw("work")
            if self.match_kw("to"):
                self.match_kw("savepoint")
                name = self.expect_ident()
                return ("rollback_to", name)
            return ("rollback",)
        if kw == "savepoint":
            self.next()
            name = self.expect_ident()
            return ("savepoint", name)
        if kw == "release":
            self.next()
            self.match_kw("savepoint")
            name = self.expect_ident()
            return ("release", name)
        raise SyntaxErrorDB(f"Unsupported statement: {kw}")

    def parse_create(self):
        self.expect_kw("create")
        if self.match_kw("table"):
            if_not_exists = False
            if self.match_kw("if"):
                self.expect_kw("not")
                self.expect_kw("exists")
                if_not_exists = True
            name = self.expect_ident()
            self.expect_op("(")
            cols = []
            while True:
                cname = self.expect_ident()
                ctype = self.expect_ident()
                if ctype in ("varchar",):
                    if self.match_op("("):
                        # optional length specification
                        self.expect_kind("NUMBER")
                        self.expect_op(")")
                if ctype not in ("int", "integer", "text", "varchar", "float", "real"):
                    raise SyntaxErrorDB(f"Unsupported column type: {ctype}")
                pk = False
                notnull = False
                while True:
                    if self.match_kw("primary"):
                        self.expect_kw("key")
                        pk = True
                        notnull = True
                    elif self.match_kw("not"):
                        self.expect_kw("null")
                        notnull = True
                    elif self.match_kw("unique"):
                        # treated as no-op beyond type support
                        pass
                    elif self.at_kw("null"):
                        self.next()
                    else:
                        break
                cols.append((cname, ctype, pk, notnull))
                if self.match_op(","):
                    continue
                break
            self.expect_op(")")
            return ("create_table", name, cols, if_not_exists)
        if self.match_kw("index"):
            if_not_exists = False
            if self.match_kw("if"):
                self.expect_kw("not")
                self.expect_kw("exists")
                if_not_exists = True
            idx_name = self.expect_ident()
            self.expect_kw("on")
            table = self.expect_ident()
            self.expect_op("(")
            col = self.expect_ident()
            self.expect_op(")")
            return ("create_index", idx_name, table, col, if_not_exists)
        raise SyntaxErrorDB("Expected TABLE or INDEX after CREATE")

    def expect_kind(self, kind: str):
        tok = self.peek()
        if tok.kind != kind:
            raise SyntaxErrorDB(f"Expected {kind} near {tok!r}")
        self.pos += 1
        return tok.value

    def parse_insert(self):
        self.expect_kw("insert")
        self.expect_kw("into")
        table = self.expect_ident()
        cols = None
        if self.match_op("("):
            cols = [self.expect_ident()]
            while self.match_op(","):
                cols.append(self.expect_ident())
            self.expect_op(")")
        self.expect_kw("values")
        rows = []
        while True:
            self.expect_op("(")
            vals = [self.parse_expr()]
            while self.match_op(","):
                vals.append(self.parse_expr())
            self.expect_op(")")
            rows.append(vals)
            if not self.match_op(","):
                break
        return ("insert", table, cols, rows)

    def parse_table_ref(self):
        table = self.expect_ident()
        alias = self.maybe_alias()
        return (table, alias or table)

    def parse_select(self):
        self.expect_kw("select")
        distinct = self.match_kw("distinct")
        items = []
        while True:
            if self.match_op("*"):
                items.append(("star", None))
            elif self.peek().kind == "IDENT" and self.at_op(".", 1) and self.at_op("*", 2):
                qual = self.expect_ident()
                self.expect_op(".")
                self.expect_op("*")
                items.append(("star", qual))
            else:
                expr = self.parse_expr()
                alias = self.maybe_alias()
                items.append(("expr", expr, alias))
            if not self.match_op(","):
                break
        if not self.match_kw("from"):
            raise SyntaxErrorDB("SELECT requires FROM")
        base_ref = self.parse_table_ref()
        joins = []
        while True:
            if self.match_kw("inner"):
                self.expect_kw("join")
                ref = self.parse_table_ref()
                self.expect_kw("on")
                cond = self.parse_expr()
                joins.append(("inner", ref, cond))
            elif self.match_kw("left"):
                self.match_kw("outer")
                self.expect_kw("join")
                ref = self.parse_table_ref()
                self.expect_kw("on")
                cond = self.parse_expr()
                joins.append(("left", ref, cond))
            elif self.match_kw("join"):
                ref = self.parse_table_ref()
                self.expect_kw("on")
                cond = self.parse_expr()
                joins.append(("inner", ref, cond))
            else:
                break
        where = None
        if self.match_kw("where"):
            where = self.parse_expr()
        group_by = []
        if self.match_kw("group"):
            self.expect_kw("by")
            group_by.append(self.parse_expr())
            while self.match_op(","):
                group_by.append(self.parse_expr())
        having = None
        if self.match_kw("having"):
            having = self.parse_expr()
        order_by = []
        if self.match_kw("order"):
            self.expect_kw("by")
            while True:
                expr = self.parse_expr()
                desc = False
                if self.match_kw("desc"):
                    desc = True
                elif self.match_kw("asc"):
                    desc = False
                order_by.append((expr, desc))
                if not self.match_op(","):
                    break
        limit = None
        offset = None
        if self.match_kw("limit"):
            limit = self.parse_expr()
        if self.match_kw("offset"):
            offset = self.parse_expr()
        for_update = False
        if self.match_kw("for"):
            self.expect_kw("update")
            for_update = True
        return ("select", {
            "distinct": distinct,
            "items": items,
            "base": base_ref,
            "joins": joins,
            "where": where,
            "group_by": group_by,
            "having": having,
            "order_by": order_by,
            "limit": limit,
            "offset": offset,
            "for_update": for_update,
        })

    def parse_update(self):
        self.expect_kw("update")
        table = self.expect_ident()
        alias = self.maybe_alias()
        self.expect_kw("set")
        assignments = []
        while True:
            col = self.expect_ident()
            if self.match_op("."):
                col = self.expect_ident()
            self.expect_op("=")
            expr = self.parse_expr()
            assignments.append((col, expr))
            if not self.match_op(","):
                break
        where = None
        if self.match_kw("where"):
            where = self.parse_expr()
        return ("update", table, alias or table, assignments, where)

    def parse_delete(self):
        self.expect_kw("delete")
        self.expect_kw("from")
        table = self.expect_ident()
        alias = self.maybe_alias()
        where = None
        if self.match_kw("where"):
            where = self.parse_expr()
        return ("delete", table, alias or table, where)

    def parse_begin(self):
        self.expect_kw("begin")
        self.match_kw("transaction")
        self.match_kw("work")
        isolation = "SI"
        if self.match_kw("isolation"):
            self.expect_kw("level")
            if self.match_kw("serializable"):
                isolation = "SERIALIZABLE"
            elif self.match_kw("read"):
                if self.match_kw("committed") or self.match_kw("uncommitted"):
                    isolation = "SI"
                else:
                    raise SyntaxErrorDB("Unsupported isolation level")
            elif self.match_kw("repeatable"):
                self.expect_kw("read")
                isolation = "SI"
            else:
                raise SyntaxErrorDB("Unsupported isolation level")
        return ("begin", isolation)

    # ------------------------------------------------------------------
    # Expressions
    # ------------------------------------------------------------------

    def parse_expr(self):
        return self.parse_or()

    def parse_or(self):
        left = self.parse_and()
        while self.match_kw("or"):
            right = self.parse_and()
            left = ("or", left, right)
        return left

    def parse_and(self):
        left = self.parse_not()
        while self.match_kw("and"):
            right = self.parse_not()
            left = ("and", left, right)
        return left

    def parse_not(self):
        if self.match_kw("not"):
            return ("not", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self):
        left = self.parse_additive()
        while True:
            if self.match_kw("is"):
                neg = self.match_kw("not")
                self.expect_kw("null")
                left = ("isnull", left, neg)
                continue
            neg = False
            if self.at_kw("not") and self.peek(1).kind == "IDENT" and self.peek(1).value in ("in", "between", "like"):
                self.next()
                neg = True
            if self.match_kw("in"):
                self.expect_op("(")
                vals = []
                if not self.at_op(")"):
                    vals.append(self.parse_expr())
                    while self.match_op(","):
                        vals.append(self.parse_expr())
                self.expect_op(")")
                left = ("in", left, vals, neg)
                continue
            if self.match_kw("between"):
                low = self.parse_additive()
                self.expect_kw("and")
                high = self.parse_additive()
                left = ("between", left, low, high, neg)
                continue
            if self.match_kw("like"):
                pat = self.parse_additive()
                left = ("like", left, pat, neg)
                continue
            tok = self.peek()
            if tok.kind == "OP" and tok.value in ("=", "!=", "<>", "<", "<=", ">", ">="):
                self.next()
                right = self.parse_additive()
                left = ("cmp", tok.value, left, right)
                continue
            break
        return left

    def parse_additive(self):
        left = self.parse_multiplicative()
        while True:
            if self.match_op("+"):
                left = ("arith", "+", left, self.parse_multiplicative())
            elif self.match_op("-"):
                left = ("arith", "-", left, self.parse_multiplicative())
            else:
                break
        return left

    def parse_multiplicative(self):
        left = self.parse_unary()
        while True:
            if self.match_op("*"):
                left = ("arith", "*", left, self.parse_unary())
            elif self.match_op("/"):
                left = ("arith", "/", left, self.parse_unary())
            else:
                break
        return left

    def parse_unary(self):
        if self.match_op("-"):
            return ("unary", "-", self.parse_unary())
        if self.match_op("+"):
            return ("unary", "+", self.parse_unary())
        return self.parse_primary()

    def parse_primary(self):
        tok = self.peek()
        if tok.kind == "NUMBER":
            self.next()
            return ("lit", tok.value)
        if tok.kind == "STRING":
            self.next()
            return ("lit", tok.value)
        if tok.kind == "OP" and tok.value == "(":
            self.next()
            expr = self.parse_expr()
            self.expect_op(")")
            return expr
        if tok.kind == "IDENT":
            name = tok.value
            if name == "null":
                self.next()
                return ("lit", None)
            if name == "true":
                self.next()
                return ("lit", True)
            if name == "false":
                self.next()
                return ("lit", False)
            if name in ("count", "sum", "avg", "min", "max") and self.at_op("(", 1):
                self.next()
                self.expect_op("(")
                distinct = self.match_kw("distinct")
                if self.match_op("*"):
                    arg = ("star",)
                else:
                    arg = self.parse_expr()
                self.expect_op(")")
                return ("func", name, arg, distinct)
            self.next()
            if self.match_op("."):
                col = self.expect_ident()
                return ("col", name, col)
            return ("col", None, name)
        raise SyntaxErrorDB(f"Invalid expression near {tok!r}")


def parse_sql(sql: str):
    return Parser(tokenize(sql)).parse()


def walk_expr(expr):
    """Yield every AST node in an expression tree."""
    if not isinstance(expr, tuple) or not expr:
        return
    yield expr
    tag = expr[0]
    if tag in ("lit", "col"):
        return
    if tag == "star":
        return
    if tag in ("unary",):
        yield from walk_expr(expr[2])
    elif tag == "not":
        yield from walk_expr(expr[1])
    elif tag == "isnull":
        yield from walk_expr(expr[1])
    elif tag in ("arith", "cmp"):
        yield from walk_expr(expr[2])
        yield from walk_expr(expr[3])
    elif tag in ("and", "or"):
        yield from walk_expr(expr[1])
        yield from walk_expr(expr[2])
    elif tag == "like":
        yield from walk_expr(expr[1])
        yield from walk_expr(expr[2])
    elif tag == "in":
        yield from walk_expr(expr[1])
        for v in expr[2]:
            yield from walk_expr(v)
    elif tag == "between":
        yield from walk_expr(expr[1])
        yield from walk_expr(expr[2])
        yield from walk_expr(expr[3])
    elif tag == "func":
        arg = expr[2]
        if isinstance(arg, tuple) and arg and arg[0] != "star":
            yield from walk_expr(arg)


def has_aggregate(expr) -> bool:
    for node in walk_expr(expr):
        if node[0] == "func":
            return True
    return False


def is_const_expr(expr) -> bool:
    for node in walk_expr(expr):
        if node[0] == "col" or node[0] == "func":
            return False
    return True
