"""SQL lexer, AST and recursive-descent parser for mvccdb (stdlib only)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mvccdb.errors import SyntaxErrorDB


# ---------------------------------------------------------------------------
# Lexer
# ---------------------------------------------------------------------------

_KEYWORDS = {
    "SELECT", "FROM", "WHERE", "INSERT", "INTO", "VALUES", "UPDATE", "SET",
    "DELETE", "CREATE", "TABLE", "INDEX", "ON", "PRIMARY", "KEY", "NOT", "NULL",
    "INT", "INTEGER", "TEXT", "VARCHAR", "FLOAT", "REAL", "DISTINCT", "AS",
    "INNER", "LEFT", "JOIN", "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC",
    "LIMIT", "OFFSET", "FOR", "AND", "OR", "IS", "IN", "BETWEEN", "LIKE",
    "BEGIN", "TRANSACTION", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "TO",
    "ISOLATION", "LEVEL", "SERIALIZABLE", "SNAPSHOT", "UNIQUE", "TRUE", "FALSE",
}

_MULTI_OPS = ("<=", ">=", "!=", "<>")


@dataclass(frozen=True)
class Token:
    kind: str  # IDENT, NUMBER, STRING, OP, COMMA, LPAREN, RPAREN, DOT, STAR, EOF
    value: str
    pos: int = 0


def tokenize(sql: str) -> list[Token]:
    toks: list[Token] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
            continue
        if c == "-" and i + 1 < n and sql[i + 1] == "-":
            j = sql.find("\n", i)
            i = n if j < 0 else j + 1
            continue
        if c == "/" and i + 1 < n and sql[i + 1] == "*":
            j = sql.find("*/", i + 2)
            if j < 0:
                raise SyntaxErrorDB("unterminated block comment")
            i = j + 2
            continue
        if c == "'":
            i += 1
            buf: list[str] = []
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    break
                buf.append(sql[i])
                i += 1
            else:
                raise SyntaxErrorDB("unterminated string literal")
            toks.append(Token("STRING", "".join(buf)))
            continue
        if c.isdigit() or (c == "." and i + 1 < n and sql[i + 1].isdigit()):
            j = i
            while j < n and (sql[j].isdigit() or sql[j] == "."):
                j += 1
            toks.append(Token("NUMBER", sql[i:j], i))
            i = j
            continue
        if c.isalpha() or c == "_":
            j = i
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            toks.append(Token("IDENT", sql[i:j], i))
            i = j
            continue
        if c == '"':
            j = i + 1
            while j < n and sql[j] != '"':
                j += 1
            if j >= n:
                raise SyntaxErrorDB("unterminated quoted identifier")
            toks.append(Token("IDENT", sql[i + 1:j], i))
            i = j + 1
            continue
        two = sql[i:i + 2]
        if two in _MULTI_OPS:
            toks.append(Token("OP", two, i))
            i += 2
            continue
        if c in "=<>+-*/%":
            toks.append(Token("OP", c, i))
            i += 1
            continue
        if c == ",":
            toks.append(Token("COMMA", ",", i))
            i += 1
            continue
        if c == "(":
            toks.append(Token("LPAREN", "(", i))
            i += 1
            continue
        if c == ")":
            toks.append(Token("RPAREN", ")", i))
            i += 1
            continue
        if c == ".":
            toks.append(Token("DOT", ".", i))
            i += 1
            continue
        if c == ";":
            i += 1
            continue
        raise SyntaxErrorDB(f"unexpected character {c!r} at {i}")
    toks.append(Token("EOF", "", n))
    return toks


# ---------------------------------------------------------------------------
# AST
# ---------------------------------------------------------------------------

@dataclass
class Expr:
    pass


@dataclass
class Literal(Expr):
    value: Any


@dataclass
class ColRef(Expr):
    name: str
    table: str | None = None


@dataclass
class Star(Expr):
    table: str | None = None


@dataclass
class Unary(Expr):
    op: str
    operand: Expr


@dataclass
class Binary(Expr):
    op: str
    left: Expr
    right: Expr


@dataclass
class IsNull(Expr):
    operand: Expr
    negated: bool = False


@dataclass
class InList(Expr):
    operand: Expr
    items: list[Expr]
    negated: bool = False


@dataclass
class Between(Expr):
    operand: Expr
    low: Expr
    high: Expr
    negated: bool = False


@dataclass
class Like(Expr):
    operand: Expr
    pattern: Expr
    negated: bool = False


@dataclass
class FuncCall(Expr):
    name: str
    args: list[Expr]
    distinct: bool = False


@dataclass
class ColumnDef:
    name: str
    type_name: str
    primary_key: bool = False
    not_null: bool = False


@dataclass
class JoinClause:
    table: str
    alias: str
    kind: str  # INNER, LEFT
    on: Expr


@dataclass
class OrderItem:
    expr: Expr
    desc: bool = False


@dataclass
class Statement:
    pass


@dataclass
class CreateTable(Statement):
    name: str
    columns: list[ColumnDef]


@dataclass
class CreateIndex(Statement):
    name: str
    table: str
    column: str
    unique: bool = False


@dataclass
class Insert(Statement):
    table: str
    columns: list[str]
    rows: list[list[Expr]]


@dataclass
class Select(Statement):
    items: list[tuple[Expr, str | None]]
    distinct: bool
    table: str
    alias: str
    joins: list[JoinClause] = field(default_factory=list)
    where: Expr | None = None
    group_by: list[Expr] = field(default_factory=list)
    having: Expr | None = None
    order_by: list[OrderItem] = field(default_factory=list)
    limit: int | None = None
    offset: int = 0
    for_update: bool = False


@dataclass
class Update(Statement):
    table: str
    assignments: list[tuple[str, Expr]]
    where: Expr | None = None


@dataclass
class Delete(Statement):
    table: str
    where: Expr | None = None


@dataclass
class Begin(Statement):
    serializable: bool = False


@dataclass
class Commit(Statement):
    pass


@dataclass
class Rollback(Statement):
    savepoint: str | None = None


@dataclass
class Savepoint(Statement):
    name: str


@dataclass
class Release(Statement):
    name: str


# ---------------------------------------------------------------------------
# Parser
# ---------------------------------------------------------------------------

class Parser:
    def __init__(self, sql: str):
        self.toks = tokenize(sql)
        self.pos = 0

    def peek(self, offset: int = 0) -> Token:
        idx = min(self.pos + offset, len(self.toks) - 1)
        return self.toks[idx]

    def next(self) -> Token:
        t = self.toks[self.pos]
        if t.kind != "EOF":
            self.pos += 1
        return t

    def is_kw(self, *words: str, offset: int = 0) -> bool:
        t = self.peek(offset)
        return t.kind == "IDENT" and t.value.upper() in words

    def accept_kw(self, word: str) -> bool:
        if self.is_kw(word):
            self.next()
            return True
        return False

    def expect_kw(self, word: str) -> None:
        if not self.accept_kw(word):
            raise SyntaxErrorDB(f"expected {word}, got {self.peek().value!r}")

    def accept(self, kind: str, value: str | None = None) -> bool:
        t = self.peek()
        if t.kind == kind and (value is None or t.value == value):
            self.next()
            return True
        return False

    def expect(self, kind: str, value: str | None = None) -> Token:
        if not self.accept(kind, value):
            raise SyntaxErrorDB(f"expected {value or kind}, got {self.peek().value!r}")
        return self.toks[self.pos - 1]

    def ident(self) -> str:
        t = self.peek()
        if t.kind != "IDENT" or t.value.upper() in _KEYWORDS:
            raise SyntaxErrorDB(f"expected identifier, got {t.value!r}")
        self.next()
        return t.value.lower()

    def parse(self) -> Statement:
        stmt = self.parse_statement()
        while self.accept(";"):
            pass
        if self.peek().kind != "EOF":
            raise SyntaxErrorDB(f"unexpected trailing token {self.peek().value!r}")
        return stmt

    def parse_statement(self) -> Statement:
        if self.is_kw("CREATE"):
            return self.parse_create()
        if self.is_kw("INSERT"):
            return self.parse_insert()
        if self.is_kw("SELECT"):
            return self.parse_select()
        if self.is_kw("UPDATE"):
            return self.parse_update()
        if self.is_kw("DELETE"):
            return self.parse_delete()
        if self.is_kw("BEGIN"):
            return self.parse_begin()
        if self.accept_kw("COMMIT"):
            return Commit()
        if self.is_kw("ROLLBACK"):
            self.next()
            self.accept_kw("TRANSACTION")
            if self.accept_kw("TO"):
                self.accept_kw("SAVEPOINT")
                return Rollback(savepoint=self.ident())
            return Rollback()
        if self.accept_kw("SAVEPOINT"):
            return Savepoint(name=self.ident())
        if self.accept_kw("RELEASE"):
            self.accept_kw("SAVEPOINT")
            return Release(name=self.ident())
        raise SyntaxErrorDB(f"unsupported statement near {self.peek().value!r}")

    def parse_begin(self) -> Begin:
        self.expect_kw("BEGIN")
        self.accept_kw("TRANSACTION")
        serializable = False
        if self.accept_kw("ISOLATION"):
            self.expect_kw("LEVEL")
            if self.accept_kw("SERIALIZABLE"):
                serializable = True
            elif self.accept_kw("SNAPSHOT"):
                self.accept_kw("ISOLATION")
            else:
                raise SyntaxErrorDB("unsupported isolation level")
        return Begin(serializable=serializable)

    def parse_create(self) -> Statement:
        self.expect_kw("CREATE")
        if self.accept_kw("TABLE"):
            name = self.ident()
            self.expect("LPAREN")
            cols: list[ColumnDef] = []
            while True:
                cname = self.ident()
                ttok = self.next()
                tname = ttok.value.upper()
                if tname in ("INT", "INTEGER"):
                    tname = "INT"
                elif tname in ("TEXT", "VARCHAR"):
                    tname = "TEXT"
                elif tname in ("FLOAT", "REAL"):
                    tname = "FLOAT"
                else:
                    raise SyntaxErrorDB(f"unknown column type {tname!r}")
                pk = not_null = False
                while True:
                    if self.accept_kw("PRIMARY"):
                        self.expect_kw("KEY")
                        pk = True
                        not_null = True
                    elif self.accept_kw("NOT"):
                        self.expect_kw("NULL")
                        not_null = True
                    elif self.accept_kw("NULL"):
                        pass
                    else:
                        break
                cols.append(ColumnDef(cname, tname, pk, not_null))
                if self.accept("COMMA"):
                    continue
                break
            self.expect("RPAREN")
            return CreateTable(name, cols)
        self.accept_kw("UNIQUE")
        self.expect_kw("INDEX")
        idx_name = self.ident()
        self.expect_kw("ON")
        table = self.ident()
        self.expect("LPAREN")
        col = self.ident()
        self.expect("RPAREN")
        return CreateIndex(name=idx_name, table=table, column=col)

    def parse_insert(self) -> Insert:
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        table = self.ident()
        cols: list[str] = []
        if self.accept("LPAREN"):
            cols.append(self.ident())
            while self.accept("COMMA"):
                cols.append(self.ident())
            self.expect("RPAREN")
        self.expect_kw("VALUES")
        rows: list[list[Expr]] = []
        while True:
            self.expect("LPAREN")
            row = [self.parse_expr()]
            while self.accept("COMMA"):
                row.append(self.parse_expr())
            self.expect("RPAREN")
            rows.append(row)
            if self.accept("COMMA"):
                continue
            break
        return Insert(table, cols, rows)

    def parse_select(self) -> Select:
        self.expect_kw("SELECT")
        distinct = self.accept_kw("DISTINCT")
        items: list[tuple[Expr, str | None]] = []
        while True:
            expr = self.parse_expr()
            alias = None
            if self.accept_kw("AS"):
                alias = self.ident()
            elif self.peek().kind == "IDENT" and self.peek().value.upper() not in _KEYWORDS:
                alias = self.ident()
            items.append((expr, alias))
            if self.accept("COMMA"):
                continue
            break
        self.expect_kw("FROM")
        table = self.ident()
        alias = table
        if self.accept_kw("AS"):
            alias = self.ident()
        elif self.peek().kind == "IDENT" and self.peek().value.upper() not in _KEYWORDS:
            alias = self.ident()
        joins: list[JoinClause] = []
        while self.is_kw("JOIN") or self.is_kw("INNER", "LEFT"):
            kind = "INNER"
            if self.accept_kw("INNER"):
                self.expect_kw("JOIN")
            elif self.accept_kw("LEFT"):
                self.accept_kw("OUTER")
                self.expect_kw("JOIN")
                kind = "LEFT"
            else:
                self.expect_kw("JOIN")
            jtable = self.ident()
            jalias = jtable
            if self.accept_kw("AS"):
                jalias = self.ident()
            elif self.peek().kind == "IDENT" and self.peek().value.upper() not in _KEYWORDS:
                jalias = self.ident()
            self.expect_kw("ON")
            on = self.parse_expr()
            joins.append(JoinClause(jtable, jalias, kind, on))
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        group_by: list[Expr] = []
        if self.accept_kw("GROUP"):
            self.expect_kw("BY")
            group_by.append(self.parse_expr())
            while self.accept("COMMA"):
                group_by.append(self.parse_expr())
        having = self.parse_expr() if self.accept_kw("HAVING") else None
        order_by: list[OrderItem] = []
        if self.accept_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                oexpr = self.parse_expr()
                desc = False
                if self.accept_kw("DESC"):
                    desc = True
                else:
                    self.accept_kw("ASC")
                order_by.append(OrderItem(oexpr, desc))
                if self.accept("COMMA"):
                    continue
                break
        limit = None
        offset = 0
        if self.accept_kw("LIMIT"):
            limit = int(self.expect("NUMBER").value)
        if self.accept_kw("OFFSET"):
            offset = int(self.expect("NUMBER").value)
        for_update = False
        if self.accept_kw("FOR"):
            self.expect_kw("UPDATE")
            for_update = True
        return Select(items, distinct, table, alias, joins, where, group_by, having,
                      order_by, limit, offset, for_update)

    def parse_update(self) -> Update:
        self.expect_kw("UPDATE")
        table = self.ident()
        self.expect_kw("SET")
        assignments: list[tuple[str, Expr]] = []
        while True:
            col = self.ident()
            self.expect("OP", "=")
            assignments.append((col, self.parse_expr()))
            if self.accept("COMMA"):
                continue
            break
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        return Update(table, assignments, where)

    def parse_delete(self) -> Delete:
        self.expect_kw("DELETE")
        self.expect_kw("FROM")
        table = self.ident()
        where = self.parse_expr() if self.accept_kw("WHERE") else None
        return Delete(table, where)

    # ---- expressions ----

    def parse_expr(self) -> Expr:
        return self.parse_or()

    def parse_or(self) -> Expr:
        left = self.parse_and()
        while self.accept_kw("OR"):
            left = Binary("OR", left, self.parse_and())
        return left

    def parse_and(self) -> Expr:
        left = self.parse_not()
        while self.accept_kw("AND"):
            left = Binary("AND", left, self.parse_not())
        return left

    def parse_not(self) -> Expr:
        if self.accept_kw("NOT"):
            return Unary("NOT", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self) -> Expr:
        left = self.parse_additive()
        while True:
            t = self.peek()
            if t.kind == "OP" and t.value in ("=", "!=", "<>", "<", "<=", ">", ">="):
                op = self.next().value
                if op == "<>":
                    op = "!="
                left = Binary(op, left, self.parse_additive())
                continue
            if self.accept_kw("IS"):
                neg = self.accept_kw("NOT")
                self.expect_kw("NULL")
                left = IsNull(left, neg)
                continue
            if self.is_kw("NOT") and self.is_kw("IN", offset=1):
                self.next()
                neg = True
                left = self._parse_in(left, neg)
                continue
            if self.accept_kw("IN"):
                left = self._parse_in(left, False)
                continue
            if self.is_kw("NOT") and self.is_kw("BETWEEN", offset=1):
                self.next()
                neg = True
                left = self._parse_between(left, neg)
                continue
            if self.accept_kw("BETWEEN"):
                left = self._parse_between(left, False)
                continue
            if self.is_kw("NOT") and self.is_kw("LIKE", offset=1):
                self.next()
                neg = True
                left = self._parse_like(left, neg)
                continue
            if self.accept_kw("LIKE"):
                left = self._parse_like(left, False)
                continue
            break
        return left

    def _parse_in(self, left: Expr, negated: bool) -> InList:
        self.expect("LPAREN")
        items = [self.parse_expr()]
        while self.accept("COMMA"):
            items.append(self.parse_expr())
        self.expect("RPAREN")
        return InList(left, items, negated)

    def _parse_between(self, left: Expr, negated: bool) -> Between:
        low = self.parse_additive()
        self.expect_kw("AND")
        high = self.parse_additive()
        return Between(left, low, high, negated)

    def _parse_like(self, left: Expr, negated: bool) -> Like:
        return Like(left, self.parse_additive(), negated)

    def parse_additive(self) -> Expr:
        left = self.parse_multiplicative()
        while self.peek().kind == "OP" and self.peek().value in ("+", "-"):
            op = self.next().value
            left = Binary(op, left, self.parse_multiplicative())
        return left

    def parse_multiplicative(self) -> Expr:
        left = self.parse_unary()
        while self.peek().kind == "OP" and self.peek().value in ("*", "/", "%"):
            op = self.next().value
            left = Binary(op, left, self.parse_unary())
        return left

    def parse_unary(self) -> Expr:
        if self.peek().kind == "OP" and self.peek().value in ("-", "+"):
            op = self.next().value
            return Unary(op, self.parse_unary())
        return self.parse_primary()

    def parse_primary(self) -> Expr:
        t = self.peek()
        if self.accept("LPAREN"):
            e = self.parse_expr()
            self.expect("RPAREN")
            return e
        if self.accept("STAR"):
            return Star()
        if t.kind == "OP" and t.value == "*":
            self.next()
            return Star()
        if t.kind == "NUMBER":
            self.next()
            val: Any = float(t.value) if "." in t.value else int(t.value)
            return Literal(val)
        if t.kind == "STRING":
            self.next()
            return Literal(t.value)
        if t.kind == "IDENT":
            up = t.value.upper()
            if up == "NULL":
                self.next()
                return Literal(None)
            if up == "TRUE":
                self.next()
                return Literal(1)
            if up == "FALSE":
                self.next()
                return Literal(0)
            if up in ("COUNT", "SUM", "AVG", "MIN", "MAX") and self.peek(1).kind == "LPAREN":
                self.next()
                self.expect("LPAREN")
                distinct = self.accept_kw("DISTINCT")
                args: list[Expr] = []
                if self.accept("STAR"):
                    args.append(Star())
                else:
                    args.append(self.parse_expr())
                    while self.accept("COMMA"):
                        args.append(self.parse_expr())
                self.expect("RPAREN")
                return FuncCall(up, args, distinct)
            self.next()
            name = t.value.lower()
            if self.accept("DOT"):
                n2 = self.next()
                if n2.kind != "IDENT":
                    raise SyntaxErrorDB("expected column name after '.'")
                return ColRef(n2.value.lower(), name)
            return ColRef(name)
        raise SyntaxErrorDB(f"unexpected token {t.value!r}")


def parse(sql: str) -> Statement:
    return Parser(sql).parse()
