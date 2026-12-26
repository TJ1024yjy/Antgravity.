from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mvccdb.errors import SyntaxErrorDB


# ---------------------------------------------------------------------------
# AST nodes
# ---------------------------------------------------------------------------


@dataclass
class Literal:
    value: Any


@dataclass
class ColumnRef:
    table: str | None
    name: str


@dataclass
class Star:
    pass


@dataclass
class BinaryOp:
    op: str
    left: Any
    right: Any


@dataclass
class UnaryOp:
    op: str
    operand: Any


@dataclass
class IsNull:
    expr: Any
    negated: bool = False


@dataclass
class InExpr:
    expr: Any
    values: list[Any]
    negated: bool = False


@dataclass
class BetweenExpr:
    expr: Any
    low: Any
    high: Any
    negated: bool = False


@dataclass
class LikeExpr:
    expr: Any
    pattern: Any
    negated: bool = False


@dataclass
class FuncCall:
    name: str
    arg: Any = None
    is_star: bool = False


@dataclass
class ColumnDef:
    name: str
    col_type: str
    primary_key: bool = False
    not_null: bool = False


@dataclass
class JoinClause:
    kind: str  # "INNER" | "LEFT"
    table: str
    alias: str | None
    on_expr: Any


@dataclass
class CreateTableStmt:
    name: str
    columns: list[ColumnDef]


@dataclass
class CreateIndexStmt:
    name: str
    table: str
    column: str


@dataclass
class InsertStmt:
    table: str
    columns: list[str] | None
    values: list[list[Any]]


@dataclass
class SelectStmt:
    distinct: bool
    items: list[tuple[Any, str | None]]
    table: str
    alias: str | None
    joins: list[JoinClause]
    where: Any
    group_by: list[Any]
    having: Any
    order_by: list[tuple[Any, bool]]  # (expr, desc)
    limit: int | None
    offset: int
    for_update: bool


@dataclass
class UpdateStmt:
    table: str
    alias: str | None
    assignments: list[tuple[str, Any]]
    where: Any


@dataclass
class DeleteStmt:
    table: str
    alias: str | None
    where: Any


@dataclass
class BeginStmt:
    isolation: str = "SNAPSHOT"  # "SNAPSHOT" | "SERIALIZABLE"


@dataclass
class CommitStmt:
    pass


@dataclass
class RollbackStmt:
    pass


@dataclass
class SavepointStmt:
    name: str


@dataclass
class RollbackToStmt:
    name: str


@dataclass
class ReleaseStmt:
    name: str


# ---------------------------------------------------------------------------
# Lexer
# ---------------------------------------------------------------------------


@dataclass
class Token:
    kind: str  # "IDENT", "NUMBER", "STRING", "OP", "PUNCT", "EOF"
    value: str


_CLAUSE_KEYWORDS = {
    "FROM",
    "WHERE",
    "JOIN",
    "INNER",
    "LEFT",
    "ON",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FOR",
    "SET",
    "VALUES",
    "INTO",
    "UNION",
    "AND",
    "OR",
    "NOT",
    "AS",
    "BY",
    "ASC",
    "DESC",
    "UPDATE",
    "DELETE",
    "INSERT",
    "SELECT",
    "IS",
    "IN",
    "BETWEEN",
    "LIKE",
}


def tokenize(sql: str) -> list[Token]:
    tokens: list[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] != "\n":
                i += 1
            continue
        if ch == "'":
            i += 1
            chars: list[str] = []
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        chars.append("'")
                        i += 2
                        continue
                    i += 1
                    break
                chars.append(sql[i])
                i += 1
            else:
                raise SyntaxErrorDB("Unterminated string literal")
            tokens.append(Token("STRING", "".join(chars)))
            continue
        if ch.isdigit():
            start = i
            has_dot = False
            while i < n and (sql[i].isdigit() or (sql[i] == "." and not has_dot)):
                if sql[i] == ".":
                    has_dot = True
                i += 1
            tokens.append(Token("NUMBER", sql[start:i]))
            continue
        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(Token("IDENT", sql[start:i]))
            continue
        if i + 1 < n and sql[i : i + 2] in ("!=", "<>", "<=", ">="):
            tokens.append(Token("OP", sql[i : i + 2]))
            i += 2
            continue
        if ch in "=<>+-*/":
            tokens.append(Token("OP", ch))
            i += 1
            continue
        if ch in "(),.;":
            tokens.append(Token("PUNCT", ch))
            i += 1
            continue
        raise SyntaxErrorDB(f"Unexpected character: {ch!r}")
    tokens.append(Token("EOF", ""))
    return tokens


# ---------------------------------------------------------------------------
# Recursive-descent Parser
# ---------------------------------------------------------------------------


class Parser:
    def __init__(self, sql: str):
        self.tokens = tokenize(sql)
        self.pos = 0

    def peek(self, offset: int = 0) -> Token:
        idx = self.pos + offset
        if idx >= len(self.tokens):
            return self.tokens[-1]
        return self.tokens[idx]

    def advance(self) -> Token:
        tok = self.peek()
        if self.pos < len(self.tokens) - 1:
            self.pos += 1
        return tok

    def match_kw(self, kw: str) -> bool:
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value.upper() == kw:
            self.advance()
            return True
        return False

    def expect_kw(self, kw: str) -> Token:
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value.upper() == kw:
            return self.advance()
        raise SyntaxErrorDB(f"Expected keyword {kw}, got {tok.value!r}")

    def match_punct(self, ch: str) -> bool:
        tok = self.peek()
        if tok.kind == "PUNCT" and tok.value == ch:
            self.advance()
            return True
        return False

    def expect_punct(self, ch: str) -> Token:
        tok = self.peek()
        if tok.kind == "PUNCT" and tok.value == ch:
            return self.advance()
        raise SyntaxErrorDB(f"Expected {ch!r}, got {tok.value!r}")

    def expect_ident(self) -> str:
        tok = self.peek()
        if tok.kind == "IDENT":
            self.advance()
            return tok.value.lower()
        raise SyntaxErrorDB(f"Expected identifier, got {tok.value!r}")

    def parse(self):
        tok = self.peek()
        if tok.kind == "EOF":
            raise SyntaxErrorDB("Empty SQL statement")
        kw = tok.value.upper() if tok.kind == "IDENT" else ""
        if kw == "CREATE":
            stmt = self.parse_create()
        elif kw == "INSERT":
            stmt = self.parse_insert()
        elif kw == "SELECT":
            stmt = self.parse_select()
        elif kw == "UPDATE":
            stmt = self.parse_update()
        elif kw == "DELETE":
            stmt = self.parse_delete()
        elif kw == "BEGIN":
            stmt = self.parse_begin()
        elif kw == "COMMIT":
            self.advance()
            stmt = CommitStmt()
        elif kw == "ROLLBACK":
            stmt = self.parse_rollback()
        elif kw == "SAVEPOINT":
            self.advance()
            stmt = SavepointStmt(self.expect_ident())
        elif kw == "RELEASE":
            self.advance()
            self.match_kw("SAVEPOINT")
            stmt = ReleaseStmt(self.expect_ident())
        else:
            raise SyntaxErrorDB(f"Unsupported statement starting with {tok.value!r}")

        while self.match_punct(";"):
            pass
        if self.peek().kind != "EOF":
            raise SyntaxErrorDB(f"Unexpected trailing token: {self.peek().value!r}")
        return stmt

    def parse_begin(self) -> BeginStmt:
        self.expect_kw("BEGIN")
        isolation = "SNAPSHOT"
        self.match_kw("TRANSACTION")
        if self.match_kw("ISOLATION"):
            self.expect_kw("LEVEL")
            if self.match_kw("SERIALIZABLE"):
                isolation = "SERIALIZABLE"
            elif self.match_kw("SNAPSHOT"):
                self.match_kw("ISOLATION")
                isolation = "SNAPSHOT"
            elif self.match_kw("REPEATABLE"):
                self.expect_kw("READ")
                isolation = "SNAPSHOT"
            elif self.match_kw("READ"):
                self.expect_kw("COMMITTED")
                isolation = "SNAPSHOT"
            else:
                raise SyntaxErrorDB("Unknown isolation level")
        return BeginStmt(isolation=isolation)

    def parse_rollback(self):
        self.expect_kw("ROLLBACK")
        if self.match_kw("TO"):
            self.match_kw("SAVEPOINT")
            return RollbackToStmt(self.expect_ident())
        self.match_kw("TRANSACTION")
        return RollbackStmt()

    def parse_create(self):
        self.expect_kw("CREATE")
        if self.match_kw("TABLE"):
            tname = self.expect_ident()
            self.expect_punct("(")
            cols: list[ColumnDef] = []
            while True:
                cname = self.expect_ident()
                ctype_tok = self.expect_ident().upper()
                if ctype_tok in ("INT", "INTEGER"):
                    ctype = "INT"
                elif ctype_tok in ("TEXT", "VARCHAR"):
                    ctype = "TEXT"
                elif ctype_tok in ("FLOAT", "REAL", "DOUBLE"):
                    ctype = "FLOAT"
                else:
                    raise SyntaxErrorDB(f"Unsupported column type: {ctype_tok}")
                if self.match_punct("("):
                    while not self.match_punct(")"):
                        if self.peek().kind == "EOF":
                            raise SyntaxErrorDB("Unterminated type parameter")
                        self.advance()
                pk = False
                not_null = False
                while True:
                    if self.match_kw("PRIMARY"):
                        self.expect_kw("KEY")
                        pk = True
                        not_null = True
                    elif self.match_kw("NOT"):
                        self.expect_kw("NULL")
                        not_null = True
                    elif self.match_kw("NULL"):
                        pass
                    else:
                        break
                cols.append(ColumnDef(cname, ctype, primary_key=pk, not_null=not_null))
                if not self.match_punct(","):
                    break
            self.expect_punct(")")
            return CreateTableStmt(tname, cols)
        if self.match_kw("INDEX"):
            iname = self.expect_ident()
            self.expect_kw("ON")
            tname = self.expect_ident()
            self.expect_punct("(")
            cname = self.expect_ident()
            self.expect_punct(")")
            return CreateIndexStmt(iname, tname, cname)
        raise SyntaxErrorDB("Expected TABLE or INDEX after CREATE")

    def parse_insert(self) -> InsertStmt:
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        tname = self.expect_ident()
        columns: list[str] | None = None
        if self.match_punct("("):
            columns = []
            while True:
                columns.append(self.expect_ident())
                if not self.match_punct(","):
                    break
            self.expect_punct(")")
        self.expect_kw("VALUES")
        rows: list[list[Any]] = []
        while True:
            self.expect_punct("(")
            row: list[Any] = []
            while True:
                row.append(self.parse_expr())
                if not self.match_punct(","):
                    break
            self.expect_punct(")")
            rows.append(row)
            if not self.match_punct(","):
                break
        return InsertStmt(tname, columns, rows)

    def parse_optional_alias(self) -> str | None:
        if self.match_kw("AS"):
            return self.expect_ident()
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value.upper() not in _CLAUSE_KEYWORDS:
            self.advance()
            return tok.value.lower()
        return None

    def parse_select(self) -> SelectStmt:
        self.expect_kw("SELECT")
        distinct = self.match_kw("DISTINCT")
        items: list[tuple[Any, str | None]] = []
        while True:
            if self.peek().kind == "OP" and self.peek().value == "*":
                self.advance()
                items.append((Star(), None))
            else:
                expr = self.parse_expr()
                alias = None
                if self.match_kw("AS"):
                    alias = self.expect_ident()
                elif (
                    self.peek().kind == "IDENT"
                    and self.peek().value.upper() not in _CLAUSE_KEYWORDS
                ):
                    alias = self.advance().value.lower()
                items.append((expr, alias))
            if not self.match_punct(","):
                break

        self.expect_kw("FROM")
        table = self.expect_ident()
        alias = self.parse_optional_alias()

        joins: list[JoinClause] = []
        while True:
            if self.match_kw("INNER"):
                self.expect_kw("JOIN")
                jt = self.expect_ident()
                ja = self.parse_optional_alias()
                self.expect_kw("ON")
                on_expr = self.parse_expr()
                joins.append(JoinClause("INNER", jt, ja, on_expr))
            elif self.match_kw("LEFT"):
                self.match_kw("OUTER")
                self.expect_kw("JOIN")
                jt = self.expect_ident()
                ja = self.parse_optional_alias()
                self.expect_kw("ON")
                on_expr = self.parse_expr()
                joins.append(JoinClause("LEFT", jt, ja, on_expr))
            elif self.match_kw("JOIN"):
                jt = self.expect_ident()
                ja = self.parse_optional_alias()
                self.expect_kw("ON")
                on_expr = self.parse_expr()
                joins.append(JoinClause("INNER", jt, ja, on_expr))
            else:
                break

        where = self.parse_expr() if self.match_kw("WHERE") else None

        group_by: list[Any] = []
        if self.match_kw("GROUP"):
            self.expect_kw("BY")
            while True:
                group_by.append(self.parse_expr())
                if not self.match_punct(","):
                    break

        having = self.parse_expr() if self.match_kw("HAVING") else None

        order_by: list[tuple[Any, bool]] = []
        if self.match_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                oe = self.parse_expr()
                desc = False
                if self.match_kw("DESC"):
                    desc = True
                else:
                    self.match_kw("ASC")
                order_by.append((oe, desc))
                if not self.match_punct(","):
                    break

        limit: int | None = None
        if self.match_kw("LIMIT"):
            tok = self.advance()
            if tok.kind != "NUMBER" or "." in tok.value:
                raise SyntaxErrorDB(f"Invalid LIMIT value: {tok.value!r}")
            limit = int(tok.value)

        offset = 0
        if self.match_kw("OFFSET"):
            tok = self.advance()
            if tok.kind != "NUMBER" or "." in tok.value:
                raise SyntaxErrorDB(f"Invalid OFFSET value: {tok.value!r}")
            offset = int(tok.value)

        for_update = False
        if self.match_kw("FOR"):
            self.expect_kw("UPDATE")
            for_update = True

        return SelectStmt(
            distinct=distinct,
            items=items,
            table=table,
            alias=alias,
            joins=joins,
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            limit=limit,
            offset=offset,
            for_update=for_update,
        )

    def parse_update(self) -> UpdateStmt:
        self.expect_kw("UPDATE")
        table = self.expect_ident()
        alias = self.parse_optional_alias()
        self.expect_kw("SET")
        assignments: list[tuple[str, Any]] = []
        while True:
            col = self.expect_ident()
            tok = self.advance()
            if tok.kind != "OP" or tok.value != "=":
                raise SyntaxErrorDB(f"Expected '=', got {tok.value!r}")
            expr = self.parse_expr()
            assignments.append((col, expr))
            if not self.match_punct(","):
                break
        where = self.parse_expr() if self.match_kw("WHERE") else None
        return UpdateStmt(table, alias, assignments, where)

    def parse_delete(self) -> DeleteStmt:
        self.expect_kw("DELETE")
        self.expect_kw("FROM")
        table = self.expect_ident()
        where = self.parse_expr() if self.match_kw("WHERE") else None
        return DeleteStmt(table, None, where)

    # ---- Expressions ----

    def parse_expr(self):
        return self.parse_or()

    def parse_or(self):
        left = self.parse_and()
        while self.match_kw("OR"):
            right = self.parse_and()
            left = BinaryOp("OR", left, right)
        return left

    def parse_and(self):
        left = self.parse_not()
        while self.match_kw("AND"):
            right = self.parse_not()
            left = BinaryOp("AND", left, right)
        return left

    def parse_not(self):
        if self.match_kw("NOT"):
            return UnaryOp("NOT", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self):
        left = self.parse_additive()
        tok = self.peek()
        if tok.kind == "OP" and tok.value in ("=", "!=", "<>", "<", "<=", ">", ">="):
            op = self.advance().value
            if op == "<>":
                op = "!="
            right = self.parse_additive()
            return BinaryOp(op, left, right)

        if self.match_kw("IS"):
            neg = self.match_kw("NOT")
            self.expect_kw("NULL")
            return IsNull(left, negated=neg)

        neg = False
        if self.peek().kind == "IDENT" and self.peek().value.upper() == "NOT":
            nxt = self.peek(1)
            if nxt.kind == "IDENT" and nxt.value.upper() in ("IN", "BETWEEN", "LIKE"):
                self.advance()
                neg = True

        if self.match_kw("IN"):
            self.expect_punct("(")
            vals: list[Any] = []
            while True:
                vals.append(self.parse_expr())
                if not self.match_punct(","):
                    break
            self.expect_punct(")")
            return InExpr(left, vals, negated=neg)

        if self.match_kw("BETWEEN"):
            low = self.parse_additive()
            self.expect_kw("AND")
            high = self.parse_additive()
            return BetweenExpr(left, low, high, negated=neg)

        if self.match_kw("LIKE"):
            pat = self.parse_additive()
            return LikeExpr(left, pat, negated=neg)

        return left

    def parse_additive(self):
        left = self.parse_multiplicative()
        while self.peek().kind == "OP" and self.peek().value in ("+", "-"):
            op = self.advance().value
            right = self.parse_multiplicative()
            left = BinaryOp(op, left, right)
        return left

    def parse_multiplicative(self):
        left = self.parse_unary()
        while self.peek().kind == "OP" and self.peek().value in ("*", "/"):
            op = self.advance().value
            right = self.parse_unary()
            left = BinaryOp(op, left, right)
        return left

    def parse_unary(self):
        tok = self.peek()
        if tok.kind == "OP" and tok.value in ("-", "+"):
            op = self.advance().value
            return UnaryOp(op, self.parse_unary())
        return self.parse_primary()

    def parse_primary(self):
        tok = self.peek()
        if tok.kind == "NUMBER":
            self.advance()
            return Literal(float(tok.value) if "." in tok.value else int(tok.value))
        if tok.kind == "STRING":
            self.advance()
            return Literal(tok.value)
        if tok.kind == "PUNCT" and tok.value == "(":
            self.advance()
            expr = self.parse_expr()
            self.expect_punct(")")
            return expr
        if tok.kind == "IDENT":
            upper = tok.value.upper()
            if upper == "NULL":
                self.advance()
                return Literal(None)
            if upper == "TRUE":
                self.advance()
                return Literal(True)
            if upper == "FALSE":
                self.advance()
                return Literal(False)
            name = self.advance().value.lower()
            if self.match_punct("("):
                if self.peek().kind == "OP" and self.peek().value == "*":
                    self.advance()
                    self.expect_punct(")")
                    return FuncCall(name=name.upper(), arg=None, is_star=True)
                arg = self.parse_expr()
                self.expect_punct(")")
                return FuncCall(name=name.upper(), arg=arg, is_star=False)
            if self.match_punct("."):
                if self.peek().kind == "OP" and self.peek().value == "*":
                    self.advance()
                    return ColumnRef(table=name, name="*")
                col = self.expect_ident()
                return ColumnRef(table=name, name=col)
            return ColumnRef(table=None, name=name)
        raise SyntaxErrorDB(f"Unexpected token in expression: {tok.value!r}")


def parse_sql(sql: str):
    return Parser(sql).parse()
