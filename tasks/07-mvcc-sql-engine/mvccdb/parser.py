from __future__ import annotations

import re
from typing import Any

from mvccdb.ast_nodes import (
    BeginStmt,
    BetweenExpr,
    BinaryOpExpr,
    CaseExpr,
    ColumnDefAST,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    Expr,
    FuncCallExpr,
    InExpr,
    InsertStmt,
    IsBoolExpr,
    IsNullExpr,
    JoinClause,
    LikeExpr,
    LiteralExpr,
    OrderByItem,
    ReleaseSavepointStmt,
    RollbackStmt,
    RollbackToStmt,
    SavepointStmt,
    SelectItem,
    SelectStmt,
    SetIsolationStmt,
    StarExpr,
    Statement,
    TableRef,
    UnaryOpExpr,
    UpdateStmt,
)
from mvccdb.errors import SyntaxErrorDB


# ---------------------------------------------------------------------------
# Fast Compiled-Regex Lexer
# ---------------------------------------------------------------------------

_TOKEN_SPEC = re.compile(
    r"""
    (?P<WS>\s+)
  | (?P<COMMENT>--[^\n]*|/\*[\s\S]*?\*/)
  | (?P<STRING>'(?:''|[^'])*')
  | (?P<QIDENT>"(?:""|[^"])*")
  | (?P<FLOAT>(?:\d+\.\d*|\.\d+)(?:[eE][+-]?\d+)?|\d+[eE][+-]?\d+)
  | (?P<INT>\d+)
  | (?P<OP><>|!=|<=|>=|\|\||[=<>+\-*/%(),.;])
  | (?P<IDENT>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<MISMATCH>.)
    """,
    re.VERBOSE,
)

_KEYWORDS: frozenset[str] = frozenset(
    {
        "SELECT",
        "DISTINCT",
        "FROM",
        "WHERE",
        "AS",
        "JOIN",
        "INNER",
        "LEFT",
        "OUTER",
        "CROSS",
        "ON",
        "GROUP",
        "BY",
        "HAVING",
        "ORDER",
        "ASC",
        "DESC",
        "NULLS",
        "FIRST",
        "LAST",
        "LIMIT",
        "OFFSET",
        "FOR",
        "UPDATE",
        "INSERT",
        "INTO",
        "VALUES",
        "SET",
        "DELETE",
        "CREATE",
        "TABLE",
        "INDEX",
        "UNIQUE",
        "IF",
        "NOT",
        "EXISTS",
        "PRIMARY",
        "KEY",
        "NULL",
        "DEFAULT",
        "AND",
        "OR",
        "IS",
        "IN",
        "BETWEEN",
        "LIKE",
        "ILIKE",
        "TRUE",
        "FALSE",
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "BEGIN",
        "START",
        "TRANSACTION",
        "ISOLATION",
        "LEVEL",
        "SERIALIZABLE",
        "SNAPSHOT",
        "REPEATABLE",
        "READ",
        "COMMITTED",
        "UNCOMMITTED",
        "COMMIT",
        "ROLLBACK",
        "TO",
        "SAVEPOINT",
        "RELEASE",
    }
)

# Keywords that start a clause and therefore cannot act as implicit aliases
# when 'AS' is omitted.
_CLAUSE_STOP_KEYWORDS: frozenset[str] = frozenset(
    {
        "FROM",
        "WHERE",
        "JOIN",
        "INNER",
        "LEFT",
        "OUTER",
        "CROSS",
        "ON",
        "GROUP",
        "HAVING",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "FOR",
        "SET",
        "VALUES",
        "UNION",
        "INTO",
        "AND",
        "OR",
        "ASC",
        "DESC",
        "NULLS",
        "THEN",
        "ELSE",
        "END",
    }
)


class Token:
    __slots__ = ("kind", "value", "upper", "pos")

    def __init__(self, kind: str, value: str, upper: str, pos: int):
        self.kind = kind
        self.value = value
        self.upper = upper
        self.pos = pos

    def __repr__(self) -> str:
        return f"Token({self.kind!r}, {self.value!r}, pos={self.pos})"


def tokenize(sql: str) -> list[Token]:
    tokens: list[Token] = []
    for m in _TOKEN_SPEC.finditer(sql):
        kind = m.lastgroup
        if kind == "WS" or kind == "COMMENT":
            continue
        if kind == "MISMATCH":
            raise SyntaxErrorDB(f"Unexpected character {m.group()!r} at position {m.start()}")
        val = m.group()
        if kind == "IDENT":
            up = val.upper()
            if up in _KEYWORDS:
                tokens.append(Token("KW", val, up, m.start()))
            else:
                tokens.append(Token("IDENT", val, up, m.start()))
        elif kind == "QIDENT":
            unq = val[1:-1].replace('""', '"')
            tokens.append(Token("IDENT", unq, unq.upper(), m.start()))
        elif kind == "STRING":
            unq = val[1:-1].replace("''", "'")
            tokens.append(Token("STRING", unq, unq, m.start()))
        elif kind == "INT":
            tokens.append(Token("INT", val, val, m.start()))
        elif kind == "FLOAT":
            tokens.append(Token("FLOAT", val, val, m.start()))
        elif kind == "OP":
            tokens.append(Token("OP", val, val, m.start()))
    tokens.append(Token("EOF", "", "", len(sql)))
    return tokens


# ---------------------------------------------------------------------------
# Recursive-Descent SQL Parser
# ---------------------------------------------------------------------------


class Parser:
    __slots__ = ("tokens", "pos", "sql")

    def __init__(self, tokens: list[Token], sql: str):
        self.tokens = tokens
        self.pos = 0
        self.sql = sql

    def _cur(self) -> Token:
        return self.tokens[self.pos]

    def _peek(self, offset: int = 1) -> Token:
        idx = self.pos + offset
        if idx < len(self.tokens):
            return self.tokens[idx]
        return self.tokens[-1]

    def _advance(self) -> Token:
        tok = self.tokens[self.pos]
        if tok.kind != "EOF":
            self.pos += 1
        return tok

    def _match_kw(self, *words: str) -> bool:
        tok = self._cur()
        if tok.kind == "KW" and tok.upper in words:
            self.pos += 1
            return True
        return False

    def _is_kw(self, *words: str) -> bool:
        tok = self._cur()
        return tok.kind == "KW" and tok.upper in words

    def _expect_kw(self, word: str) -> Token:
        tok = self._cur()
        if tok.kind == "KW" and tok.upper == word:
            self.pos += 1
            return tok
        raise SyntaxErrorDB(f"Expected keyword {word}, got {tok.value!r} at pos {tok.pos}")

    def _match_op(self, op: str) -> bool:
        tok = self._cur()
        if tok.kind == "OP" and tok.value == op:
            self.pos += 1
            return True
        return False

    def _is_op(self, op: str) -> bool:
        tok = self._cur()
        return tok.kind == "OP" and tok.value == op

    def _expect_op(self, op: str) -> Token:
        tok = self._cur()
        if tok.kind == "OP" and tok.value == op:
            self.pos += 1
            return tok
        raise SyntaxErrorDB(f"Expected {op!r}, got {tok.value!r} at pos {tok.pos}")

    def _expect_ident(self, allow_non_reserved_kw: bool = True) -> str:
        tok = self._cur()
        if tok.kind == "IDENT":
            self.pos += 1
            return tok.value.lower()
        if allow_non_reserved_kw and tok.kind == "KW" and tok.upper not in (
            "SELECT",
            "FROM",
            "WHERE",
            "INSERT",
            "INTO",
            "VALUES",
            "UPDATE",
            "DELETE",
            "CREATE",
            "TABLE",
            "INDEX",
            "AND",
            "OR",
            "NOT",
            "NULL",
            "TRUE",
            "FALSE",
            "ON",
            "AS",
            "JOIN",
            "INNER",
            "LEFT",
            "GROUP",
            "ORDER",
            "HAVING",
            "LIMIT",
            "OFFSET",
            "SET",
        ):
            self.pos += 1
            return tok.value.lower()
        raise SyntaxErrorDB(f"Expected identifier, got {tok.value!r} at pos {tok.pos}")

    def parse(self) -> Statement:
        tok = self._cur()
        if tok.kind == "EOF":
            raise SyntaxErrorDB("Empty SQL statement")

        if tok.kind != "KW":
            raise SyntaxErrorDB(f"Unexpected token {tok.value!r} at start of statement")

        kw = tok.upper
        if kw == "SELECT":
            stmt: Statement = self._parse_select()
        elif kw == "INSERT":
            stmt = self._parse_insert()
        elif kw == "UPDATE":
            stmt = self._parse_update()
        elif kw == "DELETE":
            stmt = self._parse_delete()
        elif kw == "CREATE":
            stmt = self._parse_create()
        elif kw in ("BEGIN", "START"):
            stmt = self._parse_begin()
        elif kw == "SET":
            stmt = self._parse_set()
        elif kw == "COMMIT":
            stmt = self._parse_commit()
        elif kw == "ROLLBACK":
            stmt = self._parse_rollback()
        elif kw == "SAVEPOINT":
            stmt = self._parse_savepoint()
        elif kw == "RELEASE":
            stmt = self._parse_release()
        else:
            raise SyntaxErrorDB(f"Unsupported statement starting with {tok.value!r}")

        # Optional trailing semicolon
        self._match_op(";")
        if self._cur().kind != "EOF":
            t = self._cur()
            raise SyntaxErrorDB(f"Unexpected trailing token {t.value!r} at pos {t.pos}")
        return stmt

    # ------------------------------------------------------------------
    # Transaction & Savepoint Statements
    # ------------------------------------------------------------------

    def _parse_isolation_level(self) -> str:
        self._expect_kw("ISOLATION")
        self._expect_kw("LEVEL")
        if self._match_kw("SERIALIZABLE"):
            return "SERIALIZABLE"
        if self._match_kw("SNAPSHOT"):
            return "SNAPSHOT"
        if self._match_kw("REPEATABLE"):
            self._expect_kw("READ")
            return "SNAPSHOT"
        if self._match_kw("READ"):
            if self._match_kw("COMMITTED") or self._match_kw("UNCOMMITTED"):
                return "SNAPSHOT"
            raise SyntaxErrorDB(f"Invalid isolation level at pos {self._cur().pos}")
        raise SyntaxErrorDB(f"Unknown isolation level {self._cur().value!r}")

    def _parse_begin(self) -> BeginStmt:
        if self._match_kw("START"):
            self._expect_kw("TRANSACTION")
        else:
            self._expect_kw("BEGIN")
            self._match_kw("TRANSACTION")
        level = "SNAPSHOT"
        if self._is_kw("ISOLATION"):
            level = self._parse_isolation_level()
        return BeginStmt(isolation_level=level)

    def _parse_set(self) -> SetIsolationStmt:
        self._expect_kw("SET")
        self._expect_kw("TRANSACTION")
        level = self._parse_isolation_level()
        return SetIsolationStmt(isolation_level=level)

    def _parse_commit(self) -> CommitStmt:
        self._expect_kw("COMMIT")
        self._match_kw("TRANSACTION")
        return CommitStmt()

    def _parse_rollback(self) -> Statement:
        self._expect_kw("ROLLBACK")
        self._match_kw("TRANSACTION")
        if self._match_kw("TO"):
            self._match_kw("SAVEPOINT")
            name = self._expect_ident()
            return RollbackToStmt(name=name)
        return RollbackStmt()

    def _parse_savepoint(self) -> SavepointStmt:
        self._expect_kw("SAVEPOINT")
        name = self._expect_ident()
        return SavepointStmt(name=name)

    def _parse_release(self) -> ReleaseSavepointStmt:
        self._expect_kw("RELEASE")
        self._match_kw("SAVEPOINT")
        name = self._expect_ident()
        return ReleaseSavepointStmt(name=name)

    # ------------------------------------------------------------------
    # DDL Statements
    # ------------------------------------------------------------------

    def _parse_create(self) -> Statement:
        self._expect_kw("CREATE")
        if self._match_kw("TABLE"):
            return self._parse_create_table()
        unique = self._match_kw("UNIQUE")
        if self._match_kw("INDEX"):
            return self._parse_create_index(unique=unique)
        raise SyntaxErrorDB(f"Expected TABLE or INDEX after CREATE, got {self._cur().value!r}")

    def _parse_create_table(self) -> CreateTableStmt:
        if_not_exists = False
        if self._match_kw("IF"):
            self._expect_kw("NOT")
            self._expect_kw("EXISTS")
            if_not_exists = True
        table = self._expect_ident()
        self._expect_op("(")
        columns: list[ColumnDefAST] = []
        table_pk_cols: list[str] = []

        while True:
            if self._is_kw("PRIMARY"):
                self._expect_kw("PRIMARY")
                self._expect_kw("KEY")
                self._expect_op("(")
                table_pk_cols.append(self._expect_ident())
                while self._match_op(","):
                    table_pk_cols.append(self._expect_ident())
                self._expect_op(")")
            else:
                columns.append(self._parse_column_def())
            if not self._match_op(","):
                break
        self._expect_op(")")

        if not columns:
            raise SyntaxErrorDB("CREATE TABLE must define at least one column")

        if table_pk_cols:
            if len(table_pk_cols) > 1:
                raise SyntaxErrorDB("Composite PRIMARY KEY is not supported")
            pk_name = table_pk_cols[0]
            found = False
            for col in columns:
                if col.name == pk_name:
                    col.primary_key = True
                    col.not_null = True
                    found = True
            if not found:
                raise SyntaxErrorDB(f"PRIMARY KEY column {pk_name!r} not found in table definition")

        return CreateTableStmt(table=table, columns=columns, if_not_exists=if_not_exists)

    def _parse_column_def(self) -> ColumnDefAST:
        name = self._expect_ident()
        type_tok = self._advance()
        if type_tok.kind not in ("IDENT", "KW"):
            raise SyntaxErrorDB(f"Expected column type, got {type_tok.value!r}")
        raw_type = type_tok.upper
        # Handle optional VARCHAR(n) / NUMERIC(p, s) / DOUBLE PRECISION
        if raw_type == "DOUBLE" and self._cur().upper == "PRECISION":
            self._advance()
            norm_type = "FLOAT"
        elif raw_type in ("INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT"):
            norm_type = "INT"
        elif raw_type in ("TEXT", "VARCHAR", "CHAR", "CHARACTER", "CLOB", "STRING"):
            norm_type = "TEXT"
        elif raw_type in ("FLOAT", "REAL", "DOUBLE", "NUMERIC", "DECIMAL"):
            norm_type = "FLOAT"
        elif raw_type in ("BOOL", "BOOLEAN"):
            norm_type = "BOOL"
        else:
            raise SyntaxErrorDB(f"Unsupported column type {type_tok.value!r}")

        if self._match_op("("):
            # Skip type size args like VARCHAR(255) or DECIMAL(10, 2)
            while not self._is_op(")"):
                if self._cur().kind == "EOF":
                    raise SyntaxErrorDB("Unclosed '(' in column type")
                self._advance()
            self._expect_op(")")

        pk = False
        not_null = False
        has_default = False
        default_val: Any = None

        while True:
            if self._match_kw("PRIMARY"):
                self._expect_kw("KEY")
                pk = True
                not_null = True
            elif self._match_kw("NOT"):
                self._expect_kw("NULL")
                not_null = True
            elif self._match_kw("NULL"):
                pass
            elif self._match_kw("UNIQUE"):
                pass
            elif self._match_kw("DEFAULT"):
                default_val = self._parse_const_default()
                has_default = True
            else:
                break

        return ColumnDefAST(
            name=name,
            col_type=norm_type,
            primary_key=pk,
            not_null=not_null,
            default=default_val,
            has_default=has_default,
        )

    def _parse_const_default(self) -> Any:
        neg = False
        if self._match_op("-"):
            neg = True
        elif self._match_op("+"):
            pass
        tok = self._cur()
        if tok.kind == "INT":
            self._advance()
            v = int(tok.value)
            return -v if neg else v
        if tok.kind == "FLOAT":
            self._advance()
            v = float(tok.value)
            return -v if neg else v
        if not neg:
            if tok.kind == "STRING":
                self._advance()
                return tok.value
            if self._match_kw("NULL"):
                return None
            if self._match_kw("TRUE"):
                return True
            if self._match_kw("FALSE"):
                return False
        raise SyntaxErrorDB(f"Invalid DEFAULT value {tok.value!r}")

    def _parse_create_index(self, unique: bool) -> CreateIndexStmt:
        if_not_exists = False
        if self._match_kw("IF"):
            self._expect_kw("NOT")
            self._expect_kw("EXISTS")
            if_not_exists = True
        idx_name = self._expect_ident()
        self._expect_kw("ON")
        table = self._expect_ident()
        self._expect_op("(")
        column = self._expect_ident()
        self._expect_op(")")
        return CreateIndexStmt(
            index_name=idx_name,
            table=table,
            column=column,
            unique=unique,
            if_not_exists=if_not_exists,
        )

    # ------------------------------------------------------------------
    # DML Statements
    # ------------------------------------------------------------------

    def _parse_insert(self) -> InsertStmt:
        self._expect_kw("INSERT")
        self._expect_kw("INTO")
        table = self._expect_ident()
        columns: list[str] | None = None
        if self._match_op("("):
            columns = [self._expect_ident()]
            while self._match_op(","):
                columns.append(self._expect_ident())
            self._expect_op(")")
        self._expect_kw("VALUES")
        rows: list[list[Expr]] = []
        while True:
            self._expect_op("(")
            vals: list[Expr] = [self._parse_expr()]
            while self._match_op(","):
                vals.append(self._parse_expr())
            self._expect_op(")")
            rows.append(vals)
            if not self._match_op(","):
                break
        return InsertStmt(table=table, columns=columns, rows=rows)

    def _parse_update(self) -> UpdateStmt:
        self._expect_kw("UPDATE")
        table = self._expect_ident()
        alias = self._parse_optional_table_alias()
        self._expect_kw("SET")
        assignments: list[tuple[str, Expr]] = []
        while True:
            col = self._expect_ident()
            self._expect_op("=")
            expr = self._parse_expr()
            assignments.append((col, expr))
            if not self._match_op(","):
                break
        where = self._parse_expr() if self._match_kw("WHERE") else None
        return UpdateStmt(table=table, alias=alias, assignments=assignments, where=where)

    def _parse_delete(self) -> DeleteStmt:
        self._expect_kw("DELETE")
        self._expect_kw("FROM")
        table = self._expect_ident()
        alias = self._parse_optional_table_alias()
        where = self._parse_expr() if self._match_kw("WHERE") else None
        return DeleteStmt(table=table, alias=alias, where=where)

    def _parse_select(self) -> SelectStmt:
        self._expect_kw("SELECT")
        distinct = self._match_kw("DISTINCT")
        items = self._parse_select_items()

        from_table: TableRef | None = None
        joins: list[JoinClause] = []
        if self._match_kw("FROM"):
            from_table = self._parse_table_ref()
            while True:
                if self._match_op(","):
                    joins.append(JoinClause("CROSS", self._parse_table_ref(), None))
                elif self._match_kw("CROSS"):
                    self._expect_kw("JOIN")
                    joins.append(JoinClause("CROSS", self._parse_table_ref(), None))
                elif self._match_kw("INNER"):
                    self._expect_kw("JOIN")
                    tbl = self._parse_table_ref()
                    self._expect_kw("ON")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause("INNER", tbl, on_expr))
                elif self._match_kw("LEFT"):
                    self._match_kw("OUTER")
                    self._expect_kw("JOIN")
                    tbl = self._parse_table_ref()
                    self._expect_kw("ON")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause("LEFT", tbl, on_expr))
                elif self._match_kw("JOIN"):
                    tbl = self._parse_table_ref()
                    self._expect_kw("ON")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause("INNER", tbl, on_expr))
                else:
                    break

        where = self._parse_expr() if self._match_kw("WHERE") else None

        group_by: list[Expr] = []
        if self._match_kw("GROUP"):
            self._expect_kw("BY")
            group_by.append(self._parse_expr())
            while self._match_op(","):
                group_by.append(self._parse_expr())

        having = self._parse_expr() if self._match_kw("HAVING") else None

        order_by: list[OrderByItem] = []
        if self._match_kw("ORDER"):
            self._expect_kw("BY")
            while True:
                oexpr = self._parse_expr()
                desc = False
                if self._match_kw("DESC"):
                    desc = True
                elif self._match_kw("ASC"):
                    desc = False
                nulls_first: bool | None = None
                if self._match_kw("NULLS"):
                    if self._match_kw("FIRST"):
                        nulls_first = True
                    elif self._match_kw("LAST"):
                        nulls_first = False
                    else:
                        raise SyntaxErrorDB("Expected FIRST or LAST after NULLS")
                order_by.append(OrderByItem(expr=oexpr, desc=desc, nulls_first=nulls_first))
                if not self._match_op(","):
                    break

        limit: int | None = None
        offset: int | None = None
        # Support LIMIT ... [OFFSET ...] or OFFSET ... [LIMIT ...]
        for _ in range(2):
            if limit is None and self._match_kw("LIMIT"):
                tok = self._cur()
                if tok.kind != "INT":
                    raise SyntaxErrorDB(f"Expected non-negative integer after LIMIT, got {tok.value!r}")
                self._advance()
                limit = int(tok.value)
            elif offset is None and self._match_kw("OFFSET"):
                tok = self._cur()
                if tok.kind != "INT":
                    raise SyntaxErrorDB(f"Expected non-negative integer after OFFSET, got {tok.value!r}")
                self._advance()
                offset = int(tok.value)
            else:
                break

        for_update = False
        if self._match_kw("FOR"):
            self._expect_kw("UPDATE")
            for_update = True

        return SelectStmt(
            items=items,
            distinct=distinct,
            from_table=from_table,
            joins=joins,
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            limit=limit,
            offset=offset,
            for_update=for_update,
        )

    def _parse_table_ref(self) -> TableRef:
        table = self._expect_ident()
        alias = self._parse_optional_table_alias()
        return TableRef(table=table, alias=alias)

    def _parse_optional_table_alias(self) -> str | None:
        if self._match_kw("AS"):
            return self._expect_ident()
        tok = self._cur()
        if tok.kind == "IDENT":
            self.pos += 1
            return tok.value.lower()
        if tok.kind == "KW" and tok.upper not in _CLAUSE_STOP_KEYWORDS and tok.upper not in (
            "SELECT",
            "INSERT",
            "UPDATE",
            "DELETE",
            "CREATE",
            "COMMIT",
            "ROLLBACK",
            "BEGIN",
        ):
            self.pos += 1
            return tok.value.lower()
        return None

    def _parse_select_items(self) -> list[SelectItem]:
        items: list[SelectItem] = []
        while True:
            start_pos = self._cur().pos
            if self._match_op("*"):
                items.append(SelectItem(expr=StarExpr(), alias=None, raw_label="*"))
            elif (
                self._cur().kind == "IDENT"
                and self._peek(1).kind == "OP"
                and self._peek(1).value == "."
                and self._peek(2).kind == "OP"
                and self._peek(2).value == "*"
            ):
                tbl = self._advance().value.lower()
                self._advance()  # '.'
                self._advance()  # '*'
                items.append(SelectItem(expr=StarExpr(table=tbl), alias=None, raw_label=f"{tbl}.*"))
            else:
                expr = self._parse_expr()
                end_pos = self._cur().pos
                raw = self.sql[start_pos:end_pos].strip()
                alias: str | None = None
                if self._match_kw("AS"):
                    alias = self._expect_ident()
                else:
                    tok = self._cur()
                    if tok.kind == "IDENT":
                        self.pos += 1
                        alias = tok.value.lower()
                items.append(SelectItem(expr=expr, alias=alias, raw_label=raw))
            if not self._match_op(","):
                break
        return items

    # ------------------------------------------------------------------
    # Expressions (Precedence Climbing / Recursive Descent)
    # ------------------------------------------------------------------

    def _parse_expr(self) -> Expr:
        return self._parse_or()

    def _parse_or(self) -> Expr:
        left = self._parse_and()
        while self._match_kw("OR"):
            right = self._parse_and()
            left = BinaryOpExpr("OR", left, right)
        return left

    def _parse_and(self) -> Expr:
        left = self._parse_not()
        while self._match_kw("AND"):
            right = self._parse_not()
            left = BinaryOpExpr("AND", left, right)
        return left

    def _parse_not(self) -> Expr:
        if self._match_kw("NOT"):
            return UnaryOpExpr("NOT", self._parse_not())
        return self._parse_comparison()

    def _parse_comparison(self) -> Expr:
        left = self._parse_additive()

        # IS [NOT] NULL / TRUE / FALSE
        if self._match_kw("IS"):
            neg = self._match_kw("NOT")
            if self._match_kw("NULL"):
                return IsNullExpr(left, negated=neg)
            if self._match_kw("TRUE"):
                return IsBoolExpr(left, expected=True, negated=neg)
            if self._match_kw("FALSE"):
                return IsBoolExpr(left, expected=False, negated=neg)
            raise SyntaxErrorDB(f"Expected NULL, TRUE, or FALSE after IS at pos {self._cur().pos}")

        # [NOT] IN / BETWEEN / LIKE / ILIKE
        negated = False
        if self._is_kw("NOT") and self._peek(1).kind == "KW" and self._peek(1).upper in (
            "IN",
            "BETWEEN",
            "LIKE",
            "ILIKE",
        ):
            self._advance()
            negated = True

        if self._match_kw("IN"):
            self._expect_op("(")
            vals: list[Expr] = []
            if not self._is_op(")"):
                vals.append(self._parse_expr())
                while self._match_op(","):
                    vals.append(self._parse_expr())
            self._expect_op(")")
            return InExpr(left, vals, negated=negated)

        if self._match_kw("BETWEEN"):
            low = self._parse_additive()
            self._expect_kw("AND")
            high = self._parse_additive()
            return BetweenExpr(left, low, high, negated=negated)

        if self._match_kw("LIKE"):
            pat = self._parse_additive()
            return LikeExpr(left, pat, negated=negated, case_insensitive=False)

        if self._match_kw("ILIKE"):
            pat = self._parse_additive()
            return LikeExpr(left, pat, negated=negated, case_insensitive=True)

        if negated:
            raise SyntaxErrorDB(f"Unexpected NOT at pos {self._cur().pos}")

        # Standard binary comparison operators
        tok = self._cur()
        if tok.kind == "OP" and tok.value in ("=", "!=", "<>", "<", "<=", ">", ">="):
            self._advance()
            op = "!=" if tok.value == "<>" else tok.value
            right = self._parse_additive()
            return BinaryOpExpr(op, left, right)

        return left

    def _parse_additive(self) -> Expr:
        left = self._parse_multiplicative()
        while self._cur().kind == "OP" and self._cur().value in ("+", "-", "||"):
            op = self._advance().value
            right = self._parse_multiplicative()
            left = BinaryOpExpr(op, left, right)
        return left

    def _parse_multiplicative(self) -> Expr:
        left = self._parse_unary()
        while self._cur().kind == "OP" and self._cur().value in ("*", "/", "%"):
            op = self._advance().value
            right = self._parse_unary()
            left = BinaryOpExpr(op, left, right)
        return left

    def _parse_unary(self) -> Expr:
        if self._cur().kind == "OP" and self._cur().value in ("+", "-"):
            op = self._advance().value
            return UnaryOpExpr(op, self._parse_unary())
        return self._parse_primary()

    def _parse_primary(self) -> Expr:
        tok = self._cur()

        if tok.kind == "INT":
            self._advance()
            return LiteralExpr(int(tok.value))

        if tok.kind == "FLOAT":
            self._advance()
            return LiteralExpr(float(tok.value))

        if tok.kind == "STRING":
            self._advance()
            return LiteralExpr(tok.value)

        if tok.kind == "KW":
            if tok.upper == "NULL":
                self._advance()
                return LiteralExpr(None)
            if tok.upper == "TRUE":
                self._advance()
                return LiteralExpr(True)
            if tok.upper == "FALSE":
                self._advance()
                return LiteralExpr(False)
            if tok.upper == "CASE":
                return self._parse_case()

        if self._match_op("("):
            expr = self._parse_expr()
            self._expect_op(")")
            return expr

        # Identifier: function call, table.col, or col
        if tok.kind == "IDENT" or (
            tok.kind == "KW"
            and tok.upper not in _CLAUSE_STOP_KEYWORDS
            and tok.upper
            not in (
                "SELECT",
                "DISTINCT",
                "INSERT",
                "UPDATE",
                "DELETE",
                "CREATE",
                "TABLE",
                "INDEX",
                "PRIMARY",
                "IS",
                "IN",
                "BETWEEN",
                "LIKE",
                "ILIKE",
                "NOT",
                "BEGIN",
                "START",
                "COMMIT",
                "ROLLBACK",
                "SAVEPOINT",
                "RELEASE",
                "WHEN",
            )
        ):
            ident = self._advance().value.lower()

            # Function call: fname(...)
            if self._match_op("("):
                if self._match_op("*"):
                    self._expect_op(")")
                    return FuncCallExpr(name=ident, args=[], distinct=False, is_star=True)
                distinct = self._match_kw("DISTINCT")
                args: list[Expr] = []
                if not self._is_op(")"):
                    args.append(self._parse_expr())
                    while self._match_op(","):
                        args.append(self._parse_expr())
                self._expect_op(")")
                return FuncCallExpr(name=ident, args=args, distinct=distinct, is_star=False)

            # Qualified column: table.col
            if self._match_op("."):
                col = self._expect_ident()
                return ColumnRef(column=col, table=ident)

            return ColumnRef(column=ident, table=None)

        raise SyntaxErrorDB(f"Unexpected token {tok.value!r} in expression at pos {tok.pos}")

    def _parse_case(self) -> CaseExpr:
        self._expect_kw("CASE")
        operand: Expr | None = None
        if not self._is_kw("WHEN"):
            operand = self._parse_expr()
        whens: list[tuple[Expr, Expr]] = []
        while self._match_kw("WHEN"):
            cond = self._parse_expr()
            self._expect_kw("THEN")
            res = self._parse_expr()
            whens.append((cond, res))
        if not whens:
            raise SyntaxErrorDB("CASE expression requires at least one WHEN clause")
        else_expr = self._parse_expr() if self._match_kw("ELSE") else None
        self._expect_kw("END")
        return CaseExpr(whens=whens, else_expr=else_expr, operand=operand)


def parse_sql(sql: str) -> Statement:
    tokens = tokenize(sql)
    return Parser(tokens, sql).parse()
