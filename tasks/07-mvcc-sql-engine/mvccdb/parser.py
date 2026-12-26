from __future__ import annotations

from mvccdb.ast_nodes import (
    BeginStmt,
    Between,
    BinaryOp,
    ColumnDef,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    Expr,
    FuncCall,
    InList,
    InsertStmt,
    IsTest,
    JoinClause,
    Like,
    Literal,
    OrderItem,
    ReleaseSavepointStmt,
    RollbackStmt,
    RollbackToStmt,
    SavepointStmt,
    SelectItem,
    SelectStmt,
    Star,
    Stmt,
    TableRef,
    UnaryOp,
    UpdateStmt,
)
from mvccdb.errors import SyntaxErrorDB
from mvccdb.lexer import Token, tokenize

# Keywords that cannot act as implicit aliases (without AS)
_CLAUSE_KEYWORDS = frozenset({
    "from", "where", "group", "having", "order", "limit", "offset",
    "join", "inner", "left", "outer", "cross", "on", "for", "union",
    "intersect", "except", "set", "values", "into", "select", "insert",
    "update", "delete", "create", "begin", "commit", "rollback",
    "savepoint", "release", "and", "or", "not", "is", "in", "between",
    "like", "escape", "as", "asc", "desc", "nulls", "first", "last",
})


class Parser:
    def __init__(self, tokens: list[Token]):
        self.tokens = tokens
        self.pos = 0

    def peek(self, offset: int = 0) -> Token:
        idx = self.pos + offset
        if idx >= len(self.tokens):
            return self.tokens[-1]
        return self.tokens[idx]

    def advance(self) -> Token:
        tok = self.tokens[self.pos]
        if tok.kind != "EOF":
            self.pos += 1
        return tok

    def is_kw(self, word: str, offset: int = 0) -> bool:
        tok = self.peek(offset)
        return tok.kind == "IDENT" and tok.value == word

    def match_kw(self, word: str) -> bool:
        if self.is_kw(word):
            self.advance()
            return True
        return False

    def expect_kw(self, word: str) -> Token:
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value == word:
            return self.advance()
        raise SyntaxErrorDB(f"Expected keyword {word.upper()}, got {tok.value!r} at pos {tok.pos}")

    def is_sym(self, sym: str, offset: int = 0) -> bool:
        tok = self.peek(offset)
        return tok.kind == "SYMBOL" and tok.value == sym

    def match_sym(self, sym: str) -> bool:
        if self.is_sym(sym):
            self.advance()
            return True
        return False

    def expect_sym(self, sym: str) -> Token:
        tok = self.peek()
        if tok.kind == "SYMBOL" and tok.value == sym:
            return self.advance()
        raise SyntaxErrorDB(f"Expected {sym!r}, got {tok.value!r} at pos {tok.pos}")

    def is_op(self, op: str, offset: int = 0) -> bool:
        tok = self.peek(offset)
        return tok.kind == "OP" and tok.value == op

    def match_op(self, op: str) -> bool:
        if self.is_op(op):
            self.advance()
            return True
        return False

    def expect_ident(self) -> str:
        tok = self.peek()
        if tok.kind in ("IDENT", "QIDENT"):
            self.advance()
            return tok.value
        raise SyntaxErrorDB(f"Expected identifier, got {tok.value!r} at pos {tok.pos}")

    def parse_statement(self) -> Stmt:
        if self.peek().kind == "EOF":
            raise SyntaxErrorDB("Empty SQL statement")

        if self.is_kw("create"):
            stmt = self._parse_create()
        elif self.is_kw("insert"):
            stmt = self._parse_insert()
        elif self.is_kw("select"):
            stmt = self._parse_select()
        elif self.is_kw("update"):
            stmt = self._parse_update()
        elif self.is_kw("delete"):
            stmt = self._parse_delete()
        elif self.is_kw("begin"):
            stmt = self._parse_begin()
        elif self.is_kw("commit"):
            stmt = self._parse_commit()
        elif self.is_kw("rollback"):
            stmt = self._parse_rollback()
        elif self.is_kw("savepoint"):
            stmt = self._parse_savepoint()
        elif self.is_kw("release"):
            stmt = self._parse_release()
        else:
            tok = self.peek()
            raise SyntaxErrorDB(f"Unsupported statement starting with {tok.value!r} at pos {tok.pos}")

        # Optional trailing semicolons
        while self.match_sym(";"):
            pass

        if self.peek().kind != "EOF":
            tok = self.peek()
            raise SyntaxErrorDB(f"Unexpected trailing token {tok.value!r} at pos {tok.pos}")
        return stmt

    # ------------------------------------------------------------------
    # Transaction Control
    # ------------------------------------------------------------------

    def _parse_begin(self) -> BeginStmt:
        self.expect_kw("begin")
        if self.match_kw("transaction") or self.match_kw("work"):
            pass
        isolation = "SNAPSHOT"
        if self.match_kw("isolation"):
            self.expect_kw("level")
            if self.match_kw("serializable"):
                isolation = "SERIALIZABLE"
            elif self.match_kw("snapshot"):
                isolation = "SNAPSHOT"
            elif self.match_kw("repeatable"):
                self.expect_kw("read")
                isolation = "SNAPSHOT"
            elif self.match_kw("read"):
                if self.match_kw("committed"):
                    isolation = "SNAPSHOT"
                else:
                    tok = self.peek()
                    raise SyntaxErrorDB(f"Unsupported isolation level at pos {tok.pos}")
            else:
                tok = self.peek()
                raise SyntaxErrorDB(f"Invalid isolation level {tok.value!r} at pos {tok.pos}")
        elif self.match_kw("read"):
            self.match_kw("write")
        return BeginStmt(isolation_level=isolation)

    def _parse_commit(self) -> CommitStmt:
        self.expect_kw("commit")
        if self.match_kw("transaction") or self.match_kw("work"):
            pass
        return CommitStmt()

    def _parse_rollback(self) -> Stmt:
        self.expect_kw("rollback")
        if self.match_kw("to"):
            self.match_kw("savepoint")
            name = self.expect_ident()
            return RollbackToStmt(name=name)
        if self.match_kw("transaction") or self.match_kw("work"):
            pass
        return RollbackStmt()

    def _parse_savepoint(self) -> SavepointStmt:
        self.expect_kw("savepoint")
        name = self.expect_ident()
        return SavepointStmt(name=name)

    def _parse_release(self) -> ReleaseSavepointStmt:
        self.expect_kw("release")
        self.match_kw("savepoint")
        name = self.expect_ident()
        return ReleaseSavepointStmt(name=name)

    # ------------------------------------------------------------------
    # DDL
    # ------------------------------------------------------------------

    def _parse_create(self) -> Stmt:
        self.expect_kw("create")
        if self.match_kw("table"):
            if_not_exists = False
            if self.match_kw("if"):
                self.expect_kw("not")
                self.expect_kw("exists")
                if_not_exists = True
            return self._parse_create_table(if_not_exists)

        unique = False
        if self.match_kw("unique"):
            unique = True
        if self.match_kw("index"):
            if_not_exists = False
            if self.match_kw("if"):
                self.expect_kw("not")
                self.expect_kw("exists")
                if_not_exists = True
            return self._parse_create_index(unique=unique, if_not_exists=if_not_exists)

        tok = self.peek()
        raise SyntaxErrorDB(f"Expected TABLE or INDEX after CREATE, got {tok.value!r} at pos {tok.pos}")

    def _parse_create_table(self, if_not_exists: bool) -> CreateTableStmt:
        tname = self.expect_ident()
        self.expect_sym("(")
        columns: list[ColumnDef] = []
        pk_cols: list[str] = []
        unique_cols: list[str] = []

        if self.is_sym(")"):
            raise SyntaxErrorDB("CREATE TABLE requires at least one column")

        while True:
            # Table-level PRIMARY KEY (...) or UNIQUE (...)
            if self.is_kw("primary") and self.peek(1).kind == "IDENT" and self.peek(1).value == "key":
                self.expect_kw("primary")
                self.expect_kw("key")
                self.expect_sym("(")
                while True:
                    pk_cols.append(self.expect_ident())
                    if not self.match_sym(","):
                        break
                self.expect_sym(")")
            elif self.is_kw("unique") and self.is_sym("(", 1):
                self.expect_kw("unique")
                self.expect_sym("(")
                while True:
                    unique_cols.append(self.expect_ident())
                    if not self.match_sym(","):
                        break
                self.expect_sym(")")
            else:
                col_name = self.expect_ident()
                col_type = self._parse_col_type()
                is_pk = False
                not_null = False
                is_unique = False
                has_default = False
                default_val = None

                while not self.is_sym(",") and not self.is_sym(")"):
                    if self.match_kw("primary"):
                        self.expect_kw("key")
                        is_pk = True
                        not_null = True
                    elif self.match_kw("not"):
                        self.expect_kw("null")
                        not_null = True
                    elif self.match_kw("null"):
                        pass
                    elif self.match_kw("unique"):
                        is_unique = True
                    elif self.match_kw("default"):
                        has_default = True
                        default_val = self._parse_default_literal()
                    else:
                        tok = self.peek()
                        raise SyntaxErrorDB(f"Unexpected column constraint {tok.value!r} at pos {tok.pos}")

                columns.append(ColumnDef(
                    name=col_name,
                    col_type=col_type,
                    primary_key=is_pk,
                    not_null=not_null,
                    unique=is_unique,
                    default=default_val,
                    has_default=has_default,
                ))
                if is_pk:
                    pk_cols.append(col_name)

            if not self.match_sym(","):
                break

        self.expect_sym(")")
        return CreateTableStmt(
            name=tname,
            columns=columns,
            pk_cols=pk_cols,
            unique_cols=unique_cols,
            if_not_exists=if_not_exists,
        )

    def _parse_col_type(self) -> str:
        tok = self.peek()
        if tok.kind != "IDENT":
            raise SyntaxErrorDB(f"Expected column type, got {tok.value!r} at pos {tok.pos}")
        t = self.advance().value
        # Optional length/precision e.g. VARCHAR(255) or NUMERIC(10, 2)
        if self.match_sym("("):
            while not self.is_sym(")"):
                if self.peek().kind == "EOF":
                    raise SyntaxErrorDB("Unterminated type parameter list")
                self.advance()
            self.expect_sym(")")

        if t in ("int", "integer", "bigint", "smallint", "tinyint"):
            return "INT"
        if t in ("text", "varchar", "char", "nvarchar", "string"):
            return "TEXT"
        if t in ("float", "real", "double", "numeric", "decimal"):
            if t == "double" and self.match_kw("precision"):
                pass
            return "FLOAT"
        if t in ("bool", "boolean"):
            return "BOOL"
        raise SyntaxErrorDB(f"Unsupported column type {t!r} at pos {tok.pos}")

    def _parse_default_literal(self):
        neg = False
        if self.match_op("-"):
            neg = True
        elif self.match_op("+"):
            pass
        tok = self.advance()
        if tok.kind == "INT" and not neg:
            return int(tok.value)
        if tok.kind == "INT" and neg:
            return -int(tok.value)
        if tok.kind == "FLOAT":
            val = float(tok.value)
            return -val if neg else val
        if not neg:
            if tok.kind == "STRING":
                return tok.value
            if tok.kind == "IDENT" and tok.value == "null":
                return None
            if tok.kind == "IDENT" and tok.value == "true":
                return True
            if tok.kind == "IDENT" and tok.value == "false":
                return False
        raise SyntaxErrorDB(f"Invalid DEFAULT literal {tok.value!r} at pos {tok.pos}")

    def _parse_create_index(self, unique: bool, if_not_exists: bool) -> CreateIndexStmt:
        idx_name = self.expect_ident()
        self.expect_kw("on")
        tname = self.expect_ident()
        self.expect_sym("(")
        col_name = self.expect_ident()
        self.expect_sym(")")
        return CreateIndexStmt(
            name=idx_name,
            table=tname,
            column=col_name,
            unique=unique,
            if_not_exists=if_not_exists,
        )

    # ------------------------------------------------------------------
    # DML
    # ------------------------------------------------------------------

    def _parse_insert(self) -> InsertStmt:
        self.expect_kw("insert")
        self.expect_kw("into")
        tname = self.expect_ident()

        cols: list[str] | None = None
        if self.match_sym("("):
            cols = []
            while True:
                cols.append(self.expect_ident())
                if not self.match_sym(","):
                    break
            self.expect_sym(")")

        self.expect_kw("values")
        values_list: list[list[Expr]] = []
        while True:
            self.expect_sym("(")
            row_exprs: list[Expr] = []
            while True:
                row_exprs.append(self._parse_expr())
                if not self.match_sym(","):
                    break
            self.expect_sym(")")
            values_list.append(row_exprs)
            if not self.match_sym(","):
                break

        return InsertStmt(table=tname, columns=cols, values_list=values_list)

    def _parse_table_ref(self) -> TableRef:
        tname = self.expect_ident()
        alias: str | None = None
        if self.match_kw("as"):
            alias = self.expect_ident()
        else:
            tok = self.peek()
            if tok.kind == "QIDENT" or (tok.kind == "IDENT" and tok.value not in _CLAUSE_KEYWORDS):
                alias = self.advance().value
        return TableRef(name=tname, alias=alias)

    def _parse_select(self) -> SelectStmt:
        self.expect_kw("select")
        distinct = self.match_kw("distinct")
        if not distinct:
            self.match_kw("all")

        items: list[SelectItem] = []
        while True:
            if self.is_op("*"):
                self.advance()
                items.append(SelectItem(expr=Star(table=None), alias=None))
            elif (
                self.peek().kind in ("IDENT", "QIDENT")
                and self.is_sym(".", 1)
                and self.is_op("*", 2)
            ):
                tbl = self.advance().value
                self.advance()  # '.'
                self.advance()  # '*'
                items.append(SelectItem(expr=Star(table=tbl), alias=None))
            else:
                expr = self._parse_expr()
                alias: str | None = None
                if self.match_kw("as"):
                    alias = self.expect_ident()
                else:
                    tok = self.peek()
                    if tok.kind == "QIDENT" or (tok.kind == "IDENT" and tok.value not in _CLAUSE_KEYWORDS):
                        alias = self.advance().value
                items.append(SelectItem(expr=expr, alias=alias))
            if not self.match_sym(","):
                break

        from_table: TableRef | None = None
        joins: list[JoinClause] = []
        if self.match_kw("from"):
            from_table = self._parse_table_ref()
            while True:
                if self.match_kw("inner"):
                    self.expect_kw("join")
                    tbl = self._parse_table_ref()
                    self.expect_kw("on")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause(join_type="INNER", table=tbl, on=on_expr))
                elif self.match_kw("left"):
                    self.match_kw("outer")
                    self.expect_kw("join")
                    tbl = self._parse_table_ref()
                    self.expect_kw("on")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause(join_type="LEFT", table=tbl, on=on_expr))
                elif self.match_kw("cross"):
                    self.expect_kw("join")
                    tbl = self._parse_table_ref()
                    joins.append(JoinClause(join_type="CROSS", table=tbl, on=None))
                elif self.match_kw("join"):
                    tbl = self._parse_table_ref()
                    self.expect_kw("on")
                    on_expr = self._parse_expr()
                    joins.append(JoinClause(join_type="INNER", table=tbl, on=on_expr))
                elif self.match_sym(","):
                    tbl = self._parse_table_ref()
                    joins.append(JoinClause(join_type="CROSS", table=tbl, on=None))
                else:
                    break

        where: Expr | None = None
        if self.match_kw("where"):
            where = self._parse_expr()

        group_by: list[Expr] = []
        if self.match_kw("group"):
            self.expect_kw("by")
            while True:
                group_by.append(self._parse_expr())
                if not self.match_sym(","):
                    break

        having: Expr | None = None
        if self.match_kw("having"):
            having = self._parse_expr()

        order_by: list[OrderItem] = []
        if self.match_kw("order"):
            self.expect_kw("by")
            while True:
                expr = self._parse_expr()
                desc = False
                if self.match_kw("desc"):
                    desc = True
                elif self.match_kw("asc"):
                    desc = False
                nulls_first: bool | None = None
                if self.match_kw("nulls"):
                    if self.match_kw("first"):
                        nulls_first = True
                    elif self.match_kw("last"):
                        nulls_first = False
                    else:
                        tok = self.peek()
                        raise SyntaxErrorDB(f"Expected FIRST or LAST after NULLS at pos {tok.pos}")
                order_by.append(OrderItem(expr=expr, desc=desc, nulls_first=nulls_first))
                if not self.match_sym(","):
                    break

        limit: int | None = None
        offset: int | None = None
        while True:
            if self.match_kw("limit"):
                limit = self._parse_nonneg_int("LIMIT")
            elif self.match_kw("offset"):
                offset = self._parse_nonneg_int("OFFSET")
            else:
                break

        for_update = False
        if self.match_kw("for"):
            self.expect_kw("update")
            for_update = True

        return SelectStmt(
            distinct=distinct,
            items=items,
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

    def _parse_nonneg_int(self, clause: str) -> int:
        neg = self.match_op("-")
        tok = self.peek()
        if tok.kind != "INT":
            raise SyntaxErrorDB(f"Expected integer for {clause}, got {tok.value!r} at pos {tok.pos}")
        self.advance()
        val = int(tok.value)
        if neg:
            val = -val
        return val

    def _parse_update(self) -> UpdateStmt:
        self.expect_kw("update")
        tbl = self._parse_table_ref()
        self.expect_kw("set")
        assignments: list[tuple[str, Expr]] = []
        while True:
            col = self.expect_ident()
            # Optional table prefix in rare cases? Usually col = expr
            self.expect_op("=")
            val_expr = self._parse_expr()
            assignments.append((col, val_expr))
            if not self.match_sym(","):
                break
        where: Expr | None = None
        if self.match_kw("where"):
            where = self._parse_expr()
        return UpdateStmt(table=tbl, assignments=assignments, where=where)

    def expect_op(self, op: str) -> Token:
        tok = self.peek()
        if tok.kind == "OP" and tok.value == op:
            return self.advance()
        raise SyntaxErrorDB(f"Expected operator {op!r}, got {tok.value!r} at pos {tok.pos}")

    def _parse_delete(self) -> DeleteStmt:
        self.expect_kw("delete")
        self.expect_kw("from")
        tbl = self._parse_table_ref()
        where: Expr | None = None
        if self.match_kw("where"):
            where = self._parse_expr()
        return DeleteStmt(table=tbl, where=where)

    # ------------------------------------------------------------------
    # Expressions (Precedence: OR < AND < NOT < cmp/IS/IN/BETWEEN/LIKE < +- < */% < unary < primary)
    # ------------------------------------------------------------------

    def _parse_expr(self) -> Expr:
        return self._parse_or()

    def _parse_or(self) -> Expr:
        node = self._parse_and()
        while self.match_kw("or"):
            right = self._parse_and()
            node = BinaryOp("OR", node, right)
        return node

    def _parse_and(self) -> Expr:
        node = self._parse_not()
        while self.match_kw("and"):
            right = self._parse_not()
            node = BinaryOp("AND", node, right)
        return node

    def _parse_not(self) -> Expr:
        if self.match_kw("not"):
            return UnaryOp("NOT", self._parse_not())
        return self._parse_predicate()

    def _parse_predicate(self) -> Expr:
        left = self._parse_additive()

        # IS [NOT] NULL / TRUE / FALSE / UNKNOWN
        if self.match_kw("is"):
            negated = self.match_kw("not")
            if self.match_kw("null"):
                return IsTest(left, "NULL", negated=negated)
            if self.match_kw("true"):
                return IsTest(left, "TRUE", negated=negated)
            if self.match_kw("false"):
                return IsTest(left, "FALSE", negated=negated)
            if self.match_kw("unknown"):
                return IsTest(left, "UNKNOWN", negated=negated)
            tok = self.peek()
            raise SyntaxErrorDB(f"Expected NULL/TRUE/FALSE/UNKNOWN after IS at pos {tok.pos}")

        # [NOT] IN / BETWEEN / LIKE
        if self.is_kw("not") and (
            self.is_kw("in", 1) or self.is_kw("between", 1) or self.is_kw("like", 1)
        ):
            self.advance()  # NOT
            negated = True
        else:
            negated = False

        if self.match_kw("in"):
            self.expect_sym("(")
            items: list[Expr] = []
            if not self.is_sym(")"):
                while True:
                    items.append(self._parse_expr())
                    if not self.match_sym(","):
                        break
            self.expect_sym(")")
            return InList(left, tuple(items), negated=negated)

        if self.match_kw("between"):
            low = self._parse_additive()
            self.expect_kw("and")
            high = self._parse_additive()
            return Between(left, low, high, negated=negated)

        if self.match_kw("like"):
            pattern = self._parse_additive()
            escape: Expr | None = None
            if self.match_kw("escape"):
                escape = self._parse_additive()
            return Like(left, pattern, escape=escape, negated=negated)

        if negated:
            tok = self.peek()
            raise SyntaxErrorDB(f"Expected IN, BETWEEN, or LIKE after NOT at pos {tok.pos}")

        # Comparisons: =, !=, <>, <, <=, >, >=
        tok = self.peek()
        if tok.kind == "OP" and tok.value in ("=", "!=", "<", "<=", ">", ">="):
            op = self.advance().value
            right = self._parse_additive()
            return BinaryOp(op, left, right)

        return left

    def _parse_additive(self) -> Expr:
        node = self._parse_multiplicative()
        while True:
            if self.match_op("+"):
                node = BinaryOp("+", node, self._parse_multiplicative())
            elif self.match_op("-"):
                node = BinaryOp("-", node, self._parse_multiplicative())
            else:
                break
        return node

    def _parse_multiplicative(self) -> Expr:
        node = self._parse_unary()
        while True:
            if self.match_op("*"):
                node = BinaryOp("*", node, self._parse_unary())
            elif self.match_op("/"):
                node = BinaryOp("/", node, self._parse_unary())
            elif self.match_op("%"):
                node = BinaryOp("%", node, self._parse_unary())
            else:
                break
        return node

    def _parse_unary(self) -> Expr:
        if self.match_op("-"):
            operand = self._parse_unary()
            if isinstance(operand, Literal) and isinstance(operand.value, (int, float)) and not isinstance(operand.value, bool):
                return Literal(-operand.value)
            return UnaryOp("-", operand)
        if self.match_op("+"):
            return self._parse_unary()
        return self._parse_primary()

    def _parse_primary(self) -> Expr:
        tok = self.peek()

        if tok.kind == "INT":
            self.advance()
            return Literal(int(tok.value))

        if tok.kind == "FLOAT":
            self.advance()
            return Literal(float(tok.value))

        if tok.kind == "STRING":
            self.advance()
            return Literal(tok.value)

        if tok.kind == "SYMBOL" and tok.value == "(":
            self.advance()
            expr = self._parse_expr()
            self.expect_sym(")")
            return expr

        if tok.kind == "IDENT":
            if tok.value == "null":
                self.advance()
                return Literal(None)
            if tok.value == "true":
                self.advance()
                return Literal(True)
            if tok.value == "false":
                self.advance()
                return Literal(False)

        if tok.kind in ("IDENT", "QIDENT"):
            if tok.kind == "IDENT" and tok.value in _CLAUSE_KEYWORDS:
                raise SyntaxErrorDB(f"Unexpected keyword {tok.value.upper()!r} in expression at pos {tok.pos}")
            name = self.advance().value
            # Function / aggregate call
            if tok.kind == "IDENT" and self.match_sym("("):
                distinct = False
                args: list[Expr] = []
                if not self.is_sym(")"):
                    if self.is_op("*"):
                        self.advance()
                        args.append(Star())
                    else:
                        distinct = self.match_kw("distinct")
                        if not distinct:
                            self.match_kw("all")
                        while True:
                            args.append(self._parse_expr())
                            if not self.match_sym(","):
                                break
                self.expect_sym(")")
                return FuncCall(name=name.upper(), args=tuple(args), distinct=distinct)

            # Qualified column: tbl.col
            if self.match_sym("."):
                col = self.expect_ident()
                return ColumnRef(name=col, table=name)

            return ColumnRef(name=name, table=None)

        raise SyntaxErrorDB(f"Unexpected token {tok.value!r} in expression at pos {tok.pos}")


def parse_sql(sql: str) -> Stmt:
    tokens = tokenize(sql)
    parser = Parser(tokens)
    return parser.parse_statement()
