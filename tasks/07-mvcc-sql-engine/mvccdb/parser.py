from __future__ import annotations

from functools import lru_cache

from mvccdb.ast_nodes import (
    AggCall,
    BeginStmt,
    BetweenExpr,
    BinaryOp,
    CaseExpr,
    ColumnDef,
    ColumnRef,
    CommitStmt,
    CreateIndexStmt,
    CreateTableStmt,
    DeleteStmt,
    DropIndexStmt,
    DropTableStmt,
    Expr,
    FuncCall,
    InExpr,
    InSubqueryExpr,
    InsertStmt,
    IsNullExpr,
    IsTruthExpr,
    JoinClause,
    LikeExpr,
    Literal,
    OrderByItem,
    ReleaseSavepointStmt,
    RollbackStmt,
    SavepointStmt,
    SelectItem,
    SelectStmt,
    SetTransactionStmt,
    StarExpr,
    Stmt,
    TableRef,
    UnaryOp,
    UpdateStmt,
)
from mvccdb.errors import DatabaseError, SyntaxErrorDB
from mvccdb.lexer import Token, tokenize

_AGG_FUNCS = frozenset({"COUNT", "SUM", "AVG", "MIN", "MAX"})

_SOFT_IDENT_KWS = frozenset({
    "KEY", "LEVEL", "WORK", "FIRST", "LAST", "SNAPSHOT",
    "COMMITTED", "REPEATABLE", "ISOLATION", "TRANSACTION",
    "UNKNOWN", "READ", "SERIALIZABLE", "TO", "RELEASE", "SAVEPOINT",
})

_TYPE_MAP = {
    "INT": "INT",
    "INTEGER": "INT",
    "BIGINT": "INT",
    "SMALLINT": "INT",
    "TINYINT": "INT",
    "TEXT": "TEXT",
    "VARCHAR": "TEXT",
    "CHAR": "TEXT",
    "CHARACTER": "TEXT",
    "STRING": "TEXT",
    "CLOB": "TEXT",
    "FLOAT": "FLOAT",
    "REAL": "FLOAT",
    "DOUBLE": "FLOAT",
    "NUMERIC": "FLOAT",
    "DECIMAL": "FLOAT",
    "BOOL": "BOOL",
    "BOOLEAN": "BOOL",
}


class Parser:
    __slots__ = ("tokens", "pos")

    def __init__(self, tokens: list[Token]) -> None:
        self.tokens = tokens
        self.pos = 0

    def cur(self) -> Token:
        return self.tokens[self.pos]

    def advance(self) -> Token:
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def match_kw(self, kw: str) -> bool:
        tok = self.tokens[self.pos]
        if tok.kind == "KW" and tok.upper == kw:
            self.pos += 1
            return True
        return False

    def expect_kw(self, kw: str) -> Token:
        tok = self.tokens[self.pos]
        if tok.kind == "KW" and tok.upper == kw:
            self.pos += 1
            return tok
        raise SyntaxErrorDB(f"Expected keyword {kw}, got {tok.value!r} at pos {tok.pos}")

    def match_op(self, op: str) -> bool:
        tok = self.tokens[self.pos]
        if tok.kind == "OP" and tok.value == op:
            self.pos += 1
            return True
        return False

    def expect_op(self, op: str) -> Token:
        tok = self.tokens[self.pos]
        if tok.kind == "OP" and tok.value == op:
            self.pos += 1
            return tok
        raise SyntaxErrorDB(f"Expected {op!r}, got {tok.value!r} at pos {tok.pos}")

    def parse_ident(self, preserve_quoted_case: bool = False) -> str:
        tok = self.tokens[self.pos]
        if tok.kind == "IDENT":
            self.pos += 1
            return tok.value  # already lowercase
        if tok.kind == "QIDENT":
            self.pos += 1
            return tok.value if preserve_quoted_case else tok.value.lower()
        if tok.kind == "KW" and tok.upper in _SOFT_IDENT_KWS:
            self.pos += 1
            return tok.value.lower()
        raise SyntaxErrorDB(f"Expected identifier, got {tok.value!r} at pos {tok.pos}")

    # --- Top-level Statement Dispatch ---

    def parse_all(self) -> list[Stmt]:
        stmts: list[Stmt] = []
        while self.match_op(";"):
            pass
        if self.cur().kind == "EOF":
            raise SyntaxErrorDB("Empty SQL statement")

        while self.cur().kind != "EOF":
            stmts.append(self.parse_stmt())
            if self.cur().kind == "EOF":
                break
            self.expect_op(";")
            while self.match_op(";"):
                pass

        if not stmts:
            raise SyntaxErrorDB("Empty SQL statement")
        return stmts

    def parse_stmt(self) -> Stmt:
        tok = self.cur()
        if tok.kind != "KW":
            raise SyntaxErrorDB(f"Unexpected token {tok.value!r} at start of statement")
        kw = tok.upper
        if kw == "SELECT":
            return self.parse_select()
        if kw == "INSERT":
            return self.parse_insert()
        if kw == "UPDATE":
            return self.parse_update()
        if kw == "DELETE":
            return self.parse_delete()
        if kw == "CREATE":
            return self.parse_create()
        if kw == "DROP":
            return self.parse_drop()
        if kw == "BEGIN" or kw == "START":
            return self.parse_begin()
        if kw == "COMMIT" or kw == "END":
            return self.parse_commit()
        if kw == "ROLLBACK":
            return self.parse_rollback()
        if kw == "SAVEPOINT":
            return self.parse_savepoint()
        if kw == "RELEASE":
            return self.parse_release()
        if kw == "SET":
            return self.parse_set_transaction()
        raise SyntaxErrorDB(f"Unsupported SQL statement starting with {tok.value!r}")

    # --- Transaction & Savepoint Statements ---

    def parse_begin(self) -> BeginStmt:
        start_tok = self.advance()  # BEGIN or START
        if start_tok.upper == "START":
            self.expect_kw("TRANSACTION")
        else:
            if not self.match_kw("TRANSACTION"):
                self.match_kw("WORK")

        iso = "SNAPSHOT"
        if self.match_kw("ISOLATION"):
            self.expect_kw("LEVEL")
            iso = self._parse_isolation_level()
        elif self.match_kw("SERIALIZABLE"):
            iso = "SERIALIZABLE"
        elif self.match_kw("SNAPSHOT"):
            iso = "SNAPSHOT"
        return BeginStmt(isolation_level=iso)

    def parse_set_transaction(self) -> SetTransactionStmt:
        self.expect_kw("SET")
        self.expect_kw("TRANSACTION")
        self.expect_kw("ISOLATION")
        self.expect_kw("LEVEL")
        iso = self._parse_isolation_level()
        return SetTransactionStmt(isolation_level=iso)

    def _parse_isolation_level(self) -> str:
        if self.match_kw("SERIALIZABLE"):
            return "SERIALIZABLE"
        if self.match_kw("SNAPSHOT"):
            return "SNAPSHOT"
        if self.match_kw("REPEATABLE"):
            self.expect_kw("READ")
            return "SNAPSHOT"
        if self.match_kw("READ"):
            self.expect_kw("COMMITTED")
            return "SNAPSHOT"
        tok = self.cur()
        raise SyntaxErrorDB(f"Unsupported isolation level {tok.value!r}")

    def parse_commit(self) -> CommitStmt:
        self.advance()  # COMMIT or END
        if not self.match_kw("TRANSACTION"):
            self.match_kw("WORK")
        return CommitStmt()

    def parse_rollback(self) -> RollbackStmt:
        self.expect_kw("ROLLBACK")
        if not self.match_kw("TRANSACTION"):
            self.match_kw("WORK")
        if self.match_kw("TO"):
            self.match_kw("SAVEPOINT")
            sp_name = self.parse_ident()
            return RollbackStmt(savepoint=sp_name)
        return RollbackStmt(savepoint=None)

    def parse_savepoint(self) -> SavepointStmt:
        self.expect_kw("SAVEPOINT")
        name = self.parse_ident()
        return SavepointStmt(name=name)

    def parse_release(self) -> ReleaseSavepointStmt:
        self.expect_kw("RELEASE")
        self.match_kw("SAVEPOINT")
        name = self.parse_ident()
        return ReleaseSavepointStmt(name=name)

    # --- DDL Statements ---

    def parse_create(self) -> Stmt:
        self.expect_kw("CREATE")
        if self.match_kw("TABLE"):
            return self._parse_create_table()
        unique = self.match_kw("UNIQUE")
        if self.match_kw("INDEX"):
            return self._parse_create_index(unique=unique)
        raise SyntaxErrorDB(f"Expected TABLE or INDEX after CREATE, got {self.cur().value!r}")

    def _parse_create_table(self) -> CreateTableStmt:
        if_not_exists = False
        if self.match_kw("IF"):
            self.expect_kw("NOT")
            self.expect_kw("EXISTS")
            if_not_exists = True

        table = self.parse_ident()
        self.expect_op("(")
        if self.match_op(")"):
            raise SyntaxErrorDB("CREATE TABLE requires at least one column")

        columns: list[ColumnDef] = []
        col_names_seen: set[str] = set()
        pk_columns: list[str] = []

        while True:
            # Optional CONSTRAINT <name>
            if self.cur().kind == "IDENT" and self.cur().upper == "CONSTRAINT":
                self.advance()
                self.parse_ident()

            if self.match_kw("PRIMARY"):
                self.expect_kw("KEY")
                self.expect_op("(")
                if pk_columns:
                    raise DatabaseError("Multiple PRIMARY KEY definitions in CREATE TABLE")
                while True:
                    pk_col = self.parse_ident()
                    pk_columns.append(pk_col)
                    if not self.match_op(","):
                        break
                self.expect_op(")")
            elif self.match_kw("UNIQUE"):
                self.expect_op("(")
                ucols: list[str] = []
                while True:
                    ucols.append(self.parse_ident())
                    if not self.match_op(","):
                        break
                self.expect_op(")")
                if len(ucols) == 1:
                    for cdef in columns:
                        if cdef.name == ucols[0]:
                            cdef.unique = True
            else:
                cname = self.parse_ident()
                if cname in col_names_seen:
                    raise DatabaseError(f"Duplicate column name: {cname}")
                col_names_seen.add(cname)

                type_tok = self.cur()
                if type_tok.kind not in ("IDENT", "KW"):
                    raise SyntaxErrorDB(f"Expected column type for {cname}, got {type_tok.value!r}")
                t_up = type_tok.upper
                if t_up not in _TYPE_MAP:
                    raise SyntaxErrorDB(f"Unsupported column type {type_tok.value!r}")
                self.advance()
                if t_up == "DOUBLE" and self.cur().upper == "PRECISION":
                    self.advance()
                if t_up == "CHARACTER" and self.cur().upper == "VARYING":
                    self.advance()
                col_type = _TYPE_MAP[t_up]

                # Optional type parameters like VARCHAR(50) or DECIMAL(10, 2)
                if self.match_op("("):
                    self.parse_expr()
                    if self.match_op(","):
                        self.parse_expr()
                    self.expect_op(")")

                is_pk = False
                is_not_null = False
                is_unique = False
                has_default = False
                default_val = None

                while True:
                    if self.match_kw("PRIMARY"):
                        self.expect_kw("KEY")
                        if pk_columns or is_pk:
                            raise DatabaseError("Multiple PRIMARY KEY definitions in CREATE TABLE")
                        is_pk = True
                        is_not_null = True
                        pk_columns.append(cname)
                    elif self.match_kw("NOT"):
                        self.expect_kw("NULL")
                        is_not_null = True
                    elif self.match_kw("NULL"):
                        pass
                    elif self.match_kw("UNIQUE"):
                        is_unique = True
                    elif self.match_kw("DEFAULT"):
                        def_expr = self.parse_primary_or_unary()
                        if not isinstance(def_expr, Literal):
                            if isinstance(def_expr, UnaryOp) and isinstance(def_expr.operand, Literal):
                                val = def_expr.operand.value
                                default_val = -val if def_expr.op == "-" else val
                            else:
                                raise SyntaxErrorDB("DEFAULT must be a constant literal")
                        else:
                            default_val = def_expr.value
                        has_default = True
                    else:
                        break

                columns.append(
                    ColumnDef(
                        name=cname,
                        col_type=col_type,
                        primary_key=is_pk,
                        not_null=is_not_null,
                        unique=is_unique,
                        default=default_val,
                        has_default=has_default,
                    )
                )

            if not self.match_op(","):
                break

        self.expect_op(")")

        if pk_columns:
            col_map = {c.name: c for c in columns}
            for pkc in pk_columns:
                if pkc not in col_map:
                    raise DatabaseError(f"PRIMARY KEY column {pkc!r} does not exist in table {table}")
                col_map[pkc].primary_key = True
                col_map[pkc].not_null = True

        return CreateTableStmt(
            table=table,
            columns=columns,
            pk_columns=pk_columns,
            if_not_exists=if_not_exists,
        )

    def _parse_create_index(self, unique: bool = False) -> CreateIndexStmt:
        if_not_exists = False
        if self.match_kw("IF"):
            self.expect_kw("NOT")
            self.expect_kw("EXISTS")
            if_not_exists = True

        idx_name = self.parse_ident()
        self.expect_kw("ON")
        table = self.parse_ident()
        self.expect_op("(")
        cols: list[str] = []
        while True:
            cols.append(self.parse_ident())
            if not self.match_op(","):
                break
        self.expect_op(")")
        return CreateIndexStmt(
            name=idx_name,
            table=table,
            columns=cols,
            unique=unique,
            if_not_exists=if_not_exists,
        )

    def parse_drop(self) -> Stmt:
        self.expect_kw("DROP")
        if self.match_kw("TABLE"):
            if_exists = False
            if self.match_kw("IF"):
                self.expect_kw("EXISTS")
                if_exists = True
            tname = self.parse_ident()
            return DropTableStmt(table=tname, if_exists=if_exists)
        if self.match_kw("INDEX"):
            if_exists = False
            if self.match_kw("IF"):
                self.expect_kw("EXISTS")
                if_exists = True
            iname = self.parse_ident()
            return DropIndexStmt(name=iname, if_exists=if_exists)
        raise SyntaxErrorDB(f"Expected TABLE or INDEX after DROP, got {self.cur().value!r}")

    # --- DML Statements ---

    def parse_insert(self) -> InsertStmt:
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        table = self.parse_ident()

        columns: list[str] | None = None
        if self.match_op("("):
            columns = []
            while True:
                columns.append(self.parse_ident())
                if not self.match_op(","):
                    break
            self.expect_op(")")

        self.expect_kw("VALUES")
        values_list: list[list[Expr]] = []
        while True:
            self.expect_op("(")
            row_exprs: list[Expr] = []
            if self.match_op(")"):
                raise SyntaxErrorDB("VALUES tuple cannot be empty")
            while True:
                row_exprs.append(self.parse_expr())
                if not self.match_op(","):
                    break
            self.expect_op(")")
            values_list.append(row_exprs)
            if not self.match_op(","):
                break

        return InsertStmt(table=table, columns=columns, values_list=values_list)

    def parse_update(self) -> UpdateStmt:
        self.expect_kw("UPDATE")
        table = self.parse_ident()
        alias: str | None = None
        if self.match_kw("AS"):
            alias = self.parse_ident()
        elif self.cur().kind in ("IDENT", "QIDENT"):
            alias = self.parse_ident()

        self.expect_kw("SET")
        assignments: list[tuple[str, Expr]] = []
        while True:
            col = self.parse_ident()
            if self.match_op("."):
                # Allow qualified table.col = expr in SET
                col = self.parse_ident()
            self.expect_op("=")
            val_expr = self.parse_expr()
            assignments.append((col, val_expr))
            if not self.match_op(","):
                break

        where: Expr | None = None
        if self.match_kw("WHERE"):
            where = self.parse_expr()

        return UpdateStmt(table=table, alias=alias, assignments=assignments, where=where)

    def parse_delete(self) -> DeleteStmt:
        self.expect_kw("DELETE")
        self.expect_kw("FROM")
        table = self.parse_ident()
        alias: str | None = None
        if self.match_kw("AS"):
            alias = self.parse_ident()
        elif self.cur().kind in ("IDENT", "QIDENT"):
            alias = self.parse_ident()

        where: Expr | None = None
        if self.match_kw("WHERE"):
            where = self.parse_expr()

        return DeleteStmt(table=table, alias=alias, where=where)

    def parse_select(self) -> SelectStmt:
        self.expect_kw("SELECT")
        distinct = False
        if self.match_kw("DISTINCT"):
            distinct = True
        else:
            self.match_kw("ALL")

        items: list[SelectItem] = []
        while True:
            if self.match_op("*"):
                items.append(SelectItem(expr=StarExpr(None), alias=None, default_label="*"))
            else:
                start_idx = self.pos
                expr = self.parse_expr()
                end_idx = self.pos
                alias: str | None = None
                if not isinstance(expr, StarExpr):
                    if self.match_kw("AS"):
                        alias = self.parse_ident(preserve_quoted_case=True)
                    elif self.cur().kind in ("IDENT", "QIDENT"):
                        alias = self.parse_ident(preserve_quoted_case=True)

                default_label = self._derive_label(expr, start_idx, end_idx)
                items.append(SelectItem(expr=expr, alias=alias, default_label=default_label))

            if not self.match_op(","):
                break

        from_table: TableRef | None = None
        joins: list[JoinClause] = []
        if self.match_kw("FROM"):
            from_table = self._parse_table_ref()
            while True:
                if self.match_op(","):
                    tref = self._parse_table_ref()
                    joins.append(JoinClause(join_type="CROSS", table=tref, on_expr=None))
                elif self.match_kw("CROSS"):
                    self.expect_kw("JOIN")
                    tref = self._parse_table_ref()
                    joins.append(JoinClause(join_type="CROSS", table=tref, on_expr=None))
                elif self.match_kw("LEFT"):
                    self.match_kw("OUTER")
                    self.expect_kw("JOIN")
                    tref = self._parse_table_ref()
                    self.expect_kw("ON")
                    on_expr = self.parse_expr()
                    joins.append(JoinClause(join_type="LEFT", table=tref, on_expr=on_expr))
                elif self.match_kw("INNER"):
                    self.expect_kw("JOIN")
                    tref = self._parse_table_ref()
                    self.expect_kw("ON")
                    on_expr = self.parse_expr()
                    joins.append(JoinClause(join_type="INNER", table=tref, on_expr=on_expr))
                elif self.match_kw("JOIN"):
                    tref = self._parse_table_ref()
                    on_expr: Expr | None = None
                    if self.match_kw("ON"):
                        on_expr = self.parse_expr()
                    joins.append(
                        JoinClause(
                            join_type="INNER" if on_expr is not None else "CROSS",
                            table=tref,
                            on_expr=on_expr,
                        )
                    )
                else:
                    break

        where: Expr | None = None
        if self.match_kw("WHERE"):
            where = self.parse_expr()

        group_by: list[Expr] = []
        if self.match_kw("GROUP"):
            self.expect_kw("BY")
            while True:
                group_by.append(self.parse_expr())
                if not self.match_op(","):
                    break

        having: Expr | None = None
        if self.match_kw("HAVING"):
            having = self.parse_expr()

        order_by: list[OrderByItem] = []
        if self.match_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                ob_expr = self.parse_expr()
                desc = False
                if self.match_kw("DESC"):
                    desc = True
                else:
                    self.match_kw("ASC")
                nulls_first: bool | None = None
                if self.match_kw("NULLS"):
                    if self.match_kw("FIRST"):
                        nulls_first = True
                    elif self.match_kw("LAST"):
                        nulls_first = False
                    else:
                        raise SyntaxErrorDB("Expected FIRST or LAST after NULLS")
                order_by.append(OrderByItem(expr=ob_expr, desc=desc, nulls_first=nulls_first))
                if not self.match_op(","):
                    break

        limit: Expr | None = None
        offset: Expr | None = None
        if self.match_kw("LIMIT"):
            limit = self.parse_expr()
            if self.match_kw("OFFSET"):
                offset = self.parse_expr()
        elif self.match_kw("OFFSET"):
            offset = self.parse_expr()
            if self.match_kw("LIMIT"):
                limit = self.parse_expr()

        for_update = False
        if self.match_kw("FOR"):
            self.expect_kw("UPDATE")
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

    def _parse_table_ref(self) -> TableRef:
        tname = self.parse_ident()
        alias: str | None = None
        if self.match_kw("AS"):
            alias = self.parse_ident()
        elif self.cur().kind in ("IDENT", "QIDENT"):
            alias = self.parse_ident()
        return TableRef(name=tname, alias=alias)

    def _derive_label(self, expr: Expr, start_idx: int, end_idx: int) -> str:
        if isinstance(expr, ColumnRef):
            return expr.column
        if isinstance(expr, AggCall):
            if expr.arg is None:
                return f"{expr.name.lower()}(*)"
            if isinstance(expr, AggCall) and isinstance(expr.arg, ColumnRef):
                prefix = "distinct " if expr.distinct else ""
                return f"{expr.name.lower()}({prefix}{expr.arg.column})"
            return expr.name.lower()
        parts = [self.tokens[i].value.lower() for i in range(start_idx, end_idx)]
        return "".join(parts) or "?column?"

    # --- Expressions (Recursive Descent Precedence Climbing) ---

    def parse_expr(self) -> Expr:
        return self.parse_or()

    def parse_or(self) -> Expr:
        left = self.parse_and()
        while self.match_kw("OR"):
            right = self.parse_and()
            left = BinaryOp("OR", left, right)
        return left

    def parse_and(self) -> Expr:
        left = self.parse_not()
        while self.match_kw("AND"):
            right = self.parse_not()
            left = BinaryOp("AND", left, right)
        return left

    def parse_not(self) -> Expr:
        if self.match_kw("NOT"):
            return UnaryOp("NOT", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self) -> Expr:
        left = self.parse_additive()

        while True:
            tok = self.cur()
            # Standard comparison operators
            if tok.kind == "OP" and tok.value in ("=", "!=", "<", "<=", ">", ">="):
                self.pos += 1
                right = self.parse_additive()
                left = BinaryOp(tok.value, left, right)
                continue

            # IS [NOT] NULL / TRUE / FALSE / UNKNOWN
            if self.match_kw("IS"):
                neg = self.match_kw("NOT")
                if self.match_kw("NULL"):
                    left = IsNullExpr(left, negated=neg)
                elif self.match_kw("TRUE"):
                    left = IsTruthExpr(left, truth=True, negated=neg)
                elif self.match_kw("FALSE"):
                    left = IsTruthExpr(left, truth=False, negated=neg)
                elif self.match_kw("UNKNOWN"):
                    left = IsTruthExpr(left, truth=None, negated=neg)
                else:
                    raise SyntaxErrorDB(f"Expected NULL/TRUE/FALSE/UNKNOWN after IS, got {self.cur().value!r}")
                continue

            # Negated predicates: NOT IN, NOT BETWEEN, NOT LIKE, NOT ILIKE
            if tok.kind == "KW" and tok.upper == "NOT":
                nxt = self.tokens[self.pos + 1] if self.pos + 1 < len(self.tokens) else tok
                if nxt.kind == "KW" and nxt.upper in ("IN", "BETWEEN", "LIKE", "ILIKE"):
                    self.pos += 1  # consume NOT
                    left = self._parse_predicate_tail(left, negated=True)
                    continue

            if tok.kind == "KW" and tok.upper in ("IN", "BETWEEN", "LIKE", "ILIKE"):
                left = self._parse_predicate_tail(left, negated=False)
                continue

            break

        return left

    def _parse_predicate_tail(self, left: Expr, negated: bool) -> Expr:
        if self.match_kw("IN"):
            self.expect_op("(")
            if self.cur().kind == "KW" and self.cur().upper == "SELECT":
                subq = self.parse_select()
                self.expect_op(")")
                return InSubqueryExpr(left, subq, negated=negated)
            items: list[Expr] = []
            if not self.match_op(")"):
                while True:
                    items.append(self.parse_expr())
                    if not self.match_op(","):
                        break
                self.expect_op(")")
            return InExpr(left, items, negated=negated)

        if self.match_kw("BETWEEN"):
            low = self.parse_additive()
            self.expect_kw("AND")
            high = self.parse_additive()
            return BetweenExpr(left, low, high, negated=negated)

        if self.match_kw("LIKE"):
            pat = self.parse_additive()
            return LikeExpr(left, pat, negated=negated, case_insensitive=False)

        if self.match_kw("ILIKE"):
            pat = self.parse_additive()
            return LikeExpr(left, pat, negated=negated, case_insensitive=True)

        raise SyntaxErrorDB(f"Unexpected predicate token {self.cur().value!r}")

    def parse_additive(self) -> Expr:
        left = self.parse_multiplicative()
        while True:
            tok = self.cur()
            if tok.kind == "OP" and tok.value in ("+", "-", "||"):
                self.pos += 1
                right = self.parse_multiplicative()
                left = BinaryOp(tok.value, left, right)
            else:
                break
        return left

    def parse_multiplicative(self) -> Expr:
        left = self.parse_primary_or_unary()
        while True:
            tok = self.cur()
            if tok.kind == "OP" and tok.value in ("*", "/", "%"):
                self.pos += 1
                right = self.parse_primary_or_unary()
                left = BinaryOp(tok.value, left, right)
            else:
                break
        return left

    def parse_primary_or_unary(self) -> Expr:
        tok = self.cur()
        if tok.kind == "OP" and tok.value in ("+", "-"):
            self.pos += 1
            operand = self.parse_primary_or_unary()
            if isinstance(operand, Literal) and isinstance(operand.value, (int, float)) and not isinstance(operand.value, bool):
                return Literal(-operand.value if tok.value == "-" else operand.value)
            return UnaryOp(tok.value, operand)
        return self.parse_primary()

    def parse_primary(self) -> Expr:
        tok = self.cur()

        if tok.kind == "INT":
            self.pos += 1
            return Literal(int(tok.value))

        if tok.kind == "FLOAT":
            self.pos += 1
            return Literal(float(tok.value))

        if tok.kind == "STRING":
            self.pos += 1
            return Literal(tok.value)

        if tok.kind == "KW":
            up = tok.upper
            if up == "NULL":
                self.pos += 1
                return Literal(None)
            if up == "TRUE":
                self.pos += 1
                return Literal(True)
            if up == "FALSE":
                self.pos += 1
                return Literal(False)
            if up == "CASE":
                return self._parse_case()

        if tok.kind == "OP" and tok.value == "(":
            self.pos += 1
            inner = self.parse_expr()
            self.expect_op(")")
            return inner

        if tok.kind in ("IDENT", "QIDENT") or (tok.kind == "KW" and tok.upper in _SOFT_IDENT_KWS):
            name_up = tok.upper
            ident = self.parse_ident()

            # Function or aggregate call
            if self.match_op("("):
                if name_up in _AGG_FUNCS:
                    if self.match_op("*"):
                        if name_up != "COUNT":
                            raise SyntaxErrorDB(f"{name_up}(*) is not valid")
                        self.expect_op(")")
                        return AggCall(name=name_up, arg=None, distinct=False)
                    distinct = False
                    if self.match_kw("DISTINCT"):
                        distinct = True
                    else:
                        self.match_kw("ALL")
                    arg = self.parse_expr()
                    self.expect_op(")")
                    return AggCall(name=name_up, arg=arg, distinct=distinct)

                args: list[Expr] = []
                if not self.match_op(")"):
                    while True:
                        args.append(self.parse_expr())
                        if not self.match_op(","):
                            break
                    self.expect_op(")")
                return FuncCall(name=name_up, args=args)

            # Qualified identifier table.col or table.*
            if self.match_op("."):
                if self.match_op("*"):
                    return StarExpr(table=ident)
                col = self.parse_ident()
                return ColumnRef(table=ident, column=col)

            return ColumnRef(table=None, column=ident)

        raise SyntaxErrorDB(f"Unexpected token {tok.value!r} at position {tok.pos}")

    def _parse_case(self) -> CaseExpr:
        self.expect_kw("CASE")
        operand: Expr | None = None
        if not (self.cur().kind == "KW" and self.cur().upper == "WHEN"):
            operand = self.parse_expr()

        whens: list[tuple[Expr, Expr]] = []
        while self.match_kw("WHEN"):
            cond = self.parse_expr()
            self.expect_kw("THEN")
            res = self.parse_expr()
            whens.append((cond, res))

        if not whens:
            raise SyntaxErrorDB("CASE expression requires at least one WHEN clause")

        else_expr: Expr | None = None
        if self.match_kw("ELSE"):
            else_expr = self.parse_expr()

        self.expect_kw("END")
        return CaseExpr(operand=operand, whens=whens, else_expr=else_expr)


@lru_cache(maxsize=2048)
def parse_sql(sql: str) -> tuple[Stmt, ...]:
    tokens = tokenize(sql)
    parser = Parser(tokens)
    return tuple(parser.parse_all())
