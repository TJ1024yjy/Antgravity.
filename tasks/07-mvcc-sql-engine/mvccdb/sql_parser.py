from __future__ import annotations

import re

from mvccdb.errors import SyntaxErrorDB

_TOKEN_RE = re.compile(
    r"'(?:''|[^'])*'|[A-Za-z_][A-Za-z0-9_]*|\d+(?:\.\d+)?|"
    r"<=|>=|<>|!=|[,()*=+\-/<>.%;]"
)


def tokenize(sql: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    for raw in _TOKEN_RE.findall(sql):
        if raw[0].isalpha() or raw == "_":
            tokens.append(("word", raw))
        elif raw[0].isdigit():
            tokens.append(("number", raw))
        else:
            tokens.append(("op", raw))
    return tokens


class Parser:
    def __init__(self, sql: str):
        self.sql = sql
        self.tokens = tokenize(sql)
        self.pos = 0

    def peek(self, offset: int = 0) -> str | None:
        index = self.pos + offset
        if index >= len(self.tokens):
            return None
        return self.tokens[index][1]

    def next(self) -> str:
        if self.pos >= len(self.tokens):
            raise SyntaxErrorDB(f"Unexpected end of SQL: {self.sql}")
        value = self.tokens[self.pos][1]
        self.pos += 1
        return value

    def is_kw(self, value: str) -> bool:
        current = self.peek()
        return current is not None and current.upper() == value.upper()

    def expect(self, value: str) -> str:
        if not self.is_kw(value):
            raise SyntaxErrorDB(f"Expected {value}, got {self.peek()} in {self.sql}")
        return self.next()

    def expect_identifier(self) -> str:
        value = self.next()
        if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", value):
            raise SyntaxErrorDB(f"Invalid identifier {value}")
        return value.lower()

    def parse_statement(self) -> dict:
        if not self.tokens:
            raise SyntaxErrorDB("Empty SQL")
        keyword = self.peek().upper()
        if keyword == "CREATE":
            return self.parse_create()
        if keyword == "INSERT":
            return self.parse_insert()
        if keyword == "SELECT":
            return self.parse_select()
        if keyword == "UPDATE":
            return self.parse_update()
        if keyword == "DELETE":
            return self.parse_delete()
        if keyword in {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"}:
            return self.parse_transaction()
        raise SyntaxErrorDB(f"Unsupported statement: {self.sql}")

    def parse_create(self) -> dict:
        self.expect("CREATE")
        if self.is_kw("INDEX") or (self.is_kw("UNIQUE") and self.peek(1) and self.peek(1).upper() == "INDEX"):
            if self.is_kw("UNIQUE"):
                self.next()
            self.expect("INDEX")
            name = self.expect_identifier()
            self.expect("ON")
            table = self.expect_identifier()
            self.expect("(")
            column = self.expect_identifier()
            self.expect(")")
            return {"type": "create_index", "name": name, "table": table, "column": column}

        self.expect("TABLE")
        name = self.expect_identifier()
        self.expect("(")
        columns = []
        pk = None
        while not self.is_kw(")"):
            first = self.peek().upper()
            if first == "PRIMARY":
                self.expect("PRIMARY")
                self.expect("KEY")
                self.expect("(")
                pk = self.expect_identifier()
                self.expect(")")
            else:
                col_name = self.expect_identifier()
                col_type = self.next().upper()
                if col_type in {"INTEGER"}:
                    col_type = "INT"
                not_null = False
                col_pk = False
                while self.peek() is not None and not self.is_kw(",") and not self.is_kw(")"):
                    modifier = self.next().upper()
                    if modifier == "NOT":
                        self.expect("NULL")
                        not_null = True
                    elif modifier == "PRIMARY":
                        self.expect("KEY")
                        col_pk = True
                        pk = col_name
                columns.append({
                    "name": col_name,
                    "type": col_type,
                    "not_null": not_null or col_pk,
                    "pk": col_pk,
                })
            if self.is_kw(","):
                self.next()
        self.expect(")")
        return {"type": "create_table", "name": name, "columns": columns, "pk": pk}

    def parse_insert(self) -> dict:
        self.expect("INSERT")
        self.expect("INTO")
        table = self.expect_identifier()
        columns = None
        if self.is_kw("("):
            self.expect("(")
            columns = []
            while not self.is_kw(")"):
                columns.append(self.expect_identifier())
                if self.is_kw(","):
                    self.next()
            self.expect(")")
        self.expect("VALUES")
        rows = []
        while True:
            self.expect("(")
            values = []
            while not self.is_kw(")"):
                values.append(self.parse_expr())
                if self.is_kw(","):
                    self.next()
            self.expect(")")
            rows.append(values)
            if self.is_kw(","):
                self.next()
                continue
            break
        return {"type": "insert", "table": table, "columns": columns, "rows": rows}

    def parse_select(self) -> dict:
        self.expect("SELECT")
        distinct = False
        if self.is_kw("DISTINCT"):
            distinct = True
            self.next()

        select_items = []
        while True:
            expr = self.parse_expr()
            alias = None
            if self.is_kw("AS"):
                self.next()
                alias = self.expect_identifier()
            elif self.peek() and re.match(r"^[A-Za-z_]\w*$", self.peek() or "") and self.peek().upper() not in CLAUSE_KEYWORDS:
                alias = self.expect_identifier()
            select_items.append((expr, alias))
            if self.is_kw(","):
                self.next()
            else:
                break

        self.expect("FROM")
        tables = [self.parse_table_ref()]
        joins = []
        while self.peek() and self.peek().upper() in {"INNER", "LEFT", "JOIN"}:
            join_type = "inner"
            if self.is_kw("INNER"):
                self.next()
            elif self.is_kw("LEFT"):
                join_type = "left"
                self.next()
                if self.is_kw("OUTER"):
                    self.next()
            self.expect("JOIN")
            right = self.parse_table_ref()
            self.expect("ON")
            on = self.parse_expr()
            joins.append({"type": join_type, "right": right, "on": on})

        statement = {
            "type": "select",
            "distinct": distinct,
            "items": select_items,
            "from": tables[0],
            "joins": joins,
            "where": None,
            "group_by": [],
            "having": None,
            "order_by": [],
            "limit": None,
            "offset": 0,
            "for_update": False,
        }

        while self.peek() is not None:
            keyword = self.peek().upper()
            if keyword == "WHERE":
                self.next()
                statement["where"] = self.parse_expr(stop=CLAUSE_KEYWORDS)
            elif keyword == "GROUP":
                self.next()
                self.expect("BY")
                while True:
                    statement["group_by"].append(self.parse_expr(stop={"HAVING", "ORDER", "LIMIT", "OFFSET", "FOR"}))
                    if self.is_kw(","):
                        self.next()
                    else:
                        break
            elif keyword == "HAVING":
                self.next()
                statement["having"] = self.parse_expr(stop=CLAUSE_KEYWORDS)
            elif keyword == "ORDER":
                self.next()
                self.expect("BY")
                while True:
                    expr = self.parse_expr(stop={"ASC", "DESC", "LIMIT", "OFFSET", "FOR"})
                    direction = "asc"
                    if self.is_kw("ASC"):
                        self.next()
                    elif self.is_kw("DESC"):
                        direction = "desc"
                        self.next()
                    statement["order_by"].append((expr, direction))
                    if self.is_kw(","):
                        self.next()
                    else:
                        break
            elif keyword == "LIMIT":
                self.next()
                statement["limit"] = int(self.next())
            elif keyword == "OFFSET":
                self.next()
                statement["offset"] = int(self.next())
            elif keyword == "FOR":
                self.next()
                self.expect("UPDATE")
                statement["for_update"] = True
            else:
                raise SyntaxErrorDB(f"Unexpected SELECT clause {keyword}")

        return statement

    def parse_table_ref(self) -> dict:
        name = self.expect_identifier()
        alias = name
        if self.is_kw("AS"):
            self.next()
            alias = self.expect_identifier()
        elif self.peek() and re.match(r"^[A-Za-z_]\w*$", self.peek() or "") and self.peek().upper() not in CLAUSE_KEYWORDS:
            alias = self.expect_identifier()
        return {"table": name, "alias": alias}

    def parse_update(self) -> dict:
        self.expect("UPDATE")
        table = self.expect_identifier()
        self.expect("SET")
        assignments = []
        while True:
            column = self.expect_identifier()
            self.expect("=")
            value = self.parse_expr(stop={"WHERE", ","})
            assignments.append((column, value))
            if self.is_kw(","):
                self.next()
            else:
                break
        where = None
        if self.is_kw("WHERE"):
            self.next()
            where = self.parse_expr(stop=set())
        return {"type": "update", "table": table, "set": assignments, "where": where}

    def parse_delete(self) -> dict:
        self.expect("DELETE")
        self.expect("FROM")
        table = self.expect_identifier()
        where = None
        if self.is_kw("WHERE"):
            self.next()
            where = self.parse_expr(stop=set())
        return {"type": "delete", "table": table, "where": where}

    def parse_transaction(self) -> dict:
        first = self.next().upper()
        if first == "BEGIN":
            isolation = "snapshot"
            if self.is_kw("ISOLATION"):
                self.next()
                self.expect("LEVEL")
                level = self.next().upper()
                isolation = "serializable" if level.startswith("SERIALIZABLE") else "snapshot"
            elif self.is_kw("TRANSACTION"):
                self.next()
                if self.is_kw("ISOLATION"):
                    self.next()
                    self.expect("LEVEL")
                    level = self.next().upper()
                    isolation = "serializable" if level.startswith("SERIALIZABLE") else "snapshot"
            return {"type": "begin", "isolation": isolation}
        if first == "COMMIT":
            return {"type": "commit"}
        if first == "ROLLBACK":
            if self.is_kw("TO"):
                self.next()
                if self.is_kw("SAVEPOINT"):
                    self.next()
                name = self.expect_identifier()
                return {"type": "rollback_to", "name": name}
            return {"type": "rollback"}
        if first == "SAVEPOINT":
            return {"type": "savepoint", "name": self.expect_identifier()}
        if first == "RELEASE":
            if self.is_kw("SAVEPOINT"):
                self.next()
            return {"type": "release", "name": self.expect_identifier()}
        raise SyntaxErrorDB("invalid transaction statement")

    def parse_expr(self, stop: set[str] | None = None):
        return self.parse_or(stop or set())

    def parse_or(self, stop: set[str]):
        left = self.parse_and(stop)
        while self.is_kw("OR") and "OR" not in stop:
            self.next()
            right = self.parse_and(stop)
            left = ("bin", "OR", left, right)
        return left

    def parse_and(self, stop: set[str]):
        left = self.parse_not(stop)
        while self.is_kw("AND") and "AND" not in stop:
            self.next()
            right = self.parse_not(stop)
            left = ("bin", "AND", left, right)
        return left

    def parse_not(self, stop: set[str]):
        if self.is_kw("NOT") and "NOT" not in stop:
            self.next()
            return ("not", self.parse_not(stop))
        return self.parse_comparison(stop)

    def parse_comparison(self, stop: set[str]):
        left = self.parse_additive(stop)
        current = self.peek()
        if (
            current is None
            or current.upper() in stop
            or current.upper() in CLAUSE_KEYWORDS
            or current in {",", ")", ";"}
        ):
            return left

        if self.is_kw("IS"):
            self.next()
            negated = False
            if self.is_kw("NOT"):
                negated = True
                self.next()
            self.expect("NULL")
            return ("isnull", left, negated)

        if self.is_kw("IN"):
            self.next()
            self.expect("(")
            values = []
            if not self.is_kw(")"):
                while True:
                    values.append(self.parse_expr())
                    if self.is_kw(","):
                        self.next()
                    else:
                        break
            self.expect(")")
            return ("in", left, values, False)

        if self.is_kw("NOT") and self.peek(1) and self.peek(1).upper() == "IN":
            self.next()
            self.next()
            self.expect("(")
            values = []
            while not self.is_kw(")"):
                values.append(self.parse_expr())
                if self.is_kw(","):
                    self.next()
            self.expect(")")
            return ("in", left, values, True)

        if self.is_kw("BETWEEN"):
            self.next()
            low = self.parse_additive(stop | {"AND"})
            self.expect("AND")
            high = self.parse_additive(stop)
            return ("between", left, low, high)

        if self.is_kw("LIKE"):
            self.next()
            pattern = self.parse_additive(stop)
            return ("like", left, pattern)

        op = self.next()
        if op not in {"=", "!=", "<>", "<", "<=", ">", ">="}:
            raise SyntaxErrorDB(f"Unsupported operator {op}")
        right = self.parse_additive(stop)
        return ("bin", op, left, right)

    def parse_additive(self, stop: set[str]):
        left = self.parse_multiplicative(stop)
        while self.peek() in {"+", "-"} and self.peek() not in stop:
            op = self.next()
            right = self.parse_multiplicative(stop)
            left = ("bin", op, left, right)
        return left

    def parse_multiplicative(self, stop: set[str]):
        left = self.parse_primary(stop)
        while self.peek() in {"*", "/"} and self.peek() not in stop:
            op = self.next()
            right = self.parse_primary(stop)
            left = ("bin", op, left, right)
        return left

    def parse_primary(self, stop: set[str] | None = None):
        value = self.next()
        upper = value.upper()

        if upper == "NULL":
            return ("lit", None)
        if upper == "TRUE":
            return ("lit", 1)
        if upper == "FALSE":
            return ("lit", 0)
        if value[0] == "'":
            return ("lit", value[1:-1].replace("''", "'"))
        if re.fullmatch(r"\d+", value):
            return ("lit", int(value))
        if re.fullmatch(r"\d+\.\d+", value):
            return ("lit", float(value))

        if value == "(":
            expr = self.parse_expr()
            self.expect(")")
            return expr

        if value == "*":
            return ("star",)

        if self.is_kw("("):
            self.next()
            args = []
            distinct = False
            if self.is_kw("DISTINCT"):
                distinct = True
                self.next()
            if not self.is_kw(")"):
                while True:
                    args.append(self.parse_expr())
                    if self.is_kw(","):
                        self.next()
                    else:
                        break
            self.expect(")")
            return ("func", upper, args, distinct)

        if "." in value:
            table, column = value.split(".", 1)
            return ("col", table.lower(), column.lower())
        return ("col", None, value.lower())


CLAUSE_KEYWORDS = {
    "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FOR",
    "INNER", "LEFT", "RIGHT", "JOIN", "ON", "UNION",
}


def parse_sql(sql: str) -> dict:
    return Parser(sql).parse_statement()
