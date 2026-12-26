from __future__ import annotations

from dataclasses import dataclass
from typing import Any


# --- Expressions ---

class Expr:
    __slots__ = ()


@dataclass(slots=True)
class Literal(Expr):
    value: Any  # int | float | str | bool | None


@dataclass(slots=True)
class ColumnRef(Expr):
    table: str | None  # lowercase qualifier or None
    column: str        # lowercase column name (or '*' for table.*)


@dataclass(slots=True)
class StarExpr(Expr):
    table: str | None = None


@dataclass(slots=True)
class UnaryOp(Expr):
    op: str  # '+', '-', 'NOT'
    operand: Expr


@dataclass(slots=True)
class BinaryOp(Expr):
    op: str  # '+', '-', '*', '/', '%', '||', '=', '!=', '<', '<=', '>', '>=', 'AND', 'OR'
    left: Expr
    right: Expr


@dataclass(slots=True)
class IsNullExpr(Expr):
    expr: Expr
    negated: bool = False


@dataclass(slots=True)
class IsTruthExpr(Expr):
    expr: Expr
    truth: bool | None  # True, False, or None (UNKNOWN)
    negated: bool = False


@dataclass(slots=True)
class InExpr(Expr):
    expr: Expr
    items: list[Expr]
    negated: bool = False


@dataclass(slots=True)
class InSubqueryExpr(Expr):
    expr: Expr
    subquery: SelectStmt
    negated: bool = False


@dataclass(slots=True)
class BetweenExpr(Expr):
    expr: Expr
    low: Expr
    high: Expr
    negated: bool = False


@dataclass(slots=True)
class LikeExpr(Expr):
    expr: Expr
    pattern: Expr
    negated: bool = False
    case_insensitive: bool = False


@dataclass(slots=True)
class FuncCall(Expr):
    name: str  # uppercase function name
    args: list[Expr]


@dataclass(slots=True)
class AggCall(Expr):
    name: str           # 'COUNT', 'SUM', 'AVG', 'MIN', 'MAX'
    arg: Expr | None    # None means '*' (for COUNT(*))
    distinct: bool = False


@dataclass(slots=True)
class CaseExpr(Expr):
    operand: Expr | None
    whens: list[tuple[Expr, Expr]]
    else_expr: Expr | None


# --- Statement Helpers ---

@dataclass(slots=True)
class ColumnDef:
    name: str
    col_type: str  # 'INT', 'TEXT', 'FLOAT', 'BOOL'
    primary_key: bool = False
    not_null: bool = False
    unique: bool = False
    default: Any = None
    has_default: bool = False


@dataclass(slots=True)
class SelectItem:
    expr: Expr
    alias: str | None
    default_label: str


@dataclass(slots=True)
class TableRef:
    name: str
    alias: str | None


@dataclass(slots=True)
class JoinClause:
    join_type: str  # 'INNER', 'LEFT', 'CROSS'
    table: TableRef
    on_expr: Expr | None


@dataclass(slots=True)
class OrderByItem:
    expr: Expr
    desc: bool = False
    nulls_first: bool | None = None


# --- Statements ---

class Stmt:
    __slots__ = ()


@dataclass(slots=True)
class CreateTableStmt(Stmt):
    table: str
    columns: list[ColumnDef]
    pk_columns: list[str]
    if_not_exists: bool = False


@dataclass(slots=True)
class DropTableStmt(Stmt):
    table: str
    if_exists: bool = False


@dataclass(slots=True)
class CreateIndexStmt(Stmt):
    name: str
    table: str
    columns: list[str]
    unique: bool = False
    if_not_exists: bool = False


@dataclass(slots=True)
class DropIndexStmt(Stmt):
    name: str
    if_exists: bool = False


@dataclass(slots=True)
class InsertStmt(Stmt):
    table: str
    columns: list[str] | None
    values_list: list[list[Expr]]


@dataclass(slots=True)
class SelectStmt(Stmt):
    distinct: bool
    items: list[SelectItem]
    from_table: TableRef | None
    joins: list[JoinClause]
    where: Expr | None
    group_by: list[Expr]
    having: Expr | None
    order_by: list[OrderByItem]
    limit: Expr | None
    offset: Expr | None
    for_update: bool = False


@dataclass(slots=True)
class UpdateStmt(Stmt):
    table: str
    alias: str | None
    assignments: list[tuple[str, Expr]]
    where: Expr | None


@dataclass(slots=True)
class DeleteStmt(Stmt):
    table: str
    alias: str | None
    where: Expr | None


@dataclass(slots=True)
class BeginStmt(Stmt):
    isolation_level: str  # 'SNAPSHOT' or 'SERIALIZABLE'


@dataclass(slots=True)
class SetTransactionStmt(Stmt):
    isolation_level: str  # 'SNAPSHOT' or 'SERIALIZABLE'


@dataclass(slots=True)
class CommitStmt(Stmt):
    pass


@dataclass(slots=True)
class RollbackStmt(Stmt):
    savepoint: str | None = None


@dataclass(slots=True)
class SavepointStmt(Stmt):
    name: str


@dataclass(slots=True)
class ReleaseSavepointStmt(Stmt):
    name: str
