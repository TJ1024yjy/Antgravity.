from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Expressions
# ---------------------------------------------------------------------------


class Expr:
    __slots__ = ()


@dataclass(slots=True)
class LiteralExpr(Expr):
    value: Any  # int | float | str | bool | None


@dataclass(slots=True)
class ColumnRef(Expr):
    column: str
    table: str | None = None


@dataclass(slots=True)
class StarExpr(Expr):
    table: str | None = None


@dataclass(slots=True)
class UnaryOpExpr(Expr):
    op: str  # '+', '-', 'NOT'
    operand: Expr


@dataclass(slots=True)
class BinaryOpExpr(Expr):
    op: str  # '+', '-', '*', '/', '%', '||', '=', '!=', '<', '<=', '>', '>=', 'AND', 'OR'
    left: Expr
    right: Expr


@dataclass(slots=True)
class IsNullExpr(Expr):
    operand: Expr
    negated: bool = False


@dataclass(slots=True)
class IsBoolExpr(Expr):
    operand: Expr
    expected: bool
    negated: bool = False


@dataclass(slots=True)
class InExpr(Expr):
    operand: Expr
    values: list[Expr]
    negated: bool = False


@dataclass(slots=True)
class BetweenExpr(Expr):
    operand: Expr
    low: Expr
    high: Expr
    negated: bool = False


@dataclass(slots=True)
class LikeExpr(Expr):
    operand: Expr
    pattern: Expr
    negated: bool = False
    case_insensitive: bool = False


@dataclass(slots=True)
class FuncCallExpr(Expr):
    name: str  # lowercased: 'count', 'sum', 'avg', 'min', 'max', 'coalesce', ...
    args: list[Expr]
    distinct: bool = False
    is_star: bool = False


@dataclass(slots=True)
class CaseExpr(Expr):
    whens: list[tuple[Expr, Expr]]
    else_expr: Expr | None = None
    operand: Expr | None = None


# ---------------------------------------------------------------------------
# Clauses & Statements
# ---------------------------------------------------------------------------


class Statement:
    __slots__ = ()


@dataclass(slots=True)
class ColumnDefAST:
    name: str
    col_type: str  # normalized: 'INT', 'TEXT', 'FLOAT', 'BOOL'
    primary_key: bool = False
    not_null: bool = False
    default: Any = None
    has_default: bool = False


@dataclass(slots=True)
class CreateTableStmt(Statement):
    table: str
    columns: list[ColumnDefAST]
    if_not_exists: bool = False


@dataclass(slots=True)
class CreateIndexStmt(Statement):
    index_name: str
    table: str
    column: str
    unique: bool = False
    if_not_exists: bool = False


@dataclass(slots=True)
class InsertStmt(Statement):
    table: str
    columns: list[str] | None
    rows: list[list[Expr]]


@dataclass(slots=True)
class SelectItem:
    expr: Expr
    alias: str | None = None
    raw_label: str = ""


@dataclass(slots=True)
class TableRef:
    table: str
    alias: str | None = None


@dataclass(slots=True)
class JoinClause:
    join_type: str  # 'INNER', 'LEFT', 'CROSS'
    table: TableRef
    on_expr: Expr | None = None


@dataclass(slots=True)
class OrderByItem:
    expr: Expr
    desc: bool = False
    nulls_first: bool | None = None


@dataclass(slots=True)
class SelectStmt(Statement):
    items: list[SelectItem]
    distinct: bool = False
    from_table: TableRef | None = None
    joins: list[JoinClause] = field(default_factory=list)
    where: Expr | None = None
    group_by: list[Expr] = field(default_factory=list)
    having: Expr | None = None
    order_by: list[OrderByItem] = field(default_factory=list)
    limit: int | None = None
    offset: int | None = None
    for_update: bool = False


@dataclass(slots=True)
class UpdateStmt(Statement):
    table: str
    alias: str | None
    assignments: list[tuple[str, Expr]]
    where: Expr | None = None


@dataclass(slots=True)
class DeleteStmt(Statement):
    table: str
    alias: str | None
    where: Expr | None = None


@dataclass(slots=True)
class BeginStmt(Statement):
    isolation_level: str = "SNAPSHOT"  # 'SNAPSHOT' or 'SERIALIZABLE'


@dataclass(slots=True)
class SetIsolationStmt(Statement):
    isolation_level: str


@dataclass(slots=True)
class CommitStmt(Statement):
    pass


@dataclass(slots=True)
class RollbackStmt(Statement):
    pass


@dataclass(slots=True)
class SavepointStmt(Statement):
    name: str


@dataclass(slots=True)
class RollbackToStmt(Statement):
    name: str


@dataclass(slots=True)
class ReleaseSavepointStmt(Statement):
    name: str
