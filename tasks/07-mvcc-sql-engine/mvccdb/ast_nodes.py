from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Expressions
# ---------------------------------------------------------------------------

class Expr:
    pass


@dataclass(frozen=True, slots=True)
class Literal(Expr):
    value: Any  # int | float | str | bool | None


@dataclass(frozen=True, slots=True)
class ColumnRef(Expr):
    name: str
    table: str | None = None


@dataclass(frozen=True, slots=True)
class Star(Expr):
    table: str | None = None


@dataclass(frozen=True, slots=True)
class UnaryOp(Expr):
    op: str  # '+', '-', 'NOT'
    operand: Expr


@dataclass(frozen=True, slots=True)
class BinaryOp(Expr):
    op: str  # '+', '-', '*', '/', '%', '=', '!=', '<', '<=', '>', '>=', 'AND', 'OR'
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True)
class IsTest(Expr):
    operand: Expr
    test: str  # 'NULL', 'TRUE', 'FALSE', 'UNKNOWN'
    negated: bool = False


@dataclass(frozen=True, slots=True)
class InList(Expr):
    operand: Expr
    items: tuple[Expr, ...]
    negated: bool = False


@dataclass(frozen=True, slots=True)
class Between(Expr):
    operand: Expr
    low: Expr
    high: Expr
    negated: bool = False


@dataclass(frozen=True, slots=True)
class Like(Expr):
    operand: Expr
    pattern: Expr
    escape: Expr | None = None
    negated: bool = False


@dataclass(frozen=True, slots=True)
class FuncCall(Expr):
    name: str  # uppercase, e.g. 'COUNT', 'SUM', 'AVG', 'MIN', 'MAX'
    args: tuple[Expr, ...]
    distinct: bool = False


# Compiled fast expression node for single-table column index evaluation (SSI & hot WHERE)
@dataclass(frozen=True, slots=True)
class CompiledCol(Expr):
    idx: int


# ---------------------------------------------------------------------------
# Statements & Clauses
# ---------------------------------------------------------------------------

class Stmt:
    pass


@dataclass(frozen=True, slots=True)
class ColumnDef:
    name: str
    col_type: str  # 'INT', 'TEXT', 'FLOAT', 'BOOL'
    primary_key: bool = False
    not_null: bool = False
    unique: bool = False
    default: Any = None
    has_default: bool = False


@dataclass(frozen=True, slots=True)
class CreateTableStmt(Stmt):
    name: str
    columns: list[ColumnDef]
    pk_cols: list[str] = field(default_factory=list)
    unique_cols: list[str] = field(default_factory=list)
    if_not_exists: bool = False


@dataclass(frozen=True, slots=True)
class CreateIndexStmt(Stmt):
    name: str
    table: str
    column: str
    unique: bool = False
    if_not_exists: bool = False


@dataclass(frozen=True, slots=True)
class InsertStmt(Stmt):
    table: str
    columns: list[str] | None
    values_list: list[list[Expr]]


@dataclass(frozen=True, slots=True)
class TableRef:
    name: str
    alias: str | None = None


@dataclass(frozen=True, slots=True)
class JoinClause:
    join_type: str  # 'INNER', 'LEFT', 'CROSS'
    table: TableRef
    on: Expr | None = None


@dataclass(frozen=True, slots=True)
class SelectItem:
    expr: Expr
    alias: str | None = None


@dataclass(frozen=True, slots=True)
class OrderItem:
    expr: Expr
    desc: bool = False
    nulls_first: bool | None = None  # None -> default (ASC: nulls last, DESC: nulls first)


@dataclass(frozen=True, slots=True)
class SelectStmt(Stmt):
    distinct: bool
    items: list[SelectItem]
    from_table: TableRef | None
    joins: list[JoinClause]
    where: Expr | None
    group_by: list[Expr]
    having: Expr | None
    order_by: list[OrderItem]
    limit: int | None
    offset: int | None
    for_update: bool = False


@dataclass(frozen=True, slots=True)
class UpdateStmt(Stmt):
    table: TableRef
    assignments: list[tuple[str, Expr]]
    where: Expr | None


@dataclass(frozen=True, slots=True)
class DeleteStmt(Stmt):
    table: TableRef
    where: Expr | None


@dataclass(frozen=True, slots=True)
class BeginStmt(Stmt):
    isolation_level: str = "SNAPSHOT"  # 'SNAPSHOT' | 'SERIALIZABLE'


@dataclass(frozen=True, slots=True)
class CommitStmt(Stmt):
    pass


@dataclass(frozen=True, slots=True)
class RollbackStmt(Stmt):
    pass


@dataclass(frozen=True, slots=True)
class SavepointStmt(Stmt):
    name: str


@dataclass(frozen=True, slots=True)
class RollbackToStmt(Stmt):
    name: str


@dataclass(frozen=True, slots=True)
class ReleaseSavepointStmt(Stmt):
    name: str
