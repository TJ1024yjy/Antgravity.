from __future__ import annotations

from functools import lru_cache
import re
from typing import Any

from mvccdb.ast_nodes import (
    BetweenExpr,
    BinaryOpExpr,
    CaseExpr,
    ColumnRef,
    Expr,
    FuncCallExpr,
    InExpr,
    IsBoolExpr,
    IsNullExpr,
    LikeExpr,
    LiteralExpr,
    StarExpr,
    UnaryOpExpr,
)
from mvccdb.errors import DatabaseError

AGGREGATE_FUNCS: frozenset[str] = frozenset({"count", "sum", "avg", "min", "max"})


# ---------------------------------------------------------------------------
# Row Context for Expression Evaluation
# ---------------------------------------------------------------------------


class RowContext:
    """Binds one or more table aliases -> (col_index_map, values_tuple) for fast evaluation."""

    __slots__ = ("tables", "aliases", "prefer_aliases")

    def __init__(
        self,
        tables: list[tuple[str, str, dict[str, int], tuple]],
        extra_aliases: dict[str, Any] | None = None,
        prefer_aliases: bool = False,
    ):
        # Each entry: (alias_name, orig_table_name, col_index_map, row_tuple)
        self.tables = tables
        self.aliases = extra_aliases
        self.prefer_aliases = prefer_aliases

    def get_column(self, col: str, table: str | None = None) -> Any:
        if table is not None:
            # First pass: exact match on table alias (handles self-joins cleanly)
            for alias, _, col_map, vals in self.tables:
                if alias == table:
                    idx = col_map.get(col)
                    if idx is None:
                        raise DatabaseError(f"Unknown column {table}.{col}")
                    return vals[idx]
            # Second pass: fallback to original table name if unique
            matched_vals = None
            for _, orig_name, col_map, vals in self.tables:
                if orig_name == table:
                    idx = col_map.get(col)
                    if idx is None:
                        raise DatabaseError(f"Unknown column {table}.{col}")
                    if matched_vals is not None:
                        raise DatabaseError(f"Ambiguous table reference {table!r}")
                    matched_vals = vals[idx]
            if matched_vals is not None:
                return matched_vals
            raise DatabaseError(f"Unknown table or alias {table!r}")

        if self.prefer_aliases and self.aliases is not None and col in self.aliases:
            return self.aliases[col]

        # Unqualified lookup across tables
        found = False
        result: Any = None
        for _, _, col_map, vals in self.tables:
            idx = col_map.get(col)
            if idx is not None:
                if found:
                    raise DatabaseError(f"Ambiguous column {col!r}")
                found = True
                result = vals[idx]
        if found:
            return result
        if self.aliases is not None and col in self.aliases:
            return self.aliases[col]
        raise DatabaseError(f"Unknown column {col!r}")


# ---------------------------------------------------------------------------
# Three-Valued Logic Helpers
# ---------------------------------------------------------------------------


def _to_3vl(val: Any) -> bool | None:
    if val is None:
        return None
    return bool(val)


def tvl_and(a: Any, b: Any) -> bool | None:
    ba = _to_3vl(a)
    bb = _to_3vl(b)
    if ba is False or bb is False:
        return False
    if ba is None or bb is None:
        return None
    return True


def tvl_or(a: Any, b: Any) -> bool | None:
    ba = _to_3vl(a)
    bb = _to_3vl(b)
    if ba is True or bb is True:
        return True
    if ba is None or bb is None:
        return None
    return False


def tvl_not(a: Any) -> bool | None:
    ba = _to_3vl(a)
    if ba is None:
        return None
    return not ba


def _compare_values(op: str, left: Any, right: Any) -> bool | None:
    if left is None or right is None:
        return None
    try:
        if op == "=":
            # Avoid Python treating True == 1 / False == 0 across bool vs int unless both bool
            if type(left) is bool and type(right) is not bool:
                return False
            if type(right) is bool and type(left) is not bool:
                return False
            return left == right
        if op == "!=":
            if type(left) is bool and type(right) is not bool:
                return True
            if type(right) is bool and type(left) is not bool:
                return True
            return left != right
        if op == "<":
            return left < right
        if op == "<=":
            return left <= right
        if op == ">":
            return left > right
        if op == ">=":
            return left >= right
    except TypeError as exc:
        raise DatabaseError(f"Cannot compare {type(left).__name__} and {type(right).__name__}: {exc}") from exc
    raise DatabaseError(f"Unknown comparison operator: {op}")


@lru_cache(maxsize=512)
def _compile_like_pattern(pattern: str, case_insensitive: bool) -> re.Pattern[str]:
    parts: list[str] = ["\\A"]
    for ch in pattern:
        if ch == "%":
            parts.append(".*")
        elif ch == "_":
            parts.append(".")
        else:
            parts.append(re.escape(ch))
    parts.append("\\Z")
    flags = re.DOTALL | (re.IGNORECASE if case_insensitive else 0)
    return re.compile("".join(parts), flags)


# ---------------------------------------------------------------------------
# AST Inspection Helpers
# ---------------------------------------------------------------------------


def contains_aggregate(expr: Expr) -> bool:
    t = type(expr)
    if t is FuncCallExpr:
        if expr.name in AGGREGATE_FUNCS:
            return True
        return any(contains_aggregate(a) for a in expr.args)
    if t is BinaryOpExpr:
        return contains_aggregate(expr.left) or contains_aggregate(expr.right)
    if t is UnaryOpExpr:
        return contains_aggregate(expr.operand)
    if t is IsNullExpr or t is IsBoolExpr:
        return contains_aggregate(expr.operand)
    if t is InExpr:
        return contains_aggregate(expr.operand) or any(contains_aggregate(v) for v in expr.values)
    if t is BetweenExpr:
        return (
            contains_aggregate(expr.operand)
            or contains_aggregate(expr.low)
            or contains_aggregate(expr.high)
        )
    if t is LikeExpr:
        return contains_aggregate(expr.operand) or contains_aggregate(expr.pattern)
    if t is CaseExpr:
        if expr.operand is not None and contains_aggregate(expr.operand):
            return True
        if expr.else_expr is not None and contains_aggregate(expr.else_expr):
            return True
        return any(contains_aggregate(w) or contains_aggregate(r) for w, r in expr.whens)
    return False


def expr_label(expr: Expr, raw: str = "") -> str:
    if isinstance(expr, ColumnRef):
        return expr.column
    if isinstance(expr, FuncCallExpr):
        if expr.is_star:
            return f"{expr.name}(*)"
        args_s = ", ".join(expr_label(a) for a in expr.args)
        prefix = "distinct " if expr.distinct else ""
        return f"{expr.name}({prefix}{args_s})"
    if raw:
        return raw.lower()
    return "expr"


def extract_table_predicate(
    expr: Expr | None, target_alias: str, target_table: str, target_cols: set[str]
) -> Expr | None:
    """Extract conjuncts from `expr` that only reference `target_table`/`target_alias`.

    Used for multi-table JOIN SSI predicate locks so disjoint tables/predicates
    remain as narrow as possible. Returns None if no single-table conjunct applies.
    """
    if expr is None:
        return None
    conjuncts = _split_and(expr)
    matching = [c for c in conjuncts if _only_references_table(c, target_alias, target_table, target_cols)]
    if not matching:
        return None
    res = matching[0]
    for c in matching[1:]:
        res = BinaryOpExpr("AND", res, c)
    return res


def _split_and(expr: Expr) -> list[Expr]:
    if isinstance(expr, BinaryOpExpr) and expr.op == "AND":
        return _split_and(expr.left) + _split_and(expr.right)
    return [expr]


def _only_references_table(
    expr: Expr, target_alias: str, target_table: str, target_cols: set[str]
) -> bool:
    t = type(expr)
    if t is LiteralExpr:
        return True
    if t is ColumnRef:
        if expr.table is not None:
            return expr.table == target_alias or expr.table == target_table
        return expr.column in target_cols
    if t is BinaryOpExpr:
        return _only_references_table(expr.left, target_alias, target_table, target_cols) and _only_references_table(
            expr.right, target_alias, target_table, target_cols
        )
    if t is UnaryOpExpr or t is IsNullExpr or t is IsBoolExpr:
        return _only_references_table(expr.operand, target_alias, target_table, target_cols)
    if t is InExpr:
        return _only_references_table(expr.operand, target_alias, target_table, target_cols) and all(
            _only_references_table(v, target_alias, target_table, target_cols) for v in expr.values
        )
    if t is BetweenExpr:
        return (
            _only_references_table(expr.operand, target_alias, target_table, target_cols)
            and _only_references_table(expr.low, target_alias, target_table, target_cols)
            and _only_references_table(expr.high, target_alias, target_table, target_cols)
        )
    if t is LikeExpr:
        return _only_references_table(expr.operand, target_alias, target_table, target_cols) and _only_references_table(
            expr.pattern, target_alias, target_table, target_cols
        )
    if t is FuncCallExpr:
        return all(_only_references_table(a, target_alias, target_table, target_cols) for a in expr.args)
    if t is CaseExpr:
        if expr.operand is not None and not _only_references_table(expr.operand, target_alias, target_table, target_cols):
            return False
        if expr.else_expr is not None and not _only_references_table(
            expr.else_expr, target_alias, target_table, target_cols
        ):
            return False
        return all(
            _only_references_table(w, target_alias, target_table, target_cols)
            and _only_references_table(r, target_alias, target_table, target_cols)
            for w, r in expr.whens
        )
    return False


# ---------------------------------------------------------------------------
# Main Expression Evaluator (Strict 3VL + Aggregates)
# ---------------------------------------------------------------------------


def eval_expr(
    expr: Expr,
    ctx: RowContext | None = None,
    group_rows: list[RowContext] | None = None,
) -> Any:
    t = type(expr)

    if t is LiteralExpr:
        return expr.value

    if t is ColumnRef:
        if ctx is None:
            if group_rows:
                return group_rows[0].get_column(expr.column, expr.table)
            raise DatabaseError(f"Column reference {expr.column!r} without FROM clause")
        return ctx.get_column(expr.column, expr.table)

    if t is UnaryOpExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        op = expr.op
        if op == "NOT":
            return tvl_not(val)
        if val is None:
            return None
        if op == "-":
            return -val
        if op == "+":
            return +val
        raise DatabaseError(f"Unknown unary operator: {op}")

    if t is BinaryOpExpr:
        op = expr.op
        if op == "AND":
            # Evaluate both sides to maintain exact 3VL (NULL AND FALSE -> FALSE)
            lv = eval_expr(expr.left, ctx, group_rows)
            if lv is False:
                return False
            rv = eval_expr(expr.right, ctx, group_rows)
            return tvl_and(lv, rv)
        if op == "OR":
            lv = eval_expr(expr.left, ctx, group_rows)
            if lv is True:
                return True
            rv = eval_expr(expr.right, ctx, group_rows)
            return tvl_or(lv, rv)

        lv = eval_expr(expr.left, ctx, group_rows)
        rv = eval_expr(expr.right, ctx, group_rows)

        if op in ("=", "!=", "<", "<=", ">", ">="):
            return _compare_values(op, lv, rv)

        # Arithmetic / string concat: NULL propagates
        if lv is None or rv is None:
            return None
        if op == "+":
            return lv + rv
        if op == "-":
            return lv - rv
        if op == "*":
            return lv * rv
        if op == "/":
            if rv == 0:
                raise DatabaseError("Division by zero")
            return lv / rv
        if op == "%":
            if rv == 0:
                raise DatabaseError("Modulo by zero")
            return lv % rv
        if op == "||":
            return str(lv) + str(rv)
        raise DatabaseError(f"Unknown binary operator: {op}")

    if t is IsNullExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        res = val is None
        return (not res) if expr.negated else res

    if t is IsBoolExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        res = val is expr.expected
        return (not res) if expr.negated else res

    if t is BetweenExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        low = eval_expr(expr.low, ctx, group_rows)
        high = eval_expr(expr.high, ctx, group_rows)
        res = tvl_and(_compare_values(">=", val, low), _compare_values("<=", val, high))
        return tvl_not(res) if expr.negated else res

    if t is InExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        if not expr.values:
            return True if expr.negated else False
        acc: bool | None = False
        for item_expr in expr.values:
            iv = eval_expr(item_expr, ctx, group_rows)
            cmp = _compare_values("=", val, iv)
            acc = tvl_or(acc, cmp)
            if acc is True:
                break
        return tvl_not(acc) if expr.negated else acc

    if t is LikeExpr:
        val = eval_expr(expr.operand, ctx, group_rows)
        pat = eval_expr(expr.pattern, ctx, group_rows)
        if val is None or pat is None:
            return None
        regex = _compile_like_pattern(str(pat), expr.case_insensitive)
        matched = regex.match(str(val)) is not None
        return (not matched) if expr.negated else matched

    if t is FuncCallExpr:
        fname = expr.name
        if fname in AGGREGATE_FUNCS:
            if group_rows is None:
                raise DatabaseError(f"Aggregate function {fname.upper()} cannot be used in this context")
            return _eval_aggregate(expr, group_rows)
        return _eval_scalar_func(expr, ctx, group_rows)

    if t is CaseExpr:
        if expr.operand is not None:
            base = eval_expr(expr.operand, ctx, group_rows)
            for w_expr, r_expr in expr.whens:
                wv = eval_expr(w_expr, ctx, group_rows)
                if _compare_values("=", base, wv) is True:
                    return eval_expr(r_expr, ctx, group_rows)
        else:
            for w_expr, r_expr in expr.whens:
                if eval_expr(w_expr, ctx, group_rows) is True:
                    return eval_expr(r_expr, ctx, group_rows)
        if expr.else_expr is not None:
            return eval_expr(expr.else_expr, ctx, group_rows)
        return None

    raise DatabaseError(f"Unsupported expression node: {t.__name__}")


def _eval_aggregate(expr: FuncCallExpr, group_rows: list[RowContext]) -> Any:
    fname = expr.name
    if fname == "count":
        if expr.is_star:
            return len(group_rows)
        if len(expr.args) != 1:
            raise DatabaseError("COUNT requires exactly 1 argument")
        arg = expr.args[0]
        vals = [v for r in group_rows if (v := eval_expr(arg, r)) is not None]
        if expr.distinct:
            return len(set(vals))
        return len(vals)

    if len(expr.args) != 1:
        raise DatabaseError(f"{fname.upper()} requires exactly 1 argument")
    arg = expr.args[0]
    vals = [v for r in group_rows if (v := eval_expr(arg, r)) is not None]
    if expr.distinct:
        vals = list(dict.fromkeys(vals))
    if not vals:
        return None

    if fname == "sum":
        return sum(vals)
    if fname == "avg":
        return sum(vals) / len(vals)
    if fname == "min":
        return min(vals)
    if fname == "max":
        return max(vals)
    raise DatabaseError(f"Unknown aggregate function: {fname}")


def _eval_scalar_func(
    expr: FuncCallExpr, ctx: RowContext | None, group_rows: list[RowContext] | None
) -> Any:
    fname = expr.name
    if fname == "coalesce":
        for a in expr.args:
            v = eval_expr(a, ctx, group_rows)
            if v is not None:
                return v
        return None
    if fname == "nullif":
        if len(expr.args) != 2:
            raise DatabaseError("NULLIF requires 2 arguments")
        a = eval_expr(expr.args[0], ctx, group_rows)
        b = eval_expr(expr.args[1], ctx, group_rows)
        if _compare_values("=", a, b) is True:
            return None
        return a
    if fname == "lower":
        if len(expr.args) != 1:
            raise DatabaseError("LOWER requires 1 argument")
        v = eval_expr(expr.args[0], ctx, group_rows)
        return None if v is None else str(v).lower()
    if fname == "upper":
        if len(expr.args) != 1:
            raise DatabaseError("UPPER requires 1 argument")
        v = eval_expr(expr.args[0], ctx, group_rows)
        return None if v is None else str(v).upper()
    if fname == "length" or fname == "len":
        if len(expr.args) != 1:
            raise DatabaseError("LENGTH requires 1 argument")
        v = eval_expr(expr.args[0], ctx, group_rows)
        return None if v is None else len(str(v))
    if fname == "abs":
        if len(expr.args) != 1:
            raise DatabaseError("ABS requires 1 argument")
        v = eval_expr(expr.args[0], ctx, group_rows)
        return None if v is None else abs(v)
    if fname == "round":
        if len(expr.args) not in (1, 2):
            raise DatabaseError("ROUND requires 1 or 2 arguments")
        v = eval_expr(expr.args[0], ctx, group_rows)
        if v is None:
            return None
        if len(expr.args) == 2:
            nd = eval_expr(expr.args[1], ctx, group_rows)
            if nd is None:
                return None
            return round(v, int(nd))
        return round(v)
    raise DatabaseError(f"Unknown function: {fname}")


# ---------------------------------------------------------------------------
# Safe NULL-Aware Sort Key Wrapper
# ---------------------------------------------------------------------------


class _DescVal:
    __slots__ = ("val",)

    def __init__(self, val: Any):
        self.val = val

    def __lt__(self, other: _DescVal) -> bool:
        return self.val > other.val

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _DescVal):
            return NotImplemented
        return self.val == other.val


def make_sort_key_part(val: Any, desc: bool, nulls_first: bool | None) -> tuple:
    # Default: ASC -> NULLS LAST (PostgreSQL) or wait: SQLite/MySQL is NULLS FIRST for ASC;
    # let's default NULLS LAST for ASC and NULLS FIRST for DESC (Postgres standard),
    # and obey explicit NULLS FIRST / NULLS LAST whenever provided.
    if nulls_first is None:
        nf = desc  # NULLS LAST for ASC, NULLS FIRST for DESC
    else:
        nf = nulls_first

    if val is None:
        return (0 if nf else 2, 0)
    return (1, _DescVal(val) if desc else val)
