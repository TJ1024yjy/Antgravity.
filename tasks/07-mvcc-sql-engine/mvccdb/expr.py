from __future__ import annotations

from functools import lru_cache
import re
from typing import Any

from mvccdb.ast_nodes import (
    Between,
    BinaryOp,
    ColumnRef,
    CompiledCol,
    Expr,
    FuncCall,
    InList,
    IsTest,
    Like,
    Literal,
    Star,
    UnaryOp,
)
from mvccdb.errors import DatabaseError

AGG_FUNCS = frozenset({"COUNT", "SUM", "AVG", "MIN", "MAX"})


# ---------------------------------------------------------------------------
# Key normalization for GROUP BY / DISTINCT / COUNT(DISTINCT ...)
# ---------------------------------------------------------------------------

def sql_key(val: Any) -> tuple[int, Any]:
    """Canonical hashable key treating NULL==NULL, int==float, bool distinct from int."""
    if val is None:
        return (0, None)
    if isinstance(val, bool):
        return (1, val)
    if isinstance(val, (int, float)):
        return (2, val)
    if isinstance(val, str):
        return (3, val)
    return (4, val)


def sort_key(val: Any, desc: bool, nulls_first: bool | None) -> tuple[int, int, Any]:
    """Safe ORDER BY sort key handling NULLs and mixed numeric types."""
    if nulls_first is None:
        nulls_first = desc  # ASC -> nulls last; DESC -> nulls first
    if val is None:
        # When sorting with reverse=False (we handle ASC/DESC via wrapper), return explicit rank
        return (0 if nulls_first else 2, 0, 0)
    if isinstance(val, bool):
        return (1, 0, int(val))
    if isinstance(val, (int, float)):
        return (1, 1, val)
    if isinstance(val, str):
        return (1, 2, val)
    return (1, 3, str(val))


class _DescVal:
    __slots__ = ("val",)

    def __init__(self, val: Any):
        self.val = val

    def __lt__(self, other: "_DescVal") -> bool:
        return other.val < self.val

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _DescVal) and self.val == other.val


def make_order_tuple(vals: list[Any], specs: list[tuple[bool, bool | None]]) -> tuple:
    parts = []
    for val, (desc, nulls_first) in zip(vals, specs):
        if nulls_first is None:
            nulls_first = desc
        if val is None:
            parts.append((0 if nulls_first else 2, 0, 0))
        else:
            if isinstance(val, bool):
                tag, inner = 0, int(val)
            elif isinstance(val, (int, float)):
                tag, inner = 1, val
            elif isinstance(val, str):
                tag, inner = 2, val
            else:
                tag, inner = 3, str(val)
            parts.append((1, tag, _DescVal(inner) if desc else inner))
    return tuple(parts)


# ---------------------------------------------------------------------------
# LIKE regex compilation (cached)
# ---------------------------------------------------------------------------

@lru_cache(maxsize=256)
def _compile_like(pattern: str, escape: str | None = None) -> re.Pattern[str]:
    out = [r"\A"]
    i = 0
    n = len(pattern)
    esc = escape[0] if escape else None
    while i < n:
        ch = pattern[i]
        if esc is not None and ch == esc:
            i += 1
            if i >= n:
                raise DatabaseError("LIKE pattern must not end with escape character")
            out.append(re.escape(pattern[i]))
        elif ch == "%":
            out.append(".*")
        elif ch == "_":
            out.append(".")
        else:
            out.append(re.escape(ch))
        i += 1
    out.append(r"\Z")
    return re.compile("".join(out), re.DOTALL)


# ---------------------------------------------------------------------------
# Three-Valued Logic (3VL) Expression Evaluator
# ---------------------------------------------------------------------------

def _eval_binary(op: str, lval: Any, rval: Any) -> Any:
    if op == "AND":
        # NULL AND FALSE -> FALSE; NULL AND TRUE -> NULL
        if lval is False or rval is False:
            return False
        if lval is True and rval is True:
            return True
        return None
    if op == "OR":
        # NULL OR TRUE -> TRUE; NULL OR FALSE -> NULL
        if lval is True or rval is True:
            return True
        if lval is False and rval is False:
            return False
        return None

    # All arithmetic and comparison operators propagate NULL -> NULL
    if lval is None or rval is None:
        return None

    if op == "+":
        return lval + rval
    if op == "-":
        return lval - rval
    if op == "*":
        return lval * rval
    if op == "/":
        if rval == 0:
            raise DatabaseError("Division by zero")
        return lval / rval
    if op == "%":
        if rval == 0:
            raise DatabaseError("Division by zero")
        return lval % rval

    if op == "=":
        return lval == rval
    if op == "!=":
        return lval != rval
    try:
        if op == "<":
            return lval < rval
        if op == "<=":
            return lval <= rval
        if op == ">":
            return lval > rval
        if op == ">=":
            return lval >= rval
    except TypeError as exc:
        raise DatabaseError(f"Incompatible types for {op}: {type(lval).__name__} and {type(rval).__name__}") from exc

    raise DatabaseError(f"Unknown binary operator: {op}")


def _coerce_bool_3vl(val: Any) -> bool | None:
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    return bool(val)


def eval_expr(expr: Expr, resolver) -> Any:
    """Evaluate AST expression with strict SQL 3VL semantics.

    `resolver(expr)` handles ColumnRef (and CompiledCol or FuncCall aggregates if pre-bound).
    """
    t = type(expr)
    if t is Literal:
        return expr.value

    if t is CompiledCol:
        return resolver(expr)

    if t is ColumnRef:
        return resolver(expr)

    if t is BinaryOp:
        op = expr.op
        if op == "AND":
            lv = _coerce_bool_3vl(eval_expr(expr.left, resolver))
            if lv is False:
                return False
            rv = _coerce_bool_3vl(eval_expr(expr.right, resolver))
            if rv is False:
                return False
            if lv is True and rv is True:
                return True
            return None
        if op == "OR":
            lv = _coerce_bool_3vl(eval_expr(expr.left, resolver))
            if lv is True:
                return True
            rv = _coerce_bool_3vl(eval_expr(expr.right, resolver))
            if rv is True:
                return True
            if lv is False and rv is False:
                return False
            return None
        return _eval_binary(op, eval_expr(expr.left, resolver), eval_expr(expr.right, resolver))

    if t is UnaryOp:
        val = eval_expr(expr.operand, resolver)
        if expr.op == "NOT":
            bv = _coerce_bool_3vl(val)
            return None if bv is None else (not bv)
        if val is None:
            return None
        if expr.op == "-":
            return -val
        if expr.op == "+":
            return +val
        raise DatabaseError(f"Unknown unary operator: {expr.op}")

    if t is IsTest:
        val = eval_expr(expr.operand, resolver)
        test = expr.test
        if test in ("NULL", "UNKNOWN"):
            res = val is None
        elif test == "TRUE":
            res = val is True
        elif test == "FALSE":
            res = val is False
        else:
            raise DatabaseError(f"Unknown IS test: {test}")
        return (not res) if expr.negated else res

    if t is InList:
        val = eval_expr(expr.operand, resolver)
        items = expr.items
        if not items:
            res: bool | None = False
        elif val is None:
            # Evaluate list for side errors, result is UNKNOWN for non-empty list
            res = None
        else:
            has_null = False
            matched = False
            for item in items:
                iv = eval_expr(item, resolver)
                if iv is None:
                    has_null = True
                elif val == iv:
                    matched = True
                    break
            if matched:
                res = True
            elif has_null:
                res = None
            else:
                res = False
        if expr.negated:
            return None if res is None else (not res)
        return res

    if t is Between:
        val = eval_expr(expr.operand, resolver)
        lo = eval_expr(expr.low, resolver)
        hi = eval_expr(expr.high, resolver)
        ge = _eval_binary(">=", val, lo)
        le = _eval_binary("<=", val, hi)
        res = _eval_binary("AND", ge, le)
        if expr.negated:
            return None if res is None else (not res)
        return res

    if t is Like:
        val = eval_expr(expr.operand, resolver)
        pat = eval_expr(expr.pattern, resolver)
        esc_val = eval_expr(expr.escape, resolver) if expr.escape is not None else None
        if val is None or pat is None or (expr.escape is not None and esc_val is None):
            return None
        esc_str = None
        if esc_val is not None:
            s_esc = str(esc_val)
            if len(s_esc) != 1:
                raise DatabaseError("LIKE ESCAPE must be a single character")
            esc_str = s_esc
        regex = _compile_like(str(pat), esc_str)
        matched = regex.match(str(val)) is not None
        return (not matched) if expr.negated else matched

    if t is FuncCall:
        # Delegate aggregate functions to resolver if it supports them
        return resolver(expr)

    raise DatabaseError(f"Unsupported expression node: {expr!r}")


# ---------------------------------------------------------------------------
# Aggregate Helpers
# ---------------------------------------------------------------------------

def has_aggregate(expr: Expr | None) -> bool:
    if expr is None:
        return False
    if isinstance(expr, FuncCall):
        if expr.name in AGG_FUNCS:
            return True
        return any(has_aggregate(a) for a in expr.args)
    if isinstance(expr, BinaryOp):
        return has_aggregate(expr.left) or has_aggregate(expr.right)
    if isinstance(expr, UnaryOp):
        return has_aggregate(expr.operand)
    if isinstance(expr, IsTest):
        return has_aggregate(expr.operand)
    if isinstance(expr, InList):
        return has_aggregate(expr.operand) or any(has_aggregate(i) for i in expr.items)
    if isinstance(expr, Between):
        return has_aggregate(expr.operand) or has_aggregate(expr.low) or has_aggregate(expr.high)
    if isinstance(expr, Like):
        return (
            has_aggregate(expr.operand)
            or has_aggregate(expr.pattern)
            or has_aggregate(expr.escape)
        )
    return False


def eval_aggregate(func: FuncCall, group_rows: list[Any], row_resolver_factory) -> Any:
    name = func.name
    if name not in AGG_FUNCS:
        raise DatabaseError(f"Unknown function: {name}")

    if name == "COUNT":
        if len(func.args) != 1:
            raise DatabaseError("COUNT requires exactly 1 argument")
        arg = func.args[0]
        if isinstance(arg, Star):
            return len(group_rows)
        if func.distinct:
            seen = set()
            for r in group_rows:
                v = eval_expr(arg, row_resolver_factory(r))
                if v is not None:
                    seen.add(sql_key(v))
            return len(seen)
        cnt = 0
        for r in group_rows:
            if eval_expr(arg, row_resolver_factory(r)) is not None:
                cnt += 1
        return cnt

    if len(func.args) != 1 or isinstance(func.args[0], Star):
        raise DatabaseError(f"{name} requires exactly 1 expression argument")
    arg = func.args[0]
    vals: list[Any] = []
    if func.distinct:
        seen = set()
        for r in group_rows:
            v = eval_expr(arg, row_resolver_factory(r))
            if v is not None:
                k = sql_key(v)
                if k not in seen:
                    seen.add(k)
                    vals.append(v)
    else:
        for r in group_rows:
            v = eval_expr(arg, row_resolver_factory(r))
            if v is not None:
                vals.append(v)

    if not vals:
        return None
    if name == "SUM":
        total = 0
        for v in vals:
            total += v
        return total
    if name == "AVG":
        total = 0
        for v in vals:
            total += v
        return float(total) / len(vals)
    if name == "MIN":
        return min(vals)
    if name == "MAX":
        return max(vals)
    raise DatabaseError(f"Unknown aggregate function: {name}")


def expr_display_name(expr: Expr) -> str:
    if isinstance(expr, ColumnRef):
        return expr.name
    if isinstance(expr, FuncCall):
        dist = "DISTINCT " if expr.distinct else ""
        args = ", ".join("*" if isinstance(a, Star) else expr_display_name(a) for a in expr.args)
        return f"{expr.name.lower()}({dist.lower()}{args})"
    if isinstance(expr, Literal):
        return "null" if expr.value is None else repr(expr.value)
    if isinstance(expr, BinaryOp):
        return f"({expr_display_name(expr.left)} {expr.op.lower()} {expr_display_name(expr.right)})"
    if isinstance(expr, UnaryOp):
        return f"{expr.op.lower()} {expr_display_name(expr.operand)}"
    if isinstance(expr, IsTest):
        neg = "not " if expr.negated else ""
        return f"{expr_display_name(expr.operand)} is {neg}{expr.test.lower()}"
    return str(expr)


# ---------------------------------------------------------------------------
# Single-table AST compilation (for fast tuple eval & alias-independent SSI)
# ---------------------------------------------------------------------------

def compile_single_table_expr(
    expr: Expr,
    col_map: dict[str, int],
    allowed_tables: set[str] | None = None,
) -> Expr | None:
    """Compile ColumnRefs in `expr` to `CompiledCol(idx)`.

    Returns None if `expr` references a table not in `allowed_tables` or an unknown column
    (so SSI can safely fall back to table-level predicate when extracting from JOINs).
    """
    if isinstance(expr, Literal):
        return expr
    if isinstance(expr, ColumnRef):
        if expr.table is not None and allowed_tables is not None and expr.table not in allowed_tables:
            return None
        idx = col_map.get(expr.name)
        if idx is None:
            return None
        return CompiledCol(idx)
    if isinstance(expr, UnaryOp):
        op = compile_single_table_expr(expr.operand, col_map, allowed_tables)
        if op is None:
            return None
        return UnaryOp(expr.op, op)
    if isinstance(expr, BinaryOp):
        l = compile_single_table_expr(expr.left, col_map, allowed_tables)
        r = compile_single_table_expr(expr.right, col_map, allowed_tables)
        if l is None or r is None:
            return None
        return BinaryOp(expr.op, l, r)
    if isinstance(expr, IsTest):
        op = compile_single_table_expr(expr.operand, col_map, allowed_tables)
        if op is None:
            return None
        return IsTest(op, expr.test, expr.negated)
    if isinstance(expr, InList):
        op = compile_single_table_expr(expr.operand, col_map, allowed_tables)
        if op is None:
            return None
        items = []
        for it in expr.items:
            ci = compile_single_table_expr(it, col_map, allowed_tables)
            if ci is None:
                return None
            items.append(ci)
        return InList(op, tuple(items), expr.negated)
    if isinstance(expr, Between):
        op = compile_single_table_expr(expr.operand, col_map, allowed_tables)
        lo = compile_single_table_expr(expr.low, col_map, allowed_tables)
        hi = compile_single_table_expr(expr.high, col_map, allowed_tables)
        if op is None or lo is None or hi is None:
            return None
        return Between(op, lo, hi, expr.negated)
    if isinstance(expr, Like):
        op = compile_single_table_expr(expr.operand, col_map, allowed_tables)
        pat = compile_single_table_expr(expr.pattern, col_map, allowed_tables)
        esc = compile_single_table_expr(expr.escape, col_map, allowed_tables) if expr.escape is not None else None
        if op is None or pat is None or (expr.escape is not None and esc is None):
            return None
        return Like(op, pat, esc, expr.negated)
    return None


def eval_compiled(expr: Expr, row: tuple) -> Any:
    """Fast direct evaluation of a CompiledCol expression against a row tuple."""
    t = type(expr)
    if t is CompiledCol:
        return row[expr.idx]
    if t is Literal:
        return expr.value
    if t is BinaryOp:
        op = expr.op
        if op == "AND":
            lv = _coerce_bool_3vl(eval_compiled(expr.left, row))
            if lv is False:
                return False
            rv = _coerce_bool_3vl(eval_compiled(expr.right, row))
            if rv is False:
                return False
            return True if (lv is True and rv is True) else None
        if op == "OR":
            lv = _coerce_bool_3vl(eval_compiled(expr.left, row))
            if lv is True:
                return True
            rv = _coerce_bool_3vl(eval_compiled(expr.right, row))
            if rv is True:
                return True
            return False if (lv is False and rv is False) else None
        return _eval_binary(op, eval_compiled(expr.left, row), eval_compiled(expr.right, row))
    return eval_expr(expr, lambda e: row[e.idx])


def split_conjuncts(expr: Expr | None) -> list[Expr]:
    if expr is None:
        return []
    if isinstance(expr, BinaryOp) and expr.op == "AND":
        return split_conjuncts(expr.left) + split_conjuncts(expr.right)
    return [expr]


def combine_conjuncts(exprs: list[Expr]) -> Expr | None:
    if not exprs:
        return None
    res = exprs[0]
    for e in exprs[1:]:
        res = BinaryOp("AND", res, e)
    return res
