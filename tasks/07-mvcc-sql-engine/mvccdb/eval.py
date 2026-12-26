"""Expression evaluation with strict three-valued (SQL) logic."""
from __future__ import annotations

import functools
import re

from mvccdb.errors import DatabaseError


def coerce3(v):
    """Coerce a value to three-valued boolean: None stays UNKNOWN."""
    if v is None:
        return None
    return bool(v)


def invert3(v):
    if v is None:
        return None
    return not v


def truthy(v):
    """WHERE/HAVING semantics: only TRUE matches; UNKNOWN and FALSE do not."""
    return v is not None and bool(v)


@functools.lru_cache(maxsize=1024)
def _like_regex(pattern: str):
    parts = []
    for ch in pattern:
        if ch == "%":
            parts.append(".*")
        elif ch == "_":
            parts.append(".")
        else:
            parts.append(re.escape(ch))
    return re.compile("".join(parts) + r"\Z", re.DOTALL)


def _cmp(op: str, a, b):
    if a is None or b is None:
        return None
    try:
        if op == "=":
            return a == b
        if op == "!=":
            return a != b
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        if op == ">=":
            return a >= b
    except TypeError:
        raise DatabaseError(f"cannot compare {a!r} with {b!r}")
    raise DatabaseError(f"unknown comparison operator: {op}")


def _arith(op: str, a, b):
    if a is None or b is None:
        return None
    try:
        if op == "+":
            return a + b
        if op == "-":
            return a - b
        if op == "*":
            return a * b
        if op == "/":
            if b == 0:
                raise DatabaseError("division by zero")
            if isinstance(a, int) and isinstance(b, int) and a % b == 0:
                return a // b
            return a / b
        if op == "%":
            if b == 0:
                raise DatabaseError("division by zero")
            return a % b
    except TypeError:
        raise DatabaseError(f"invalid operand types for {op}: {a!r}, {b!r}")
    raise DatabaseError(f"unknown arithmetic operator: {op}")


class Env:
    """Row evaluation environment: list of (alias, row-dict)."""

    __slots__ = ("sources",)

    def __init__(self, sources):
        self.sources = sources

    def lookup(self, name: str):
        if "." in name:
            alias, col = name.split(".", 1)
            for a, row in self.sources:
                if a == alias:
                    if col in row:
                        return row[col]
                    raise DatabaseError(f"unknown column: {name}")
            raise DatabaseError(f"unknown table or alias: {alias}")
        hits = []
        for _a, row in self.sources:
            if name in row:
                hits.append(row[name])
        if not hits:
            raise DatabaseError(f"unknown column: {name}")
        first = hits[0]
        for h in hits[1:]:
            if h != first:
                raise DatabaseError(f"ambiguous column: {name}")
        return first


class GroupEnv:
    """Evaluation context for one group: representative row + all group rows."""

    __slots__ = ("rep", "envs")

    def __init__(self, rep, envs):
        self.rep = rep
        self.envs = envs

    def lookup(self, name: str):
        if self.rep is None:
            return None
        return self.rep.lookup(name)


def eval_aggregate(func: str, arg, envs):
    if func == "COUNT" and arg == "*":
        return len(envs)
    vals = []
    for env in envs:
        v = eval_expr(arg, env)
        if v is not None:
            vals.append(v)
    if func == "COUNT":
        return len(vals)
    if not vals:
        return None
    if func == "SUM":
        return sum(vals)
    if func == "AVG":
        return sum(vals) / len(vals)
    if func == "MIN":
        return min(vals)
    if func == "MAX":
        return max(vals)
    raise DatabaseError(f"unknown aggregate: {func}")


def _eval_func(name: str, args, env, group):
    vals = [eval_expr(a, env, group) for a in args]
    if name == "COALESCE":
        for v in vals:
            if v is not None:
                return v
        return None
    if name == "IFNULL":
        if len(vals) != 2:
            raise DatabaseError("IFNULL takes 2 arguments")
        return vals[0] if vals[0] is not None else vals[1]
    if name == "NULLIF":
        if len(vals) != 2:
            raise DatabaseError("NULLIF takes 2 arguments")
        if vals[0] is not None and vals[1] is not None and vals[0] == vals[1]:
            return None
        return vals[0]
    v = vals[0]
    if v is None:
        return None
    if name == "UPPER":
        return v.upper() if isinstance(v, str) else str(v).upper()
    if name == "LOWER":
        return v.lower() if isinstance(v, str) else str(v).lower()
    if name == "LENGTH":
        return len(v if isinstance(v, str) else str(v))
    if name == "ABS":
        try:
            return abs(v)
        except TypeError:
            raise DatabaseError(f"ABS requires a number, got {v!r}")
    if name == "ROUND":
        nd = 0
        if len(vals) > 1:
            if vals[1] is None:
                return None
            nd = int(vals[1])
        try:
            return round(float(v), nd)
        except (TypeError, ValueError):
            raise DatabaseError(f"ROUND requires a number, got {v!r}")
    raise DatabaseError(f"unknown function: {name}")


def eval_expr(e, env, group=None):
    """Evaluate expression AST against an Env (or GroupEnv).

    ``group`` supplies the list of per-row Envs for aggregate computation;
    when env is a GroupEnv it defaults to that group's rows.
    """
    kind = e[0]
    if kind == "lit":
        return e[1]
    if kind == "col":
        return env.lookup(e[1])
    if kind == "neg":
        v = eval_expr(e[1], env, group)
        if v is None:
            return None
        try:
            return -v
        except TypeError:
            raise DatabaseError(f"cannot negate {v!r}")
    if kind == "not":
        return invert3(coerce3(eval_expr(e[1], env, group)))
    if kind == "bin":
        op = e[1]
        if op == "AND":
            left = coerce3(eval_expr(e[2], env, group))
            if left is False:
                return False
            right = coerce3(eval_expr(e[3], env, group))
            if right is False:
                return False
            if left is None or right is None:
                return None
            return True
        if op == "OR":
            left = coerce3(eval_expr(e[2], env, group))
            if left is True:
                return True
            right = coerce3(eval_expr(e[3], env, group))
            if right is True:
                return True
            if left is None or right is None:
                return None
            return False
        if op in ("+", "-", "*", "/", "%"):
            return _arith(op, eval_expr(e[2], env, group), eval_expr(e[3], env, group))
        return _cmp(op, eval_expr(e[2], env, group), eval_expr(e[3], env, group))
    if kind == "isnull":
        v = eval_expr(e[1], env, group)
        res = v is None
        return (not res) if e[2] else res
    if kind == "in":
        v = eval_expr(e[1], env, group)
        if v is None:
            return None
        saw_null = False
        found = False
        for item in e[2]:
            iv = eval_expr(item, env, group)
            if iv is None:
                saw_null = True
                continue
            if _cmp("=", v, iv):
                found = True
                break
        res = True if found else (None if saw_null else False)
        return invert3(res) if e[3] else res
    if kind == "between":
        v = eval_expr(e[1], env, group)
        lo = eval_expr(e[2], env, group)
        hi = eval_expr(e[3], env, group)
        a = _cmp(">=", v, lo)
        b = _cmp("<=", v, hi)
        if a is False or b is False:
            res = False
        elif a is None or b is None:
            res = None
        else:
            res = True
        return invert3(res) if e[4] else res
    if kind == "like":
        v = eval_expr(e[1], env, group)
        p = eval_expr(e[2], env, group)
        if v is None or p is None:
            return None
        if not isinstance(p, str):
            p = str(p)
        if not isinstance(v, str):
            v = str(v)
        res = bool(_like_regex(p).match(v))
        return invert3(res) if e[3] else res
    if kind == "agg":
        if group is None:
            if isinstance(env, GroupEnv):
                group = env.envs
            else:
                raise DatabaseError("aggregate function not allowed here")
        return eval_aggregate(e[1], e[2], group)
    if kind == "func":
        return _eval_func(e[1], e[2], env, group)
    raise DatabaseError(f"cannot evaluate expression: {e!r}")


def has_aggregate(e) -> bool:
    if isinstance(e, tuple):
        if e and e[0] == "agg":
            return True
        return any(has_aggregate(part) for part in e[1:])
    if isinstance(e, list):
        return any(has_aggregate(part) for part in e)
    return False
