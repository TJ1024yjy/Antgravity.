from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Callable
from urllib.parse import unquote


@dataclass
class _ParamEdge:
    name: str
    pattern: re.Pattern | None
    child: "_Node"


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    param_name: str | None = None
    param_child: "_Node | None" = None
    regex_edges: list[_ParamEdge] = field(default_factory=list)
    plain_edge: _ParamEdge | None = None
    wildcard_edge: _ParamEdge | None = None
    handlers: dict[str, Callable] = field(default_factory=dict)


def _split_decoded(path: str) -> list[str]:
    raw = path.split("?", 1)[0].split("#", 1)[0]
    return [unquote(seg) for seg in raw.strip("/").split("/") if seg != ""]


def _allowed_with_head(handlers: dict[str, Callable]) -> list[str]:
    methods = set(handlers.keys())
    if "GET" in methods:
        methods.add("HEAD")
    return sorted(methods)


class Router:
    """Segment radix-style router with priority, backtracking, regex, wildcard and HEAD fallback."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                name, sep, constraint = inner.partition(":")
                constraint = constraint.strip() if sep else ""
                if constraint == "*":
                    if node.wildcard_edge is None:
                        node.wildcard_edge = _ParamEdge(name, None, _Node())
                    node = node.wildcard_edge.child
                elif constraint:
                    if constraint.startswith("^") and constraint.endswith("$"):
                        pat_src = constraint
                    else:
                        pat_src = constraint
                    compiled = re.compile(pat_src)
                    found = None
                    for edge in node.regex_edges:
                        if edge.pattern and edge.pattern.pattern == pat_src:
                            found = edge
                            break
                    if found is None:
                        found = _ParamEdge(name, compiled, _Node())
                        node.regex_edges.append(found)
                    node = found.child
                else:
                    if node.plain_edge is None:
                        node.plain_edge = _ParamEdge(name, None, _Node())
                        node.param_name = name
                        node.param_child = node.plain_edge.child
                    node = node.plain_edge.child
            else:
                node = node.static.setdefault(unquote(seg), _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def _match_handler(self, node: _Node, method: str) -> Callable | None:
        if method in node.handlers:
            return node.handlers[method]
        if method == "HEAD" and "GET" in node.handlers:
            return node.handlers["GET"]
        return None

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        m = method.upper()
        segments = _split_decoded(path)

        # Collect matching path candidates in priority DFS order (with backtracking).
        candidates: list[tuple[_Node, dict[str, str]]] = []

        def dfs(node: _Node, idx: int, params: dict[str, str]) -> None:
            if idx == len(segments):
                if node.handlers:
                    candidates.append((node, dict(params)))
                # Wildcard may also match an empty remainder.
                if node.wildcard_edge is not None and node.wildcard_edge.child.handlers:
                    wc_params = dict(params)
                    wc_params[node.wildcard_edge.name] = ""
                    candidates.append((node.wildcard_edge.child, wc_params))
                return

            seg = segments[idx]
            # 1. Static exact match
            child = node.static.get(seg)
            if child is not None:
                dfs(child, idx + 1, params)
            # 2. Regex-constrained params
            for edge in node.regex_edges:
                if edge.pattern is not None and edge.pattern.fullmatch(seg):
                    p = dict(params)
                    p[edge.name] = seg
                    dfs(edge.child, idx + 1, p)
            # 3. Plain param
            if node.plain_edge is not None:
                p = dict(params)
                p[node.plain_edge.name] = seg
                dfs(node.plain_edge.child, idx + 1, p)
            # 4. Wildcard matching all remaining segments (including '/')
            if node.wildcard_edge is not None:
                p = dict(params)
                p[node.wildcard_edge.name] = "/".join(segments[idx:])
                if node.wildcard_edge.child.handlers:
                    candidates.append((node.wildcard_edge.child, p))
                # Allow wildcard node to have further descendants only via its child routes.
                dfs_wildcard(node.wildcard_edge.child, idx, p)

        def dfs_wildcard(wc_node: _Node, _idx: int, _params: dict[str, str]) -> None:
            # Wildcard terminal typically has handlers directly; children under wildcard are unusual.
            return

        dfs(self.root, 0, {})

        allowed_union: list[str] = []
        seen_methods: set[str] = set()
        first_params: dict[str, str] = {}
        for i, (node, params) in enumerate(candidates):
            for meth in _allowed_with_head(node.handlers):
                if meth not in seen_methods:
                    seen_methods.add(meth)
                    allowed_union.append(meth)
            if i == 0:
                first_params = params

        for node, params in candidates:
            handler = self._match_handler(node, m)
            if handler is not None:
                return handler, params, _allowed_with_head(node.handlers)

        if candidates:
            return None, first_params, sorted(allowed_union)
        return None, {}, []
