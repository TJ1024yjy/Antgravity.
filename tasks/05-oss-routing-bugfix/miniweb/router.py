from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable, Iterator
from urllib.parse import unquote


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    # regex-constrained params, tried in registration order
    regex_children: list[tuple[str, re.Pattern, "_Node"]] = field(default_factory=list)
    param_name: str | None = None
    param_child: "_Node | None" = None
    wildcard_name: str | None = None
    wildcard_child: "_Node | None" = None
    handlers: dict[str, Callable] = field(default_factory=dict)


class Router:
    """Segment trie router with priority static > regex param > param > wildcard,
    full backtracking, percent-decoded param values, HEAD fallback and 405 Allow."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for i, seg in enumerate(segments):
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                name, _, constraint = inner.partition(":")
                if constraint == "*":
                    if node.wildcard_child is None:
                        node.wildcard_name = name
                        node.wildcard_child = _Node()
                    node = node.wildcard_child
                    # wildcard consumes the rest of the pattern
                    break
                if constraint:
                    compiled = re.compile(constraint)
                    existing = next(
                        (c for c in node.regex_children if c[0] == name and c[1].pattern == constraint),
                        None,
                    )
                    if existing is None:
                        child = _Node()
                        node.regex_children.append((name, compiled, child))
                        node = child
                    else:
                        node = existing[2]
                else:
                    if node.param_child is None:
                        node.param_name = name
                        node.param_child = _Node()
                    node = node.param_child
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def _matches(
        self, node: _Node, segments: list[str], idx: int, params: dict[str, str]
    ) -> Iterator[tuple[_Node, dict[str, str]]]:
        """Yield (terminal node, params) in strict priority order with backtracking."""
        if idx == len(segments):
            if node.handlers:
                yield node, params
            if node.wildcard_child is not None:
                # wildcard may match an empty remainder
                p = dict(params)
                p[node.wildcard_name or "path"] = ""
                if node.wildcard_child.handlers:
                    yield node.wildcard_child, p
            return

        seg = segments[idx]
        decoded = unquote(seg)

        # 1. static exact
        child = node.static.get(seg)
        if child is not None:
            yield from self._matches(child, segments, idx + 1, params)

        # 2. regex-constrained params
        for name, pattern, rchild in node.regex_children:
            if pattern.fullmatch(decoded):
                p = dict(params)
                p[name] = decoded
                yield from self._matches(rchild, segments, idx + 1, p)

        # 3. plain single-segment param (percent-decoded, %2F stays one segment)
        if node.param_child is not None:
            p = dict(params)
            p[node.param_name or "param"] = decoded
            yield from self._matches(node.param_child, segments, idx + 1, p)

        # 4. wildcard consumes all remaining segments
        if node.wildcard_child is not None and node.wildcard_child.handlers:
            p = dict(params)
            p[node.wildcard_name or "path"] = unquote("/".join(segments[idx:]))
            yield node.wildcard_child, p

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        segments = [s for s in path.strip("/").split("/") if s]
        m = method.upper()
        allowed_union: set[str] = set()
        path_matched = False
        for node, params in self._matches(self.root, segments, 0, {}):
            path_matched = True
            allowed_union.update(node.handlers.keys())
            if m in node.handlers:
                return node.handlers[m], params, sorted(node.handlers.keys())
            if m == "HEAD" and "GET" in node.handlers:
                return node.handlers["GET"], params, sorted(node.handlers.keys())
        if path_matched:
            return None, {}, sorted(allowed_union)
        return None, {}, []