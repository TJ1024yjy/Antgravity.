from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    # ordered regex-constrained params: (pattern, name, child)
    regex_children: list[tuple[str, str, "_Node"]] = field(default_factory=list)
    param_name: str | None = None
    param_child: "_Node | None" = None
    wildcard_name: str | None = None
    wildcard_child: "_Node | None" = None
    handlers: dict[str, Callable] = field(default_factory=dict)


def _split_segments(path: str) -> list[str]:
    return [s for s in path.strip("/").split("/") if s != ""]


class Router:
    """Segment router with priority matching, backtracking, regex params,
    wildcards, percent-decoding, HEAD fallback and RFC Allow headers.

    Segment priority (highest first): static > regex-constrained param
    > plain param > wildcard; the matcher backtracks across all levels.
    """

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = _split_segments(path)
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, pattern = inner.split(":", 1)
                    if pattern == "*":
                        # wildcard: consumes all remaining segments
                        if node.wildcard_child is None:
                            node.wildcard_name = name
                            node.wildcard_child = _Node()
                        node = node.wildcard_child
                        continue
                    existing = next(
                        (c for p, n, c in node.regex_children if p == pattern and n == name),
                        None,
                    )
                    if existing is None:
                        existing = _Node()
                        node.regex_children.append((pattern, name, existing))
                    node = existing
                else:
                    if node.param_child is None:
                        node.param_name = inner
                        node.param_child = _Node()
                    node = node.param_child
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def resolve(
        self, method: str, path: str
    ) -> tuple[Callable | None, dict[str, str], list[str], bool]:
        """Return (handler, params, allowed_methods, head_fallback)."""
        segments = _split_segments(path)
        found = self._match(self.root, segments, 0, {})
        if found is None:
            return None, {}, [], False
        node, params = found

        allowed = set(node.handlers.keys())
        if "GET" in allowed and "HEAD" not in allowed:
            allowed.add("HEAD")

        m = method.upper()
        if m in node.handlers:
            return node.handlers[m], params, sorted(allowed), False
        if m == "HEAD" and "GET" in node.handlers:
            return node.handlers["GET"], params, sorted(allowed), True
        return None, params, sorted(allowed), False

    def _match(
        self,
        node: _Node,
        segs: list[str],
        idx: int,
        params: dict[str, str],
    ) -> tuple[_Node, dict[str, str]] | None:
        if idx == len(segs):
            if node.handlers:
                return (node, params)
            # A wildcard route can also match the empty remainder
            # (e.g. request /files against /files/{path:*}).
            if node.wildcard_child is not None and node.wildcard_child.handlers:
                wc = node.wildcard_child
                return (wc, {**params, node.wildcard_name or "path": ""})
            return None

        seg = segs[idx]

        # 1. static exact match
        child = node.static.get(seg)
        if child is not None:
            found = self._match(child, segs, idx + 1, params)
            if found is not None:
                return found

        # 2. regex-constrained params
        for pattern, name, pchild in node.regex_children:
            if re.fullmatch(pattern, seg):
                found = self._match(
                    pchild, segs, idx + 1, {**params, name: unquote(seg)}
                )
                if found is not None:
                    return found

        # 3. plain param
        if node.param_child is not None:
            found = self._match(
                node.param_child,
                segs,
                idx + 1,
                {**params, node.param_name or "param": unquote(seg)},
            )
            if found is not None:
                return found

        # 4. wildcard: consumes the remaining segments (incl. multi-segment)
        if node.wildcard_child is not None and node.wildcard_child.handlers:
            rest = segs[idx:]
            decoded = [unquote(s) for s in rest]
            value = "/".join(decoded)
            # traversal check on the fully decoded value: ".." or "." as a
            # path component (literal, encoded, or %2F-split) is rejected
            components = value.replace("\\", "/").split("/")
            if any(c in ("..", ".") for c in components):
                raise HTTPException(400, "invalid path")
            if "\\" in value:
                raise HTTPException(400, "invalid path")
            wc = node.wildcard_child
            return (wc, {**params, node.wildcard_name or "path": value})

        return None
