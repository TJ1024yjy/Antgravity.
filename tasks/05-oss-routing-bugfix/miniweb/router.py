from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import unquote


@dataclass
class _RegexEdge:
    name: str
    pattern: re.Pattern
    child: "_Node"


@dataclass
class _ParamEdge:
    name: str
    child: "_Node"


@dataclass
class _WildcardEdge:
    name: str
    child: "_Node"


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[_RegexEdge] = field(default_factory=list)
    param_children: list[_ParamEdge] = field(default_factory=list)
    wildcard_children: list[_WildcardEdge] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)


class Router:
    """Segment router with backtracing and deterministic route priority."""

    def __init__(self):
        self.root = _Node()

    @staticmethod
    def _split(path: str) -> list[str]:
        return [s for s in path.strip("/").split("/") if s]

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = self._split(path)
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, constraint = inner.split(":", 1)
                    name = name.strip()
                    constraint = constraint.strip()
                else:
                    name, constraint = inner.strip(), ""
                if constraint == "*":
                    edge = next((e for e in node.wildcard_children if e.name == name), None)
                    if edge is None:
                        edge = _WildcardEdge(name, _Node())
                        node.wildcard_children.append(edge)
                    node = edge.child
                elif constraint:
                    pattern = re.compile(f"^(?:{constraint})$")
                    edge = next(
                        (
                            e
                            for e in node.regex_children
                            if e.name == name and e.pattern.pattern == pattern.pattern
                        ),
                        None,
                    )
                    if edge is None:
                        edge = _RegexEdge(name, pattern, _Node())
                        node.regex_children.append(edge)
                    node = edge.child
                else:
                    edge = next((e for e in node.param_children if e.name == name), None)
                    if edge is None:
                        edge = _ParamEdge(name, _Node())
                        node.param_children.append(edge)
                    node = edge.child
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def _match(self, node: _Node, segments: list[str], idx: int, params: dict[str, str]):
        if idx == len(segments):
            if node.handlers:
                return node, params
            # A trailing wildcard can match an empty remainder.
            for edge in node.wildcard_children:
                if edge.child.handlers:
                    p = dict(params)
                    p[edge.name] = ""
                    return edge.child, p
            return None

        seg = segments[idx]
        # 1. static > 2. regex param > 3. plain param > 4. wildcard
        child = node.static.get(seg)
        if child is not None:
            found = self._match(child, segments, idx + 1, params)
            if found is not None:
                return found

        for edge in node.regex_children:
            if edge.pattern.fullmatch(seg):
                p = dict(params)
                p[edge.name] = seg
                found = self._match(edge.child, segments, idx + 1, p)
                if found is not None:
                    return found

        for edge in node.param_children:
            p = dict(params)
            p[edge.name] = seg
            found = self._match(edge.child, segments, idx + 1, p)
            if found is not None:
                return found

        for edge in node.wildcard_children:
            if edge.child.handlers:
                p = dict(params)
                p[edge.name] = "/".join(segments[idx:])
                return edge.child, p
        return None

    @staticmethod
    def _allowed_methods(node: _Node) -> list[str]:
        methods = set(node.handlers.keys())
        if "GET" in methods:
            methods.add("HEAD")
        return sorted(methods)

    def resolve_detail(self, method: str, path: str):
        """Return (handler, params, allowed_methods, used_head_fallback)."""
        raw_segments = self._split(path.split("?", 1)[0])
        # Decode per-segment AFTER splitting so %2F stays within one segment.
        segments = [unquote(seg) for seg in raw_segments]
        found = self._match(self.root, segments, 0, {})
        if found is None:
            return None, {}, [], False
        node, params = found
        allowed = self._allowed_methods(node)
        m = method.upper()
        if m in node.handlers:
            return node.handlers[m], params, allowed, False
        if m == "HEAD" and "GET" in node.handlers:
            return node.handlers["GET"], params, allowed, True
        return None, params, allowed, False

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        handler, params, allowed, _ = self.resolve_detail(method, path)
        return handler, params, allowed
