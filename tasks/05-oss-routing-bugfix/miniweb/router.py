from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import unquote


@dataclass
class _ParamEdge:
    name: str
    node: "_Node"
    pattern_str: str | None = None
    pattern: re.Pattern[str] | None = None


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_params: list[_ParamEdge] = field(default_factory=list)
    plain_params: list[_ParamEdge] = field(default_factory=list)
    wildcards: list[_ParamEdge] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)


def _allowed_methods(handlers: dict[str, Callable]) -> list[str]:
    methods = set(handlers.keys())
    if "GET" in methods:
        methods.add("HEAD")
    return sorted(methods)


def _check_node_handlers(
    node: _Node,
    method: str,
    params: dict[str, str],
) -> tuple[bool, Callable | None, dict[str, str], list[str]]:
    if not node.handlers:
        return False, None, {}, []
    allowed = _allowed_methods(node.handlers)
    if method in node.handlers:
        return True, node.handlers[method], params, allowed
    if method == "HEAD" and "GET" in node.handlers:
        return True, node.handlers["GET"], params, allowed
    return True, None, params, allowed


class Router:
    """Segment radix router supporting backtracking, regex params, wildcards, HEAD fallback, and Allow."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for i, seg in enumerate(segments):
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, spec = inner.split(":", 1)
                else:
                    name, spec = inner, None
                if not name:
                    raise ValueError(f"Invalid route parameter segment: {seg!r}")
                if spec == "*":
                    if i != len(segments) - 1:
                        raise ValueError(f"Wildcard segment {seg!r} must be at end of path")
                    edge = next((e for e in node.wildcards if e.name == name), None)
                    if edge is None:
                        edge = _ParamEdge(name=name, node=_Node())
                        node.wildcards.append(edge)
                    node = edge.node
                elif spec is not None:
                    edge = next(
                        (e for e in node.regex_params if e.name == name and e.pattern_str == spec),
                        None,
                    )
                    if edge is None:
                        compiled = re.compile(spec)
                        edge = _ParamEdge(
                            name=name,
                            node=_Node(),
                            pattern_str=spec,
                            pattern=compiled,
                        )
                        node.regex_params.append(edge)
                    node = edge.node
                else:
                    edge = next((e for e in node.plain_params if e.name == name), None)
                    if edge is None:
                        edge = _ParamEdge(name=name, node=_Node())
                        node.plain_params.append(edge)
                    node = edge.node
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def _search(
        self,
        node: _Node,
        segments: list[str],
        idx: int,
        method: str,
        params: dict[str, str],
    ) -> tuple[bool, Callable | None, dict[str, str], set[str]]:
        if idx == len(segments):
            matched, handler, matched_params, allowed = _check_node_handlers(
                node, method, params
            )
            if matched:
                return True, handler, matched_params, set(allowed)

            # Empty wildcard fallback (e.g., /files matches /files/{path:*})
            partial_params: dict[str, str] | None = None
            partial_allowed: set[str] = set()
            for edge in node.wildcards:
                next_params = params | {edge.name: ""}
                w_matched, w_handler, w_params, w_allowed = _check_node_handlers(
                    edge.node, method, next_params
                )
                if w_matched:
                    if w_handler is not None:
                        return True, w_handler, w_params, set(w_allowed)
                    if partial_params is None:
                        partial_params = w_params
                    partial_allowed.update(w_allowed)
            if partial_allowed:
                return True, None, partial_params or {}, partial_allowed
            return False, None, {}, set()

        raw_seg = segments[idx]
        decoded_seg = unquote(raw_seg)

        # 1. Static exact match
        static_child = node.static.get(raw_seg)
        if static_child is not None:
            matched, handler, res_params, allowed = self._search(
                static_child, segments, idx + 1, method, params
            )
            if matched:
                return True, handler, res_params, allowed

        # 2. Regex-constrained parameter match
        partial_params = None
        partial_allowed = set()
        for edge in node.regex_params:
            if edge.pattern is not None and edge.pattern.fullmatch(decoded_seg) is not None:
                matched, handler, res_params, allowed = self._search(
                    edge.node, segments, idx + 1, method, params | {edge.name: decoded_seg}
                )
                if matched:
                    if handler is not None:
                        return True, handler, res_params, allowed
                    if partial_params is None:
                        partial_params = res_params
                    partial_allowed.update(allowed)
        if partial_allowed:
            return True, None, partial_params or {}, partial_allowed

        # 3. Plain parameter match
        for edge in node.plain_params:
            matched, handler, res_params, allowed = self._search(
                edge.node, segments, idx + 1, method, params | {edge.name: decoded_seg}
            )
            if matched:
                if handler is not None:
                    return True, handler, res_params, allowed
                if partial_params is None:
                    partial_params = res_params
                partial_allowed.update(allowed)
        if partial_allowed:
            return True, None, partial_params or {}, partial_allowed

        # 4. Wildcard match (consumes remaining segments)
        if node.wildcards:
            tail = "/".join(unquote(s) for s in segments[idx:])
            for edge in node.wildcards:
                next_params = params | {edge.name: tail}
                w_matched, w_handler, w_params, w_allowed = _check_node_handlers(
                    edge.node, method, next_params
                )
                if w_matched:
                    if w_handler is not None:
                        return True, w_handler, w_params, set(w_allowed)
                    if partial_params is None:
                        partial_params = w_params
                    partial_allowed.update(w_allowed)
            if partial_allowed:
                return True, None, partial_params or {}, partial_allowed

        return False, None, {}, set()

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        segments = [s for s in path.strip("/").split("/") if s]
        matched, handler, params, allowed = self._search(
            self.root, segments, 0, method.upper(), {}
        )
        if not matched:
            return None, {}, []
        return handler, params, sorted(allowed)
