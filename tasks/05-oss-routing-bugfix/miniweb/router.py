from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable, Pattern
from urllib.parse import unquote


@dataclass
class _DynamicRoute:
    name: str
    node: "_Node"
    pattern: Pattern[str] | None = None
    wildcard: bool = False


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[_DynamicRoute] = field(default_factory=list)
    param_children: list[_DynamicRoute] = field(default_factory=list)
    wildcard_children: list[_DynamicRoute] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)

    # Retained for compatibility with code that inspected the old internals.
    param_name: str | None = None
    param_child: "_Node | None" = None


class Router:
    """Segment router with backtracking, constraints, wildcards and HEAD metadata."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [segment for segment in path.strip("/").split("/") if segment]
        node = self.root

        for segment in segments:
            if segment.startswith("{") and segment.endswith("}"):
                inner = segment[1:-1]
                name, separator, expression = inner.partition(":")
                if not separator:
                    expression = None

                if expression == "*":
                    child = self._find_or_create_dynamic(
                        node.wildcard_children, name, None, wildcard=True
                    )
                elif expression is not None:
                    compiled = re.compile(expression)
                    child = self._find_or_create_dynamic(
                        node.regex_children, name, compiled, wildcard=False
                    )
                else:
                    child = self._find_or_create_dynamic(
                        node.param_children, name, None, wildcard=False
                    )
                node = child
            else:
                node = node.static.setdefault(segment, _Node())

        for method in methods:
            node.handlers[method.upper()] = handler

    @staticmethod
    def _find_or_create_dynamic(
        children: list[_DynamicRoute],
        name: str,
        pattern: Pattern[str] | None,
        wildcard: bool,
    ) -> _Node:
        pattern_source = pattern.pattern if pattern is not None else None
        for route in children:
            existing_source = route.pattern.pattern if route.pattern is not None else None
            if (
                route.name == name
                and route.wildcard == wildcard
                and existing_source == pattern_source
            ):
                return route.node

        child_node = _Node()
        route = _DynamicRoute(
            name=name,
            node=child_node,
            pattern=pattern,
            wildcard=wildcard,
        )
        children.append(route)
        return child_node

    def resolve(
        self,
        method: str,
        path: str,
    ) -> tuple[Callable | None, dict[str, str], list[str]]:
        path_without_query = path.split("?", 1)[0]
        raw_segments = [
            segment
            for segment in path_without_query.strip("/").split("/")
            if segment
        ]

        matched = self._match(self.root, raw_segments, 0, {})
        if matched is None:
            return None, {}, []

        node, params = matched
        allowed = self._allowed_methods(node)
        upper_method = method.upper()

        if upper_method == "HEAD" and "HEAD" not in node.handlers and "GET" in node.handlers:
            get_handler = node.handlers["GET"]

            def head_fallback_handler(request, _handler: Callable = get_handler):
                return _handler(request)

            head_fallback_handler._miniweb_head_fallback = True  # type: ignore[attr-defined]
            return head_fallback_handler, params, allowed

        if upper_method in node.handlers:
            return node.handlers[upper_method], params, allowed

        return None, params, allowed

    @staticmethod
    def _allowed_methods(node: _Node) -> list[str]:
        methods = set(node.handlers)
        if "GET" in methods:
            methods.add("HEAD")
        return sorted(methods)

    def _match(
        self,
        node: _Node,
        segments: list[str],
        index: int,
        params: dict[str, str],
    ) -> tuple[_Node, dict[str, str]] | None:
        if index == len(segments):
            if node.handlers:
                return node, dict(params)

            # A wildcard may match zero remaining segments.
            for route in node.wildcard_children:
                next_params = dict(params)
                next_params[route.name] = ""
                matched = self._match(route.node, segments, index, next_params)
                if matched is not None:
                    return matched
            return None

        decoded_segment = unquote(segments[index])

        # 1. Static exact match has highest priority.
        static_child = node.static.get(decoded_segment)
        if static_child is not None:
            matched = self._match(
                static_child,
                segments,
                index + 1,
                dict(params),
            )
            if matched is not None:
                return matched

        # 2. Constrained regex parameters.
        for route in node.regex_children:
            if route.pattern is None or not route.pattern.fullmatch(decoded_segment):
                continue
            next_params = dict(params)
            next_params[route.name] = decoded_segment
            matched = self._match(
                route.node,
                segments,
                index + 1,
                next_params,
            )
            if matched is not None:
                return matched

        # 3. Ordinary parameters.
        for route in node.param_children:
            next_params = dict(params)
            next_params[route.name] = decoded_segment
            matched = self._match(
                route.node,
                segments,
                index + 1,
                next_params,
            )
            if matched is not None:
                return matched

        # 4. Wildcards can consume multiple segments, including encoded slashes.
        remaining = len(segments)
        for route in node.wildcard_children:
            for end in range(remaining, index - 1, -1):
                wildcard_value = "/".join(
                    unquote(segment) for segment in segments[index:end]
                )
                next_params = dict(params)
                next_params[route.name] = wildcard_value
                matched = self._match(
                    route.node,
                    segments,
                    end,
                    next_params,
                )
                if matched is not None:
                    return matched

        return None
