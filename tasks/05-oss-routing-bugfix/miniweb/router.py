from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Callable
from urllib.parse import unquote

from miniweb.security import _reject_traversal


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[tuple[re.Pattern, str, "_Node"]] = field(default_factory=list)
    param_children: list[tuple[str, "_Node"]] = field(default_factory=list)
    wildcard_name: str | None = None
    wildcard_node: "_Node | None" = None
    handlers: dict[str, Callable] = field(default_factory=dict)


def _decode_segment(segment: str) -> str:
    return unquote(segment)


class Router:
    """Backtracking segment router with regex constraints, wildcards and HEAD fallback."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        raw_segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for index, seg in enumerate(raw_segments):
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                name, sep, pattern = inner.partition(":")
                name = name.strip() or "param"
                if sep and pattern == "*":
                    if index != len(raw_segments) - 1:
                        raise ValueError("wildcard segment must be the last path segment")
                    if node.wildcard_node is None:
                        node.wildcard_name = name
                        node.wildcard_node = _Node()
                    node = node.wildcard_node
                elif sep:
                    compiled = re.compile(pattern)
                    existing = next(
                        (child for regex, _, child in node.regex_children if regex.pattern == compiled.pattern),
                        None,
                    )
                    if existing is None:
                        existing = _Node()
                        node.regex_children.append((compiled, name, existing))
                    node = existing
                else:
                    existing = next(
                        (child for param_name, child in node.param_children if param_name == name),
                        None,
                    )
                    if existing is None:
                        existing = _Node()
                        node.param_children.append((name, existing))
                    node = existing
            else:
                decoded = _decode_segment(seg)
                node = node.static.setdefault(decoded, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        segments = [_decode_segment(s) for s in path.strip("/").split("/") if s]
        m = method.upper()
        matches: list[tuple[_Node, dict[str, str]]] = []

        def _walk(node: _Node, idx: int, params: dict[str, str]) -> None:
            if idx == len(segments):
                if node.handlers:
                    matches.append((node, dict(params)))
                # A wildcard can also match zero remaining segments.
                if node.wildcard_node is not None:
                    matches.append(
                        (node.wildcard_node, {**params, node.wildcard_name or "path": ""})
                    )
                return

            seg = segments[idx]
            # Priority: static > regex-constrained param > plain param > wildcard.
            child = node.static.get(seg)
            if child is not None:
                _walk(child, idx + 1, params)

            for regex, name, child in node.regex_children:
                if regex.fullmatch(seg):
                    _walk(child, idx + 1, {**params, name: seg})

            for name, child in node.param_children:
                _walk(child, idx + 1, {**params, name: seg})

            if node.wildcard_node is not None:
                tail = _reject_traversal("/".join(segments[idx:]))
                matches.append(
                    (
                        node.wildcard_node,
                        {**params, node.wildcard_name or "path": "/".join(tail)},
                    )
                )

        _walk(self.root, 0, {})

        allowed: set[str] = set()
        for node, params in matches:
            effective = dict(node.handlers)
            if "GET" in effective:
                effective.setdefault("HEAD", effective["GET"])
            allowed.update(effective.keys())
            if m in effective:
                return effective[m], params, sorted(effective.keys())

        if allowed:
            return None, {}, sorted(allowed)
        return None, {}, []
