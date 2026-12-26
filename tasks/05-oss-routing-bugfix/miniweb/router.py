from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Callable
from urllib.parse import unquote


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[tuple[str, str, re.Pattern[str], "_Node"]] = field(default_factory=list)
    param_children: list[tuple[str, "_Node"]] = field(default_factory=list)
    wildcard_children: list[tuple[str, "_Node"]] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)


class Router:
    """Segment radix router with backtracking, regex params, wildcards, HEAD fallback, and Allow."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, constraint = inner.split(":", 1)
                    if constraint == "*":
                        existing = next(
                            (n for (nm, n) in node.wildcard_children if nm == name), None
                        )
                        if existing is None:
                            existing = _Node()
                            node.wildcard_children.append((name, existing))
                        node = existing
                    else:
                        existing = next(
                            (
                                n
                                for (nm, pat, _, n) in node.regex_children
                                if nm == name and pat == constraint
                            ),
                            None,
                        )
                        if existing is None:
                            existing = _Node()
                            compiled = re.compile(f"^(?:{constraint})$")
                            node.regex_children.append((name, constraint, compiled, existing))
                        node = existing
                else:
                    name = inner
                    existing = next((n for (nm, n) in node.param_children if nm == name), None)
                    if existing is None:
                        existing = _Node()
                        node.param_children.append((name, existing))
                    node = existing
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def _match(
        self, node: _Node, raw_segments: list[str], idx: int, params: dict[str, str]
    ) -> tuple[_Node | None, dict[str, str]]:
        if idx == len(raw_segments):
            if node.handlers:
                return node, params
            # Allow wildcard {path:*} to match empty remainder
            for name, child in node.wildcard_children:
                if child.handlers:
                    nxt = dict(params)
                    nxt[name] = ""
                    return child, nxt
            return None, {}

        raw_seg = raw_segments[idx]
        decoded_seg = unquote(raw_seg)

        # 1. Static exact match (highest priority)
        static_child = node.static.get(raw_seg)
        if static_child is None and decoded_seg != raw_seg:
            static_child = node.static.get(decoded_seg)
        if static_child is not None:
            found, found_params = self._match(static_child, raw_segments, idx + 1, params)
            if found is not None:
                return found, found_params

        # 2. Regex-constrained param
        for name, _, pattern, child in node.regex_children:
            if pattern.fullmatch(decoded_seg):
                nxt = dict(params)
                nxt[name] = decoded_seg
                found, found_params = self._match(child, raw_segments, idx + 1, nxt)
                if found is not None:
                    return found, found_params

        # 3. Plain single-segment param
        for name, child in node.param_children:
            nxt = dict(params)
            nxt[name] = decoded_seg
            found, found_params = self._match(child, raw_segments, idx + 1, nxt)
            if found is not None:
                return found, found_params

        # 4. Wildcard param (lowest priority, consumes remaining segments)
        for name, child in node.wildcard_children:
            if child.handlers:
                nxt = dict(params)
                nxt[name] = "/".join(unquote(s) for s in raw_segments[idx:])
                return child, nxt

        return None, {}

    def resolve_with_meta(
        self, method: str, path: str
    ) -> tuple[Callable | None, dict[str, str], list[str], bool]:
        raw_segments = [s for s in path.strip("/").split("/") if s]
        node, params = self._match(self.root, raw_segments, 0, {})
        if node is None or not node.handlers:
            return None, {}, [], False

        allowed_set = set(node.handlers.keys())
        if "GET" in allowed_set:
            allowed_set.add("HEAD")
        allowed = sorted(allowed_set)

        m = method.upper()
        if m in node.handlers:
            return node.handlers[m], params, allowed, False
        if m == "HEAD" and "GET" in node.handlers:
            return node.handlers["GET"], params, allowed, True
        return None, params, allowed, False

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        handler, params, allowed, _ = self.resolve_with_meta(method, path)
        return handler, params, allowed
