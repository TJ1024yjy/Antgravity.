from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    param_name: str | None = None
    param_child: "_Node | None" = None
    handlers: dict[str, Callable] = field(default_factory=dict)


class Router:
    """Legacy segment router lacking backtracking, regex params, wildcards, HEAD fallback, and Allow header."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                name = inner.split(":", 1)[0]
                if node.param_child is None:
                    node.param_name = name
                    node.param_child = _Node()
                node = node.param_child
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        params: dict[str, str] = {}
        for seg in segments:
            # Bug: greedy descent with no backtracking!
            if seg in node.static:
                node = node.static[seg]
            elif node.param_child is not None:
                params[node.param_name or "param"] = seg
                node = node.param_child
            else:
                return None, {}, []

        if not node.handlers:
            return None, {}, []

        m = method.upper()
        if m in node.handlers:
            return node.handlers[m], params, sorted(node.handlers.keys())
        return None, params, sorted(node.handlers.keys())
