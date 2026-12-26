from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import unquote

from miniweb.security import validate_request_path


@dataclass
class _RegexChild:
    name: str
    pattern_str: str
    regex: re.Pattern[str]
    node: "_Node"


@dataclass
class _ParamChild:
    name: str
    node: "_Node"


@dataclass
class _WildcardChild:
    name: str
    node: "_Node"


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[_RegexChild] = field(default_factory=list)
    param_children: list[_ParamChild] = field(default_factory=list)
    wildcard_children: list[_WildcardChild] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)

    def has_children(self) -> bool:
        return bool(
            self.static
            or self.regex_children
            or self.param_children
            or self.wildcard_children
        )


def _effective_methods(handlers: dict[str, Callable]) -> set[str]:
    methods = set(handlers.keys())
    if "GET" in methods:
        methods.add("HEAD")
    return methods


def _match_method(handlers: dict[str, Callable], method: str) -> Callable | None:
    if method in handlers:
        return handlers[method]
    if method == "HEAD" and "GET" in handlers:
        return handlers["GET"]
    return None


class Router:
    """Backtracking segment router with static > regex > param > wildcard priority,
    percent-decoding, HEAD fallback, and 405 Allow computation."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        segments = [s for s in path.strip("/").split("/") if s]
        node = self.root
        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, pattern = inner.split(":", 1)
                    if pattern == "*":
                        existing_wc = next(
                            (wc for wc in node.wildcard_children if wc.name == name),
                            None,
                        )
                        if existing_wc is None:
                            existing_wc = _WildcardChild(name=name, node=_Node())
                            node.wildcard_children.append(existing_wc)
                        node = existing_wc.node
                    else:
                        existing_rc = next(
                            (
                                rc
                                for rc in node.regex_children
                                if rc.name == name and rc.pattern_str == pattern
                            ),
                            None,
                        )
                        if existing_rc is None:
                            existing_rc = _RegexChild(
                                name=name,
                                pattern_str=pattern,
                                regex=re.compile(pattern),
                                node=_Node(),
                            )
                            node.regex_children.append(existing_rc)
                        node = existing_rc.node
                else:
                    name = inner
                    existing_pc = next(
                        (pc for pc in node.param_children if pc.name == name),
                        None,
                    )
                    if existing_pc is None:
                        existing_pc = _ParamChild(name=name, node=_Node())
                        node.param_children.append(existing_pc)
                    node = existing_pc.node
            else:
                node = node.static.setdefault(seg, _Node())
        for m in methods:
            node.handlers[m.upper()] = handler

    def resolve(
        self, method: str, path: str
    ) -> tuple[Callable | None, dict[str, str], list[str]]:
        validate_request_path(path)
        raw_path = path.split("?", 1)[0]
        # Split on raw '/' BEFORE percent-decoding so %2F stays inside a single segment
        raw_segments = [s for s in raw_path.strip("/").split("/") if s]
        m = method.upper()

        matched_allowed: set[str] = set()
        matched_params_fallback: dict[str, str] | None = None

        def _dfs(
            node: _Node, idx: int, params: dict[str, str]
        ) -> tuple[Callable, dict[str, str], list[str]] | None:
            nonlocal matched_params_fallback

            if idx == len(raw_segments):
                # Exact terminal match has priority over wildcard matching empty
                if node.handlers:
                    eff = _effective_methods(node.handlers)
                    handler = _match_method(node.handlers, m)
                    if handler is not None:
                        return handler, dict(params), sorted(eff)
                    matched_allowed.update(eff)
                    if matched_params_fallback is None:
                        matched_params_fallback = dict(params)

                # Wildcard can match empty trailing segment
                for wc in node.wildcard_children:
                    next_params = dict(params)
                    next_params[wc.name] = ""
                    res = _dfs(wc.node, idx, next_params)
                    if res is not None:
                        return res
                return None

            raw_seg = raw_segments[idx]
            decoded_seg = unquote(raw_seg)

            # 1. Static exact match
            static_child = node.static.get(decoded_seg)
            if static_child is not None:
                res = _dfs(static_child, idx + 1, params)
                if res is not None:
                    return res

            # 2. Regex-constrained parameter match
            for rc in node.regex_children:
                if rc.regex.fullmatch(decoded_seg) is not None:
                    next_params = dict(params)
                    next_params[rc.name] = decoded_seg
                    res = _dfs(rc.node, idx + 1, next_params)
                    if res is not None:
                        return res

            # 3. Plain parameter match
            for pc in node.param_children:
                next_params = dict(params)
                next_params[pc.name] = decoded_seg
                res = _dfs(pc.node, idx + 1, next_params)
                if res is not None:
                    return res

            # 4. Wildcard match (consumes remaining segments, supports backtracking if non-terminal)
            for wc in node.wildcard_children:
                if not wc.node.has_children():
                    value = "/".join(unquote(s) for s in raw_segments[idx:])
                    next_params = dict(params)
                    next_params[wc.name] = value
                    res = _dfs(wc.node, len(raw_segments), next_params)
                    if res is not None:
                        return res
                else:
                    for end in range(len(raw_segments), idx - 1, -1):
                        value = "/".join(unquote(s) for s in raw_segments[idx:end])
                        next_params = dict(params)
                        next_params[wc.name] = value
                        res = _dfs(wc.node, end, next_params)
                        if res is not None:
                            return res

            return None

        hit = _dfs(self.root, 0, {})
        if hit is not None:
            return hit

        if matched_allowed:
            return None, matched_params_fallback or {}, sorted(matched_allowed)
        return None, {}, []
