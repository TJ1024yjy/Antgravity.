from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import unquote

from miniweb.security import is_safe_request_path


@dataclass
class _Node:
    static: dict[str, "_Node"] = field(default_factory=dict)
    regex_children: list[tuple[str, str, re.Pattern[str], "_Node"]] = field(default_factory=list)
    param_children: list[tuple[str, "_Node"]] = field(default_factory=list)
    wildcard_children: list[tuple[str, "_Node"]] = field(default_factory=list)
    handlers: dict[str, Callable] = field(default_factory=dict)

    def has_children(self) -> bool:
        return bool(
            self.static
            or self.regex_children
            or self.param_children
            or self.wildcard_children
        )


class Router:
    """Segment trie router with priority ordering, full DFS backtracking, regex/wildcard params,
    safe percent-decoding, HEAD->GET fallback, and 405 Allow aggregation."""

    def __init__(self):
        self.root = _Node()

    def add_route(self, path: str, methods: list[str], handler: Callable) -> None:
        trimmed = path.strip("/")
        segments = trimmed.split("/") if trimmed else []
        node = self.root

        for seg in segments:
            if seg.startswith("{") and seg.endswith("}"):
                inner = seg[1:-1]
                if ":" in inner:
                    name, spec = inner.split(":", 1)
                    if spec == "*":
                        child = None
                        for w_name, w_node in node.wildcard_children:
                            if w_name == name:
                                child = w_node
                                break
                        if child is None:
                            child = _Node()
                            node.wildcard_children.append((name, child))
                        node = child
                    else:
                        child = None
                        for r_name, r_spec, _, r_node in node.regex_children:
                            if r_name == name and r_spec == spec:
                                child = r_node
                                break
                        if child is None:
                            compiled = re.compile(spec)
                            child = _Node()
                            node.regex_children.append((name, spec, compiled, child))
                        node = child
                else:
                    name = inner
                    child = None
                    for p_name, p_node in node.param_children:
                        if p_name == name:
                            child = p_node
                            break
                    if child is None:
                        child = _Node()
                        node.param_children.append((name, child))
                    node = child
            else:
                node = node.static.setdefault(seg, _Node())

        for m in methods:
            node.handlers[m.upper()] = handler

    def resolve(self, method: str, path: str) -> tuple[Callable | None, dict[str, str], list[str]]:
        if not is_safe_request_path(path):
            return None, {}, []

        trimmed = path.strip("/")
        raw_segments = trimmed.split("/") if trimmed else []
        n_segs = len(raw_segments)

        matches: list[tuple[_Node, dict[str, str]]] = []

        def dfs(node: _Node, idx: int, current_params: dict[str, str]) -> None:
            if idx == n_segs:
                if node.handlers:
                    matches.append((node, dict(current_params)))
                # Wildcard at this node can also match an empty remaining segment at lowest priority
                for w_name, w_child in node.wildcard_children:
                    next_params = dict(current_params)
                    next_params[w_name] = ""
                    if w_child.handlers:
                        matches.append((w_child, next_params))
                    if w_child.has_children():
                        dfs(w_child, idx, next_params)
                return

            raw_seg = raw_segments[idx]
            decoded_seg = unquote(raw_seg)

            if raw_seg != "":
                # 1. Static exact match
                static_child = node.static.get(decoded_seg)
                if static_child is not None:
                    dfs(static_child, idx + 1, current_params)

                # 2. Regex-constrained parameter match (full-segment anchored)
                for r_name, _, pattern, r_child in node.regex_children:
                    if pattern.fullmatch(decoded_seg):
                        next_params = dict(current_params)
                        next_params[r_name] = decoded_seg
                        dfs(r_child, idx + 1, next_params)

                # 3. Plain single-segment parameter match
                for p_name, p_child in node.param_children:
                    next_params = dict(current_params)
                    next_params[p_name] = decoded_seg
                    dfs(p_child, idx + 1, next_params)

            # 4. Catch-all wildcard parameter match ({path:*})
            for w_name, w_child in node.wildcard_children:
                if not w_child.has_children():
                    val = "/".join(unquote(s) for s in raw_segments[idx:])
                    if w_child.handlers:
                        next_params = dict(current_params)
                        next_params[w_name] = val
                        matches.append((w_child, next_params))
                else:
                    for end_idx in range(n_segs, idx - 1, -1):
                        val = "/".join(unquote(s) for s in raw_segments[idx:end_idx])
                        next_params = dict(current_params)
                        next_params[w_name] = val
                        dfs(w_child, end_idx, next_params)

        dfs(self.root, 0, {})

        if not matches:
            return None, {}, []

        allowed_set: set[str] = set()
        for matched_node, _ in matches:
            allowed_set.update(matched_node.handlers.keys())
        if "GET" in allowed_set:
            allowed_set.add("HEAD")
        allowed = sorted(allowed_set)

        m = method.upper()
        for matched_node, matched_params in matches:
            if m != "HEAD":
                if m in matched_node.handlers:
                    return matched_node.handlers[m], matched_params, allowed
            else:
                if "HEAD" in matched_node.handlers:
                    return matched_node.handlers["HEAD"], matched_params, allowed
                if "GET" in matched_node.handlers:
                    return matched_node.handlers["GET"], matched_params, allowed

        return None, matches[0][1], allowed
