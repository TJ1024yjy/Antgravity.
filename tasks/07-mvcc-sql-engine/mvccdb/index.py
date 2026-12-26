from __future__ import annotations

from bisect import bisect_left, bisect_right
import threading
from typing import Any

_ORDER = 64  # Max keys per leaf / max keys per internal node (keep even >= 4)
_HALF = _ORDER // 2


class _LeafNode:
    __slots__ = ("keys", "buckets", "next")

    def __init__(self) -> None:
        self.keys: list[Any] = []
        self.buckets: list[dict[int, int]] = []
        self.next: _LeafNode | None = None


class _InternalNode:
    __slots__ = ("keys", "children")

    def __init__(self) -> None:
        self.keys: list[Any] = []
        self.children: list[_LeafNode | _InternalNode] = []


class SecondaryIndex:
    """Thread-safe MVCC secondary index combining an O(1) exact map, NULL bucket,
    and a pure-Python B+Tree for ordered range scans (<, <=, >, >=, BETWEEN).

    Each key maps to a {rid: refcount} dict so MVCC historical versions and
    savepoint/transaction rollbacks never drop a rid still referenced by another
    version in the version chain.
    """

    def __init__(self, name: str, col_idx: int, col_name: str, unique: bool = False):
        self.name = name
        self.col_idx = col_idx
        self.col_name = col_name
        self.unique = unique
        self._lock = threading.RLock()
        self._exact: dict[Any, dict[int, int]] = {}
        self._nulls: dict[int, int] = {}
        self._root: _LeafNode | _InternalNode = _LeafNode()
        self._leftmost: _LeafNode = self._root

    def add(self, key: Any, rid: int) -> None:
        with self._lock:
            if key is None:
                self._nulls[rid] = self._nulls.get(rid, 0) + 1
                return
            bucket = self._exact.get(key)
            if bucket is not None:
                bucket[rid] = bucket.get(rid, 0) + 1
                return
            new_bucket = {rid: 1}
            self._exact[key] = new_bucket
            self._btree_insert_new_key(key, new_bucket)

    def remove(self, key: Any, rid: int) -> None:
        with self._lock:
            if key is None:
                cnt = self._nulls.get(rid)
                if cnt is None:
                    return
                if cnt <= 1:
                    del self._nulls[rid]
                else:
                    self._nulls[rid] = cnt - 1
                return
            bucket = self._exact.get(key)
            if bucket is None:
                return
            cnt = bucket.get(rid)
            if cnt is None:
                return
            if cnt <= 1:
                del bucket[rid]
                if not bucket:
                    del self._exact[key]
                    self._btree_delete_empty_key(key)
            else:
                bucket[rid] = cnt - 1

    def lookup_eq(self, key: Any) -> list[int]:
        if key is None:
            return []
        with self._lock:
            bucket = self._exact.get(key)
            if not bucket:
                return []
            return list(bucket)

    def lookup_null(self) -> list[int]:
        with self._lock:
            if not self._nulls:
                return []
            return list(self._nulls)

    def lookup_in(self, keys: list[Any]) -> list[int]:
        with self._lock:
            seen: set[int] = set()
            for k in keys:
                if k is None:
                    continue
                bucket = self._exact.get(k)
                if bucket:
                    seen.update(bucket)
            return list(seen)

    def lookup_range(
        self,
        low: Any = None,
        low_inclusive: bool = True,
        high: Any = None,
        high_inclusive: bool = True,
        has_low: bool = False,
        has_high: bool = False,
    ) -> list[int]:
        with self._lock:
            if has_low and low is None:
                return []
            if has_high and high is None:
                return []

            if has_low:
                leaf = self._find_leaf(low)
                idx = bisect_left(leaf.keys, low) if low_inclusive else bisect_right(leaf.keys, low)
            else:
                leaf = self._leftmost
                idx = 0

            seen: set[int] = set()
            while leaf is not None:
                keys = leaf.keys
                buckets = leaf.buckets
                n = len(keys)
                while idx < n:
                    k = keys[idx]
                    if has_high:
                        if high_inclusive:
                            if k > high:
                                return list(seen)
                        else:
                            if k >= high:
                                return list(seen)
                    seen.update(buckets[idx])
                    idx += 1
                leaf = leaf.next
                idx = 0
            return list(seen)

    # ------------------------------------------------------------------
    # Internal B+Tree operations (caller holds self._lock)
    # ------------------------------------------------------------------

    def _find_leaf(self, key: Any) -> _LeafNode:
        node = self._root
        while isinstance(node, _InternalNode):
            idx = bisect_right(node.keys, key)
            node = node.children[idx]
        return node

    def _btree_insert_new_key(self, key: Any, bucket: dict[int, int]) -> None:
        res = self._insert_recursive(self._root, key, bucket)
        if res is not None:
            sep_key, right_child = res
            new_root = _InternalNode()
            new_root.keys = [sep_key]
            new_root.children = [self._root, right_child]
            self._root = new_root

    def _insert_recursive(
        self,
        node: _LeafNode | _InternalNode,
        key: Any,
        bucket: dict[int, int],
    ) -> tuple[Any, _LeafNode | _InternalNode] | None:
        if isinstance(node, _LeafNode):
            idx = bisect_left(node.keys, key)
            node.keys.insert(idx, key)
            node.buckets.insert(idx, bucket)
            if len(node.keys) <= _ORDER:
                return None
            # Split leaf
            right = _LeafNode()
            right.keys = node.keys[_HALF:]
            right.buckets = node.buckets[_HALF:]
            right.next = node.next
            node.keys = node.keys[:_HALF]
            node.buckets = node.buckets[:_HALF]
            node.next = right
            return (right.keys[0], right)

        child_idx = bisect_right(node.keys, key)
        split = self._insert_recursive(node.children[child_idx], key, bucket)
        if split is None:
            return None
        sep_key, right_child = split
        node.keys.insert(child_idx, sep_key)
        node.children.insert(child_idx + 1, right_child)
        if len(node.keys) <= _ORDER:
            return None
        # Split internal node
        mid = len(node.keys) // 2
        promote = node.keys[mid]
        right = _InternalNode()
        right.keys = node.keys[mid + 1:]
        right.children = node.children[mid + 1:]
        node.keys = node.keys[:mid]
        node.children = node.children[:mid + 1]
        return (promote, right)

    def _btree_delete_empty_key(self, key: Any) -> None:
        # Remove key from its leaf; if leaf becomes empty and is not the root, unlink it
        # and collapse single-child internal nodes to keep the tree balanced and clean.
        path: list[tuple[_InternalNode, int]] = []
        node = self._root
        while isinstance(node, _InternalNode):
            idx = bisect_right(node.keys, key)
            path.append((node, idx))
            node = node.children[idx]

        leaf = node
        k_idx = bisect_left(leaf.keys, key)
        if k_idx >= len(leaf.keys) or leaf.keys[k_idx] != key:
            return
        del leaf.keys[k_idx]
        del leaf.buckets[k_idx]

        if leaf.keys:
            # Update parent separator if the first key of a non-leftmost leaf changed
            if k_idx == 0:
                for parent, c_idx in reversed(path):
                    if c_idx > 0:
                        parent.keys[c_idx - 1] = leaf.keys[0]
                        break
            return

        if not path:
            # Root leaf is now empty (tree is empty)
            return

        # Unlink empty leaf from linked leaf list
        if self._leftmost is leaf:
            if leaf.next is not None:
                self._leftmost = leaf.next
        else:
            prev = self._leftmost
            while prev is not None and prev.next is not leaf:
                prev = prev.next
            if prev is not None:
                prev.next = leaf.next

        # Remove empty child upward
        for level in range(len(path) - 1, -1, -1):
            parent, c_idx = path[level]
            del parent.children[c_idx]
            if c_idx == 0:
                if parent.keys:
                    del parent.keys[0]
            else:
                del parent.keys[c_idx - 1]
            if parent.children:
                break

        # Collapse root if it is an internal node with a single child
        while isinstance(self._root, _InternalNode) and len(self._root.children) == 1:
            self._root = self._root.children[0]

        if not isinstance(self._root, _InternalNode) and not self._root.keys:
            self._leftmost = self._root
