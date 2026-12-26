from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive multi-value HTTP header container preserving insertion order."""

    def __init__(
        self,
        initial: dict[str, str] | Iterable[tuple[str, str]] | Headers | None = None,
    ):
        self._items: list[tuple[str, str]] = []
        if initial is not None:
            if isinstance(initial, Headers):
                pairs: Iterable[tuple[str, str]] = initial.items()
            elif isinstance(initial, dict):
                pairs = initial.items()
            else:
                pairs = initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        self._items.append((name, value))

    def set(self, name: str, value: str) -> None:
        target = name.lower()
        new_items: list[tuple[str, str]] = []
        replaced = False
        for k, v in self._items:
            if k.lower() == target:
                if not replaced:
                    new_items.append((name, value))
                    replaced = True
            else:
                new_items.append((k, v))
        if not replaced:
            new_items.append((name, value))
        self._items = new_items

    def delete(self, name: str) -> None:
        target = name.lower()
        self._items = [(k, v) for k, v in self._items if k.lower() != target]

    def get(self, name: str, default: str | None = None) -> str | None:
        target = name.lower()
        for k, v in self._items:
            if k.lower() == target:
                return v
        return default

    def get_list(self, name: str) -> list[str]:
        target = name.lower()
        return [v for k, v in self._items if k.lower() == target]

    def items(self) -> list[tuple[str, str]]:
        return list(self._items)

    def copy(self) -> Headers:
        return Headers(self._items)

    def __contains__(self, name: str) -> bool:
        target = name.lower()
        return any(k.lower() == target for k, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __repr__(self) -> str:
        return f"Headers({self._items!r})"
