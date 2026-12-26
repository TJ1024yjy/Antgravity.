from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive header container preserving multi-value headers and insertion order."""

    def __init__(
        self,
        initial: "Headers | dict[str, str] | Iterable[tuple[str, str]] | None" = None,
    ):
        self._items: list[tuple[str, str]] = []
        if initial is not None:
            if isinstance(initial, Headers):
                pairs: Iterable[tuple[str, str]] = initial._items
            elif isinstance(initial, dict):
                pairs = initial.items()
            else:
                pairs = initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        self._items.append((name, value))

    def set(self, name: str, value: str) -> None:
        key = name.lower()
        new_items: list[tuple[str, str]] = []
        replaced = False
        for k, v in self._items:
            if k.lower() == key:
                if not replaced:
                    new_items.append((name, value))
                    replaced = True
            else:
                new_items.append((k, v))
        if not replaced:
            new_items.append((name, value))
        self._items = new_items

    def get(self, name: str, default: str | None = None) -> str | None:
        key = name.lower()
        for k, v in self._items:
            if k.lower() == key:
                return v
        return default

    def get_list(self, name: str) -> list[str]:
        key = name.lower()
        return [v for k, v in self._items if k.lower() == key]

    def items(self) -> list[tuple[str, str]]:
        return list(self._items)

    def copy(self) -> "Headers":
        return Headers(self._items)

    def __contains__(self, name: str) -> bool:
        key = name.lower()
        return any(k.lower() == key for k, _ in self._items)
