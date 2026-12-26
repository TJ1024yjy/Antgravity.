from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive, multi-value preserving HTTP header container."""

    def __init__(
        self,
        initial: "Headers | dict[str, str] | Iterable[tuple[str, str]] | None" = None,
    ):
        self._items: list[tuple[str, str]] = []
        if initial is not None:
            if isinstance(initial, Headers):
                self._items = list(initial._items)
            elif isinstance(initial, dict):
                for k, v in initial.items():
                    self.add(k, v)
            else:
                for k, v in initial:
                    self.add(k, v)

    def add(self, name: str, value: str) -> None:
        self._items.append((name, value))

    def set(self, name: str, value: str) -> None:
        target = name.lower()
        self._items = [(k, v) for (k, v) in self._items if k.lower() != target]
        self._items.append((name, value))

    def get(self, name: str, default: str | None = None) -> str | None:
        target = name.lower()
        for k, v in self._items:
            if k.lower() == target:
                return v
        return default

    def get_list(self, name: str) -> list[str]:
        target = name.lower()
        return [v for (k, v) in self._items if k.lower() == target]

    def items(self) -> list[tuple[str, str]]:
        return list(self._items)

    def __contains__(self, name: str) -> bool:
        target = name.lower()
        return any(k.lower() == target for (k, _) in self._items)
