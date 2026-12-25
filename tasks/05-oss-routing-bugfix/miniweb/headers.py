from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive header container (legacy single-value dict implementation)."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        self._store: dict[str, tuple[str, str]] = {}
        if initial is not None:
            pairs = initial.items() if isinstance(initial, dict) else initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        # Bug: overwrites existing values instead of preserving multi-value headers like Set-Cookie!
        self._store[name.lower()] = (name, value)

    def set(self, name: str, value: str) -> None:
        self._store[name.lower()] = (name, value)

    def get(self, name: str, default: str | None = None) -> str | None:
        item = self._store.get(name.lower())
        return item[1] if item is not None else default

    def get_list(self, name: str) -> list[str]:
        item = self._store.get(name.lower())
        return [item[1]] if item is not None else []

    def items(self) -> list[tuple[str, str]]:
        return list(self._store.values())

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._store
