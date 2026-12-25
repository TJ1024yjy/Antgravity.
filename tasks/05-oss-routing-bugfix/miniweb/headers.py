from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive header container supporting multi-value headers."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        self._store: dict[str, list[tuple[str, str]]] = {}
        if initial is not None:
            pairs = initial.items() if isinstance(initial, dict) else initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        self._store.setdefault(name.lower(), []).append((name, value))

    def set(self, name: str, value: str) -> None:
        self._store[name.lower()] = [(name, value)]

    def get(self, name: str, default: str | None = None) -> str | None:
        values = self._store.get(name.lower())
        return values[0][1] if values else default

    def get_list(self, name: str) -> list[str]:
        return [value for _, value in self._store.get(name.lower(), [])]

    def items(self) -> list[tuple[str, str]]:
        return [pair for values in self._store.values() for pair in values]

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._store
