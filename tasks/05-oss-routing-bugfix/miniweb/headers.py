from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive multi-value HTTP header container."""

    def __init__(
        self,
        initial: dict[str, str] | Iterable[tuple[str, str]] | None = None,
    ):
        self._store: dict[str, list[tuple[str, str]]] = {}
        if initial is not None:
            pairs = initial.items() if isinstance(initial, dict) else initial
            for name, value in pairs:
                self.add(name, value)

    def add(self, name: str, value: str) -> None:
        key = name.lower()
        self._store.setdefault(key, []).append((name, str(value)))

    def set(self, name: str, value: str) -> None:
        self._store[name.lower()] = [(name, str(value))]

    def get(self, name: str, default: str | None = None) -> str | None:
        values = self._store.get(name.lower())
        return values[0][1] if values else default

    def get_list(self, name: str) -> list[str]:
        return [value for _, value in self._store.get(name.lower(), [])]

    def items(self) -> list[tuple[str, str]]:
        result: list[tuple[str, str]] = []
        for values in self._store.values():
            result.extend(values)
        return result

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and name.lower() in self._store
