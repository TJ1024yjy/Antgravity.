from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive, multi-value preserving HTTP header container."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        # lowercase name -> ordered list of (original_case_name, value)
        self._store: dict[str, list[tuple[str, str]]] = {}
        if initial is not None:
            if isinstance(initial, Headers):
                pairs = initial.items()
            elif isinstance(initial, dict):
                pairs = initial.items()
            else:
                pairs = initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        key = name.lower()
        self._store.setdefault(key, []).append((name, str(value)))

    def set(self, name: str, value: str) -> None:
        self._store[name.lower()] = [(name, str(value))]

    def get(self, name: str, default: str | None = None) -> str | None:
        items = self._store.get(name.lower())
        if not items:
            return default
        return items[0][1]

    def get_list(self, name: str) -> list[str]:
        items = self._store.get(name.lower())
        return [v for _, v in items] if items else []

    def items(self) -> list[tuple[str, str]]:
        result: list[tuple[str, str]] = []
        for entries in self._store.values():
            result.extend(entries)
        return result

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._store
