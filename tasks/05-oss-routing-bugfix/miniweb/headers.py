from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive multi-value header container preserving insertion order."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        # lower-cased name -> list of (original name, value) in insertion order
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
        items = self._store.get(name.lower())
        return items[0][1] if items else default

    def get_list(self, name: str) -> list[str]:
        return [v for _, v in self._store.get(name.lower(), [])]

    def items(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for entries in self._store.values():
            out.extend(entries)
        return out

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._store