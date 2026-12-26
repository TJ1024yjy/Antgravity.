from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive header container supporting multi-value headers
    (e.g. repeated Set-Cookie), preserving insertion order and casing."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        # key -> [display_name, [values...]] with dict preserving order
        self._store: dict[str, list] = {}
        if initial is not None:
            pairs = initial.items() if isinstance(initial, dict) else initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        key = name.lower()
        entry = self._store.get(key)
        if entry is None:
            self._store[key] = [name, [value]]
        else:
            entry[1].append(value)

    def set(self, name: str, value: str) -> None:
        # replaces ALL previous values for this key
        self._store[name.lower()] = [name, [value]]

    def get(self, name: str, default: str | None = None) -> str | None:
        entry = self._store.get(name.lower())
        if entry is None or not entry[1]:
            return default
        return entry[1][0]

    def get_list(self, name: str) -> list[str]:
        entry = self._store.get(name.lower())
        if entry is None:
            return []
        return list(entry[1])

    def items(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for entry in self._store.values():
            display_name, values = entry
            for v in values:
                out.append((display_name, v))
        return out

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._store
