from __future__ import annotations

from typing import Iterable


class Headers:
    """Case-insensitive, multi-value header container preserving insertion order."""

    def __init__(self, initial: dict[str, str] | Iterable[tuple[str, str]] | None = None):
        self._store: list[tuple[str, str]] = []
        if initial is not None:
            pairs = initial.items() if isinstance(initial, dict) else initial
            for k, v in pairs:
                self.add(k, v)

    def add(self, name: str, value: str) -> None:
        self._store.append((name, value))

    def set(self, name: str, value: str) -> None:
        low = name.lower()
        first_idx: int | None = None
        kept: list[tuple[str, str]] = []
        for k, v in self._store:
            if k.lower() == low:
                if first_idx is None:
                    first_idx = len(kept)
                continue
            kept.append((k, v))
        if first_idx is None:
            kept.append((name, value))
        else:
            kept.insert(first_idx, (name, value))
        self._store = kept

    def get(self, name: str, default: str | None = None) -> str | None:
        low = name.lower()
        for k, v in self._store:
            if k.lower() == low:
                return v
        return default

    def get_list(self, name: str) -> list[str]:
        low = name.lower()
        return [v for k, v in self._store if k.lower() == low]

    def items(self) -> list[tuple[str, str]]:
        return list(self._store)

    def __contains__(self, name: str) -> bool:
        low = name.lower()
        return any(k.lower() == low for k, _ in self._store)
