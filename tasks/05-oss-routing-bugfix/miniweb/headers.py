from __future__ import annotations

from typing import Iterable, Iterator


class Headers:
    """Case-insensitive multi-value HTTP header container preserving insertion order."""

    def __init__(
        self,
        initial: dict[str, str] | Iterable[tuple[str, str]] | "Headers" | None = None,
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
        self._items.append((str(name), str(value)))

    def set(self, name: str, value: str) -> None:
        target = name.lower()
        name_s = str(name)
        val_s = str(value)
        new_items: list[tuple[str, str]] = []
        replaced = False
        for k, v in self._items:
            if k.lower() == target:
                if not replaced:
                    new_items.append((name_s, val_s))
                    replaced = True
            else:
                new_items.append((k, v))
        if not replaced:
            new_items.append((name_s, val_s))
        self._items = new_items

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

    def keys(self) -> list[str]:
        return [k for k, _ in self._items]

    def values(self) -> list[str]:
        return [v for _, v in self._items]

    def remove(self, name: str) -> None:
        target = name.lower()
        self._items = [(k, v) for k, v in self._items if k.lower() != target]

    def copy(self) -> "Headers":
        return Headers(self._items)

    def __contains__(self, name: object) -> bool:
        if not isinstance(name, str):
            return False
        target = name.lower()
        return any(k.lower() == target for k, _ in self._items)

    def __getitem__(self, name: str) -> str:
        val = self.get(name)
        if val is None and name not in self:
            raise KeyError(name)
        return val  # type: ignore[return-value]

    def __setitem__(self, name: str, value: str) -> None:
        self.set(name, value)

    def __delitem__(self, name: str) -> None:
        if name not in self:
            raise KeyError(name)
        self.remove(name)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[str]:
        return iter(k for k, _ in self._items)

    def __repr__(self) -> str:
        return f"Headers({self._items!r})"
