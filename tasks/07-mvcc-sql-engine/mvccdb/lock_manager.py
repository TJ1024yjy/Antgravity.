from __future__ import annotations

import threading

from mvccdb.errors import DeadlockError


class LockManager:
    """Row-level exclusive lock manager with Wait-For Graph cycle detection."""

    def __init__(self):
        self._cond = threading.Condition()
        self._owners: dict[tuple[str, int], int] = {}
        self._tx_locks: dict[int, set[tuple[str, int]]] = {}
        self._wait_for: dict[int, int] = {}

    def acquire(self, tx_id: int, table: str, row_id: int) -> None:
        key = (table, row_id)
        with self._cond:
            try:
                while True:
                    owner = self._owners.get(key)
                    if owner is None or owner == tx_id:
                        self._wait_for.pop(tx_id, None)
                        self._owners[key] = tx_id
                        self._tx_locks.setdefault(tx_id, set()).add(key)
                        return

                    # Wait-For Graph cycle detection (handles 2-cycles, 3-cycles, N-cycles).
                    cur: int | None = owner
                    visited: set[int] = set()
                    while cur is not None:
                        if cur == tx_id:
                            raise DeadlockError(f"Deadlock detected involving tx {tx_id}")
                        if cur in visited:
                            break
                        visited.add(cur)
                        cur = self._wait_for.get(cur)

                    self._wait_for[tx_id] = owner
                    self._cond.wait(timeout=0.05)
            except BaseException:
                self._wait_for.pop(tx_id, None)
                raise

    def release_all(self, tx_id: int) -> None:
        with self._cond:
            self._wait_for.pop(tx_id, None)
            keys = self._tx_locks.pop(tx_id, None)
            if keys:
                for key in keys:
                    if self._owners.get(key) == tx_id:
                        del self._owners[key]
                self._cond.notify_all()
