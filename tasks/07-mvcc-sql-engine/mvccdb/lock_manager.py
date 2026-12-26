from __future__ import annotations

from collections import deque
import threading
from typing import Any

from mvccdb.errors import DatabaseError, DeadlockError


class LockManager:
    """Exclusive row/key-level lock manager with FIFO direct lock handoff
    and dynamic Wait-For Graph (WFG) DFS cycle detection.

    No global transaction lock exists: independent keys are acquired and held
    completely concurrently. When a lock request would form a cycle in the WFG,
    the requesting transaction is immediately chosen as the deadlock victim and
    raises DeadlockError without ever sleeping.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._owner: dict[Any, int] = {}
        self._waiters: dict[Any, deque[tuple[int, threading.Event]]] = {}
        self._tx_locks: dict[int, set[Any]] = {}
        self._tx_wait_key: dict[int, Any] = {}
        self._closed = False

    def acquire(self, key: Any, tx_id: int) -> None:
        with self._lock:
            if self._closed:
                raise DatabaseError("Database is closed")

            owner = self._owner.get(key)
            if owner == tx_id:
                return  # Re-entrant lock acquisition

            if owner is None:
                self._owner[key] = tx_id
                held = self._tx_locks.get(tx_id)
                if held is None:
                    self._tx_locks[tx_id] = {key}
                else:
                    held.add(key)
                return

            # Check Wait-For Graph for cycle: tx_id -> owner -> ... -> tx_id
            if self._would_deadlock(tx_id, owner):
                raise DeadlockError(
                    f"Deadlock detected: transaction {tx_id} waiting on {key} held by transaction {owner}"
                )

            ev = threading.Event()
            self._tx_wait_key[tx_id] = key
            q = self._waiters.get(key)
            if q is None:
                q = deque()
                self._waiters[key] = q
            q.append((tx_id, ev))

        # Wait outside internal mutex so other transactions proceed unhindered
        ev.wait()

        with self._lock:
            if self._closed and self._owner.get(key) != tx_id:
                raise DatabaseError("Database is closed")
            # Ownership was already transferred directly to tx_id by release_all()

    def _would_deadlock(self, requester: int, target_owner: int) -> bool:
        visited: set[int] = set()
        curr: int | None = target_owner
        while curr is not None:
            if curr == requester:
                return True
            if curr in visited:
                return False
            visited.add(curr)
            wait_key = self._tx_wait_key.get(curr)
            if wait_key is None:
                return False
            curr = self._owner.get(wait_key)
        return False

    def release_all(self, tx_id: int) -> None:
        with self._lock:
            self._tx_wait_key.pop(tx_id, None)
            held = self._tx_locks.pop(tx_id, None)
            if not held:
                return
            for key in held:
                if self._owner.get(key) != tx_id:
                    continue
                q = self._waiters.get(key)
                if q:
                    next_tx, next_ev = q.popleft()
                    if not q:
                        del self._waiters[key]
                    # Direct ownership handoff eliminates wake-up races & stale WFG edges
                    self._owner[key] = next_tx
                    self._tx_wait_key.pop(next_tx, None)
                    next_held = self._tx_locks.get(next_tx)
                    if next_held is None:
                        self._tx_locks[next_tx] = {key}
                    else:
                        next_held.add(key)
                    next_ev.set()
                else:
                    del self._owner[key]

    def get_wait_for_graph(self) -> dict[int, int]:
        with self._lock:
            wfg: dict[int, int] = {}
            for waiter, key in self._tx_wait_key.items():
                owner = self._owner.get(key)
                if owner is not None:
                    wfg[waiter] = owner
            return wfg

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for q in self._waiters.values():
                for _, ev in q:
                    ev.set()
            self._waiters.clear()
            self._tx_wait_key.clear()
