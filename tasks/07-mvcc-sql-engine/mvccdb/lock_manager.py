from __future__ import annotations

import threading
from typing import Any

from mvccdb.errors import DeadlockError

LockKey = tuple[Any, ...]


class LockManager:
    """Fine-grained per-row & per-PK exclusive lock manager with explicit Wait-For Graph
    DFS deadlock cycle detection and direct FIFO lock handoff.

    - Disjoint rows NEVER contend: the internal mutex is only held for O(1)/O(V+E)
      in-memory table updates and never while waiting.
    - Every wait edge insertion triggers an immediate DFS cycle check over the
      authoritative Wait-For Graph (waiting_for -> holders).
    - Direct lock handoff on release wakes the exact next waiter via a per-txn
      threading.Event for sub-millisecond wakeup latency.
    """

    def __init__(self) -> None:
        self._mutex = threading.Lock()
        # lock_key -> owner txn_id
        self._holders: dict[LockKey, int] = {}
        # lock_key -> FIFO list of waiting txn_ids
        self._waiters: dict[LockKey, list[int]] = {}
        # txn_id -> set of held lock_keys
        self._txn_locks: dict[int, set[LockKey]] = {}
        # txn_id -> lock_key currently waiting on
        self._waiting_for: dict[int, LockKey] = {}
        # txn_id -> Event to signal wakeup
        self._waiter_events: dict[int, threading.Event] = {}
        # txn_id marked as deadlock victim while waiting (edge case during handoff)
        self._aborted_waiters: set[int] = set()

    def _has_cycle_from(self, start_txn: int) -> bool:
        """DFS over Wait-For Graph starting at `start_txn` to detect any cycle
        returning to `start_txn`. Must be called with `self._mutex` held."""
        visited: set[int] = set()
        stack: list[int] = [start_txn]
        while stack:
            curr = stack.pop()
            if curr in visited:
                continue
            visited.add(curr)
            key = self._waiting_for.get(curr)
            if key is None:
                continue
            holder = self._holders.get(key)
            if holder is not None:
                if holder == start_txn:
                    return True
                if holder not in visited:
                    stack.append(holder)
        return False

    def acquire(self, txn_id: int, key: LockKey) -> bool:
        """Acquire exclusive lock on `key` for `txn_id`.

        Returns True if newly acquired, False if already held (re-entrant).
        Raises DeadlockError immediately if waiting would create a cycle in
        the Wait-For Graph.
        """
        with self._mutex:
            holder = self._holders.get(key)
            if holder == txn_id:
                return False

            if holder is None:
                self._holders[key] = txn_id
                held = self._txn_locks.get(txn_id)
                if held is None:
                    self._txn_locks[txn_id] = {key}
                else:
                    held.add(key)
                return True

            # Contention: tentatively add edge txn_id -> holder via waiting_for[txn_id] = key
            self._waiting_for[txn_id] = key
            if self._has_cycle_from(txn_id):
                del self._waiting_for[txn_id]
                raise DeadlockError(
                    f"Deadlock detected for transaction {txn_id} waiting on lock {key} held by {holder}"
                )

            ev = threading.Event()
            self._waiter_events[txn_id] = ev
            q = self._waiters.get(key)
            if q is None:
                self._waiters[key] = [txn_id]
            else:
                q.append(txn_id)

        # Wait outside the mutex until direct handoff grants us the lock or marks us victim
        ev.wait()

        with self._mutex:
            if txn_id in self._aborted_waiters:
                self._aborted_waiters.discard(txn_id)
                raise DeadlockError(
                    f"Deadlock detected during lock handoff for transaction {txn_id} on lock {key}"
                )
            # Lock has already been handed off directly to txn_id
            return True

    def _release_locked(self, txn_id: int, key: LockKey) -> None:
        """Release a single lock key held by `txn_id`. Must hold `self._mutex`."""
        if self._holders.get(key) != txn_id:
            return
        held = self._txn_locks.get(txn_id)
        if held is not None:
            held.discard(key)
            if not held:
                del self._txn_locks[txn_id]

        q = self._waiters.get(key)
        if q:
            next_txn = q.pop(0)
            if not q:
                del self._waiters[key]
            # Direct FIFO handoff
            self._holders[key] = next_txn
            self._waiting_for.pop(next_txn, None)
            next_held = self._txn_locks.get(next_txn)
            if next_held is None:
                self._txn_locks[next_txn] = {key}
            else:
                next_held.add(key)
            ev = self._waiter_events.pop(next_txn, None)
            if ev is not None:
                ev.set()

            # Re-verify remaining waiters on `key` (their wait-for target just changed to `next_txn`)
            remaining = self._waiters.get(key)
            if remaining:
                victims: list[int] = []
                for w in list(remaining):
                    if self._has_cycle_from(w):
                        victims.append(w)
                for v in victims:
                    remaining.remove(v)
                    self._waiting_for.pop(v, None)
                    self._aborted_waiters.add(v)
                    wev = self._waiter_events.pop(v, None)
                    if wev is not None:
                        wev.set()
                if not remaining:
                    self._waiters.pop(key, None)
        else:
            del self._holders[key]

    def release(self, txn_id: int, key: LockKey) -> None:
        """Release a single lock key held by `txn_id` (used e.g. on SAVEPOINT rollback)."""
        with self._mutex:
            self._release_locked(txn_id, key)

    def release_all(self, txn_id: int) -> None:
        """Release ALL locks held by `txn_id` (on COMMIT or ROLLBACK/ABORT)."""
        with self._mutex:
            # Clean up any stray wait state just in case
            wkey = self._waiting_for.pop(txn_id, None)
            if wkey is not None:
                q = self._waiters.get(wkey)
                if q and txn_id in q:
                    q.remove(txn_id)
                    if not q:
                        del self._waiters[wkey]
            ev = self._waiter_events.pop(txn_id, None)
            if ev is not None:
                ev.set()
            self._aborted_waiters.discard(txn_id)

            held = self._txn_locks.get(txn_id)
            if not held:
                return
            for key in list(held):
                self._release_locked(txn_id, key)

    def held_locks(self, txn_id: int) -> set[LockKey]:
        with self._mutex:
            return set(self._txn_locks.get(txn_id, ()))
