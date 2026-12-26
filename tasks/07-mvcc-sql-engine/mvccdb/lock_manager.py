from __future__ import annotations

from collections import defaultdict
import threading
from typing import Hashable

from mvccdb.errors import DeadlockError


class LockManager:
    """Fine-grained exclusive row/key lock manager with Wait-For Graph DFS deadlock detection."""

    def __init__(self) -> None:
        self._mu = threading.Lock()
        self._holders: dict[Hashable, int] = {}
        self._txn_locks: dict[int, set[Hashable]] = defaultdict(set)
        self._waiting_keys: dict[int, set[Hashable]] = defaultdict(set)
        self._key_conds: dict[Hashable, threading.Condition] = {}
        self._aborted_victims: set[int] = set()

    def _has_path(self, start_txn: int, target_txn: int) -> bool:
        """Return True if there is a directed wait-for path from start_txn to target_txn."""
        visited: set[int] = set()
        stack = [start_txn]
        while stack:
            curr = stack.pop()
            if curr == target_txn:
                return True
            if curr in visited:
                continue
            visited.add(curr)
            wkeys = self._waiting_keys.get(curr)
            if not wkeys:
                continue
            for wk in wkeys:
                holder = self._holders.get(wk)
                if holder is not None and holder != curr and holder not in visited:
                    if holder == target_txn:
                        return True
                    stack.append(holder)
        return False

    def acquire(self, txn_id: int, key: Hashable) -> bool:
        """
        Acquire exclusive lock on `key` for `txn_id`.
        Returns True if newly acquired, False if already held by `txn_id`.
        Raises DeadlockError immediately if waiting would close a cycle in the Wait-For Graph.
        """
        with self._mu:
            if txn_id in self._aborted_victims:
                self._aborted_victims.discard(txn_id)
                raise DeadlockError(f"Transaction {txn_id} aborted due to deadlock")

            holder = self._holders.get(key)
            if holder == txn_id:
                return False

            if holder is None:
                self._holders[key] = txn_id
                self._txn_locks[txn_id].add(key)
                return True

            # Adding edge txn_id -> holder: cycle exists iff holder can already reach txn_id!
            if self._has_path(holder, txn_id):
                raise DeadlockError(
                    f"Deadlock detected: transaction {txn_id} waiting on {holder} for {key}"
                )

            self._waiting_keys[txn_id].add(key)
            cond = self._key_conds.get(key)
            if cond is None:
                cond = threading.Condition(self._mu)
                self._key_conds[key] = cond

            try:
                while True:
                    cond.wait(timeout=0.05)

                    if txn_id in self._aborted_victims:
                        self._aborted_victims.discard(txn_id)
                        raise DeadlockError(f"Transaction {txn_id} aborted due to deadlock")

                    holder = self._holders.get(key)
                    if holder is None:
                        self._holders[key] = txn_id
                        self._txn_locks[txn_id].add(key)
                        return True

                    if holder == txn_id:
                        return False

                    if self._has_path(holder, txn_id):
                        raise DeadlockError(
                            f"Deadlock detected: transaction {txn_id} waiting on {holder} for {key}"
                        )
            finally:
                wset = self._waiting_keys.get(txn_id)
                if wset is not None:
                    wset.discard(key)
                    if not wset:
                        self._waiting_keys.pop(txn_id, None)

    def release(self, txn_id: int, key: Hashable) -> None:
        """Release a single lock (used when rolling back to a savepoint)."""
        with self._mu:
            if self._holders.get(key) == txn_id:
                del self._holders[key]
                tset = self._txn_locks.get(txn_id)
                if tset is not None:
                    tset.discard(key)
                    if not tset:
                        self._txn_locks.pop(txn_id, None)
                cond = self._key_conds.get(key)
                if cond is not None:
                    cond.notify_all()

    def release_all(self, txn_id: int) -> None:
        """Release all locks held by `txn_id` and wake all waiting transactions."""
        with self._mu:
            self._waiting_keys.pop(txn_id, None)
            self._aborted_victims.discard(txn_id)
            held = self._txn_locks.pop(txn_id, None)
            if not held:
                return
            for key in held:
                if self._holders.get(key) == txn_id:
                    del self._holders[key]
                    cond = self._key_conds.get(key)
                    if cond is not None:
                        cond.notify_all()
