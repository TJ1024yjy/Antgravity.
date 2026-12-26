from __future__ import annotations

import json
import os
import threading
from typing import Any
import zlib


class WALManager:
    """Crash-safe logical Write-Ahead Log storing atomic commit records as
    CRC32-protected JSON lines.

    Only COMMITTED transactions write to the WAL (as a single atomic line per commit).
    Uncommitted or rolled-back transactions never write any record to the WAL.
    Truncated or corrupt trailing lines from mid-write crashes are safely discarded.
    """

    def __init__(self, wal_path: str | None):
        self.wal_path = wal_path
        self._lock = threading.Lock()
        self._fh = None
        if wal_path is not None:
            parent = os.path.dirname(os.path.abspath(wal_path))
            if parent and not os.path.exists(parent):
                os.makedirs(parent, exist_ok=True)

    def read_committed_records(self) -> list[dict[str, Any]]:
        """Read and verify all valid committed records from an existing WAL file.

        If a torn/corrupt trailing line is encountered (e.g., from a mid-write crash),
        truncate the WAL file back to the end of the last valid committed record so
        subsequent appends remain valid and recoverable.
        """
        if self.wal_path is None or not os.path.exists(self.wal_path):
            return []

        records: list[dict[str, Any]] = []
        valid_end_offset = 0
        had_corrupt_tail = False

        with open(self.wal_path, "rb") as fh:
            while True:
                line_start = fh.tell()
                raw_line = fh.readline()
                if not raw_line:
                    break
                line_end = fh.tell()
                stripped = raw_line.strip()
                if not stripped:
                    valid_end_offset = line_end
                    continue
                try:
                    rec = json.loads(stripped.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    had_corrupt_tail = True
                    break
                if not isinstance(rec, dict) or "ops" not in rec or "crc" not in rec:
                    had_corrupt_tail = True
                    break
                payload = json.dumps(
                    {"txn": rec.get("txn"), "ts": rec.get("ts"), "ops": rec.get("ops")},
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode("utf-8")
                expected_crc = format(zlib.crc32(payload) & 0xFFFFFFFF, "08x")
                if rec.get("crc") != expected_crc:
                    had_corrupt_tail = True
                    break
                records.append(rec)
                valid_end_offset = line_end

        if had_corrupt_tail:
            with open(self.wal_path, "r+b") as fh:
                fh.truncate(valid_end_offset)
                fh.flush()

        return records

    def open_append(self) -> None:
        if self.wal_path is None:
            return
        with self._lock:
            if self._fh is None:
                self._fh = open(self.wal_path, "a", encoding="utf-8")

    def append_commit(self, txn_id: int, commit_ts: int, ops: list[list[Any]]) -> None:
        if self.wal_path is None or not ops:
            return
        body = {"txn": txn_id, "ts": commit_ts, "ops": ops}
        payload_str = json.dumps(body, separators=(",", ":"), sort_keys=True)
        crc = format(zlib.crc32(payload_str.encode("utf-8")) & 0xFFFFFFFF, "08x")
        record_line = json.dumps(
            {"txn": txn_id, "ts": commit_ts, "ops": ops, "crc": crc},
            separators=(",", ":"),
        ) + "\n"
        with self._lock:
            if self._fh is None:
                self._fh = open(self.wal_path, "a", encoding="utf-8")
            self._fh.write(record_line)
            self._fh.flush()

    def close(self) -> None:
        with self._lock:
            if self._fh is not None:
                try:
                    self._fh.flush()
                    os.fsync(self._fh.fileno())
                except OSError:
                    pass
                try:
                    self._fh.close()
                finally:
                    self._fh = None
