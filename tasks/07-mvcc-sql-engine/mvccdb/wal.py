from __future__ import annotations

import json
import os
import struct
from typing import Any
import zlib

from mvccdb.errors import DatabaseError

WAL_MAGIC = b"MVCCWAL1\n"
_FRAME_HDR = struct.Struct(">II")  # (payload_len, crc32)


class WALManager:
    """Crash-safe length-prefixed + CRC32 Write-Ahead Log."""

    def __init__(self, wal_path: str | None) -> None:
        self.wal_path = wal_path
        self._file = None

    def open_and_load(self) -> list[dict[str, Any]]:
        """Open WAL file, recover all valid committed batches, and truncate any torn tail frame."""
        if not self.wal_path:
            return []

        parent = os.path.dirname(os.path.abspath(self.wal_path))
        if parent and not os.path.exists(parent):
            os.makedirs(parent, exist_ok=True)

        records: list[dict[str, Any]] = []
        if not os.path.exists(self.wal_path) or os.path.getsize(self.wal_path) == 0:
            self._file = open(self.wal_path, "w+b")
            self._file.write(WAL_MAGIC)
            self._file.flush()
            return records

        f = open(self.wal_path, "r+b")
        magic = f.read(len(WAL_MAGIC))
        if magic != WAL_MAGIC:
            f.close()
            raise DatabaseError(f"Corrupted WAL header in {self.wal_path}")

        valid_offset = len(WAL_MAGIC)
        while True:
            hdr_bytes = f.read(_FRAME_HDR.size)
            if not hdr_bytes:
                break
            if len(hdr_bytes) < _FRAME_HDR.size:
                # Torn frame header at tail
                f.seek(valid_offset)
                f.truncate(valid_offset)
                break

            length, expected_crc = _FRAME_HDR.unpack(hdr_bytes)
            payload = f.read(length)
            if len(payload) < length:
                # Torn payload at tail
                f.seek(valid_offset)
                f.truncate(valid_offset)
                break

            actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                # Corrupted tail frame from incomplete crash write
                f.seek(valid_offset)
                f.truncate(valid_offset)
                break

            try:
                batch = json.loads(payload.decode("utf-8"))
            except Exception:
                f.seek(valid_offset)
                f.truncate(valid_offset)
                break

            records.append(batch)
            valid_offset = f.tell()

        f.seek(0, os.SEEK_END)
        self._file = f
        return records

    def append_commit(self, commit_ts: int, ops: list[dict[str, Any]]) -> None:
        """Append an atomic commit batch frame and flush to OS file buffer."""
        if self._file is None or not ops:
            return
        payload = json.dumps(
            {"ts": commit_ts, "ops": ops},
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        frame = _FRAME_HDR.pack(len(payload), crc) + payload
        self._file.write(frame)
        self._file.flush()

    def close(self) -> None:
        if self._file is not None:
            try:
                self._file.flush()
                os.fsync(self._file.fileno())
            except OSError:
                pass
            try:
                self._file.close()
            except OSError:
                pass
            self._file = None
