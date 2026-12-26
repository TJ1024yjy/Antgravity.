from __future__ import annotations

import json
import os
import struct
import threading
from typing import Any
import zlib

_HEADER_STRUCT = struct.Struct(">II")  # (payload_len, crc32)
_HEADER_SIZE = _HEADER_STRUCT.size


def _encode_frame(record: dict[str, Any]) -> bytes:
    payload = json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER_STRUCT.pack(len(payload), crc) + payload


class WAL:
    """Append-only length-prefixed, CRC32-checksummed JSON Write-Ahead Log.

    Each frame: [uint32 payload_len][uint32 crc32][utf8 json payload].
    On recovery, only transactions with a valid COMMIT frame ("t": "C") are
    returned; uncommitted transactions, explicitly aborted transactions ("t": "R"),
    and truncated/corrupted trailing frames are discarded cleanly.
    """

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._fp = None

    def recover(self) -> tuple[list[dict[str, Any]], int]:
        """Read and verify WAL, truncate corrupt tail if any, and keep fd open for append."""
        committed_ops: list[dict[str, Any]] = []
        pending: dict[int, list[dict[str, Any]]] = {}
        max_tx_id = 0
        last_good_offset = 0
        file_size = 0

        if os.path.exists(self.path):
            file_size = os.path.getsize(self.path)
            with open(self.path, "rb") as rf:
                data = rf.read()
            pos = 0
            total = len(data)
            while pos + _HEADER_SIZE <= total:
                payload_len, expected_crc = _HEADER_STRUCT.unpack_from(data, pos)
                end = pos + _HEADER_SIZE + payload_len
                if end > total:
                    break  # Truncated tail
                payload = data[pos + _HEADER_SIZE:end]
                actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
                if actual_crc != expected_crc:
                    break  # Corrupted frame
                try:
                    rec = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break
                if not isinstance(rec, dict) or "t" not in rec or "tx" not in rec:
                    break

                pos = end
                last_good_offset = end
                tx_id = rec["tx"]
                if isinstance(tx_id, int) and tx_id > max_tx_id:
                    max_tx_id = tx_id
                rtype = rec["t"]
                if rtype == "C":
                    ops = pending.pop(tx_id, None)
                    if ops:
                        committed_ops.extend(ops)
                elif rtype == "R":
                    pending.pop(tx_id, None)
                else:
                    pending.setdefault(tx_id, []).append(rec)

        if os.path.exists(self.path) and last_good_offset < file_size:
            with open(self.path, "r+b") as tf:
                tf.truncate(last_good_offset)
                tf.flush()
                os.fsync(tf.fileno())

        self._fp = open(self.path, "ab")
        return committed_ops, max_tx_id

    def append_commit(self, tx_id: int, ops: list[dict[str, Any]]) -> None:
        if not ops:
            return
        frames = []
        for op in ops:
            rec = dict(op)
            rec["tx"] = tx_id
            frames.append(_encode_frame(rec))
        frames.append(_encode_frame({"t": "C", "tx": tx_id}))
        buf = b"".join(frames)
        with self._lock:
            if self._fp is None or self._fp.closed:
                return
            self._fp.write(buf)
            self._fp.flush()
            os.fsync(self._fp.fileno())

    def close(self) -> None:
        with self._lock:
            if self._fp is not None and not self._fp.closed:
                try:
                    self._fp.flush()
                finally:
                    self._fp.close()
            self._fp = None
