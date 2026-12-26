from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def _decode_fully(value: str) -> str:
    previous = value
    # A few iterations also expose double/triple percent-encoded traversal.
    for _ in range(5):
        decoded = unquote(previous)
        if decoded == previous:
            break
        previous = decoded
    return previous


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Join a user-supplied relative path and guarantee it stays in base_dir."""
    if rel_path is None or not str(rel_path).strip():
        raise HTTPException(400, "invalid path")

    raw = str(rel_path)
    decoded = _decode_fully(raw)

    # Normalize Windows separators for segment inspection on all platforms.
    normalized = decoded.replace("\\", "/")
    normalized = normalized.lstrip("/")

    if not normalized:
        raise HTTPException(400, "invalid path")

    if "\x00" in normalized:
        raise HTTPException(400, "invalid path")

    # Reject absolute paths and Windows drive/UNC-style prefixes.
    if (
        os.path.isabs(decoded)
        or decoded.startswith(("/", "\\"))
        or (len(decoded) >= 2 and decoded[1] == ":")
        or decoded.startswith("\\\\")
    ):
        raise HTTPException(400, "invalid path")

    segments = normalized.split("/")
    if any(segment in ("..",) for segment in segments):
        raise HTTPException(400, "invalid path")

    base_path = Path(base_dir).resolve()
    candidate = (base_path / normalized).resolve()

    if candidate != base_path and base_path not in candidate.parents:
        raise HTTPException(400, "invalid path")

    return candidate
