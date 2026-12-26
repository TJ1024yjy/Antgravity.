from __future__ import annotations

import ntpath
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException

_MAX_DECODE_PASSES = 10


def _decode_and_check_parts(raw_value: str, *, reject_absolute: bool) -> list[str]:
    """Iteratively percent-decode raw_value and reject traversal patterns."""
    current = raw_value
    for _ in range(_MAX_DECODE_PASSES + 1):
        if "\x00" in current:
            raise HTTPException(400, "invalid path")
        normalized = current.replace("\\", "/")
        if reject_absolute and (
            normalized.startswith("/") or ntpath.splitdrive(normalized)[0]
        ):
            raise HTTPException(400, "invalid path")
        parts = normalized.split("/")
        if any(part == ".." for part in parts):
            raise HTTPException(400, "invalid path")
        nxt = unquote(current)
        if nxt == current:
            return [p for p in parts if p and p != "."]
        current = nxt
    raise HTTPException(400, "invalid path")


def validate_request_path(path: str) -> None:
    """Reject traversal segments, null bytes, or encoded/backslash traversal in a request path."""
    if "\x00" in path:
        raise HTTPException(400, "invalid path")
    for raw_seg in path.split("/"):
        if raw_seg:
            _decode_and_check_parts(raw_seg, reject_absolute=False)


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir, rejecting traversal and escapes."""
    if not isinstance(rel_path, str):
        raise HTTPException(400, "invalid path")

    clean_parts = _decode_and_check_parts(rel_path, reject_absolute=True)
    if not clean_parts:
        raise HTTPException(400, "invalid path")

    base = Path(base_dir).resolve(strict=False)
    candidate = base.joinpath(*clean_parts).resolve(strict=False)
    if candidate == base or not candidate.is_relative_to(base):
        raise HTTPException(403, "invalid path")
    return candidate
