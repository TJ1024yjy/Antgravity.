from __future__ import annotations

import os
import re
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException

_MAX_UNQUOTE_ROUNDS = 8
_DRIVE_PREFIX_RE = re.compile(r"^[a-zA-Z]:")


def _iter_unquote_layers(value: str) -> list[str] | None:
    """Decode percent-encoding iteratively up to a fixed point.

    Returns None if decoding fails to stabilize within _MAX_UNQUOTE_ROUNDS.
    """
    layers = [value]
    cur = value
    for _ in range(_MAX_UNQUOTE_ROUNDS):
        nxt = unquote(cur)
        if nxt == cur:
            return layers
        layers.append(nxt)
        cur = nxt
    return None


def is_safe_request_path(path: str) -> bool:
    """Return False if path contains null bytes, backslashes, or '..' segments (raw or percent-encoded)."""
    if not isinstance(path, str):
        return False
    layers = _iter_unquote_layers(path)
    if layers is None:
        return False
    for layer in layers:
        if "\x00" in layer or "\\" in layer:
            return False
        for seg in layer.split("/"):
            if seg == "..":
                return False
    return True


def validate_request_path(path: str) -> None:
    """Raise HTTPException(400) if request path contains traversal, backslashes, or null bytes."""
    if not is_safe_request_path(path):
        raise HTTPException(400, "invalid path")


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir, rejecting all traversal attempts."""
    if not isinstance(rel_path, str) or not rel_path:
        raise HTTPException(400, "invalid path")

    layers = _iter_unquote_layers(rel_path)
    if layers is None:
        raise HTTPException(400, "invalid path")

    for layer in layers:
        if "\x00" in layer or "\\" in layer:
            raise HTTPException(400, "invalid path")
        stripped = layer.lstrip("/")
        if _DRIVE_PREFIX_RE.match(stripped) or os.path.splitdrive(stripped)[0]:
            raise HTTPException(400, "invalid path")
        for seg in layer.split("/"):
            if seg == "..":
                raise HTTPException(400, "invalid path")

    decoded = layers[-1].lstrip("/")
    if not decoded:
        raise HTTPException(400, "invalid path")

    parts = [seg for seg in decoded.split("/") if seg and seg != "."]
    if not parts:
        raise HTTPException(400, "invalid path")
    if _DRIVE_PREFIX_RE.match(parts[0]):
        raise HTTPException(400, "invalid path")

    base_path = Path(base_dir)
    candidate = base_path.joinpath(*parts)

    try:
        base_resolved = base_path.resolve()
        cand_resolved = candidate.resolve()
    except OSError as exc:
        raise HTTPException(400, "invalid path") from exc

    if cand_resolved == base_resolved or not cand_resolved.is_relative_to(base_resolved):
        raise HTTPException(400, "invalid path")

    return candidate
