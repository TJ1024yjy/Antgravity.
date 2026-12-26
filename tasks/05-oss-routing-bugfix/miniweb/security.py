from __future__ import annotations

import re
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException

_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")
_MAX_UNQUOTE_ROUNDS = 10


def _iter_unquote_layers(value: str) -> list[str]:
    """Iteratively percent-decode value to detect single/double/nested encodings."""
    layers = [value]
    cur = value
    for _ in range(_MAX_UNQUOTE_ROUNDS):
        nxt = unquote(cur)
        if nxt == cur:
            return layers
        layers.append(nxt)
        cur = nxt
    # Still changing after max rounds indicates malicious nested percent-encoding
    if unquote(cur) != cur:
        raise HTTPException(400, "invalid path")
    return layers


def validate_request_path(path: str) -> None:
    """Reject HTTP request paths containing traversal segments, backslashes, or null bytes."""
    raw = path.split("?", 1)[0]
    for layer in _iter_unquote_layers(raw):
        if "\x00" in layer or "\\" in layer:
            raise HTTPException(400, "invalid path")
        for seg in layer.split("/"):
            if seg == "..":
                raise HTTPException(400, "invalid path")


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir."""
    if not isinstance(rel_path, str) or not rel_path:
        raise HTTPException(400, "invalid path")

    layers = _iter_unquote_layers(rel_path)
    for layer in layers:
        if "\x00" in layer or "\\" in layer:
            raise HTTPException(400, "invalid path")
        stripped = layer.lstrip("/")
        if _DRIVE_PREFIX_RE.match(stripped):
            raise HTTPException(400, "invalid path")
        for seg in layer.split("/"):
            if seg == ".." or _DRIVE_PREFIX_RE.match(seg):
                raise HTTPException(400, "invalid path")

    decoded = layers[-1]
    cleaned = decoded.lstrip("/")
    if not cleaned:
        raise HTTPException(400, "invalid path")

    base_resolved = Path(base_dir).resolve()
    target_resolved = (base_resolved / cleaned).resolve()

    if target_resolved == base_resolved or not target_resolved.is_relative_to(base_resolved):
        raise HTTPException(400, "invalid path")

    return target_resolved
