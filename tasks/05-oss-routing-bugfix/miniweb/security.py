from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def _decode_repeatedly(value: str) -> str:
    """Decode percent-encoding repeatedly to defeat double/triple encoding."""
    for _ in range(6):
        decoded = unquote(value)
        if decoded == value:
            break
        value = decoded
    return value


def _reject_traversal(value: str) -> list[str]:
    decoded = _decode_repeatedly(value).replace("\\", "/")
    if "\x00" in decoded:
        raise HTTPException(400, "invalid path")
    parts: list[str] = []
    for part in decoded.split("/"):
        if part in ("", "."):
            continue
        if part == ".." or ":" in part:
            raise HTTPException(400, "invalid path")
        parts.append(part)
    return parts


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Join a user-supplied relative path under base_dir, rejecting traversal."""
    if not rel_path or not rel_path.strip():
        raise HTTPException(400, "invalid path")
    decoded = _decode_repeatedly(rel_path)
    if decoded.startswith(("/", "\\")):
        raise HTTPException(400, "invalid path")
    parts = _reject_traversal(rel_path)
    if not parts:
        raise HTTPException(400, "invalid path")

    base = Path(base_dir).resolve()
    target = (base.joinpath(*parts)).resolve()
    if os.path.isabs(parts[0]) or (target != base and base not in target.parents):
        raise HTTPException(400, "invalid path")
    return target
