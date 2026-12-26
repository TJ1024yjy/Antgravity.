from __future__ import annotations

from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Join a user-supplied relative path under base_dir with traversal protection.

    Rejects '..', percent-encoded / double-encoded traversal, backslash
    separators, NUL bytes and anything resolving outside base_dir.
    """
    if rel_path is None:
        raise HTTPException(400, "invalid path")
    decoded = rel_path
    for _ in range(8):
        nxt = unquote(decoded)
        if nxt == decoded:
            break
        decoded = nxt
    if "\x00" in decoded or "\\" in decoded:
        raise HTTPException(400, "invalid path")
    parts = decoded.split("/")
    if any(p == ".." for p in parts):
        raise HTTPException(400, "invalid path")
    cleaned = decoded.lstrip("/")
    if not cleaned:
        raise HTTPException(400, "invalid path")
    base = Path(base_dir).resolve()
    target = (base / cleaned).resolve()
    if not target.is_relative_to(base):
        raise HTTPException(400, "invalid path")
    return target