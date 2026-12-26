from __future__ import annotations

from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def _iterative_unquote(value: str, max_passes: int = 5) -> str:
    cur = value
    for _ in range(max_passes):
        nxt = unquote(cur)
        if nxt == cur:
            break
        cur = nxt
    return cur


def has_path_traversal(raw_path: str) -> bool:
    """Return True if raw or percent-decoded path contains traversal/backslash/null bytes."""
    if "\x00" in raw_path or "\\" in raw_path:
        return True
    cur = raw_path
    for _ in range(5):
        if "\x00" in cur or "\\" in cur:
            return True
        if any(seg == ".." for seg in cur.split("/")):
            return True
        nxt = unquote(cur)
        if nxt == cur:
            break
        cur = nxt
    if "\x00" in cur or "\\" in cur:
        return True
    if any(seg == ".." for seg in cur.split("/")):
        return True
    return False


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir, preventing traversal."""
    if not isinstance(rel_path, str) or not rel_path:
        raise HTTPException(400, "invalid path")

    if has_path_traversal(rel_path):
        raise HTTPException(400, "invalid path")

    decoded = _iterative_unquote(rel_path)
    if "\x00" in decoded or "\\" in decoded:
        raise HTTPException(400, "invalid path")

    cleaned = decoded.lstrip("/")
    if not cleaned:
        raise HTTPException(400, "invalid path")

    # Reject Windows drive letters (e.g., C:foo)
    if len(cleaned) >= 2 and cleaned[1] == ":" and cleaned[0].isalpha():
        raise HTTPException(400, "invalid path")

    # Reject any remaining '..' segments
    if any(seg == ".." for seg in cleaned.split("/")):
        raise HTTPException(400, "invalid path")

    base = Path(base_dir).resolve()
    target = (base / cleaned).resolve()
    if target == base or not target.is_relative_to(base):
        raise HTTPException(400, "invalid path")
    return target
