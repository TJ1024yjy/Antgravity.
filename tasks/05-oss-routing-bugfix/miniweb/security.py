from __future__ import annotations

from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir.

    Rejects (HTTPException 400) any traversal attempt: literal or
    percent-encoded (incl. double-encoded) ``..`` segments, ``.`` tricks,
    backslash escapes, absolute paths, or any path that would escape
    base_dir.
    """
    if not isinstance(rel_path, str) or not rel_path.strip():
        raise HTTPException(400, "invalid path")

    # decode percent-encoding repeatedly (catches double encoding)
    decoded = rel_path
    for _ in range(3):
        unquoted = unquote(decoded)
        if unquoted == decoded:
            break
        decoded = unquoted

    if "\\" in decoded:
        raise HTTPException(400, "invalid path")

    raw_parts = decoded.replace("\\", "/").split("/")
    parts: list[str] = []
    for part in raw_parts:
        if part in ("", "."):
            continue
        if part == "..":
            raise HTTPException(400, "invalid path")
        parts.append(part)

    if not parts:
        raise HTTPException(400, "invalid path")

    base = Path(str(base_dir)).resolve()
    candidate = base.joinpath(*parts)
    resolved = candidate.resolve()
    if resolved != base and base not in resolved.parents:
        raise HTTPException(400, "invalid path")
    return resolved
