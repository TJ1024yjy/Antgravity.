from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def _bad_path() -> HTTPException:
    return HTTPException(400, "invalid path")


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Safely join a user-supplied relative path under base_dir."""
    if rel_path is None or not str(rel_path).strip():
        raise _bad_path()

    # Repeatedly percent-decode to defeat single/double/multi-encoded traversal (%2e%2e, %252e%252e, %2E%2E%2F).
    decoded = str(rel_path)
    for _ in range(6):
        nxt = unquote(decoded)
        if nxt == decoded:
            break
        decoded = nxt

    # Normalize Windows backslashes to forward slashes and reject NUL bytes.
    if "\x00" in decoded:
        raise _bad_path()
    normalized = decoded.replace("\\", "/")

    # Reject Windows drive prefixes (C:, C:/...) and UNC paths.
    if ":" in normalized.split("/", 1)[0]:
        raise _bad_path()

    raw_parts = normalized.split("/")
    parts: list[str] = []
    for seg in raw_parts:
        if seg in ("", "."):
            continue
        if seg == "..":
            raise _bad_path()
        parts.append(seg)

    if not parts:
        raise _bad_path()

    base_path = Path(base_dir)
    resolved_base = base_path.resolve()
    candidate = base_path.joinpath(*parts)
    resolved_candidate = candidate.resolve()

    # Containment check prevents escaping via symlinks or residual traversal.
    if resolved_candidate != resolved_base and not resolved_candidate.is_relative_to(resolved_base):
        raise _bad_path()

    return candidate
