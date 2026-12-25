from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import unquote

from miniweb.exceptions import HTTPException


def _repeated_unquote(value: str, max_rounds: int = 8) -> str:
    current = value
    for _ in range(max_rounds):
        decoded = unquote(current)
        if decoded == current:
            break
        current = decoded
    return current


def _invalid_path() -> HTTPException:
    return HTTPException(400, "invalid path")


def path_has_traversal(path: str) -> bool:
    """Return True if a raw request path contains traversal attempts."""
    if not path:
        return False
    current = path
    for _ in range(8):
        decoded = unquote(current)
        if "\x00" in decoded or "\\" in decoded:
            return True
        normalized = decoded.replace("\\", "/")
        if any(seg == ".." for seg in normalized.split("/")):
            return True
        if decoded == current:
            break
        current = decoded
    # also catch percent-encoded backslash/traversal on the raw string
    if ".." in current:
        for seg in current.replace("\\", "/").split("/"):
            if seg == "..":
                return True
    return False


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Join a user-supplied relative path under base_dir, rejecting traversal."""
    if not isinstance(rel_path, str) or not rel_path:
        raise _invalid_path()

    decoded = _repeated_unquote(rel_path)
    if "\x00" in decoded or "\\" in decoded:
        raise _invalid_path()

    # Reject any parent-directory segment after all decoding layers.
    segments = decoded.split("/")
    if any(seg == ".." for seg in segments):
        raise _invalid_path()

    # Reject Windows drive-qualified paths.
    drive, _ = os.path.splitdrive(decoded)
    if drive:
        raise _invalid_path()

    cleaned = decoded.lstrip("/")
    if not cleaned or cleaned in (".",):
        raise _invalid_path()

    base = Path(base_dir).resolve()
    target = (base / cleaned).resolve()

    try:
        common = os.path.commonpath([str(base), str(target)])
    except ValueError:
        raise _invalid_path()
    if os.path.normcase(common) != os.path.normcase(str(base)):
        raise _invalid_path()
    if target == base:
        raise _invalid_path()
    return target
