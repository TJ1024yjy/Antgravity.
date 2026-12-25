from __future__ import annotations

import os
from pathlib import Path

from miniweb.exceptions import HTTPException


def safe_join(base_dir: str | Path, rel_path: str) -> Path:
    """Join a user-supplied relative path under base_dir (legacy naive implementation)."""
    # Bug: does not decode percent-encoding, normalize backslashes, or check containment!
    cleaned = rel_path.lstrip("/")
    if not cleaned:
        raise HTTPException(400, "invalid path")
    return Path(os.path.join(str(base_dir), cleaned))
