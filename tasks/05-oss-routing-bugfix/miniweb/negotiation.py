from __future__ import annotations


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select best media type (legacy naive implementation ignoring q-values & specificity)."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    for raw in accept_header.split(","):
        media = raw.split(";")[0].strip().lower()
        if media == "*/*":
            return supported[0]
        for cand in supported:
            if cand.lower() == media:
                return cand
    return None
