from __future__ import annotations


def _parse_accept(accept_header: str) -> list[tuple[str, float, int]]:
    """Return (media_range, q, specificity) entries from an Accept header."""
    entries: list[tuple[str, float, int]] = []
    for raw in accept_header.split(","):
        parts = raw.split(";")
        media = parts[0].strip().lower()
        if not media or media.count("/") != 1:
            continue
        main, sub = media.split("/", 1)
        if not main or not sub:
            continue
        q = 1.0
        for param in parts[1:]:
            if "=" not in param:
                continue
            key, value = param.split("=", 1)
            if key.strip().lower() != "q":
                continue
            try:
                q = float(value.strip())
            except ValueError:
                q = 0.0
        if q < 0.0 or q > 1.0:
            q = 0.0
        if main == "*" and sub == "*":
            specificity = 1
        elif sub == "*":
            specificity = 2
        else:
            specificity = 3
        entries.append((media, q, specificity))
    return entries


def _matches(media_range: str, candidate: str) -> bool:
    if media_range == "*/*":
        return True
    return media_range == candidate or (
        media_range.endswith("/*") and media_range[:-1] == candidate.split("/", 1)[0] + "/"
    )


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select the best supported media type according to RFC 9110 q-values."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    entries = _parse_accept(accept_header)
    best: tuple[float, int, int, str] | None = None
    for index, candidate in enumerate(supported):
        cand_lower = candidate.strip().lower()
        # For each candidate use the q of the most specific matching Accept item.
        match: tuple[int, float] | None = None
        for media, q, specificity in entries:
            if _matches(media, cand_lower):
                if match is None or (specificity, q) > match:
                    match = (specificity, q)
        if match is None:
            continue
        specificity, q = match
        if q <= 0:
            continue
        score = (q, specificity, -index, candidate)
        if best is None or score[:3] > best[:3]:
            best = score
    return best[3] if best is not None else None
