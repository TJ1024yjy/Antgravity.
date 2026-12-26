from __future__ import annotations


def _parse_accept(accept_header: str) -> list[tuple[str, float, int]]:
    """Return (media, q, specificity) items; specificity 3=exact, 2=type/*, 1=*/*."""
    items: list[tuple[str, float, int]] = []
    for raw in accept_header.split(","):
        parts = raw.split(";")
        media = parts[0].strip().lower()
        if not media:
            continue
        q = 1.0
        for param in parts[1:]:
            key, sep, value = param.partition("=")
            if sep and key.strip().lower() == "q":
                try:
                    q = float(value.strip())
                except ValueError:
                    q = 1.0
                if q < 0.0:
                    q = 0.0
                elif q > 1.0:
                    q = 1.0
        if media == "*/*":
            spec = 1
        elif media.endswith("/*"):
            spec = 2
        elif "/" in media:
            spec = 3
        else:
            continue
        items.append((media, q, spec))
    return items


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """RFC-style content negotiation with q-values and specificity precedence."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    items = _parse_accept(accept_header)
    best: tuple[float, int, int, str] | None = None  # (q, specificity, -index, candidate)
    for index, cand in enumerate(supported):
        cl = cand.strip().lower()
        ctype = cl.split("/", 1)[0]
        cand_q = 0.0
        cand_spec = 0
        for media, q, spec in items:
            if spec == 3:
                matched = media == cl
            elif spec == 2:
                matched = media == ctype + "/*"
            else:
                matched = True
            if not matched:
                continue
            # Most specific matching item defines the score; among equally
            # specific items take the highest q.
            if spec > cand_spec or (spec == cand_spec and q > cand_q):
                cand_spec = spec
                cand_q = q
        if cand_q <= 0.0:
            continue
        key = (cand_q, cand_spec, -index, cand)
        if best is None or key[:3] > best[:3]:
            best = key
    return best[3] if best is not None else None