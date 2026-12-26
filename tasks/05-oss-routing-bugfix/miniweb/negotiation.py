from __future__ import annotations


def _parse_accept(accept_header: str) -> list[tuple[str, str, float]]:
    """Parse an Accept header into (type, subtype, q) triples (lowercased)."""
    items: list[tuple[str, str, float]] = []
    for raw in accept_header.split(","):
        part = raw.strip()
        if not part:
            continue
        segs = part.split(";")
        media = segs[0].strip().lower()
        if "/" not in media:
            continue
        media_type, subtype = media.split("/", 1)
        q = 1.0
        for param in segs[1:]:
            param = param.strip()
            if "=" not in param:
                continue
            key, value = param.split("=", 1)
            if key.strip().lower() == "q":
                try:
                    q = float(value.strip())
                except ValueError:
                    q = 1.0
                q = max(0.0, min(1.0, q))
        items.append((media_type, subtype, q))
    return items


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """RFC-compliant content negotiation with q-values and specificity.

    Empty/None accept header -> supported[0]. For each supported candidate
    the most specific matching Accept entry (exact > type/* > */*) provides
    the score; q=0 explicitly rejects. Highest score wins, then higher
    match specificity, then supported list order. None if nothing acceptable.
    """
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    items = _parse_accept(accept_header)
    if not items:
        return None

    best_key: tuple | None = None
    best_choice: str | None = None
    for idx, cand in enumerate(supported):
        cand_l = cand.strip().lower()
        if "/" not in cand_l:
            continue
        cand_type, cand_sub = cand_l.split("/", 1)

        score: float | None = None
        specificity = 0
        for a_type, a_sub, q in items:
            if a_type == cand_type and a_sub == cand_sub:
                spec = 3
            elif a_type == cand_type and a_sub == "*":
                spec = 2
            elif a_type == "*" and a_sub == "*":
                spec = 1
            else:
                continue
            # most specific match wins; ties take the highest q
            if score is None or spec > specificity or (spec == specificity and q > score):
                score = q
                specificity = spec

        if score is None or score <= 0.0:
            continue  # not offered or explicitly rejected via q=0
        key = (score, specificity, -idx)
        if best_key is None or key > best_key:
            best_key = key
            best_choice = cand

    return best_choice
