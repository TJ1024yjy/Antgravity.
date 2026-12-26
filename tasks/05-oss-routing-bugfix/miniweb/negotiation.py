from __future__ import annotations


def _parse_accept_ranges(accept_header: str) -> list[tuple[str, str, float]]:
    ranges: list[tuple[str, str, float]] = []
    for raw in accept_header.split(","):
        part = raw.strip()
        if not part:
            continue
        pieces = part.split(";")
        media = pieces[0].strip().lower()
        if "/" not in media:
            continue
        m_parts = media.split("/")
        if len(m_parts) != 2:
            continue
        r_type, r_sub = m_parts[0].strip(), m_parts[1].strip()
        if not r_type or not r_sub:
            continue
        if r_type == "*" and r_sub != "*":
            continue

        q = 1.0
        valid = True
        for param in pieces[1:]:
            p = param.strip()
            if not p or "=" not in p:
                continue
            k, v = p.split("=", 1)
            if k.strip().lower() == "q":
                try:
                    q_val = float(v.strip())
                except ValueError:
                    valid = False
                    break
                if q_val < 0.0 or q_val > 1.0:
                    valid = False
                    break
                q = q_val
        if valid:
            ranges.append((r_type, r_sub, q))
    return ranges


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """RFC-compliant Accept content-type negotiation with q-values and specificity."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    ranges = _parse_accept_ranges(accept_header)
    if not ranges:
        return None

    best_candidate: str | None = None
    best_score: tuple[float, int, int] = (-1.0, -1, -1)

    for idx, cand in enumerate(supported):
        base_media = cand.split(";", 1)[0].strip().lower()
        if "/" not in base_media:
            continue
        c_type, c_sub = base_media.split("/", 1)
        c_type, c_sub = c_type.strip(), c_sub.strip()

        matched_spec = -1
        matched_q = -1.0
        for r_type, r_sub, q in ranges:
            if r_type == c_type and r_sub == c_sub:
                spec = 3
            elif r_type == c_type and r_sub == "*":
                spec = 2
            elif r_type == "*" and r_sub == "*":
                spec = 1
            else:
                continue
            if spec > matched_spec or (spec == matched_spec and q > matched_q):
                matched_spec = spec
                matched_q = q

        if matched_spec > 0 and matched_q > 0.0:
            score = (matched_q, matched_spec, -idx)
            if score > best_score:
                best_score = score
                best_candidate = cand

    return best_candidate
