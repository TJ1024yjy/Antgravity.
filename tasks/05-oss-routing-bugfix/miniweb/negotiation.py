from __future__ import annotations


def _parse_accept(accept_header: str):
    """Parse Accept header into list of (type, subtype, q, order)."""
    ranges = []
    for idx, raw in enumerate(accept_header.split(",")):
        raw = raw.strip()
        if not raw:
            continue
        parts = [p.strip() for p in raw.split(";")]
        media = parts[0].lower()
        if "/" not in media:
            continue
        mtype, subtype = media.split("/", 1)
        mtype = mtype.strip()
        subtype = subtype.strip()
        if not mtype or not subtype:
            continue
        q = 1.0
        valid = True
        for param in parts[1:]:
            if not param:
                continue
            if "=" not in param:
                continue
            k, v = param.split("=", 1)
            if k.strip().lower() == "q":
                try:
                    q = float(v.strip())
                except ValueError:
                    valid = False
                    break
                if q < 0.0 or q > 1.0:
                    valid = False
                    break
        if not valid:
            continue
        ranges.append((mtype, subtype, q, idx))
    return ranges


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select the best supported media type according to RFC-style q negotiation."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    ranges = _parse_accept(accept_header)
    if not ranges:
        return None

    best_candidate = None
    best_q = -1.0
    best_spec = -1
    best_order = 10**9

    for order, candidate in enumerate(supported):
        cand = candidate.split(";", 1)[0].strip().lower()
        if "/" not in cand:
            continue
        ctype, csub = cand.split("/", 1)
        ctype = ctype.strip()
        csub = csub.strip()

        matched_q = None
        matched_spec = -1
        for mtype, subtype, q, _ in ranges:
            spec = -1
            if mtype == ctype and subtype == csub:
                spec = 3
            elif mtype == ctype and subtype == "*":
                spec = 2
            elif mtype == "*" and subtype == "*":
                spec = 1
            elif mtype != "*" and subtype == "*" and mtype == ctype:
                spec = 2
            if spec < 0:
                continue
            # For this candidate keep the most specific matching range.
            # If two ranges have identical specificity, the higher q wins.
            if spec > matched_spec or (spec == matched_spec and (matched_q is None or q > matched_q)):
                matched_spec = spec
                matched_q = q

        if matched_q is None or matched_q <= 0.0:
            continue

        if (
            matched_q > best_q
            or (matched_q == best_q and matched_spec > best_spec)
            or (matched_q == best_q and matched_spec == best_spec and order < best_order)
        ):
            best_candidate = candidate
            best_q = matched_q
            best_spec = matched_spec
            best_order = order

    return best_candidate
