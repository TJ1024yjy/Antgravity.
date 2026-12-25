from __future__ import annotations


def _specificity(media_range: str) -> int | None:
    if "/" not in media_range:
        return None
    mtype, msub = media_range.split("/", 1)
    mtype = mtype.strip()
    msub = msub.strip()
    if not mtype or not msub:
        return None
    if mtype == "*" and msub == "*":
        return 1
    if msub == "*" and mtype != "*":
        return 2
    if "*" not in mtype and "*" not in msub:
        return 3
    return None


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """RFC-style content negotiation honoring q values and specificity."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    parsed: list[tuple[str, float, int]] = []  # (range, q, specificity)
    for raw in accept_header.split(","):
        pieces = raw.split(";")
        media = pieces[0].strip().lower()
        spec = _specificity(media)
        if spec is None:
            continue
        q = 1.0
        valid = True
        for param in pieces[1:]:
            if "=" not in param:
                continue
            k, v = param.split("=", 1)
            if k.strip().lower() == "q":
                try:
                    q = float(v.strip())
                except ValueError:
                    valid = False
                break
        if not valid or not (0.0 <= q <= 1.0):
            continue
        parsed.append((media, q, spec))

    if not parsed:
        return None

    best_choice: str | None = None
    best_key: tuple[float, int, int] | None = None
    for idx, cand in enumerate(supported):
        clow = cand.strip().lower()
        if "/" not in clow:
            continue
        ctype, csub = clow.split("/", 1)
        # Find matching ranges at the most specific level for this candidate.
        best_spec = -1
        best_q_for_spec = 0.0
        for media, q, spec in parsed:
            mtype, msub = media.split("/", 1)
            matches = (
                (mtype == "*" and msub == "*")
                or (msub == "*" and mtype == ctype)
                or (mtype == ctype and msub == csub)
            )
            if not matches:
                continue
            if spec > best_spec:
                best_spec = spec
                best_q_for_spec = q
            elif spec == best_spec and q > best_q_for_spec:
                best_q_for_spec = q

        if best_spec < 0 or best_q_for_spec <= 0:
            continue
        # Higher q wins, then higher specificity of matched range, then list order.
        key = (best_q_for_spec, best_spec, -idx)
        if best_key is None or key > best_key:
            best_key = key
            best_choice = cand
    return best_choice
