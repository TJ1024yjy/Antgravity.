from __future__ import annotations

import math


def _parse_media_range(raw: str) -> tuple[str, str, dict[str, str], float] | None:
    parts = [p.strip() for p in raw.split(";")]
    media = parts[0]
    if not media or media.count("/") != 1:
        return None
    mtype, msub = (s.strip().lower() for s in media.split("/", 1))
    if not mtype or not msub:
        return None
    # RFC 9110: "*/subtype" is not a valid media range
    if mtype == "*" and msub != "*":
        return None

    q = 1.0
    seen_q = False
    media_params: dict[str, str] = {}

    for param in parts[1:]:
        if not param:
            continue
        if "=" not in param:
            continue
        key, val = (s.strip() for s in param.split("=", 1))
        key_l = key.lower()
        if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
            val = val[1:-1]
        if key_l == "q":
            try:
                parsed_q = float(val)
            except ValueError:
                return None
            if math.isnan(parsed_q) or math.isinf(parsed_q) or not (0.0 <= parsed_q <= 1.0):
                return None
            q = parsed_q
            seen_q = True
        elif not seen_q:
            media_params[key_l] = val.lower()

    return (mtype, msub, media_params, q)


def _parse_supported(cand: str) -> tuple[str, str, dict[str, str]] | None:
    parts = [p.strip() for p in cand.split(";")]
    media = parts[0]
    if not media or media.count("/") != 1:
        return None
    mtype, msub = (s.strip().lower() for s in media.split("/", 1))
    if not mtype or not msub:
        return None
    params: dict[str, str] = {}
    for param in parts[1:]:
        if "=" not in param:
            continue
        key, val = (s.strip() for s in param.split("=", 1))
        if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
            val = val[1:-1]
        params[key.lower()] = val.lower()
    return (mtype, msub, params)


def _match_specificity(
    acc_type: str,
    acc_sub: str,
    acc_params: dict[str, str],
    cand_type: str,
    cand_sub: str,
    cand_params: dict[str, str],
) -> int:
    """Return specificity (>0) if Accept range matches candidate, else 0."""
    if acc_type == "*" and acc_sub == "*":
        return 1
    if acc_type == cand_type and acc_sub == "*":
        return 2
    if acc_type == cand_type and acc_sub == cand_sub:
        if not acc_params:
            return 3
        # Check for explicit parameter conflicts when candidate specifies parameters
        for k, v in acc_params.items():
            if k in cand_params and cand_params[k] != v:
                return 0
        if cand_params and all(cand_params.get(k) == v for k, v in acc_params.items()):
            return 3 + len(acc_params)
        if not cand_params:
            return 3
        return 0
    return 0


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select the best media type per RFC 9110 content negotiation rules."""
    if not supported:
        return None
    if accept_header is None or not accept_header.strip():
        return supported[0]

    parsed_accept: list[tuple[str, str, dict[str, str], float]] = []
    for raw in accept_header.split(","):
        raw = raw.strip()
        if not raw:
            continue
        parsed = _parse_media_range(raw)
        if parsed is not None:
            parsed_accept.append(parsed)

    if not parsed_accept:
        return None

    best_cand: str | None = None
    best_key: tuple[float, int, int] | None = None

    for idx, cand in enumerate(supported):
        parsed_cand = _parse_supported(cand)
        if parsed_cand is None:
            continue
        cand_type, cand_sub, cand_params = parsed_cand

        # Find the most specific matching Accept entry for this candidate
        best_spec = 0
        best_q = -1.0
        for acc_type, acc_sub, acc_params, q in parsed_accept:
            spec = _match_specificity(
                acc_type, acc_sub, acc_params, cand_type, cand_sub, cand_params
            )
            if spec == 0:
                continue
            if spec > best_spec or (spec == best_spec and q > best_q):
                best_spec = spec
                best_q = q

        # Candidate must be matched with q > 0 (q == 0 means explicitly unacceptable)
        if best_spec == 0 or best_q <= 0.0:
            continue

        # Ranking: higher q > higher specificity > earlier position in supported
        key = (best_q, best_spec, -idx)
        if best_key is None or key > best_key:
            best_key = key
            best_cand = cand

    return best_cand
