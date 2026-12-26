from __future__ import annotations

import math


def _parse_media_type(raw: str) -> tuple[str, str] | None:
    token = raw.split(";", 1)[0].strip().lower()
    if "/" not in token:
        return None
    m_type, m_sub = (p.strip() for p in token.split("/", 1))
    if not m_type or not m_sub:
        return None
    if m_type == "*" and m_sub != "*":
        return None
    return m_type, m_sub


def _parse_accept_ranges(accept_header: str) -> list[tuple[str, str, float]]:
    ranges: list[tuple[str, str, float]] = []
    for item in accept_header.split(","):
        item = item.strip()
        if not item:
            continue
        parts = item.split(";")
        parsed_media = _parse_media_type(parts[0])
        if parsed_media is None:
            continue
        r_type, r_sub = parsed_media

        q = 1.0
        valid = True
        for param in parts[1:]:
            param = param.strip()
            if not param:
                continue
            if "=" not in param:
                continue
            k, v = (x.strip() for x in param.split("=", 1))
            if k.lower() == "q":
                try:
                    q_val = float(v)
                except ValueError:
                    valid = False
                    break
                if math.isnan(q_val) or math.isinf(q_val) or q_val < 0.0 or q_val > 1.0:
                    valid = False
                    break
                q = q_val
                break
        if valid:
            ranges.append((r_type, r_sub, q))
    return ranges


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select the best media type per RFC Accept quality values and specificity."""
    if not supported:
        return None
    if accept_header is None or not accept_header.strip():
        return supported[0]

    ranges = _parse_accept_ranges(accept_header)
    if not ranges:
        return None

    best_candidate: str | None = None
    best_key: tuple[float, int, int] | None = None

    for idx, candidate in enumerate(supported):
        parsed_cand = _parse_media_type(candidate)
        if parsed_cand is None:
            continue
        c_type, c_sub = parsed_cand

        matched_spec = 0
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

        if matched_spec == 0 or matched_q <= 0.0:
            continue

        score_key = (matched_q, matched_spec, -idx)
        if best_key is None or score_key > best_key:
            best_key = score_key
            best_candidate = candidate

    return best_candidate
