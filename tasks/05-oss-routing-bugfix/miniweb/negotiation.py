from __future__ import annotations

import re

_QVALUE_RE = re.compile(r"^(?:0(?:\.\d+)?|1(?:\.0+)?)$")


def _parse_media_type(raw: str) -> tuple[str, str] | None:
    media = raw.strip().lower()
    if not media or media.count("/") != 1:
        return None
    m_type, m_sub = (part.strip() for part in media.split("/", 1))
    if not m_type or not m_sub:
        return None
    return m_type, m_sub


def _parse_accept_header(accept_header: str) -> list[tuple[str, str, float]]:
    ranges: list[tuple[str, str, float]] = []
    for raw in accept_header.split(","):
        if not raw.strip():
            continue
        parts = raw.split(";")
        parsed = _parse_media_type(parts[0])
        if parsed is None:
            continue
        m_type, m_sub = parsed
        if m_type == "*" and m_sub != "*":
            continue

        q = 1.0
        valid_q = True
        for param in parts[1:]:
            if "=" not in param:
                continue
            k, v = param.split("=", 1)
            if k.strip().lower() == "q":
                raw_q = v.strip()
                if _QVALUE_RE.fullmatch(raw_q) is None:
                    valid_q = False
                    break
                q = float(raw_q)
                break
        if valid_q:
            ranges.append((m_type, m_sub, q))
    return ranges


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select best media type following RFC q-value and specificity rules."""
    if not supported:
        return None
    if not accept_header or not accept_header.strip():
        return supported[0]

    ranges = _parse_accept_header(accept_header)
    if not ranges:
        return None

    best_cand: str | None = None
    best_key: tuple[float, int, int] | None = None

    for idx, cand in enumerate(supported):
        parsed_cand = _parse_media_type(cand.split(";", 1)[0])
        if parsed_cand is None:
            continue
        c_type, c_sub = parsed_cand

        matched_spec = 0
        matched_q = 0.0
        for m_type, m_sub, q in ranges:
            if m_type == c_type and m_sub == c_sub:
                spec = 3
            elif m_type == c_type and m_sub == "*":
                spec = 2
            elif m_type == "*" and m_sub == "*":
                spec = 1
            else:
                continue
            if spec > matched_spec or (spec == matched_spec and q > matched_q):
                matched_spec = spec
                matched_q = q

        if matched_spec == 0 or matched_q <= 0.0:
            continue

        key = (matched_q, matched_spec, -idx)
        if best_key is None or key > best_key:
            best_key = key
            best_cand = cand

    return best_cand
