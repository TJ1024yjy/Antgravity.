from __future__ import annotations


def _parse_accept_item(raw_item: str) -> tuple[str, float, int] | None:
    parts = [part.strip() for part in raw_item.split(";") if part.strip()]
    if not parts:
        return None

    media_range = parts[0].lower()
    if "/" not in media_range:
        return None

    q_value = 1.0
    for parameter in parts[1:]:
        if "=" not in parameter:
            continue
        key, value = parameter.split("=", 1)
        if key.strip().lower() != "q":
            continue
        try:
            q_value = float(value.strip())
        except ValueError:
            q_value = 0.0
        if q_value < 0.0 or q_value > 1.0:
            q_value = 0.0

    media_type, subtype = media_range.split("/", 1)
    if media_type == "*" and subtype == "*":
        specificity = 1
    elif subtype == "*":
        specificity = 2
    elif media_type != "*" and subtype != "*":
        specificity = 3
    else:
        # A range such as */json is not a valid RFC media range.
        return None

    return media_range, q_value, specificity


def negotiate_content_type(
    accept_header: str | None,
    supported: list[str],
) -> str | None:
    """Select the best supported type using q-values and specificity."""
    if not supported:
        return None
    if accept_header is None or not accept_header.strip():
        return supported[0]

    accept_items = []
    for raw_item in accept_header.split(","):
        parsed = _parse_accept_item(raw_item)
        if parsed is not None:
            accept_items.append(parsed)

    best_index = -1
    best_score = 0.0
    best_specificity = -1

    for index, candidate in enumerate(supported):
        candidate_lower = candidate.lower()
        candidate_type, _, candidate_subtype = candidate_lower.partition("/")
        candidate_q = 0.0
        candidate_specificity = -1

        for media_range, q_value, specificity in accept_items:
            accepted_type, _, accepted_subtype = media_range.partition("/")
            matches = False

            if specificity == 3:
                matches = media_range == candidate_lower
            elif specificity == 2:
                matches = (
                    accepted_type == candidate_type
                    and accepted_subtype == "*"
                )
            elif specificity == 1:
                matches = True

            # The most specific matching range supplies this candidate's q.
            if matches and specificity > candidate_specificity:
                candidate_specificity = specificity
                candidate_q = q_value

        if candidate_q <= 0.0:
            continue

        if (
            best_index == -1
            or candidate_q > best_score
            or (
                candidate_q == best_score
                and candidate_specificity > best_specificity
            )
        ):
            best_index = index
            best_score = candidate_q
            best_specificity = candidate_specificity

    return supported[best_index] if best_index >= 0 else None
