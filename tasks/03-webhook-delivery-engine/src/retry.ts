export type StatusClassification = "SUCCESS" | "RETRYABLE" | "NON_RETRYABLE";

export function classifyHttpStatus(status: number): StatusClassification {
  if (status >= 200 && status <= 299) {
    return "SUCCESS";
  }
  if (status === 408 || status === 429 || (status >= 500 && status <= 599)) {
    return "RETRYABLE";
  }
  return "NON_RETRYABLE";
}

/**
 * Parses an HTTP Retry-After header value into a delay in milliseconds.
 * Supports:
 * 1. Non-negative integer delta-seconds (e.g. "0", "2", "120")
 * 2. Standard HTTP-date (e.g. "Wed, 21 Oct 2015 07:28:00 GMT")
 * Returns undefined if the header is absent or malformed.
 */
export function parseRetryAfterMs(
  headerValue: string | null | undefined,
  nowMs: number,
): number | undefined {
  if (typeof headerValue !== "string") {
    return undefined;
  }
  const trimmed = headerValue.trim();
  if (trimmed.length === 0) {
    return undefined;
  }

  // Non-negative integer delta-seconds
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return seconds * 1000;
    }
    return undefined;
  }

  // Reject bare numeric strings (negative integers, floats) before Date.parse,
  // because V8's Date.parse accepts inputs like "-5" or "1.5" as dates.
  if (/^[+-]?\d+(\.\d+)?$/.test(trimmed)) {
    return undefined;
  }

  const parsedDateMs = Date.parse(trimmed);
  if (Number.isNaN(parsedDateMs)) {
    return undefined;
  }

  return Math.max(0, parsedDateMs - nowMs);
}

export function computeRetryDelayMs(
  attempts: number,
  baseRetryDelayMs: number,
  retryAfterHeader: string | null | undefined,
  nowMs: number,
): number {
  const retryAfterMs = parseRetryAfterMs(retryAfterHeader, nowMs);
  if (retryAfterMs !== undefined) {
    return retryAfterMs;
  }
  const exponent = Math.max(0, attempts - 1);
  return baseRetryDelayMs * Math.pow(2, exponent);
}
