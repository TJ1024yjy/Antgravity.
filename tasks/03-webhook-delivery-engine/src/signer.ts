import crypto from "node:crypto";

/**
 * Sign a payload with every non-empty secret (key rotation support).
 * Input string: `${timestampSec}.${payload}`; output header:
 * `t=<ts>,v1=<hex1>[,v1=<hex2>...]`. Throws when no usable secret exists.
 */
export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const usable = (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
  if (usable.length === 0) {
    throw new Error("signPayload: at least one non-empty secret is required");
  }
  const segments = usable.map((secret) => {
    const digest = crypto
      .createHmac("sha256", secret)
      .update(`${timestampSec}.${payload}`, "utf8")
      .digest("hex");
    return `v1=${digest}`;
  });
  return `t=${timestampSec},${segments.join(",")}`;
}

/**
 * Verify a signature header against the provided secrets (any match wins).
 * - Rejects malformed headers (missing t / no v1 / non-integer timestamp).
 * - Anti-replay: |floor(nowMs/1000) - t| must be <= toleranceSec.
 * - Constant-time comparison via crypto.timingSafeEqual (length checked
 *   first to avoid exceptions).
 */
export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  nowMs: number = Date.now(),
  toleranceSec: number = 300,
): boolean {
  if (typeof signatureHeader !== "string" || signatureHeader.length === 0) {
    return false;
  }
  const parts = signatureHeader.split(",").map((p) => p.trim());
  let ts: number | null = null;
  const v1s: string[] = [];
  for (const part of parts) {
    if (part.startsWith("t=")) {
      if (ts !== null) return false; // duplicate timestamp segment
      const raw = part.slice(2);
      if (!/^-?\d+$/.test(raw)) return false;
      ts = Number(raw);
    } else if (part.startsWith("v1=")) {
      const sig = part.slice(3);
      if (!/^[0-9a-f]{64}$/.test(sig)) return false;
      v1s.push(sig);
    } else {
      // Unknown segment format -> malformed header
      return false;
    }
  }
  if (ts === null || v1s.length === 0) return false;

  // Anti-replay window
  if (Math.abs(Math.floor(nowMs / 1000) - ts) > toleranceSec) {
    return false;
  }

  const usable = (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
  if (usable.length === 0) return false;

  const expectedHexes = usable.map((secret) =>
    crypto
      .createHmac("sha256", secret)
      .update(`${ts}.${payload}`, "utf8")
      .digest("hex"),
  );

  for (const provided of v1s) {
    const providedBuf = Buffer.from(provided, "hex");
    for (const expectedHex of expectedHexes) {
      const expectedBuf = Buffer.from(expectedHex, "hex");
      if (providedBuf.length !== expectedBuf.length) continue;
      if (crypto.timingSafeEqual(providedBuf, expectedBuf)) return true;
    }
  }
  return false;
}
