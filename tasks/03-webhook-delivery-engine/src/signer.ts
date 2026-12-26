import crypto from "node:crypto";

function hmacHex(secret: string, input: string): string {
  return crypto.createHmac("sha256", secret).update(input, "utf8").digest("hex");
}

/**
 * Builds `t=<timestampSec>,v1=<hex>[,v1=<hex>...]` with one HMAC-SHA256 per
 * non-empty secret (supporting smooth key rotation).
 */
export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const usable = (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
  if (usable.length === 0) {
    throw new Error("signPayload: secrets must contain at least one non-empty key");
  }
  const input = `${timestampSec}.${payload}`;
  const parts = usable.map((s) => `v1=${hmacHex(s, input)}`);
  return `t=${timestampSec},${parts.join(",")}`;
}

/**
 * Verifies a signature header against any of the provided secrets with
 * replay-window checking and constant-time comparison.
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
  let t: number | undefined;
  const sigs: string[] = [];
  for (const raw of signatureHeader.split(",")) {
    const part = raw.trim();
    if (part.startsWith("t=")) {
      const v = part.slice(2);
      if (!/^\d+$/.test(v)) return false;
      t = Number(v);
    } else if (part.startsWith("v1=")) {
      const v = part.slice(3);
      if (!/^[0-9a-fA-F]+$/.test(v) || v.length === 0) return false;
      sigs.push(v.toLowerCase());
    }
    // Unknown segments are ignored.
  }
  if (t === undefined || !Number.isFinite(t) || sigs.length === 0) {
    return false;
  }
  if (Math.abs(Math.floor(nowMs / 1000) - t) > toleranceSec) {
    return false;
  }
  const input = `${t}.${payload}`;
  for (const secret of secrets ?? []) {
    if (typeof secret !== "string" || secret.length === 0) continue;
    const expected = Buffer.from(hmacHex(secret, input), "utf8");
    for (const sig of sigs) {
      const provided = Buffer.from(sig, "utf8");
      if (provided.length !== expected.length) continue;
      if (crypto.timingSafeEqual(provided, expected)) {
        return true;
      }
    }
  }
  return false;
}