import crypto from "node:crypto";

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const secret = secrets[0] ?? "";
  const digest = crypto
    .createHmac("sha256", secret)
    .update(`${timestampSec}.${payload}`)
    .digest("hex");
  return `t=${timestampSec},v1=${digest}`;
}

export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  _nowMs: number = Date.now(),
  _toleranceSec: number = 300,
): boolean {
  const parts = signatureHeader.split(",");
  const tPart = parts.find((p) => p.startsWith("t="));
  const v1Part = parts.find((p) => p.startsWith("v1="));
  if (!tPart || !v1Part) {
    return false;
  }
  const ts = Number(tPart.slice(2));
  const expected = signPayload(payload, ts, secrets);
  return signatureHeader === expected;
}
