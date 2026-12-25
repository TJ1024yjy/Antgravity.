import crypto from "node:crypto";

function nonEmptySecrets(secrets: string[]): string[] {
  return (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
}

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const valid = nonEmptySecrets(secrets);
  if (valid.length === 0) {
    throw new Error("signPayload requires at least one non-empty secret");
  }
  const signed = `${timestampSec}.${payload}`;
  const parts = [`t=${timestampSec}`];
  for (const secret of valid) {
    parts.push(
      `v1=${crypto.createHmac("sha256", secret).update(signed, "utf8").digest("hex")}`,
    );
  }
  return parts.join(",");
}

export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  nowMs: number = Date.now(),
  toleranceSec: number = 300,
): boolean {
  const valid = nonEmptySecrets(secrets);
  if (valid.length === 0 || typeof signatureHeader !== "string") {
    return false;
  }
  const parts = signatureHeader.split(",").map((p) => p.trim());
  let timestampSec: number | null = null;
  const signatures: string[] = [];

  for (const part of parts) {
    if (!part) return false;
    const eq = part.indexOf("=");
    if (eq < 0) return false;
    const key = part.slice(0, eq).trim();
    const value = part.slice(eq + 1).trim();
    if (key === "t") {
      if (timestampSec !== null || !/^\d+$/.test(value)) return false;
      timestampSec = Number(value);
    } else if (key === "v1") {
      if (!/^[0-9a-f]+$/i.test(value)) return false;
      signatures.push(value.toLowerCase());
    } else {
      return false;
    }
  }
  if (timestampSec === null || signatures.length === 0) return false;
  if (Math.abs(Math.floor(nowMs / 1000) - timestampSec) > toleranceSec) return false;

  const signed = `${timestampSec}.${payload}`;
  for (const secret of valid) {
    const expected = crypto
      .createHmac("sha256", secret)
      .update(signed, "utf8")
      .digest();
    for (const sig of signatures) {
      const actual = Buffer.from(sig, "hex");
      if (actual.length === expected.length && crypto.timingSafeEqual(actual, expected)) {
        return true;
      }
    }
  }
  return false;
}
