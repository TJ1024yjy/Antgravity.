import crypto from "node:crypto";

function usableSecrets(secrets: string[]): string[] {
  if (!Array.isArray(secrets)) {
    return [];
  }
  return secrets.filter((s) => typeof s === "string" && s.length > 0);
}

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const keys = usableSecrets(secrets);
  if (keys.length === 0) {
    throw new Error("At least one signing secret is required");
  }
  const input = `${timestampSec}.${payload}`;
  const parts = [`t=${timestampSec}`];
  for (const secret of keys) {
    const digest = crypto.createHmac("sha256", secret).update(input).digest("hex");
    parts.push(`v1=${digest}`);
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
  if (typeof signatureHeader !== "string" || signatureHeader.length === 0) {
    return false;
  }
  let timestamp: number | null = null;
  const signatures: string[] = [];
  const tokens = signatureHeader.split(",");
  for (const rawToken of tokens) {
    const token = rawToken.trim();
    if (!token) {
      return false;
    }
    const eq = token.indexOf("=");
    if (eq <= 0) {
      return false;
    }
    const key = token.slice(0, eq).trim();
    const value = token.slice(eq + 1).trim();
    if (key === "t") {
      if (!/^\d+$/.test(value)) {
        return false;
      }
      if (timestamp !== null) {
        return false;
      }
      timestamp = Number(value);
      if (!Number.isSafeInteger(timestamp)) {
        return false;
      }
    } else if (key === "v1") {
      if (!value) {
        return false;
      }
      signatures.push(value);
    } else {
      return false;
    }
  }
  if (timestamp === null || signatures.length === 0) {
    return false;
  }
  if (!Number.isFinite(nowMs)) {
    return false;
  }
  const nowSec = Math.floor(nowMs / 1000);
  if (Math.abs(nowSec - timestamp) > toleranceSec) {
    return false;
  }
  const keys = usableSecrets(secrets);
  if (keys.length === 0) {
    return false;
  }
  const input = `${timestamp}.${payload}`;
  for (const secret of keys) {
    const expected = crypto.createHmac("sha256", secret).update(input).digest("hex");
    const expectedBuf = Buffer.from(expected, "utf8");
    for (const sig of signatures) {
      const providedBuf = Buffer.from(sig, "utf8");
      if (providedBuf.length !== expectedBuf.length) {
        continue;
      }
      if (crypto.timingSafeEqual(providedBuf, expectedBuf)) {
        return true;
      }
    }
  }
  return false;
}
