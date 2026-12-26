import crypto from "node:crypto";

function computeDigest(
  payload: string,
  timestampSec: number,
  secret: string,
): string {
  return crypto
    .createHmac("sha256", secret)
    .update(`${timestampSec}.${payload}`, "utf8")
    .digest("hex");
}

function getValidSecrets(secrets: string[]): string[] {
  if (!Array.isArray(secrets)) {
    return [];
  }
  return secrets.filter((secret) => typeof secret === "string" && secret.length > 0);
}

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const validSecrets = getValidSecrets(secrets);
  if (validSecrets.length === 0) {
    throw new Error("At least one non-empty signing secret is required");
  }
  if (!Number.isInteger(timestampSec) || timestampSec < 0) {
    throw new Error("timestampSec must be a non-negative integer");
  }

  const segments = [`t=${timestampSec}`];
  for (const secret of validSecrets) {
    segments.push(`v1=${computeDigest(payload, timestampSec, secret)}`);
  }
  return segments.join(",");
}

function parseSignatureHeader(
  signatureHeader: string,
): { timestampSec: number; signatures: string[] } | undefined {
  if (typeof signatureHeader !== "string" || signatureHeader.length === 0) {
    return undefined;
  }

  const rawParts = signatureHeader.split(",");
  let timestampSec: number | undefined;
  const signatures: string[] = [];

  for (const rawPart of rawParts) {
    const part = rawPart.trim();
    if (part.length === 0) {
      return undefined;
    }
    const eqIndex = part.indexOf("=");
    if (eqIndex <= 0) {
      return undefined;
    }
    const key = part.slice(0, eqIndex);
    const value = part.slice(eqIndex + 1);
    if (!/^[A-Za-z0-9_-]+$/.test(key) || value.length === 0) {
      return undefined;
    }

    if (key === "t") {
      if (timestampSec !== undefined || !/^\d+$/.test(value)) {
        return undefined;
      }
      const parsed = Number(value);
      if (!Number.isSafeInteger(parsed)) {
        return undefined;
      }
      timestampSec = parsed;
    } else if (key === "v1") {
      signatures.push(value);
    }
  }

  if (timestampSec === undefined || signatures.length === 0) {
    return undefined;
  }
  return { timestampSec, signatures };
}

export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  nowMs: number = Date.now(),
  toleranceSec: number = 300,
): boolean {
  const validSecrets = getValidSecrets(secrets);
  if (validSecrets.length === 0) {
    return false;
  }
  if (!Number.isFinite(nowMs) || !Number.isFinite(toleranceSec) || toleranceSec < 0) {
    return false;
  }

  const parsed = parseSignatureHeader(signatureHeader);
  if (!parsed) {
    return false;
  }

  const nowSec = Math.floor(nowMs / 1000);
  if (Math.abs(nowSec - parsed.timestampSec) > toleranceSec) {
    return false;
  }

  let matched = false;
  for (const secret of validSecrets) {
    const expectedBuf = Buffer.from(
      computeDigest(payload, parsed.timestampSec, secret),
      "utf8",
    );
    for (const candidate of parsed.signatures) {
      const candidateBuf = Buffer.from(candidate, "utf8");
      if (candidateBuf.length !== expectedBuf.length) {
        continue;
      }
      if (crypto.timingSafeEqual(candidateBuf, expectedBuf)) {
        matched = true;
      }
    }
  }

  return matched;
}
