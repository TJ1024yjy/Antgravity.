import crypto from "node:crypto";

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  if (!Number.isFinite(timestampSec)) {
    throw new Error("timestampSec must be a finite number");
  }
  const validSecrets = Array.isArray(secrets)
    ? secrets.filter((s) => typeof s === "string" && s.length > 0)
    : [];
  if (validSecrets.length === 0) {
    throw new Error("At least one non-empty signing secret is required");
  }

  const ts = Math.floor(timestampSec);
  const signedContent = `${ts}.${payload}`;
  const sigSegments = validSecrets.map((secret) => {
    const digest = crypto
      .createHmac("sha256", secret)
      .update(signedContent, "utf8")
      .digest("hex");
    return `v1=${digest}`;
  });

  return `t=${ts},${sigSegments.join(",")}`;
}

function parseSignatureHeader(
  signatureHeader: string,
): { timestampSec: number; v1Signatures: string[] } | null {
  if (typeof signatureHeader !== "string" || signatureHeader.trim().length === 0) {
    return null;
  }

  const segments = signatureHeader.split(",");
  let timestampSec: number | null = null;
  const v1Signatures: string[] = [];

  for (const rawSegment of segments) {
    const segment = rawSegment.trim();
    if (segment.length === 0) {
      return null;
    }
    const eqIndex = segment.indexOf("=");
    if (eqIndex <= 0 || eqIndex === segment.length - 1) {
      return null;
    }

    const key = segment.slice(0, eqIndex).trim();
    const value = segment.slice(eqIndex + 1).trim();
    if (key.length === 0 || value.length === 0) {
      return null;
    }

    if (key === "t") {
      if (timestampSec !== null) {
        return null;
      }
      if (!/^\d+$/.test(value)) {
        return null;
      }
      const parsed = Number(value);
      if (!Number.isSafeInteger(parsed)) {
        return null;
      }
      timestampSec = parsed;
    } else if (key === "v1") {
      v1Signatures.push(value);
    }
  }

  if (timestampSec === null || v1Signatures.length === 0) {
    return null;
  }

  return { timestampSec, v1Signatures };
}

function timingSafeStringEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) {
    return false;
  }
  return crypto.timingSafeEqual(bufA, bufB);
}

export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  nowMs: number = Date.now(),
  toleranceSec: number = 300,
): boolean {
  if (
    typeof payload !== "string" ||
    !Number.isFinite(nowMs) ||
    !Number.isFinite(toleranceSec) ||
    toleranceSec < 0
  ) {
    return false;
  }

  const validSecrets = Array.isArray(secrets)
    ? secrets.filter((s) => typeof s === "string" && s.length > 0)
    : [];
  if (validSecrets.length === 0) {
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

  const signedContent = `${parsed.timestampSec}.${payload}`;
  let matched = false;

  for (const secret of validSecrets) {
    const expectedDigest = crypto
      .createHmac("sha256", secret)
      .update(signedContent, "utf8")
      .digest("hex");

    for (const candidate of parsed.v1Signatures) {
      if (timingSafeStringEqual(expectedDigest, candidate)) {
        matched = true;
      }
    }
  }

  return matched;
}
