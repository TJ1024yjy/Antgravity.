import crypto from "node:crypto";

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  if (!Array.isArray(secrets)) {
    throw new Error("Secrets must be an array");
  }
  const validSecrets = secrets.filter(
    (s): s is string => typeof s === "string" && s.length > 0,
  );
  if (validSecrets.length === 0) {
    throw new Error("At least one non-empty secret is required");
  }
  if (!Number.isFinite(timestampSec) || !Number.isInteger(timestampSec)) {
    throw new Error("timestampSec must be a finite integer");
  }

  const signingInput = `${timestampSec}.${payload}`;
  const signatures = validSecrets.map((secret) => {
    const digest = crypto
      .createHmac("sha256", secret)
      .update(signingInput, "utf8")
      .digest("hex");
    return `v1=${digest}`;
  });

  return `t=${timestampSec},${signatures.join(",")}`;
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
    typeof signatureHeader !== "string" ||
    signatureHeader.length === 0 ||
    !Array.isArray(secrets) ||
    !Number.isFinite(nowMs) ||
    !Number.isFinite(toleranceSec) ||
    toleranceSec < 0
  ) {
    return false;
  }

  const validSecrets = secrets.filter(
    (s): s is string => typeof s === "string" && s.length > 0,
  );
  if (validSecrets.length === 0) {
    return false;
  }

  const parts = signatureHeader.split(",");
  let timestampSec: number | null = null;
  const v1Buffers: Buffer[] = [];

  for (const part of parts) {
    if (part.length === 0) {
      return false;
    }
    const eqIdx = part.indexOf("=");
    if (eqIdx <= 0 || eqIdx === part.length - 1) {
      return false;
    }
    const key = part.slice(0, eqIdx);
    const val = part.slice(eqIdx + 1);

    if (key === "t") {
      if (timestampSec !== null) {
        return false;
      }
      if (!/^\d+$/.test(val)) {
        return false;
      }
      const parsed = Number(val);
      if (!Number.isSafeInteger(parsed)) {
        return false;
      }
      timestampSec = parsed;
    } else if (key === "v1") {
      v1Buffers.push(Buffer.from(val, "utf8"));
    } else {
      return false;
    }
  }

  if (timestampSec === null || v1Buffers.length === 0) {
    return false;
  }

  const nowSec = Math.floor(nowMs / 1000);
  if (Math.abs(nowSec - timestampSec) > toleranceSec) {
    return false;
  }

  const signingInput = `${timestampSec}.${payload}`;
  let matched = false;

  for (const secret of validSecrets) {
    const expectedHex = crypto
      .createHmac("sha256", secret)
      .update(signingInput, "utf8")
      .digest("hex");
    const expectedBuf = Buffer.from(expectedHex, "utf8");

    for (const candidateBuf of v1Buffers) {
      if (
        expectedBuf.length === candidateBuf.length &&
        crypto.timingSafeEqual(expectedBuf, candidateBuf)
      ) {
        matched = true;
      }
    }
  }

  return matched;
}
