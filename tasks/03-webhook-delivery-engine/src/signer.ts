import crypto from "node:crypto";

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const validSecrets = secrets.filter((s) => typeof s === "string" && s.length > 0);
  if (validSecrets.length === 0) {
    throw new Error("At least one non-empty signing secret is required");
  }
  const input = `${timestampSec}.${payload}`;
  const sigs = validSecrets.map((secret) => {
    const digest = crypto
      .createHmac("sha256", secret)
      .update(input, "utf8")
      .digest("hex");
    return `v1=${digest}`;
  });
  return `t=${timestampSec},${sigs.join(",")}`;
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
    !Array.isArray(secrets)
  ) {
    return false;
  }
  const validSecrets = secrets.filter((s) => typeof s === "string" && s.length > 0);
  if (validSecrets.length === 0 || signatureHeader.trim().length === 0) {
    return false;
  }

  let ts: number | null = null;
  const v1Sigs: string[] = [];

  for (const rawPart of signatureHeader.split(",")) {
    const part = rawPart.trim();
    if (part.startsWith("t=")) {
      const val = part.slice(2);
      if (!/^\d+$/.test(val)) {
        return false;
      }
      const parsed = Number(val);
      if (!Number.isSafeInteger(parsed)) {
        return false;
      }
      if (ts !== null) {
        return false;
      }
      ts = parsed;
    } else if (part.startsWith("v1=")) {
      const val = part.slice(3).toLowerCase();
      if (val.length === 0) {
        return false;
      }
      v1Sigs.push(val);
    }
  }

  if (ts === null || v1Sigs.length === 0) {
    return false;
  }

  const nowSec = Math.floor(nowMs / 1000);
  if (Math.abs(nowSec - ts) > toleranceSec) {
    return false;
  }

  const input = `${ts}.${payload}`;
  for (const secret of validSecrets) {
    const expectedHex = crypto
      .createHmac("sha256", secret)
      .update(input, "utf8")
      .digest("hex");
    const expectedBuf = Buffer.from(expectedHex, "utf8");
    for (const candidateHex of v1Sigs) {
      const candidateBuf = Buffer.from(candidateHex, "utf8");
      if (
        expectedBuf.length === candidateBuf.length &&
        crypto.timingSafeEqual(expectedBuf, candidateBuf)
      ) {
        return true;
      }
    }
  }
  return false;
}
