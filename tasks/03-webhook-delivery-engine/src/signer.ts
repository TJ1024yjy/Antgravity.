import crypto from "node:crypto";

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const validSecrets = (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
  if (validSecrets.length === 0) {
    throw new Error("signPayload requires at least one non-empty secret");
  }
  const signed = `${timestampSec}.${payload}`;
  const v1s = validSecrets.map((secret) =>
    crypto.createHmac("sha256", secret).update(signed, "utf8").digest("hex"),
  );
  return `t=${timestampSec},v1=${v1s.join(",v1=")}`;
}

export function verifySignature(
  payload: string,
  signatureHeader: string,
  secrets: string[],
  nowMs: number = Date.now(),
  toleranceSec: number = 300,
): boolean {
  try {
    if (typeof signatureHeader !== "string" || signatureHeader.length === 0) {
      return false;
    }
    const parts = signatureHeader.split(",").map((p) => p.trim()).filter(Boolean);
    let tValue: number | null = null;
    const v1Values: string[] = [];
    for (const part of parts) {
      if (part.startsWith("t=")) {
        const rawT = part.slice(2).trim();
        if (!/^\d+$/.test(rawT)) {
          return false;
        }
        const n = Number(rawT);
        if (!Number.isSafeInteger(n)) {
          return false;
        }
        tValue = n;
      } else if (part.startsWith("v1=")) {
        const sig = part.slice(3).trim();
        if (!/^[0-9a-fA-F]+$/.test(sig)) {
          return false;
        }
        v1Values.push(sig.toLowerCase());
      }
    }

    if (tValue === null || v1Values.length === 0) {
      return false;
    }
    if (Math.abs(Math.floor(nowMs / 1000) - tValue) > toleranceSec) {
      return false;
    }

    const validSecrets = (secrets ?? []).filter((s) => typeof s === "string" && s.length > 0);
    if (validSecrets.length === 0) {
      return false;
    }

    for (const secret of validSecrets) {
      const expectedHex = crypto
        .createHmac("sha256", secret)
        .update(`${tValue}.${payload}`, "utf8")
        .digest("hex");
      const expectedBuf = Buffer.from(expectedHex, "hex");
      for (const candidate of v1Values) {
        const candBuf = Buffer.from(candidate, "hex");
        if (candBuf.length === expectedBuf.length && candBuf.length > 0) {
          if (crypto.timingSafeEqual(candBuf, expectedBuf)) {
            return true;
          }
        }
      }
    }
    return false;
  } catch {
    return false;
  }
}
