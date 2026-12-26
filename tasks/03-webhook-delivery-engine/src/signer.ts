import crypto from "node:crypto";

function validSecrets(secrets: string[]): string[] {
  if (!Array.isArray(secrets)) {
    throw new Error("secrets must be an array");
  }
  const filtered = secrets.filter(
    (secret): secret is string => typeof secret === "string" && secret.length > 0,
  );
  if (filtered.length === 0) {
    throw new Error("at least one non-empty secret is required");
  }
  return filtered;
}

function digestForSecret(
  payload: string,
  timestampSec: number,
  secret: string,
): string {
  return crypto
    .createHmac("sha256", secret)
    .update(`${timestampSec}.${payload}`, "utf8")
    .digest("hex");
}

export function signPayload(
  payload: string,
  timestampSec: number,
  secrets: string[],
): string {
  const activeSecrets = validSecrets(secrets);
  const signatures = activeSecrets.map((secret) =>
    digestForSecret(payload, timestampSec, secret),
  );
  return [`t=${timestampSec}`, ...signatures.map((sig) => `v1=${sig}`)].join(",");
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
    const activeSecrets = validSecrets(secrets);

    let timestampSec: number | null = null;
    const providedSignatures: string[] = [];

    for (const segment of signatureHeader.split(",")) {
      const trimmed = segment.trim();
      if (!trimmed) {
        return false;
      }
      const equalsIndex = trimmed.indexOf("=");
      if (equalsIndex <= 0) {
        return false;
      }

      const key = trimmed.slice(0, equalsIndex);
      const value = trimmed.slice(equalsIndex + 1);

      if (key === "t") {
        if (timestampSec !== null || !/^-?\d+$/.test(value)) {
          return false;
        }
        timestampSec = Number(value);
      } else if (key === "v1") {
        if (!/^[0-9a-f]{64}$/.test(value)) {
          return false;
        }
        providedSignatures.push(value);
      } else {
        return false;
      }
    }

    if (timestampSec === null || providedSignatures.length === 0) {
      return false;
    }

    const currentTimestampSec = Math.floor(nowMs / 1000);
    if (Math.abs(currentTimestampSec - timestampSec) > toleranceSec) {
      return false;
    }

    const expectedSignatures = activeSecrets.map((secret) =>
      digestForSecret(payload, timestampSec as number, secret),
    );

    for (const provided of providedSignatures) {
      const providedBuffer = Buffer.from(provided, "hex");
      for (const expected of expectedSignatures) {
        const expectedBuffer = Buffer.from(expected, "hex");
        if (
          providedBuffer.length === expectedBuffer.length &&
          crypto.timingSafeEqual(providedBuffer, expectedBuffer)
        ) {
          return true;
        }
      }
    }
    return false;
  } catch {
    return false;
  }
}
