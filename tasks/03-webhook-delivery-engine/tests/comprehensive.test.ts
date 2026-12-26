import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

interface CapturedRequest {
  headers: http.IncomingHttpHeaders;
  body: string;
  receivedAt: number;
}

interface MockServer {
  url: string;
  received: CapturedRequest[];
  getCurrentInFlight: () => number;
  getMaxInFlight: () => number;
  close: () => Promise<void>;
}

function startMockServer(
  handler: (
    req: http.IncomingMessage,
    body: string,
    res: http.ServerResponse,
    meta: { index: number; inFlight: number; received: CapturedRequest[] },
  ) => void | Promise<void>,
): Promise<MockServer> {
  const received: CapturedRequest[] = [];
  let inFlight = 0;
  let maxInFlight = 0;

  const server = http.createServer((req, res) => {
    let body = "";
    req.setEncoding("utf8");
    req.on("data", (chunk: string) => {
      body += chunk;
    });
    req.on("end", () => {
      inFlight += 1;
      if (inFlight > maxInFlight) {
        maxInFlight = inFlight;
      }
      const index = received.length;
      received.push({ headers: req.headers, body, receivedAt: Date.now() });

      let released = false;
      const release = () => {
        if (!released) {
          released = true;
          inFlight -= 1;
        }
      };
      res.on("finish", release);
      res.on("close", release);

      Promise.resolve(handler(req, body, res, { index, inFlight, received })).catch(
        (err) => {
          if (!res.headersSent) {
            res.writeHead(500);
          }
          if (!res.writableEnded) {
            res.end(String(err));
          }
        },
      );
    });
  });

  return new Promise<MockServer>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}/webhook`,
        received,
        getCurrentInFlight: () => inFlight,
        getMaxInFlight: () => maxInFlight,
        close: () =>
          new Promise<void>((res) => {
            server.closeAllConnections?.();
            server.close(() => res());
          }),
      });
    });
  });
}

function makeTempStateFile(): { dir: string; stateFile: string } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "webhook-engine-test-"));
  return { dir, stateFile: path.join(dir, "nested", "state.json") };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ---------------------------------------------------------------------------
// 1. HMAC Signing, Secret Rotation, Replay Protection & Edge Cases
// ---------------------------------------------------------------------------

test("signer: format, multi-secret rotation, unicode, and timing-safe checks", () => {
  const payload = JSON.stringify({ event: "订单支付", amount: 99 });
  const ts = 1_700_000_000;
  const oldSecret = "whsec_old_key";
  const newSecret = "whsec_new_key";

  // Empty secrets or only empty strings must throw
  assert.throws(() => signPayload(payload, ts, []));
  assert.throws(() => signPayload(payload, ts, ["", ""]));

  // Non-integer or negative timestampSec must throw
  assert.throws(() => signPayload(payload, ts + 0.5, [oldSecret]));
  assert.throws(() => signPayload(payload, -1, [oldSecret]));

  // Empty secret entries are skipped
  const header = signPayload(payload, ts, [oldSecret, "", newSecret]);
  const expectedOld = crypto
    .createHmac("sha256", oldSecret)
    .update(`${ts}.${payload}`, "utf8")
    .digest("hex");
  const expectedNew = crypto
    .createHmac("sha256", newSecret)
    .update(`${ts}.${payload}`, "utf8")
    .digest("hex");
  assert.equal(header, `t=${ts},v1=${expectedOld},v1=${expectedNew}`);

  // Timestamp 0 is valid
  const zeroSig = signPayload("{}", 0, [oldSecret]);
  assert.equal(verifySignature("{}", zeroSig, [oldSecret], 1000, 300), true);

  // Dual-secret rotation: header with old+new matches either single key or rotated pair
  const nowMs = ts * 1000;
  assert.equal(verifySignature(payload, header, [oldSecret], nowMs, 300), true);
  assert.equal(verifySignature(payload, header, [newSecret], nowMs, 300), true);
  assert.equal(verifySignature(payload, header, ["other", newSecret], nowMs, 300), true);
  assert.equal(verifySignature(payload, header, ["wrong"], nowMs, 300), false);
  assert.equal(verifySignature(payload, header, [], nowMs, 300), false);
  assert.equal(verifySignature(payload, header, [""], nowMs, 300), false);

  // Header with short/invalid v1 alongside valid v1 does not throw and still verifies
  assert.equal(
    verifySignature(payload, `t=${ts},v1=short,v1=${expectedNew}`, [newSecret], nowMs, 300),
    true,
  );
  // Header with unknown version extension segment still verifies
  assert.equal(
    verifySignature(payload, `t=${ts},v2=future,v1=${expectedNew}`, [newSecret], nowMs, 300),
    true,
  );
  // Optional whitespace after comma works
  assert.equal(
    verifySignature(payload, `t=${ts}, v1=${expectedOld}`, [oldSecret], nowMs, 300),
    true,
  );

  // Tampered payload or timestamp fails
  assert.equal(verifySignature(`${payload} `, header, [oldSecret], nowMs, 300), false);
  assert.equal(
    verifySignature(payload, `t=${ts + 1},v1=${expectedOld}`, [oldSecret], nowMs, 300),
    false,
  );

  // Replay protection boundaries
  assert.equal(verifySignature(payload, header, [oldSecret], (ts + 300) * 1000, 300), true);
  assert.equal(verifySignature(payload, header, [oldSecret], (ts - 300) * 1000, 300), true);
  assert.equal(verifySignature(payload, header, [oldSecret], (ts + 301) * 1000, 300), false);
  assert.equal(verifySignature(payload, header, [oldSecret], (ts - 301) * 1000, 300), false);
  assert.equal(verifySignature(payload, header, [oldSecret], ts * 1000 + 999, 0), true);
  assert.equal(verifySignature(payload, header, [oldSecret], (ts + 1) * 1000, 0), false);

  // Malformed headers return false without throwing
  const malformed = [
    "",
    "garbage",
    `t=${ts}`,
    `v1=${expectedOld}`,
    `t=,v1=${expectedOld}`,
    `t=abc,v1=${expectedOld}`,
    `t=${ts}.5,v1=${expectedOld}`,
    `t=${ts}xyz,v1=${expectedOld}`,
    `t=${ts},t=${ts},v1=${expectedOld}`,
    `t=${ts},v1=`,
    `t=${ts},v1=${expectedOld},`,
    `t=${ts},,v1=${expectedOld}`,
    `t=${ts},garbage,v1=${expectedOld}`,
    `t=${ts},v1=${expectedOld.toUpperCase()}`,
    `t=${ts},v1=deadbeef`,
  ];
  for (const bad of malformed) {
    assert.equal(
      verifySignature(payload, bad, [oldSecret], nowMs, 300),
      false,
      `expected false for header: ${bad}`,
    );
  }
  assert.equal(
    verifySignature(payload, signPayload(payload, ts, ["" + "x"]), ["x"], nowMs, -1),
    false,
  );
  // Signature made with empty string must never validate
  const forgedEmpty = `t=${ts},v1=${crypto.createHmac("sha256", "").update(`${ts}.${payload}`).digest("hex")}`;
  assert.equal(verifySignature(payload, forgedEmpty, ["", oldSecret], nowMs, 300), false);
});

test("engine: delivery headers carry exact metadata and rotated signatures", async () => {
  const server = await startMockServer((_req, _body, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end("{}");
  });
  const fixedNowMs = 1_750_000_123_456;
  const engine = new WebhookEngine({ now: () => fixedNowMs });
  const secrets = ["whsec_new", "whsec_old"];
  engine.registerEndpoint({ id: "ep-hdr", url: server.url, secrets });
  await engine.start();

  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-hdr",
      eventId: "evt_hdr_1",
      type: "invoice.paid",
      payload: { id: 42 },
    });
    await engine.waitForIdle(3000);

    assert.equal(server.received.length, 1);
    const req = server.received[0];
    assert.equal(req.headers["content-type"], "application/json");
    assert.equal(req.headers["x-webhook-delivery-id"], deliveryId);
    assert.equal(req.headers["x-webhook-event-id"], "evt_hdr_1");
    assert.equal(req.headers["x-webhook-timestamp"], "1750000123");

    const sig = String(req.headers["x-webhook-signature"]);
    assert.equal(sig.split(",").filter((s) => s.startsWith("v1=")).length, 2);
    assert.equal(verifySignature(req.body, sig, ["whsec_old"], fixedNowMs, 300), true);
    assert.equal(verifySignature(req.body, sig, ["whsec_new"], fixedNowMs, 300), true);
    assert.equal(verifySignature(req.body, sig, ["whsec_other"], fixedNowMs, 300), false);

    // Runtime secret rotation via re-registerEndpoint works seamlessly
    engine.registerEndpoint({ id: "ep-hdr", url: server.url, secrets: ["whsec_v3", "whsec_new"] });
    await engine.enqueue({
      endpointId: "ep-hdr",
      eventId: "evt_hdr_2",
      type: "invoice.paid",
      payload: { id: 43 },
    });
    await engine.waitForIdle(3000);
    const sig2 = String(server.received[1].headers["x-webhook-signature"]);
    assert.equal(verifySignature(server.received[1].body, sig2, ["whsec_v3"], fixedNowMs, 300), true);
    assert.equal(verifySignature(server.received[1].body, sig2, ["whsec_old"], fixedNowMs, 300), false);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

// ---------------------------------------------------------------------------
// 2. Deduplication, Concurrency Limits & Head-of-Line Blocking Prevention
// ---------------------------------------------------------------------------

test("engine: idempotent deduplication per (endpointId, eventId) including concurrent enqueue", async () => {
  const server = await startMockServer((_req, _body, res) => {
    res.writeHead(200);
    res.end("ok");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep-a", url: server.url, secrets: ["s1"] });
  engine.registerEndpoint({ id: "ep-b", url: server.url, secrets: ["s2"] });
  await engine.start();

  try {
    // Unknown endpoint rejected
    await assert.rejects(() =>
      engine.enqueue({
        endpointId: "unknown",
        eventId: "e1",
        type: "t",
        payload: {},
      }),
    );

    // Concurrent duplicate enqueues for same (endpointId, eventId)
    const [r1, r2, r3] = await Promise.all([
      engine.enqueue({ endpointId: "ep-a", eventId: "evt-1", type: "t", payload: { n: 1 } }),
      engine.enqueue({ endpointId: "ep-a", eventId: "evt-1", type: "t", payload: { n: 2 } }),
      engine.enqueue({ endpointId: "ep-b", eventId: "evt-1", type: "t", payload: { n: 3 } }),
    ]);

    assert.equal(r1.deduplicated, false);
    assert.equal(r2.deduplicated, true);
    assert.equal(r2.deliveryId, r1.deliveryId);
    assert.equal(r3.deduplicated, false);
    assert.notEqual(r3.deliveryId, r1.deliveryId);

    await engine.waitForIdle(3000);
    assert.equal(server.received.length, 2);

    // Re-enqueuing an already DELIVERED event is still deduplicated
    const r4 = await engine.enqueue({
      endpointId: "ep-a",
      eventId: "evt-1",
      type: "t",
      payload: { n: 4 },
    });
    assert.equal(r4.deduplicated, true);
    assert.equal(r4.deliveryId, r1.deliveryId);
    await engine.waitForIdle(1000);
    assert.equal(server.received.length, 2);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

test("engine: per-endpoint maxInFlight, globalMaxConcurrency, and no head-of-line blocking", async () => {
  let globalCurrent = 0;
  let globalPeak = 0;

  const track = () => {
    globalCurrent += 1;
    if (globalCurrent > globalPeak) globalPeak = globalCurrent;
    return () => {
      globalCurrent -= 1;
    };
  };

  const slowServer = await startMockServer(async (_req, _body, res) => {
    const done = track();
    await sleep(220);
    res.writeHead(200);
    res.end("slow");
    done();
  });

  const fastServer = await startMockServer(async (_req, _body, res) => {
    const done = track();
    await sleep(10);
    res.writeHead(200);
    res.end("fast");
    done();
  });

  const thirdServer = await startMockServer(async (_req, _body, res) => {
    const done = track();
    await sleep(120);
    res.writeHead(200);
    res.end("third");
    done();
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({ id: "ep-slow", url: slowServer.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "ep-third", url: thirdServer.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "ep-fast", url: fastServer.url, secrets: ["s"], maxInFlight: 2 });
  await engine.start();

  try {
    // Back up slow endpoint with 6 requests (6 * 220ms / 2 = ~660ms)
    const t0 = Date.now();
    for (let i = 0; i < 6; i += 1) {
      await engine.enqueue({
        endpointId: "ep-slow",
        eventId: `slow-${i}`,
        type: "t",
        payload: { i },
      });
    }
    for (let i = 0; i < 4; i += 1) {
      await engine.enqueue({
        endpointId: "ep-third",
        eventId: `third-${i}`,
        type: "t",
        payload: { i },
      });
    }

    // Now enqueue fast endpoint events while slow/third saturate slots
    const fastIds: string[] = [];
    for (let i = 0; i < 3; i += 1) {
      const { deliveryId } = await engine.enqueue({
        endpointId: "ep-fast",
        eventId: `fast-${i}`,
        type: "t",
        payload: { i },
      });
      fastIds.push(deliveryId);
    }

    // Wait for fast deliveries only via polling; SLA: must finish long before slow backlog (~660ms)
    while (fastIds.some((id) => engine.getDelivery(id)?.status !== "DELIVERED")) {
      await sleep(10);
    }
    const fastElapsedMs = Date.now() - t0;
    assert.ok(
      fastElapsedMs < 450,
      `expected fast endpoint not to be head-of-line blocked (took ${fastElapsedMs}ms)`,
    );

    await engine.waitForIdle(5000);
    assert.ok(slowServer.getMaxInFlight() <= 2, `slow maxInFlight=${slowServer.getMaxInFlight()}`);
    assert.ok(thirdServer.getMaxInFlight() <= 2, `third maxInFlight=${thirdServer.getMaxInFlight()}`);
    assert.ok(fastServer.getMaxInFlight() <= 2, `fast maxInFlight=${fastServer.getMaxInFlight()}`);
    assert.ok(globalPeak <= 4, `globalPeak=${globalPeak} exceeded 4`);
    assert.equal(slowServer.received.length, 6);
    assert.equal(thirdServer.received.length, 4);
    assert.equal(fastServer.received.length, 3);
  } finally {
    await engine.shutdown(2000);
    await Promise.all([slowServer.close(), fastServer.close(), thirdServer.close()]);
  }
});

// ---------------------------------------------------------------------------
// 3. Status Classification, Timeout Abortion, Exponential Backoff & Retry-After
// ---------------------------------------------------------------------------

test("engine: non-retryable 4xx go straight to DEAD_LETTER without retry or circuit trip", async () => {
  const statuses = [400, 401, 403, 404, 422];
  const seen = new Map<string, number>();
  const server = await startMockServer((req, _body, res) => {
    const evtId = String(req.headers["x-webhook-event-id"]);
    seen.set(evtId, (seen.get(evtId) ?? 0) + 1);
    const code = Number(evtId.replace("evt-", ""));
    res.writeHead(code, { "Retry-After": "10" });
    res.end("client error");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-4xx",
    url: server.url,
    secrets: ["s"],
    maxAttempts: 5,
    failureThreshold: 2,
  });
  await engine.start();

  try {
    const ids: string[] = [];
    for (const code of statuses) {
      const { deliveryId } = await engine.enqueue({
        endpointId: "ep-4xx",
        eventId: `evt-${code}`,
        type: "t",
        payload: { code },
      });
      ids.push(deliveryId);
    }

    await engine.waitForIdle(3000);

    for (let i = 0; i < statuses.length; i += 1) {
      const rec = engine.getDelivery(ids[i]);
      assert.ok(rec);
      assert.equal(rec.status, "DEAD_LETTER");
      assert.equal(rec.attempts, 1);
      assert.equal(rec.lastStatusCode, statuses[i]);
      assert.equal(seen.get(`evt-${statuses[i]}`), 1);
    }

    // Non-retryable 4xx must not trip the circuit breaker
    assert.equal(engine.getCircuitState("ep-4xx"), "CLOSED");
    assert.equal(engine.listDeadLetters("ep-4xx").length, statuses.length);
    assert.equal(engine.listDeadLetters("other").length, 0);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

test("engine: 408, 429, and 5xx retry with exponential backoff and Retry-After (delta & HTTP-date)", async () => {
  const attemptsByEvent = new Map<string, number[]>();
  const server = await startMockServer((req, _body, res) => {
    const evtId = String(req.headers["x-webhook-event-id"]);
    const times = attemptsByEvent.get(evtId) ?? [];
    times.push(Date.now());
    attemptsByEvent.set(evtId, times);

    if (evtId === "evt-backoff") {
      if (times.length < 4) {
        res.writeHead(times.length === 1 ? 500 : times.length === 2 ? 408 : 503);
        res.end("retry");
        return;
      }
      res.writeHead(200);
      res.end("ok");
      return;
    }

    if (evtId === "evt-retry-after-sec") {
      if (times.length === 1) {
        res.writeHead(429, { "Retry-After": "1" });
        res.end("rate limited");
        return;
      }
      res.writeHead(200);
      res.end("ok");
      return;
    }

    if (evtId === "evt-retry-after-date") {
      if (times.length === 1) {
        const target = new Date(Date.now() + 1200).toUTCString();
        res.writeHead(503, { "Retry-After": target });
        res.end("later");
        return;
      }
      res.writeHead(200);
      res.end("ok");
      return;
    }

    if (evtId === "evt-retry-after-invalid") {
      if (times.length === 1) {
        res.writeHead(500, { "Retry-After": "-5" });
        res.end("bad header");
        return;
      }
      res.writeHead(200);
      res.end("ok");
      return;
    }

    if (evtId === "evt-retry-after-zero") {
      if (times.length === 1) {
        res.writeHead(429, { "Retry-After": "0" });
        res.end("retry now");
        return;
      }
      res.writeHead(200);
      res.end("ok");
      return;
    }

    res.writeHead(500);
    res.end("always fail");
  });

  const engine = new WebhookEngine({ pollIntervalMs: 15 });
  engine.registerEndpoint({
    id: "ep-retry",
    url: server.url,
    secrets: ["s"],
    maxInFlight: 5,
    maxAttempts: 4,
    baseRetryDelayMs: 60,
    failureThreshold: 20,
  });
  await engine.start();

  try {
    const rBackoff = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-backoff", type: "t", payload: {} });
    const rSec = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-retry-after-sec", type: "t", payload: {} });
    const rDate = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-retry-after-date", type: "t", payload: {} });
    const rInvalid = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-retry-after-invalid", type: "t", payload: {} });
    const rZero = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-retry-after-zero", type: "t", payload: {} });
    const rExhaust = await engine.enqueue({ endpointId: "ep-retry", eventId: "evt-exhaust", type: "t", payload: {} });

    await engine.waitForIdle(6000);

    assert.equal(engine.getDelivery(rBackoff.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(rBackoff.deliveryId)?.attempts, 4);
    const backoffTimes = attemptsByEvent.get("evt-backoff")!;
    const d1 = backoffTimes[1] - backoffTimes[0];
    const d2 = backoffTimes[2] - backoffTimes[1];
    const d3 = backoffTimes[3] - backoffTimes[2];
    // Deterministic delays: 60ms, 120ms, 240ms (allow small timer jitter margin)
    assert.ok(d1 >= 45, `expected d1 >= 45ms, got ${d1}ms`);
    assert.ok(d2 >= 100, `expected d2 >= 100ms, got ${d2}ms`);
    assert.ok(d3 >= 210, `expected d3 >= 210ms, got ${d3}ms`);

    assert.equal(engine.getDelivery(rSec.deliveryId)?.status, "DELIVERED");
    const secTimes = attemptsByEvent.get("evt-retry-after-sec")!;
    const secDelay = secTimes[1] - secTimes[0];
    assert.ok(secDelay >= 900, `expected Retry-After delta >= 900ms, got ${secDelay}ms`);

    assert.equal(engine.getDelivery(rDate.deliveryId)?.status, "DELIVERED");
    const dateTimes = attemptsByEvent.get("evt-retry-after-date")!;
    const dateDelay = dateTimes[1] - dateTimes[0];
    assert.ok(dateDelay >= 150, `expected Retry-After HTTP-date delay >= 150ms, got ${dateDelay}ms`);

    assert.equal(engine.getDelivery(rInvalid.deliveryId)?.status, "DELIVERED");
    const invalidTimes = attemptsByEvent.get("evt-retry-after-invalid")!;
    assert.ok(invalidTimes[1] - invalidTimes[0] >= 45);

    assert.equal(engine.getDelivery(rZero.deliveryId)?.status, "DELIVERED");
    const zeroTimes = attemptsByEvent.get("evt-retry-after-zero")!;
    assert.ok(zeroTimes[1] - zeroTimes[0] < 100, `Retry-After: 0 should retry quickly, got ${zeroTimes[1] - zeroTimes[0]}ms`);

    const exhaustRec = engine.getDelivery(rExhaust.deliveryId);
    assert.equal(exhaustRec?.status, "DEAD_LETTER");
    assert.equal(exhaustRec?.attempts, 4);
    assert.equal(exhaustRec?.lastStatusCode, 500);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

test("engine: request timeout truly aborts server request and retries", async () => {
  let abortedCount = 0;
  let attempt = 0;
  const server = await startMockServer((req, _body, res) => {
    attempt += 1;
    if (attempt === 1) {
      req.on("close", () => {
        if (!res.writableEnded) {
          abortedCount += 1;
        }
      });
      // Intentionally stall longer than timeoutMs
      const timer = setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("too late");
        }
      }, 2000);
      res.on("close", () => clearTimeout(timer));
      return;
    }
    res.writeHead(200);
    res.end("recovered");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-timeout",
    url: server.url,
    secrets: ["s"],
    timeoutMs: 120,
    baseRetryDelayMs: 30,
    maxAttempts: 3,
  });
  await engine.start();

  try {
    const start = Date.now();
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-timeout",
      eventId: "evt-to-1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(2000);
    const elapsed = Date.now() - start;

    const rec = engine.getDelivery(deliveryId);
    assert.equal(rec?.status, "DELIVERED");
    assert.equal(rec?.attempts, 2);
    assert.ok(elapsed < 1000, `expected abort+retry < 1000ms, took ${elapsed}ms`);
    assert.equal(abortedCount, 1, "server request should have been aborted on timeout");
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

// ---------------------------------------------------------------------------
// 4. Circuit Breaker State Machine & Concurrent Probe Isolation
// ---------------------------------------------------------------------------

test("engine: circuit breaker CLOSED -> OPEN -> HALF_OPEN -> OPEN -> HALF_OPEN -> CLOSED", async () => {
  let mode: "fail" | "slow_ok" | "ok" = "fail";
  let probeInFlight = 0;
  let maxConcurrentDuringHalfOpen = 0;
  let inHalfOpenCheck = false;
  const hitTimes: number[] = [];

  const server = await startMockServer(async (_req, _body, res) => {
    hitTimes.push(Date.now());
    if (inHalfOpenCheck) {
      probeInFlight += 1;
      if (probeInFlight > maxConcurrentDuringHalfOpen) {
        maxConcurrentDuringHalfOpen = probeInFlight;
      }
      await sleep(100);
      probeInFlight -= 1;
    }

    if (mode === "fail") {
      res.writeHead(500);
      res.end("down");
      return;
    }
    if (mode === "slow_ok") {
      await sleep(80);
      res.writeHead(200);
      res.end("ok");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const engine = new WebhookEngine({ pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-cb",
    url: server.url,
    secrets: ["s"],
    maxInFlight: 3,
    maxAttempts: 10,
    baseRetryDelayMs: 20,
    failureThreshold: 3,
    circuitCooldownMs: 250,
  });
  await engine.start();

  try {
    assert.equal(engine.getCircuitState("ep-cb"), "CLOSED");

    // 3 consecutive retryable failures open the circuit
    const e1 = await engine.enqueue({ endpointId: "ep-cb", eventId: "c1", type: "t", payload: {} });
    const e2 = await engine.enqueue({ endpointId: "ep-cb", eventId: "c2", type: "t", payload: {} });
    const e3 = await engine.enqueue({ endpointId: "ep-cb", eventId: "c3", type: "t", payload: {} });

    while (engine.getCircuitState("ep-cb") !== "OPEN") {
      await sleep(5);
    }
    const openedAt = Date.now();
    const hitsAtOpen = hitTimes.length;

    // Enqueue extra events while OPEN: must NOT be sent or consume attempts during cooldown
    const e4 = await engine.enqueue({ endpointId: "ep-cb", eventId: "c4", type: "t", payload: {} });
    const e5 = await engine.enqueue({ endpointId: "ep-cb", eventId: "c5", type: "t", payload: {} });

    await sleep(140);
    assert.equal(engine.getCircuitState("ep-cb"), "OPEN");
    assert.equal(hitTimes.length, hitsAtOpen, "no requests allowed while circuit is OPEN");
    assert.equal(engine.getDelivery(e4.deliveryId)?.attempts, 0);
    assert.equal(engine.getDelivery(e5.deliveryId)?.attempts, 0);

    // First HALF_OPEN probe fails -> immediately re-OPENs with another cooldown
    inHalfOpenCheck = true;
    while (hitTimes.length === hitsAtOpen) {
      await sleep(5);
    }
    const firstProbeAt = Date.now();
    assert.ok(
      firstProbeAt - openedAt >= 200,
      `probe fired too early (${firstProbeAt - openedAt}ms)`,
    );
    // While probe is running, state is HALF_OPEN and only 1 probe may run
    assert.equal(engine.getCircuitState("ep-cb"), "HALF_OPEN");
    await sleep(40);
    assert.equal(maxConcurrentDuringHalfOpen, 1);

    // Wait for failing probe to finish and re-open circuit
    while (engine.getCircuitState("ep-cb") !== "OPEN") {
      await sleep(5);
    }
    const hitsAfterFailedProbe = hitTimes.length;
    assert.equal(hitsAfterFailedProbe, hitsAtOpen + 1, "only 1 probe should have run");

    // Switch server to healthy for next HALF_OPEN probe
    mode = "slow_ok";
    inHalfOpenCheck = false;
    while (hitTimes.length === hitsAfterFailedProbe) {
      await sleep(5);
    }
    assert.equal(engine.getCircuitState("ep-cb"), "HALF_OPEN");
    await sleep(25);
    assert.equal(hitTimes.length, hitsAfterFailedProbe + 1, "still only 1 probe in flight");

    // Once probe succeeds, circuit closes and drains all remaining queued deliveries
    await engine.waitForIdle(4000);
    assert.equal(engine.getCircuitState("ep-cb"), "CLOSED");
    for (const id of [e1.deliveryId, e2.deliveryId, e3.deliveryId, e4.deliveryId, e5.deliveryId]) {
      assert.equal(engine.getDelivery(id)?.status, "DELIVERED");
    }
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

// ---------------------------------------------------------------------------
// 5. DLQ Replay, Persistence Across Restarts & Graceful Shutdown
// ---------------------------------------------------------------------------

test("engine: DLQ replay resets delivery record and respects deduplication", async () => {
  let failMode = true;
  const server = await startMockServer((_req, _body, res) => {
    if (failMode) {
      res.writeHead(422);
      res.end("invalid");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const { dir, stateFile } = makeTempStateFile();
  const engine = new WebhookEngine({ stateFile });
  engine.registerEndpoint({ id: "ep-dlq", url: server.url, secrets: ["s"], maxAttempts: 2 });
  await engine.start();

  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-dlq",
      eventId: "evt-dlq-1",
      type: "user.created",
      payload: { name: "Ada" },
    });
    await engine.waitForIdle(3000);

    assert.equal(engine.getDelivery(deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.listDeadLetters().length, 1);

    // Invalid replay calls must throw
    await assert.rejects(() => engine.replayDeadLetter("nonexistent"));

    // Fix receiver and replay
    failMode = false;
    const replayed = await engine.replayDeadLetter(deliveryId);
    assert.equal(replayed.status, "PENDING");
    assert.equal(replayed.attempts, 0);
    assert.equal(replayed.lastError, undefined);

    await engine.waitForIdle(3000);
    const done = engine.getDelivery(deliveryId);
    assert.equal(done?.status, "DELIVERED");
    assert.equal(done?.attempts, 1);
    assert.equal(engine.listDeadLetters().length, 0);

    // Replaying a DELIVERED record must throw
    await assert.rejects(() => engine.replayDeadLetter(deliveryId));

    // Original dedup key remains active
    const dup = await engine.enqueue({
      endpointId: "ep-dlq",
      eventId: "evt-dlq-1",
      type: "user.created",
      payload: { name: "Ada" },
    });
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.deliveryId, deliveryId);
  } finally {
    await engine.shutdown(2000);
    await server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("engine: graceful shutdown aborts timed-out in-flight requests and persists for restart recovery", async () => {
  const deliveredEvents: string[] = [];
  let blockSecond = true;
  let secondArrived!: () => void;
  const secondArrivedPromise = new Promise<void>((resolve) => {
    secondArrived = resolve;
  });

  const server = await startMockServer((req, _body, res) => {
    const evtId = String(req.headers["x-webhook-event-id"]);
    if (evtId === "evt-stuck" && blockSecond) {
      secondArrived();
      const timer = setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("late");
        }
      }, 5000);
      res.on("close", () => clearTimeout(timer));
      return;
    }
    if (evtId === "evt-dead") {
      res.writeHead(400);
      res.end("bad");
      return;
    }
    deliveredEvents.push(evtId);
    res.writeHead(200);
    res.end("ok");
  });

  const { dir, stateFile } = makeTempStateFile();
  let engine1: WebhookEngine | undefined;
  let engine2: WebhookEngine | undefined;
  let engine3: WebhookEngine | undefined;

  try {
    engine1 = new WebhookEngine({ stateFile });
    engine1.registerEndpoint({ id: "ep-p", url: server.url, secrets: ["s"], timeoutMs: 4000 });
    await engine1.start();

    const okRes = await engine1.enqueue({ endpointId: "ep-p", eventId: "evt-ok", type: "t", payload: { n: 1 } });
    const deadRes = await engine1.enqueue({ endpointId: "ep-p", eventId: "evt-dead", type: "t", payload: { n: 2 } });
    await engine1.waitForIdle(3000);

    // Enqueue a hanging request and shut down with a short timeout
    const stuckRes = await engine1.enqueue({ endpointId: "ep-p", eventId: "evt-stuck", type: "t", payload: { n: 3 } });
    await secondArrivedPromise;

    const shutStart = Date.now();
    await engine1.shutdown(120);
    const shutElapsed = Date.now() - shutStart;
    assert.ok(shutElapsed < 1000, `shutdown took too long: ${shutElapsed}ms`);

    // Post-shutdown enqueue must reject
    await assert.rejects(() =>
      engine1!.enqueue({ endpointId: "ep-p", eventId: "evt-after", type: "t", payload: {} }),
    );

    // Persisted state should have evt-stuck reverted to PENDING, no leftover temp files
    assert.equal(engine1.getDelivery(stuckRes.deliveryId)?.status, "PENDING");
    assert.equal(engine1.getDelivery(stuckRes.deliveryId)?.attempts, 0);
    const filesInDir = fs.readdirSync(path.dirname(stateFile));
    assert.deepEqual(filesInDir, ["state.json"]);

    // Simulate a hard crash where an IN_FLIGHT record was written to disk
    const rawState = JSON.parse(fs.readFileSync(stateFile, "utf8")) as {
      version: number;
      deliveries: Array<Record<string, unknown>>;
      dedupIndex: Array<[string, string]>;
    };
    const crashedId = "dlv_crashed_inflight";
    rawState.deliveries.push({
      deliveryId: crashedId,
      endpointId: "ep-p",
      eventId: "evt-crashed",
      type: "t",
      payloadJson: JSON.stringify({ eventId: "evt-crashed", type: "t", payload: {} }),
      status: "IN_FLIGHT",
      attempts: 1,
      maxAttempts: 4,
      nextAttemptAt: Date.now() - 100,
      createdAt: Date.now() - 100,
      updatedAt: Date.now() - 100,
    });
    rawState.dedupIndex.push([JSON.stringify(["ep-p", "evt-crashed"]), crashedId]);
    fs.writeFileSync(stateFile, JSON.stringify(rawState), "utf8");

    // Restart engine2: loads state, recovers stuck + crashed, does NOT re-deliver evt-ok
    blockSecond = false;
    engine2 = new WebhookEngine({ stateFile });
    engine2.registerEndpoint({ id: "ep-p", url: server.url, secrets: ["s"], timeoutMs: 2000 });
    await engine2.start();
    await engine2.waitForIdle(3000);

    assert.equal(engine2.getDelivery(okRes.deliveryId)?.status, "DELIVERED");
    assert.equal(engine2.getDelivery(deadRes.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine2.getDelivery(stuckRes.deliveryId)?.status, "DELIVERED");
    assert.equal(engine2.getDelivery(stuckRes.deliveryId)?.attempts, 1);
    assert.equal(engine2.getDelivery(crashedId)?.status, "DELIVERED");
    assert.equal(engine2.listDeadLetters().length, 1);

    // Delivered event was never re-delivered; stuck and crashed were each delivered once
    assert.deepEqual(
      deliveredEvents.filter((e) => e === "evt-ok").length,
      1,
    );
    assert.deepEqual(
      deliveredEvents.filter((e) => e === "evt-stuck").length,
      1,
    );
    assert.deepEqual(
      deliveredEvents.filter((e) => e === "evt-crashed").length,
      1,
    );

    // Dedup survives restart
    const dup = await engine2.enqueue({ endpointId: "ep-p", eventId: "evt-ok", type: "t", payload: {} });
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.deliveryId, okRes.deliveryId);

    // Test enqueue-before-start does not clobber persisted state
    await engine2.shutdown(2000);
    engine3 = new WebhookEngine({ stateFile });
    engine3.registerEndpoint({ id: "ep-p", url: server.url, secrets: ["s"] });
    const preStart = await engine3.enqueue({ endpointId: "ep-p", eventId: "evt-pre", type: "t", payload: {} });
    assert.equal(preStart.deduplicated, false);
    const dupBeforeStart = await engine3.enqueue({ endpointId: "ep-p", eventId: "evt-ok", type: "t", payload: {} });
    assert.equal(dupBeforeStart.deduplicated, true);
    await engine3.start();
    await engine3.waitForIdle(3000);
    assert.equal(engine3.getDelivery(preStart.deliveryId)?.status, "DELIVERED");
    assert.equal(deliveredEvents.filter((e) => e === "evt-ok").length, 1);
  } finally {
    await engine1?.shutdown(1000);
    await engine2?.shutdown(1000);
    await engine3?.shutdown(1000);
    await server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("engine: start before registerEndpoint resumes pending deliveries", async () => {
  const server = await startMockServer((_req, _body, res) => {
    res.writeHead(200);
    res.end("ok");
  });
  const { dir, stateFile } = makeTempStateFile();
  const engine1 = new WebhookEngine({ stateFile });
  const engine2 = new WebhookEngine({ stateFile });

  try {
    engine1.registerEndpoint({ id: "ep-late", url: server.url, secrets: ["s"] });
    const { deliveryId } = await engine1.enqueue({
      endpointId: "ep-late",
      eventId: "evt-late-1",
      type: "t",
      payload: {},
    });
    await engine1.shutdown(1000);

    // On restart, start() is called before registerEndpoint()
    await engine2.start();
    engine2.registerEndpoint({ id: "ep-late", url: server.url, secrets: ["s"] });
    await engine2.waitForIdle(3000);
    assert.equal(engine2.getDelivery(deliveryId)?.status, "DELIVERED");
  } finally {
    await engine1.shutdown(1000);
    await engine2.shutdown(1000);
    await server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("engine: custom clock controls circuit breaker cooldown transitions", async () => {
  let fakeNow = 1_700_000_000_000;
  let shouldFail = true;
  const server = await startMockServer((_req, _body, res) => {
    res.writeHead(shouldFail ? 500 : 200);
    res.end(shouldFail ? "err" : "ok");
  });

  const engine = new WebhookEngine({ now: () => fakeNow, pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-clk",
    url: server.url,
    secrets: ["s"],
    failureThreshold: 1,
    circuitCooldownMs: 5000,
    baseRetryDelayMs: 100,
    maxAttempts: 3,
  });
  await engine.start();

  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-clk",
      eventId: "evt-clk-1",
      type: "t",
      payload: {},
    });
    while (engine.getCircuitState("ep-clk") !== "OPEN") {
      await sleep(5);
    }

    fakeNow += 4999;
    assert.equal(engine.getCircuitState("ep-clk"), "OPEN");

    shouldFail = false;
    fakeNow += 1;
    assert.equal(engine.getCircuitState("ep-clk"), "HALF_OPEN");

    await engine.waitForIdle(2000);
    assert.equal(engine.getCircuitState("ep-clk"), "CLOSED");
    assert.equal(engine.getDelivery(deliveryId)?.status, "DELIVERED");
  } finally {
    await engine.shutdown(1000);
    await server.close();
  }
});

test("engine: waitForIdle rejects cleanly on timeout and defensive record copies prevent mutation", async () => {
  const server = await startMockServer(async (_req, _body, res) => {
    await sleep(300);
    res.writeHead(200);
    res.end("ok");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep-mut", url: server.url, secrets: ["s"] });
  await engine.start();

  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-mut",
      eventId: "evt-mut-1",
      type: "t",
      payload: {},
    });
    const snap = engine.getDelivery(deliveryId);
    assert.ok(snap);
    snap.status = "DEAD_LETTER";
    assert.notEqual(engine.getDelivery(deliveryId)?.status, "DEAD_LETTER");

    await assert.rejects(() => engine.waitForIdle(50));
    await engine.waitForIdle(2000);
    assert.equal(engine.getDelivery(deliveryId)?.status, "DELIVERED");
  } finally {
    await engine.shutdown(1000);
    await server.close();
  }
});

test("engine: network error retries and trips circuit, stale pre-OPEN response does not close circuit, replay works across OPEN->HALF_OPEN, and shutdown is idempotent", async () => {
  // 1) Network error against an unused closed port
  const closedServer = http.createServer();
  const closedPort = await new Promise<number>((resolve) => {
    closedServer.listen(0, "127.0.0.1", () => {
      const addr = closedServer.address();
      resolve(typeof addr === "object" && addr ? addr.port : 0);
    });
  });
  await new Promise<void>((resolve) => closedServer.close(() => resolve()));

  const netEngine = new WebhookEngine();
  netEngine.registerEndpoint({
    id: "ep-net",
    url: `http://127.0.0.1:${closedPort}/webhook`,
    secrets: ["s"],
    maxAttempts: 2,
    baseRetryDelayMs: 20,
    failureThreshold: 2,
    circuitCooldownMs: 200,
  });
  await netEngine.start();

  try {
    const { deliveryId } = await netEngine.enqueue({
      endpointId: "ep-net",
      eventId: "evt-net-1",
      type: "t",
      payload: {},
    });
    await netEngine.waitForIdle(3000);
    const rec = netEngine.getDelivery(deliveryId);
    assert.equal(rec?.status, "DEAD_LETTER");
    assert.equal(rec?.attempts, 2);
    assert.equal(rec?.lastStatusCode, undefined);
    assert.equal(netEngine.getCircuitState("ep-net"), "OPEN");
  } finally {
    await Promise.all([netEngine.shutdown(1000), netEngine.shutdown(1000)]);
  }

  // 2) Stale pre-OPEN 200 response must not close OPEN circuit; replayDeadLetter during OPEN waits for probe
  let releaseStale!: () => void;
  const staleGate = new Promise<void>((resolve) => {
    releaseStale = resolve;
  });
  let serverHealthy = false;
  let reqCount = 0;

  const cbServer = await startMockServer(async (req, _body, res) => {
    reqCount += 1;
    const evtId = String(req.headers["x-webhook-event-id"]);
    if (evtId === "evt-stale-ok") {
      await staleGate;
      res.writeHead(200);
      res.end("late-ok");
      return;
    }
    if (!serverHealthy) {
      res.writeHead(500);
      res.end("fail");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const engine = new WebhookEngine({ pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-iso",
    url: cbServer.url,
    secrets: ["s"],
    maxInFlight: 2,
    maxAttempts: 1,
    failureThreshold: 1,
    circuitCooldownMs: 220,
    baseRetryDelayMs: 20,
  });
  await engine.start();

  try {
    // Dispatch stale 200 request and a failing request concurrently in epoch 0
    await engine.enqueue({ endpointId: "ep-iso", eventId: "evt-stale-ok", type: "t", payload: {} });
    const failRes = await engine.enqueue({ endpointId: "ep-iso", eventId: "evt-fail", type: "t", payload: {} });

    while (engine.getCircuitState("ep-iso") !== "OPEN") {
      await sleep(5);
    }
    assert.equal(engine.getDelivery(failRes.deliveryId)?.status, "DEAD_LETTER");

    // Release stale 200 response from epoch 0; circuit MUST remain OPEN
    releaseStale();
    await sleep(60);
    assert.equal(engine.getCircuitState("ep-iso"), "OPEN");

    // Replay DEAD_LETTER while circuit is OPEN: waits for cooldown, then succeeds as probe
    serverHealthy = true;
    const beforeReplayCount = reqCount;
    const replayed = await engine.replayDeadLetter(failRes.deliveryId);
    assert.equal(replayed.status, "PENDING");
    assert.equal(replayed.attempts, 0);
    await sleep(40);
    assert.equal(reqCount, beforeReplayCount, "replay must wait during OPEN cooldown");

    await engine.waitForIdle(2000);
    assert.equal(engine.getCircuitState("ep-iso"), "CLOSED");
    assert.equal(engine.getDelivery(failRes.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(failRes.deliveryId)?.attempts, 1);
  } finally {
    releaseStale();
    await engine.shutdown(1000);
    await cbServer.close();
  }
});

test("engine: intra-endpoint backoff does not block ready deliveries on the same endpoint", async () => {
  const attempts = new Map<string, number>();
  const server = await startMockServer((req, _body, res) => {
    const evtId = String(req.headers["x-webhook-event-id"]);
    const n = (attempts.get(evtId) ?? 0) + 1;
    attempts.set(evtId, n);
    if (evtId === "evt-slow-retry" && n === 1) {
      res.writeHead(429, { "Retry-After": "1" });
      res.end("wait");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-hol",
    url: server.url,
    secrets: ["s"],
    maxInFlight: 1,
    maxAttempts: 3,
    failureThreshold: 5,
  });
  await engine.start();

  try {
    await engine.enqueue({ endpointId: "ep-hol", eventId: "evt-slow-retry", type: "t", payload: {} });
    while ((attempts.get("evt-slow-retry") ?? 0) < 1) {
      await sleep(5);
    }
    const t0 = Date.now();
    const fast = await engine.enqueue({ endpointId: "ep-hol", eventId: "evt-ready", type: "t", payload: {} });
    while (engine.getDelivery(fast.deliveryId)?.status !== "DELIVERED") {
      await sleep(5);
    }
    const elapsed = Date.now() - t0;
    assert.ok(elapsed < 250, `ready delivery was blocked by backed-off sibling (${elapsed}ms)`);
    await engine.waitForIdle(3000);
  } finally {
    await engine.shutdown(1000);
    await server.close();
  }
});
