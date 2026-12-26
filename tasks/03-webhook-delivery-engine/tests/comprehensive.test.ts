import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { parseRetryAfterMs } from "../src/retry.ts";
import { signPayload, verifySignature } from "../src/signer.ts";
import type { DeliveryRecord } from "../src/types.ts";

interface CapturedRequest {
  method: string;
  url: string;
  headers: http.IncomingHttpHeaders;
  body: string;
  receivedAt: number;
}

type MockHandler = (
  req: CapturedRequest,
  res: http.ServerResponse,
  rawReq: http.IncomingMessage,
) => void | Promise<void>;

interface MockServer {
  url: string;
  port: number;
  requests: CapturedRequest[];
  getInFlight: () => number;
  getPeakInFlight: () => number;
  setHandler: (fn: MockHandler) => void;
  close: () => Promise<void>;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function createMockServer(initialHandler?: MockHandler): Promise<MockServer> {
  const requests: CapturedRequest[] = [];
  let inFlight = 0;
  let peakInFlight = 0;
  let handler: MockHandler =
    initialHandler ??
    ((_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
    });

  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
    });
    req.on("end", () => {
      const captured: CapturedRequest = {
        method: req.method ?? "GET",
        url: req.url ?? "/",
        headers: req.headers,
        body: Buffer.concat(chunks).toString("utf8"),
        receivedAt: Date.now(),
      };
      requests.push(captured);

      inFlight += 1;
      if (inFlight > peakInFlight) {
        peakInFlight = inFlight;
      }

      let decremented = false;
      const done = () => {
        if (!decremented) {
          decremented = true;
          inFlight -= 1;
        }
      };
      res.once("finish", done);
      res.once("close", done);

      Promise.resolve(handler(captured, res, req)).catch((err) => {
        if (!res.headersSent) {
          res.writeHead(500);
          res.end(String(err));
        } else {
          res.destroy();
        }
      });
    });
  });

  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const addr = server.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;

  return {
    url: `http://127.0.0.1:${port}/webhook`,
    port,
    requests,
    getInFlight: () => inFlight,
    getPeakInFlight: () => peakInFlight,
    setHandler: (fn: MockHandler) => {
      handler = fn;
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
  };
}

// ============================================================================
// 1. HMAC Signing, Replay Protection & Key Rotation
// ============================================================================

test("signer: single & multi-secret HMAC-SHA256 formatting and empty secret validation", () => {
  const payload = JSON.stringify({ eventId: "evt_1", amount: 42 });
  const ts = 1700000000;

  const expected1 = crypto
    .createHmac("sha256", "sec_new")
    .update(`${ts}.${payload}`, "utf8")
    .digest("hex");
  const expected2 = crypto
    .createHmac("sha256", "sec_old")
    .update(`${ts}.${payload}`, "utf8")
    .digest("hex");

  assert.equal(signPayload(payload, ts, ["sec_new"]), `t=${ts},v1=${expected1}`);
  assert.equal(
    signPayload(payload, ts, ["sec_new", "sec_old"]),
    `t=${ts},v1=${expected1},v1=${expected2}`,
  );
  // Empty strings in mixed list are ignored
  assert.equal(
    signPayload(payload, ts, ["", "sec_new", ""]),
    `t=${ts},v1=${expected1}`,
  );

  // Empty secrets array or all-empty throws
  assert.throws(() => signPayload(payload, ts, []));
  assert.throws(() => signPayload(payload, ts, ["", ""]));
  assert.throws(() => signPayload(payload, Number.NaN, ["sec_new"]));
});

test("signer: verifySignature rotation, replay window, and malformed header handling", () => {
  const payload = JSON.stringify({ hello: "world", unicode: "你好" });
  const ts = 1700001000;
  const nowMs = ts * 1000;

  const dualHeader = signPayload(payload, ts, ["sec_new", "sec_old"]);

  // Smooth dual-key rotation: receiver with either secret accepts
  assert.equal(verifySignature(payload, dualHeader, ["sec_new"], nowMs, 300), true);
  assert.equal(verifySignature(payload, dualHeader, ["sec_old"], nowMs, 300), true);
  assert.equal(
    verifySignature(payload, dualHeader, ["sec_unrelated", "sec_old"], nowMs, 300),
    true,
  );
  assert.equal(verifySignature(payload, dualHeader, ["sec_wrong"], nowMs, 300), false);

  // Tampered payload fails
  assert.equal(
    verifySignature(payload + " ", dualHeader, ["sec_new"], nowMs, 300),
    false,
  );

  // Replay window boundary checks (past and future)
  assert.equal(
    verifySignature(payload, dualHeader, ["sec_new"], (ts + 300) * 1000, 300),
    true,
  );
  assert.equal(
    verifySignature(payload, dualHeader, ["sec_new"], (ts + 301) * 1000, 300),
    false,
  );
  assert.equal(
    verifySignature(payload, dualHeader, ["sec_new"], (ts - 300) * 1000, 300),
    true,
  );
  assert.equal(
    verifySignature(payload, dualHeader, ["sec_new"], (ts - 301) * 1000, 300),
    false,
  );

  // Malformed headers must return false and never throw (including different length v1 for timingSafeEqual)
  const malformedHeaders = [
    "",
    "   ",
    "garbage",
    `t=${ts}`,
    `v1=deadbeef`,
    `t=notanumber,v1=${"a".repeat(64)}`,
    `t=${ts}.5,v1=${"a".repeat(64)}`,
    `t=-10,v1=${"a".repeat(64)}`,
    `t=${ts},t=${ts},v1=${"a".repeat(64)}`,
    `t=${ts},v1=`,
    `t=${ts},v1=short`,
    `t=${ts},,v1=${"a".repeat(64)}`,
    `t=${ts},v1=${"a".repeat(64)},malformed_no_equals`,
  ];
  for (const h of malformedHeaders) {
    assert.equal(
      verifySignature(payload, h, ["sec_new"], nowMs, 300),
      false,
      `Expected malformed header to fail: ${JSON.stringify(h)}`,
    );
  }

  assert.equal(verifySignature(payload, dualHeader, [], nowMs, 300), false);
  assert.equal(verifySignature(payload, dualHeader, ["sec_new"], nowMs, -1), false);
});

test("engine: delivers required headers and supports dual-secret rotation", async () => {
  const server = await createMockServer();
  const fixedNow = 1710000500_000;
  const engine = new WebhookEngine({ now: () => fixedNow });

  engine.registerEndpoint({
    id: "ep-rot",
    url: server.url,
    secrets: ["whsec_v2", "whsec_v1"],
  });

  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-rot",
      eventId: "evt_rot_1",
      type: "invoice.paid",
      payload: { id: 99 },
    });
    await engine.waitForIdle(3000);

    assert.equal(server.requests.length, 1);
    const req = server.requests[0];
    assert.equal(req.method, "POST");
    assert.equal(req.headers["content-type"], "application/json");
    assert.equal(req.headers["x-webhook-delivery-id"], deliveryId);
    assert.equal(req.headers["x-webhook-event-id"], "evt_rot_1");
    assert.equal(req.headers["x-webhook-timestamp"], String(Math.floor(fixedNow / 1000)));

    const sigHeader = String(req.headers["x-webhook-signature"] ?? "");
    assert.equal(sigHeader.split(",v1=").length - 1, 2);
    assert.equal(verifySignature(req.body, sigHeader, ["whsec_v1"], fixedNow, 300), true);
    assert.equal(verifySignature(req.body, sigHeader, ["whsec_v2"], fixedNow, 300), true);
    assert.equal(verifySignature(req.body, sigHeader, ["whsec_v3"], fixedNow, 300), false);

    // Rotate secrets dynamically via registerEndpoint
    engine.registerEndpoint({
      id: "ep-rot",
      url: server.url,
      secrets: ["whsec_v3"],
    });
    await engine.enqueue({
      endpointId: "ep-rot",
      eventId: "evt_rot_2",
      type: "invoice.paid",
      payload: { id: 100 },
    });
    await engine.waitForIdle(3000);

    assert.equal(server.requests.length, 2);
    const sig2 = String(server.requests[1].headers["x-webhook-signature"] ?? "");
    assert.equal(verifySignature(server.requests[1].body, sig2, ["whsec_v3"], fixedNow, 300), true);
    assert.equal(verifySignature(server.requests[1].body, sig2, ["whsec_v1"], fixedNow, 300), false);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

// ============================================================================
// 2. Deduplication, Concurrency Limits & Anti-Head-of-Line Blocking
// ============================================================================

test("dedup: idempotent by (endpointId, eventId), distinct across endpoints, rejects unknown/shutdown", async () => {
  const server1 = await createMockServer();
  const server2 = await createMockServer();
  const engine = new WebhookEngine();

  engine.registerEndpoint({ id: "ep-1", url: server1.url, secrets: ["s1"] });
  engine.registerEndpoint({ id: "ep-2", url: server2.url, secrets: ["s2"] });

  await engine.start();
  try {
    // Unknown endpoint throws
    await assert.rejects(() =>
      engine.enqueue({
        endpointId: "ep-unknown",
        eventId: "evt_x",
        type: "test",
        payload: {},
      }),
    );

    const first = await engine.enqueue({
      endpointId: "ep-1",
      eventId: "evt_dup_1",
      type: "order.created",
      payload: { n: 1 },
    });
    assert.equal(first.deduplicated, false);

    // Immediate duplicate while pending/in-flight
    const dupImmediate = await engine.enqueue({
      endpointId: "ep-1",
      eventId: "evt_dup_1",
      type: "order.created",
      payload: { n: 2 },
    });
    assert.equal(dupImmediate.deduplicated, true);
    assert.equal(dupImmediate.deliveryId, first.deliveryId);

    // Same eventId on a DIFFERENT endpoint must NOT deduplicate
    const otherEp = await engine.enqueue({
      endpointId: "ep-2",
      eventId: "evt_dup_1",
      type: "order.created",
      payload: { n: 1 },
    });
    assert.equal(otherEp.deduplicated, false);
    assert.notEqual(otherEp.deliveryId, first.deliveryId);

    await engine.waitForIdle(3000);

    // Duplicate AFTER DELIVERED must still deduplicate and not re-deliver or reset status
    const dupAfterDelivered = await engine.enqueue({
      endpointId: "ep-1",
      eventId: "evt_dup_1",
      type: "order.created",
      payload: { n: 3 },
    });
    assert.equal(dupAfterDelivered.deduplicated, true);
    assert.equal(dupAfterDelivered.deliveryId, first.deliveryId);
    await engine.waitForIdle(3000);

    assert.equal(server1.requests.length, 1);
    assert.equal(server2.requests.length, 1);
    assert.equal(engine.getDelivery(first.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(first.deliveryId)?.attempts, 1);

    await engine.shutdown(2000);

    // Enqueue after shutdown must throw
    await assert.rejects(() =>
      engine.enqueue({
        endpointId: "ep-1",
        eventId: "evt_after_shutdown",
        type: "test",
        payload: {},
      }),
    );
  } finally {
    await engine.shutdown(2000);
    await server1.close();
    await server2.close();
  }
});

test("concurrency: enforces per-endpoint maxInFlight and globalMaxConcurrency strictly", async () => {
  let globalInFlight = 0;
  let globalPeak = 0;

  const makeDelayedHandler = (): MockHandler => async (_req, res) => {
    globalInFlight += 1;
    if (globalInFlight > globalPeak) {
      globalPeak = globalInFlight;
    }
    await delay(45);
    globalInFlight -= 1;
    res.writeHead(200);
    res.end("ok");
  };

  const s1 = await createMockServer(makeDelayedHandler());
  const s2 = await createMockServer(makeDelayedHandler());
  const s3 = await createMockServer(makeDelayedHandler());

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({ id: "ep-1", url: s1.url, secrets: ["s1"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "ep-2", url: s2.url, secrets: ["s2"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "ep-3", url: s3.url, secrets: ["s3"], maxInFlight: 2 });

  await engine.start();
  try {
    const ids: string[] = [];
    for (let i = 0; i < 6; i++) {
      for (const epId of ["ep-1", "ep-2", "ep-3"]) {
        const res = await engine.enqueue({
          endpointId: epId,
          eventId: `evt_${epId}_${i}`,
          type: "batch.item",
          payload: { i },
        });
        ids.push(res.deliveryId);
      }
    }

    await engine.waitForIdle(5000);

    for (const id of ids) {
      assert.equal(engine.getDelivery(id)?.status, "DELIVERED");
    }

    assert.ok(s1.getPeakInFlight() <= 2, `ep-1 peak ${s1.getPeakInFlight()} exceeded 2`);
    assert.ok(s2.getPeakInFlight() <= 2, `ep-2 peak ${s2.getPeakInFlight()} exceeded 2`);
    assert.ok(s3.getPeakInFlight() <= 2, `ep-3 peak ${s3.getPeakInFlight()} exceeded 2`);
    assert.ok(globalPeak <= 4, `global peak ${globalPeak} exceeded 4`);
    assert.ok(globalPeak >= 3, `expected global parallelism >= 3, got ${globalPeak}`);
  } finally {
    await engine.shutdown(2000);
    await s1.close();
    await s2.close();
    await s3.close();
  }
});

test("fairness: slow endpoint with backlog does NOT head-of-line block fast endpoint", async () => {
  const slowServer = await createMockServer(async (_req, res) => {
    await delay(280);
    res.writeHead(200);
    res.end("slow-ok");
  });
  const fastServer = await createMockServer(async (_req, res) => {
    await delay(5);
    res.writeHead(200);
    res.end("fast-ok");
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 6 });
  engine.registerEndpoint({
    id: "ep-slow",
    url: slowServer.url,
    secrets: ["s-slow"],
    maxInFlight: 2,
  });
  engine.registerEndpoint({
    id: "ep-fast",
    url: fastServer.url,
    secrets: ["s-fast"],
    maxInFlight: 3,
  });

  await engine.start();
  try {
    const startAt = Date.now();
    // Flood slow endpoint FIRST with 8 tasks (would take >1100ms sequentially at maxInFlight=2)
    const slowIds: string[] = [];
    for (let i = 0; i < 8; i++) {
      const r = await engine.enqueue({
        endpointId: "ep-slow",
        eventId: `slow_${i}`,
        type: "slow.event",
        payload: { i },
      });
      slowIds.push(r.deliveryId);
    }

    // Then enqueue 6 fast endpoint tasks
    const fastIds: string[] = [];
    for (let i = 0; i < 6; i++) {
      const r = await engine.enqueue({
        endpointId: "ep-fast",
        eventId: `fast_${i}`,
        type: "fast.event",
        payload: { i },
      });
      fastIds.push(r.deliveryId);
    }

    // Wait specifically until all fast tasks finish
    const fastDeadline = Date.now() + 2000;
    while (Date.now() < fastDeadline) {
      const allFastDone = fastIds.every(
        (id) => engine.getDelivery(id)?.status === "DELIVERED",
      );
      if (allFastDone) {
        break;
      }
      await delay(10);
    }
    const fastElapsed = Date.now() - startAt;
    assert.ok(
      fastIds.every((id) => engine.getDelivery(id)?.status === "DELIVERED"),
      "all fast deliveries should complete quickly",
    );
    assert.ok(
      fastElapsed < 240,
      `fast endpoint took ${fastElapsed}ms, indicating head-of-line blocking by 280ms slow endpoint`,
    );

    // Slow tasks are still running / finishing afterwards
    const slowCompletedSoFar = slowIds.filter(
      (id) => engine.getDelivery(id)?.status === "DELIVERED",
    ).length;
    assert.ok(
      slowCompletedSoFar < slowIds.length,
      "fast endpoint must finish well before slow endpoint drains",
    );

    await engine.waitForIdle(5000);
    for (const id of slowIds) {
      assert.equal(engine.getDelivery(id)?.status, "DELIVERED");
    }
  } finally {
    await engine.shutdown(2000);
    await slowServer.close();
    await fastServer.close();
  }
});

// ============================================================================
// 3. Status Classification, Timeout Abortion, Backoff & Retry-After
// ============================================================================

test("status classification: 2xx succeeds, non-retryable 4xx DLQs immediately, 408/429/5xx retry", async () => {
  const statusByEvent = new Map<string, number[]>();
  statusByEvent.set("evt_201", [201]);
  statusByEvent.set("evt_400", [400]);
  statusByEvent.set("evt_401", [401]);
  statusByEvent.set("evt_403", [403]);
  statusByEvent.set("evt_404", [404]);
  statusByEvent.set("evt_422", [422]);
  statusByEvent.set("evt_408_ok", [408, 200]);
  statusByEvent.set("evt_429_ok", [429, 200]);
  statusByEvent.set("evt_503_ok", [503, 502, 200]);
  statusByEvent.set("evt_500_dlq", [500, 500, 500]);

  const server = await createMockServer((req, res) => {
    const evId = String(req.headers["x-webhook-event-id"] ?? "");
    const seq = statusByEvent.get(evId) ?? [200];
    const code = seq.length > 1 ? (seq.shift() as number) : seq[0];
    res.writeHead(code, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ code }));
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 10 });
  engine.registerEndpoint({
    id: "ep-status",
    url: server.url,
    secrets: ["sec"],
    maxInFlight: 10,
    maxAttempts: 3,
    baseRetryDelayMs: 20,
    failureThreshold: 50, // high threshold to isolate status behavior
  });

  await engine.start();
  try {
    const ids = new Map<string, string>();
    for (const evId of statusByEvent.keys()) {
      const r = await engine.enqueue({
        endpointId: "ep-status",
        eventId: evId,
        type: "status.test",
        payload: {},
      });
      ids.set(evId, r.deliveryId);
    }

    await engine.waitForIdle(5000);

    // 201
    const r201 = engine.getDelivery(ids.get("evt_201")!)!;
    assert.equal(r201.status, "DELIVERED");
    assert.equal(r201.attempts, 1);
    assert.equal(r201.lastStatusCode, 201);
    assert.ok(typeof r201.deliveredAt === "number");

    // Non-retryable 4xx: immediately DEAD_LETTER with attempts === 1
    for (const code of [400, 401, 403, 404, 422]) {
      const rec = engine.getDelivery(ids.get(`evt_${code}`)!)!;
      assert.equal(rec.status, "DEAD_LETTER", `HTTP ${code} should go straight to DLQ`);
      assert.equal(rec.attempts, 1, `HTTP ${code} must NOT be retried`);
      assert.equal(rec.lastStatusCode, code);
    }

    // Retryable 408, 429, 503->502->200
    assert.equal(engine.getDelivery(ids.get("evt_408_ok")!)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(ids.get("evt_408_ok")!)?.attempts, 2);

    assert.equal(engine.getDelivery(ids.get("evt_429_ok")!)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(ids.get("evt_429_ok")!)?.attempts, 2);

    assert.equal(engine.getDelivery(ids.get("evt_503_ok")!)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(ids.get("evt_503_ok")!)?.attempts, 3);

    // Exhausted 500 -> DEAD_LETTER at maxAttempts=3
    const r500 = engine.getDelivery(ids.get("evt_500_dlq")!)!;
    assert.equal(r500.status, "DEAD_LETTER");
    assert.equal(r500.attempts, 3);
    assert.equal(r500.lastStatusCode, 500);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

test("timeout: AbortController genuinely aborts slow requests and retries to success", async () => {
  let attemptCount = 0;
  let abortedCount = 0;

  const server = await createMockServer((_req, res, rawReq) => {
    attemptCount += 1;
    if (attemptCount <= 2) {
      // Hang for 4 seconds unless client aborts
      const timer = setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("too-late");
        }
      }, 4000);
      rawReq.once("close", () => {
        clearTimeout(timer);
        if (!res.writableEnded) {
          abortedCount += 1;
        }
      });
      return;
    }
    res.writeHead(200);
    res.end("fast-ok");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-timeout",
    url: server.url,
    secrets: ["sec"],
    timeoutMs: 100,
    maxAttempts: 3,
    baseRetryDelayMs: 25,
    failureThreshold: 10,
  });

  await engine.start();
  try {
    const startAt = Date.now();
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep-timeout",
      eventId: "evt_timeout_1",
      type: "slow.op",
      payload: {},
    });

    await engine.waitForIdle(3000);
    const elapsed = Date.now() - startAt;

    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DELIVERED");
    assert.equal(rec.attempts, 3);
    assert.equal(attemptCount, 3);
    assert.ok(elapsed < 1200, `Expected quick abort+retry (<1200ms), took ${elapsed}ms`);
    assert.ok(abortedCount >= 1, `Expected server to observe client abort, saw ${abortedCount}`);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

test("retry: exponential backoff intervals and Retry-After (delta-seconds & HTTP-date)", async () => {
  // Unit-check parseRetryAfterMs directly
  const refNow = 1700000000_000;
  assert.equal(parseRetryAfterMs("0", refNow), 0);
  assert.equal(parseRetryAfterMs("3", refNow), 3000);
  assert.equal(parseRetryAfterMs("  12 ", refNow), 12000);
  assert.equal(parseRetryAfterMs("-5", refNow), undefined);
  assert.equal(parseRetryAfterMs("1.5", refNow), undefined);
  assert.equal(parseRetryAfterMs("not-a-date", refNow), undefined);
  assert.equal(parseRetryAfterMs(null, refNow), undefined);
  assert.equal(
    parseRetryAfterMs(new Date(refNow + 5000).toUTCString(), refNow),
    5000,
  );
  assert.equal(
    parseRetryAfterMs(new Date(refNow - 5000).toUTCString(), refNow),
    0,
  );

  // 1) Exponential backoff timing test
  const backoffTimes: number[] = [];
  const backoffServer = await createMockServer((_req, res) => {
    backoffTimes.push(Date.now());
    res.writeHead(500);
    res.end("err");
  });

  // 2) Retry-After delta-seconds test (1 second vs 20ms base delay)
  const retryAfterSecTimes: number[] = [];
  const retryAfterSecServer = await createMockServer((_req, res) => {
    retryAfterSecTimes.push(Date.now());
    if (retryAfterSecTimes.length === 1) {
      res.writeHead(429, { "Retry-After": "1" });
      res.end("rate limited");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  // 3) Retry-After HTTP-date test (~1.5s future vs 20ms base delay)
  const retryAfterDateTimes: number[] = [];
  let expectedDateTarget = 0;
  const retryAfterDateServer = await createMockServer((_req, res) => {
    retryAfterDateTimes.push(Date.now());
    if (retryAfterDateTimes.length === 1) {
      // Round up to a whole second at least 1100ms in the future
      expectedDateTarget = Math.ceil((Date.now() + 1100) / 1000) * 1000;
      res.writeHead(429, { "Retry-After": new Date(expectedDateTarget).toUTCString() });
      res.end("rate limited date");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const engine = new WebhookEngine({ pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-backoff",
    url: backoffServer.url,
    secrets: ["s"],
    maxAttempts: 4,
    baseRetryDelayMs: 60,
    failureThreshold: 10,
  });
  engine.registerEndpoint({
    id: "ep-ra-sec",
    url: retryAfterSecServer.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 20,
    failureThreshold: 10,
  });
  engine.registerEndpoint({
    id: "ep-ra-date",
    url: retryAfterDateServer.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 20,
    failureThreshold: 10,
  });

  await engine.start();
  try {
    const rBackoff = await engine.enqueue({
      endpointId: "ep-backoff",
      eventId: "evt_bo",
      type: "t",
      payload: {},
    });
    const rSec = await engine.enqueue({
      endpointId: "ep-ra-sec",
      eventId: "evt_sec",
      type: "t",
      payload: {},
    });
    const rDate = await engine.enqueue({
      endpointId: "ep-ra-date",
      eventId: "evt_date",
      type: "t",
      payload: {},
    });

    await engine.waitForIdle(6000);

    // Backoff gaps: ~60ms, ~120ms, ~240ms
    assert.equal(engine.getDelivery(rBackoff.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(backoffTimes.length, 4);
    const gap1 = backoffTimes[1] - backoffTimes[0];
    const gap2 = backoffTimes[2] - backoffTimes[1];
    const gap3 = backoffTimes[3] - backoffTimes[2];
    assert.ok(gap1 >= 45, `gap1=${gap1}ms expected ~60ms`);
    assert.ok(gap2 >= 100, `gap2=${gap2}ms expected ~120ms`);
    assert.ok(gap3 >= 200, `gap3=${gap3}ms expected ~240ms`);
    assert.ok(gap2 > gap1 && gap3 > gap2, `gaps should increase: ${gap1}, ${gap2}, ${gap3}`);

    // Retry-After delta-seconds
    assert.equal(engine.getDelivery(rSec.deliveryId)?.status, "DELIVERED");
    assert.equal(retryAfterSecTimes.length, 2);
    const secGap = retryAfterSecTimes[1] - retryAfterSecTimes[0];
    assert.ok(secGap >= 950, `Retry-After: 1 should wait >=950ms, waited ${secGap}ms`);

    // Retry-After HTTP-date
    assert.equal(engine.getDelivery(rDate.deliveryId)?.status, "DELIVERED");
    assert.equal(retryAfterDateTimes.length, 2);
    assert.ok(
      retryAfterDateTimes[1] >= expectedDateTarget - 50,
      `HTTP-date retry fired early: ${retryAfterDateTimes[1]} < ${expectedDateTarget}`,
    );
  } finally {
    await engine.shutdown(2000);
    await backoffServer.close();
    await retryAfterSecServer.close();
    await retryAfterDateServer.close();
  }
});

// ============================================================================
// 4. Per-Endpoint Circuit Breaker
// ============================================================================

test("circuit breaker: CLOSED -> OPEN -> HALF_OPEN (single probe) -> OPEN -> HALF_OPEN -> CLOSED", async () => {
  let mode: "fail" | "probe_fail_slow" | "probe_ok_slow" | "ok" = "fail";
  let probeObservedConcurrency = 0;

  const server = await createMockServer(async (_req, res) => {
    if (mode === "fail") {
      res.writeHead(500);
      res.end("down");
      return;
    }
    if (mode === "probe_fail_slow") {
      await delay(80);
      probeObservedConcurrency = Math.max(probeObservedConcurrency, server.getInFlight());
      res.writeHead(503);
      res.end("still-down");
      return;
    }
    if (mode === "probe_ok_slow") {
      await delay(60);
      probeObservedConcurrency = Math.max(probeObservedConcurrency, server.getInFlight());
      mode = "ok";
      res.writeHead(200);
      res.end("recovered");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const healthyServer = await createMockServer();

  const engine = new WebhookEngine({ pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-flaky",
    url: server.url,
    secrets: ["sec"],
    maxInFlight: 3,
    maxAttempts: 6,
    baseRetryDelayMs: 20,
    failureThreshold: 3,
    circuitCooldownMs: 260,
  });
  engine.registerEndpoint({
    id: "ep-healthy",
    url: healthyServer.url,
    secrets: ["sec"],
    maxInFlight: 2,
  });

  await engine.start();
  try {
    assert.equal(engine.getCircuitState("ep-flaky"), "CLOSED");

    // Send 3 failing events sequentially (or 1 event failing + 2 more) to trip failureThreshold=3
    const ids: string[] = [];
    for (let i = 0; i < 3; i++) {
      const r = await engine.enqueue({
        endpointId: "ep-flaky",
        eventId: `trip_${i}`,
        type: "cb.test",
        payload: { i },
      });
      ids.push(r.deliveryId);
    }

    // Wait until circuit transitions to OPEN
    const openDeadline = Date.now() + 2000;
    while (engine.getCircuitState("ep-flaky") !== "OPEN" && Date.now() < openDeadline) {
      await delay(5);
    }
    assert.equal(engine.getCircuitState("ep-flaky"), "OPEN");

    // Healthy endpoint must remain CLOSED and work independently!
    assert.equal(engine.getCircuitState("ep-healthy"), "CLOSED");
    const healthyRes = await engine.enqueue({
      endpointId: "ep-healthy",
      eventId: "healthy_1",
      type: "ok",
      payload: {},
    });

    // Enqueue extra events while ep-flaky is OPEN
    for (let i = 0; i < 2; i++) {
      const r = await engine.enqueue({
        endpointId: "ep-flaky",
        eventId: `queued_while_open_${i}`,
        type: "cb.test",
        payload: { i },
      });
      ids.push(r.deliveryId);
    }

    const reqCountWhenOpen = server.requests.length;
    // Wait 150ms (well within 260ms cooldown): ZERO new requests to ep-flaky!
    await delay(150);
    assert.equal(
      server.requests.length,
      reqCountWhenOpen,
      "must not send any requests while circuit is OPEN",
    );
    assert.equal(engine.getCircuitState("ep-flaky"), "OPEN");
    assert.equal(engine.getDelivery(healthyRes.deliveryId)?.status, "DELIVERED");
    // Queued tasks must NOT be dead-lettered while circuit is OPEN
    assert.equal(engine.listDeadLetters("ep-flaky").length, 0);

    // Prepare failing HALF_OPEN probe
    mode = "probe_fail_slow";
    probeObservedConcurrency = 0;

    // Wait for cooldown to expire and probe to run + fail -> back to OPEN
    const probeStartDeadline = Date.now() + 1000;
    while (server.requests.length === reqCountWhenOpen && Date.now() < probeStartDeadline) {
      await delay(5);
    }
    assert.equal(server.requests.length, reqCountWhenOpen + 1, "only 1 probe should be dispatched");
    assert.equal(engine.getCircuitState("ep-flaky"), "HALF_OPEN");

    // Wait for failing probe to finish -> must return to OPEN
    const reopenDeadline = Date.now() + 1000;
    while (engine.getCircuitState("ep-flaky") !== "OPEN" && Date.now() < reopenDeadline) {
      await delay(5);
    }
    assert.equal(engine.getCircuitState("ep-flaky"), "OPEN");
    assert.equal(probeObservedConcurrency, 1, "HALF_OPEN must strictly allow only 1 in-flight probe");

    const reqCountAfterFailedProbe = server.requests.length;
    await delay(140);
    assert.equal(
      server.requests.length,
      reqCountAfterFailedProbe,
      "must hold requests during second OPEN cooldown",
    );

    // Now let next HALF_OPEN probe succeed!
    mode = "probe_ok_slow";
    probeObservedConcurrency = 0;

    await engine.waitForIdle(5000);

    assert.equal(engine.getCircuitState("ep-flaky"), "CLOSED");
    assert.equal(probeObservedConcurrency, 1, "recovery probe must also be single-flight");
    for (const id of ids) {
      assert.equal(engine.getDelivery(id)?.status, "DELIVERED");
    }
  } finally {
    await engine.shutdown(2000);
    await server.close();
    await healthyServer.close();
  }
});

test("circuit breaker: non-retryable 4xx does not trip breaker, and 2xx resets failure streak", async () => {
  const responses = [500, 500, 200, 500, 500, 400, 400, 400, 404];
  const server = await createMockServer((_req, res) => {
    const code = responses.shift() ?? 200;
    res.writeHead(code);
    res.end("resp");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-cb-4xx",
    url: server.url,
    secrets: ["sec"],
    maxInFlight: 1,
    maxAttempts: 1,
    failureThreshold: 3,
    circuitCooldownMs: 300,
  });

  await engine.start();
  try {
    for (let i = 0; i < 9; i++) {
      await engine.enqueue({
        endpointId: "ep-cb-4xx",
        eventId: `seq_${i}`,
        type: "t",
        payload: { i },
      });
    }
    await engine.waitForIdle(3000);
    // 500, 500 -> streak 2 -> 200 resets to 0 -> 500, 500 -> streak 2 -> 400/404 do not increment -> still CLOSED!
    assert.equal(engine.getCircuitState("ep-cb-4xx"), "CLOSED");
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});

// ============================================================================
// 5. DLQ Replay, Atomic Persistence, Restart Recovery & Graceful Shutdown
// ============================================================================

test("dlq: listDeadLetters filtering and replayDeadLetter lifecycle", async () => {
  let rejectEp1 = true;
  const s1 = await createMockServer((_req, res) => {
    if (rejectEp1) {
      res.writeHead(400);
      res.end("bad request");
      return;
    }
    res.writeHead(200);
    res.end("fixed");
  });
  const s2 = await createMockServer((_req, res) => {
    res.writeHead(500);
    res.end("err");
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep-1", url: s1.url, secrets: ["s1"], maxAttempts: 2, baseRetryDelayMs: 15 });
  engine.registerEndpoint({ id: "ep-2", url: s2.url, secrets: ["s2"], maxAttempts: 2, baseRetryDelayMs: 15 });

  await engine.start();
  try {
    const r1 = await engine.enqueue({ endpointId: "ep-1", eventId: "e1", type: "a", payload: {} });
    const r2 = await engine.enqueue({ endpointId: "ep-2", eventId: "e2", type: "b", payload: {} });
    await engine.waitForIdle(3000);

    assert.equal(engine.listDeadLetters().length, 2);
    assert.equal(engine.listDeadLetters("ep-1").length, 1);
    assert.equal(engine.listDeadLetters("ep-2").length, 1);
    assert.equal(engine.listDeadLetters("ep-1")[0].deliveryId, r1.deliveryId);

    // Invalid replay calls must throw
    await assert.rejects(() => engine.replayDeadLetter("dlv_nonexistent"));

    // Fix ep-1 and replay r1
    rejectEp1 = false;
    const replayed = await engine.replayDeadLetter(r1.deliveryId);
    assert.equal(replayed.status, "PENDING");
    assert.equal(replayed.attempts, 0);
    assert.equal(replayed.lastError, undefined);

    await engine.waitForIdle(3000);
    const after = engine.getDelivery(r1.deliveryId)!;
    assert.equal(after.status, "DELIVERED");
    assert.equal(after.attempts, 1);
    assert.equal(engine.listDeadLetters("ep-1").length, 0);
    assert.equal(engine.listDeadLetters().length, 1);
    assert.equal(engine.listDeadLetters()[0].deliveryId, r2.deliveryId);

    // Replaying an already DELIVERED record must throw
    await assert.rejects(() => engine.replayDeadLetter(r1.deliveryId));
  } finally {
    await engine.shutdown(2000);
    await s1.close();
    await s2.close();
  }
});

test("persistence & graceful shutdown: atomic stateFile, timeout abort -> PENDING, reload & dedup across restart", async () => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "webhook-engine-test-"));
  const stateFile = path.join(tmpDir, "nested", "engine-state.json");

  let serverMode: "ok" | "bad" | "hang" = "ok";
  const server = await createMockServer(async (req, res, rawReq) => {
    const evId = String(req.headers["x-webhook-event-id"] ?? "");
    if (evId === "evt_dlq" && serverMode === "bad") {
      res.writeHead(422);
      res.end("unprocessable");
      return;
    }
    if (evId === "evt_inflight" && serverMode === "hang") {
      const timer = setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("late");
        }
      }, 5000);
      rawReq.once("close", () => clearTimeout(timer));
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  try {
    // --- Engine 1 ---
    const engine1 = new WebhookEngine({ stateFile });
    engine1.registerEndpoint({
      id: "ep-persist",
      url: server.url,
      secrets: ["sec_p"],
      timeoutMs: 4000,
    });
    await engine1.start();

    const rDone = await engine1.enqueue({
      endpointId: "ep-persist",
      eventId: "evt_done",
      type: "done",
      payload: { v: 1 },
    });
    await engine1.waitForIdle(3000);
    assert.equal(engine1.getDelivery(rDone.deliveryId)?.status, "DELIVERED");

    serverMode = "bad";
    const rDlq = await engine1.enqueue({
      endpointId: "ep-persist",
      eventId: "evt_dlq",
      type: "bad",
      payload: { v: 2 },
    });
    await engine1.waitForIdle(3000);
    assert.equal(engine1.getDelivery(rDlq.deliveryId)?.status, "DEAD_LETTER");

    // Enqueue hanging request and force shutdown timeout (120ms)
    serverMode = "hang";
    const rHang = await engine1.enqueue({
      endpointId: "ep-persist",
      eventId: "evt_inflight",
      type: "slow",
      payload: { v: 3 },
    });

    // Wait briefly so evt_inflight reaches the server and is IN_FLIGHT
    const arrivedDeadline = Date.now() + 2000;
    while (
      !server.requests.some((r) => r.headers["x-webhook-event-id"] === "evt_inflight") &&
      Date.now() < arrivedDeadline
    ) {
      await delay(5);
    }

    const shutdownStart = Date.now();
    await engine1.shutdown(120);
    const shutdownElapsed = Date.now() - shutdownStart;
    assert.ok(shutdownElapsed < 1000, `shutdown(120) took too long: ${shutdownElapsed}ms`);
    // Idempotent second shutdown call
    await engine1.shutdown(120);

    // Aborted in-flight task must have been reverted to PENDING on disk
    assert.equal(engine1.getDelivery(rHang.deliveryId)?.status, "PENDING");

    // Verify atomic persistence left valid JSON and zero leftover .tmp files
    const dirEntries = await fs.readdir(path.dirname(stateFile));
    assert.deepEqual(dirEntries, ["engine-state.json"]);
    const rawDisk = JSON.parse(await fs.readFile(stateFile, "utf8")) as {
      deliveries: DeliveryRecord[];
    };
    const persistedHang = rawDisk.deliveries.find((d) => d.deliveryId === rHang.deliveryId);
    assert.equal(persistedHang?.status, "PENDING");

    // --- Engine 2 (Restart Recovery) ---
    serverMode = "ok";
    const deliveredBeforeRestart = server.requests.filter(
      (r) => r.headers["x-webhook-event-id"] === "evt_done",
    ).length;
    assert.equal(deliveredBeforeRestart, 1);

    const engine2 = new WebhookEngine({ stateFile });
    // Intentionally start BEFORE registerEndpoint to verify late registration resumes pending tasks
    await engine2.start();
    engine2.registerEndpoint({
      id: "ep-persist",
      url: server.url,
      secrets: ["sec_p"],
    });

    await engine2.waitForIdle(3000);

    // Pending task resumed and delivered!
    assert.equal(engine2.getDelivery(rHang.deliveryId)?.status, "DELIVERED");
    // Already DELIVERED task was NOT re-delivered!
    const deliveredAfterRestart = server.requests.filter(
      (r) => r.headers["x-webhook-event-id"] === "evt_done",
    ).length;
    assert.equal(deliveredAfterRestart, 1);

    // Dedup index survived restart
    const dupRes = await engine2.enqueue({
      endpointId: "ep-persist",
      eventId: "evt_done",
      type: "done",
      payload: { v: 1 },
    });
    assert.equal(dupRes.deduplicated, true);
    assert.equal(dupRes.deliveryId, rDone.deliveryId);

    // DLQ survived restart and can be replayed
    assert.equal(engine2.listDeadLetters().length, 1);
    assert.equal(engine2.listDeadLetters()[0].deliveryId, rDlq.deliveryId);
    await engine2.replayDeadLetter(rDlq.deliveryId);
    await engine2.waitForIdle(3000);
    assert.equal(engine2.getDelivery(rDlq.deliveryId)?.status, "DELIVERED");

    await engine2.shutdown(2000);
  } finally {
    await server.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  }
});

test("persistence: recovers crashed IN_FLIGHT records on startup and drains gracefully within shutdown timeout", async () => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "webhook-crash-test-"));
  const stateFile = path.join(tmpDir, "crash-state.json");

  const server = await createMockServer(async (_req, res) => {
    await delay(100);
    res.writeHead(200);
    res.end("ok");
  });

  try {
    // Simulate a hard crash that left a record in IN_FLIGHT state on disk
    const crashedRecord: DeliveryRecord = {
      deliveryId: "dlv_crashed_1",
      endpointId: "ep-crash",
      eventId: "evt_crashed_1",
      type: "payment.captured",
      payloadJson: JSON.stringify({
        eventId: "evt_crashed_1",
        type: "payment.captured",
        payload: { amt: 100 },
      }),
      status: "IN_FLIGHT",
      attempts: 1,
      maxAttempts: 4,
      nextAttemptAt: Date.now() - 1000,
      createdAt: Date.now() - 2000,
      updatedAt: Date.now() - 1000,
    };
    await fs.writeFile(
      stateFile,
      JSON.stringify({
        version: 1,
        deliveries: [crashedRecord],
        dedupIndex: { [JSON.stringify(["ep-crash", "evt_crashed_1"])]: "dlv_crashed_1" },
      }),
      "utf8",
    );

    const engine = new WebhookEngine({ stateFile });
    engine.registerEndpoint({
      id: "ep-crash",
      url: server.url,
      secrets: ["sec_c"],
    });
    await engine.start();

    // Also enqueue one more event and immediately call graceful shutdown(2000) to verify draining!
    const rDrain = await engine.enqueue({
      endpointId: "ep-crash",
      eventId: "evt_drain_1",
      type: "drain.test",
      payload: {},
    });

    // Wait briefly so both requests are in-flight, then graceful shutdown with generous timeout
    await delay(25);
    await engine.shutdown(2000);

    // Both in-flight requests should have drained to DELIVERED
    assert.equal(engine.getDelivery("dlv_crashed_1")?.status, "DELIVERED");
    assert.equal(engine.getDelivery(rDrain.deliveryId)?.status, "DELIVERED");
    assert.equal(server.requests.length, 2);
  } finally {
    await server.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  }
});

test("edge cases: network error (ECONNREFUSED), invalid Retry-After fallback, tight round-robin fairness, and replay during OPEN circuit", async () => {
  // 1) Allocate an unused local port and close it immediately to force ECONNREFUSED
  const tempServer = http.createServer();
  await new Promise<void>((resolve) => tempServer.listen(0, "127.0.0.1", () => resolve()));
  const addr = tempServer.address();
  const closedPort = typeof addr === "object" && addr ? addr.port : 1;
  await new Promise<void>((resolve) => tempServer.close(() => resolve()));

  // 2) Server returning 503 with invalid Retry-After on first attempt, then 200
  let invalidRaAttempts = 0;
  const invalidRaServer = await createMockServer((_req, res) => {
    invalidRaAttempts += 1;
    if (invalidRaAttempts === 1) {
      res.writeHead(503, { "Retry-After": "not-a-valid-value" });
      res.end("retry");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  // 3) Tight global concurrency round-robin fairness (globalMaxConcurrency = 2)
  const slowServer = await createMockServer(async (_req, res) => {
    await delay(180);
    res.writeHead(200);
    res.end("slow");
  });
  const fastServer = await createMockServer(async (_req, res) => {
    await delay(5);
    res.writeHead(200);
    res.end("fast");
  });

  // 4) Replay DLQ while circuit is OPEN -> waits for cooldown -> probes HALF_OPEN -> succeeds & closes
  let cbMode: "bad" | "down" | "ok" = "bad";
  const cbReplayServer = await createMockServer((_req, res) => {
    if (cbMode === "bad") {
      res.writeHead(400);
      res.end("bad");
      return;
    }
    if (cbMode === "down") {
      res.writeHead(500);
      res.end("down");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 10, pollIntervalMs: 10 });
  engine.registerEndpoint({
    id: "ep-conn-refused",
    url: `http://127.0.0.1:${closedPort}/webhook`,
    secrets: ["s"],
    maxAttempts: 2,
    baseRetryDelayMs: 20,
    failureThreshold: 2,
    circuitCooldownMs: 300,
  });
  engine.registerEndpoint({
    id: "ep-invalid-ra",
    url: invalidRaServer.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 30,
  });
  engine.registerEndpoint({
    id: "ep-cb-replay",
    url: cbReplayServer.url,
    secrets: ["s"],
    maxAttempts: 1,
    failureThreshold: 2,
    circuitCooldownMs: 220,
  });

  const tightEngine = new WebhookEngine({ globalMaxConcurrency: 2, pollIntervalMs: 10 });
  tightEngine.registerEndpoint({
    id: "ep-tight-slow",
    url: slowServer.url,
    secrets: ["s"],
    maxInFlight: 2,
  });
  tightEngine.registerEndpoint({
    id: "ep-tight-fast",
    url: fastServer.url,
    secrets: ["s"],
    maxInFlight: 2,
  });

  await engine.start();
  await tightEngine.start();
  try {
    // Network error retries to DLQ and trips circuit breaker
    const rNet = await engine.enqueue({
      endpointId: "ep-conn-refused",
      eventId: "evt_net_err",
      type: "net",
      payload: {},
    });

    // Invalid Retry-After falls back to exponential backoff and succeeds
    const rInvRa = await engine.enqueue({
      endpointId: "ep-invalid-ra",
      eventId: "evt_inv_ra",
      type: "ra",
      payload: {},
    });

    // Create a DLQ record via 400, then trip circuit to OPEN via two 500s
    const rDlq = await engine.enqueue({
      endpointId: "ep-cb-replay",
      eventId: "evt_dlq_for_replay",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(3000);

    const netRec = engine.getDelivery(rNet.deliveryId)!;
    assert.equal(netRec.status, "DEAD_LETTER");
    assert.equal(netRec.attempts, 2);
    assert.equal(netRec.lastStatusCode, undefined);
    assert.ok(netRec.lastError && netRec.lastError.length > 0);
    assert.equal(engine.getCircuitState("ep-conn-refused"), "OPEN");

    assert.equal(engine.getDelivery(rInvRa.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(rInvRa.deliveryId)?.attempts, 2);

    assert.equal(engine.getDelivery(rDlq.deliveryId)?.status, "DEAD_LETTER");

    // Trip ep-cb-replay circuit to OPEN
    cbMode = "down";
    await engine.enqueue({ endpointId: "ep-cb-replay", eventId: "trip_a", type: "t", payload: {} });
    await engine.enqueue({ endpointId: "ep-cb-replay", eventId: "trip_b", type: "t", payload: {} });
    await engine.waitForIdle(3000);
    assert.equal(engine.getCircuitState("ep-cb-replay"), "OPEN");

    // Fix server and replay DLQ while circuit is OPEN -> waits for cooldown, probes, succeeds, closes!
    cbMode = "ok";
    const reqsBeforeReplay = cbReplayServer.requests.length;
    await engine.replayDeadLetter(rDlq.deliveryId);
    await delay(80);
    // Still inside 220ms cooldown: no request sent yet
    assert.equal(cbReplayServer.requests.length, reqsBeforeReplay);
    await engine.waitForIdle(3000);
    assert.equal(engine.getDelivery(rDlq.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getCircuitState("ep-cb-replay"), "CLOSED");

    // Tight global concurrency round-robin fairness check
    const slowIds: string[] = [];
    for (let i = 0; i < 6; i++) {
      const r = await tightEngine.enqueue({
        endpointId: "ep-tight-slow",
        eventId: `ts_${i}`,
        type: "s",
        payload: {},
      });
      slowIds.push(r.deliveryId);
    }
    const fastIds: string[] = [];
    for (let i = 0; i < 6; i++) {
      const r = await tightEngine.enqueue({
        endpointId: "ep-tight-fast",
        eventId: `tf_${i}`,
        type: "f",
        payload: {},
      });
      fastIds.push(r.deliveryId);
    }

    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      if (fastIds.every((id) => tightEngine.getDelivery(id)?.status === "DELIVERED")) {
        break;
      }
      await delay(10);
    }
    assert.ok(
      fastIds.every((id) => tightEngine.getDelivery(id)?.status === "DELIVERED"),
      "fast endpoint must complete via round-robin fairness",
    );
    const slowDoneCount = slowIds.filter(
      (id) => tightEngine.getDelivery(id)?.status === "DELIVERED",
    ).length;
    assert.ok(
      slowDoneCount < slowIds.length,
      `fast endpoint should finish before all 6 slow tasks drain (slowDone=${slowDoneCount})`,
    );
    await tightEngine.waitForIdle(5000);
  } finally {
    await engine.shutdown(2000);
    await tightEngine.shutdown(2000);
    await invalidRaServer.close();
    await slowServer.close();
    await fastServer.close();
    await cbReplayServer.close();
  }
});

test("virtual clock: custom options.now drives circuit cooldown transition cleanly", async () => {
  let fail = true;
  const server = await createMockServer((_req, res) => {
    if (fail) {
      res.writeHead(500);
      res.end("err");
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  let fakeNow = 1_700_000_000_000;
  const engine = new WebhookEngine({
    now: () => fakeNow,
    pollIntervalMs: 10,
  });
  engine.registerEndpoint({
    id: "ep-clock",
    url: server.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 50,
    failureThreshold: 1,
    circuitCooldownMs: 300,
  });

  await engine.start();
  try {
    const r = await engine.enqueue({
      endpointId: "ep-clock",
      eventId: "evt_clock_1",
      type: "clock",
      payload: {},
    });

    // Wait for attempt 1 to fail and open circuit
    const openDeadline = Date.now() + 2000;
    while (engine.getCircuitState("ep-clock") !== "OPEN" && Date.now() < openDeadline) {
      await delay(5);
    }
    assert.equal(engine.getCircuitState("ep-clock"), "OPEN");

    // Advance clock to 299ms -> still OPEN
    fakeNow += 299;
    assert.equal(engine.getCircuitState("ep-clock"), "OPEN");
    await delay(30);
    assert.equal(server.requests.length, 1);

    // Advance clock by 1ms (total 300ms) -> HALF_OPEN -> probe executes and succeeds!
    fail = false;
    fakeNow += 1;
    assert.equal(engine.getCircuitState("ep-clock"), "HALF_OPEN");

    await engine.waitForIdle(2000);
    assert.equal(engine.getCircuitState("ep-clock"), "CLOSED");
    assert.equal(engine.getDelivery(r.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(r.deliveryId)?.attempts, 2);
  } finally {
    await engine.shutdown(2000);
    await server.close();
  }
});
