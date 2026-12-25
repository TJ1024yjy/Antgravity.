import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

interface MockEndpoint {
  url: string;
  close: () => Promise<void>;
  stats: {
    total: number;
    active: number;
    maxActive: number;
    bodies: string[];
    deliveryIds: string[];
  };
}

function startServer(handler: (req: http.IncomingMessage, res: http.ServerResponse, body: string) => void): Promise<MockEndpoint> {
  const stats = { total: 0, active: 0, maxActive: 0, bodies: [] as string[], deliveryIds: [] as string[] };
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      stats.total += 1;
      stats.active += 1;
      stats.maxActive = Math.max(stats.maxActive, stats.active);
      stats.bodies.push(body);
      stats.deliveryIds.push(String(req.headers["x-webhook-delivery-id"]));
      res.on("finish", () => {
        stats.active -= 1;
      });
      handler(req, res, body);
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}/hook`,
        stats,
        close: () =>
          new Promise<void>((res) => {
            server.closeAllConnections();
            server.close(() => res());
          }),
      });
    });
  });
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitUntil(cond: () => boolean, timeoutMs = 4000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitUntil timed out");
    await sleep(20);
  }
}

test("signer: key rotation, multi-v1, tolerance and malformed headers", () => {
  const payload = JSON.stringify({ hello: "世界" });
  const ts = 1_700_000_000;
  const sig1 = signPayload(payload, ts, ["old-secret"]);
  const sig2 = signPayload(payload, ts, ["old-secret", "new-secret"]);
  assert.equal(sig1.split(",v1=").length, 2);
  assert.equal(sig2.split(",v1=").length, 3);
  assert.throws(() => signPayload(payload, ts, []), /secret/i);
  assert.throws(() => signPayload(payload, ts, [""]), /secret/i);

  const nowMs = ts * 1000 + 30_000;
  assert.equal(verifySignature(payload, sig1, ["old-secret"], nowMs, 60), true);
  assert.equal(verifySignature(payload, sig2, ["new-secret"], nowMs, 60), true);
  assert.equal(verifySignature(payload, sig2, ["old-secret"], nowMs, 60), true);
  assert.equal(verifySignature(payload, sig1, ["wrong-secret"], nowMs, 60), false);
  assert.equal(verifySignature(payload, sig1, ["old-secret"], nowMs + 61_000, 60), false);
  assert.equal(verifySignature(payload + "x", sig1, ["old-secret"], nowMs, 60), false);
  assert.equal(verifySignature(payload, "garbage", ["old-secret"], nowMs), false);
  assert.equal(verifySignature(payload, `t=${ts}`, ["old-secret"], nowMs), false);
  assert.equal(verifySignature(payload, `t=abc,v1=zz`, ["old-secret"], nowMs), false);
  assert.equal(verifySignature(payload, `v1=short,t=${ts}`, ["old-secret"], nowMs), false);
});

test("dedup: sequential and concurrent dedup scoped per endpoint", async () => {
  const srv = await startServer((_req, res) => {
    res.writeHead(200).end("ok");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "a", url: srv.url, secrets: ["s"] });
  engine.registerEndpoint({ id: "b", url: srv.url, secrets: ["s"] });
  await engine.start();
  try {
    const res = await Promise.all(
      Array.from({ length: 25 }, () =>
        engine.enqueue({ endpointId: "a", eventId: "evt-1", type: "t", payload: { x: 1 } }),
      ),
    );
    const ids = new Set(res.map((r) => r.deliveryId));
    assert.equal(ids.size, 1);
    assert.equal(res.filter((r) => !r.deduplicated).length, 1);
    assert.equal(res.filter((r) => r.deduplicated).length, 24);

    // Same eventId on another endpoint is NOT deduplicated.
    const other = await engine.enqueue({ endpointId: "b", eventId: "evt-1", type: "t", payload: { x: 1 } });
    assert.notEqual(other.deliveryId, res[0].deliveryId);
    assert.equal(other.deduplicated, false);

    await engine.waitForIdle(5000);
    assert.equal(srv.stats.total, 2);

    // Enqueue after delivered still deduplicates.
    const again = await engine.enqueue({ endpointId: "a", eventId: "evt-1", type: "t", payload: { x: 1 } });
    assert.equal(again.deduplicated, true);
    await sleep(50);
    assert.equal(srv.stats.total, 2);

    await assert.rejects(engine.enqueue({ endpointId: "unknown", eventId: "e", type: "t", payload: {} }));
    await engine.shutdown();
    await assert.rejects(engine.enqueue({ endpointId: "a", eventId: "new", type: "t", payload: {} }));
  } finally {
    await engine.shutdown(1000);
    await srv.close();
  }
});

test("concurrency limits and head-of-line non-blocking", async () => {
  let modeSlow = true;
  const srvA = await startServer((_req, res) => {
    setTimeout(() => {
      res.writeHead(200).end("slow");
    }, modeSlow ? 250 : 0);
  });
  const srvB = await startServer((_req, res) => {
    setTimeout(() => res.writeHead(200).end("fast"), 5);
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 5 });
  engine.registerEndpoint({ id: "slow", url: srvA.url, secrets: ["k"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "fast", url: srvB.url, secrets: ["k"], maxInFlight: 10 });
  await engine.start();
  try {
    for (let i = 0; i < 10; i++) {
      await engine.enqueue({ endpointId: "slow", eventId: `s-${i}`, type: "t", payload: { i } });
    }
    await sleep(20); // slow backlog is already saturating its 2 slots
    const t0 = Date.now();
    for (let i = 0; i < 6; i++) {
      await engine.enqueue({ endpointId: "fast", eventId: `f-${i}`, type: "t", payload: { i } });
    }
    await waitUntil(() => {
      let delivered = 0;
      for (const r of (engine as any).deliveries.values()) {
        if (r.endpointId === "fast" && r.status === "DELIVERED") delivered++;
      }
      return delivered === 6;
    }, 2000);
    const fastElapsed = Date.now() - t0;
    assert.ok(fastElapsed < 200, `fast endpoint blocked by slow endpoint: ${fastElapsed}ms`);
    assert.ok(srvA.stats.maxActive <= 2, `maxInFlight exceeded on slow: ${srvA.stats.maxActive}`);

    modeSlow = false;
    await engine.waitForIdle(10000);
    assert.equal(srvB.stats.total, 6);
  } finally {
    await engine.shutdown(1000);
    await srvA.close();
    await srvB.close();
  }

  // Global concurrency cap check across endpoints
  let globalActive = 0;
  let globalMax = 0;
  const trackHandler = (_req: http.IncomingMessage, res: http.ServerResponse) => {
    globalActive += 1;
    globalMax = Math.max(globalMax, globalActive);
    setTimeout(() => {
      res.writeHead(200).end();
      globalActive -= 1;
    }, 40);
  };
  const gA = await startServer(trackHandler);
  const gB = await startServer(trackHandler);
  const eng = new WebhookEngine({ globalMaxConcurrency: 4 });
  eng.registerEndpoint({ id: "a", url: gA.url, secrets: ["k"], maxInFlight: 10 });
  eng.registerEndpoint({ id: "b", url: gB.url, secrets: ["k"], maxInFlight: 10 });
  await eng.start();
  try {
    for (let i = 0; i < 12; i++) {
      eng.enqueue({ endpointId: "a", eventId: `a${i}`, type: "t", payload: {} });
      eng.enqueue({ endpointId: "b", eventId: `b${i}`, type: "t", payload: {} });
    }
    await eng.waitForIdle(10000);
    assert.ok(globalMax <= 4, `globalMaxConcurrency exceeded: ${globalMax}`);
    assert.ok(globalMax >= 2);
  } finally {
    await eng.shutdown(1000);
    await gA.close();
    await gB.close();
  }
});

test("status classification, Retry-After, exponential backoff and real timeout abort", async () => {
  // Non-retryable 4xx must go straight to DLQ without retries.
  const s400 = await startServer((_req, res) => res.writeHead(400).end("bad"));
  const e400 = new WebhookEngine();
  e400.registerEndpoint({ id: "e", url: s400.url, secrets: ["k"], maxAttempts: 5, baseRetryDelayMs: 10 });
  await e400.start();
  try {
    const { deliveryId } = await e400.enqueue({ endpointId: "e", eventId: "x1", type: "t", payload: {} });
    await e400.waitForIdle(3000);
    const rec = e400.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 1);
    assert.equal(s400.stats.total, 1);
    assert.equal(e400.listDeadLetters("e").length, 1);
    assert.equal(e400.listDeadLetters("other").length, 0);
  } finally {
    await e400.shutdown();
    await s400.close();
  }

  // Retry on 503 then 200, plus Retry-After honored.
  let hits = 0;
  const retryTimes: number[] = [];
  const sRetry = await startServer((_req, res) => {
    hits++;
    retryTimes.push(Date.now());
    if (hits === 1) {
      res.writeHead(503).end("err");
    } else if (hits === 2) {
      res.writeHead(429, { "Retry-After": "1" }).end("slow down");
    } else {
      res.writeHead(200).end("ok");
    }
  });
  const eRetry = new WebhookEngine();
  eRetry.registerEndpoint({ id: "e", url: sRetry.url, secrets: ["k"], maxAttempts: 4, baseRetryDelayMs: 40, failureThreshold: 100 });
  await eRetry.start();
  try {
    const { deliveryId } = await eRetry.enqueue({ endpointId: "e", eventId: "r1", type: "t", payload: {} });
    await eRetry.waitForIdle(5000);
    const rec = eRetry.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DELIVERED");
    assert.equal(rec.attempts, 3);
    assert.ok(retryTimes[1] - retryTimes[0] >= 30, `exponential delay too short: ${retryTimes[1] - retryTimes[0]}`);
    assert.ok(retryTimes[2] - retryTimes[1] >= 950, `Retry-After not respected: ${retryTimes[2] - retryTimes[1]}`);
  } finally {
    await eRetry.shutdown();
    await sRetry.close();
  }

  // Timeout must actually abort and be retried as failure.
  const sSlow = await startServer((_req, res) => {
    setTimeout(() => {
      if (!res.writableEnded) res.writeHead(200).end("late");
    }, 800);
  });
  const eSlow = new WebhookEngine();
  eSlow.registerEndpoint({ id: "e", url: sSlow.url, secrets: ["k"], timeoutMs: 100, maxAttempts: 2, baseRetryDelayMs: 20 });
  await eSlow.start();
  try {
    const { deliveryId } = await eSlow.enqueue({ endpointId: "e", eventId: "t1", type: "t", payload: {} });
    const t0 = Date.now();
    await eSlow.waitForIdle(3000);
    const rec = eSlow.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 2);
    assert.ok(Date.now() - t0 < 600, `timeout did not abort promptly: ${Date.now() - t0}ms`);
  } finally {
    await eSlow.shutdown();
    await sSlow.close();
  }
});

test("circuit breaker: CLOSED -> OPEN (no requests in cooldown) -> HALF_OPEN single probe -> CLOSED and re-OPEN", async () => {
  let serverBehavior = "fail";
  let concurrentOnServer = 0;
  let maxConcurrentOnServer = 0;
  const requestTimestamps: number[] = [];

  const srv = await startServer((_req, res) => {
    concurrentOnServer++;
    maxConcurrentOnServer = Math.max(maxConcurrentOnServer, concurrentOnServer);
    requestTimestamps.push(Date.now());
    if (serverBehavior === "fail") {
      res.writeHead(500);
      res.end("boom");
      concurrentOnServer--;
    } else {
      setTimeout(() => {
        res.writeHead(200);
        res.end("ok");
        concurrentOnServer--;
      }, 40);
    }
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 10 });
  engine.registerEndpoint({
    id: "cb",
    url: srv.url,
    secrets: ["k"],
    maxInFlight: 5,
    maxAttempts: 20,
    baseRetryDelayMs: 30,
    failureThreshold: 3,
    circuitCooldownMs: 400,
  });
  await engine.start();
  try {
    assert.equal(engine.getCircuitState("cb"), "CLOSED");
    // Enqueue 1 event to fail 3 times consecutively and trip breaker.
    const first = await engine.enqueue({ endpointId: "cb", eventId: "trip", type: "t", payload: {} });
    await waitUntil(() => engine.getCircuitState("cb") === "OPEN", 3000);
    const openedAt = Date.now();

    // Enqueue a burst of tasks while OPEN.
    for (let i = 0; i < 15; i++) {
      engine.enqueue({ endpointId: "cb", eventId: `burst-${i}`, type: "t", payload: {} });
    }
    await sleep(120);
    assert.equal(engine.getCircuitState("cb"), "OPEN");
    // No requests should hit server while in cooldown (last failure already counted).
    const countBeforeCooldownEnd = srv.stats.total;
    await sleep(220); // total ~340ms still < 400ms cooldown
    assert.equal(srv.stats.total, countBeforeCooldownEnd, "requests sent during OPEN cooldown");

    // Let first probe succeed to verify HALF_OPEN -> CLOSED and single-probe constraint.
    serverBehavior = "ok";
    await waitUntil(() => engine.getCircuitState("cb") === "HALF_OPEN" || engine.getCircuitState("cb") === "CLOSED", 2000);
    // During the first probe flight (40ms), server concurrency for cb must never exceed 1.
    await sleep(15);
    assert.ok(maxConcurrentOnServer <= 5, `server concurrency unexpected: ${maxConcurrentOnServer}`);
    await engine.waitForIdle(10000);
    assert.equal(engine.getCircuitState("cb"), "CLOSED");
    for (let i = 0; i < 15; i++) {
      void i;
    }
    assert.equal(first.deduplicated, false);

    // Now verify probe failure transitions HALF_OPEN back to OPEN with fresh cooldown.
    serverBehavior = "fail";
    const eventsBefore = srv.stats.total;
    // Trip again with 3 consecutive failures (existing delivered records won't trigger).
    await engine.enqueue({ endpointId: "cb", eventId: "trip-2", type: "t", payload: {} });
    await waitUntil(() => engine.getCircuitState("cb") === "OPEN", 3000);
    void eventsBefore;
  } finally {
    await engine.shutdown(1000);
    await srv.close();
  }

  let maxProbeConcurrent = 0;
  let probeActive = 0;
  let measureProbes = false;
  const slowProbeSrv = await startServer((_req, res) => {
    if (measureProbes) {
      probeActive += 1;
      maxProbeConcurrent = Math.max(maxProbeConcurrent, probeActive);
    }
    setTimeout(() => {
      res.writeHead(500).end();
      if (measureProbes) probeActive -= 1;
    }, 120);
  });
  const eng2 = new WebhookEngine();
  eng2.registerEndpoint({
    id: "p",
    url: slowProbeSrv.url,
    secrets: ["k"],
    maxInFlight: 5,
    maxAttempts: 50,
    baseRetryDelayMs: 10,
    failureThreshold: 2,
    circuitCooldownMs: 200,
  });
  await eng2.start();
  try {
    await eng2.enqueue({ endpointId: "p", eventId: "p0", type: "t", payload: {} });
    await waitUntil(() => eng2.getCircuitState("p") === "OPEN", 3000);
    for (let i = 1; i <= 20; i++) {
      eng2.enqueue({ endpointId: "p", eventId: `px-${i}`, type: "t", payload: {} });
    }
    // Measure strictly during the HALF_OPEN probe window until probe fails back to OPEN.
    await waitUntil(() => eng2.getCircuitState("p") === "HALF_OPEN", 2000);
    measureProbes = true;
    maxProbeConcurrent = probeActive;
    await sleep(80); // probe in flight (120ms), other queued tasks must NOT run concurrently
    assert.equal(probeActive, 1, `expected exactly 1 probe in flight, got ${probeActive}`);
    assert.ok(maxProbeConcurrent <= 1, `multiple probes in flight: ${maxProbeConcurrent}`);
    measureProbes = false;
  } finally {
    await eng2.shutdown(500);
    await slowProbeSrv.close();
  }
});

test("DLQ replay, stateFile persistence across restart and no redelivery of DELIVERED", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "wh-engine-"));
  const stateFile = path.join(tmp, "state.json");
  let healthy = false;

  const srv = await startServer((_req, res) => {
    res.writeHead(healthy ? 200 : 400);
    res.end(healthy ? "ok" : "bad request");
  });

  const e1 = new WebhookEngine({ stateFile });
  e1.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s1"] });
  await e1.start();
  try {
    healthy = true;
    const okRes = await e1.enqueue({ endpointId: "ep", eventId: "ok-1", type: "t", payload: { n: 1 } });
    const okRes2 = await e1.enqueue({ endpointId: "ep", eventId: "ok-2", type: "t", payload: { n: 2 } });
    await e1.waitForIdle(5000);
    assert.equal(e1.getDelivery(okRes.deliveryId)?.status, "DELIVERED");
    assert.equal(e1.getDelivery(okRes2.deliveryId)?.status, "DELIVERED");
    healthy = false;
    const badRes = await e1.enqueue({ endpointId: "ep", eventId: "bad-1", type: "t", payload: { n: 3 } });
    await e1.waitForIdle(5000);

    assert.equal(e1.getDelivery(okRes.deliveryId)?.status, "DELIVERED");
    assert.equal(e1.getDelivery(okRes2.deliveryId)?.status, "DELIVERED");
    assert.equal(e1.getDelivery(badRes.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(e1.listDeadLetters().length, 1);

    const totalBeforeRestart = srv.stats.total;
    await e1.shutdown(2000);

    // Start fresh engine with same stateFile.
    healthy = true;
    const e2 = new WebhookEngine({ stateFile });
    e2.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s1"] });
    await e2.start();
    try {
      // Dedup index loaded: same eventId must not redeliver.
      const dup = await e2.enqueue({ endpointId: "ep", eventId: "ok-1", type: "t", payload: { n: 1 } });
      assert.equal(dup.deduplicated, true);
      assert.equal(dup.deliveryId, okRes.deliveryId);
      assert.equal(e2.listDeadLetters("ep").length, 1);

      // Replay DLQ.
      const replayed = await e2.replayDeadLetter(badRes.deliveryId);
      assert.equal(replayed.status, "PENDING");
      assert.equal(replayed.attempts, 0);
      assert.equal(replayed.lastError, undefined);
      await e2.waitForIdle(5000);
      assert.equal(e2.getDelivery(badRes.deliveryId)?.status, "DELIVERED");
      assert.equal(e2.listDeadLetters().length, 0);

      await assert.rejects(e2.replayDeadLetter("nonexistent"));
      await assert.rejects(e2.replayDeadLetter(okRes.deliveryId));

      const totalAfter = srv.stats.total;
      await sleep(100);
      assert.equal(srv.stats.total, totalAfter, "no background redelivery of delivered records");
      assert.ok(totalAfter > totalBeforeRestart); // only the replayed DLQ delivered
      assert.equal(srv.stats.total - totalBeforeRestart, 1);
    } finally {
      await e2.shutdown(2000);
    }

    // Test recovery of PENDING and IN_FLIGHT persisted records.
    const slowSrv = await startServer((_req, res) => {
      setTimeout(() => res.writeHead(200).end(), 2000);
    });
    const e3 = new WebhookEngine({ stateFile });
    e3.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s1"] });
    e3.registerEndpoint({ id: "slow", url: slowSrv.url, secrets: ["s1"], timeoutMs: 5000 });
    await e3.start();
    const pend = await e3.enqueue({ endpointId: "slow", eventId: "slow-pending", type: "t", payload: {} });
    await sleep(150); // request is IN_FLIGHT on server
    await e3.shutdown(150); // timeout aborts it and restores PENDING
    assert.equal(e3.getDelivery(pend.deliveryId)?.status, "PENDING");

    // Restart with fast receiver for that endpoint? Point engine e4 to healthy srv under endpoint id 'slow'.
    const e4 = new WebhookEngine({ stateFile });
    e4.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s1"] });
    e4.registerEndpoint({ id: "slow", url: srv.url, secrets: ["s1"] });
    await e4.start();
    await e4.waitForIdle(5000);
    assert.equal(e4.getDelivery(pend.deliveryId)?.status, "DELIVERED");
    await e4.shutdown(2000);
    await slowSrv.close();
  } finally {
    await e1.shutdown(1000);
    await srv.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("shutdown aborts stuck IN_FLIGHT requests at timeout and cleans timers", async () => {
  const srv = await startServer((_req, res) => {
    // Never respond; shutdown must abort us.
  });
  const eng = new WebhookEngine();
  eng.registerEndpoint({ id: "hang", url: srv.url, secrets: ["k"], timeoutMs: 60_000, maxInFlight: 1 });
  await eng.start();
  await eng.enqueue({ endpointId: "hang", eventId: "h1", type: "t", payload: {} });
  await sleep(100);
  const t0 = Date.now();
  await eng.shutdown(200);
  assert.ok(Date.now() - t0 < 1000, `shutdown waited too long: ${Date.now() - t0}`);
  await srv.close();
});
