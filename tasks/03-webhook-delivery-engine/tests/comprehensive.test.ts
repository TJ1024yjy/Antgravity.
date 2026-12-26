import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

test("HMAC signing, multi-secret rotation, and replay window validation", () => {
  const payload = JSON.stringify({ eventId: "e1", data: "hello" });
  const ts = 1_700_000_000;
  const header = signPayload(payload, ts, ["old_secret", "new_secret"]);
  assert.ok(header.startsWith(`t=${ts},v1=`));
  assert.equal(header.split(",v1=").length - 1, 2);

  // Valid with either old or new secret within tolerance
  assert.equal(verifySignature(payload, header, ["new_secret"], ts * 1000 + 299_000, 300), true);
  assert.equal(verifySignature(payload, header, ["old_secret"], ts * 1000 - 300_000, 300), true);

  // Outside tolerance -> false
  assert.equal(verifySignature(payload, header, ["new_secret"], ts * 1000 + 301_000, 300), false);
  // Wrong secret -> false
  assert.equal(verifySignature(payload, header, ["wrong_secret"], ts * 1000, 300), false);
  // Tampered payload -> false
  assert.equal(verifySignature(payload + "x", header, ["new_secret"], ts * 1000, 300), false);
  // Malformed headers -> false
  assert.equal(verifySignature(payload, "v1=abcd", ["new_secret"], ts * 1000, 300), false);
  assert.equal(verifySignature(payload, `t=${ts}`, ["new_secret"], ts * 1000, 300), false);
  assert.equal(verifySignature(payload, `t=abc,v1=1234`, ["new_secret"], ts * 1000, 300), false);
  // Empty secrets throws on sign
  assert.throws(() => signPayload(payload, ts, []));
});

test("deduplication, per-endpoint & global concurrency watermarks, and anti-HoL blocking", async () => {
  let slowInFlight = 0;
  let maxSlowInFlight = 0;
  let totalInFlight = 0;
  let maxTotalInFlight = 0;
  let fastCompletedAt = 0;
  let slowCompletedCount = 0;

  const server = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      totalInFlight++;
      maxTotalInFlight = Math.max(maxTotalInFlight, totalInFlight);
      if (req.url === "/slow") {
        slowInFlight++;
        maxSlowInFlight = Math.max(maxSlowInFlight, slowInFlight);
        setTimeout(() => {
          slowInFlight--;
          totalInFlight--;
          slowCompletedCount++;
          res.writeHead(200);
          res.end("ok");
        }, 160);
      } else {
        setTimeout(() => {
          totalInFlight--;
          fastCompletedAt = Date.now();
          res.writeHead(200);
          res.end("fast-ok");
        }, 10);
      }
    });
  });

  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as { port: number }).port;

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({
    id: "slow-ep",
    url: `http://127.0.0.1:${port}/slow`,
    secrets: ["s1"],
    maxInFlight: 2,
  });
  engine.registerEndpoint({
    id: "fast-ep",
    url: `http://127.0.0.1:${port}/fast`,
    secrets: ["s2"],
    maxInFlight: 2,
  });
  await engine.start();

  try {
    const startTs = Date.now();
    // Dedup check
    const first = await engine.enqueue({
      endpointId: "slow-ep",
      eventId: "dup-1",
      type: "t",
      payload: { n: 1 },
    });
    const second = await engine.enqueue({
      endpointId: "slow-ep",
      eventId: "dup-1",
      type: "t",
      payload: { n: 1 },
    });
    assert.equal(first.deduplicated, false);
    assert.equal(second.deduplicated, true);
    assert.equal(second.deliveryId, first.deliveryId);

    // Enqueue backlog on slow-ep
    for (let i = 0; i < 5; i++) {
      await engine.enqueue({
        endpointId: "slow-ep",
        eventId: `slow-${i}`,
        type: "t",
        payload: { i },
      });
    }

    // Enqueue fast-ep tasks while slow-ep is saturated
    const fastIds: string[] = [];
    for (let i = 0; i < 3; i++) {
      const r = await engine.enqueue({
        endpointId: "fast-ep",
        eventId: `fast-${i}`,
        type: "t",
        payload: { i },
      });
      fastIds.push(r.deliveryId);
    }

    // Wait briefly — fast-ep MUST finish well before slow-ep drains its 6 items (~480ms)
    await new Promise((r) => setTimeout(r, 120));
    for (const fid of fastIds) {
      assert.equal(engine.getDelivery(fid)?.status, "DELIVERED");
    }
    assert.ok(fastCompletedAt - startTs < 150, "fast endpoint should not experience HoL blocking");
    assert.ok(slowCompletedCount < 6);

    await engine.waitForIdle(5000);
    assert.ok(maxSlowInFlight <= 2, `maxSlowInFlight=${maxSlowInFlight} exceeded 2`);
    assert.ok(maxTotalInFlight <= 4, `maxTotalInFlight=${maxTotalInFlight} exceeded 4`);
  } finally {
    await engine.shutdown(2000);
    await new Promise<void>((r) => server.close(() => r()));
  }
});

test("status classification (4xx vs 408/429/5xx), Retry-After, and AbortController timeout", async () => {
  let attempts400 = 0;
  let attempts429 = 0;
  let attemptsTimeout = 0;
  let abortedOnServer = 0;

  const server = http.createServer((req, res) => {
    req.resume();
    if (req.url === "/400") {
      attempts400++;
      res.writeHead(400);
      res.end("bad request");
    } else if (req.url === "/429") {
      attempts429++;
      if (attempts429 === 1) {
        res.writeHead(429, { "Retry-After": "0" });
        res.end("rate limited");
      } else {
        res.writeHead(200);
        res.end("ok");
      }
    } else if (req.url === "/timeout") {
      attemptsTimeout++;
      req.on("close", () => {
        if (!res.writableEnded) {
          abortedOnServer++;
          res.destroy();
        }
      });
      if (attemptsTimeout >= 2) {
        res.writeHead(200);
        res.end("recovered");
      }
      // First attempt hangs beyond timeoutMs=60
    }
  });

  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as { port: number }).port;

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-400",
    url: `http://127.0.0.1:${port}/400`,
    secrets: ["s"],
    maxAttempts: 4,
  });
  engine.registerEndpoint({
    id: "ep-429",
    url: `http://127.0.0.1:${port}/429`,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 5000, // Retry-After: 0 must override huge backoff!
  });
  engine.registerEndpoint({
    id: "ep-timeout",
    url: `http://127.0.0.1:${port}/timeout`,
    secrets: ["s"],
    timeoutMs: 60,
    maxAttempts: 3,
    baseRetryDelayMs: 20,
  });

  try {
    const r400 = await engine.enqueue({ endpointId: "ep-400", eventId: "e1", type: "t", payload: {} });
    const r429 = await engine.enqueue({ endpointId: "ep-429", eventId: "e2", type: "t", payload: {} });
    const rTo = await engine.enqueue({ endpointId: "ep-timeout", eventId: "e3", type: "t", payload: {} });

    await engine.waitForIdle(3000);

    assert.equal(attempts400, 1, "non-retryable 400 must not retry");
    assert.equal(engine.getDelivery(r400.deliveryId)?.status, "DEAD_LETTER");

    assert.equal(attempts429, 2);
    assert.equal(engine.getDelivery(r429.deliveryId)?.status, "DELIVERED");

    assert.equal(attemptsTimeout, 2);
    assert.ok(abortedOnServer >= 1, "AbortController must genuinely abort timed-out HTTP request");
    assert.equal(engine.getDelivery(rTo.deliveryId)?.status, "DELIVERED");
  } finally {
    await engine.shutdown(2000);
    await new Promise<void>((r) => server.close(() => r()));
  }
});

test("circuit breaker CLOSED -> OPEN -> HALF_OPEN probe -> CLOSED and DLQ replay + stateFile persistence", async () => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "wh-test-"));
  const stateFile = path.join(tmpDir, "state.json");

  let failMode = true;
  let requestHits = 0;

  const server = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      requestHits++;
      if (failMode) {
        res.writeHead(503);
        res.end("down");
      } else {
        res.writeHead(200);
        res.end("up");
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as { port: number }).port;
  const url = `http://127.0.0.1:${port}/cb`;

  const engine1 = new WebhookEngine({ stateFile, pollIntervalMs: 15 });
  engine1.registerEndpoint({
    id: "cb-ep",
    url,
    secrets: ["sec"],
    maxInFlight: 1,
    failureThreshold: 2,
    circuitCooldownMs: 180,
    maxAttempts: 2,
    baseRetryDelayMs: 10,
  });
  await engine1.start();

  try {
    assert.equal(engine1.getCircuitState("cb-ep"), "CLOSED");
    const d1 = await engine1.enqueue({ endpointId: "cb-ep", eventId: "ev1", type: "t", payload: {} });

    // Wait for d1 to exhaust maxAttempts=2 and trip circuit to OPEN
    await engine1.waitForIdle(2000);
    assert.equal(engine1.getDelivery(d1.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine1.getCircuitState("cb-ep"), "OPEN");
    assert.equal(requestHits, 2);

    // Enqueue d2 while circuit is OPEN — it must wait without sending HTTP requests or burning attempts
    const d2 = await engine1.enqueue({ endpointId: "cb-ep", eventId: "ev2", type: "t", payload: {} });
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(requestHits, 2, "while OPEN, d2 must not send HTTP requests");
    assert.equal(engine1.getDelivery(d2.deliveryId)?.attempts, 0);

    // Recover upstream before cooldown expires so HALF_OPEN probe succeeds!
    failMode = false;
    await engine1.waitForIdle(3000);
    assert.equal(engine1.getCircuitState("cb-ep"), "CLOSED");
    assert.equal(engine1.getDelivery(d2.deliveryId)?.status, "DELIVERED");

    // DLQ list & replay of d1
    const dlq = engine1.listDeadLetters("cb-ep");
    assert.equal(dlq.length, 1);
    assert.equal(dlq[0].deliveryId, d1.deliveryId);

    // Enqueue d3 while shutting down mid-flight or test persistence across engine2 restart
    await engine1.shutdown(2000);

    // Restart engine2 from the exact same stateFile
    const engine2 = new WebhookEngine({ stateFile, pollIntervalMs: 15 });
    engine2.registerEndpoint({
      id: "cb-ep",
      url,
      secrets: ["sec"],
      maxAttempts: 3,
      baseRetryDelayMs: 10,
    });
    await engine2.start();
    try {
      // d2 already DELIVERED -> dedup hits and is NOT re-delivered
      const hitsBefore = requestHits;
      const dup2 = await engine2.enqueue({ endpointId: "cb-ep", eventId: "ev2", type: "t", payload: {} });
      assert.equal(dup2.deduplicated, true);
      assert.equal(dup2.deliveryId, d2.deliveryId);

      // d1 is still in DEAD_LETTER after restart -> replay it!
      assert.equal(engine2.listDeadLetters("cb-ep").length, 1);
      await engine2.replayDeadLetter(d1.deliveryId);
      await engine2.waitForIdle(3000);

      assert.equal(engine2.getDelivery(d1.deliveryId)?.status, "DELIVERED");
      assert.equal(engine2.listDeadLetters("cb-ep").length, 0);
      assert.equal(requestHits, hitsBefore + 1, "only replayed DLQ item should be sent");
    } finally {
      await engine2.shutdown(2000);
    }
  } finally {
    await engine1.shutdown(1000).catch(() => {});
    await new Promise<void>((r) => server.close(() => r()));
    await fs.rm(tmpDir, { recursive: true, force: true });
  }
});
