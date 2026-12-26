import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

function createServer(
  handler: (
    req: http.IncomingMessage,
    body: string,
    res: http.ServerResponse,
  ) => void,
) {
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => {
      body += c;
    });
    req.on("end", () => handler(req, body, res));
  });
  return new Promise<{ url: string; close: () => Promise<void> }>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}/hook`,
        close: () => new Promise<void>((res) => server.close(() => res())),
      });
    });
  });
}

test("signer: secret rotation, replay window, malformed headers", () => {
  const payload = JSON.stringify({ hello: "world" });
  const nowMs = 1_700_000_000_000;
  const tsSec = Math.floor(nowMs / 1000);
  const hdr = signPayload(payload, tsSec, ["old_secret", "new_secret"]);

  assert.match(hdr, /^t=\d+,v1=[0-9a-f]{64},v1=[0-9a-f]{64}$/);
  assert.equal(verifySignature(payload, hdr, ["old_secret"], nowMs, 300), true);
  assert.equal(verifySignature(payload, hdr, ["new_secret"], nowMs, 300), true);
  assert.equal(verifySignature(payload, hdr, ["wrong_secret"], nowMs, 300), false);
  // Outside tolerance window
  assert.equal(verifySignature(payload, hdr, ["new_secret"], nowMs + 301_000, 300), false);
  assert.equal(verifySignature(payload, hdr, ["new_secret"], nowMs - 301_000, 300), false);
  // Malformed
  assert.equal(verifySignature(payload, "invalid", ["new_secret"], nowMs, 300), false);
  assert.equal(verifySignature(payload, `t=${tsSec}`, ["new_secret"], nowMs, 300), false);
  assert.throws(() => signPayload(payload, tsSec, []));
});

test("dedup, per-endpoint & global concurrency, and no head-of-line blocking", async () => {
  let slowInFlight = 0;
  let slowMaxSeen = 0;
  let fastInFlight = 0;
  let globalInFlight = 0;
  let globalMaxSeen = 0;
  let fastDoneAt = 0;
  let slowCount = 0;

  const slowSrv = await createServer((_req, _body, res) => {
    slowInFlight++;
    globalInFlight++;
    slowMaxSeen = Math.max(slowMaxSeen, slowInFlight);
    globalMaxSeen = Math.max(globalMaxSeen, globalInFlight);
    setTimeout(() => {
      slowInFlight--;
      globalInFlight--;
      slowCount++;
      res.writeHead(200);
      res.end("ok");
    }, 180);
  });
  const fastSrv = await createServer((_req, _body, res) => {
    fastInFlight++;
    globalInFlight++;
    globalMaxSeen = Math.max(globalMaxSeen, globalInFlight);
    setTimeout(() => {
      fastInFlight--;
      globalInFlight--;
      fastDoneAt = Date.now();
      res.writeHead(200);
      res.end("ok");
    }, 10);
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({ id: "slow", url: slowSrv.url, secrets: ["s1"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "fast", url: fastSrv.url, secrets: ["s2"], maxInFlight: 2 });
  await engine.start();

  try {
    const start = Date.now();
    // Dedup check
    const first = await engine.enqueue({ endpointId: "slow", eventId: "e0", type: "t", payload: {} });
    const dup = await engine.enqueue({ endpointId: "slow", eventId: "e0", type: "t", payload: {} });
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.deliveryId, first.deliveryId);

    for (let i = 1; i < 6; i++) {
      await engine.enqueue({ endpointId: "slow", eventId: `e${i}`, type: "t", payload: {} });
    }
    const fast = await engine.enqueue({ endpointId: "fast", eventId: "f1", type: "t", payload: {} });

    await engine.waitForIdle(5000);
    assert.equal(engine.getDelivery(fast.deliveryId)?.status, "DELIVERED");
    assert.ok(fastDoneAt - start < 250, `fast endpoint blocked by slow: ${fastDoneAt - start}ms`);
    assert.ok(slowMaxSeen <= 2, `slow maxInFlight exceeded: ${slowMaxSeen}`);
    assert.ok(globalMaxSeen <= 4, `global max concurrency exceeded: ${globalMaxSeen}`);
    assert.equal(slowCount, 6);
  } finally {
    await engine.shutdown(2000);
    await slowSrv.close();
    await fastSrv.close();
  }
});

test("status classification, retry-after, timeout abort, circuit breaker, DLQ replay", async () => {
  let calls400 = 0;
  let calls500 = 0;
  let calls429 = 0;
  let abortedObserved = false;
  let probeOk = false;

  const srv = await createServer((req, body, res) => {
    const parsed = JSON.parse(body);
    if (parsed.type === "bad") {
      calls400++;
      res.writeHead(400);
      res.end("bad");
    } else if (parsed.type === "timeout") {
      req.on("close", () => {
        if (!res.writableEnded) {
          abortedObserved = true;
        }
      });
      setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("late");
        }
      }, 500);
    } else if (parsed.type === "flaky429") {
      calls429++;
      if (calls429 === 1) {
        res.writeHead(429, { "Retry-After": "0" });
        res.end("rate limited");
      } else {
        res.writeHead(200);
        res.end("ok");
      }
    } else if (parsed.type === "cb") {
      calls500++;
      if (probeOk) {
        res.writeHead(200);
        res.end("recovered");
      } else {
        res.writeHead(503);
        res.end("down");
      }
    } else {
      res.writeHead(200);
      res.end("ok");
    }
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep-bad",
    url: srv.url,
    secrets: ["s"],
    maxAttempts: 4,
  });
  engine.registerEndpoint({
    id: "ep-to",
    url: srv.url,
    secrets: ["s"],
    timeoutMs: 80,
    maxAttempts: 1,
  });
  engine.registerEndpoint({
    id: "ep-429",
    url: srv.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 500,
  });
  engine.registerEndpoint({
    id: "ep-cb",
    url: srv.url,
    secrets: ["s"],
    maxAttempts: 4,
    baseRetryDelayMs: 30,
    failureThreshold: 2,
    circuitCooldownMs: 180,
  });
  await engine.start();

  try {
    // 400 -> immediate DLQ, 1 attempt
    const bad = await engine.enqueue({ endpointId: "ep-bad", eventId: "bad1", type: "bad", payload: {} });
    const to = await engine.enqueue({ endpointId: "ep-to", eventId: "to1", type: "timeout", payload: {} });
    const r429 = await engine.enqueue({ endpointId: "ep-429", eventId: "r1", type: "flaky429", payload: {} });
    await engine.waitForIdle(3000);

    assert.equal(calls400, 1);
    assert.equal(engine.getDelivery(bad.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.getDelivery(to.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(abortedObserved, true, "expected timed-out request to be aborted");
    assert.equal(engine.getDelivery(r429.deliveryId)?.status, "DELIVERED");
    assert.equal(calls429, 2);

    // Circuit breaker test
    const cbEv = await engine.enqueue({ endpointId: "ep-cb", eventId: "cb1", type: "cb", payload: {} });
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(engine.getCircuitState("ep-cb"), "OPEN");
    assert.equal(calls500, 2);
    // Allow probe to succeed after cooldown
    probeOk = true;
    await engine.waitForIdle(2000);
    assert.equal(engine.getDelivery(cbEv.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getCircuitState("ep-cb"), "CLOSED");

    // DLQ replay
    assert.equal(engine.listDeadLetters("ep-bad").length, 1);
    await engine.replayDeadLetter(bad.deliveryId);
    await engine.waitForIdle(2000);
    assert.equal(calls400, 2);
  } finally {
    await engine.shutdown(2000);
    await srv.close();
  }
});

test("persistence and restart recovery", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "wh-state-"));
  const stateFile = path.join(tmpDir, "state.json");
  const seen = new Map<string, number>();

  const srv = await createServer((_req, body, res) => {
    const parsed = JSON.parse(body);
    seen.set(parsed.eventId, (seen.get(parsed.eventId) ?? 0) + 1);
    if (parsed.eventId === "hang") {
      setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200);
          res.end("ok");
        }
      }, 400);
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });

  try {
    const e1 = new WebhookEngine({ stateFile });
    e1.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s"], maxInFlight: 1 });
    await e1.start();

    const d1 = await e1.enqueue({ endpointId: "ep", eventId: "done", type: "t", payload: {} });
    await e1.waitForIdle(2000);
    assert.equal(e1.getDelivery(d1.deliveryId)?.status, "DELIVERED");

    const d2 = await e1.enqueue({ endpointId: "ep", eventId: "hang", type: "t", payload: {} });
    await new Promise((r) => setTimeout(r, 30));
    await e1.shutdown(50);

    // Restart with new engine
    const e2 = new WebhookEngine({ stateFile });
    e2.registerEndpoint({ id: "ep", url: srv.url, secrets: ["s"], maxInFlight: 2 });
    await e2.start();
    const dup = await e2.enqueue({ endpointId: "ep", eventId: "done", type: "t", payload: {} });
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.deliveryId, d1.deliveryId);

    await e2.waitForIdle(3000);
    assert.equal(e2.getDelivery(d2.deliveryId)?.status, "DELIVERED");
    assert.equal(seen.get("done"), 1, "already delivered event must not re-deliver");
    await e2.shutdown(2000);
  } finally {
    await srv.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
