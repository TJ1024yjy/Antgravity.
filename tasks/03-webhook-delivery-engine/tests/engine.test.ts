import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import http from "node:http";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

interface ReceivedRequest {
  headers: http.IncomingHttpHeaders;
  body: string;
  at: number;
  responseStatus: number;
}

type Responder = (index: number, req: http.IncomingMessage, res: http.ServerResponse) => void;

async function startReceiver(responder: Responder = (_i, _req, res) => {
  res.writeHead(200, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ ok: true }));
}) {
  const received: ReceivedRequest[] = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      const index = received.length;
      received.push({
        headers: req.headers,
        body,
        at: Date.now(),
        responseStatus: 0,
      });
      responder(index, req, res);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;
  return {
    url: `http://127.0.0.1:${port}/hook`,
    received,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

function makeEvent(eventId: string, endpointId = "ep") {
  return {
    endpointId,
    eventId,
    type: "order.paid",
    payload: { orderId: eventId, amount: 100 },
  };
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("signer: multi-secret rotation, replay tolerance and tampering", () => {
  const payload = JSON.stringify({ hello: "world" });
  const nowMs = 1_700_000_000_000;
  const ts = Math.floor(nowMs / 1000);
  const header = signPayload(payload, ts, ["old-secret", "new-secret", ""]);
  assert.equal(header.split(",").length, 3);
  assert.equal(verifySignature(payload, header, ["old-secret"], nowMs), true);
  assert.equal(verifySignature(payload, header, ["new-secret"], nowMs), true);
  assert.equal(verifySignature(payload, header, ["other"], nowMs), false);
  assert.equal(verifySignature(payload + "x", header, ["new-secret"], nowMs), false);
  assert.equal(verifySignature(payload, header, ["new-secret"], nowMs + 301_000), false);
  assert.equal(verifySignature(payload, header, ["new-secret"], nowMs + 300_000, 300), true);
  assert.equal(verifySignature(payload, "garbage", ["new-secret"], nowMs), false);
  assert.equal(verifySignature(payload, "t=abc,v1=deadbeef", ["new-secret"], nowMs), false);
  assert.equal(verifySignature(payload, "t=1,v1=short", ["new-secret"], nowMs), false);
  assert.throws(() => signPayload(payload, ts, []));
});

test("delivery headers, signature and deduplication", async () => {
  const receiver = await startReceiver();
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["old", "new"] });
  await engine.start();
  try {
    const first = await engine.enqueue(makeEvent("evt-1"));
    const again = await engine.enqueue(makeEvent("evt-1"));
    assert.equal(first.deduplicated, false);
    assert.equal(again.deduplicated, true);
    assert.equal(again.deliveryId, first.deliveryId);
    await engine.waitForIdle(5000);

    assert.equal(receiver.received.length, 1);
    const r = receiver.received[0];
    assert.equal(r.headers["content-type"], "application/json");
    assert.equal(r.headers["x-webhook-delivery-id"], first.deliveryId);
    assert.equal(r.headers["x-webhook-event-id"], "evt-1");
    assert.match(String(r.headers["x-webhook-timestamp"]), /^\d+$/);
    assert.equal(
      verifySignature(r.body, String(r.headers["x-webhook-signature"]), ["new"]),
      true,
    );
    assert.equal(engine.getDelivery(first.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(first.deliveryId)?.attempts, 1);
    await assert.rejects(() => engine.enqueue(makeEvent("evt-x", "missing")));
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("per-endpoint and global concurrency caps with no head-of-line blocking", async () => {
  let active = 0;
  let peak = 0;
  const perEndpoint = new Map<string, number>();
  let peakPerEndpoint = 0;
  const receiver = await startReceiver((_i, req, res) => {
    const ep = String(req.headers["x-webhook-event-id"] ?? "").startsWith("slow") ? "slow" : "fast";
    const current = (perEndpoint.get(ep) ?? 0) + 1;
    perEndpoint.set(ep, current);
    peakPerEndpoint = Math.max(peakPerEndpoint, current);
    active += 1;
    peak = Math.max(peak, active);
    const delay = ep === "slow" ? 180 : 10;
    setTimeout(() => {
      active -= 1;
      perEndpoint.set(ep, (perEndpoint.get(ep) ?? 0) - 1);
      res.writeHead(200);
      res.end("ok");
    }, delay);
  });

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({ id: "slow", url: receiver.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "fast", url: receiver.url, secrets: ["s"], maxInFlight: 2 });
  await engine.start();
  try {
    for (let i = 0; i < 6; i++) {
      await engine.enqueue(makeEvent(`slow-${i}`, "slow"));
    }
    const fastStart = Date.now();
    const fast = await engine.enqueue(makeEvent("fast-0", "fast"));
    while (engine.getDelivery(fast.deliveryId)?.status !== "DELIVERED" && Date.now() - fastStart < 3000) {
      await sleep(5);
    }
    const fastElapsed = Date.now() - fastStart;
    await engine.waitForIdle(8000);

    assert.equal(engine.getDelivery(fast.deliveryId)?.status, "DELIVERED");
    assert.ok(fastElapsed < 150, `fast endpoint was head-of-line blocked (${fastElapsed}ms)`);
    assert.ok(peak <= 4, `global in-flight exceeded cap: ${peak}`);
    assert.ok(peakPerEndpoint <= 2, `endpoint in-flight exceeded cap: ${peakPerEndpoint}`);
    assert.equal(receiver.received.length, 7);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("status classification: 4xx dead-letter, retries, Retry-After and backoff", async () => {
  const receiver = await startReceiver((index, _req, res) => {
    if (index === 0) {
      res.writeHead(422);
      res.end("bad");
    } else if (index === 1) {
      res.writeHead(429, { "Retry-After": "1" });
      res.end("slow down");
    } else if (index === 2) {
      res.writeHead(503);
      res.end("unavailable");
    } else {
      res.writeHead(200);
      res.end("ok");
    }
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    maxAttempts: 5,
    baseRetryDelayMs: 30,
    failureThreshold: 10,
  });
  await engine.start();
  try {
    const bad = await engine.enqueue(makeEvent("bad-4xx"));
    const flaky = await engine.enqueue(makeEvent("flaky"));
    await engine.waitForIdle(8000);

    assert.equal(engine.getDelivery(bad.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.getDelivery(bad.deliveryId)?.attempts, 1);
    assert.equal(engine.getDelivery(flaky.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getDelivery(flaky.deliveryId)?.attempts, 3);
    assert.equal(receiver.received.length, 4);
    assert.equal(engine.listDeadLetters("ep").length, 1);
    assert.equal(engine.listDeadLetters().length, 1);
    // Retry-After: 1s between first and second attempt of flaky event.
    const flakyAttempts = receiver.received.filter(
      (r) => String(r.headers["x-webhook-event-id"]) === "flaky",
    );
    assert.ok(flakyAttempts[1].at - flakyAttempts[0].at >= 900);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("timeout aborts in-flight request and treats it as retryable", async () => {
  const receiver = await startReceiver((_i, _req, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("late");
    }, 400);
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    timeoutMs: 60,
    maxAttempts: 2,
    baseRetryDelayMs: 20,
    failureThreshold: 10,
  });
  await engine.start();
  const start = Date.now();
  try {
    const { deliveryId } = await engine.enqueue(makeEvent("timeout-1"));
    await engine.waitForIdle(3000);
    assert.equal(engine.getDelivery(deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.getDelivery(deliveryId)?.attempts, 2);
    assert.ok(Date.now() - start < 800, "timeout did not abort promptly");
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("circuit breaker OPEN/HALF_OPEN/CLOSED and DLQ replay", async () => {
  let mode: "fail" | "ok" | "probe-hold" = "fail";
  const receiver = await startReceiver((_i, _req, res) => {
    if (mode === "fail") {
      res.writeHead(500);
      res.end("fail");
    } else if (mode === "probe-hold") {
      setTimeout(() => {
        if (mode === "fail") {
          res.writeHead(500);
          res.end("fail");
        } else {
          res.writeHead(200);
          res.end("ok");
        }
      }, 120);
    } else {
      res.writeHead(200);
      res.end("ok");
    }
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    maxAttempts: 10,
    baseRetryDelayMs: 10,
    failureThreshold: 3,
    circuitCooldownMs: 250,
  });
  await engine.start();
  try {
    assert.equal(engine.getCircuitState("ep"), "CLOSED");
    const { deliveryId } = await engine.enqueue(makeEvent("cb-1"));
    await sleep(120);
    assert.equal(engine.getCircuitState("ep"), "OPEN");
    const countAtOpen = receiver.received.length;
    assert.ok(countAtOpen >= 3);

    // During cooldown no new requests are sent.
    await sleep(100);
    assert.equal(receiver.received.length, countAtOpen);
    assert.equal(engine.getDelivery(deliveryId)?.status, "PENDING");

    // After cooldown, HALF_OPEN with a single probe; success closes circuit.
    mode = "probe-hold";
    await sleep(180);
    assert.equal(engine.getCircuitState("ep"), "HALF_OPEN");
    const probeCount = receiver.received.length;
    assert.equal(probeCount, countAtOpen + 1);
    await sleep(40);
    assert.equal(receiver.received.length, probeCount, "HALF_OPEN must allow only one probe");
    mode = "ok";
    await engine.waitForIdle(3000);
    assert.equal(engine.getCircuitState("ep"), "CLOSED");
    assert.equal(engine.getDelivery(deliveryId)?.status, "DELIVERED");

    // Probe failure re-opens circuit immediately.
    mode = "fail";
    engine.registerEndpoint({
      id: "ep2",
      url: receiver.url,
      secrets: ["s"],
      maxAttempts: 10,
      failureThreshold: 1,
      circuitCooldownMs: 200,
    });
    await engine.enqueue(makeEvent("cb-2", "ep2"));
    await sleep(80);
    assert.equal(engine.getCircuitState("ep2"), "OPEN");
    mode = "probe-hold";
    await sleep(220);
    assert.equal(engine.getCircuitState("ep2"), "HALF_OPEN");
    mode = "fail";
    await sleep(180);
    assert.equal(engine.getCircuitState("ep2"), "OPEN");

    // DLQ replay after endpoint recovers.
    mode = "ok";
    engine.registerEndpoint({
      id: "dlq",
      url: receiver.url,
      secrets: ["s"],
      maxAttempts: 1,
      failureThreshold: 10,
    });
    mode = "fail";
    const dead = await engine.enqueue(makeEvent("dlq-1", "dlq"));
    await engine.waitForIdle(3000);
    assert.equal(engine.getDelivery(dead.deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.listDeadLetters("dlq").length, 1);
    await assert.rejects(() => engine.replayDeadLetter("nonexistent"));

    mode = "ok";
    const replayed = await engine.replayDeadLetter(dead.deliveryId);
    assert.equal(replayed.status, "PENDING");
    assert.equal(replayed.attempts, 0);
    await engine.waitForIdle(3000);
    assert.equal(engine.getDelivery(dead.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.listDeadLetters("dlq").length, 0);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("stateFile persistence, dedup and recovery after restart", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "wh-persist-"));
  const stateFile = path.join(tmpDir, "state.json");
  const receiver = await startReceiver((_i, req, res) => {
    if (String(req.headers["x-webhook-event-id"]) === "keep-dead") {
      res.writeHead(400);
      res.end("bad");
    } else {
      res.writeHead(200);
      res.end("ok");
    }
  });

  try {
    const engine1 = new WebhookEngine({ stateFile });
    engine1.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
    await engine1.start();
    const delivered = await engine1.enqueue(makeEvent("once"));
    const dead = await engine1.enqueue(makeEvent("keep-dead"));
    await engine1.waitForIdle(3000);
    assert.equal(engine1.getDelivery(delivered.deliveryId)?.status, "DELIVERED");
    assert.equal(engine1.getDelivery(dead.deliveryId)?.status, "DEAD_LETTER");
    await engine1.shutdown(1000);

    const countBeforeRestart = receiver.received.length;
    const engine2 = new WebhookEngine({ stateFile });
    engine2.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
    await engine2.start();
    assert.equal(engine2.getDelivery(delivered.deliveryId)?.status, "DELIVERED");
    assert.equal(engine2.getDelivery(dead.deliveryId)?.status, "DEAD_LETTER");

    const dup = await engine2.enqueue(makeEvent("once"));
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.deliveryId, delivered.deliveryId);
    await engine2.waitForIdle(500);
    assert.equal(receiver.received.length, countBeforeRestart);

    await engine2.replayDeadLetter(dead.deliveryId);
    // Still returns 400, so it goes back to DLQ after one attempt.
    await engine2.waitForIdle(3000);
    assert.equal(engine2.getDelivery(dead.deliveryId)?.status, "DEAD_LETTER");
    await engine2.shutdown(1000);
  } finally {
    await receiver.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("shutdown stops enqueue and restores aborted in-flight deliveries to PENDING", async () => {
  const receiver = await startReceiver((_i, _req, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("ok");
    }, 500);
  });
  const engine = new WebhookEngine({ stateFile: undefined });
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"], timeoutMs: 2000 });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue(makeEvent("slow-shutdown"));
    await sleep(40);
    await engine.shutdown(80);
    const rec = engine.getDelivery(deliveryId);
    assert.ok(rec);
    assert.equal(rec.status, "PENDING");
    await assert.rejects(() => engine.enqueue(makeEvent("after-shutdown")));
  } finally {
    await receiver.close();
  }
});
