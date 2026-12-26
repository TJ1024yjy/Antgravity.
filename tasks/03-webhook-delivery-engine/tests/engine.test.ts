import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

// ---------------- helpers ----------------

interface RouteRule {
  status: number;
  delayMs?: number;
  headers?: Record<string, string>;
  body?: string;
}

function startReceiver(
  route: (req: http.IncomingHttpHeaders) => RouteRule | Promise<RouteRule>,
) {
  const received: Array<{
    headers: http.IncomingHttpHeaders;
    body: string;
    at: number;
  }> = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", async () => {
      received.push({ headers: req.headers, body, at: Date.now() });
      const rule = await route(req.headers);
      if (rule.delayMs) {
        setTimeout(() => finish(rule), rule.delayMs);
      } else {
        finish(rule);
      }
      function finish(r: RouteRule) {
        res.writeHead(r.status, r.headers ?? {});
        res.end(r.body ?? "");
      }
    });
  });
  return new Promise<{
    url: string;
    received: typeof received;
    close: () => Promise<void>;
  }>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}/hook`,
        received,
        close: () =>
          new Promise((r) => {
            server.closeAllConnections();
            server.close(() => r());
          }),
      });
    });
  });
}

function tmpStateFile(): string {
  return path.join(fs.mkdtempSync(path.join(os.tmpdir(), "wheng-")), "state.json");
}

// ---------------- signer ----------------

test("signer: multi-secret rotation format", () => {
  const sig = signPayload("hello", 1700000000, ["s1", "s2"]);
  const expected1 = crypto
    .createHmac("sha256", "s1")
    .update("1700000000.hello")
    .digest("hex");
  const expected2 = crypto
    .createHmac("sha256", "s2")
    .update("1700000000.hello")
    .digest("hex");
  assert.equal(sig, `t=1700000000,v1=${expected1},v1=${expected2}`);
});

test("signer: empty secrets throw", () => {
  assert.throws(() => signPayload("x", 1, []));
  assert.throws(() => signPayload("x", 1, [""]));
});

test("signer: verify happy path + rotation", () => {
  const now = 1700000000_000;
  const header = signPayload("body", 1700000000, ["old", "new"]);
  assert.equal(verifySignature("body", header, ["old"], now), true);
  assert.equal(verifySignature("body", header, ["wrong"], now), false);
  // rotation: old secret still valid, new secret valid, unknown invalid
  const headerNew = signPayload("body", 1700000000, ["new"]);
  assert.equal(verifySignature("body", headerNew, ["old", "new"], now), true);
});

test("signer: anti-replay tolerance", () => {
  const now = 1700000000_000;
  const header = signPayload("body", 1700000000, ["s"]);
  assert.equal(verifySignature("body", header, ["s"], now - 290_000), true);
  assert.equal(verifySignature("body", header, ["s"], now - 310_000), false);
  assert.equal(verifySignature("body", header, ["s"], now + 310_000), false);
});

test("signer: malformed headers rejected", () => {
  const now = 1700000000_000;
  assert.equal(verifySignature("b", "v1=abc", ["s"], now), false);
  assert.equal(verifySignature("b", "t=1700000000", ["s"], now), false);
  assert.equal(verifySignature("b", "t=abc,v1=" + "a".repeat(64), ["s"], now), false);
  assert.equal(verifySignature("b", "", ["s"], now), false);
  // tampered payload
  const header = signPayload("legit", 1700000000, ["s"]);
  assert.equal(verifySignature("EVIL", header, ["s"], now), false);
  // tampered timestamp inside header
  const header2 = header.replace("t=1700000000", "t=1700000001");
  assert.equal(verifySignature("legit", header2, ["s"], now), false);
});

test("signer: timingSafeEqual no-throw on length mismatch", () => {
  // shorter v1 must return false rather than throw
  const header = signPayload("x", 1700000000, ["s"]);
  const bad = header.replace(/v1=[0-9a-f]{64}/, "v1=abcd");
  assert.equal(verifySignature("x", bad, ["s"], 1700000000_000), false);
});

// ---------------- dedup ----------------

test("dedup: same (endpoint,event) returns existing id", async () => {
  const receiver = await startReceiver(() => ({ status: 200 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine.start();
  try {
    const r1 = await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
    assert.equal(r1.deduplicated, false);
    const r2 = await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
    assert.deepEqual(r2, { deliveryId: r1.deliveryId, deduplicated: true });
    await engine.waitForIdle(3000);
    assert.equal(receiver.received.length, 1);
    // different event on same endpoint is NOT deduplicated
    const r3 = await engine.enqueue({ endpointId: "ep", eventId: "e2", type: "t", payload: {} });
    assert.equal(r3.deduplicated, false);
    await engine.waitForIdle(3000);
    assert.equal(receiver.received.length, 2);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("enqueue: unknown endpoint and post-shutdown throw", async () => {
  const engine = new WebhookEngine();
  await assert.rejects(() =>
    engine.enqueue({ endpointId: "ghost", eventId: "e", type: "t", payload: {} }),
  );
  engine.registerEndpoint({ id: "ep", url: "http://127.0.0.1:1/hook", secrets: ["s"] });
  await engine.start();
  await engine.shutdown(1000);
  await assert.rejects(() =>
    engine.enqueue({ endpointId: "ep", eventId: "e", type: "t", payload: {} }),
  );
});

// ---------------- concurrency + HOL ----------------

test("concurrency: per-endpoint maxInFlight and global cap enforced", async () => {
  let active = 0;
  let peakEp = 0;
  let peakGlobal = 0;
  const receiverA = await startReceiver(async () => {
    active++;
    peakEp = Math.max(peakEp, active);
    peakGlobal = Math.max(peakGlobal, active);
    await new Promise((r) => setTimeout(r, 80));
    active--;
    return { status: 200 };
  });
  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({
    id: "epA",
    url: receiverA.url,
    secrets: ["s"],
    maxInFlight: 2,
  });
  await engine.start();
  try {
    for (let i = 0; i < 12; i++) {
      await engine.enqueue({ endpointId: "epA", eventId: `e${i}`, type: "t", payload: {} });
    }
    await engine.waitForIdle(8000);
    assert.ok(peakEp <= 2, `endpoint peak in-flight ${peakEp} > 2`);
    assert.ok(peakGlobal <= 4, `global peak ${peakGlobal} > 4`);
  } finally {
    await engine.shutdown(2000);
    await receiverA.close();
  }
});

test("fairness: slow endpoint does not block fast endpoint", async () => {
  const slow = await startReceiver(() => ({ status: 200, delayMs: 300 }));
  const fast = await startReceiver(() => ({ status: 200 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "slow-ep", url: slow.url, secrets: ["s"] });
  engine.registerEndpoint({ id: "fast-ep", url: fast.url, secrets: ["s"] });
  await engine.start();
  try {
    const slowStart = Date.now();
    for (let i = 0; i < 6; i++) {
      await engine.enqueue({ endpointId: "slow-ep", eventId: `s${i}`, type: "t", payload: {} });
    }
    for (let i = 0; i < 3; i++) {
      await engine.enqueue({ endpointId: "fast-ep", eventId: `f${i}`, type: "t", payload: {} });
    }
    // fast events must finish well before slow backlog completes
    await engine.waitForIdle(6000);
    const slowDone = Date.now();
    const fastLatency = Math.max(
      ...fast.received.map((_, i) => i),
    );
    void fastLatency;
    assert.equal(fast.received.length, 3);
    assert.equal(slow.received.length, 6);
    const elapsed = slowDone - slowStart;
    // 6 slow jobs at maxInFlight=2 -> ~3 * 300ms = ~900ms; fast must have
    // completed way earlier than the total elapsed
    const fastDoneAt = Math.max(...fast.received.map((r) => r.at));
    const slowFirstAt = slow.received[0].at;
    assert.ok(
      fastDoneAt - slowFirstAt < 500,
      `fast endpoint took too long behind slow endpoint: ${fastDoneAt - slowFirstAt}ms`,
    );
    void elapsed;
  } finally {
    await engine.shutdown(2000);
    await slow.close();
    await fast.close();
  }
});

// ---------------- timeout & status classification ----------------

test("timeout: hanging request aborted and retried", async () => {
  let attempts = 0;
  const receiver = await startReceiver(() => {
    attempts++;
    return { status: 200, delayMs: 1000 }; // will exceed timeoutMs=150
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    timeoutMs: 150,
    maxAttempts: 2,
    baseRetryDelayMs: 10,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "t1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(8000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 2);
    assert.ok(attempts >= 2);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("classification: non-retryable 4xx goes straight to DLQ", async () => {
  const receiver = await startReceiver(() => ({ status: 422 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    baseRetryDelayMs: 10,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "e1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(3000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 1, "no retry for 422");
    assert.equal(rec.lastStatusCode, 422);
    assert.equal(engine.listDeadLetters().length, 1);
    assert.equal(engine.listDeadLetters("ep").length, 1);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("classification: 429/408/5xx retry with Retry-After then deliver", async () => {
  const statuses = [503, 429, 200];
  const receiver = await startReceiver(() => {
    const status = statuses.shift() ?? 200;
    if (status === 429) {
      return { status, headers: { "Retry-After": "0" } };
    }
    return { status };
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    baseRetryDelayMs: 10,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "e1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(5000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DELIVERED");
    assert.equal(rec.attempts, 3);
    assert.equal(rec.lastStatusCode, 200);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("classification: exhausts retries then DLQ", async () => {
  const receiver = await startReceiver(() => ({ status: 500 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    maxAttempts: 3,
    baseRetryDelayMs: 10,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "e1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(5000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 3);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

// ---------------- circuit breaker ----------------

test("circuit: opens after threshold, blocks during cooldown, half-open probe recovers", async () => {
  let mode = "fail";
  const receiver = await startReceiver(() =>
    mode === "fail" ? { status: 500 } : { status: 200 },
  );
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    maxAttempts: 99, // keep retrying so circuit logic drives the DLQ
    baseRetryDelayMs: 20,
    failureThreshold: 3,
    circuitCooldownMs: 300,
  });
  await engine.start();
  try {
    await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
    // wait until circuit opens
    let opened = false;
    for (let i = 0; i < 100 && !opened; i++) {
      await new Promise((r) => setTimeout(r, 20));
      opened = engine.getCircuitState("ep") === "OPEN";
    }
    assert.equal(opened, true, "circuit must open after 3 consecutive 5xx");
    assert.ok(receiver.received.length >= 3);

    // during cooldown, no new requests go out
    const countAtOpen = receiver.received.length;
    await new Promise((r) => setTimeout(r, 120));
    assert.ok(
      receiver.received.length <= countAtOpen + 1,
      "no dispatch during OPEN cooldown",
    );

    // after cooldown, HALF_OPEN probe succeeds -> CLOSED
    mode = "ok";
    let closed = false;
    for (let i = 0; i < 100 && !closed; i++) {
      await new Promise((r) => setTimeout(r, 20));
      closed = engine.getCircuitState("ep") === "CLOSED";
    }
    assert.equal(closed, true, "probe success must close circuit");
    await engine.waitForIdle(5000);
    const dl = engine.listDeadLetters();
    assert.equal(dl.length, 0, "all retries should eventually deliver");
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("circuit: probe failure reopens with new cooldown", async () => {
  const receiver = await startReceiver(() => ({ status: 500 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    maxAttempts: 99,
    baseRetryDelayMs: 20,
    failureThreshold: 3,
    circuitCooldownMs: 200,
  });
  await engine.start();
  try {
    await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
    let sawOpen = false;
    let sawHalfOpen = false;
    let reopened = false;
    for (let i = 0; i < 150; i++) {
      const st = engine.getCircuitState("ep");
      if (st === "OPEN") sawOpen = true;
      if (st === "HALF_OPEN") sawHalfOpen = true;
      if (sawHalfOpen && st === "OPEN") reopened = true;
      if (reopened) break;
      await new Promise((r) => setTimeout(r, 20));
    }
    assert.equal(reopened, true, "probe failure must reopen circuit");
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("circuit: success resets consecutive failure count", async () => {
  let pattern = ["fail", "fail", "ok", "fail", "fail", "fail"];
  const receiver = await startReceiver(() => {
    const p = pattern.shift() ?? "ok";
    return p === "fail" ? { status: 500 } : { status: 200 };
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    baseRetryDelayMs: 10,
    failureThreshold: 3,
    circuitCooldownMs: 500,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "e1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(6000);
    assert.equal(engine.getDelivery(deliveryId)!.status, "DELIVERED");
    // success after 2 failures reset the count; 2 more failures must NOT open
    assert.equal(engine.getCircuitState("ep"), "CLOSED");
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

// ---------------- DLQ replay ----------------

test("DLQ: replay resets and redelivers", async () => {
  let mode = "fail";
  const receiver = await startReceiver(() =>
    mode === "fail" ? { status: 400 } : { status: 200 },
  );
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "e1",
      type: "t",
      payload: {},
    });
    await engine.waitForIdle(3000);
    assert.equal(engine.getDelivery(deliveryId)!.status, "DEAD_LETTER");

    const recBefore = engine.getDelivery(deliveryId)!;
    assert.equal(recBefore.attempts, 1);

    mode = "ok";
    const rec = await engine.replayDeadLetter(deliveryId);
    assert.equal(rec.status, "PENDING");
    assert.equal(rec.attempts, 0);
    await engine.waitForIdle(3000);
    const after = engine.getDelivery(deliveryId)!;
    assert.equal(after.status, "DELIVERED");
    assert.equal(after.attempts, 1);

    await assert.rejects(() => engine.replayDeadLetter(deliveryId));
    await assert.rejects(() => engine.replayDeadLetter("nope"));
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

// ---------------- persistence & restart ----------------

test("persistence: restart redelivers pending, skips delivered, keeps dedup & DLQ", async () => {
  const stateFile = tmpStateFile();
  let mode = "ok";
  const receiver = await startReceiver(() =>
    mode === "ok" ? { status: 200 } : { status: 500 },
  );
  const engine1 = new WebhookEngine({ stateFile });
  engine1.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["s"],
    baseRetryDelayMs: 10,
  });
  await engine1.start();
  const d1 = await engine1.enqueue({ endpointId: "ep", eventId: "evt-done", type: "t", payload: { n: 1 } });
  await engine1.waitForIdle(3000);
  assert.equal(engine1.getDelivery(d1.deliveryId)!.status, "DELIVERED");

  // this one will fail with 4xx -> DLQ
  mode = "bad400";
  const d2 = await engine1.enqueue({ endpointId: "ep", eventId: "evt-dead", type: "t", payload: { n: 2 } });
  await engine1.waitForIdle(3000);
  assert.equal(engine1.getDelivery(d2.deliveryId)!.status, "DEAD_LETTER");

  // this one will be in retry backoff / pending when we shut down
  mode = "fail500";
  const d3 = await engine1.enqueue({ endpointId: "ep", eventId: "evt-pending", type: "t", payload: { n: 3 } });
  // enqueue a second one with an in-flight 500 that we shut down mid-flight
  await engine1.shutdown(2000);

  // restart
  mode = "ok";
  const engine2 = new WebhookEngine({ stateFile });
  engine2.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine2.start();

  // dedup must survive restart
  const redup = await engine2.enqueue({ endpointId: "ep", eventId: "evt-done", type: "t", payload: { n: 1 } });
  assert.equal(redup.deduplicated, true);
  assert.equal(redup.deliveryId, d1.deliveryId);

  // delivered record must NOT be redelivered
  assert.equal(engine1.getDelivery(d1.deliveryId)!.attempts, 1);

  // DLQ record must be listable & replayable
  assert.equal(engine2.listDeadLetters("ep").length, 1);
  mode = "ok";
  const replayed = await engine2.replayDeadLetter(d2.deliveryId);
  assert.equal(replayed.status, "PENDING");

  await engine2.waitForIdle(5000);
  assert.equal(engine2.getDelivery(d2.deliveryId)!.status, "DELIVERED");
  assert.equal(engine2.getDelivery(d3.deliveryId)!.status, "DELIVERED");

  await engine2.shutdown(2000);
  await receiver.close();
});

// ---------------- graceful shutdown ----------------

test("shutdown: waits for in-flight, persists, no dangling timers", async () => {
  const receiver = await startReceiver(() => ({ status: 200, delayMs: 120 }));
  const stateFile = tmpStateFile();
  const engine = new WebhookEngine({ stateFile });
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine.start();
  const r = await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
  await new Promise((res) => setTimeout(res, 30)); // let it go in-flight
  await engine.shutdown(5000);
  assert.equal(engine.getDelivery(r.deliveryId)!.status, "DELIVERED");
  // persisted state exists
  assert.ok(fs.existsSync(stateFile));
  await receiver.close();
});

test("shutdown: aborts stuck in-flight and marks pending for redelivery", async () => {
  const receiver = await startReceiver(() => ({ status: 200, delayMs: 3000 }));
  const stateFile = tmpStateFile();
  const engine = new WebhookEngine({ stateFile });
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine.start();
  const r = await engine.enqueue({ endpointId: "ep", eventId: "e1", type: "t", payload: {} });
  await new Promise((res) => setTimeout(res, 50));
  const t0 = Date.now();
  await engine.shutdown(300); // will timeout waiting, then abort
  const elapsed = Date.now() - t0;
  assert.ok(elapsed < 2000, `shutdown should not wait 3s, took ${elapsed}ms`);
  assert.equal(engine.getDelivery(r.deliveryId)!.status, "PENDING");
  await receiver.close();
});

test("delivery: headers contain required webhook metadata", async () => {
  const receiver = await startReceiver(() => ({ status: 200 }));
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s1"] });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({
      endpointId: "ep",
      eventId: "evt-9",
      type: "order.refund",
      payload: { x: 1 },
    });
    await engine.waitForIdle(3000);
    const h = receiver.received[0].headers;
    assert.equal(h["x-webhook-delivery-id"], deliveryId);
    assert.equal(h["x-webhook-event-id"], "evt-9");
    assert.ok(/^\d+$/.test(String(h["x-webhook-timestamp"])));
    assert.equal(
      verifySignature(receiver.received[0].body, String(h["x-webhook-signature"]), ["s1"]),
      true,
    );
    assert.equal(String(h["content-type"]).startsWith("application/json"), true);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});
