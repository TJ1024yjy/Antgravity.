import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

interface MockReceiver {
  url: string;
  requests: Array<{ at: number; headers: http.IncomingHttpHeaders; body: string; aborted: boolean }>;
  active: number;
  maxActive: number;
  setHandler: (fn: (req: http.IncomingMessage, res: http.ServerResponse, body: string, index: number) => void) => void;
  close: () => Promise<void>;
}

async function startReceiver(): Promise<MockReceiver> {
  const requests: MockReceiver["requests"] = [];
  let active = 0;
  let maxActive = 0;
  let handler: (req: http.IncomingMessage, res: http.ServerResponse, body: string, index: number) => void = (
    _req,
    res,
  ) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  };
  const server = http.createServer((req, res) => {
    active += 1;
    if (active > maxActive) maxActive = active;
    const entry = { at: Date.now(), headers: req.headers, body: "", aborted: false };
    const idx = requests.length;
    requests.push(entry);
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      active -= 1;
    };
    res.on("close", () => {
      if (!res.writableEnded) entry.aborted = true;
      finish();
    });
    let body = "";
    req.on("data", (c) => {
      body += c;
    });
    req.on("end", () => {
      entry.body = body;
      handler(req, res, body, idx);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;
  return {
    url: `http://127.0.0.1:${port}/hook`,
    requests,
    get active() {
      return active;
    },
    get maxActive() {
      return maxActive;
    },
    setHandler(fn) {
      handler = fn;
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("signer: multi-secret rotation, tolerance, malformed headers", () => {
  const payload = '{"a":1}';
  const header = signPayload(payload, 1000, ["old", "new"]);
  assert.equal(header.split(",v1=").length, 3);
  assert.equal(verifySignature(payload, header, ["old"], 1000_000), true);
  assert.equal(verifySignature(payload, header, ["new"], 1000_000), true);
  assert.equal(verifySignature(payload, header, ["other"], 1000_000), false);
  assert.equal(verifySignature(payload, header, ["new"], 1300_000, 300), true);
  assert.equal(verifySignature(payload, header, ["new"], 1301_000, 300), false);
  assert.equal(verifySignature(payload, "t=abc,v1=deadbeef", ["new"], 1000_000), false);
  assert.equal(verifySignature(payload, "v1=deadbeef", ["new"], 1000_000), false);
  assert.equal(verifySignature(payload, "t=1000", ["new"], 1000_000), false);
  assert.equal(verifySignature(payload, "t=1000,v1=short", ["new"], 1000_000), false);
  assert.throws(() => signPayload(payload, 1000, []));
});

test("dedup and concurrent duplicate enqueue deliver exactly once", async () => {
  const receiver = await startReceiver();
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s1"] });
  await engine.start();
  try {
    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        engine.enqueue({ endpointId: "ep", eventId: "evt-dup", type: "t", payload: { x: 1 } }),
      ),
    );
    const ids = new Set(results.map((r) => r.deliveryId));
    assert.equal(ids.size, 1);
    assert.equal(results.filter((r) => !r.deduplicated).length, 1);
    await engine.waitForIdle(2000);
    assert.equal(receiver.requests.length, 1);
    const id = [...ids][0];
    assert.equal(engine.getDelivery(id)?.status, "DELIVERED");
    const again = await engine.enqueue({ endpointId: "ep", eventId: "evt-dup", type: "t", payload: { x: 2 } });
    assert.equal(again.deliveryId, id);
    assert.equal(again.deduplicated, true);
    await wait(20);
    assert.equal(receiver.requests.length, 1);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("concurrency limits: per-endpoint and global", async () => {
  const ra = await startReceiver();
  const rb = await startReceiver();
  for (const r of [ra, rb]) {
    r.setHandler((_req, res) => {
      setTimeout(() => {
        res.writeHead(200);
        res.end("ok");
      }, 30);
    });
  }
  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({ id: "a", url: ra.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "b", url: rb.url, secrets: ["s"], maxInFlight: 2 });
  await engine.start();
  try {
    for (let i = 0; i < 12; i++) {
      await engine.enqueue({ endpointId: i % 2 === 0 ? "a" : "b", eventId: `e${i}`, type: "t", payload: { i } });
    }
    await engine.waitForIdle(3000);
    assert.ok(ra.maxActive <= 2, `A maxActive=${ra.maxActive}`);
    assert.ok(rb.maxActive <= 2, `B maxActive=${rb.maxActive}`);
    assert.ok(ra.maxActive + rb.maxActive <= 4);
    assert.equal(ra.requests.length + rb.requests.length, 12);
  } finally {
    await engine.shutdown(1000);
    await ra.close();
    await rb.close();
  }
});

test("head-of-line fairness: slow endpoint does not block fast endpoint", async () => {
  const slow = await startReceiver();
  const fast = await startReceiver();
  slow.setHandler((_req, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("ok");
    }, 300);
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "slow", url: slow.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "fast", url: fast.url, secrets: ["s"], maxInFlight: 2 });
  await engine.start();
  try {
    for (let i = 0; i < 12; i++) {
      await engine.enqueue({ endpointId: "slow", eventId: `s${i}`, type: "t", payload: { i } });
    }
    const start = Date.now();
    for (let i = 0; i < 8; i++) {
      await engine.enqueue({ endpointId: "fast", eventId: `f${i}`, type: "t", payload: { i } });
    }
    while (fast.requests.length < 8 && Date.now() - start < 1000) {
      await wait(5);
    }
    assert.equal(fast.requests.length, 8);
    assert.ok(Date.now() - start < 250, `fast endpoint blocked for ${Date.now() - start}ms`);
  } finally {
    await engine.shutdown(2000);
    await slow.close();
    await fast.close();
  }
});

test("status classification: 4xx non-retryable, 5xx retry, Retry-After, timeout abort", async () => {
  const bad = await startReceiver();
  bad.setHandler((_req, res) => {
    res.writeHead(400);
    res.end("bad");
  });
  const flaky = await startReceiver();
  flaky.setHandler((_req, res, _body, idx) => {
    if (idx < 2) {
      res.writeHead(500);
      res.end("err");
    } else {
      res.writeHead(200);
      res.end("ok");
    }
  });
  const rateLimited = await startReceiver();
  const rlTimes: number[] = [];
  rateLimited.setHandler((req, res) => {
    rlTimes.push(Date.now());
    ring: {
      if (rlTimes.length === 1) {
        res.writeHead(429, { "Retry-After": "1" });
        res.end("slow down");
      } else {
        res.writeHead(200);
        res.end("ok");
      }
    }
  });
  const hanging = await startReceiver();
  hanging.setHandler(() => {
    // never respond
  });

  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "bad", url: bad.url, secrets: ["s"], baseRetryDelayMs: 10 });
  engine.registerEndpoint({ id: "flaky", url: flaky.url, secrets: ["s"], baseRetryDelayMs: 10 });
  engine.registerEndpoint({ id: "rl", url: rateLimited.url, secrets: ["s"], baseRetryDelayMs: 10 });
  engine.registerEndpoint({ id: "hang", url: hanging.url, secrets: ["s"], timeoutMs: 40, maxAttempts: 2, baseRetryDelayMs: 10 });
  await engine.start();
  try {
    const r1 = await engine.enqueue({ endpointId: "bad", eventId: "b1", type: "t", payload: {} });
    const r2 = await engine.enqueue({ endpointId: "flaky", eventId: "f1", type: "t", payload: {} });
    const r3 = await engine.enqueue({ endpointId: "rl", eventId: "r1", type: "t", payload: {} });
    const r4 = await engine.enqueue({ endpointId: "hang", eventId: "h1", type: "t", payload: {} });
    await engine.waitForIdle(4000);
    const d1 = engine.getDelivery(r1.deliveryId)!;
    assert.equal(d1.status, "DEAD_LETTER");
    assert.equal(d1.attempts, 1);
    assert.equal(bad.requests.length, 1);
    const d2 = engine.getDelivery(r2.deliveryId)!;
    assert.equal(d2.status, "DELIVERED");
    assert.equal(d2.attempts, 3);
    assert.equal(flaky.requests.length, 3);
    const d3 = engine.getDelivery(r3.deliveryId)!;
    assert.equal(d3.status, "DELIVERED");
    assert.equal(d3.attempts, 2);
    assert.ok(rlTimes[1] - rlTimes[0] >= 900, `retry-after delay ${rlTimes[1] - rlTimes[0]}`);
    const d4 = engine.getDelivery(r4.deliveryId)!;
    assert.equal(d4.status, "DEAD_LETTER");
    assert.equal(d4.attempts, 2);
    assert.equal(d4.lastError, "timeout");
    assert.ok(hanging.requests.length >= 2);
  } finally {
    await engine.shutdown(1000);
    await bad.close();
    await flaky.close();
    await rateLimited.close();
    await hanging.close();
  }
});

test("circuit breaker opens, blocks during cooldown, probes and closes", async () => {
  const receiver = await startReceiver();
  let healthy = false;
  receiver.setHandler((_req, res) => {
    if (healthy) {
      res.writeHead(200);
      res.end("ok");
    } else {
      res.writeHead(500);
      res.end("fail");
    }
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "cb",
    url: receiver.url,
    secrets: ["s"],
    maxInFlight: 1,
    maxAttempts: 1,
    failureThreshold: 3,
    circuitCooldownMs: 180,
  });
  await engine.start();
  try {
    for (let i = 0; i < 3; i++) {
      const { deliveryId } = await engine.enqueue({ endpointId: "cb", eventId: `c${i}`, type: "t", payload: {} });
      await engine.waitForIdle(1000);
      assert.equal(engine.getDelivery(deliveryId)?.status, "DEAD_LETTER");
    }
    assert.equal(engine.getCircuitState("cb"), "OPEN");
    assert.equal(receiver.requests.length, 3);

    // Enqueue while OPEN: must wait without sending or consuming attempts.
    const pending = await engine.enqueue({ endpointId: "cb", eventId: "c-pending", type: "t", payload: {} });
    await wait(80);
    assert.equal(receiver.requests.length, 3);
    assert.equal(engine.getDelivery(pending.deliveryId)?.status, "PENDING");
    assert.equal(engine.getDelivery(pending.deliveryId)?.attempts, 0);

    // After cooldown, exactly one probe is sent; make it succeed.
    healthy = true;
    await engine.waitForIdle(1500);
    assert.equal(engine.getDelivery(pending.deliveryId)?.status, "DELIVERED");
    assert.equal(engine.getCircuitState("cb"), "CLOSED");
    assert.equal(receiver.requests.length, 4);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("DLQ replay resets state and redelivers", async () => {
  const receiver = await startReceiver();
  receiver.setHandler((_req, res) => {
    res.writeHead(400);
    res.end("nope");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "dlq", url: receiver.url, secrets: ["s"] });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({ endpointId: "dlq", eventId: "d1", type: "t", payload: {} });
    await engine.waitForIdle(1000);
    assert.equal(engine.getDelivery(deliveryId)?.status, "DEAD_LETTER");
    assert.equal(engine.listDeadLetters("dlq").length, 1);

    receiver.setHandler((_req, res) => {
      res.writeHead(200);
      res.end("ok");
    });
    const replayed = await engine.replayDeadLetter(deliveryId);
    assert.equal(replayed.status, "PENDING");
    assert.equal(replayed.attempts, 0);
    assert.equal(replayed.lastError, undefined);
    await engine.waitForIdle(1000);
    assert.equal(engine.getDelivery(deliveryId)?.status, "DELIVERED");
    assert.equal(engine.listDeadLetters().length, 0);
    await assert.rejects(() => engine.replayDeadLetter(deliveryId));
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("persistence across restart: delivered not redelivered, dedup and pending resumed", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "webhook-state-"));
  const stateFile = path.join(dir, "state.json");
  const receiver = await startReceiver();
  const engine1 = new WebhookEngine({ stateFile });
  engine1.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"], timeoutMs: 2000 });
  await engine1.start();
  const first = await engine1.enqueue({ endpointId: "ep", eventId: "done", type: "t", payload: { a: 1 } });
  await engine1.waitForIdle(1000);
  assert.equal(engine1.getDelivery(first.deliveryId)?.status, "DELIVERED");
  await engine1.shutdown(500);
  assert.ok(fs.existsSync(stateFile));

  const engine2 = new WebhookEngine({ stateFile });
  engine2.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"], timeoutMs: 2000 });
  await engine2.start();
  try {
    const dup = await engine2.enqueue({ endpointId: "ep", eventId: "done", type: "t", payload: { a: 1 } });
    assert.equal(dup.deliveryId, first.deliveryId);
    assert.equal(dup.deduplicated, true);
    await wait(30);
    assert.equal(receiver.requests.length, 1);
  } finally {
    await engine2.shutdown(500);
  }

  // Pending/in-flight task aborted on shutdown timeout is resumed after restart.
  receiver.setHandler(() => {
    // hang first request
  });
  const engine3 = new WebhookEngine({ stateFile });
  engine3.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"], timeoutMs: 5000 });
  await engine3.start();
  const pending = await engine3.enqueue({ endpointId: "ep", eventId: "crash", type: "t", payload: { b: 2 } });
  while (receiver.requests.length < 2) await wait(5);
  await engine3.shutdown(50);
  assert.equal(engine3.getDelivery(pending.deliveryId)?.status, "PENDING");

  receiver.setHandler((_req, res) => {
    res.writeHead(200);
    res.end("ok");
  });
  const engine4 = new WebhookEngine({ stateFile });
  engine4.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"], timeoutMs: 2000 });
  await engine4.start();
  try {
    await engine4.waitForIdle(1500);
    assert.equal(engine4.getDelivery(pending.deliveryId)?.status, "DELIVERED");
    assert.equal(receiver.requests.length, 3);
  } finally {
    await engine4.shutdown(500);
    await receiver.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("shutdown waits for in-flight completion and rejects new enqueue", async () => {
  const receiver = await startReceiver();
  receiver.setHandler((_req, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("ok");
    }, 80);
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
  await engine.start();
  const { deliveryId } = await engine.enqueue({ endpointId: "ep", eventId: "shut", type: "t", payload: {} });
  while (receiver.requests.length < 1) await wait(5);
  await engine.shutdown(1000);
  assert.equal(engine.getDelivery(deliveryId)?.status, "DELIVERED");
  await assert.rejects(() => engine.enqueue({ endpointId: "ep", eventId: "after", type: "t", payload: {} }));
  await receiver.close();
});
