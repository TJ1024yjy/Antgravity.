import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";

type Handler = (
  req: http.IncomingMessage,
  body: string,
  res: http.ServerResponse,
) => void;

interface Receiver {
  url: string;
  requests: Array<{ headers: http.IncomingHttpHeaders; body: string; at: number }>;
  concurrent: { current: number; max: number };
  aborted: number;
  close: () => Promise<void>;
}

function startReceiver(handler: Handler): Promise<Receiver> {
  const requests: Receiver["requests"] = [];
  const concurrent = { current: 0, max: 0 };
  let aborted = 0;
  const server = http.createServer((req, res) => {
    concurrent.current += 1;
    concurrent.max = Math.max(concurrent.max, concurrent.current);
    let body = "";
    req.on("data", (c) => {
      body += c;
    });
    req.on("end", () => {
      requests.push({ headers: req.headers, body, at: Date.now() });
      handler(req, body, res);
    });
    res.on("close", () => {
      concurrent.current -= 1;
      if (!res.writableFinished) aborted += 1;
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}/hook`,
        requests,
        concurrent,
        get aborted() {
          return aborted;
        },
        close: () =>
          new Promise<void>((res) => {
            server.closeAllConnections();
            server.close(() => res());
          }),
      });
    });
  });
}

const ok: Handler = (_req, _body, res) => {
  res.writeHead(200);
  res.end("{}");
};

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitUntil(cond: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("waitUntil timed out");
    await sleep(10);
  }
}

test("signer: rotation, replay window, malformed headers", () => {
  const payload = JSON.stringify({ a: 1 });
  const ts = Math.floor(Date.now() / 1000);
  const header = signPayload(payload, ts, ["old-key", "new-key"]);
  assert.equal(header.split("v1=").length - 1, 2);
  assert.equal(verifySignature(payload, header, ["old-key"]), true);
  assert.equal(verifySignature(payload, header, ["new-key"]), true);
  assert.equal(verifySignature(payload, header, ["wrong"]), false);
  assert.equal(verifySignature(payload + "x", header, ["old-key"]), false);
  // replay window
  assert.equal(
    verifySignature(payload, header, ["old-key"], Date.now() - 400_000, 300),
    false,
  );
  assert.equal(
    verifySignature(payload, header, ["old-key"], Date.now() - 200_000, 300),
    true,
  );
  // malformed
  for (const bad of ["", "garbage", "t=abc,v1=00", "v1=00", `t=${ts}`, `t=${ts},v1=zz`]) {
    assert.equal(verifySignature(payload, bad, ["old-key"]), false);
  }
  // wrong-length signature must not throw
  assert.equal(verifySignature(payload, `t=${ts},v1=00`, ["old-key"]), false);
  assert.throws(() => signPayload(payload, ts, []));
});

test("dedup: same (endpoint,event) never redelivered", async () => {
  const receiver = await startReceiver(ok);
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "a", url: receiver.url, secrets: ["s"] });
  engine.registerEndpoint({ id: "b", url: receiver.url, secrets: ["s"] });
  await engine.start();
  try {
    const e = { endpointId: "a", eventId: "e1", type: "t", payload: {} };
    const r1 = await engine.enqueue(e);
    const r2 = await engine.enqueue(e);
    assert.equal(r1.deduplicated, false);
    assert.equal(r2.deduplicated, true);
    assert.equal(r1.deliveryId, r2.deliveryId);
    const r3 = await engine.enqueue({ ...e, endpointId: "b" });
    assert.equal(r3.deduplicated, false);
    await engine.waitForIdle(5000);
    assert.equal(receiver.requests.length, 2);
    await assert.rejects(() =>
      engine.enqueue({ endpointId: "ghost", eventId: "x", type: "t", payload: {} }),
    );
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("concurrency caps and no head-of-line blocking", async () => {
  const slow = await startReceiver((_req, _b, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("{}");
    }, 150);
  });
  const fast = await startReceiver(ok);
  const engine = new WebhookEngine({ globalMaxConcurrency: 3 });
  engine.registerEndpoint({ id: "slow", url: slow.url, secrets: ["s"], maxInFlight: 2 });
  engine.registerEndpoint({ id: "fast", url: fast.url, secrets: ["s"], maxInFlight: 2 });
  await engine.start();
  try {
    for (let i = 0; i < 8; i++) {
      await engine.enqueue({ endpointId: "slow", eventId: `s${i}`, type: "t", payload: {} });
    }
    const t0 = Date.now();
    for (let i = 0; i < 4; i++) {
      await engine.enqueue({ endpointId: "fast", eventId: `f${i}`, type: "t", payload: {} });
    }
    await waitUntil(() => fast.requests.length === 4, 3000);
    const fastDone = Date.now() - t0;
    await engine.waitForIdle(10000);
    const slowDone = Date.now() - t0;
    assert.ok(slow.concurrent.max <= 2, `slow max ${slow.concurrent.max} > 2`);
    assert.ok(fast.concurrent.max <= 2, `fast max ${fast.concurrent.max} > 2`);
    assert.ok(fastDone < slowDone, "fast endpoint was blocked by slow backlog");
    assert.ok(fastDone < 600, `fast took ${fastDone}ms despite slow backlog`);
    assert.equal(slow.requests.length, 8);
  } finally {
    await engine.shutdown(3000);
    await slow.close();
    await fast.close();
  }
});

test("global concurrency cap respected", async () => {
  const receiver = await startReceiver((_req, _b, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("{}");
    }, 60);
  });
  const engine = new WebhookEngine({ globalMaxConcurrency: 3 });
  for (const id of ["e1", "e2", "e3"]) {
    engine.registerEndpoint({ id, url: receiver.url, secrets: ["s"], maxInFlight: 2 });
  }
  await engine.start();
  try {
    for (const id of ["e1", "e2", "e3"]) {
      for (let i = 0; i < 4; i++) {
        await engine.enqueue({ endpointId: id, eventId: `${id}-${i}`, type: "t", payload: {} });
      }
    }
    await engine.waitForIdle(10000);
    assert.ok(receiver.concurrent.max <= 3, `global max ${receiver.concurrent.max} > 3`);
    assert.equal(receiver.requests.length, 12);
  } finally {
    await engine.shutdown(3000);
    await receiver.close();
  }
});

test("non-retryable 4xx goes straight to DLQ", async () => {
  const receiver = await startReceiver((_req, _b, res) => {
    res.writeHead(400);
    res.end("{}");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "a", url: receiver.url, secrets: ["s"], baseRetryDelayMs: 10 });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await engine.waitForIdle(5000);
    await sleep(100);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 1);
    assert.equal(receiver.requests.length, 1);
    assert.equal(engine.listDeadLetters("a").length, 1);
    assert.equal(engine.listDeadLetters("other").length, 0);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("Retry-After header honored", async () => {
  let hits = 0;
  const receiver = await startReceiver((_req, _b, res) => {
    hits += 1;
    if (hits === 1) {
      res.writeHead(503, { "Retry-After": "1" });
      res.end("{}");
    } else {
      res.writeHead(200);
      res.end("{}");
    }
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "a", url: receiver.url, secrets: ["s"],
    baseRetryDelayMs: 10, failureThreshold: 10,
  });
  await engine.start();
  try {
    const t0 = Date.now();
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await engine.waitForIdle(6000);
    const elapsed = Date.now() - t0;
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DELIVERED");
    assert.equal(rec.attempts, 2);
    assert.ok(elapsed >= 950, `retry happened too early: ${elapsed}ms`);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("exponential backoff then DLQ at maxAttempts", async () => {
  const receiver = await startReceiver((_req, _b, res) => {
    res.writeHead(500);
    res.end("{}");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "a", url: receiver.url, secrets: ["s"],
    maxAttempts: 3, baseRetryDelayMs: 40, failureThreshold: 10,
  });
  await engine.start();
  try {
    const t0 = Date.now();
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await engine.waitForIdle(6000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 3);
    assert.equal(receiver.requests.length, 3);
    // delays: 40 + 80 = 120ms minimum
    assert.ok(Date.now() - t0 >= 115);
    const gaps = receiver.requests.slice(1).map((r, i) => r.at - receiver.requests[i].at);
    assert.ok(gaps[1] > gaps[0], `backoff not exponential: ${gaps}`);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("timeout truly aborts and counts as retryable", async () => {
  const receiver = await startReceiver((_req, _b, res) => {
    setTimeout(() => {
      try {
        res.writeHead(200);
        res.end("{}");
      } catch {
        /* socket already gone */
      }
    }, 5000);
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "a", url: receiver.url, secrets: ["s"],
    timeoutMs: 80, maxAttempts: 2, baseRetryDelayMs: 10, failureThreshold: 10,
  });
  await engine.start();
  try {
    const t0 = Date.now();
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await engine.waitForIdle(5000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DEAD_LETTER");
    assert.equal(rec.attempts, 2);
    assert.ok(Date.now() - t0 < 2000, "timeout not enforced");
    await waitUntil(() => receiver.aborted >= 2, 2000);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("circuit breaker: open, cooldown, half-open probe, recovery", async () => {
  let healthy = false;
  const receiver = await startReceiver((_req, _b, res) => {
    res.writeHead(healthy ? 200 : 500);
    res.end("{}");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "a", url: receiver.url, secrets: ["s"],
    maxInFlight: 1, failureThreshold: 2, circuitCooldownMs: 400,
    maxAttempts: 50, baseRetryDelayMs: 10,
  });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await waitUntil(() => engine.getCircuitState("a") === "OPEN", 4000);
    const countAtOpen = receiver.requests.length;
    assert.ok(countAtOpen >= 2);
    await sleep(200); // still inside cooldown
    assert.equal(receiver.requests.length, countAtOpen, "requests sent during OPEN cooldown");
    assert.equal(engine.getCircuitState("a"), "OPEN");
    healthy = true; // probe will succeed
    await waitUntil(() => engine.getCircuitState("a") !== "OPEN", 4000);
    await engine.waitForIdle(6000);
    const rec = engine.getDelivery(deliveryId)!;
    assert.equal(rec.status, "DELIVERED");
    assert.equal(engine.getCircuitState("a"), "CLOSED");
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("half-open allows only one probe", async () => {
  let healthy = false;
  const receiver = await startReceiver((_req, _b, res) => {
    setTimeout(() => {
      res.writeHead(healthy ? 200 : 500);
      res.end("{}");
    }, 80);
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({
    id: "a", url: receiver.url, secrets: ["s"],
    maxInFlight: 5, failureThreshold: 2, circuitCooldownMs: 250,
    maxAttempts: 100, baseRetryDelayMs: 150,
  });
  await engine.start();
  try {
    for (let i = 0; i < 5; i++) {
      await engine.enqueue({ endpointId: "a", eventId: `e${i}`, type: "t", payload: {} });
    }
    await waitUntil(() => engine.getCircuitState("a") === "OPEN", 5000);
    const countAtOpen = receiver.requests.length;
    // Backlog added while OPEN must wait for the single half-open probe.
    for (let i = 5; i < 10; i++) {
      await engine.enqueue({ endpointId: "a", eventId: `e${i}`, type: "t", payload: {} });
    }
    healthy = true;
    // Watch the half-open window: at most 1 concurrent probe request.
    await waitUntil(() => engine.getCircuitState("a") === "HALF_OPEN", 5000);
    const probeWindowStart = receiver.requests.length;
    await sleep(60); // probe (80ms) still in flight
    const inFlightNow = receiver.concurrent.current;
    assert.ok(inFlightNow <= 1, `half-open sent ${inFlightNow} concurrent requests`);
    void probeWindowStart;
    void countAtOpen;
    await engine.waitForIdle(10000);
    assert.equal(engine.getCircuitState("a"), "CLOSED");
  } finally {
    await engine.shutdown(3000);
    await receiver.close();
  }
});

test("DLQ replay resets and redelivers", async () => {
  let code = 422;
  const receiver = await startReceiver((_req, _b, res) => {
    res.writeHead(code);
    res.end("{}");
  });
  const engine = new WebhookEngine();
  engine.registerEndpoint({ id: "a", url: receiver.url, secrets: ["s"] });
  await engine.start();
  try {
    const { deliveryId } = await engine.enqueue({ endpointId: "a", eventId: "e", type: "t", payload: {} });
    await engine.waitForIdle(5000);
    assert.equal(engine.getDelivery(deliveryId)!.status, "DEAD_LETTER");
    await assert.rejects(() => engine.replayDeadLetter("nope"));
    code = 200;
    const rec = await engine.replayDeadLetter(deliveryId);
    assert.equal(rec.status, "PENDING");
    assert.equal(rec.attempts, 0);
    await engine.waitForIdle(5000);
    assert.equal(engine.getDelivery(deliveryId)!.status, "DELIVERED");
    await assert.rejects(() => engine.replayDeadLetter(deliveryId));
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("persistence: dedup, DLQ and unfinished work survive restart", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wh-state-"));
  const stateFile = path.join(dir, "state.json");
  let slowMode = true;
  const receiver = await startReceiver((_req, _b, res) => {
    setTimeout(() => {
      res.writeHead(200);
      res.end("{}");
    }, slowMode ? 400 : 5);
  });
  const dead = await startReceiver((_req, _b, res) => {
    res.writeHead(400);
    res.end("{}");
  });
  const mk = () => {
    const e = new WebhookEngine({ stateFile });
    e.registerEndpoint({ id: "main", url: receiver.url, secrets: ["s"], timeoutMs: 3000 });
    e.registerEndpoint({ id: "dead", url: dead.url, secrets: ["s"] });
    return e;
  };
  const eng1 = mk();
  await eng1.start();
  const r1 = await eng1.enqueue({ endpointId: "main", eventId: "done", type: "t", payload: {} });
  await eng1.waitForIdle(5000);
  assert.equal(eng1.getDelivery(r1.deliveryId)!.status, "DELIVERED");
  const r2 = await eng1.enqueue({ endpointId: "dead", eventId: "bad", type: "t", payload: {} });
  await waitUntil(() => eng1.getDelivery(r2.deliveryId)!.status === "DEAD_LETTER", 5000);
  // Unfinished work: slow request aborted by shutdown.
  const r3 = await eng1.enqueue({ endpointId: "main", eventId: "unfinished", type: "t", payload: {} });
  await sleep(50);
  await eng1.shutdown(50);
  await assert.rejects(() =>
    eng1.enqueue({ endpointId: "main", eventId: "post-shutdown", type: "t", payload: {} }),
  );

  slowMode = false;
  const eng2 = mk();
  await eng2.start();
  try {
    // dedup index restored
    const again = await eng2.enqueue({ endpointId: "main", eventId: "done", type: "t", payload: {} });
    assert.equal(again.deduplicated, true);
    assert.equal(again.deliveryId, r1.deliveryId);
    // DLQ restored
    assert.equal(eng2.listDeadLetters("dead").length, 1);
    // unfinished resumed and delivered
    await eng2.waitForIdle(6000);
    assert.equal(eng2.getDelivery(r3.deliveryId)!.status, "DELIVERED");
    assert.equal(eng2.getDelivery(r1.deliveryId)!.status, "DELIVERED");
    // delivered record was not redelivered: count bodies with eventId "done"
    const doneCount = receiver.requests.filter((r) => r.body.includes('"done"')).length;
    assert.equal(doneCount, 1);
  } finally {
    await eng2.shutdown(2000);
    await receiver.close();
    await dead.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});