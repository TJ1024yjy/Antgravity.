import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { WebhookEngine } from "../src/engine.ts";
import { signPayload, verifySignature } from "../src/signer.ts";
import type { DeliveryRecord } from "../src/types.ts";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitUntil<T>(
  fn: () => T | undefined | null | false,
  timeoutMs = 4000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastValue: T | undefined | null | false;
  while (Date.now() < deadline) {
    lastValue = fn();
    if (lastValue) return lastValue as T;
    await sleep(5);
  }
  throw new Error(`waitUntil timed out; last=${String(lastValue)}`);
}

interface MockReceiver {
  url: string;
  requests: Array<{
    headers: http.IncomingHttpHeaders;
    body: string;
  }>;
  maxActive: number;
  active: number;
  setHandler: (handler: (body: string) => MockResponse | Promise<MockResponse>) => void;
  close: () => Promise<void>;
}

interface MockResponse {
  status?: number;
  body?: string;
  headers?: Record<string, string>;
  delayMs?: number;
}

function startReceiver(): Promise<MockReceiver> {
  const receiver: MockReceiver = {
    url: "",
    requests: [],
    active: 0,
    maxActive: 0,
    setHandler() {},
    close: async () => {},
  };

  let handler: (body: string) => MockResponse | Promise<MockResponse> = () => ({
    status: 200,
    body: "ok",
  });

  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk;
    });
    req.on("end", async () => {
      receiver.active += 1;
      receiver.maxActive = Math.max(receiver.maxActive, receiver.active);
      receiver.requests.push({ headers: req.headers, body });
      try {
        const result = await handler(body);
        if (result.delayMs) await sleep(result.delayMs);
        res.writeHead(result.status ?? 200, {
          "Content-Type": "application/json",
          ...(result.headers ?? {}),
        });
        res.end(result.body ?? JSON.stringify({ ok: true }));
      } finally {
        receiver.active -= 1;
      }
    });
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      receiver.url = `http://127.0.0.1:${port}/webhook`;
      receiver.setHandler = (next) => {
        handler = next;
      };
      receiver.close = () =>
        new Promise<void>((resolveClose) => {
          server.close(() => resolveClose());
          server.closeAllConnections?.();
        });
      resolve(receiver);
    });
  });
}

async function makeEngine(
  receiver: MockReceiver,
  endpointOverrides: Record<string, unknown> = {},
  options: Record<string, unknown> = {},
) {
  const engine = new WebhookEngine(options);
  engine.registerEndpoint({
    id: "ep",
    url: receiver.url,
    secrets: ["old-secret", "new-secret"],
    baseRetryDelayMs: 5,
    ...endpointOverrides,
  } as never);
  await engine.start();
  return engine;
}

async function enqueue(engine: WebhookEngine, eventId: string, endpointId = "ep") {
  return engine.enqueue({
    endpointId,
    eventId,
    type: "test.event",
    payload: { eventId },
  });
}

function recordsFor(engine: WebhookEngine, ids: string[]): DeliveryRecord[] {
  return ids.map((id) => engine.getDelivery(id)!).filter(Boolean);
}

test("signer supports rotation, replay window and malformed headers", () => {
  const payload = JSON.stringify({ hello: "world" });
  const header = signPayload(payload, 1_000, ["old", "new"]);

  assert.match(header, /^t=1000,v1=[0-9a-f]{64},v1=[0-9a-f]{64}$/);
  assert.equal(verifySignature(payload, header, ["new"], 1_000_500), true);
  assert.equal(verifySignature(payload, header, ["rotated-away"], 1_000_500), false);
  assert.equal(verifySignature(payload, header, ["new"], 2_000_000), false);
  assert.equal(verifySignature("tampered", header, ["new"], 1_000_500), false);
  assert.equal(verifySignature(payload, "garbage", ["new"]), false);
  assert.throws(() => signPayload(payload, 1, []));
});

test("enqueue deduplicates by endpoint and event id", async () => {
  const receiver = await startReceiver();
  const engine = await makeEngine(receiver);
  try {
    const first = await enqueue(engine, "evt-dup");
    const second = await enqueue(engine, "evt-dup");
    assert.equal(second.deduplicated, true);
    assert.equal(second.deliveryId, first.deliveryId);

    await waitUntil(() => engine.getDelivery(first.deliveryId)?.status === "DELIVERED");
    await sleep(30);
    assert.equal(receiver.requests.length, 1);
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});

test("slow endpoint does not block fast endpoint and concurrency caps hold", async () => {
  const receiver = await startReceiver();
  receiver.setHandler(async () => ({ status: 200, delayMs: 40 }));

  const engine = new WebhookEngine({ globalMaxConcurrency: 4 });
  engine.registerEndpoint({
    id: "slow",
    url: `${receiver.url}?slow=1`,
    secrets: ["s"],
    maxInFlight: 1,
    timeoutMs: 2000,
  });
  engine.registerEndpoint({
    id: "fast",
    url: `${receiver.url}?fast=1`,
    secrets: ["s"],
    maxInFlight: 2,
  });
  await engine.start();

  try {
    const slowIds: string[] = [];
    const fastIds: string[] = [];
    for (let i = 0; i < 8; i++) {
      slowIds.push((await enqueue(engine, `s${i}`, "slow")).deliveryId);
    }
    const fastStart = Date.now();
    for (let i = 0; i < 4; i++) {
      fastIds.push((await enqueue(engine, `f${i}`, "fast")).deliveryId);
    }

    await waitUntil(() =>
      fastIds.every((id) => engine.getDelivery(id)?.status === "DELIVERED"),
    );
    assert.ok(Date.now() - fastStart < 300, "fast endpoint was blocked by slow endpoint");

    await waitUntil(() =>
      [...slowIds, ...fastIds].every(
        (id) => engine.getDelivery(id)?.status === "DELIVERED",
      ),
    );
    assert.ok(receiver.maxActive <= 4, `global concurrency exceeded: ${receiver.maxActive}`);
  } finally {
    await engine.shutdown(3000);
    await receiver.close();
  }
});

test("non-retryable 4xx dead letters immediately and 5xx retries", async () => {
  const receiver = await startReceiver();
  let notFoundCalls = 0;
  let serverCalls = 0;
  receiver.setHandler(() => {
    if (receiver.requests.length <= 1) {
      notFoundCalls += 1;
      return { status: 404 };
    }
    serverCalls += 1;
    if (serverCalls < 3) return { status: 500 };
    return { status: 200 };
  });

  const engine = await makeEngine(receiver, {
    maxAttempts: 4,
    baseRetryDelayMs: 2,
  });
  try {
    const dead = await enqueue(engine, "not-found");
    const deadRecord = await waitUntil(() => {
      const record = engine.getDelivery(dead.deliveryId);
      return record?.status === "DEAD_LETTER" ? record : undefined;
    });
    assert.equal(deadRecord.attempts, 1);
    assert.equal(notFoundCalls, 1);

    const retry = await enqueue(engine, "retry-500");
    const delivered = await waitUntil(() => {
      const record = engine.getDelivery(retry.deliveryId);
      return record?.status === "DELIVERED" ? record : undefined;
    });
    assert.equal(delivered.attempts, 3);
  } finally {
    await engine.shutdown(3000);
    await receiver.close();
  }
});

test("timeout is retried and eventually dead-lettered", async () => {
  const receiver = await startReceiver();
  receiver.setHandler(() => ({ status: 200, delayMs: 300 }));
  const engine = await makeEngine(receiver, {
    timeoutMs: 20,
    maxAttempts: 2,
    baseRetryDelayMs: 2,
  });

  try {
    const result = await enqueue(engine, "timeout-event");
    const record = await waitUntil(() => {
      const current = engine.getDelivery(result.deliveryId);
      return current?.status === "DEAD_LETTER" ? current : undefined;
    });
    assert.equal(record.attempts, 2);
    assert.match(record.lastError ?? "", /timeout/);
  } finally {
    await engine.shutdown(1000);
    await receiver.close();
  }
});

test("circuit opens, half-open probe closes and DLQ can replay", async () => {
  const receiver = await startReceiver();
  let fail = true;
  receiver.setHandler(() => ({ status: fail ? 503 : 200 }));

  const engine = await makeEngine(receiver, {
    failureThreshold: 3,
    circuitCooldownMs: 80,
    maxAttempts: 20,
    baseRetryDelayMs: 20,
  });

  try {
    const first = await enqueue(engine, "circuit-1");
    await waitUntil(() => engine.getCircuitState("ep") === "OPEN");

    fail = false;
    await waitUntil(() => {
      const record = engine.getDelivery(first.deliveryId);
      return record?.status === "DELIVERED" ? record : undefined;
    }, 5000);
    assert.equal(engine.getCircuitState("ep"), "CLOSED");

    receiver.setHandler(() => ({ status: 400 }));
    const dead = await enqueue(engine, "permanent-400");
    const deadRecord = await waitUntil(() => {
      const record = engine.getDelivery(dead.deliveryId);
      return record?.status === "DEAD_LETTER" ? record : undefined;
    });

    await assert.rejects(() => engine.replayDeadLetter(first.deliveryId));
    receiver.setHandler(() => ({ status: 200 }));
    const replayed = await engine.replayDeadLetter(deadRecord.deliveryId);
    assert.equal(replayed.status, "PENDING");
    const delivered = await waitUntil(() => {
      const record = engine.getDelivery(deadRecord.deliveryId);
      return record?.status === "DELIVERED" ? record : undefined;
    });
    assert.equal(delivered.attempts, 1);
  } finally {
    await engine.shutdown(3000);
    await receiver.close();
  }
});

test("state file restores dedup, DLQ and interrupted in-flight work", async () => {
  const directory = await mkdtemp(path.join(os.tmpdir(), "webhook-state-"));
  const stateFile = path.join(directory, "state.json");
  const receiver = await startReceiver();

  try {
    receiver.setHandler((body) => {
      const eventId = JSON.parse(body).eventId;
      if (eventId === "dead") return { status: 400 };
      if (eventId === "slow") return { status: 200, delayMs: 500 };
      return { status: 200 };
    });

    const first = new WebhookEngine({ stateFile });
    first.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
    await first.start();

    const delivered = await enqueue(first, "delivered");
    await waitUntil(
      () => first.getDelivery(delivered.deliveryId)?.status === "DELIVERED",
    );
    const dead = await enqueue(first, "dead");
    await waitUntil(() => first.getDelivery(dead.deliveryId)?.status === "DEAD_LETTER");
    const slow = await enqueue(first, "slow");
    await sleep(30);
    await first.shutdown(20);

    const second = new WebhookEngine({ stateFile });
    second.registerEndpoint({ id: "ep", url: receiver.url, secrets: ["s"] });
    await second.start();

    const deduped = await enqueue(second, "delivered");
    assert.equal(deduped.deduplicated, true);
    assert.equal(deduped.deliveryId, delivered.deliveryId);

    const deadLetters = second.listDeadLetters("ep");
    assert.equal(deadLetters.some((r) => r.eventId === "dead"), true);

    const recoveredSlow = second.getDelivery(slow.deliveryId);
    assert.ok(recoveredSlow);
    assert.ok(
      recoveredSlow.status === "PENDING" || recoveredSlow.status === "IN_FLIGHT",
      `unexpected recovered status: ${recoveredSlow.status}`,
    );
    await waitUntil(
      () => second.getDelivery(slow.deliveryId)?.status === "DELIVERED",
      5000,
    );

    await second.shutdown(3000);

    const deliveredRequests = receiver.requests.filter((r) =>
      r.body.includes('"eventId":"delivered"'),
    );
    assert.equal(deliveredRequests.length, 1);
  } finally {
    await receiver.close();
    await rm(directory, { recursive: true, force: true });
  }
});
