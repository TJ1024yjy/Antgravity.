import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { WebhookEngine } from "../src/engine.ts";
import { verifySignature } from "../src/signer.ts";

function startMockReceiver() {
  const received: Array<{ headers: http.IncomingHttpHeaders; body: string }> = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk;
    });
    req.on("end", () => {
      received.push({ headers: req.headers, body });
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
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
        url: `http://127.0.0.1:${port}/webhook`,
        received,
        close: () => new Promise<void>((res) => server.close(() => res())),
      });
    });
  });
}

test("smoke: deliver single webhook with valid signature", async () => {
  const receiver = await startMockReceiver();
  const engine = new WebhookEngine();
  const secret = "whsec_smoke_test_123";

  engine.registerEndpoint({
    id: "ep-1",
    url: receiver.url,
    secrets: [secret],
  });

  await engine.start();
  try {
    const { deliveryId, deduplicated } = await engine.enqueue({
      endpointId: "ep-1",
      eventId: "evt_001",
      type: "order.paid",
      payload: { orderId: "ord_123", amount: 500 },
    });

    assert.equal(deduplicated, false);
    await engine.waitForIdle(5000);

    const rec = engine.getDelivery(deliveryId);
    assert.ok(rec);
    assert.equal(rec.status, "DELIVERED");
    assert.equal(rec.attempts, 1);
    assert.equal(receiver.received.length, 1);

    const sigHeader = String(receiver.received[0].headers["x-webhook-signature"] ?? "");
    assert.equal(
      verifySignature(receiver.received[0].body, sigHeader, [secret]),
      true,
    );
  } finally {
    await engine.shutdown(2000);
    await receiver.close();
  }
});
