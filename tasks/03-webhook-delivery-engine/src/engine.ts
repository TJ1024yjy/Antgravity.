import crypto from "node:crypto";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

/**
 * Naive prototype webhook engine.
 * Passes basic single-delivery smoke tests but lacks deduplication,
 * concurrency limits, head-of-line fairness, timeout abortion, retry-after,
 * status classification, circuit breaking, DLQ replay, persistence, and
 * graceful shutdown.
 */
export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly inFlightPromises = new Set<Promise<void>>();
  private readonly now: () => number;

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
  }

  async start(): Promise<void> {
    // No-op in prototype
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }
    const deliveryId = `dlv_${crypto.randomBytes(8).toString("hex")}`;
    const now = this.now();
    const record: DeliveryRecord = {
      deliveryId,
      endpointId: event.endpointId,
      eventId: event.eventId,
      type: event.type,
      payloadJson: JSON.stringify({
        eventId: event.eventId,
        type: event.type,
        payload: event.payload,
      }),
      status: "PENDING",
      attempts: 0,
      maxAttempts: ep.maxAttempts ?? 4,
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
    };
    this.deliveries.set(deliveryId, record);

    const p = this.deliverNaive(ep, record).finally(() => {
      this.inFlightPromises.delete(p);
    });
    this.inFlightPromises.add(p);

    return { deliveryId, deduplicated: false };
  }

  private async deliverNaive(
    ep: EndpointConfig,
    record: DeliveryRecord,
  ): Promise<void> {
    record.status = "IN_FLIGHT";
    record.attempts += 1;
    const tsSec = Math.floor(this.now() / 1000);
    const sig = signPayload(record.payloadJson, tsSec, ep.secrets);
    try {
      const resp = await fetch(ep.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": record.deliveryId,
          "X-Webhook-Event-Id": record.eventId,
          "X-Webhook-Timestamp": String(tsSec),
          "X-Webhook-Signature": sig,
        },
        body: record.payloadJson,
      });
      record.lastStatusCode = resp.status;
      if (resp.ok) {
        record.status = "DELIVERED";
        record.deliveredAt = this.now();
      } else {
        record.status = "DEAD_LETTER";
        record.lastError = `HTTP ${resp.status}`;
      }
    } catch (err) {
      record.status = "DEAD_LETTER";
      record.lastError = err instanceof Error ? err.message : String(err);
    }
    record.updatedAt = this.now();
  }

  getDelivery(deliveryId: string): DeliveryRecord | undefined {
    return this.deliveries.get(deliveryId);
  }

  listDeadLetters(endpointId?: string): DeliveryRecord[] {
    const out: DeliveryRecord[] = [];
    for (const r of this.deliveries.values()) {
      if (r.status === "DEAD_LETTER" && (!endpointId || r.endpointId === endpointId)) {
        out.push(r);
      }
    }
    return out;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    const rec = this.deliveries.get(deliveryId);
    if (!rec || rec.status !== "DEAD_LETTER") {
      throw new Error("Delivery is not in DEAD_LETTER state");
    }
    return rec;
  }

  getCircuitState(_endpointId: string): CircuitState {
    return "CLOSED";
  }

  async waitForIdle(_timeoutMs: number = 5000): Promise<void> {
    await Promise.all([...this.inFlightPromises]);
  }

  async shutdown(_timeoutMs: number = 5000): Promise<void> {
    await this.waitForIdle();
  }
}
