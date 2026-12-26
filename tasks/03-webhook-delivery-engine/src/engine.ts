import crypto from "node:crypto";
import fs from "node:fs";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

interface EndpointRuntime {
  inFlight: number;
  consecutiveFailures: number;
  circuit: CircuitState;
  openUntil: number;
  probeInFlight: boolean;
}

interface AttemptContext {
  record: DeliveryRecord;
  ep: EndpointConfig;
  controller: AbortController;
  timer: ReturnType<typeof setTimeout> | undefined;
  timedOut: boolean;
  abortedForShutdown: boolean;
  wasProbe: boolean;
}

function dedupKey(endpointId: string, eventId: string): string {
  return `${endpointId}\u0000${eventId}`;
}

/**
 * Reliable async webhook delivery engine with per-endpoint concurrency,
 * fair scheduling, timeout abortion, retry classification, circuit breaking,
 * dead-letter replay, atomic persistence and graceful shutdown.
 */
export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly runtime = new Map<string, EndpointRuntime>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedup = new Map<string, string>();
  private readonly attemptsInFlight = new Set<AttemptContext>();
  private readonly now: () => number;
  private readonly globalMaxConcurrency: number;
  private readonly stateFile: string | undefined;
  private readonly pollIntervalMs: number;
  private pollTimer: ReturnType<typeof setInterval> | undefined;
  private stopping = false;
  private rrIndex = 0;

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.globalMaxConcurrency = options.globalMaxConcurrency ?? 10;
    this.stateFile = options.stateFile;
    this.pollIntervalMs = options.pollIntervalMs ?? 5;
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
    if (!this.runtime.has(config.id)) {
      this.runtime.set(config.id, {
        inFlight: 0,
        consecutiveFailures: 0,
        circuit: "CLOSED",
        openUntil: 0,
        probeInFlight: false,
      });
    }
  }

  async start(): Promise<void> {
    this.loadState();
    if (this.pollTimer === undefined && !this.stopping) {
      this.pollTimer = setInterval(() => this.pump(), this.pollIntervalMs);
    }
    this.pump();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.stopping) {
      throw new Error("Engine is shut down; enqueue rejected");
    }
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }
    const key = dedupKey(event.endpointId, event.eventId);
    const existing = this.dedup.get(key);
    if (existing !== undefined) {
      return { deliveryId: existing, deduplicated: true };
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
    this.dedup.set(key, deliveryId);
    this.persist();
    this.pump();
    return { deliveryId, deduplicated: false };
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
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = this.now();
    delete rec.lastError;
    rec.updatedAt = this.now();
    this.persist();
    // Dispatch happens on the next scheduler tick so callers observe the
    // reset PENDING record as returned.
    return rec;
  }

  getCircuitState(endpointId: string): CircuitState {
    const rt = this.runtime.get(endpointId);
    if (!rt) return "CLOSED";
    this.normalizeCircuit(rt, this.now());
    return rt.circuit;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      if (this.isIdle()) return;
      if (Date.now() >= deadline) {
        throw new Error("waitForIdle: timed out");
      }
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;
    if (this.pollTimer !== undefined) {
      clearInterval(this.pollTimer);
      this.pollTimer = undefined;
    }
    const deadline = Date.now() + timeoutMs;
    while (this.attemptsInFlight.size > 0 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 10));
    }
    // Abort whatever is still in flight; records go back to PENDING.
    for (const ctx of [...this.attemptsInFlight]) {
      ctx.abortedForShutdown = true;
      if (ctx.timer !== undefined) clearTimeout(ctx.timer);
      ctx.controller.abort();
    }
    // Let the abort handlers settle.
    const settleDeadline = Date.now() + 500;
    while (this.attemptsInFlight.size > 0 && Date.now() < settleDeadline) {
      await new Promise((r) => setTimeout(r, 5));
    }
    for (const ctx of this.attemptsInFlight) {
      if (ctx.timer !== undefined) clearTimeout(ctx.timer);
      if (ctx.record.status === "IN_FLIGHT") {
        ctx.record.status = "PENDING";
        ctx.record.nextAttemptAt = this.now();
      }
    }
    this.attemptsInFlight.clear();
    this.persist();
  }

  // ---- internals ----

  private isIdle(): boolean {
    for (const r of this.deliveries.values()) {
      if (r.status === "PENDING" || r.status === "IN_FLIGHT") return false;
    }
    return true;
  }

  private normalizeCircuit(rt: EndpointRuntime, now: number): void {
    if (rt.circuit === "OPEN" && now >= rt.openUntil) {
      rt.circuit = "HALF_OPEN";
    }
  }

  private pump(): void {
    if (this.stopping) return;
    const now = this.now();
    const eps = [...this.endpoints.values()];
    if (eps.length === 0) return;
    for (let i = 0; i < eps.length; i++) {
      const ep = eps[(this.rrIndex + i) % eps.length];
      this.dispatchFor(ep, now);
    }
    this.rrIndex = (this.rrIndex + 1) % eps.length;
  }

  private dispatchFor(ep: EndpointConfig, now: number): void {
    const rt = this.runtime.get(ep.id);
    if (!rt) return;
    this.normalizeCircuit(rt, now);
    if (rt.circuit === "OPEN") return; // cooling down: tasks wait, no attempts burned
    const maxInFlight = ep.maxInFlight ?? 2;
    let capacity = Math.min(
      maxInFlight - rt.inFlight,
      this.globalMaxConcurrency - this.totalInFlight(),
    );
    if (rt.circuit === "HALF_OPEN") {
      if (rt.probeInFlight) return;
      capacity = Math.min(capacity, 1);
    }
    if (capacity <= 0) return;

    const eligible: DeliveryRecord[] = [];
    for (const r of this.deliveries.values()) {
      if (
        r.endpointId === ep.id &&
        r.status === "PENDING" &&
        r.nextAttemptAt <= now
      ) {
        eligible.push(r);
      }
    }
    eligible.sort(
      (a, b) => a.nextAttemptAt - b.nextAttemptAt || a.createdAt - b.createdAt,
    );
    for (const r of eligible.slice(0, capacity)) {
      this.dispatch(ep, rt, r);
    }
  }

  private totalInFlight(): number {
    let n = 0;
    for (const rt of this.runtime.values()) n += rt.inFlight;
    return n;
  }

  private dispatch(ep: EndpointConfig, rt: EndpointRuntime, record: DeliveryRecord): void {
    const wasProbe = rt.circuit === "HALF_OPEN";
    if (wasProbe) rt.probeInFlight = true;
    rt.inFlight += 1;
    record.status = "IN_FLIGHT";
    record.attempts += 1;
    record.updatedAt = this.now();

    const controller = new AbortController();
    const ctx: AttemptContext = {
      record,
      ep,
      controller,
      timer: undefined,
      timedOut: false,
      abortedForShutdown: false,
      wasProbe,
    };
    const timeoutMs = ep.timeoutMs ?? 2000;
    ctx.timer = setTimeout(() => {
      ctx.timedOut = true;
      controller.abort();
    }, timeoutMs);
    this.attemptsInFlight.add(ctx);
    this.persist();
    void this.performAttempt(ctx, rt);
  }

  private async performAttempt(ctx: AttemptContext, rt: EndpointRuntime): Promise<void> {
    const { record, ep } = ctx;
    let statusCode: number | undefined;
    let retryAfterSec: number | undefined;
    let networkError: string | undefined;
    try {
      const tsSec = Math.floor(this.now() / 1000);
      const sig = signPayload(record.payloadJson, tsSec, ep.secrets);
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
        signal: controllerSignal(ctx),
      });
      statusCode = resp.status;
      const ra = resp.headers.get("retry-after");
      if (ra !== null && /^\d+$/.test(ra.trim())) {
        retryAfterSec = Number(ra.trim());
      }
      // Release the connection without waiting for the body.
      try {
        await resp.body?.cancel();
      } catch {
        // ignore
      }
    } catch (err) {
      networkError = ctx.timedOut
        ? "request timed out"
        : err instanceof Error
          ? err.message
          : String(err);
    } finally {
      if (ctx.timer !== undefined) clearTimeout(ctx.timer);
    }

    rt.inFlight -= 1;
    if (ctx.wasProbe) rt.probeInFlight = false;
    this.attemptsInFlight.delete(ctx);
    const now = this.now();
    record.updatedAt = now;
    if (statusCode !== undefined) record.lastStatusCode = statusCode;

    if (ctx.abortedForShutdown) {
      // Graceful-shutdown abortion: restore for redelivery after restart.
      record.status = "PENDING";
      record.nextAttemptAt = now;
      this.persist();
      return;
    }

    if (statusCode !== undefined && statusCode >= 200 && statusCode <= 299) {
      record.status = "DELIVERED";
      record.deliveredAt = now;
      delete record.lastError;
      rt.consecutiveFailures = 0;
      rt.circuit = "CLOSED";
      rt.openUntil = 0;
    } else if (
      statusCode !== undefined &&
      statusCode >= 400 &&
      statusCode <= 499 &&
      statusCode !== 408 &&
      statusCode !== 429
    ) {
      // Non-retryable client error: straight to DLQ, no retry, no circuit hit.
      record.status = "DEAD_LETTER";
      record.lastError = `HTTP ${statusCode}`;
      // The endpoint answered, so a half-open probe proved reachability.
      if (ctx.wasProbe) {
        rt.circuit = "CLOSED";
        rt.consecutiveFailures = 0;
        rt.openUntil = 0;
      }
    } else {
      // Retryable failure: 5xx / 408 / 429 / network error / timeout.
      record.lastError =
        statusCode !== undefined ? `HTTP ${statusCode}` : (networkError ?? "network error");
      rt.consecutiveFailures += 1;
      const threshold = ep.failureThreshold ?? 3;
      const cooldown = ep.circuitCooldownMs ?? 300;
      if (ctx.wasProbe) {
        rt.circuit = "OPEN";
        rt.openUntil = now + cooldown;
      } else if (rt.consecutiveFailures >= threshold) {
        rt.circuit = "OPEN";
        rt.openUntil = now + cooldown;
      }
      if (record.attempts >= record.maxAttempts) {
        record.status = "DEAD_LETTER";
      } else {
        record.status = "PENDING";
        const base = ep.baseRetryDelayMs ?? 50;
        const delay =
          retryAfterSec !== undefined
            ? retryAfterSec * 1000
            : base * Math.pow(2, record.attempts - 1);
        record.nextAttemptAt = now + delay;
      }
    }
    this.persist();
    this.pump();
  }

  private persist(): void {
    if (!this.stateFile) return;
    const data = JSON.stringify({
      version: 1,
      deliveries: [...this.deliveries.values()],
    });
    const tmp = `${this.stateFile}.tmp`;
    try {
      fs.writeFileSync(tmp, data, "utf8");
      fs.renameSync(tmp, this.stateFile);
    } catch {
      // Persistence must never crash the delivery loop.
    }
  }

  private loadState(): void {
    if (!this.stateFile) return;
    let raw: string;
    try {
      raw = fs.readFileSync(this.stateFile, "utf8");
    } catch {
      return; // no prior state
    }
    try {
      const parsed = JSON.parse(raw) as { deliveries?: DeliveryRecord[] };
      const now = this.now();
      for (const r of parsed.deliveries ?? []) {
        if (r.status === "IN_FLIGHT") {
          r.status = "PENDING";
          r.nextAttemptAt = now;
        }
        this.deliveries.set(r.deliveryId, r);
        this.dedup.set(dedupKey(r.endpointId, r.eventId), r.deliveryId);
      }
    } catch {
      // Corrupt state file: start fresh rather than crashing.
    }
  }
}

function controllerSignal(ctx: AttemptContext): AbortSignal {
  return ctx.controller.signal;
}