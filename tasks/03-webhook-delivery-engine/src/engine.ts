import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

interface CircuitInfo {
  state: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  probeInFlight: boolean;
}

interface PersistedState {
  deliveries: DeliveryRecord[];
  dedup: Array<[string, string]>;
  circuits: Array<[string, CircuitInfo]>;
}

interface IdleWaiter {
  resolve: () => void;
  timer: NodeJS.Timeout;
}

function parseRetryAfter(value: string | null): number | undefined {
  if (value === null) return undefined;
  const trimmed = value.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  return Number(trimmed) * 1000;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedup = new Map<string, string>();
  private readonly circuits = new Map<string, CircuitInfo>();
  private readonly endpointInFlight = new Map<string, number>();
  private readonly activeFetches = new Map<string, AbortController>();
  private readonly deliveryPromises = new Set<Promise<void>>();
  private readonly idleWaiters = new Set<IdleWaiter>();
  private readonly now: () => number;
  private readonly globalMaxConcurrency: number;
  private readonly stateFile?: string;
  private readonly pollIntervalMs: number;

  private globalInFlight = 0;
  private timer: NodeJS.Timeout | null = null;
  private started = false;
  private shuttingDown = false;
  private persistCounter = 0;

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.globalMaxConcurrency = Math.max(1, options.globalMaxConcurrency ?? 10);
    this.stateFile = options.stateFile;
    this.pollIntervalMs = Math.max(1, options.pollIntervalMs ?? 10);
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
  }

  async start(): Promise<void> {
    this.shuttingDown = false;
    this.started = true;
    if (this.stateFile) {
      this._loadState();
    }
    this._tick();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.shuttingDown) {
      throw new Error("Engine has been shut down");
    }
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }
    const key = this._dedupKey(event.endpointId, event.eventId);
    const existingId = this.dedup.get(key);
    if (existingId !== undefined && this.deliveries.has(existingId)) {
      return { deliveryId: existingId, deduplicated: true };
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
    this._persist();
    this._tick();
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
    const now = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = now;
    rec.updatedAt = now;
    rec.lastError = undefined;
    rec.deliveredAt = undefined;
    rec.lastStatusCode = undefined;
    const snapshot: DeliveryRecord = { ...rec };
    this._persist();
    this._tick();
    return snapshot;
  }

  getCircuitState(endpointId: string): CircuitState {
    return this._getCircuit(endpointId).state;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    if (this._isIdle()) return;
    await new Promise<void>((resolve) => {
      const waiter: IdleWaiter = {
        resolve,
        timer: setTimeout(() => {
          this.idleWaiters.delete(waiter);
          resolve();
        }, timeoutMs),
      };
      this.idleWaiters.add(waiter);
    });
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    this.shuttingDown = true;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const deadline = Date.now() + timeoutMs;
    while (this.deliveryPromises.size > 0 && Date.now() < deadline) {
      await Promise.race([
        Promise.allSettled([...this.deliveryPromises]),
        sleep(Math.min(20, Math.max(1, deadline - Date.now()))),
      ]);
    }
    for (const [deliveryId, controller] of this.activeFetches) {
      controller.abort(new Error("shutdown"));
      const rec = this.deliveries.get(deliveryId);
      if (rec && rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = this.now();
        rec.updatedAt = this.now();
        rec.lastError = "aborted by shutdown";
      }
    }
    // Allow abort handlers in _deliver to finish their cleanup.
    if (this.globalInFlight > 0) {
      await sleep(5);
    }
    for (const circuit of this.circuits.values()) {
      circuit.probeInFlight = false;
    }
    this._persist();
    this._resolveIdleWaiters();
  }

  private _dedupKey(endpointId: string, eventId: string): string {
    return JSON.stringify([endpointId, eventId]);
  }

  private _getCircuit(endpointId: string): CircuitInfo {
    let circuit = this.circuits.get(endpointId);
    if (!circuit) {
      circuit = { state: "CLOSED", consecutiveFailures: 0, openUntil: 0, probeInFlight: false };
      this.circuits.set(endpointId, circuit);
    }
    if (circuit.state === "OPEN" && this.now() >= circuit.openUntil) {
      circuit.state = "HALF_OPEN";
      circuit.probeInFlight = false;
    }
    return circuit;
  }

  private _isIdle(): boolean {
    if (this.globalInFlight > 0) return false;
    for (const r of this.deliveries.values()) {
      if (r.status === "PENDING" || r.status === "IN_FLIGHT") return false;
    }
    return true;
  }

  private _resolveIdleWaiters(): void {
    if (!this._isIdle()) return;
    for (const waiter of this.idleWaiters) {
      clearTimeout(waiter.timer);
      waiter.resolve();
    }
    this.idleWaiters.clear();
  }

  private _tick(): void {
    if (!this.started || this.shuttingDown) return;
    this._dispatch();
    this._armTimer();
    this._resolveIdleWaiters();
  }

  private _dispatch(): void {
    const now = this.now();
    const byEndpoint = new Map<string, DeliveryRecord[]>();
    for (const rec of this.deliveries.values()) {
      if (rec.status !== "PENDING" || !this.endpoints.has(rec.endpointId)) continue;
      const list = byEndpoint.get(rec.endpointId) ?? [];
      list.push(rec);
      byEndpoint.set(rec.endpointId, list);
    }
    for (const list of byEndpoint.values()) {
      list.sort((a, b) => a.nextAttemptAt - b.nextAttemptAt || a.createdAt - b.createdAt);
    }

    // Endpoints with the earliest ready work go first; per-endpoint and global
    // caps prevent a slow endpoint from blocking unrelated endpoints.
    let endpointIds = [...byEndpoint.keys()].sort(
      (a, b) => (byEndpoint.get(a)![0]?.nextAttemptAt ?? 0) - (byEndpoint.get(b)![0]?.nextAttemptAt ?? 0),
    );

    let progress = true;
    while (progress) {
      progress = false;
      for (const endpointId of endpointIds) {
        if (this.globalInFlight >= this.globalMaxConcurrency) break;
        const ep = this.endpoints.get(endpointId);
        if (!ep) continue;
        const maxInFlight = Math.max(1, ep.maxInFlight ?? 2);
        const inFlight = this.endpointInFlight.get(endpointId) ?? 0;
        if (inFlight >= maxInFlight) continue;

        const circuit = this._getCircuit(endpointId);
        if (circuit.state === "OPEN") continue;
        if (circuit.state === "HALF_OPEN" && (circuit.probeInFlight || inFlight > 0)) {
          continue;
        }

        const pending = byEndpoint.get(endpointId)!;
        const idx = pending.findIndex((r) => r.nextAttemptAt <= now);
        if (idx < 0) continue;
        const rec = pending.splice(idx, 1)[0];
        const isProbe = circuit.state === "HALF_OPEN";
        if (isProbe) circuit.probeInFlight = true;
        rec.status = "IN_FLIGHT";
        rec.attempts += 1;
        rec.updatedAt = now;
        this.globalInFlight += 1;
        this.endpointInFlight.set(endpointId, inFlight + 1);
        this._persist();
        const promise = this._deliver(ep, rec, isProbe).finally(() => {
          this.deliveryPromises.delete(promise);
        });
        this.deliveryPromises.add(promise);
        progress = true;
      }
      endpointIds = endpointIds.filter((id) => (byEndpoint.get(id)?.length ?? 0) > 0);
    }
  }

  private _armTimer(): void {
    if (this.timer !== null) return;
    const now = this.now();
    let minDelay = Infinity;
    for (const rec of this.deliveries.values()) {
      if (rec.status !== "PENDING" || !this.endpoints.has(rec.endpointId)) continue;
      const circuit = this._getCircuit(rec.endpointId);
      const wakeAt = circuit.state === "OPEN" ? Math.max(rec.nextAttemptAt, circuit.openUntil) : rec.nextAttemptAt;
      minDelay = Math.min(minDelay, Math.max(1, wakeAt - now));
    }
    if (minDelay === Infinity) return;
    const delay = Math.min(minDelay, this.pollIntervalMs);
    this.timer = setTimeout(() => {
      this.timer = null;
      this._tick();
    }, delay);
  }

  private async _deliver(
    ep: EndpointConfig,
    rec: DeliveryRecord,
    isProbe: boolean,
  ): Promise<void> {
    const controller = new AbortController();
    this.activeFetches.set(rec.deliveryId, controller);
    const timeoutMs = ep.timeoutMs ?? 2000;
    const abortTimer = setTimeout(() => controller.abort(new Error("request timeout")), timeoutMs);
    const tsSec = Math.floor(this.now() / 1000);

    let statusCode: number | undefined;
    let failureReason = "";
    let retryAfterMs: number | undefined;
    let delivered = false;
    let nonRetryable = false;

    try {
      const signature = signPayload(rec.payloadJson, tsSec, ep.secrets);
      const resp = await fetch(ep.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": rec.deliveryId,
          "X-Webhook-Event-Id": rec.eventId,
          "X-Webhook-Timestamp": String(tsSec),
          "X-Webhook-Signature": signature,
        },
        body: rec.payloadJson,
        signal: controller.signal,
      });
      statusCode = resp.status;
      await resp.body?.cancel().catch(() => undefined);
      if (statusCode >= 200 && statusCode <= 299) {
        delivered = true;
      } else if (
        statusCode >= 400 &&
        statusCode <= 499 &&
        statusCode !== 408 &&
        statusCode !== 429
      ) {
        nonRetryable = true;
        failureReason = `HTTP ${statusCode}`;
      } else {
        failureReason = `HTTP ${statusCode}`;
        retryAfterMs = parseRetryAfter(resp.headers.get("retry-after"));
      }
    } catch (err) {
      failureReason = controller.signal.aborted
        ? "request timeout"
        : err instanceof Error
          ? err.message
          : String(err);
    } finally {
      clearTimeout(abortTimer);
    }

    const now = this.now();
    rec.lastStatusCode = statusCode;
    rec.updatedAt = now;
    const circuit = this._getCircuit(ep.id);

    if (this.shuttingDown && controller.signal.aborted) {
      rec.status = "PENDING";
      rec.nextAttemptAt = now;
      rec.lastError = "aborted by shutdown";
      circuit.probeInFlight = false;
    } else if (delivered) {
      rec.status = "DELIVERED";
      rec.deliveredAt = now;
      rec.lastError = undefined;
      circuit.state = "CLOSED";
      circuit.consecutiveFailures = 0;
      circuit.probeInFlight = false;
    } else if (nonRetryable) {
      rec.status = "DEAD_LETTER";
      rec.lastError = failureReason;
      circuit.state = "CLOSED";
      circuit.consecutiveFailures = 0;
      circuit.probeInFlight = false;
    } else {
      const threshold = ep.failureThreshold ?? 3;
      const cooldownMs = ep.circuitCooldownMs ?? 300;
      circuit.consecutiveFailures += 1;
      if (
        isProbe ||
        circuit.state === "HALF_OPEN" ||
        (circuit.state === "CLOSED" && circuit.consecutiveFailures >= threshold)
      ) {
        circuit.state = "OPEN";
        circuit.openUntil = now + cooldownMs;
        circuit.consecutiveFailures = 0;
      }
      circuit.probeInFlight = false;

      if (rec.attempts >= rec.maxAttempts) {
        rec.status = "DEAD_LETTER";
        rec.lastError = failureReason;
      } else {
        const baseDelay = ep.baseRetryDelayMs ?? 50;
        const delay = retryAfterMs ?? baseDelay * 2 ** (rec.attempts - 1);
        rec.status = "PENDING";
        rec.nextAttemptAt = now + delay;
        rec.lastError = failureReason;
      }
    }

    this.globalInFlight -= 1;
    this.endpointInFlight.set(ep.id, Math.max(0, (this.endpointInFlight.get(ep.id) ?? 0) - 1));
    this.activeFetches.delete(rec.deliveryId);
    this._persist();
    if (this.started && !this.shuttingDown) {
      this._tick();
    } else {
      this._resolveIdleWaiters();
    }
  }

  private _persist(): void {
    if (!this.stateFile) return;
    const state: PersistedState = {
      deliveries: [...this.deliveries.values()],
      dedup: [...this.dedup.entries()],
      circuits: [...this.circuits.entries()],
    };
    const dir = path.dirname(this.stateFile);
    if (dir && dir !== ".") {
      fs.mkdirSync(dir, { recursive: true });
    }
    const tmp = `${this.stateFile}.tmp.${process.pid}.${this.persistCounter++}`;
    fs.writeFileSync(tmp, JSON.stringify(state), "utf8");
    fs.renameSync(tmp, this.stateFile);
  }

  private _loadState(): void {
    if (!this.stateFile || !fs.existsSync(this.stateFile)) return;
    const raw = fs.readFileSync(this.stateFile, "utf8");
    const state = JSON.parse(raw) as PersistedState;
    const now = this.now();
    this.deliveries.clear();
    this.dedup.clear();
    this.circuits.clear();
    for (const rec of state.deliveries ?? []) {
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = now;
        rec.updatedAt = now;
      }
      this.deliveries.set(rec.deliveryId, rec);
    }
    for (const [key, deliveryId] of state.dedup ?? []) {
      if (this.deliveries.has(deliveryId)) {
        this.dedup.set(key, deliveryId);
      }
    }
    for (const [endpointId, circuit] of state.circuits ?? []) {
      circuit.probeInFlight = false;
      this.circuits.set(endpointId, circuit);
    }
  }
}
