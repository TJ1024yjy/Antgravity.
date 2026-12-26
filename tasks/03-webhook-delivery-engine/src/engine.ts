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

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

interface Circuit {
  state: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  probeInFlight: boolean;
}

interface EndpointRuntime {
  config: EndpointConfig;
  queue: string[];
  inFlight: number;
  circuit: Circuit;
}

interface PersistedState {
  version: number;
  deliveries: DeliveryRecord[];
  dedup: Array<[string, string]>;
}

type Classification = "success" | "retryable" | "fatal";

interface AttemptOutcome {
  classification: Classification;
  statusCode?: number;
  error?: string;
  retryAfterMs?: number;
}

/**
 * Reliable async webhook delivery engine (Node 22 stdlib only).
 *
 * - (endpointId, eventId) dedup; per-endpoint maxInFlight + global cap
 *   with head-of-line-blocking-free per-endpoint queues.
 * - AbortController timeout, status classification, exponential backoff
 *   or Retry-After, per-endpoint circuit breaker with HALF_OPEN probe.
 * - DLQ replay, atomic state-file persistence & restart recovery, and
 *   graceful shutdown.
 */
export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly runtimes = new Map<string, EndpointRuntime>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedup = new Map<string, string>();
  private readonly aborters = new Map<string, AbortController>();
  private readonly reqTimers = new Set<ReturnType<typeof setTimeout>>();
  private readonly now: () => number;
  private readonly globalMax: number;
  private readonly stateFile?: string;
  private readonly pollIntervalMs: number;

  private globalInFlight = 0;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private started = false;
  private stopping = false;
  private shutdownDone = false;

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.globalMax = options.globalMaxConcurrency ?? 10;
    this.stateFile = options.stateFile;
    this.pollIntervalMs = options.pollIntervalMs ?? 25;
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
    const existing = this.runtimes.get(config.id);
    if (existing) {
      existing.config = config;
    } else {
      this.runtimes.set(config.id, {
        config,
        queue: [],
        inFlight: 0,
        circuit: {
          state: "CLOSED",
          consecutiveFailures: 0,
          openUntil: 0,
          probeInFlight: false,
        },
      });
    }
  }

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;
    this.loadState();
    this.pollTimer = setInterval(() => this.pumpAll(), this.pollIntervalMs);
    // Do not keep the Node process alive just for the poll timer.
    if (typeof this.pollTimer.unref === "function") this.pollTimer.unref();
    this.pumpAll();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.stopping || this.shutdownDone) {
      throw new Error("Engine is shut down: refusing new events");
    }
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }
    const key = `${event.endpointId}::${event.eventId}`;
    const existingId = this.dedup.get(key);
    if (existingId !== undefined) {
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
    const rt = this.runtimes.get(event.endpointId);
    if (rt) rt.queue.push(deliveryId);
    this.saveState();
    // Dispatch on the next tick: the caller sees the fresh PENDING
    // record and scheduler state stays consistent.
    setImmediate(() => this.pumpEndpoint(event.endpointId));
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
    const rt = this.runtimes.get(rec.endpointId);
    if (!rt) {
      throw new Error(`Unknown endpoint: ${rec.endpointId}`);
    }
    const now = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = now;
    rec.updatedAt = now;
    rec.lastError = undefined;
    rt.queue.push(deliveryId);
    this.saveState();
    // Defer dispatch to the next tick so the returned record still
    // reflects the reset PENDING state to the caller.
    setImmediate(() => this.pumpEndpoint(rec.endpointId));
    return rec;
  }

  getCircuitState(endpointId: string): CircuitState {
    const rt = this.runtimes.get(endpointId);
    if (!rt) throw new Error(`Unknown endpoint: ${endpointId}`);
    const c = rt.circuit;
    if (c.state === "OPEN" && this.now() >= c.openUntil) {
      return "HALF_OPEN";
    }
    return c.state;
  }

  private isIdle(): boolean {
    if (this.globalInFlight > 0) return false;
    for (const rt of this.runtimes.values()) {
      for (const id of rt.queue) {
        const rec = this.deliveries.get(id);
        if (rec && (rec.status === "PENDING" || rec.status === "IN_FLIGHT")) {
          return false;
        }
      }
    }
    return true;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!this.isIdle()) {
      if (Date.now() >= deadline) {
        throw new Error(`waitForIdle: timed out after ${timeoutMs}ms`);
      }
      await sleep(Math.min(10, Math.max(1, timeoutMs / 20)));
    }
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.shutdownDone) return;
    this.stopping = true;
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    // Wait for in-flight requests to settle (up to timeoutMs).
    const deadline = Date.now() + timeoutMs;
    while (this.globalInFlight > 0 && Date.now() < deadline) {
      await sleep(5);
    }
    // Abort anything still in flight so it can be retried after restart.
    for (const controller of this.aborters.values()) {
      try {
        controller.abort();
      } catch {
        // ignore
      }
    }
    const abortDeadline = Date.now() + 2000;
    while (this.aborters.size > 0 && Date.now() < abortDeadline) {
      await sleep(5);
    }
    // Restore any still-incomplete records to PENDING for redelivery.
    for (const rec of this.deliveries.values()) {
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = this.now();
        rec.updatedAt = this.now();
      }
    }
    for (const t of this.reqTimers) clearTimeout(t);
    this.reqTimers.clear();
    this.shutdownDone = true;
    this.saveState();
  }

  // ---------------- scheduling ----------------

  private pumpAll(): void {
    for (const id of this.runtimes.keys()) {
      this.pumpEndpoint(id);
    }
  }

  private pumpEndpoint(endpointId: string): void {
    if (this.stopping || this.shutdownDone) return;
    const rt = this.runtimes.get(endpointId);
    if (!rt) return;
    const maxInFlight = rt.config.maxInFlight ?? 2;

    for (;;) {
      if (this.stopping || this.shutdownDone) return;
      if (rt.inFlight >= maxInFlight) return;
      if (this.globalInFlight >= this.globalMax) return;

      const now = this.now();
      const circuit = rt.circuit;

      if (circuit.state === "OPEN") {
        if (now < circuit.openUntil) {
          return; // wait out cooldown; poll will re-pump
        }
        circuit.state = "HALF_OPEN";
        circuit.probeInFlight = false;
      }
      if (circuit.state === "HALF_OPEN" && circuit.probeInFlight) {
        return; // only one probe at a time
      }

      // First eligible record (FIFO order, ready to run now).
      let idx = -1;
      for (let i = 0; i < rt.queue.length; i++) {
        const rec = this.deliveries.get(rt.queue[i]);
        if (rec && rec.status === "PENDING" && rec.nextAttemptAt <= now) {
          idx = i;
          break;
        }
      }
      if (idx === -1) {
        return; // nothing ready; poll re-pumps when time advances
      }
      const deliveryId = rt.queue.splice(idx, 1)[0];
      const isProbe = circuit.state === "HALF_OPEN";
      this.dispatch(deliveryId, rt, isProbe);
      if (isProbe) return; // single probe while HALF_OPEN
    }
  }

  private dispatch(deliveryId: string, rt: EndpointRuntime, isProbe: boolean): void {
    const rec = this.deliveries.get(deliveryId);
    if (!rec) return;
    const ep = rt.config;
    const now = this.now();
    rec.status = "IN_FLIGHT";
    rec.attempts += 1;
    rec.updatedAt = now;
    rt.inFlight += 1;
    this.globalInFlight += 1;
    if (isProbe) rt.circuit.probeInFlight = true;

    const controller = new AbortController();
    this.aborters.set(deliveryId, controller);
    const timeoutMs = ep.timeoutMs ?? 2000;
    const timer = setTimeout(() => {
      try {
        controller.abort();
      } catch {
        // ignore
      }
    }, timeoutMs);
    this.reqTimers.add(timer);

    const tsSec = Math.floor(this.now() / 1000);
    let signature: string;
    try {
      signature = signPayload(rec.payloadJson, tsSec, ep.secrets);
    } catch (err) {
      clearTimeout(timer);
      this.reqTimers.delete(timer);
      this.aborters.delete(deliveryId);
      rt.inFlight -= 1;
      this.globalInFlight -= 1;
      if (isProbe) rt.circuit.probeInFlight = false;
      rec.status = "DEAD_LETTER";
      rec.lastError = err instanceof Error ? err.message : String(err);
      rec.updatedAt = this.now();
      this.saveState();
      return;
    }

    const startedAt = this.now();
    fetch(ep.url, {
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
    })
      .then(async (resp) => {
        let retryAfterMs: number | undefined;
        const ra = resp.headers.get("retry-after");
        if (ra !== null) {
          const secs = Number(ra);
          if (Number.isInteger(secs) && secs >= 0) {
            retryAfterMs = secs * 1000;
          }
        }
        // Drain body to free the socket.
        try {
          await resp.arrayBuffer();
        } catch {
          // ignore
        }
        let classification: Classification;
        if (resp.status >= 200 && resp.status < 300) {
          classification = "success";
        } else if (resp.status >= 400 && resp.status < 500) {
          classification =
            resp.status === 408 || resp.status === 429 ? "retryable" : "fatal";
        } else {
          classification = "retryable";
        }
        return {
          classification,
          statusCode: resp.status,
          retryAfterMs,
        } satisfies AttemptOutcome;
      })
      .catch((err: unknown): AttemptOutcome => {
        return {
          classification: "retryable",
          error: err instanceof Error ? err.message : String(err),
        };
      })
      .then((outcome) => {
        clearTimeout(timer);
        this.reqTimers.delete(timer);
        this.aborters.delete(deliveryId);
        rt.inFlight -= 1;
        this.globalInFlight -= 1;
        this.handleOutcome(rec, rt, outcome, isProbe, startedAt);
      });
  }

  private handleOutcome(
    rec: DeliveryRecord,
    rt: EndpointRuntime,
    outcome: AttemptOutcome,
    isProbe: boolean,
    startedAt: number,
  ): void {
    const circuit = rt.circuit;
    const now = this.now();
    rec.updatedAt = now;
    if (outcome.statusCode !== undefined) {
      rec.lastStatusCode = outcome.statusCode;
    }

    if (outcome.classification === "success") {
      rec.status = "DELIVERED";
      rec.deliveredAt = now;
      rec.lastError = undefined;
      circuit.consecutiveFailures = 0;
      if (isProbe) {
        circuit.state = "CLOSED";
        circuit.probeInFlight = false;
      }
      this.saveState();
    } else if (outcome.classification === "fatal") {
      // Non-retryable 4xx: straight to DLQ, no retry, circuit untouched.
      rec.status = "DEAD_LETTER";
      rec.lastError = outcome.error ?? `HTTP ${outcome.statusCode}`;
      if (isProbe) {
        // The endpoint answered, so it is reachable: close the circuit.
        circuit.state = "CLOSED";
        circuit.consecutiveFailures = 0;
        circuit.probeInFlight = false;
      }
      this.saveState();
    } else {
      // Retryable failure (5xx, 408, 429, network error, timeout).
      circuit.consecutiveFailures += 1;
      if (this.stopping || this.shutdownDone) {
        // Graceful shutdown path: park for redelivery after restart.
        rec.status = "PENDING";
        rec.nextAttemptAt = now;
        rec.lastError = outcome.error ?? `HTTP ${outcome.statusCode}`;
        if (isProbe) {
          circuit.probeInFlight = false;
        }
        return;
      }
      if (rec.attempts >= rec.maxAttempts) {
        rec.status = "DEAD_LETTER";
        rec.lastError = outcome.error ?? `HTTP ${outcome.statusCode}`;
        if (isProbe) {
          circuit.state = "OPEN";
          circuit.openUntil = now + (rt.config.circuitCooldownMs ?? 300);
          circuit.probeInFlight = false;
        }
      } else {
        rec.status = "PENDING";
        rec.lastError = outcome.error ?? `HTTP ${outcome.statusCode}`;
        const base = rt.config.baseRetryDelayMs ?? 50;
        const delay =
          outcome.retryAfterMs ?? base * Math.pow(2, rec.attempts - 1);
        rec.nextAttemptAt = now + delay;
        rt.queue.push(rec.deliveryId);
        if (isProbe) {
          // Probe failed: immediately reopen with a fresh cooldown.
          circuit.state = "OPEN";
          circuit.openUntil = now + (rt.config.circuitCooldownMs ?? 300);
          circuit.probeInFlight = false;
        } else if (
          circuit.state === "CLOSED" &&
          circuit.consecutiveFailures >= (rt.config.failureThreshold ?? 3)
        ) {
          circuit.state = "OPEN";
          circuit.openUntil = now + (rt.config.circuitCooldownMs ?? 300);
        }
      }
      this.saveState();
    }
    void startedAt;
    this.pumpAll();
  }

  // ---------------- persistence ----------------

  private saveState(): void {
    if (!this.stateFile) return;
    const state: PersistedState = {
      version: 1,
      deliveries: [...this.deliveries.values()],
      dedup: [...this.dedup.entries()],
    };
    try {
      const tmp = `${this.stateFile}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(state), "utf8");
      fs.renameSync(tmp, this.stateFile);
    } catch {
      // Persistence must never crash delivery; best effort.
    }
  }

  private loadState(): void {
    if (!this.stateFile || !fs.existsSync(this.stateFile)) return;
    let state: PersistedState;
    try {
      state = JSON.parse(fs.readFileSync(this.stateFile, "utf8")) as PersistedState;
    } catch {
      return; // unreadable state file: start fresh
    }
    const now = this.now();
    for (const rec of state.deliveries ?? []) {
      if (rec.status === "IN_FLIGHT") {
        // Interrupted mid-flight at last shutdown: redeliver.
        rec.status = "PENDING";
        rec.nextAttemptAt = now;
        rec.updatedAt = now;
      }
      this.deliveries.set(rec.deliveryId, rec);
      if (rec.status === "PENDING") {
        const rt = this.runtimes.get(rec.endpointId);
        if (rt) rt.queue.push(rec.deliveryId);
      }
    }
    for (const [k, v] of state.dedup ?? []) {
      this.dedup.set(k, v);
    }
  }
}
