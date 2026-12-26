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

interface EndpointRuntime {
  config: EndpointConfig;
  inFlight: number;
  circuitState: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  halfOpenProbeInFlight: boolean;
}

interface PersistedState {
  version: number;
  deliveries: DeliveryRecord[];
}

interface ActiveAttempt {
  controller: AbortController;
  abortedForShutdown: boolean;
}

interface IdleWaiter {
  resolve: () => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

const DEFAULT_GLOBAL_MAX_CONCURRENCY = 10;
const DEFAULT_MAX_IN_FLIGHT = 2;
const DEFAULT_TIMEOUT_MS = 2000;
const DEFAULT_MAX_ATTEMPTS = 4;
const DEFAULT_BASE_RETRY_DELAY_MS = 50;
const DEFAULT_FAILURE_THRESHOLD = 3;
const DEFAULT_CIRCUIT_COOLDOWN_MS = 300;

export class WebhookEngine {
  private readonly globalMaxConcurrency: number;
  private readonly stateFile: string | undefined;
  private readonly now: () => number;

  private readonly endpoints = new Map<string, EndpointRuntime>();
  private readonly endpointOrder: string[] = [];
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedupIndex = new Map<string, string>();
  private readonly activeAttempts = new Map<string, ActiveAttempt>();
  private readonly inFlightPromises = new Set<Promise<void>>();
  private readonly idleWaiters = new Set<IdleWaiter>();

  private globalInFlight = 0;
  private rrCursor = 0;
  private started = false;
  private isShutdown = false;
  private wakeTimer: ReturnType<typeof setTimeout> | null = null;
  private persistSeq = 0;

  constructor(options: EngineOptions = {}) {
    this.globalMaxConcurrency =
      options.globalMaxConcurrency ?? DEFAULT_GLOBAL_MAX_CONCURRENCY;
    this.stateFile = options.stateFile;
    this.now = options.now ?? (() => Date.now());
  }

  private dedupKey(endpointId: string, eventId: string): string {
    return `${endpointId}\0${eventId}`;
  }

  registerEndpoint(config: EndpointConfig): void {
    const existing = this.endpoints.get(config.id);
    if (existing) {
      existing.config = config;
      return;
    }
    this.endpoints.set(config.id, {
      config,
      inFlight: 0,
      circuitState: "CLOSED",
      consecutiveFailures: 0,
      openUntil: 0,
      halfOpenProbeInFlight: false,
    });
    this.endpointOrder.push(config.id);
  }

  async start(): Promise<void> {
    if (this.isShutdown) {
      throw new Error("WebhookEngine has been shut down");
    }
    if (!this.started) {
      this.loadState();
      this.started = true;
    }
    this.schedule();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.isShutdown) {
      throw new Error("WebhookEngine has been shut down");
    }
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }

    const dk = this.dedupKey(event.endpointId, event.eventId);
    const existingId = this.dedupIndex.get(dk);
    if (existingId !== undefined) {
      return { deliveryId: existingId, deduplicated: true };
    }

    const deliveryId = `dlv_${crypto.randomBytes(8).toString("hex")}`;
    const ts = this.now();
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
      maxAttempts: ep.config.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
      nextAttemptAt: ts,
      createdAt: ts,
      updatedAt: ts,
    };

    this.deliveries.set(deliveryId, record);
    this.dedupIndex.set(dk, deliveryId);
    this.persistState();
    this.schedule();

    return { deliveryId, deduplicated: false };
  }

  getDelivery(deliveryId: string): DeliveryRecord | undefined {
    const rec = this.deliveries.get(deliveryId);
    return rec ? { ...rec } : undefined;
  }

  listDeadLetters(endpointId?: string): DeliveryRecord[] {
    const out: DeliveryRecord[] = [];
    for (const r of this.deliveries.values()) {
      if (
        r.status === "DEAD_LETTER" &&
        (!endpointId || r.endpointId === endpointId)
      ) {
        out.push({ ...r });
      }
    }
    return out;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    if (this.isShutdown) {
      throw new Error("WebhookEngine has been shut down");
    }
    const rec = this.deliveries.get(deliveryId);
    if (!rec || rec.status !== "DEAD_LETTER") {
      throw new Error("Delivery is not in DEAD_LETTER state");
    }
    const ts = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = ts;
    rec.updatedAt = ts;
    delete rec.lastError;
    delete rec.deliveredAt;

    this.persistState();
    this.schedule();
    return { ...rec };
  }

  getCircuitState(endpointId: string): CircuitState {
    const ep = this.endpoints.get(endpointId);
    if (!ep) {
      return "CLOSED";
    }
    this.refreshCircuitState(ep, this.now());
    return ep.circuitState;
  }

  private refreshCircuitState(ep: EndpointRuntime, nowTs: number): void {
    if (ep.circuitState === "OPEN" && nowTs >= ep.openUntil) {
      ep.circuitState = "HALF_OPEN";
      ep.halfOpenProbeInFlight = false;
    }
  }

  private hasPendingOrInFlight(): boolean {
    if (this.globalInFlight > 0) {
      return true;
    }
    for (const rec of this.deliveries.values()) {
      if (rec.status === "PENDING" || rec.status === "IN_FLIGHT") {
        return true;
      }
    }
    return false;
  }

  private notifyIdleWaiters(): void {
    if (this.idleWaiters.size === 0) {
      return;
    }
    if (!this.hasPendingOrInFlight()) {
      const waiters = [...this.idleWaiters];
      this.idleWaiters.clear();
      for (const w of waiters) {
        clearTimeout(w.timer);
        w.resolve();
      }
    }
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    if (!this.hasPendingOrInFlight()) {
      return;
    }
    return new Promise<void>((resolve, reject) => {
      const waiter: IdleWaiter = {
        resolve,
        reject,
        timer: setTimeout(() => {
          this.idleWaiters.delete(waiter);
          reject(new Error(`waitForIdle timed out after ${timeoutMs}ms`));
        }, timeoutMs),
      };
      this.idleWaiters.add(waiter);
    });
  }

  private clearWakeTimer(): void {
    if (this.wakeTimer !== null) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
  }

  private schedule(): void {
    if (!this.started || this.isShutdown) {
      return;
    }
    this.clearWakeTimer();

    const epCount = this.endpointOrder.length;
    if (epCount === 0) {
      this.notifyIdleWaiters();
      return;
    }

    while (this.globalInFlight < this.globalMaxConcurrency) {
      const nowTs = this.now();
      let dispatched = false;

      for (let offset = 0; offset < epCount; offset++) {
        const idx = (this.rrCursor + offset) % epCount;
        const epId = this.endpointOrder[idx];
        const ep = this.endpoints.get(epId);
        if (!ep) {
          continue;
        }
        const maxInFlight = ep.config.maxInFlight ?? DEFAULT_MAX_IN_FLIGHT;
        if (ep.inFlight >= maxInFlight) {
          continue;
        }

        this.refreshCircuitState(ep, nowTs);
        if (ep.circuitState === "OPEN") {
          continue;
        }
        if (ep.circuitState === "HALF_OPEN" && ep.halfOpenProbeInFlight) {
          continue;
        }

        const candidate = this.pickNextReady(epId, nowTs);
        if (!candidate) {
          continue;
        }

        const isProbe = ep.circuitState === "HALF_OPEN";
        if (isProbe) {
          ep.halfOpenProbeInFlight = true;
        }
        this.rrCursor = (idx + 1) % epCount;
        this.dispatch(ep, candidate, isProbe);
        dispatched = true;
        break;
      }

      if (!dispatched) {
        break;
      }
    }

    const nextWakeAt = this.computeNextWakeAt();
    if (nextWakeAt !== null) {
      const delay = Math.max(1, nextWakeAt - this.now());
      this.wakeTimer = setTimeout(() => {
        this.wakeTimer = null;
        this.schedule();
      }, delay);
    }

    this.notifyIdleWaiters();
  }

  private pickNextReady(
    endpointId: string,
    nowTs: number,
  ): DeliveryRecord | undefined {
    let best: DeliveryRecord | undefined;
    for (const rec of this.deliveries.values()) {
      if (
        rec.endpointId === endpointId &&
        rec.status === "PENDING" &&
        rec.nextAttemptAt <= nowTs
      ) {
        if (
          !best ||
          rec.nextAttemptAt < best.nextAttemptAt ||
          (rec.nextAttemptAt === best.nextAttemptAt &&
            rec.createdAt < best.createdAt)
        ) {
          best = rec;
        }
      }
    }
    return best;
  }

  private computeNextWakeAt(): number | null {
    let earliest: number | null = null;
    const nowTs = this.now();
    for (const rec of this.deliveries.values()) {
      if (rec.status !== "PENDING") {
        continue;
      }
      const ep = this.endpoints.get(rec.endpointId);
      if (!ep) {
        continue;
      }
      let readyAt = rec.nextAttemptAt;
      if (ep.circuitState === "OPEN" && ep.openUntil > readyAt) {
        readyAt = ep.openUntil;
      }
      if (readyAt > nowTs || (ep.circuitState === "OPEN" && ep.openUntil > nowTs)) {
        const target = Math.max(nowTs + 1, readyAt);
        if (earliest === null || target < earliest) {
          earliest = target;
        }
      }
    }
    return earliest;
  }

  private dispatch(
    ep: EndpointRuntime,
    record: DeliveryRecord,
    isProbe: boolean,
  ): void {
    const startTs = this.now();
    record.status = "IN_FLIGHT";
    record.attempts += 1;
    record.updatedAt = startTs;

    ep.inFlight += 1;
    this.globalInFlight += 1;

    const controller = new AbortController();
    const attempt: ActiveAttempt = {
      controller,
      abortedForShutdown: false,
    };
    this.activeAttempts.set(record.deliveryId, attempt);
    this.persistState();

    const p = this.executeDelivery(ep, record, isProbe, attempt).finally(() => {
      this.activeAttempts.delete(record.deliveryId);
      ep.inFlight -= 1;
      this.globalInFlight -= 1;
      this.inFlightPromises.delete(p);
      this.persistState();
      if (!this.isShutdown) {
        this.schedule();
      } else {
        this.notifyIdleWaiters();
      }
    });
    this.inFlightPromises.add(p);
  }

  private async executeDelivery(
    ep: EndpointRuntime,
    record: DeliveryRecord,
    isProbe: boolean,
    attempt: ActiveAttempt,
  ): Promise<void> {
    const timeoutMs = ep.config.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const baseDelayMs =
      ep.config.baseRetryDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS;
    const failureThreshold =
      ep.config.failureThreshold ?? DEFAULT_FAILURE_THRESHOLD;
    const cooldownMs =
      ep.config.circuitCooldownMs ?? DEFAULT_CIRCUIT_COOLDOWN_MS;

    const tsSec = Math.floor(this.now() / 1000);
    const sig = signPayload(record.payloadJson, tsSec, ep.config.secrets);

    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      attempt.controller.abort();
    }, timeoutMs);

    try {
      const resp = await fetch(ep.config.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": record.deliveryId,
          "X-Webhook-Event-Id": record.eventId,
          "X-Webhook-Timestamp": String(tsSec),
          "X-Webhook-Signature": sig,
        },
        body: record.payloadJson,
        signal: attempt.controller.signal,
      });

      await resp.arrayBuffer().catch(() => {});

      const endTs = this.now();
      record.lastStatusCode = resp.status;
      record.updatedAt = endTs;

      if (resp.status >= 200 && resp.status < 300) {
        record.status = "DELIVERED";
        record.deliveredAt = endTs;
        delete record.lastError;
        ep.circuitState = "CLOSED";
        ep.consecutiveFailures = 0;
        ep.openUntil = 0;
        ep.halfOpenProbeInFlight = false;
        return;
      }

      const isNonRetryable4xx =
        resp.status >= 400 &&
        resp.status < 500 &&
        resp.status !== 408 &&
        resp.status !== 429;

      if (isNonRetryable4xx) {
        record.status = "DEAD_LETTER";
        record.lastError = `HTTP ${resp.status}`;
        if (isProbe) {
          ep.halfOpenProbeInFlight = false;
        }
        return;
      }

      // Retryable HTTP status (5xx, 408, 429)
      const retryAfterHeader = resp.headers.get("retry-after");
      let retryAfterMs: number | null = null;
      if (retryAfterHeader !== null && /^\d+$/.test(retryAfterHeader.trim())) {
        retryAfterMs = Number(retryAfterHeader.trim()) * 1000;
      }
      this.handleRetryableFailure(
        ep,
        record,
        isProbe,
        `HTTP ${resp.status}`,
        retryAfterMs,
        baseDelayMs,
        failureThreshold,
        cooldownMs,
        endTs,
      );
    } catch (err) {
      const endTs = this.now();
      record.updatedAt = endTs;

      if (attempt.abortedForShutdown) {
        record.status = "PENDING";
        record.attempts = Math.max(0, record.attempts - 1);
        record.nextAttemptAt = endTs;
        if (isProbe) {
          ep.halfOpenProbeInFlight = false;
        }
        return;
      }

      const message = timedOut
        ? `Timeout after ${timeoutMs}ms`
        : err instanceof Error
          ? err.message
          : String(err);

      this.handleRetryableFailure(
        ep,
        record,
        isProbe,
        message,
        null,
        baseDelayMs,
        failureThreshold,
        cooldownMs,
        endTs,
      );
    } finally {
      clearTimeout(timer);
    }
  }

  private handleRetryableFailure(
    ep: EndpointRuntime,
    record: DeliveryRecord,
    isProbe: boolean,
    reason: string,
    retryAfterMs: number | null,
    baseDelayMs: number,
    failureThreshold: number,
    cooldownMs: number,
    nowTs: number,
  ): void {
    record.lastError = reason;

    if (isProbe) {
      ep.circuitState = "OPEN";
      ep.openUntil = nowTs + cooldownMs;
      ep.consecutiveFailures = failureThreshold;
      ep.halfOpenProbeInFlight = false;
    } else if (ep.circuitState === "CLOSED") {
      ep.consecutiveFailures += 1;
      if (ep.consecutiveFailures >= failureThreshold) {
        ep.circuitState = "OPEN";
        ep.openUntil = nowTs + cooldownMs;
      }
    }

    if (record.attempts >= record.maxAttempts) {
      record.status = "DEAD_LETTER";
      return;
    }

    const delayMs =
      retryAfterMs !== null
        ? retryAfterMs
        : baseDelayMs * Math.pow(2, record.attempts - 1);
    record.status = "PENDING";
    record.nextAttemptAt = nowTs + delayMs;
  }

  private loadState(): void {
    if (!this.stateFile) {
      return;
    }
    if (!fs.existsSync(this.stateFile)) {
      return;
    }
    const raw = fs.readFileSync(this.stateFile, "utf8");
    if (!raw.trim()) {
      return;
    }
    const parsed = JSON.parse(raw) as PersistedState;
    if (!Array.isArray(parsed.deliveries)) {
      return;
    }
    const nowTs = this.now();
    this.deliveries.clear();
    this.dedupIndex.clear();
    for (const item of parsed.deliveries) {
      const rec: DeliveryRecord = { ...item };
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = nowTs;
        rec.updatedAt = nowTs;
      }
      this.deliveries.set(rec.deliveryId, rec);
      this.dedupIndex.set(
        this.dedupKey(rec.endpointId, rec.eventId),
        rec.deliveryId,
      );
    }
  }

  private persistState(): void {
    if (!this.stateFile) {
      return;
    }
    const dir = path.dirname(this.stateFile);
    if (dir && dir !== ".") {
      fs.mkdirSync(dir, { recursive: true });
    }
    const payload: PersistedState = {
      version: 1,
      deliveries: [...this.deliveries.values()],
    };
    const tmpPath = `${this.stateFile}.tmp.${process.pid}.${++this.persistSeq}`;
    fs.writeFileSync(tmpPath, JSON.stringify(payload), "utf8");
    fs.renameSync(tmpPath, this.stateFile);
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    this.isShutdown = true;
    this.clearWakeTimer();

    if (this.inFlightPromises.size > 0) {
      let timer: ReturnType<typeof setTimeout> | null = null;
      const allDone = Promise.allSettled([...this.inFlightPromises]);
      const timedOut = await Promise.race([
        allDone.then(() => false),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(true), timeoutMs);
        }),
      ]);
      if (timer !== null) {
        clearTimeout(timer);
      }
      if (timedOut) {
        for (const attempt of this.activeAttempts.values()) {
          attempt.abortedForShutdown = true;
          attempt.controller.abort();
        }
        await Promise.race([
          Promise.allSettled([...this.inFlightPromises]),
          new Promise<void>((resolve) => setTimeout(resolve, 250)),
        ]);
      }
    }

    for (const rec of this.deliveries.values()) {
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.attempts = Math.max(0, rec.attempts - 1);
        rec.nextAttemptAt = this.now();
        rec.updatedAt = this.now();
      }
    }

    this.persistState();

    const waiters = [...this.idleWaiters];
    this.idleWaiters.clear();
    for (const w of waiters) {
      clearTimeout(w.timer);
      w.resolve();
    }
  }
}
