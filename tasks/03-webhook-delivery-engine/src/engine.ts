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

interface NormalizedEndpointConfig {
  id: string;
  url: string;
  secrets: string[];
  maxInFlight: number;
  timeoutMs: number;
  maxAttempts: number;
  baseRetryDelayMs: number;
  failureThreshold: number;
  circuitCooldownMs: number;
}

interface EndpointRuntime {
  id: string;
  registered: boolean;
  config?: NormalizedEndpointConfig;
  queue: string[];
  queuedIds: Set<string>;
  inFlightCount: number;
  circuitState: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  halfOpenProbeInFlight: boolean;
  circuitEpoch: number;
}

interface PersistedState {
  version: 1;
  deliveries: DeliveryRecord[];
  dedupIndex: Array<[string, string]>;
}

interface IdleWaiter {
  resolve: () => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

const DEFAULT_GLOBAL_MAX_CONCURRENCY = 10;
const DEFAULT_POLL_INTERVAL_MS = 20;
const DEFAULT_MAX_IN_FLIGHT = 2;
const DEFAULT_TIMEOUT_MS = 2000;
const DEFAULT_MAX_ATTEMPTS = 4;
const DEFAULT_BASE_RETRY_DELAY_MS = 50;
const DEFAULT_FAILURE_THRESHOLD = 3;
const DEFAULT_CIRCUIT_COOLDOWN_MS = 300;

function makeDedupKey(endpointId: string, eventId: string): string {
  return JSON.stringify([endpointId, eventId]);
}

function cloneRecord(record: DeliveryRecord): DeliveryRecord {
  return { ...record };
}

function isNonRetryableClientError(status: number): boolean {
  return status >= 400 && status <= 499 && status !== 408 && status !== 429;
}

function parseRetryAfterMs(
  headerValue: string | null,
  nowMs: number,
): number | undefined {
  if (!headerValue) {
    return undefined;
  }
  const trimmed = headerValue.trim();
  if (trimmed.length === 0) {
    return undefined;
  }
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isSafeInteger(seconds)) {
      return seconds * 1000;
    }
    return undefined;
  }
  // Only attempt HTTP-date parsing for standard weekday-prefixed HTTP dates,
  // avoiding V8 accepting numeric-like strings such as "-5", "1.5", or "1e3".
  if (/^[A-Za-z]{3,9},?\s/.test(trimmed)) {
    const parsedMs = Date.parse(trimmed);
    if (Number.isFinite(parsedMs)) {
      return Math.max(0, parsedMs - nowMs);
    }
  }
  return undefined;
}

export class WebhookEngine {
  private readonly globalMaxConcurrency: number;
  private readonly stateFile?: string;
  private readonly pollIntervalMs: number;
  private readonly now: () => number;

  private readonly endpointRuntimes = new Map<string, EndpointRuntime>();
  private readonly endpointIds: string[] = [];
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedupIndex = new Map<string, string>();
  private readonly inFlightTasks = new Set<Promise<void>>();
  private readonly activeControllers = new Set<AbortController>();
  private readonly idleWaiters = new Set<IdleWaiter>();

  private rrCursor = 0;
  private globalInFlight = 0;
  private started = false;
  private shuttingDown = false;
  private abortingForShutdown = false;
  private shutdownPromise?: Promise<void>;
  private stateLoaded = false;
  private dirty = false;
  private writeSeq = 0;
  private scheduleTimer?: ReturnType<typeof setTimeout>;

  constructor(options: EngineOptions = {}) {
    const globalMaxConcurrency =
      options.globalMaxConcurrency ?? DEFAULT_GLOBAL_MAX_CONCURRENCY;
    if (!Number.isInteger(globalMaxConcurrency) || globalMaxConcurrency < 1) {
      throw new Error("globalMaxConcurrency must be a positive integer");
    }

    const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    if (!Number.isFinite(pollIntervalMs) || pollIntervalMs < 1) {
      throw new Error("pollIntervalMs must be a positive number");
    }

    this.globalMaxConcurrency = globalMaxConcurrency;
    this.stateFile = options.stateFile;
    this.pollIntervalMs = pollIntervalMs;
    this.now = options.now ?? (() => Date.now());
  }

  registerEndpoint(config: EndpointConfig): void {
    const maxInFlight = config.maxInFlight ?? DEFAULT_MAX_IN_FLIGHT;
    if (!Number.isInteger(maxInFlight) || maxInFlight < 1) {
      throw new Error("endpoint.maxInFlight must be a positive integer");
    }
    const timeoutMs = config.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error("endpoint.timeoutMs must be a positive number");
    }
    const maxAttempts = config.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new Error("endpoint.maxAttempts must be a positive integer");
    }
    const baseRetryDelayMs =
      config.baseRetryDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS;
    if (!Number.isFinite(baseRetryDelayMs) || baseRetryDelayMs < 0) {
      throw new Error("endpoint.baseRetryDelayMs must be non-negative");
    }
    const failureThreshold =
      config.failureThreshold ?? DEFAULT_FAILURE_THRESHOLD;
    if (!Number.isInteger(failureThreshold) || failureThreshold < 1) {
      throw new Error("endpoint.failureThreshold must be a positive integer");
    }
    const circuitCooldownMs =
      config.circuitCooldownMs ?? DEFAULT_CIRCUIT_COOLDOWN_MS;
    if (!Number.isFinite(circuitCooldownMs) || circuitCooldownMs < 0) {
      throw new Error("endpoint.circuitCooldownMs must be non-negative");
    }

    const normalized: NormalizedEndpointConfig = {
      id: config.id,
      url: config.url,
      secrets: [...config.secrets],
      maxInFlight,
      timeoutMs,
      maxAttempts,
      baseRetryDelayMs,
      failureThreshold,
      circuitCooldownMs,
    };

    const rt = this.getOrCreateRuntime(config.id);
    rt.config = normalized;
    if (!rt.registered) {
      rt.registered = true;
      this.endpointIds.push(config.id);
    }

    if (this.started && !this.shuttingDown) {
      this.dispatch();
    }
  }

  async start(): Promise<void> {
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shutting down");
    }
    this.loadStateIfNeeded();
    if (this.started) {
      return;
    }
    this.started = true;
    this.dispatch();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shutting down");
    }
    this.loadStateIfNeeded();

    const rt = this.endpointRuntimes.get(event.endpointId);
    if (!rt || !rt.registered || !rt.config) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }

    const key = makeDedupKey(event.endpointId, event.eventId);
    const existingId = this.dedupIndex.get(key);
    if (existingId !== undefined) {
      return { deliveryId: existingId, deduplicated: true };
    }

    let deliveryId = `dlv_${crypto.randomBytes(12).toString("hex")}`;
    while (this.deliveries.has(deliveryId)) {
      deliveryId = `dlv_${crypto.randomBytes(12).toString("hex")}`;
    }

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
      maxAttempts: rt.config.maxAttempts,
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
    };

    this.deliveries.set(deliveryId, record);
    this.dedupIndex.set(key, deliveryId);
    this.enqueuePending(rt, deliveryId);
    this.dirty = true;
    this.persistState();

    if (this.started && !this.shuttingDown) {
      this.dispatch();
    }

    return { deliveryId, deduplicated: false };
  }

  getDelivery(deliveryId: string): DeliveryRecord | undefined {
    const rec = this.deliveries.get(deliveryId);
    return rec ? cloneRecord(rec) : undefined;
  }

  listDeadLetters(endpointId?: string): DeliveryRecord[] {
    const out: DeliveryRecord[] = [];
    for (const r of this.deliveries.values()) {
      if (
        r.status === "DEAD_LETTER" &&
        (endpointId === undefined || r.endpointId === endpointId)
      ) {
        out.push(cloneRecord(r));
      }
    }
    return out;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shutting down");
    }
    const rec = this.deliveries.get(deliveryId);
    if (!rec || rec.status !== "DEAD_LETTER") {
      throw new Error(`Delivery is not in DEAD_LETTER state: ${deliveryId}`);
    }

    const now = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = now;
    rec.updatedAt = now;
    delete rec.lastError;
    delete rec.lastStatusCode;
    delete rec.deliveredAt;

    const rt = this.getOrCreateRuntime(rec.endpointId);
    this.enqueuePending(rt, rec.deliveryId);
    this.dirty = true;
    this.persistState();

    const snapshot = cloneRecord(rec);

    if (this.started && !this.shuttingDown) {
      this.dispatch();
    }

    return snapshot;
  }

  getCircuitState(endpointId: string): CircuitState {
    const rt = this.endpointRuntimes.get(endpointId);
    if (!rt) {
      return "CLOSED";
    }
    this.refreshCircuitState(rt, this.now());
    return rt.circuitState;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    if (this.isIdle()) {
      return;
    }
    return new Promise<void>((resolve, reject) => {
      const waiter: IdleWaiter = {
        resolve: () => {
          clearTimeout(waiter.timer);
          this.idleWaiters.delete(waiter);
          resolve();
        },
        reject: (err: Error) => {
          clearTimeout(waiter.timer);
          this.idleWaiters.delete(waiter);
          reject(err);
        },
        timer: setTimeout(() => {
          this.idleWaiters.delete(waiter);
          reject(
            new Error(
              `Timed out waiting for webhook engine to become idle after ${timeoutMs}ms`,
            ),
          );
        }, Math.max(0, timeoutMs)),
      };
      this.idleWaiters.add(waiter);
    });
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }
    this.shuttingDown = true;
    this.clearScheduleTimer();

    this.shutdownPromise = (async () => {
      if (this.inFlightTasks.size > 0) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const timedOut = await Promise.race([
          Promise.allSettled([...this.inFlightTasks]).then(() => false),
          new Promise<boolean>((resolve) => {
            timer = setTimeout(() => resolve(true), Math.max(0, timeoutMs));
          }),
        ]);
        if (timer !== undefined) {
          clearTimeout(timer);
        }

        if (timedOut && this.inFlightTasks.size > 0) {
          this.abortingForShutdown = true;
          const abortReason = new Error("WebhookEngine shutting down");
          for (const controller of this.activeControllers) {
            controller.abort(abortReason);
          }
          await Promise.allSettled([...this.inFlightTasks]);
        }
      }

      // Defensive sweep in case any record remained IN_FLIGHT.
      const now = this.now();
      for (const rec of this.deliveries.values()) {
        if (rec.status === "IN_FLIGHT") {
          rec.status = "PENDING";
          rec.attempts = Math.max(0, rec.attempts - 1);
          rec.nextAttemptAt = now;
          rec.updatedAt = now;
          const rt = this.getOrCreateRuntime(rec.endpointId);
          this.enqueuePending(rt, rec.deliveryId);
          this.dirty = true;
        }
      }

      if (this.stateFile && (this.stateLoaded || this.dirty)) {
        this.persistState();
      }

      this.clearScheduleTimer();
      for (const waiter of [...this.idleWaiters]) {
        if (this.isIdle()) {
          waiter.resolve();
        } else {
          waiter.reject(new Error("WebhookEngine shut down while waiting for idle"));
        }
      }
    })();

    return this.shutdownPromise;
  }

  private getOrCreateRuntime(endpointId: string): EndpointRuntime {
    let rt = this.endpointRuntimes.get(endpointId);
    if (!rt) {
      rt = {
        id: endpointId,
        registered: false,
        queue: [],
        queuedIds: new Set<string>(),
        inFlightCount: 0,
        circuitState: "CLOSED",
        consecutiveFailures: 0,
        openUntil: 0,
        halfOpenProbeInFlight: false,
        circuitEpoch: 0,
      };
      this.endpointRuntimes.set(endpointId, rt);
    }
    return rt;
  }

  private enqueuePending(rt: EndpointRuntime, deliveryId: string): void {
    if (rt.queuedIds.has(deliveryId)) {
      return;
    }
    rt.queuedIds.add(deliveryId);
    rt.queue.push(deliveryId);
  }

  private refreshCircuitState(rt: EndpointRuntime, now: number): void {
    if (rt.circuitState === "OPEN" && now >= rt.openUntil) {
      rt.circuitState = "HALF_OPEN";
      rt.halfOpenProbeInFlight = false;
      rt.circuitEpoch += 1;
    }
  }

  private takeNextReadyDelivery(
    rt: EndpointRuntime,
    now: number,
  ): DeliveryRecord | undefined {
    let bestIdx = -1;
    let bestNextAt = Infinity;
    let i = 0;

    while (i < rt.queue.length) {
      const id = rt.queue[i];
      const rec = this.deliveries.get(id);
      if (!rec || rec.status !== "PENDING") {
        rt.queuedIds.delete(id);
        rt.queue.splice(i, 1);
        continue;
      }
      if (rec.nextAttemptAt <= now && rec.nextAttemptAt < bestNextAt) {
        bestNextAt = rec.nextAttemptAt;
        bestIdx = i;
      }
      i += 1;
    }

    if (bestIdx === -1) {
      return undefined;
    }
    const [deliveryId] = rt.queue.splice(bestIdx, 1);
    rt.queuedIds.delete(deliveryId);
    return this.deliveries.get(deliveryId);
  }

  private dispatch(): void {
    if (!this.started || this.shuttingDown) {
      this.clearScheduleTimer();
      return;
    }

    const epCount = this.endpointIds.length;
    while (
      !this.shuttingDown &&
      this.globalInFlight < this.globalMaxConcurrency &&
      epCount > 0
    ) {
      const now = this.now();
      let dispatched = false;

      for (let offset = 0; offset < epCount; offset += 1) {
        const idx = (this.rrCursor + offset) % epCount;
        const epId = this.endpointIds[idx];
        const rt = this.endpointRuntimes.get(epId);
        if (!rt || !rt.registered || !rt.config) {
          continue;
        }
        if (rt.queue.length === 0) {
          continue;
        }
        if (rt.inFlightCount >= rt.config.maxInFlight) {
          continue;
        }

        this.refreshCircuitState(rt, now);
        if (rt.circuitState === "OPEN") {
          continue;
        }
        if (rt.circuitState === "HALF_OPEN" && rt.halfOpenProbeInFlight) {
          continue;
        }

        const record = this.takeNextReadyDelivery(rt, now);
        if (!record) {
          continue;
        }

        const isProbe = rt.circuitState === "HALF_OPEN";
        if (isProbe) {
          rt.halfOpenProbeInFlight = true;
        }
        const startEpoch = rt.circuitEpoch;
        const config = rt.config;

        rt.inFlightCount += 1;
        this.globalInFlight += 1;
        this.rrCursor = (idx + 1) % epCount;

        record.status = "IN_FLIGHT";
        record.attempts += 1;
        record.updatedAt = now;
        this.dirty = true;
        this.persistState();

        const task = this.executeDelivery(rt, config, record, isProbe, startEpoch).finally(
          () => {
            this.inFlightTasks.delete(task);
            if (!this.shuttingDown) {
              this.dispatch();
            } else {
              this.checkIdleWaiters();
            }
          },
        );
        this.inFlightTasks.add(task);

        dispatched = true;
        break;
      }

      if (!dispatched) {
        break;
      }
    }

    this.scheduleNextTick();
    this.checkIdleWaiters();
  }

  private async executeDelivery(
    rt: EndpointRuntime,
    config: NormalizedEndpointConfig,
    record: DeliveryRecord,
    isProbe: boolean,
    startEpoch: number,
  ): Promise<void> {
    const controller = new AbortController();
    this.activeControllers.add(controller);
    let timedOut = false;
    const timeoutHandle = setTimeout(() => {
      timedOut = true;
      controller.abort(new Error(`Request timed out after ${config.timeoutMs}ms`));
    }, config.timeoutMs);

    let outcome: "success" | "non_retryable" | "retryable" | "shutdown_abort" =
      "retryable";
    let retryAfterMs: number | undefined;

    try {
      const tsSec = Math.floor(this.now() / 1000);
      const signature = signPayload(record.payloadJson, tsSec, config.secrets);

      const resp = await fetch(config.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": record.deliveryId,
          "X-Webhook-Event-Id": record.eventId,
          "X-Webhook-Timestamp": String(tsSec),
          "X-Webhook-Signature": signature,
        },
        body: record.payloadJson,
        signal: controller.signal,
      });

      const status = resp.status;
      record.lastStatusCode = status;
      const retryAfterHeader = resp.headers.get("retry-after");

      // Cancel unused response body promptly so sockets are not held open.
      await resp.body?.cancel().catch(() => {});

      const finishTime = this.now();
      if (status >= 200 && status <= 299) {
        outcome = "success";
        record.status = "DELIVERED";
        record.deliveredAt = finishTime;
        delete record.lastError;
      } else if (isNonRetryableClientError(status)) {
        outcome = "non_retryable";
        record.status = "DEAD_LETTER";
        record.lastError = `HTTP ${status}`;
      } else {
        outcome = "retryable";
        record.lastError = `HTTP ${status}`;
        retryAfterMs = parseRetryAfterMs(retryAfterHeader, finishTime);
      }
      record.updatedAt = finishTime;
    } catch (err) {
      const finishTime = this.now();
      delete record.lastStatusCode;
      if (timedOut) {
        outcome = "retryable";
        record.lastError = `Request timed out after ${config.timeoutMs}ms`;
      } else if (this.abortingForShutdown && controller.signal.aborted) {
        outcome = "shutdown_abort";
      } else {
        outcome = "retryable";
        record.lastError = err instanceof Error ? err.message : String(err);
      }
      record.updatedAt = finishTime;
    } finally {
      clearTimeout(timeoutHandle);
      this.activeControllers.delete(controller);
    }

    const finishTime = record.updatedAt;
    if (outcome === "shutdown_abort") {
      record.status = "PENDING";
      record.attempts = Math.max(0, record.attempts - 1);
      record.nextAttemptAt = finishTime;
      this.enqueuePending(rt, record.deliveryId);
      if (isProbe) {
        rt.halfOpenProbeInFlight = false;
      }
    } else {
      if (outcome === "retryable") {
        if (record.attempts >= record.maxAttempts) {
          record.status = "DEAD_LETTER";
        } else {
          const delayMs =
            retryAfterMs !== undefined
              ? retryAfterMs
              : config.baseRetryDelayMs * Math.pow(2, record.attempts - 1);
          record.status = "PENDING";
          record.nextAttemptAt = finishTime + delayMs;
          this.enqueuePending(rt, record.deliveryId);
        }
      }

      this.updateCircuitBreaker(rt, config, outcome, isProbe, startEpoch, finishTime);
    }

    rt.inFlightCount -= 1;
    this.globalInFlight -= 1;
    this.dirty = true;
    this.persistState();
  }

  private updateCircuitBreaker(
    rt: EndpointRuntime,
    config: NormalizedEndpointConfig,
    outcome: "success" | "non_retryable" | "retryable",
    isProbe: boolean,
    startEpoch: number,
    now: number,
  ): void {
    if (isProbe) {
      rt.halfOpenProbeInFlight = false;
      if (outcome === "success") {
        rt.circuitState = "CLOSED";
        rt.consecutiveFailures = 0;
        rt.openUntil = 0;
        rt.circuitEpoch += 1;
      } else if (outcome === "retryable") {
        rt.circuitState = "OPEN";
        rt.openUntil = now + config.circuitCooldownMs;
        rt.circuitEpoch += 1;
      }
      return;
    }

    if (rt.circuitState !== "CLOSED" || startEpoch !== rt.circuitEpoch) {
      return;
    }

    if (outcome === "success") {
      rt.consecutiveFailures = 0;
    } else if (outcome === "retryable") {
      rt.consecutiveFailures += 1;
      if (rt.consecutiveFailures >= config.failureThreshold) {
        rt.circuitState = "OPEN";
        rt.openUntil = now + config.circuitCooldownMs;
        rt.circuitEpoch += 1;
      }
    }
  }

  private scheduleNextTick(): void {
    this.clearScheduleTimer();
    if (!this.started || this.shuttingDown) {
      return;
    }
    if (this.globalInFlight >= this.globalMaxConcurrency) {
      return;
    }

    const now = this.now();
    let earliestDue = Infinity;

    for (const rt of this.endpointRuntimes.values()) {
      if (!rt.registered || !rt.config || rt.queue.length === 0) {
        continue;
      }
      if (rt.inFlightCount >= rt.config.maxInFlight) {
        continue;
      }

      this.refreshCircuitState(rt, now);
      if (rt.circuitState === "HALF_OPEN" && rt.halfOpenProbeInFlight) {
        continue;
      }

      let minNextAttemptAt = Infinity;
      for (const id of rt.queue) {
        const rec = this.deliveries.get(id);
        if (rec && rec.status === "PENDING" && rec.nextAttemptAt < minNextAttemptAt) {
          minNextAttemptAt = rec.nextAttemptAt;
        }
      }
      if (minNextAttemptAt === Infinity) {
        continue;
      }

      const eligibleAt =
        rt.circuitState === "OPEN"
          ? Math.max(minNextAttemptAt, rt.openUntil)
          : minNextAttemptAt;
      if (eligibleAt < earliestDue) {
        earliestDue = eligibleAt;
      }
    }

    if (earliestDue === Infinity) {
      return;
    }

    const delayMs =
      earliestDue <= now ? 0 : Math.min(earliestDue - now, this.pollIntervalMs);
    this.scheduleTimer = setTimeout(() => {
      this.scheduleTimer = undefined;
      this.dispatch();
    }, delayMs);
  }

  private clearScheduleTimer(): void {
    if (this.scheduleTimer !== undefined) {
      clearTimeout(this.scheduleTimer);
      this.scheduleTimer = undefined;
    }
  }

  private isIdle(): boolean {
    if (this.globalInFlight > 0) {
      return false;
    }
    for (const rt of this.endpointRuntimes.values()) {
      if (!rt.registered || !rt.config) {
        continue;
      }
      for (const id of rt.queue) {
        const rec = this.deliveries.get(id);
        if (rec && rec.status === "PENDING") {
          return false;
        }
      }
    }
    return true;
  }

  private checkIdleWaiters(): void {
    if (this.idleWaiters.size === 0 || !this.isIdle()) {
      return;
    }
    for (const waiter of [...this.idleWaiters]) {
      waiter.resolve();
    }
  }

  private loadStateIfNeeded(): void {
    if (this.stateLoaded) {
      return;
    }
    this.stateLoaded = true;
    if (!this.stateFile) {
      return;
    }

    let raw: string;
    try {
      raw = fs.readFileSync(this.stateFile, "utf8");
    } catch (err) {
      const code =
        typeof err === "object" && err !== null && "code" in err
          ? (err as { code?: unknown }).code
          : undefined;
      if (code === "ENOENT") {
        return;
      }
      throw err;
    }

    const parsed = JSON.parse(raw) as Partial<PersistedState>;
    if (!parsed || !Array.isArray(parsed.deliveries)) {
      throw new Error(`Invalid state file format: ${this.stateFile}`);
    }

    const now = this.now();
    let recoveredAny = false;

    for (const item of parsed.deliveries) {
      const rec = cloneRecord(item);
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = now;
        rec.updatedAt = now;
        recoveredAny = true;
      }
      this.deliveries.set(rec.deliveryId, rec);
      this.dedupIndex.set(makeDedupKey(rec.endpointId, rec.eventId), rec.deliveryId);
      if (rec.status === "PENDING") {
        const rt = this.getOrCreateRuntime(rec.endpointId);
        this.enqueuePending(rt, rec.deliveryId);
      }
    }

    if (Array.isArray(parsed.dedupIndex)) {
      for (const entry of parsed.dedupIndex) {
        if (
          Array.isArray(entry) &&
          entry.length === 2 &&
          typeof entry[0] === "string" &&
          typeof entry[1] === "string" &&
          !this.dedupIndex.has(entry[0])
        ) {
          this.dedupIndex.set(entry[0], entry[1]);
        }
      }
    }

    if (recoveredAny) {
      this.dirty = true;
      this.persistState();
    }
  }

  private persistState(): void {
    if (!this.stateFile) {
      return;
    }

    const resolvedPath = path.resolve(this.stateFile);
    const dir = path.dirname(resolvedPath);
    const base = path.basename(resolvedPath);
    fs.mkdirSync(dir, { recursive: true });

    const payload: PersistedState = {
      version: 1,
      deliveries: [...this.deliveries.values()].map(cloneRecord),
      dedupIndex: [...this.dedupIndex.entries()],
    };

    const tmpFile = path.join(dir, `.${base}.${process.pid}.${this.writeSeq++}.tmp`);
    try {
      fs.writeFileSync(tmpFile, JSON.stringify(payload), "utf8");
      fs.renameSync(tmpFile, resolvedPath);
    } catch (err) {
      try {
        fs.unlinkSync(tmpFile);
      } catch {
        // Ignore cleanup failure for temp file.
      }
      throw err;
    }
  }
}
