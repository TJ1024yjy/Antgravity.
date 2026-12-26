import crypto from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

const DEFAULT_GLOBAL_MAX_CONCURRENCY = 10;
const DEFAULT_MAX_IN_FLIGHT = 2;
const DEFAULT_TIMEOUT_MS = 2000;
const DEFAULT_MAX_ATTEMPTS = 4;
const DEFAULT_BASE_RETRY_DELAY_MS = 50;
const DEFAULT_FAILURE_THRESHOLD = 3;
const DEFAULT_CIRCUIT_COOLDOWN_MS = 300;
const DEFAULT_POLL_INTERVAL_MS = 20;

interface EndpointRuntimeState {
  inFlight: number;
  circuitState: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  probeInFlight: boolean;
  readyQueue: string[];
  readyHead: number;
  delayed: Set<string>;
}

interface ActiveRequest {
  record: DeliveryRecord;
  controller: AbortController;
  timeoutTimer: ReturnType<typeof setTimeout> | null;
  timedOut: boolean;
  abortedForShutdown: boolean;
  promise: Promise<void>;
}

interface IdleWaiter {
  resolve: () => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
}

interface PersistWaiter {
  targetVersion: number;
  resolve: () => void;
  reject: (err: Error) => void;
}

interface PersistedStateFile {
  version: 1;
  deliveries: DeliveryRecord[];
  dedup: Array<{
    endpointId: string;
    eventId: string;
    deliveryId: string;
  }>;
}

function makeDedupKey(endpointId: string, eventId: string): string {
  return JSON.stringify([endpointId, eventId]);
}

function parseDedupKey(key: string): { endpointId: string; eventId: string } {
  const parsed = JSON.parse(key) as [string, string];
  return { endpointId: parsed[0], eventId: parsed[1] };
}

function isSuccessStatus(status: number): boolean {
  return status >= 200 && status <= 299;
}

function isNonRetryableClientError(status: number): boolean {
  return status >= 400 && status <= 499 && status !== 408 && status !== 429;
}

function parseRetryAfterMs(headerValue: string | null): number | null {
  if (headerValue === null) {
    return null;
  }
  const trimmed = headerValue.trim();
  if (!/^\d+$/.test(trimmed)) {
    return null;
  }
  const seconds = Number(trimmed);
  if (!Number.isSafeInteger(seconds) || seconds < 0) {
    return null;
  }
  return seconds * 1000;
}

async function sleepMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly endpointStates = new Map<string, EndpointRuntimeState>();
  private readonly endpointOrder: string[] = [];
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly deliverySeq = new Map<string, number>();
  private readonly dedupIndex = new Map<string, string>();
  private readonly activeRequests = new Set<ActiveRequest>();
  private readonly idleWaiters = new Set<IdleWaiter>();
  private readonly persistWaiters: PersistWaiter[] = [];

  private readonly globalMaxConcurrency: number;
  private readonly stateFile: string | undefined;
  private readonly pollIntervalMs: number;
  private readonly capTimerToPollInterval: boolean;
  private readonly now: () => number;

  private globalInFlight = 0;
  private rrCursor = 0;
  private seqCounter = 0;
  private writeSeq = 0;
  private stateVersion = 0;
  private persistedVersion = 0;
  private persistLoopRunning = false;

  private started = false;
  private startPromise: Promise<void> | null = null;
  private shuttingDown = false;
  private shutdownPromise: Promise<void> | null = null;
  private schedulerTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: EngineOptions = {}) {
    this.globalMaxConcurrency = Math.max(
      1,
      options.globalMaxConcurrency ?? DEFAULT_GLOBAL_MAX_CONCURRENCY,
    );
    this.stateFile = options.stateFile;
    this.pollIntervalMs = Math.max(
      1,
      options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS,
    );
    this.capTimerToPollInterval =
      options.now !== undefined || options.pollIntervalMs !== undefined;
    this.now = options.now ?? (() => Date.now());
  }

  private getOrCreateEndpointState(endpointId: string): EndpointRuntimeState {
    let st = this.endpointStates.get(endpointId);
    if (!st) {
      st = {
        inFlight: 0,
        circuitState: "CLOSED",
        consecutiveFailures: 0,
        openUntil: 0,
        probeInFlight: false,
        readyQueue: [],
        readyHead: 0,
        delayed: new Set<string>(),
      };
      this.endpointStates.set(endpointId, st);
    }
    return st;
  }

  registerEndpoint(config: EndpointConfig): void {
    const validSecrets = Array.isArray(config.secrets)
      ? config.secrets.filter((s) => typeof s === "string" && s.length > 0)
      : [];
    if (validSecrets.length === 0) {
      throw new Error(`Endpoint ${config.id} requires at least one non-empty secret`);
    }

    if (!this.endpoints.has(config.id) && !this.endpointOrder.includes(config.id)) {
      this.endpointOrder.push(config.id);
    }
    this.endpoints.set(config.id, {
      ...config,
      secrets: [...config.secrets],
    });
    this.getOrCreateEndpointState(config.id);

    if (this.started && !this.shuttingDown) {
      this.schedule();
    }
  }

  async start(): Promise<void> {
    if (this.shuttingDown) {
      throw new Error("Cannot start WebhookEngine after shutdown");
    }
    if (this.started) {
      return;
    }
    if (this.startPromise) {
      return this.startPromise;
    }

    this.startPromise = this.doStart();
    try {
      await this.startPromise;
    } finally {
      this.startPromise = null;
    }
  }

  private async doStart(): Promise<void> {
    let dirtyOnRecovery = false;

    if (this.stateFile) {
      let raw: string | null = null;
      try {
        raw = await fs.readFile(this.stateFile, "utf8");
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code !== "ENOENT") {
          throw err;
        }
      }

      if (raw !== null && raw.trim().length > 0) {
        const parsed = JSON.parse(raw) as PersistedStateFile;
        const now = this.now();

        if (Array.isArray(parsed.dedup)) {
          for (const entry of parsed.dedup) {
            if (entry && entry.endpointId && entry.eventId && entry.deliveryId) {
              this.dedupIndex.set(
                makeDedupKey(entry.endpointId, entry.eventId),
                entry.deliveryId,
              );
            }
          }
        }

        if (Array.isArray(parsed.deliveries)) {
          const sorted = [...parsed.deliveries].sort(
            (a, b) => a.createdAt - b.createdAt,
          );
          for (const rawRec of sorted) {
            const rec: DeliveryRecord = { ...rawRec };
            if (rec.status === "IN_FLIGHT") {
              rec.status = "PENDING";
              rec.nextAttemptAt = Math.min(rec.nextAttemptAt, now);
              rec.updatedAt = now;
              dirtyOnRecovery = true;
            }

            this.deliveries.set(rec.deliveryId, rec);
            this.deliverySeq.set(rec.deliveryId, ++this.seqCounter);
            this.dedupIndex.set(
              makeDedupKey(rec.endpointId, rec.eventId),
              rec.deliveryId,
            );

            if (!this.endpointOrder.includes(rec.endpointId)) {
              this.endpointOrder.push(rec.endpointId);
            }
            const epState = this.getOrCreateEndpointState(rec.endpointId);

            if (rec.status === "PENDING") {
              if (rec.nextAttemptAt <= now) {
                epState.readyQueue.push(rec.deliveryId);
              } else {
                epState.delayed.add(rec.deliveryId);
              }
            }
          }
        }
      }
    }

    this.started = true;
    if (dirtyOnRecovery) {
      await this.markDirtyAndPersist();
    }
    if (!this.shuttingDown) {
      this.schedule();
    }
    this.checkIdle();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shut down");
    }
    if (!this.started) {
      await this.start();
    }
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shut down");
    }

    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }

    const dedupKey = makeDedupKey(event.endpointId, event.eventId);
    const existingId = this.dedupIndex.get(dedupKey);
    if (existingId !== undefined) {
      return { deliveryId: existingId, deduplicated: true };
    }

    let deliveryId = `dlv_${crypto.randomBytes(10).toString("hex")}`;
    while (this.deliveries.has(deliveryId)) {
      deliveryId = `dlv_${crypto.randomBytes(10).toString("hex")}`;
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
      maxAttempts: ep.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
    };

    this.deliveries.set(deliveryId, record);
    this.deliverySeq.set(deliveryId, ++this.seqCounter);
    this.dedupIndex.set(dedupKey, deliveryId);

    const epState = this.getOrCreateEndpointState(event.endpointId);
    epState.readyQueue.push(deliveryId);

    const persistPromise = this.markDirtyAndPersist();
    this.schedule();
    await persistPromise;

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
        (endpointId === undefined || r.endpointId === endpointId)
      ) {
        out.push({ ...r });
      }
    }
    return out;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shut down");
    }
    if (!this.started) {
      await this.start();
    }
    if (this.shuttingDown) {
      throw new Error("WebhookEngine is shut down");
    }

    const rec = this.deliveries.get(deliveryId);
    if (!rec || rec.status !== "DEAD_LETTER") {
      throw new Error(`Delivery ${deliveryId} is not in DEAD_LETTER state`);
    }

    const now = this.now();
    const ep = this.endpoints.get(rec.endpointId);
    rec.status = "PENDING";
    rec.attempts = 0;
    if (ep && ep.maxAttempts !== undefined) {
      rec.maxAttempts = ep.maxAttempts;
    }
    rec.nextAttemptAt = now;
    rec.updatedAt = now;
    delete rec.lastError;

    const snapshot: DeliveryRecord = { ...rec };

    const epState = this.getOrCreateEndpointState(rec.endpointId);
    epState.delayed.delete(deliveryId);
    epState.readyQueue.push(deliveryId);

    const persistPromise = this.markDirtyAndPersist();
    this.schedule();
    await persistPromise;

    return snapshot;
  }

  getCircuitState(endpointId: string): CircuitState {
    const epState = this.endpointStates.get(endpointId);
    if (!epState) {
      return "CLOSED";
    }
    this.refreshCircuitState(epState, this.now());
    return epState.circuitState;
  }

  private refreshCircuitState(epState: EndpointRuntimeState, now: number): void {
    if (epState.circuitState === "OPEN" && now >= epState.openUntil) {
      epState.circuitState = "HALF_OPEN";
      epState.probeInFlight = false;
    }
  }

  private promoteDueDelayed(epState: EndpointRuntimeState, now: number): void {
    if (epState.delayed.size === 0) {
      return;
    }
    const dueRecords: DeliveryRecord[] = [];
    for (const id of epState.delayed) {
      const rec = this.deliveries.get(id);
      if (!rec || rec.status !== "PENDING") {
        epState.delayed.delete(id);
        continue;
      }
      if (rec.nextAttemptAt <= now) {
        epState.delayed.delete(id);
        dueRecords.push(rec);
      }
    }
    if (dueRecords.length > 1) {
      dueRecords.sort((a, b) => {
        if (a.nextAttemptAt !== b.nextAttemptAt) {
          return a.nextAttemptAt - b.nextAttemptAt;
        }
        return (
          (this.deliverySeq.get(a.deliveryId) ?? 0) -
          (this.deliverySeq.get(b.deliveryId) ?? 0)
        );
      });
    }
    for (const rec of dueRecords) {
      epState.readyQueue.push(rec.deliveryId);
    }
  }

  private dequeueReadyRecord(
    epState: EndpointRuntimeState,
    now: number,
  ): DeliveryRecord | null {
    while (epState.readyHead < epState.readyQueue.length) {
      const id = epState.readyQueue[epState.readyHead];
      epState.readyHead += 1;

      if (
        epState.readyHead > 64 &&
        epState.readyHead * 2 >= epState.readyQueue.length
      ) {
        epState.readyQueue = epState.readyQueue.slice(epState.readyHead);
        epState.readyHead = 0;
      }

      const rec = this.deliveries.get(id);
      if (!rec || rec.status !== "PENDING") {
        continue;
      }
      if (rec.nextAttemptAt > now) {
        epState.delayed.add(id);
        continue;
      }
      return rec;
    }

    if (epState.readyHead > 0) {
      epState.readyQueue = [];
      epState.readyHead = 0;
    }
    return null;
  }

  private tryDispatchOne(endpointId: string, now: number): boolean {
    const ep = this.endpoints.get(endpointId);
    const epState = this.endpointStates.get(endpointId);
    if (!ep || !epState) {
      return false;
    }

    if (this.globalInFlight >= this.globalMaxConcurrency) {
      return false;
    }

    const maxInFlight = Math.max(1, ep.maxInFlight ?? DEFAULT_MAX_IN_FLIGHT);
    if (epState.inFlight >= maxInFlight) {
      return false;
    }

    this.refreshCircuitState(epState, now);
    if (epState.circuitState === "OPEN") {
      return false;
    }
    if (
      epState.circuitState === "HALF_OPEN" &&
      (epState.probeInFlight || epState.inFlight > 0)
    ) {
      return false;
    }

    this.promoteDueDelayed(epState, now);
    const record = this.dequeueReadyRecord(epState, now);
    if (!record) {
      return false;
    }

    record.status = "IN_FLIGHT";
    record.updatedAt = now;
    epState.inFlight += 1;
    this.globalInFlight += 1;
    if (epState.circuitState === "HALF_OPEN") {
      epState.probeInFlight = true;
    }

    void this.markDirtyAndPersist();
    this.launchHttpAttempt(ep, epState, record);
    return true;
  }

  private schedule(): void {
    if (this.shuttingDown || !this.started) {
      return;
    }

    if (this.schedulerTimer !== null) {
      clearTimeout(this.schedulerTimer);
      this.schedulerTimer = null;
    }

    const now = this.now();
    const n = this.endpointOrder.length;

    if (n > 0) {
      while (
        !this.shuttingDown &&
        this.globalInFlight < this.globalMaxConcurrency
      ) {
        let dispatched = false;
        for (let offset = 0; offset < n; offset += 1) {
          if (this.globalInFlight >= this.globalMaxConcurrency) {
            break;
          }
          const idx = (this.rrCursor + offset) % n;
          const epId = this.endpointOrder[idx];
          if (this.tryDispatchOne(epId, now)) {
            this.rrCursor = (idx + 1) % n;
            dispatched = true;
            break;
          }
        }
        if (!dispatched) {
          break;
        }
      }
    }

    this.scheduleWakeupTimer(now);
  }

  private scheduleWakeupTimer(now: number): void {
    if (this.shuttingDown || !this.started) {
      return;
    }

    let earliestWakeup = Infinity;

    for (const [epId, epState] of this.endpointStates.entries()) {
      if (!this.endpoints.has(epId)) {
        continue;
      }

      const hasReadyItems = epState.readyHead < epState.readyQueue.length;
      if (epState.circuitState === "OPEN") {
        if (hasReadyItems || epState.delayed.size > 0) {
          earliestWakeup = Math.min(earliestWakeup, epState.openUntil);
        }
      }

      for (const id of epState.delayed) {
        const rec = this.deliveries.get(id);
        if (rec && rec.status === "PENDING") {
          const effectiveAt =
            epState.circuitState === "OPEN"
              ? Math.max(rec.nextAttemptAt, epState.openUntil)
              : rec.nextAttemptAt;
          earliestWakeup = Math.min(earliestWakeup, effectiveAt);
        }
      }
    }

    if (!Number.isFinite(earliestWakeup)) {
      return;
    }

    const rawDelay = Math.max(0, earliestWakeup - now);
    const delay = this.capTimerToPollInterval
      ? Math.min(rawDelay, this.pollIntervalMs)
      : rawDelay;

    this.schedulerTimer = setTimeout(() => {
      this.schedulerTimer = null;
      this.schedule();
    }, delay);
  }

  private launchHttpAttempt(
    ep: EndpointConfig,
    epState: EndpointRuntimeState,
    record: DeliveryRecord,
  ): void {
    const timeoutMs = Math.max(1, ep.timeoutMs ?? DEFAULT_TIMEOUT_MS);
    const controller = new AbortController();
    const activeReq: ActiveRequest = {
      record,
      controller,
      timeoutTimer: null,
      timedOut: false,
      abortedForShutdown: false,
      promise: Promise.resolve(),
    };

    activeReq.timeoutTimer = setTimeout(() => {
      if (!activeReq.abortedForShutdown) {
        activeReq.timedOut = true;
        controller.abort(new Error(`Request timed out after ${timeoutMs}ms`));
      }
    }, timeoutMs);

    const run = async (): Promise<void> => {
      let resp: Response | null = null;
      let fetchError: unknown = null;

      try {
        const currentEp = this.endpoints.get(record.endpointId) ?? ep;
        const tsSec = Math.floor(this.now() / 1000);
        const sig = signPayload(record.payloadJson, tsSec, currentEp.secrets);

        resp = await fetch(currentEp.url, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-Webhook-Delivery-Id": record.deliveryId,
            "X-Webhook-Event-Id": record.eventId,
            "X-Webhook-Timestamp": String(tsSec),
            "X-Webhook-Signature": sig,
          },
          body: record.payloadJson,
          signal: controller.signal,
        });

        try {
          await resp.arrayBuffer();
        } catch (bodyErr) {
          if (
            activeReq.timedOut ||
            activeReq.abortedForShutdown ||
            isSuccessStatus(resp.status)
          ) {
            resp = null;
            throw bodyErr;
          }
        }
      } catch (err) {
        fetchError = err;
      } finally {
        if (activeReq.timeoutTimer !== null) {
          clearTimeout(activeReq.timeoutTimer);
          activeReq.timeoutTimer = null;
        }
      }

      const finishNow = this.now();
      const currentEp = this.endpoints.get(record.endpointId) ?? ep;

      if (fetchError !== null && activeReq.abortedForShutdown) {
        record.status = "PENDING";
        record.nextAttemptAt = Math.min(record.nextAttemptAt, finishNow);
        record.updatedAt = finishNow;
        epState.probeInFlight = false;
        epState.readyQueue.push(record.deliveryId);
      } else if (resp !== null && fetchError === null && isSuccessStatus(resp.status)) {
        record.attempts += 1;
        record.status = "DELIVERED";
        record.lastStatusCode = resp.status;
        record.deliveredAt = finishNow;
        delete record.lastError;
        record.updatedAt = finishNow;

        epState.probeInFlight = false;
        epState.consecutiveFailures = 0;
        if (
          epState.circuitState !== "OPEN" ||
          finishNow >= epState.openUntil
        ) {
          epState.circuitState = "CLOSED";
          epState.openUntil = 0;
        }
      } else if (
        resp !== null &&
        fetchError === null &&
        isNonRetryableClientError(resp.status)
      ) {
        record.attempts += 1;
        record.status = "DEAD_LETTER";
        record.lastStatusCode = resp.status;
        record.lastError = `HTTP ${resp.status}`;
        record.updatedAt = finishNow;

        epState.probeInFlight = false;
      } else {
        // Retryable failure: 5xx, 408, 429, network failure, or timeout
        record.attempts += 1;
        record.updatedAt = finishNow;

        if (resp !== null && fetchError === null) {
          record.lastStatusCode = resp.status;
          record.lastError = `HTTP ${resp.status}`;
        } else {
          delete record.lastStatusCode;
          if (activeReq.timedOut) {
            record.lastError = `Request timed out after ${timeoutMs}ms`;
          } else {
            record.lastError =
              fetchError instanceof Error
                ? fetchError.message
                : String(fetchError);
          }
        }

        epState.probeInFlight = false;
        epState.consecutiveFailures += 1;
        const failureThreshold = Math.max(
          1,
          currentEp.failureThreshold ?? DEFAULT_FAILURE_THRESHOLD,
        );
        const cooldownMs =
          currentEp.circuitCooldownMs ?? DEFAULT_CIRCUIT_COOLDOWN_MS;

        if (epState.circuitState === "HALF_OPEN") {
          epState.circuitState = "OPEN";
          epState.openUntil = finishNow + cooldownMs;
        } else if (
          epState.circuitState === "CLOSED" &&
          epState.consecutiveFailures >= failureThreshold
        ) {
          epState.circuitState = "OPEN";
          epState.openUntil = finishNow + cooldownMs;
        }

        if (record.attempts >= record.maxAttempts) {
          record.status = "DEAD_LETTER";
        } else {
          record.status = "PENDING";
          const retryAfterMs =
            resp !== null && fetchError === null
              ? parseRetryAfterMs(resp.headers.get("retry-after"))
              : null;
          const baseDelayMs =
            currentEp.baseRetryDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS;
          const delayMs =
            retryAfterMs !== null
              ? retryAfterMs
              : baseDelayMs * Math.pow(2, record.attempts - 1);
          record.nextAttemptAt = finishNow + delayMs;

          if (record.nextAttemptAt <= finishNow) {
            epState.readyQueue.push(record.deliveryId);
          } else {
            epState.delayed.add(record.deliveryId);
          }
        }
      }

      epState.inFlight = Math.max(0, epState.inFlight - 1);
      this.globalInFlight = Math.max(0, this.globalInFlight - 1);
      this.activeRequests.delete(activeReq);

      void this.markDirtyAndPersist();

      if (!this.shuttingDown) {
        this.schedule();
      }
      this.checkIdle();
    };

    activeReq.promise = run();
    this.activeRequests.add(activeReq);
  }

  private hasActiveOrPendingDeliveries(): boolean {
    if (this.activeRequests.size > 0 || this.globalInFlight > 0) {
      return true;
    }
    for (const r of this.deliveries.values()) {
      if (r.status === "PENDING" || r.status === "IN_FLIGHT") {
        return true;
      }
    }
    return false;
  }

  private isCompletelyIdle(): boolean {
    if (this.hasActiveOrPendingDeliveries()) {
      return false;
    }
    if (this.stateFile && this.persistedVersion < this.stateVersion) {
      return false;
    }
    return true;
  }

  private checkIdle(): void {
    if (this.idleWaiters.size === 0) {
      return;
    }
    if (!this.isCompletelyIdle()) {
      return;
    }
    const waiters = [...this.idleWaiters];
    this.idleWaiters.clear();
    for (const w of waiters) {
      if (w.timer !== null) {
        clearTimeout(w.timer);
      }
      w.resolve();
    }
  }

  async waitForIdle(timeoutMs?: number): Promise<void> {
    if (this.isCompletelyIdle()) {
      return;
    }

    return new Promise<void>((resolve, reject) => {
      const waiter: IdleWaiter = {
        resolve,
        reject,
        timer: null,
      };

      if (timeoutMs !== undefined) {
        waiter.timer = setTimeout(() => {
          this.idleWaiters.delete(waiter);
          reject(
            new Error(`waitForIdle timed out after ${timeoutMs}ms`),
          );
        }, Math.max(0, timeoutMs));
      }

      this.idleWaiters.add(waiter);
    });
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }
    this.shuttingDown = true;
    this.shutdownPromise = this.doShutdown(timeoutMs);
    return this.shutdownPromise;
  }

  private async doShutdown(timeoutMs: number): Promise<void> {
    if (this.schedulerTimer !== null) {
      clearTimeout(this.schedulerTimer);
      this.schedulerTimer = null;
    }

    if (this.startPromise) {
      await this.startPromise.catch(() => {});
    }

    if (this.activeRequests.size > 0) {
      const inflight = [...this.activeRequests].map((r) => r.promise);
      let shutdownTimer: ReturnType<typeof setTimeout> | null = null;
      let timedOut = false;

      const timeoutPromise = new Promise<void>((resolve) => {
        shutdownTimer = setTimeout(() => {
          timedOut = true;
          resolve();
        }, Math.max(0, timeoutMs));
      });

      try {
        await Promise.race([
          Promise.allSettled(inflight).then(() => {}),
          timeoutPromise,
        ]);
      } finally {
        if (shutdownTimer !== null) {
          clearTimeout(shutdownTimer);
        }
      }

      if (timedOut && this.activeRequests.size > 0) {
        const remaining = [...this.activeRequests];
        for (const req of remaining) {
          req.abortedForShutdown = true;
          if (req.timeoutTimer !== null) {
            clearTimeout(req.timeoutTimer);
            req.timeoutTimer = null;
          }
          req.controller.abort(new Error("WebhookEngine shutdown timeout"));
        }
        await Promise.allSettled(remaining.map((r) => r.promise));
      }
    }

    const now = this.now();
    for (const rec of this.deliveries.values()) {
      if (rec.status === "IN_FLIGHT") {
        rec.status = "PENDING";
        rec.nextAttemptAt = Math.min(rec.nextAttemptAt, now);
        rec.updatedAt = now;
      }
    }

    if (this.stateFile) {
      await this.markDirtyAndPersist();
    }

    if (this.idleWaiters.size > 0) {
      const idle = this.isCompletelyIdle();
      const waiters = [...this.idleWaiters];
      this.idleWaiters.clear();
      for (const w of waiters) {
        if (w.timer !== null) {
          clearTimeout(w.timer);
        }
        if (idle) {
          w.resolve();
        } else {
          w.reject(
            new Error("WebhookEngine shut down while deliveries remained pending"),
          );
        }
      }
    }
  }

  private markDirtyAndPersist(): Promise<void> {
    if (!this.stateFile) {
      return Promise.resolve();
    }

    this.stateVersion += 1;
    const targetVersion = this.stateVersion;

    return new Promise<void>((resolve, reject) => {
      this.persistWaiters.push({ targetVersion, resolve, reject });
      if (!this.persistLoopRunning) {
        void this.runPersistLoop();
      }
    });
  }

  private snapshotStateJson(): string {
    const deliveries: DeliveryRecord[] = [];
    for (const rec of this.deliveries.values()) {
      deliveries.push({ ...rec });
    }

    const dedup: PersistedStateFile["dedup"] = [];
    for (const [key, deliveryId] of this.dedupIndex.entries()) {
      const { endpointId, eventId } = parseDedupKey(key);
      dedup.push({ endpointId, eventId, deliveryId });
    }

    const payload: PersistedStateFile = {
      version: 1,
      deliveries,
      dedup,
    };
    return JSON.stringify(payload, null, 2);
  }

  private async atomicWriteState(targetFile: string, content: string): Promise<void> {
    const dir = path.dirname(targetFile);
    await fs.mkdir(dir, { recursive: true });
    const tmpFile = `${targetFile}.${process.pid}.${++this.writeSeq}.tmp`;
    await fs.writeFile(tmpFile, content, "utf8");

    let lastErr: unknown = null;
    for (let attempt = 0; attempt < 6; attempt += 1) {
      try {
        await fs.rename(tmpFile, targetFile);
        return;
      } catch (err) {
        lastErr = err;
        const code = (err as NodeJS.ErrnoException).code;
        if (code === "EPERM" || code === "EBUSY" || code === "EACCES") {
          await sleepMs(10 * (attempt + 1));
          continue;
        }
        break;
      }
    }

    await fs.unlink(tmpFile).catch(() => {});
    throw lastErr;
  }

  private async runPersistLoop(): Promise<void> {
    if (!this.stateFile) {
      return;
    }
    this.persistLoopRunning = true;

    try {
      while (this.persistedVersion < this.stateVersion) {
        const versionToWrite = this.stateVersion;
        const json = this.snapshotStateJson();

        try {
          await this.atomicWriteState(this.stateFile, json);
          this.persistedVersion = versionToWrite;

          let i = 0;
          while (i < this.persistWaiters.length) {
            if (this.persistWaiters[i].targetVersion <= this.persistedVersion) {
              const w = this.persistWaiters[i];
              this.persistWaiters.splice(i, 1);
              w.resolve();
            } else {
              i += 1;
            }
          }
          this.checkIdle();
        } catch (err) {
          const error = err instanceof Error ? err : new Error(String(err));
          const failed = this.persistWaiters.splice(0, this.persistWaiters.length);
          for (const w of failed) {
            w.reject(error);
          }
          break;
        }
      }
    } finally {
      this.persistLoopRunning = false;
      this.checkIdle();
    }
  }
}
