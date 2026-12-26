import crypto from "node:crypto";
import { EndpointCircuitBreaker } from "./circuit.ts";
import { StateStore } from "./persistence.ts";
import type { PersistedState } from "./persistence.ts";
import { classifyHttpStatus, computeRetryDelayMs } from "./retry.ts";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

const DEFAULT_GLOBAL_MAX_CONCURRENCY = 10;
const DEFAULT_POLL_INTERVAL_MS = 20;
const DEFAULT_MAX_IN_FLIGHT = 2;
const DEFAULT_TIMEOUT_MS = 2000;
const DEFAULT_MAX_ATTEMPTS = 4;
const DEFAULT_BASE_RETRY_DELAY_MS = 50;
const DEFAULT_FAILURE_THRESHOLD = 3;
const DEFAULT_CIRCUIT_COOLDOWN_MS = 300;

interface InFlightEntry {
  controller: AbortController;
  timedOut: boolean;
  abortedByShutdown: boolean;
}

interface IdleWaiter {
  resolve: () => void;
}

function makeDedupKey(endpointId: string, eventId: string): string {
  return JSON.stringify([endpointId, eventId]);
}

function cloneRecord(rec: DeliveryRecord): DeliveryRecord {
  const copy: DeliveryRecord = {
    deliveryId: rec.deliveryId,
    endpointId: rec.endpointId,
    eventId: rec.eventId,
    type: rec.type,
    payloadJson: rec.payloadJson,
    status: rec.status,
    attempts: rec.attempts,
    maxAttempts: rec.maxAttempts,
    nextAttemptAt: rec.nextAttemptAt,
    createdAt: rec.createdAt,
    updatedAt: rec.updatedAt,
  };
  if (rec.deliveredAt !== undefined) {
    copy.deliveredAt = rec.deliveredAt;
  }
  if (rec.lastStatusCode !== undefined) {
    copy.lastStatusCode = rec.lastStatusCode;
  }
  if (rec.lastError !== undefined) {
    copy.lastError = rec.lastError;
  }
  return copy;
}

export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly endpointOrder: string[] = [];
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedupIndex = new Map<string, string>();
  private readonly pendingByEndpoint = new Map<string, Set<string>>();
  private readonly inFlightByEndpoint = new Map<string, number>();
  private readonly circuits = new Map<string, EndpointCircuitBreaker>();

  private readonly inFlightPromises = new Set<Promise<void>>();
  private readonly inFlightEntries = new Map<string, InFlightEntry>();
  private readonly idleWaiters = new Set<IdleWaiter>();

  private readonly globalMaxConcurrency: number;
  private readonly pollIntervalMs: number;
  private readonly now: () => number;
  private readonly stateStore: StateStore | null;

  private globalInFlight = 0;
  private rrCursor = 0;
  private wakeTimer: ReturnType<typeof setTimeout> | null = null;
  private started = false;
  private shuttingDown = false;
  private stopped = false;
  private shutdownPromise: Promise<void> | null = null;

  constructor(options: EngineOptions = {}) {
    const rawGlobalMax = options.globalMaxConcurrency ?? DEFAULT_GLOBAL_MAX_CONCURRENCY;
    this.globalMaxConcurrency =
      Number.isFinite(rawGlobalMax) && rawGlobalMax >= 1
        ? Math.floor(rawGlobalMax)
        : DEFAULT_GLOBAL_MAX_CONCURRENCY;

    const rawPoll = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.pollIntervalMs =
      Number.isFinite(rawPoll) && rawPoll >= 1
        ? Math.floor(rawPoll)
        : DEFAULT_POLL_INTERVAL_MS;

    this.now = options.now ?? (() => Date.now());
    this.stateStore = options.stateFile
      ? new StateStore(options.stateFile, () => this.createPersistedSnapshot())
      : null;
  }

  registerEndpoint(config: EndpointConfig): void {
    const isNew = !this.endpoints.has(config.id);
    this.endpoints.set(config.id, {
      ...config,
      secrets: [...config.secrets],
    });
    if (isNew) {
      this.endpointOrder.push(config.id);
    }
    this.getOrCreateCircuit(config.id);
    if (!this.pendingByEndpoint.has(config.id)) {
      this.pendingByEndpoint.set(config.id, new Set<string>());
    }
    if (!this.inFlightByEndpoint.has(config.id)) {
      this.inFlightByEndpoint.set(config.id, 0);
    }

    if (this.started && !this.shuttingDown && !this.stopped) {
      this.schedule();
    }
  }

  async start(): Promise<void> {
    if (this.shuttingDown || this.stopped) {
      throw new Error("Cannot start WebhookEngine after shutdown");
    }
    if (this.started) {
      return;
    }
    this.started = true;

    if (this.stateStore) {
      const persisted = await this.stateStore.load();
      if (persisted) {
        const now = this.now();
        let recoveredAny = false;

        for (const [key, deliveryId] of Object.entries(persisted.dedupIndex)) {
          if (!this.dedupIndex.has(key)) {
            this.dedupIndex.set(key, deliveryId);
          }
        }

        const pendingToSort = new Set<string>();
        for (const rawRec of persisted.deliveries) {
          if (this.deliveries.has(rawRec.deliveryId)) {
            continue;
          }
          const rec = cloneRecord(rawRec);
          if (rec.status === "IN_FLIGHT") {
            rec.status = "PENDING";
            rec.nextAttemptAt = Math.min(rec.nextAttemptAt, now);
            rec.updatedAt = now;
            recoveredAny = true;
          }

          this.deliveries.set(rec.deliveryId, rec);
          const dedupKey = makeDedupKey(rec.endpointId, rec.eventId);
          if (!this.dedupIndex.has(dedupKey)) {
            this.dedupIndex.set(dedupKey, rec.deliveryId);
          }

          if (rec.status === "PENDING") {
            this.addPending(rec.endpointId, rec.deliveryId);
            pendingToSort.add(rec.endpointId);
          }
        }

        for (const epId of pendingToSort) {
          this.sortPendingQueue(epId);
        }

        if (recoveredAny) {
          await this.stateStore.saveAndWait();
        }
      }
    }

    this.schedule();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.shuttingDown || this.stopped) {
      throw new Error("WebhookEngine is shutting down and cannot accept new events");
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
      maxAttempts: this.getMaxAttempts(ep),
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
    };

    this.deliveries.set(deliveryId, record);
    this.dedupIndex.set(dedupKey, deliveryId);
    this.addPending(event.endpointId, deliveryId);

    if (this.stateStore) {
      await this.stateStore.saveAndWait();
    }

    if (!this.shuttingDown && !this.stopped) {
      this.schedule();
    }

    return { deliveryId, deduplicated: false };
  }

  getDelivery(deliveryId: string): DeliveryRecord | undefined {
    const rec = this.deliveries.get(deliveryId);
    return rec ? cloneRecord(rec) : undefined;
  }

  listDeadLetters(endpointId?: string): DeliveryRecord[] {
    const out: DeliveryRecord[] = [];
    for (const rec of this.deliveries.values()) {
      if (
        rec.status === "DEAD_LETTER" &&
        (endpointId === undefined || rec.endpointId === endpointId)
      ) {
        out.push(cloneRecord(rec));
      }
    }
    return out;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    if (this.shuttingDown || this.stopped) {
      throw new Error("WebhookEngine is shutting down and cannot replay dead letters");
    }

    const rec = this.deliveries.get(deliveryId);
    if (!rec || rec.status !== "DEAD_LETTER") {
      throw new Error(`Delivery ${deliveryId} is not in DEAD_LETTER state`);
    }

    const now = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = now;
    delete rec.lastError;
    delete rec.lastStatusCode;
    delete rec.deliveredAt;
    rec.updatedAt = now;

    this.addPending(rec.endpointId, rec.deliveryId);

    if (this.stateStore) {
      await this.stateStore.saveAndWait();
    }

    const snapshot = cloneRecord(rec);

    if (!this.shuttingDown && !this.stopped) {
      this.schedule();
    }

    return snapshot;
  }

  getCircuitState(endpointId: string): CircuitState {
    const cb = this.circuits.get(endpointId);
    if (!cb) {
      return "CLOSED";
    }
    return cb.getState(this.now());
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    const deadline = Date.now() + Math.max(0, timeoutMs);

    while (true) {
      if (this.isIdle()) {
        if (this.stateStore) {
          await this.stateStore.flush(false);
        }
        if (this.isIdle() || this.stopped) {
          return;
        }
      }
      if (this.stopped) {
        return;
      }

      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new Error(`waitForIdle timed out after ${timeoutMs}ms`);
      }

      await new Promise<void>((resolve, reject) => {
        const waiter: IdleWaiter = {
          resolve: () => {
            clearTimeout(timer);
            this.idleWaiters.delete(waiter);
            resolve();
          },
        };
        const timer = setTimeout(() => {
          this.idleWaiters.delete(waiter);
          reject(new Error(`waitForIdle timed out after ${timeoutMs}ms`));
        }, remaining);
        this.idleWaiters.add(waiter);
      });
    }
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }
    this.shutdownPromise = this.performShutdown(timeoutMs);
    return this.shutdownPromise;
  }

  private async performShutdown(timeoutMs: number): Promise<void> {
    this.shuttingDown = true;
    this.clearWakeTimer();

    if (this.inFlightPromises.size > 0) {
      const allInFlight = Promise.allSettled([...this.inFlightPromises]);
      let shutdownTimer: ReturnType<typeof setTimeout> | null = null;
      let timedOut = false;

      const timeoutPromise = new Promise<void>((resolve) => {
        shutdownTimer = setTimeout(() => {
          timedOut = true;
          resolve();
        }, Math.max(0, timeoutMs));
      });

      await Promise.race([allInFlight, timeoutPromise]);
      if (shutdownTimer !== null) {
        clearTimeout(shutdownTimer);
        shutdownTimer = null;
      }

      if (timedOut && this.inFlightEntries.size > 0) {
        for (const entry of this.inFlightEntries.values()) {
          entry.abortedByShutdown = true;
          entry.controller.abort(new Error("WebhookEngine shutdown timeout"));
        }
        await Promise.allSettled([...this.inFlightPromises]);
      }
    }

    this.stopped = true;
    this.clearWakeTimer();
    this.notifyIdleWaiters();

    if (this.stateStore) {
      await this.stateStore.flush(true);
    }
  }

  private getOrCreateCircuit(endpointId: string): EndpointCircuitBreaker {
    let cb = this.circuits.get(endpointId);
    if (!cb) {
      cb = new EndpointCircuitBreaker();
      this.circuits.set(endpointId, cb);
    }
    return cb;
  }

  private addPending(endpointId: string, deliveryId: string): void {
    let set = this.pendingByEndpoint.get(endpointId);
    if (!set) {
      set = new Set<string>();
      this.pendingByEndpoint.set(endpointId, set);
    }
    set.add(deliveryId);
  }

  private sortPendingQueue(endpointId: string): void {
    const set = this.pendingByEndpoint.get(endpointId);
    if (!set || set.size <= 1) {
      return;
    }
    const sorted = [...set].sort((idA, idB) => {
      const a = this.deliveries.get(idA);
      const b = this.deliveries.get(idB);
      if (!a || !b) {
        return 0;
      }
      if (a.nextAttemptAt !== b.nextAttemptAt) {
        return a.nextAttemptAt - b.nextAttemptAt;
      }
      return a.createdAt - b.createdAt;
    });
    this.pendingByEndpoint.set(endpointId, new Set<string>(sorted));
  }

  private getMaxInFlight(ep: EndpointConfig): number {
    const v = ep.maxInFlight ?? DEFAULT_MAX_IN_FLIGHT;
    return Number.isFinite(v) && v >= 1 ? Math.floor(v) : DEFAULT_MAX_IN_FLIGHT;
  }

  private getTimeoutMs(ep: EndpointConfig): number {
    const v = ep.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    return Number.isFinite(v) && v >= 1 ? Math.floor(v) : DEFAULT_TIMEOUT_MS;
  }

  private getMaxAttempts(ep: EndpointConfig): number {
    const v = ep.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    return Number.isFinite(v) && v >= 1 ? Math.floor(v) : DEFAULT_MAX_ATTEMPTS;
  }

  private getBaseRetryDelayMs(ep: EndpointConfig): number {
    const v = ep.baseRetryDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS;
    return Number.isFinite(v) && v >= 0 ? v : DEFAULT_BASE_RETRY_DELAY_MS;
  }

  private getFailureThreshold(ep: EndpointConfig): number {
    const v = ep.failureThreshold ?? DEFAULT_FAILURE_THRESHOLD;
    return Number.isFinite(v) && v >= 1 ? Math.floor(v) : DEFAULT_FAILURE_THRESHOLD;
  }

  private getCircuitCooldownMs(ep: EndpointConfig): number {
    const v = ep.circuitCooldownMs ?? DEFAULT_CIRCUIT_COOLDOWN_MS;
    return Number.isFinite(v) && v >= 0 ? v : DEFAULT_CIRCUIT_COOLDOWN_MS;
  }

  private pickReadyDeliveryForEndpoint(
    endpointId: string,
    now: number,
  ): DeliveryRecord | null {
    const set = this.pendingByEndpoint.get(endpointId);
    if (!set || set.size === 0) {
      return null;
    }

    let best: DeliveryRecord | null = null;
    for (const deliveryId of set) {
      const rec = this.deliveries.get(deliveryId);
      if (!rec || rec.status !== "PENDING") {
        set.delete(deliveryId);
        continue;
      }
      if (rec.nextAttemptAt <= now) {
        if (
          best === null ||
          rec.nextAttemptAt < best.nextAttemptAt ||
          (rec.nextAttemptAt === best.nextAttemptAt && rec.createdAt < best.createdAt)
        ) {
          best = rec;
        }
      }
    }

    return best;
  }

  private schedule(): void {
    if (this.shuttingDown || this.stopped) {
      this.clearWakeTimer();
      return;
    }

    const now = this.now();
    const epCount = this.endpointOrder.length;

    while (this.globalInFlight < this.globalMaxConcurrency && epCount > 0) {
      let bestIdx = -1;
      let bestInFlight = Number.POSITIVE_INFINITY;
      let bestEp: EndpointConfig | null = null;
      let bestCb: EndpointCircuitBreaker | null = null;
      let bestRecord: DeliveryRecord | null = null;
      let bestIsProbe = false;

      for (let offset = 0; offset < epCount; offset++) {
        const idx = (this.rrCursor + offset) % epCount;
        const epId = this.endpointOrder[idx];
        const ep = this.endpoints.get(epId);
        if (!ep) {
          continue;
        }

        const pendingSet = this.pendingByEndpoint.get(epId);
        if (!pendingSet || pendingSet.size === 0) {
          continue;
        }

        const epInFlight = this.inFlightByEndpoint.get(epId) ?? 0;
        if (epInFlight >= bestInFlight) {
          continue;
        }

        const cb = this.getOrCreateCircuit(epId);
        const decision = cb.canDispatch(now, epInFlight, this.getMaxInFlight(ep));
        if (!decision.allowed) {
          continue;
        }

        const record = this.pickReadyDeliveryForEndpoint(epId, now);
        if (!record) {
          continue;
        }

        bestIdx = idx;
        bestInFlight = epInFlight;
        bestEp = ep;
        bestCb = cb;
        bestRecord = record;
        bestIsProbe = decision.isProbe;

        if (bestInFlight === 0) {
          break;
        }
      }

      if (bestIdx === -1 || !bestEp || !bestCb || !bestRecord) {
        break;
      }

      const pendingSet = this.pendingByEndpoint.get(bestEp.id);
      pendingSet?.delete(bestRecord.deliveryId);
      this.rrCursor = (bestIdx + 1) % epCount;

      if (bestIsProbe) {
        bestCb.markProbeDispatched();
      }

      this.dispatchDelivery(bestEp, bestCb, bestRecord, bestIsProbe, now);
    }

    this.armWakeTimer();

    if (this.isIdle()) {
      this.notifyIdleWaiters();
    }
  }

  private dispatchDelivery(
    ep: EndpointConfig,
    cb: EndpointCircuitBreaker,
    record: DeliveryRecord,
    isProbe: boolean,
    now: number,
  ): void {
    this.globalInFlight += 1;
    this.inFlightByEndpoint.set(
      ep.id,
      (this.inFlightByEndpoint.get(ep.id) ?? 0) + 1,
    );

    record.status = "IN_FLIGHT";
    record.attempts += 1;
    record.updatedAt = now;

    if (this.stateStore) {
      this.stateStore.scheduleSave();
    }

    const promise = this.executeDelivery(ep, cb, record, isProbe).finally(() => {
      this.inFlightPromises.delete(promise);
      this.inFlightEntries.delete(record.deliveryId);
      this.globalInFlight = Math.max(0, this.globalInFlight - 1);
      const cur = this.inFlightByEndpoint.get(ep.id) ?? 1;
      this.inFlightByEndpoint.set(ep.id, Math.max(0, cur - 1));

      if (!this.shuttingDown && !this.stopped) {
        this.schedule();
      } else if (this.isIdle()) {
        this.notifyIdleWaiters();
      }
    });

    this.inFlightPromises.add(promise);
  }

  private async executeDelivery(
    ep: EndpointConfig,
    cb: EndpointCircuitBreaker,
    record: DeliveryRecord,
    isProbe: boolean,
  ): Promise<void> {
    const controller = new AbortController();
    const entry: InFlightEntry = {
      controller,
      timedOut: false,
      abortedByShutdown: false,
    };
    this.inFlightEntries.set(record.deliveryId, entry);

    const timeoutMs = this.getTimeoutMs(ep);
    const reqTimer = setTimeout(() => {
      entry.timedOut = true;
      controller.abort(new Error(`Request timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    try {
      // Read latest endpoint config in case secrets or URL were rotated
      const activeEp = this.endpoints.get(ep.id) ?? ep;
      const tsSec = Math.floor(this.now() / 1000);
      const signature = signPayload(record.payloadJson, tsSec, activeEp.secrets);

      const resp = await fetch(activeEp.url, {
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

      const retryAfterHeader = resp.headers.get("retry-after");
      const status = resp.status;

      // Drain body cleanly under the abort signal so connections are never leaked
      await resp.arrayBuffer();

      const finishNow = this.now();
      record.lastStatusCode = status;
      record.updatedAt = finishNow;

      const classification = classifyHttpStatus(status);
      if (classification === "SUCCESS") {
        record.status = "DELIVERED";
        record.deliveredAt = finishNow;
        delete record.lastError;
        cb.onSuccess(isProbe);
      } else if (classification === "NON_RETRYABLE") {
        record.status = "DEAD_LETTER";
        record.lastError = `HTTP ${status}`;
        cb.onNonRetryableFailure(isProbe);
      } else {
        this.handleRetryableFailure(
          activeEp,
          cb,
          record,
          isProbe,
          finishNow,
          `HTTP ${status}`,
          retryAfterHeader,
        );
      }
    } catch (err) {
      const finishNow = this.now();
      if (entry.abortedByShutdown) {
        record.status = "PENDING";
        record.attempts = Math.max(0, record.attempts - 1);
        record.nextAttemptAt = finishNow;
        record.updatedAt = finishNow;
        this.addPending(record.endpointId, record.deliveryId);
        cb.onShutdownAbort(isProbe);
      } else {
        const activeEp = this.endpoints.get(ep.id) ?? ep;
        delete record.lastStatusCode;
        record.updatedAt = finishNow;
        const errorMsg = entry.timedOut
          ? `Request timed out after ${timeoutMs}ms`
          : err instanceof Error
            ? err.message
            : String(err);
        this.handleRetryableFailure(
          activeEp,
          cb,
          record,
          isProbe,
          finishNow,
          errorMsg,
          null,
        );
      }
    } finally {
      clearTimeout(reqTimer);
      if (this.stateStore) {
        this.stateStore.scheduleSave();
      }
    }
  }

  private handleRetryableFailure(
    ep: EndpointConfig,
    cb: EndpointCircuitBreaker,
    record: DeliveryRecord,
    isProbe: boolean,
    finishNow: number,
    errorMessage: string,
    retryAfterHeader: string | null,
  ): void {
    record.lastError = errorMessage;

    cb.onRetryableFailure(
      isProbe,
      finishNow,
      this.getFailureThreshold(ep),
      this.getCircuitCooldownMs(ep),
    );

    if (record.attempts >= record.maxAttempts) {
      record.status = "DEAD_LETTER";
      return;
    }

    const delayMs = computeRetryDelayMs(
      record.attempts,
      this.getBaseRetryDelayMs(ep),
      retryAfterHeader,
      finishNow,
    );
    record.status = "PENDING";
    record.nextAttemptAt = finishNow + delayMs;
    this.addPending(record.endpointId, record.deliveryId);
  }

  private armWakeTimer(): void {
    this.clearWakeTimer();
    if (this.shuttingDown || this.stopped) {
      return;
    }

    const now = this.now();
    let earliestFutureWake = Number.POSITIVE_INFINITY;

    for (const [epId, pendingSet] of this.pendingByEndpoint.entries()) {
      if (pendingSet.size === 0 || !this.endpoints.has(epId)) {
        continue;
      }

      const cb = this.getOrCreateCircuit(epId);
      const cbState = cb.getState(now);
      const circuitReadyAt = cbState === "OPEN" ? cb.getOpenUntil() : now;

      for (const deliveryId of pendingSet) {
        const rec = this.deliveries.get(deliveryId);
        if (!rec || rec.status !== "PENDING") {
          continue;
        }
        const effectiveReadyAt = Math.max(rec.nextAttemptAt, circuitReadyAt);
        if (effectiveReadyAt > now && effectiveReadyAt < earliestFutureWake) {
          earliestFutureWake = effectiveReadyAt;
        }
      }
    }

    if (earliestFutureWake < Number.POSITIVE_INFINITY) {
      const waitMs = Math.max(
        1,
        Math.min(earliestFutureWake - now, this.pollIntervalMs),
      );
      this.wakeTimer = setTimeout(() => {
        this.wakeTimer = null;
        this.schedule();
      }, waitMs);
    }
  }

  private clearWakeTimer(): void {
    if (this.wakeTimer !== null) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
  }

  private isIdle(): boolean {
    if (this.globalInFlight > 0) {
      return false;
    }
    for (const set of this.pendingByEndpoint.values()) {
      if (set.size > 0) {
        return false;
      }
    }
    return true;
  }

  private notifyIdleWaiters(): void {
    for (const waiter of [...this.idleWaiters]) {
      waiter.resolve();
    }
  }

  private createPersistedSnapshot(): PersistedState {
    const deliveries: DeliveryRecord[] = [];
    for (const rec of this.deliveries.values()) {
      deliveries.push(cloneRecord(rec));
    }
    const dedupIndex: Record<string, string> = {};
    for (const [key, id] of this.dedupIndex.entries()) {
      dedupIndex[key] = id;
    }
    return {
      version: 1,
      deliveries,
      dedupIndex,
    };
  }
}
