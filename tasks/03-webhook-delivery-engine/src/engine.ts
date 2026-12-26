import crypto from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { signPayload } from "./signer.ts";
import type {
  CircuitState,
  DeliveryRecord,
  EndpointConfig,
  EngineOptions,
  WebhookEvent,
} from "./types.ts";

interface CircuitRuntime {
  state: CircuitState;
  failures: number;
  openUntil: number;
  probeActive: boolean;
}

interface RetryDecision {
  statusCode?: number;
  error: string;
  retryAfterMs?: number | null;
}

interface PersistedState {
  version: number;
  deliveries: DeliveryRecord[];
}

const DEDUP_SEPARATOR = "\u0000";

/**
 * Reliable asynchronous webhook engine.
 *
 * The scheduler intentionally skips endpoints whose concurrency/circuit budget
 * is exhausted and keeps scanning later endpoints, preventing one slow tenant
 * from blocking all other deliveries.
 */
export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedupIndex = new Map<string, string>();
  private readonly circuits = new Map<string, CircuitRuntime>();
  private readonly activeByEndpoint = new Map<string, number>();
  private readonly inFlight = new Set<Promise<void>>();
  private readonly controllers = new Map<string, AbortController>();

  private readonly now: () => number;
  private readonly globalMaxConcurrency: number;
  private readonly pollIntervalMs: number;
  private readonly stateFile?: string;

  private globalInFlight = 0;
  private started = false;
  private stopping = false;
  private shutdownPromise: Promise<void> | null = null;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private saveChain: Promise<void> = Promise.resolve();

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.globalMaxConcurrency = options.globalMaxConcurrency ?? 10;
    this.pollIntervalMs = options.pollIntervalMs ?? 10;
    this.stateFile = options.stateFile;
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
    if (!this.circuits.has(config.id)) {
      this.circuits.set(config.id, {
        state: "CLOSED",
        failures: 0,
        openUntil: 0,
        probeActive: false,
      });
    }
    this.kick();
  }

  async start(): Promise<void> {
    if (this.stopping) {
      throw new Error("webhook engine has been shut down");
    }
    if (this.started) {
      return;
    }

    await this.loadState();
    this.started = true;
    this.kick(0);
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.stopping || this.shutdownPromise) {
      throw new Error("webhook engine is shutting down");
    }
    if (!this.started) {
      await this.start();
    }

    const endpoint = this.endpoints.get(event.endpointId);
    if (!endpoint) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }

    const dedupKey = this.dedupKeyFor(event.endpointId, event.eventId);
    const existingId = this.dedupIndex.get(dedupKey);
    if (existingId) {
      return { deliveryId: existingId, deduplicated: true };
    }

    const deliveryId = `dlv_${crypto.randomBytes(12).toString("hex")}`;
    const timestamp = this.now();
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
      maxAttempts: endpoint.maxAttempts ?? 4,
      nextAttemptAt: timestamp,
      createdAt: timestamp,
      updatedAt: timestamp,
    };

    this.deliveries.set(deliveryId, record);
    this.dedupIndex.set(dedupKey, deliveryId);
    await this.persist();
    this.kick(0);

    return { deliveryId, deduplicated: false };
  }

  getDelivery(deliveryId: string): DeliveryRecord | undefined {
    return this.deliveries.get(deliveryId);
  }

  listDeadLetters(endpointId?: string): DeliveryRecord[] {
    const result: DeliveryRecord[] = [];
    for (const record of this.deliveries.values()) {
      if (
        record.status === "DEAD_LETTER" &&
        (!endpointId || record.endpointId === endpointId)
      ) {
        result.push(record);
      }
    }
    return result;
  }

  async replayDeadLetter(deliveryId: string): Promise<DeliveryRecord> {
    if (this.stopping || this.shutdownPromise) {
      throw new Error("webhook engine is shutting down");
    }

    const record = this.deliveries.get(deliveryId);
    if (!record || record.status !== "DEAD_LETTER") {
      throw new Error("Delivery is not in DEAD_LETTER state");
    }

    record.status = "PENDING";
    record.attempts = 0;
    record.nextAttemptAt = this.now();
    record.updatedAt = this.now();
    record.lastError = undefined;
    record.lastStatusCode = undefined;
    record.deliveredAt = undefined;

    await this.persist();
    // Let the caller observe the documented PENDING reset before dispatch
    // mutates the live record to IN_FLIGHT.
    setTimeout(() => this.kick(0), 0);
    return record;
  }

  getCircuitState(endpointId: string): CircuitState {
    const circuit = this.circuits.get(endpointId);
    if (!circuit) {
      return "CLOSED";
    }
    if (circuit.state === "OPEN" && this.now() >= circuit.openUntil) {
      circuit.state = "HALF_OPEN";
      circuit.probeActive = false;
    }
    return circuit.state;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    if (this.inFlight.size === 0) {
      return;
    }

    const active = [...this.inFlight];
    let timer: ReturnType<typeof setTimeout> | null = null;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        reject(new Error(`waitForIdle timed out after ${timeoutMs}ms`));
      }, timeoutMs);
    });

    try {
      await Promise.race([Promise.allSettled(active), timeout]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }

    this.shutdownPromise = this.doShutdown(timeoutMs);
    return this.shutdownPromise;
  }

  private async doShutdown(timeoutMs: number): Promise<void> {
    this.stopping = true;
    this.started = false;
    this.clearScheduler();

    const initialRequests = [...this.inFlight];
    if (initialRequests.length > 0) {
      await Promise.race([
        Promise.allSettled(initialRequests),
        this.delay(timeoutMs),
      ]);
    }

    if (this.inFlight.size > 0) {
      for (const controller of this.controllers.values()) {
        controller.abort(new Error("engine shutdown"));
      }
      await Promise.race([
        Promise.allSettled([...this.inFlight]),
        this.delay(1000),
      ]);
    }

    this.clearScheduler();

    // Even if an aborted request promise does not settle within the bounded
    // shutdown wait, final persisted state must not remain IN_FLIGHT.
    const shutdownTime = this.now();
    for (const record of this.deliveries.values()) {
      if (record.status === "IN_FLIGHT") {
        record.status = "PENDING";
        record.nextAttemptAt = shutdownTime;
        record.updatedAt = shutdownTime;
      }
    }

    await this.persist();
  }

  private dedupKeyFor(endpointId: string, eventId: string): string {
    return `${endpointId}${DEDUP_SEPARATOR}${eventId}`;
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
  }

  private clearScheduler(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private kick(delayMs: number = 0): void {
    if (!this.started || this.stopping) {
      return;
    }
    this.clearScheduler();
    const delay = Math.max(0, delayMs);
    if (delay === 0) {
      this.pump();
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = null;
      this.pump();
    }, delay);
  }

  private circuitFor(endpointId: string): CircuitRuntime {
    let circuit = this.circuits.get(endpointId);
    if (!circuit) {
      circuit = {
        state: "CLOSED",
        failures: 0,
        openUntil: 0,
        probeActive: false,
      };
      this.circuits.set(endpointId, circuit);
    }
    return circuit;
  }

  private pump(): void {
    if (!this.started || this.stopping) {
      return;
    }

    const currentTime = this.now();
    let wakeDelayMs: number | null = null;
    const considerWake = (targetTime?: number): void => {
      if (targetTime === undefined || !Number.isFinite(targetTime)) {
        return;
      }
      const delay = Math.max(0, targetTime - currentTime);
      wakeDelayMs = wakeDelayMs === null ? delay : Math.min(wakeDelayMs, delay);
    };

    for (const record of this.deliveries.values()) {
      if (this.globalInFlight >= this.globalMaxConcurrency) {
        considerWake(currentTime + this.pollIntervalMs);
        break;
      }
      if (record.status !== "PENDING") {
        continue;
      }
      if (record.nextAttemptAt > currentTime) {
        considerWake(record.nextAttemptAt);
        continue;
      }

      const endpoint = this.endpoints.get(record.endpointId);
      if (!endpoint) {
        // Endpoint configuration is normally registered before enqueue. Avoid
        // a hot loop if state is restored before registration.
        considerWake(currentTime + this.pollIntervalMs);
        continue;
      }

      const circuit = this.circuitFor(endpoint.id);
      if (circuit.state === "OPEN") {
        if (currentTime < circuit.openUntil) {
          considerWake(circuit.openUntil);
          continue;
        }
        circuit.state = "HALF_OPEN";
        circuit.probeActive = false;
      }

      const endpointInFlight = this.activeByEndpoint.get(endpoint.id) ?? 0;

      if (circuit.state === "HALF_OPEN") {
        if (circuit.probeActive || endpointInFlight > 0) {
          considerWake(currentTime + this.pollIntervalMs);
          continue;
        }
      } else {
        const maxInFlight = endpoint.maxInFlight ?? 2;
        if (endpointInFlight >= maxInFlight) {
          considerWake(currentTime + this.pollIntervalMs);
          continue;
        }
      }

      this.dispatch(record, endpoint, circuit);

      if (this.globalInFlight >= this.globalMaxConcurrency) {
        considerWake(currentTime + this.pollIntervalMs);
        break;
      }
    }

    if (wakeDelayMs !== null) {
      this.kick(wakeDelayMs);
    }
  }

  private dispatch(
    record: DeliveryRecord,
    endpoint: EndpointConfig,
    circuit: CircuitRuntime,
  ): void {
    const wasHalfOpenProbe = circuit.state === "HALF_OPEN";
    if (wasHalfOpenProbe) {
      circuit.probeActive = true;
    }

    record.status = "IN_FLIGHT";
    record.attempts += 1;
    record.updatedAt = this.now();
    void this.persist();

    this.globalInFlight += 1;
    this.activeByEndpoint.set(
      endpoint.id,
      (this.activeByEndpoint.get(endpoint.id) ?? 0) + 1,
    );

    const controller = new AbortController();
    this.controllers.set(record.deliveryId, controller);

    const execution = this.executeAttempt(record, endpoint, circuit, controller)
      .catch((error: unknown) => {
        // executeAttempt handles expected delivery errors. This is a last-resort
        // guard so a persistence/runtime bug cannot create an unhandled rejection.
        record.status = "PENDING";
        record.lastError = error instanceof Error ? error.message : String(error);
        record.nextAttemptAt = this.now() + this.pollIntervalMs;
        record.updatedAt = this.now();
        return this.persist();
      })
      .finally(() => {
        this.globalInFlight = Math.max(0, this.globalInFlight - 1);
        const nextCount = Math.max(
          0,
          (this.activeByEndpoint.get(endpoint.id) ?? 1) - 1,
        );
        this.activeByEndpoint.set(endpoint.id, nextCount);
        this.controllers.delete(record.deliveryId);
        if (wasHalfOpenProbe) {
          circuit.probeActive = false;
        }
        this.kick(0);
      });

    const tracked = execution.finally(() => {
      this.inFlight.delete(tracked);
    });
    this.inFlight.add(tracked);
  }

  private async executeAttempt(
    record: DeliveryRecord,
    endpoint: EndpointConfig,
    circuit: CircuitRuntime,
    controller: AbortController,
  ): Promise<void> {
    const timeoutMs = endpoint.timeoutMs ?? 2000;
    const timeoutTimer = setTimeout(() => {
      controller.abort(new Error(`timeout after ${timeoutMs}ms`));
    }, timeoutMs);

    const timestampSec = Math.floor(this.now() / 1000);
    const signature = signPayload(
      record.payloadJson,
      timestampSec,
      endpoint.secrets,
    );

    try {
      const response = await fetch(endpoint.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": record.deliveryId,
          "X-Webhook-Event-Id": record.eventId,
          "X-Webhook-Timestamp": String(timestampSec),
          "X-Webhook-Signature": signature,
        },
        body: record.payloadJson,
        signal: controller.signal,
      });

      // Drain the body so the socket can be reused.
      await response.arrayBuffer().catch(() => undefined);

      if (this.stopping) {
        record.status = "PENDING";
        record.nextAttemptAt = this.now();
        record.updatedAt = this.now();
        await this.persist();
        return;
      }

      if (response.ok) {
        await this.markDelivered(record, response.status, circuit);
        return;
      }

      const retryAfterMs = this.parseRetryAfter(
        response.headers.get("retry-after"),
      );
      const retryableStatus =
        response.status === 408 ||
        response.status === 429 ||
        response.status >= 500;

      if (
        response.status >= 400 &&
        response.status < 500 &&
        !retryableStatus
      ) {
        await this.markNonRetryableFailure(
          record,
          response.status,
          `HTTP ${response.status}`,
        );
        return;
      }

      await this.scheduleRetry(record, endpoint, circuit, {
        statusCode: response.status,
        error: `HTTP ${response.status}`,
        retryAfterMs,
      });
    } catch (error) {
      if (this.stopping) {
        record.status = "PENDING";
        record.nextAttemptAt = this.now();
        record.updatedAt = this.now();
        await this.persist();
        return;
      }

      const abortedByTimeout =
        controller.signal.aborted &&
        !(error instanceof Error && error.message.includes("engine shutdown"));
      const message = abortedByTimeout
        ? `timeout after ${timeoutMs}ms`
        : error instanceof Error
          ? error.message
          : String(error);

      await this.scheduleRetry(record, endpoint, circuit, { error: message });
    } finally {
      clearTimeout(timeoutTimer);
    }
  }

  private parseRetryAfter(value: string | null): number | null {
    if (value === null) {
      return null;
    }
    const trimmed = value.trim();
    if (!/^\d+$/.test(trimmed)) {
      return null;
    }
    const seconds = Number(trimmed);
    if (!Number.isSafeInteger(seconds) || seconds < 0) {
      return null;
    }
    return seconds * 1000;
  }

  private async markDelivered(
    record: DeliveryRecord,
    statusCode: number,
    circuit: CircuitRuntime,
  ): Promise<void> {
    const timestamp = this.now();
    record.status = "DELIVERED";
    record.lastStatusCode = statusCode;
    record.lastError = undefined;
    record.deliveredAt = timestamp;
    record.updatedAt = timestamp;

    circuit.state = "CLOSED";
    circuit.failures = 0;
    circuit.openUntil = 0;
    circuit.probeActive = false;

    await this.persist();
  }

  private async markNonRetryableFailure(
    record: DeliveryRecord,
    statusCode: number,
    error: string,
  ): Promise<void> {
    record.status = "DEAD_LETTER";
    record.lastStatusCode = statusCode;
    record.lastError = error;
    record.updatedAt = this.now();
    await this.persist();
  }

  private async scheduleRetry(
    record: DeliveryRecord,
    endpoint: EndpointConfig,
    circuit: CircuitRuntime,
    decision: RetryDecision,
  ): Promise<void> {
    const timestamp = this.now();
    record.lastStatusCode = decision.statusCode;
    record.lastError = decision.error;

    this.recordRetryableFailure(endpoint, circuit, timestamp);

    if (record.attempts >= record.maxAttempts) {
      record.status = "DEAD_LETTER";
      record.updatedAt = timestamp;
      await this.persist();
      return;
    }

    let delayMs: number;
    if (decision.retryAfterMs !== null && decision.retryAfterMs !== undefined) {
      delayMs = decision.retryAfterMs;
    } else {
      const baseDelay = endpoint.baseRetryDelayMs ?? 50;
      delayMs = baseDelay * 2 ** Math.max(0, record.attempts - 1);
    }

    record.status = "PENDING";
    record.nextAttemptAt = timestamp + delayMs;
    record.updatedAt = timestamp;
    await this.persist();
  }

  private recordRetryableFailure(
    endpoint: EndpointConfig,
    circuit: CircuitRuntime,
    timestamp: number,
  ): void {
    const threshold = endpoint.failureThreshold ?? 3;
    const cooldownMs = endpoint.circuitCooldownMs ?? 300;

    circuit.failures += 1;
    if (circuit.state === "HALF_OPEN" || circuit.failures >= threshold) {
      circuit.state = "OPEN";
      circuit.openUntil = timestamp + cooldownMs;
      circuit.probeActive = false;
    }
  }

  private async loadState(): Promise<void> {
    if (!this.stateFile) {
      return;
    }

    let raw: string;
    try {
      raw = await readFile(this.stateFile, "utf8");
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        return;
      }
      throw error;
    }

    const parsed = JSON.parse(raw) as PersistedState;
    const records = Array.isArray(parsed.deliveries) ? parsed.deliveries : [];
    const timestamp = this.now();

    for (const record of records) {
      if (!record || typeof record.deliveryId !== "string") {
        continue;
      }

      // A process killed while requests were in flight cannot know whether the
      // remote endpoint processed them. At-least-once delivery requires retry.
      if (record.status === "IN_FLIGHT") {
        record.status = "PENDING";
        record.nextAttemptAt = timestamp;
        record.updatedAt = timestamp;
      }

      this.deliveries.set(record.deliveryId, record);
      this.dedupIndex.set(
        this.dedupKeyFor(record.endpointId, record.eventId),
        record.deliveryId,
      );
    }
  }

  private persist(): Promise<void> {
    if (!this.stateFile) {
      return Promise.resolve();
    }

    this.saveChain = this.saveChain
      .then(() => this.writeStateAtomically())
      .catch(() => {
        // Persistence errors should not crash delivery scheduling. The next
        // state transition will retry the atomic write.
      });
    return this.saveChain;
  }

  private async writeStateAtomically(): Promise<void> {
    if (!this.stateFile) {
      return;
    }

    const directory = path.dirname(this.stateFile);
    await mkdir(directory, { recursive: true });

    const state: PersistedState = {
      version: 1,
      deliveries: [...this.deliveries.values()],
    };
    const temporaryFile = `${this.stateFile}.tmp-${process.pid}-${crypto
      .randomBytes(6)
      .toString("hex")}`;

    await writeFile(temporaryFile, JSON.stringify(state), "utf8");
    await rename(temporaryFile, this.stateFile);
  }
}
