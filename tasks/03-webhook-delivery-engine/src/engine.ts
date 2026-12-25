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

interface Circuit {
  state: CircuitState;
  consecutiveFailures: number;
  openUntil: number;
  probeInFlight: boolean;
}

interface ActiveAttempt {
  controller: AbortController;
  timer: ReturnType<typeof setTimeout> | null;
  shutdownAbort: boolean;
  timedOut: boolean;
  promise: Promise<void>;
}

export class WebhookEngine {
  private readonly endpoints = new Map<string, EndpointConfig>();
  private readonly deliveries = new Map<string, DeliveryRecord>();
  private readonly dedup = new Map<string, string>();
  private readonly circuits = new Map<string, Circuit>();
  private readonly endpointInFlight = new Map<string, number>();
  private readonly activeRequests = new Map<string, ActiveAttempt>();
  private readonly globalMaxConcurrency: number;
  private readonly stateFile?: string;
  private readonly now: () => number;

  private globalInFlight = 0;
  private started = false;
  private shuttingDown = false;
  private wakeTimer: ReturnType<typeof setTimeout> | null = null;
  private scheduleTimer: ReturnType<typeof setTimeout> | null = null;
  private schedulePending = false;
  private rrIndex = 0;

  constructor(options: EngineOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    const gm = options.globalMaxConcurrency ?? 10;
    this.globalMaxConcurrency = Number.isFinite(gm) && gm >= 1 ? Math.floor(gm) : 10;
    this.stateFile = options.stateFile;
    if (this.stateFile) {
      this.loadState();
    }
  }

  registerEndpoint(config: EndpointConfig): void {
    this.endpoints.set(config.id, config);
    if (!this.circuits.has(config.id)) {
      this.circuits.set(config.id, {
        state: "CLOSED",
        consecutiveFailures: 0,
        openUntil: 0,
        probeInFlight: false,
      });
    }
    if (this.started && !this.shuttingDown) {
      this.requestSchedule();
    }
  }

  async start(): Promise<void> {
    if (this.shuttingDown) {
      throw new Error("Engine has been shut down");
    }
    if (this.started) {
      return;
    }
    this.started = true;
    this.schedule();
  }

  async enqueue(
    event: WebhookEvent,
  ): Promise<{ deliveryId: string; deduplicated: boolean }> {
    if (this.shuttingDown) {
      throw new Error("Engine is shutting down");
    }
    const ep = this.endpoints.get(event.endpointId);
    if (!ep) {
      throw new Error(`Unknown endpoint: ${event.endpointId}`);
    }
    const dedupKey = `${event.endpointId}\u0000${event.eventId}`;
    const existing = this.dedup.get(dedupKey);
    if (existing !== undefined && this.deliveries.has(existing)) {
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
      maxAttempts: Math.max(1, ep.maxAttempts ?? 4),
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
    };
    this.deliveries.set(deliveryId, record);
    this.dedup.set(dedupKey, deliveryId);
    this.persist();
    this.requestSchedule();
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
    if (this.shuttingDown) {
      throw new Error("Engine is shutting down");
    }
    const now = this.now();
    rec.status = "PENDING";
    rec.attempts = 0;
    rec.nextAttemptAt = now;
    rec.updatedAt = now;
    delete rec.lastError;
    this.persist();
    this.requestSchedule();
    return rec;
  }

  getCircuitState(endpointId: string): CircuitState {
    const c = this.getOrCreateCircuit(endpointId);
    this.refreshCircuit(c);
    return c.state;
  }

  async waitForIdle(timeoutMs: number = 5000): Promise<void> {
    const deadline = Date.now() + Math.max(0, timeoutMs);
    while (!this.isIdle()) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        return;
      }
      await new Promise<void>((resolve) => {
        setTimeout(resolve, Math.min(5, remaining));
      });
    }
  }

  async shutdown(timeoutMs: number = 5000): Promise<void> {
    this.shuttingDown = true;
    this.started = false;
    if (this.wakeTimer) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
    if (this.scheduleTimer) {
      clearTimeout(this.scheduleTimer);
      this.scheduleTimer = null;
      this.schedulePending = false;
    }
    this.persist();

    const activePromises = [...this.activeRequests.values()].map((a) => a.promise);
    if (activePromises.length > 0) {
      const finished = await this.waitPromises(activePromises, Math.max(0, timeoutMs));
      if (!finished) {
        for (const ctx of this.activeRequests.values()) {
          ctx.shutdownAbort = true;
          ctx.controller.abort();
        }
        const now = this.now();
        for (const rec of this.deliveries.values()) {
          if (rec.status === "IN_FLIGHT") {
            rec.status = "PENDING";
            rec.nextAttemptAt = now;
            rec.updatedAt = now;
            rec.lastError = "shutdown";
          }
        }
        for (const c of this.circuits.values()) {
          c.probeInFlight = false;
        }
        await this.waitPromises(activePromises, 150);
      }
    }
    if (this.wakeTimer) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
    this.persist();
  }

  private waitPromises(promises: Promise<void>[], timeoutMs: number): Promise<boolean> {
    return new Promise<boolean>((resolve) => {
      let done = false;
      const timer = setTimeout(() => {
        if (!done) {
          done = true;
          resolve(false);
        }
      }, timeoutMs);
      Promise.allSettled(promises).then(() => {
        if (!done) {
          done = true;
          clearTimeout(timer);
          resolve(true);
        }
      });
    });
  }

  private isIdle(): boolean {
    for (const rec of this.deliveries.values()) {
      if (rec.status === "PENDING" || rec.status === "IN_FLIGHT") {
        return false;
      }
    }
    return this.activeRequests.size === 0;
  }

  private getOrCreateCircuit(endpointId: string): Circuit {
    let c = this.circuits.get(endpointId);
    if (!c) {
      c = {
        state: "CLOSED",
        consecutiveFailures: 0,
        openUntil: 0,
        probeInFlight: false,
      };
      this.circuits.set(endpointId, c);
    }
    return c;
  }

  private refreshCircuit(c: Circuit): void {
    if (c.state === "OPEN" && this.now() >= c.openUntil) {
      c.state = "HALF_OPEN";
      c.probeInFlight = false;
    }
  }

  private recordCircuitSuccess(endpointId: string): void {
    const c = this.getOrCreateCircuit(endpointId);
    c.state = "CLOSED";
    c.consecutiveFailures = 0;
    c.openUntil = 0;
    c.probeInFlight = false;
  }

  private recordCircuitFailure(endpointId: string, wasProbe: boolean): void {
    const ep = this.endpoints.get(endpointId);
    const threshold = Math.max(1, ep?.failureThreshold ?? 3);
    const cooldown = Math.max(0, ep?.circuitCooldownMs ?? 300);
    const c = this.getOrCreateCircuit(endpointId);
    this.refreshCircuit(c);
    c.consecutiveFailures += 1;
    const now = this.now();
    if (wasProbe || c.state === "HALF_OPEN") {
      c.state = "OPEN";
      c.openUntil = now + cooldown;
      c.probeInFlight = false;
      c.consecutiveFailures = Math.max(c.consecutiveFailures, threshold);
    } else if (c.state === "CLOSED") {
      if (c.consecutiveFailures >= threshold) {
        c.state = "OPEN";
        c.openUntil = now + cooldown;
        c.probeInFlight = false;
      }
    } else {
      c.probeInFlight = false;
    }
  }

  private requestSchedule(): void {
    if (!this.started || this.shuttingDown) {
      return;
    }
    if (this.schedulePending) {
      return;
    }
    this.schedulePending = true;
    this.scheduleTimer = setTimeout(() => {
      this.schedulePending = false;
      this.scheduleTimer = null;
      if (this.started && !this.shuttingDown) {
        this.schedule();
      }
    }, 0);
  }

  private findDueRecord(endpointId: string, now: number): DeliveryRecord | undefined {
    let best: DeliveryRecord | undefined;
    for (const rec of this.deliveries.values()) {
      if (rec.endpointId !== endpointId || rec.status !== "PENDING") {
        continue;
      }
      if (rec.nextAttemptAt > now) {
        continue;
      }
      if (
        !best ||
        rec.createdAt < best.createdAt ||
        (rec.createdAt === best.createdAt && rec.deliveryId < best.deliveryId)
      ) {
        best = rec;
      }
    }
    return best;
  }

  private schedule(): void {
    if (!this.started || this.shuttingDown) {
      return;
    }
    if (this.wakeTimer) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
    const eps = [...this.endpoints.values()];
    if (eps.length === 0) {
      return;
    }
    const now = this.now();
    while (this.globalInFlight < this.globalMaxConcurrency) {
      let dispatched = false;
      const count = eps.length;
      for (let i = 0; i < count; i++) {
        if (this.globalInFlight >= this.globalMaxConcurrency) {
          break;
        }
        const idx = (this.rrIndex + i) % count;
        const ep = eps[idx];
        const circuit = this.getOrCreateCircuit(ep.id);
        this.refreshCircuit(circuit);
        if (circuit.state === "OPEN") {
          continue;
        }
        const inFlight = this.endpointInFlight.get(ep.id) ?? 0;
        const maxIn = Math.max(1, ep.maxInFlight ?? 2);
        if (inFlight >= maxIn) {
          continue;
        }
        let isProbe = false;
        if (circuit.state === "HALF_OPEN") {
          if (circuit.probeInFlight || inFlight > 0) {
            continue;
          }
          isProbe = true;
        }
        const rec = this.findDueRecord(ep.id, now);
        if (!rec) {
          continue;
        }
        if (isProbe) {
          circuit.probeInFlight = true;
        }
        this.rrIndex = (idx + 1) % count;
        this.startAttempt(ep, rec, isProbe);
        dispatched = true;
        break;
      }
      if (!dispatched) {
        break;
      }
    }
    this.armWakeTimer();
  }

  private armWakeTimer(): void {
    if (this.wakeTimer) {
      clearTimeout(this.wakeTimer);
      this.wakeTimer = null;
    }
    if (!this.started || this.shuttingDown) {
      return;
    }
    const now = this.now();
    let earliest = Infinity;
    for (const rec of this.deliveries.values()) {
      if (rec.status !== "PENDING" || !this.endpoints.has(rec.endpointId)) {
        continue;
      }
      let due = rec.nextAttemptAt;
      const c = this.circuits.get(rec.endpointId);
      if (c && c.state === "OPEN") {
        due = Math.max(due, c.openUntil);
      }
      if (due < earliest) {
        earliest = due;
      }
    }
    if (!Number.isFinite(earliest)) {
      return;
    }
    const delay = earliest - now;
    if (delay <= 0) {
      return;
    }
    this.wakeTimer = setTimeout(() => {
      this.wakeTimer = null;
      this.schedule();
    }, Math.max(1, Math.ceil(delay)));
  }

  private startAttempt(ep: EndpointConfig, rec: DeliveryRecord, isProbe: boolean): void {
    const now = this.now();
    rec.status = "IN_FLIGHT";
    rec.attempts += 1;
    rec.updatedAt = now;
    this.globalInFlight += 1;
    this.endpointInFlight.set(ep.id, (this.endpointInFlight.get(ep.id) ?? 0) + 1);

    const controller = new AbortController();
    const ctx: ActiveAttempt = {
      controller,
      timer: null,
      shutdownAbort: false,
      timedOut: false,
      promise: Promise.resolve(),
    };
    this.activeRequests.set(rec.deliveryId, ctx);
    this.persist();

    const timeoutMs = Math.max(1, ep.timeoutMs ?? 2000);
    ctx.timer = setTimeout(() => {
      ctx.timedOut = true;
      controller.abort();
    }, timeoutMs);

    const run = this.performAttempt(ep, rec, isProbe, ctx)
      .catch(() => {
        if (rec.status === "IN_FLIGHT") {
          const n = this.now();
          rec.status = rec.attempts >= rec.maxAttempts ? "DEAD_LETTER" : "PENDING";
          rec.nextAttemptAt = n;
          rec.updatedAt = n;
          rec.lastError = "internal error";
        }
      })
      .finally(() => {
        if (ctx.timer) {
          clearTimeout(ctx.timer);
          ctx.timer = null;
        }
        this.activeRequests.delete(rec.deliveryId);
        this.globalInFlight = Math.max(0, this.globalInFlight - 1);
        const remaining = (this.endpointInFlight.get(ep.id) ?? 1) - 1;
        this.endpointInFlight.set(ep.id, Math.max(0, remaining));
        const c = this.getOrCreateCircuit(ep.id);
        if (isProbe && ctx.shutdownAbort) {
          c.probeInFlight = false;
        }
        this.persist();
        if (!this.shuttingDown) {
          this.schedule();
        }
      });
    ctx.promise = run;
  }

  private async performAttempt(
    ep: EndpointConfig,
    rec: DeliveryRecord,
    isProbe: boolean,
    ctx: ActiveAttempt,
  ): Promise<void> {
    let statusCode: number | undefined;
    let retryAfterMs: number | undefined;
    let retryableFailure = false;
    let errorMsg: string | undefined;
    let success = false;
    let nonRetryable = false;

    try {
      const tsSec = Math.floor(this.now() / 1000);
      const sig = signPayload(rec.payloadJson, tsSec, ep.secrets);
      const resp = await fetch(ep.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Webhook-Delivery-Id": rec.deliveryId,
          "X-Webhook-Event-Id": rec.eventId,
          "X-Webhook-Timestamp": String(tsSec),
          "X-Webhook-Signature": sig,
          "Connection": "close",
        },
        body: rec.payloadJson,
        signal: ctx.controller.signal,
      });
      statusCode = resp.status;
      const retryAfter = resp.headers.get("retry-after");
      if (retryAfter !== null) {
        const trimmed = retryAfter.trim();
        if (/^\d+$/.test(trimmed)) {
          retryAfterMs = Number(trimmed) * 1000;
        }
      }
      try {
        await resp.arrayBuffer();
      } catch (bodyErr) {
        if (ctx.timedOut || ctx.shutdownAbort) {
          throw bodyErr;
        }
      }
      if (statusCode >= 200 && statusCode <= 299) {
        success = true;
      } else if (statusCode >= 400 && statusCode <= 499 && statusCode !== 408 && statusCode !== 429) {
        nonRetryable = true;
      } else {
        retryableFailure = true;
        errorMsg = `HTTP ${statusCode}`;
      }
    } catch (err) {
      if (ctx.shutdownAbort) {
        if (rec.status === "IN_FLIGHT") {
          const n = this.now();
          rec.status = "PENDING";
          rec.nextAttemptAt = n;
          rec.updatedAt = n;
          rec.lastError = "shutdown";
        }
        if (isProbe) {
          this.getOrCreateCircuit(ep.id).probeInFlight = false;
        }
        return;
      }
      retryableFailure = true;
      errorMsg = ctx.timedOut ? "timeout" : err instanceof Error ? err.message : String(err);
      if (ctx.timedOut && statusCode !== undefined) {
        rec.lastStatusCode = statusCode;
      }
    }

    if (ctx.shutdownAbort) {
      if (rec.status === "IN_FLIGHT") {
        const n = this.now();
        rec.status = "PENDING";
        rec.nextAttemptAt = n;
        rec.updatedAt = n;
        rec.lastError = "shutdown";
      }
      return;
    }

    if (success) {
      const n = this.now();
      rec.status = "DELIVERED";
      rec.deliveredAt = n;
      rec.updatedAt = n;
      rec.lastStatusCode = statusCode;
      delete rec.lastError;
      this.recordCircuitSuccess(ep.id);
      this.persist();
      return;
    }

    if (nonRetryable) {
      const n = this.now();
      rec.status = "DEAD_LETTER";
      rec.updatedAt = n;
      rec.lastStatusCode = statusCode;
      rec.lastError = `HTTP ${statusCode}`;
      if (isProbe) {
        this.getOrCreateCircuit(ep.id).probeInFlight = false;
      }
      this.persist();
      return;
    }

    if (retryableFailure) {
      const n = this.now();
      rec.updatedAt = n;
      if (statusCode !== undefined) {
        rec.lastStatusCode = statusCode;
      }
      rec.lastError = errorMsg ?? "delivery failed";
      this.recordCircuitFailure(ep.id, isProbe);
      if (rec.attempts >= rec.maxAttempts) {
        rec.status = "DEAD_LETTER";
      } else {
        rec.status = "PENDING";
        const base = Math.max(0, ep.baseRetryDelayMs ?? 50);
        const delay = retryAfterMs !== undefined ? retryAfterMs : base * Math.pow(2, rec.attempts - 1);
        rec.nextAttemptAt = this.now() + delay;
      }
      this.persist();
    }
  }

  private persist(): void {
    if (!this.stateFile) {
      return;
    }
    const data = JSON.stringify({
      version: 1,
      records: [...this.deliveries.values()],
      dedup: [...this.dedup.entries()],
    });
    const dir = path.dirname(this.stateFile);
    if (dir && dir !== ".") {
      fs.mkdirSync(dir, { recursive: true });
    }
    const tmp = `${this.stateFile}.tmp-${process.pid}-${crypto.randomBytes(4).toString("hex")}`;
    fs.writeFileSync(tmp, data, "utf8");
    try {
      fs.renameSync(tmp, this.stateFile);
    } catch {
      fs.writeFileSync(this.stateFile, data, "utf8");
      try {
        fs.unlinkSync(tmp);
      } catch {
        // ignore cleanup failure
      }
    }
  }

  private loadState(): void {
    if (!this.stateFile || !fs.existsSync(this.stateFile)) {
      return;
    }
    let parsed: any;
    try {
      parsed = JSON.parse(fs.readFileSync(this.stateFile, "utf8"));
    } catch {
      return;
    }
    if (!parsed || typeof parsed !== "object") {
      return;
    }
    const records = Array.isArray(parsed.records) ? parsed.records : [];
    const now = this.now();
    for (const raw of records) {
      if (!raw || typeof raw !== "object" || typeof raw.deliveryId !== "string") {
        continue;
      }
      const rec: DeliveryRecord = { ...raw };
      if (rec.status === "IN_FLIGHT" || rec.status === "PENDING") {
        rec.status = "PENDING";
        rec.nextAttemptAt = now;
        rec.updatedAt = now;
      }
      this.deliveries.set(rec.deliveryId, rec);
      if (rec.endpointId !== undefined && rec.eventId !== undefined) {
        this.dedup.set(`${rec.endpointId}\u0000${rec.eventId}`, rec.deliveryId);
      }
    }
    if (Array.isArray(parsed.dedup)) {
      for (const entry of parsed.dedup) {
        if (Array.isArray(entry) && typeof entry[0] === "string" && typeof entry[1] === "string") {
          if (this.deliveries.has(entry[1])) {
            this.dedup.set(entry[0], entry[1]);
          }
        }
      }
    }
  }
}
