import crypto from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import type { DeliveryRecord } from "./types.ts";

export interface PersistedState {
  version: 1;
  deliveries: DeliveryRecord[];
  dedupIndex: Record<string, string>;
}

interface PersistWaiter {
  epoch: number;
  resolve: () => void;
  reject: (err: unknown) => void;
}

export class StateStore {
  private readonly filePath: string;
  private readonly getSnapshot: () => PersistedState;
  private requestedEpoch = 0;
  private flushedEpoch = 0;
  private running: Promise<void> | null = null;
  private waiters: PersistWaiter[] = [];

  constructor(filePath: string, getSnapshot: () => PersistedState) {
    this.filePath = filePath;
    this.getSnapshot = getSnapshot;
  }

  async load(): Promise<PersistedState | null> {
    try {
      const raw = await fs.readFile(this.filePath, "utf8");
      const parsed = JSON.parse(raw) as Partial<PersistedState>;
      const deliveries = Array.isArray(parsed.deliveries) ? parsed.deliveries : [];
      const dedupIndex =
        parsed.dedupIndex && typeof parsed.dedupIndex === "object"
          ? (parsed.dedupIndex as Record<string, string>)
          : {};
      return {
        version: 1,
        deliveries,
        dedupIndex,
      };
    } catch (err) {
      if ((err as NodeJS.ErrnoException)?.code === "ENOENT") {
        return null;
      }
      throw err;
    }
  }

  scheduleSave(): void {
    this.requestedEpoch += 1;
    this.ensureLoop();
  }

  saveAndWait(): Promise<void> {
    const targetEpoch = ++this.requestedEpoch;
    return new Promise<void>((resolve, reject) => {
      this.waiters.push({ epoch: targetEpoch, resolve, reject });
      this.ensureLoop();
    });
  }

  flush(force: boolean = false): Promise<void> {
    if (force) {
      return this.saveAndWait();
    }
    if (this.flushedEpoch >= this.requestedEpoch && !this.running) {
      return Promise.resolve();
    }
    const targetEpoch = this.requestedEpoch;
    return new Promise<void>((resolve, reject) => {
      this.waiters.push({ epoch: targetEpoch, resolve, reject });
      this.ensureLoop();
    });
  }

  private ensureLoop(): void {
    if (this.running) {
      return;
    }
    this.running = this.runLoop().finally(() => {
      this.running = null;
      if (this.flushedEpoch < this.requestedEpoch) {
        this.ensureLoop();
      }
    });
  }

  private async runLoop(): Promise<void> {
    while (this.flushedEpoch < this.requestedEpoch) {
      const targetEpoch = this.requestedEpoch;
      const snapshot = this.getSnapshot();
      const json = JSON.stringify(snapshot, null, 2);
      try {
        await this.atomicWrite(json);
        this.flushedEpoch = targetEpoch;
        this.resolveWaiters(targetEpoch);
      } catch (err) {
        this.flushedEpoch = targetEpoch;
        this.rejectWaiters(targetEpoch, err);
      }
    }
  }

  private resolveWaiters(upToEpoch: number): void {
    const remaining: PersistWaiter[] = [];
    for (const w of this.waiters) {
      if (w.epoch <= upToEpoch) {
        w.resolve();
      } else {
        remaining.push(w);
      }
    }
    this.waiters = remaining;
  }

  private rejectWaiters(upToEpoch: number, err: unknown): void {
    const remaining: PersistWaiter[] = [];
    for (const w of this.waiters) {
      if (w.epoch <= upToEpoch) {
        w.reject(err);
      } else {
        remaining.push(w);
      }
    }
    this.waiters = remaining;
  }

  private async atomicWrite(content: string): Promise<void> {
    const dir = path.dirname(this.filePath);
    await fs.mkdir(dir, { recursive: true });
    const tmpName = `.${path.basename(this.filePath)}.${process.pid}.${Date.now()}.${crypto.randomBytes(4).toString("hex")}.tmp`;
    const tmpPath = path.join(dir, tmpName);
    try {
      await fs.writeFile(tmpPath, content, "utf8");
      await this.renameWithRetry(tmpPath, this.filePath);
    } catch (err) {
      await fs.unlink(tmpPath).catch(() => {});
      throw err;
    }
  }

  private async renameWithRetry(src: string, dest: string): Promise<void> {
    const maxRetries = 4;
    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        await fs.rename(src, dest);
        return;
      } catch (err) {
        const code = (err as NodeJS.ErrnoException)?.code;
        if (
          (code === "EPERM" || code === "EBUSY" || code === "EACCES") &&
          attempt < maxRetries
        ) {
          await new Promise<void>((r) => setTimeout(r, 10 * (attempt + 1)));
          continue;
        }
        throw err;
      }
    }
  }
}
