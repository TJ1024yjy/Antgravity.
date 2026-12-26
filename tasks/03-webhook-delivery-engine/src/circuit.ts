import type { CircuitState } from "./types.ts";

export interface DispatchDecision {
  allowed: boolean;
  isProbe: boolean;
}

export class EndpointCircuitBreaker {
  private state: CircuitState = "CLOSED";
  private consecutiveFailures = 0;
  private openUntil = 0;
  private probeInFlight = false;

  sync(now: number): void {
    if (this.state === "OPEN" && now >= this.openUntil) {
      this.state = "HALF_OPEN";
      this.probeInFlight = false;
    }
  }

  getState(now: number): CircuitState {
    this.sync(now);
    return this.state;
  }

  getOpenUntil(): number {
    return this.openUntil;
  }

  canDispatch(
    now: number,
    currentInFlight: number,
    maxInFlight: number,
  ): DispatchDecision {
    this.sync(now);
    if (this.state === "OPEN") {
      return { allowed: false, isProbe: false };
    }
    if (this.state === "HALF_OPEN") {
      if (this.probeInFlight || currentInFlight > 0) {
        return { allowed: false, isProbe: false };
      }
      return { allowed: true, isProbe: true };
    }
    if (currentInFlight >= maxInFlight) {
      return { allowed: false, isProbe: false };
    }
    return { allowed: true, isProbe: false };
  }

  markProbeDispatched(): void {
    this.probeInFlight = true;
  }

  onSuccess(wasProbe: boolean): void {
    if (wasProbe) {
      this.probeInFlight = false;
      this.state = "CLOSED";
      this.consecutiveFailures = 0;
      this.openUntil = 0;
      return;
    }
    if (this.state === "CLOSED") {
      this.consecutiveFailures = 0;
    }
  }

  onRetryableFailure(
    wasProbe: boolean,
    now: number,
    failureThreshold: number,
    circuitCooldownMs: number,
  ): void {
    if (wasProbe) {
      this.probeInFlight = false;
      this.state = "OPEN";
      this.openUntil = now + circuitCooldownMs;
      return;
    }
    if (this.state === "CLOSED") {
      this.consecutiveFailures += 1;
      if (this.consecutiveFailures >= failureThreshold) {
        this.state = "OPEN";
        this.openUntil = now + circuitCooldownMs;
        this.probeInFlight = false;
      }
    }
  }

  onNonRetryableFailure(wasProbe: boolean): void {
    if (wasProbe) {
      this.probeInFlight = false;
    }
  }

  onShutdownAbort(wasProbe: boolean): void {
    if (wasProbe) {
      this.probeInFlight = false;
    }
  }
}
