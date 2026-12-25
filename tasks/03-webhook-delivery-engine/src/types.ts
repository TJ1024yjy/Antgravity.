export type DeliveryStatus = "PENDING" | "IN_FLIGHT" | "DELIVERED" | "DEAD_LETTER";

export type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";

export interface EndpointConfig {
  id: string;
  url: string;
  secrets: string[];
  maxInFlight?: number;
  timeoutMs?: number;
  maxAttempts?: number;
  baseRetryDelayMs?: number;
  failureThreshold?: number;
  circuitCooldownMs?: number;
}

export interface WebhookEvent {
  endpointId: string;
  eventId: string;
  type: string;
  payload: Record<string, unknown>;
}

export interface DeliveryRecord {
  deliveryId: string;
  endpointId: string;
  eventId: string;
  type: string;
  payloadJson: string;
  status: DeliveryStatus;
  attempts: number;
  maxAttempts: number;
  nextAttemptAt: number;
  createdAt: number;
  updatedAt: number;
  deliveredAt?: number;
  lastStatusCode?: number;
  lastError?: string;
}

export interface EngineOptions {
  globalMaxConcurrency?: number;
  stateFile?: string;
  pollIntervalMs?: number;
  now?: () => number;
}
