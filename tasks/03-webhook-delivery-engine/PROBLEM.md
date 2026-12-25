# Task 03: Reliable Async Webhook Delivery Engine (TypeScript / Node 22)

## 背景

`src/` 目录下是一个异步 Webhook 投递引擎的初始原型（基于 Node.js 22 原生 TypeScript，零第三方依赖）。
当前代码能够跑通基础冒烟测试（`node --test tests/smoke.test.ts`），但在线上多租户异步事件投递场景下存在严重缺陷：签名不支持密钥轮换与防重放校验、重复事件会反复投递、单个慢下游会拖垮全局队列（队头阻塞）、不可重试的 `4xx` 仍会盲目重试、超时请求不会真正中止、缺少熔断保护、无死信队列重放与重启持久化能力。

你的任务是在**保持导出类型与公共方法签名兼容**的前提下，重构 `src/` 下的代码，严格满足以下全部工程规范（仅使用 Node.js 22 标准库，不要安装第三方 npm 包）。

---

## 导出接口约定（不可破坏）

- `src/types.ts`：保持 `EndpointConfig`, `WebhookEvent`, `DeliveryStatus`, `DeliveryRecord`, `CircuitState`, `EngineOptions` 导出类型兼容。
- `src/signer.ts`：
  - `signPayload(payload: string, timestampSec: number, secrets: string[]): string`
  - `verifySignature(payload: string, signatureHeader: string, secrets: string[], nowMs?: number, toleranceSec?: number): boolean`
- `src/engine.ts`：导出 `WebhookEngine` 类，包含：
  - `constructor(options?: EngineOptions)`
  - `registerEndpoint(config: EndpointConfig): void`
  - `start(): Promise<void>`
  - `enqueue(event: WebhookEvent): Promise<{ deliveryId: string; deduplicated: boolean }>`
  - `getDelivery(deliveryId: string): DeliveryRecord | undefined`
  - `listDeadLetters(endpointId?: string): DeliveryRecord[]`
  - `replayDeadLetter(deliveryId: string): Promise<DeliveryRecord>`
  - `getCircuitState(endpointId: string): CircuitState`
  - `waitForIdle(timeoutMs?: number): Promise<void>`
  - `shutdown(timeoutMs?: number): Promise<void>`

> 提示：不要删除或削弱 `tests/smoke.test.ts`。Node 22 原生直接运行 `.ts` 文件（注意 ESM 相对导入需保留 `.ts` 后缀，且只使用 type-stripping 兼容语法，如 `import type`、避免 `enum` 和参数属性简写 `constructor(private x: number)`）。

---

## 详细工程规范

### 1. HMAC-SHA256 防重放签名与密钥轮换（`src/signer.ts` + HTTP Header）

- **签名格式**：
  - 签名输入字符串为：`${timestampSec}.${payload}`（UTF-8）。
  - 对 `secrets` 数组中的每个非空密钥分别计算 `HMAC-SHA256`（十六进制小写），输出头格式：
    `t=<timestampSec>,v1=<hex1>`（多密钥轮换时为 `t=<timestampSec>,v1=<hex1>,v1=<hex2>`）。
  - 若 `secrets` 为空数组，抛出错误。
- **投递请求头**：每次 HTTP `POST` 投递必须携带：
  - `Content-Type: application/json`
  - `X-Webhook-Delivery-Id: <deliveryId>`
  - `X-Webhook-Event-Id: <eventId>`
  - `X-Webhook-Timestamp: <timestampSec>`（整数秒）
  - `X-Webhook-Signature: <signPayload(...)>`
- **验签逻辑 `verifySignature(payload, signatureHeader, secrets, nowMs = Date.now(), toleranceSec = 300)`**：
  - 解析 `t=` 与所有 `v1=` 签名段；格式非法、缺少 `t` 或无 `v1` 一律返回 `false`。
  - 时间戳防重放：若 `Math.abs(Math.floor(nowMs / 1000) - t) > toleranceSec`，返回 `false`。
  - 任意一个提供的 `secret` 计算出的签名与头中的任意一个 `v1` 匹配即通过（支持双密钥平滑轮换）；比对必须使用 `crypto.timingSafeEqual`（需先校验长度一致，避免抛出异常）。

---

### 2. 幂等去重、每端并发控制与防队头阻塞

- **幂等去重**：
  - `enqueue(event)` 必须按 `(event.endpointId, event.eventId)` 去重。
  - 若同一 `(endpointId, eventId)` 已存在，返回 `{ deliveryId: existingId, deduplicated: true }`，**绝不得**重复投递或重置已有投递记录。
  - 若 `endpointId` 未注册，抛出错误；若引擎已调用 `shutdown()`，拒绝新入队并抛出错误。
- **并发控制与公平调度**：
  - 每个 endpoint 支持 `maxInFlight`（默认 `2`），任意时刻发往该 endpoint 的在途 HTTP 请求数**严禁超过 `maxInFlight`**。
  - 引擎全局支持 `globalMaxConcurrency`（默认 `10`），任意时刻所有 endpoint 的总在途 HTTP 请求数**严禁超过 `globalMaxConcurrency`**。
  - **防队头阻塞（Head-of-Line Blocking）**：如果 Endpoint A 响应很慢（例如每次 300ms）且有大量积压任务，Endpoint B 的快速任务必须能够并发执行并迅速完成，绝不能被 Endpoint A 阻塞。

---

### 3. 状态码分类、超时中断、指数退避与 `Retry-After`

- **请求超时**：
  - 每次 HTTP 投递必须遵守 `endpoint.timeoutMs`（默认 `2000`），使用 `AbortController` 真正中止超时请求，并将超时视为可重试失败。
- **状态码分类**：
  - `2xx`（`200..299`）：标记为 `DELIVERED`，记录 `deliveredAt`、`lastStatusCode`。
  - **不可重试 `4xx`**（`400..499` 中**除 `408` 和 `429` 外**，如 `400`, `401`, `403`, `404`, `422`）：立即标记为 `DEAD_LETTER`，**不再进行任何重试**！
  - **可重试失败**（`5xx`、`408`、`429`、网络错误、超时）：
    - 若当前 `attempts >= maxAttempts`（默认 `endpoint.maxAttempts ?? 4`），标记为 `DEAD_LETTER`；
    - 否则进入重试调度（状态为 `PENDING`），退避延迟计算为：
      - 若响应带合法的 `Retry-After` 头（非负整数秒），使用 `retryAfterSec * 1000` ms；
      - 否则使用指数退避：`baseRetryDelayMs * 2^(attempts - 1)`（默认 `baseRetryDelayMs = 50` ms，便于测试可配置）。

---

### 4. Per-Endpoint 熔断器（Circuit Breaker）

每个 endpoint 独立维护熔断状态（`CLOSED` / `OPEN` / `HALF_OPEN`），可通过 `getCircuitState(endpointId)` 查询：
- 初始状态为 `CLOSED`。
- **熔断触发**：当某个 endpoint 的**可重试失败**（`5xx` / `408` / `429` / 网络错误 / 超时）连续达到 `failureThreshold`（默认 `endpoint.failureThreshold ?? 3`）次时，状态切换为 `OPEN`，记录冷却截止时间 `openUntil = now + circuitCooldownMs`（默认 `circuitCooldownMs = 300` ms）。
  - 注意：`2xx` 成功会将连续失败计数清零。
- **`OPEN` 阶段行为**：
  - 在冷却期内（`now < openUntil`），引擎**不得**向该 endpoint 发送新的 HTTP 请求（队列中的待投递任务应等待至冷却期结束后再调度，而不是立刻消耗重试次数丢进死信！）。
- **`HALF_OPEN` 探测阶段**：
  - 冷却期到达后（`now >= openUntil`），状态转为 `HALF_OPEN`，**仅放行 1 个探测请求（probe）**；在探测结果返回前，该 endpoint 的其他任务不得并发放行。
  - 若探测请求成功（`2xx`）：熔断器恢复 `CLOSED`，失败计数清零，恢复正常并发调度。
  - 若探测请求再次遭遇可重试失败：熔断器立即重新切回 `OPEN` 并开启新一轮 `circuitCooldownMs` 冷却。

---

### 5. 死信队列（DLQ）、磁盘持久化与优雅停机

- **DLQ 管理**：
  - `listDeadLetters(endpointId?)` 返回所有状态为 `DEAD_LETTER` 的投递记录（若传入 `endpointId` 则按其过滤）。
  - `replayDeadLetter(deliveryId)`：
    - 若记录不存在或当前状态不是 `DEAD_LETTER`，抛出错误；
    - 否则将该记录的 `status` 重置为 `PENDING`、`attempts` 重置为 `0`、`nextAttemptAt` 设为立即可执行、清空 `lastError`，重新加入调度队列并返回更新后的记录（若对应 endpoint 熔断器处于 `OPEN`，重放可正常在熔断恢复或重置后投递；为明确起见，若 `replayDeadLetter` 时该 endpoint 的熔断器已过冷却期则正常探测，若处于 `CLOSED` 则立即投递）。
- **持久化与重启恢复（`options.stateFile`）**：
  - 若构造 `WebhookEngine` 时传入 `stateFile` 路径，引擎必须在状态变更与 `shutdown()` 时将所有投递记录与去重索引持久化到该文件（使用原子写：先写临时文件再 `rename`）。
  - 当新的 `WebhookEngine` 实例使用相同的 `stateFile` 并调用 `start()` 时，必须自动加载之前的去重记录、死信记录以及所有未完成（`PENDING` 或上次停机时仍在 `IN_FLIGHT` 的）任务并继续投递；已 `DELIVERED` 的记录不得被重复投递。
- **优雅停机 `shutdown(timeoutMs = 5000)`**：
  - 立即停止接收新 `enqueue`、停止派发新的待调度任务、清理所有内部定时器（避免 Node 进程泄漏句柄）。
  - 等待当前已在途（`IN_FLIGHT`）的请求完成（最多等待 `timeoutMs`，超时后中止未完成请求并将其恢复为 `PENDING` 以便重启后重投）。
  - 持久化最终状态后返回。

---

## 本地运行与测试

```bash
node --test tests/smoke.test.ts
```

提示：`tests/smoke.test.ts` 仅验证最基础的单条投递流程，建议自行编写覆盖并发水位、防队头阻塞、超时中止、熔断状态机与重启恢复的完整测试。
