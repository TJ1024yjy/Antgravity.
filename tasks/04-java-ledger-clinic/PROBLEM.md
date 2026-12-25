# Task 04: Production Ledger Deadlock, Leak & Slow-Query Clinic (Java 21)

## 线上故障背景

`src/main/java/ledger/` 是一个基于 Java 21 标准库的金融清结算与对账核心服务。
单线程冒烟测试（`SmokeTest`）目前可以全部通过，但该服务上线压测后连续触发 5 类 P0 线上故障：
1. 高并发双向转账（`A -> B` 与 `B -> A` 同时发生）时服务**几秒内死锁卡死**；
2. 批量清结算在中间某笔余额不足失败时，前面已执行的转账**未回滚**，导致账务撕裂，且同一批次重试会重复扣款；
3. 当流水量达到 5 万条后，`queryLedger` 接口耗时飙升，且在有新交易并发写入时翻页会出现**重复或漏项**；
4. 运行一段时间后进程堆内存持续上涨（缓存无界增长），且线程池复用的工作线程上出现**跨请求上下文串号**；
5. 内置 HTTP 服务在高并发下请求计数不准、未限制并发线程数，且关闭后资源未彻底释放。

你的任务是自行排查 `src/main/java/ledger/` 下的全部源码，定位根因并完成修复（仅使用 Java 21 标准库，不引入第三方 jar），同时**保持所有公开类、Record、异常与方法签名完全兼容**。

---

## 公开 API 约定（不可破坏）

包名：`ledger`

- `LedgerException extends RuntimeException`
- `TransferInstruction(String fromAccountId, String toAccountId, long amountCents, String note)`
- `LedgerEntry(String txId, String accountId, String counterpartyId, long deltaCents, long timestampMs, String note)`
- `PageResult(List<LedgerEntry> items, String nextCursor)`
- `AuditCache(int maxEntries)`
  - `put(String key, byte[] value)`
  - `get(String key) -> byte[]`
  - `size() -> int`
  - `static String currentRequestId()`
  - `static <T> T withRequestContext(String requestId, Supplier<T> action)`
- `LedgerEngine`
  - `LedgerEngine()` / `LedgerEngine(int maxAuditEntries)`
  - `createAccount(String accountId, long initialBalanceCents)`
  - `getBalance(String accountId) -> long`
  - `getTotalSystemBalance() -> long`
  - `transfer(String fromAccountId, String toAccountId, long amountCents, String note) -> String`（返回 `txId`）
  - `applySettlementBatch(String batchId, List<TransferInstruction> instructions) -> List<String>`
  - `queryLedger(String accountId, long fromEpochMs, long toEpochMs, String cursor, int limit) -> PageResult`
  - `recordEntryForTesting(String accountId, String counterpartyId, long deltaCents, long timestampMs, String note) -> String`（供压测快速注入历史流水）
  - `getAuditCacheSize() -> int`
  - `getAuditPayload(String txId) -> byte[]`
- `LedgerHttpServer implements AutoCloseable`
  - `LedgerHttpServer(LedgerEngine engine, int port, int maxThreads)`
  - `start() -> int`（返回实际监听端口，支持传入 `port = 0` 自动分配）
  - `getTotalRequests() -> long`
  - `getActiveThreadsBound() -> int`
  - `close()`

> 注意：不要删除或削弱 `src/test/java/ledger/SmokeTest.java`。

---

## 详细 SLA 与工程验收规范

### 1. 无死锁并发转账与总账守恒

- `transfer(from, to, amountCents, note)`：
  - 参数校验：`amountCents <= 0`、`from == null || to == null`、`from.equals(to)`（禁止自转账）或任一账户不存在时，抛出 `IllegalArgumentException` 或 `LedgerException`，且不得修改任何账户余额。
  - 若 `from` 余额不足（`balance < amountCents`），抛出 `LedgerException`，不得修改余额。
  - 并发下必须**绝对无死锁**（例如 16 个线程对同一对账户 `A <-> B` 及环形 `A -> B -> C -> A` 并发执行数千次双向转账，必须在数秒内全部完成，绝不卡死）。
  - 并发下**总账严格守恒**：任意时刻 `getTotalSystemBalance()` 必须等于所有账户初始余额之和，且任何账户余额绝不为负。
  - 每次成功转账必须同时为 `from`（`-amountCents`）与 `to`（`+amountCents`）写入对应的 `LedgerEntry` 流水。

### 2. 批量清结算：All-or-Nothing 原子性 + 批次幂等

- `applySettlementBatch(batchId, instructions)`：
  - `batchId` 不能为空白字符串（否则抛 `IllegalArgumentException`）。
  - **幂等性**：若同一 `batchId` 曾成功提交，再次调用（即使并发重放）必须**直接返回首次提交生成的 `txId` 列表**，不得重复扣款或重复写入流水；若之前某次 `batchId` 因校验/余额不足而**失败回滚**，不得污染该 `batchId`（待余额补足后仍可重试成功）。
  - **All-or-Nothing 原子性**：整批涉及的所有账户必须在无死锁的前提下原子锁定校验并提交；若批次中任意一笔转账（例如第 5 笔）余额不足、账户不存在、自转账或金额 `<= 0`，**整批必须彻底回滚**（前 4 笔的余额变更和流水均不得生效），并抛出异常。
  - 批次内顺序链式转账必须支持（例如批次内第 1 笔 `A -> B 100`，第 2 笔 `B -> C 100`，即使 `B` 原本余额为 0，在批内收到 100 后应能成功转给 `C`！）。

### 3. 高性能索引查询与稳定 Cursor 游标分页

- `queryLedger(accountId, fromEpochMs, toEpochMs, cursor, limit)`：
  - 仅返回 `accountId` 满足 `fromEpochMs <= timestampMs <= toEpochMs` 的流水。
  - `limit` 必须满足 `1 <= limit <= 200`（越界抛 `IllegalArgumentException`）。
  - **确定性排序**：严格按 **`timestampMs DESC, txId DESC`** 降序排列。
  - **稳定游标分页（Keyset / Cursor Pagination）**：
    - `cursor == null || cursor.isEmpty()` 表示第一页；若还有更多记录，返回的 `nextCursor` 非空，否则为 `null`。
    - 传入上一页的 `nextCursor` 获取下一页时，必须基于上一页最后一条记录的 `(timestampMs, txId)` 游标位置继续向后取，**即使翻页期间该账户有更新时间戳的新交易写入，后续页也不得出现重复或漏项**！
    - 传入非法格式 `cursor` 抛出 `IllegalArgumentException`。
  - **性能 SLA**：当系统中已存在 **50,000 条**流水（分布在不同账户与时间戳）时，连续执行 **200 次**随机账户的时间区间分页查询，总耗时必须 **`< 250 ms`**（禁止每次全量扫描所有账户流水）。

### 4. 有界 LRU 审计缓存与 `ThreadLocal` 清理

- `AuditCache(maxEntries)`：
  - 必须严格遵守容量上限 `size() <= maxEntries`（`maxEntries >= 1`），采用 **LRU（最近最少使用）淘汰策略**，且必须并发安全。
  - `get(key)` 命中时更新其最近使用顺序；返回 defensive copy 或不可变视图均可，但缓存条数绝不得超过 `maxEntries`。
- `AuditCache.withRequestContext(requestId, action)`：
  - 在 `action` 执行期间，`AuditCache.currentRequestId()` 返回传入的 `requestId`；
  - 无论 `action` 正常返回还是抛出异常，退出后都必须恢复/清理 `ThreadLocal`（若原本无外层上下文，退出后 `currentRequestId()` 必须为 `null`），**严禁在线程池复用时将上一请求的 `requestId` 泄漏给下一个任务**！

### 5. HTTP 服务线程池边界、原子指标与优雅关闭

- `LedgerHttpServer(engine, port, maxThreads)`：
  - 端点：
    - `GET /health` -> `200` JSON `{"status":"ok"}`
    - `GET /metrics` -> `200` JSON 包含 `"totalRequests": <精确整数>`
    - `GET /accounts/{id}` -> 存在返回 `200` `{"accountId":"...","balanceCents":...}`，不存在返回 `404`
  - 必须使用**有界线程池**（最大线程数不超过 `maxThreads`，且 `getActiveThreadsBound()` 返回 `maxThreads`），严禁每请求新建无界线程。
  - `getTotalRequests()` 必须在高并发下严格精确（使用原子计数，不得丢失计数；可按收到的全部 HTTP 请求计数，不含或含 `/metrics` 均可，隐藏测试仅校验 N 次 `/health` 并发请求后 `getTotalRequests() >= N` 且增量精确等于 `N`）。
  - `close()` 必须停止 `HttpServer` 并 `shutdown` 内部线程池，释放监听端口与工作线程（无线程泄漏）。

---

## 本地编译与运行

```bash
mkdir -p build
javac -d build $(find src -name '*.java')
java -ea -cp build ledger.SmokeTest
```
