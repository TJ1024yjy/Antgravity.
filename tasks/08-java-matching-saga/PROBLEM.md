# Task 08 [L5]: Fine-Grained Concurrent Limit Order Book & Crash-Recoverable Saga Engine (Java 21)

## 背景

`src/main/java/exchange/` 是一个基于 Java 21 标准库的交易所撮合引擎与分布式 Saga 编排器原型（零第三方依赖）。
初始代码能跑通最简单的单笔挂单与撮合冒烟测试（`exchange.SmokeTest`），但完全不具备生产级交易所与分布式事务能力。

特别说明：**本题明确禁止使用单把全局粗锁（Global Coarse Lock）序列化所有交易对**——隐藏测试内置了**慢监听器符号隔离压测**，任何在全局加粗锁的实现都会被直接检测并判为失败。

---

## 公开 API 约定（不可破坏）

包名：`exchange`

- 枚举：`Side(BUY, SELL)`、`OrderType(LIMIT, MARKET, IOC, FOK, POST_ONLY)`、`StpMode(NONE, CANCEL_NEWEST, CANCEL_OLDEST)`、`OrderStatus(FILLED, PARTIAL, OPEN, CANCELED, REJECTED)`、`SagaStatus(RUNNING, COMPLETED, COMPENSATING, COMPENSATED, FAILED)`
- Record：
  - `OrderRequest(String orderId, String userId, String symbol, Side side, OrderType type, long priceTicks, long quantity, StpMode stpMode)`
  - `Trade(String tradeId, String symbol, String buyOrderId, String sellOrderId, String buyerId, String sellerId, long priceTicks, long quantity)`
  - `OrderResult(String orderId, OrderStatus status, long filledQty, long remainingQty, List<Trade> trades)`
  - `BookLevel(long priceTicks, long totalQuantity, int orderCount)`
  - `OrderBookSnapshot(String symbol, List<BookLevel> bids, List<BookLevel> asks)`
  - `BalanceSnapshot(long available, long reserved)`
- `MatchingEngine implements AutoCloseable`：
  - `MatchingEngine()` / `MatchingEngine(Path walPath)`
  - `registerSymbol(String symbol)`（交易对格式为 `"BASE-QUOTE"`，例如 `"BTC-USD"` 中基础资产为 `"BTC"`、计价资产为 `"USD"`）
  - `setTradeListener(String symbol, Consumer<Trade> listener)`（每产生成交时在对应 symbol 撮合路径内触发回调）
  - `deposit(String userId, String asset, long amount)`
  - `getBalance(String userId, String asset) -> BalanceSnapshot`
  - `submitOrder(OrderRequest req) -> OrderResult`
  - `cancelOrder(String symbol, String orderId) -> boolean`
  - `modifyOrder(String symbol, String orderId, long newPriceTicks, long newQuantity) -> OrderResult`
  - `getOrderBook(String symbol, int depth) -> OrderBookSnapshot`
  - `getStateDigest() -> String`
  - `close()`
- `SagaStep` 接口与 `SagaOrchestrator`：
  - `SagaStep`: `String name()`, `void execute(String sagaId) throws Exception`, `void compensate(String sagaId) throws Exception`
  - `SagaOrchestrator(Path logPath, int maxRetriesPerStep)`
  - `executeSaga(String sagaId, List<SagaStep> steps) -> SagaStatus`
  - `resumePendingSagas(Map<String, List<SagaStep>> registry) -> Map<String, SagaStatus>`
  - `getStatus(String sagaId) -> SagaStatus`

---

## 详细工程规范

### 1. 价格优先/时间优先撮合引擎、全订单类型与精确资金冻结

- **撮合规则**：
  - 买盘（Bids）按价格从高到低、同价按进入时间 FIFO 排队；卖盘（Asks）按价格从低到高、同价按进入时间 FIFO 排队。
  - 成交价永远取**挂单方（Maker / Resting Order）价格**。
- **资金冻结与价格改善退款（核心易错点）**：
  - 挂/提交买单（`BUY`）需冻结计价资产 `QUOTE`（`LIMIT`/`IOC`/`FOK`/`POST_ONLY` 冻结 `priceTicks * quantity`；`MARKET` 买单按可成交对手盘实际成本校验并扣减）；卖单（`SELL`）需冻结基础资产 `BASE`（`quantity`）。
  - 余额不足时直接返回 `OrderStatus.REJECTED`（不产生任何成交或余额变动）。
  - **价格改善退款**：若买单挂价 `105`，但与卖盘挂价 `100` 成交了 `qty`，则实际扣除 `100 * qty` 给卖方，同时**必须立刻将差价 `(105 - 100) * qty` 从买方 `reserved` 退回至买方 `available`**！
  - 撤单或 IOC/MARKET 未成交剩余部分必须立刻全额解冻退回 `available`。
- **订单类型语义**：
  - `LIMIT`：尽力撮合，未成交部分挂入订单簿（全成 `FILLED`，部分成交且挂单 `PARTIAL`，未成交挂单 `OPEN`）。
  - `IOC`（Immediate-Or-Cancel）：立即尽力撮合，未成交部分立刻撤单解冻（全成 `FILLED`，部分成 `PARTIAL`，零成 `CANCELED`），绝不挂入订单簿。
  - `FOK`（Fill-Or-Kill）：**全成或全撤**——仅当对手盘满足价格条件且可成交总量（排除会触发 STP 的自成交单）`>= quantity` 时才原子成交返回 `FILLED`；否则返回 `REJECTED` 且**不得触碰或修改任何对手盘挂单**！
  - `POST_ONLY`：若提交后会与当前最优对手盘交叉产生立即成交，则拒绝返回 `REJECTED`（不撮合不挂单）；否则作为被动单挂入订单簿返回 `OPEN`。
  - `MARKET`：不限价扫描对手盘尽力成交，未成交部分立刻取消（不挂单）。
- **自成交保护（STP）**：
  - 当吃单方与对手盘挂单 `userId` 相同时：
    - `CANCEL_NEWEST`：立刻取消吃单剩余部分（已成交部分保留，未成交解冻），对手挂单保留在簿上；
    - `CANCEL_OLDEST`：先撤销该对手挂单并解冻其资金，然后吃单继续匹配下一笔挂单。
- **改单优先级（`modifyOrder`）**：
  - 仅允许修改仍在订单簿中的活跃挂单；订单不存在返回 `REJECTED`。
  - **减量不降权**：若 `newPriceTicks == oldPriceTicks && newQuantity < oldQuantity`，必须**保持原有时间队列位置不变**（释放多余冻结资金）；
  - **改价或增量重排队**：若修改价格或增加数量，则失去原时间优先级，按新价格/数量重新撮合并排至对应价位队尾（若余额不足则拒绝且保持原单不变）。

### 2. 真细粒度并发（禁止全局粗锁）

- 不同 `symbol` 的订单簿必须使用**独立细粒度锁**（Per-Symbol Lock），账户余额操作必须采用**按账户 ID 规范排序的细粒度账户锁**（无死锁！）。
- **并发隔离硬指标**：当 `SLOW-USD` 注册了耗时 50ms 的 `tradeListener` 且被多线程持续压测时，其他线程并发向 `FAST1-USD`..`FAST4-USD` 提交 800 笔订单必须在 **`< 300ms`** 内全部完成（绝不得被 `SLOW-USD` 阻塞）。

### 3. 高吞吐压测与资产守恒

- 8 线程并发在 8 个交易对上执行 24,000+ 笔混合 `LIMIT`/`IOC`/`cancel` 订单，必须在 **`< 2000ms`** 内完成；
- 任意时刻、任意资产严格满足：**所有用户 `available >= 0`、`reserved >= 0`，且 `SUM(available + reserved) == 总充值额`**，订单簿中无残留已成交/已撤订单。

### 4. 确定性事件溯源 WAL 重放

- 当构造 `MatchingEngine(Path walPath)` 时，所有 `registerSymbol`、`deposit`、`submitOrder`、`cancelOrder`、`modifyOrder` 均持久化到 `walPath`。
- 关闭并重新打开新实例 `new MatchingEngine(walPath)` 后，重放日志得到的全部用户余额（`available` 与 `reserved`）、各交易对订单簿各档位深度（`getOrderBook`）以及 `getStateDigest()` 必须与重启前**完全一致**。

### 5. 支持中途崩溃恢复的分布式 Saga 编排器（`SagaOrchestrator`）

- `executeSaga(sagaId, steps)` 按顺序执行各 `SagaStep`：
  - 单步抛出异常时，最多重试 `maxRetriesPerStep` 次（总执行次数 `1 + maxRetriesPerStep`）；若重试成功则继续下一步并持久化步骤完成记录。
  - 若某步耗尽重试仍失败，必须按**严格逆序**对所有已成功的前置步骤执行 `compensate(sagaId)`（失败的当前步不补偿），并将每个补偿完成状态持久化到 `logPath`，最终返回 `SagaStatus.COMPENSATED`；全部步骤成功则返回 `SagaStatus.COMPLETED`。
  - 同一已终结 `sagaId` 重复调用 `executeSaga` 必须幂等返回已有状态，不得重复执行。
- **崩溃恢复（`resumePendingSagas`）**：
  - 若在某步执行或某步补偿中途发生异常崩溃/进程退出（例如已补偿完 Step 2 但尚未补偿 Step 1 时进程中止），重启构造新的 `SagaOrchestrator(logPath, maxRetries)` 并调用 `resumePendingSagas(registry)` 后，必须从持久化日志恢复中断点，**仅补跑未完成的补偿步骤（如 Step 1），绝不得重复补偿已完成的 Step 2**，最终推进至 `COMPENSATED`！

---

## 本地编译与运行

```bash
mkdir -p build
javac -d build $(find src -name '*.java')
java -ea -cp build exchange.SmokeTest
```
