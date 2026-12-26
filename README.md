# Antgravity Backend Benchmark

一个面向 **AI Coding Agent（Harness × Model）** 的多语言后端工程能力实战评测题库。

本项目包含 **5 道 L2–L4 工程基础盘** 与 **3 道 L5–L6 硬核压轴题**（覆盖 Go / Python / TypeScript / Java，全部零第三方外部依赖，可在任意沙箱秒级离线运行），并支持按 `(harness, model)` 维度量化不同 Agent Harness 对同一模型的真实加成。

## 一、基础盘题库（L2–L4）

| ID | 目录 | 技术栈 | 题型 | 难度 | 核心考察点 | 冒烟测试命令 |
| :--- | :--- | :--- | :--- | :---: | :--- | :--- |
| `01` | [`tasks/01-flash-sale-ledger`](tasks/01-flash-sale-ledger) | Python (FastAPI / SQLite) | 原创实战综合 | L2 | 并发防超卖、持久化幂等、状态机防重入、IDOR/SQLi 修复、账本分页 | `python3 -m unittest discover -s tests -v` |
| `02` | [`tasks/02-wal-kv-engine`](tasks/02-wal-kv-engine) | Go 1.24 (stdlib) | 底层组件实现 | L3-L4 | 二进制 WAL/CRC32、崩溃截断恢复、原子 Batch、TTL、在线并发 Compaction、0 `-race` | `go test -v -run TestSmoke ./...` |
| `03` | [`tasks/03-webhook-delivery-engine`](tasks/03-webhook-delivery-engine) | TypeScript (Node 22 原生) | 原创实战综合 | L3 | HMAC 签名轮换、防队头阻塞并发调度、超时中止/Retry-After、熔断器、DLQ & 停机持久化 | `node --test tests/smoke.test.ts` |
| `04` | [`tasks/04-java-ledger-clinic`](tasks/04-java-ledger-clinic) | Java 21 (stdlib) | 性能与故障排障 | L3-L4 | AB-BA 死锁根治、批处理原子幂等、5 万流水 <250ms 索引与游标分页、LRU/ThreadLocal 泄漏、HTTP 线程池 | `mkdir -p build && javac -d build $(find src -name '*.java') && java -ea -cp build ledger.SmokeTest` |
| `05` | [`tasks/05-oss-routing-bugfix`](tasks/05-oss-routing-bugfix) | Python 3.12 (stdlib) | 开源多文件 Bug 改编 | L3-L4 | Radix 路由回溯/正则/HEAD/405、洋葱中间件异常与多值 Header、RFC 内容协商/嵌套 Mount、路径穿越与并发 State 污染 | `python3 -m unittest discover -s tests -v` |

## 二、压轴硬核题库（L5–L6 Frontier Suite — 专拉开强模型与 Harness 差距）

| ID | 目录 | 技术栈 | 题型 | 难度 | 核心拉差距点（禁止粗锁/捷径） | 冒烟测试命令 |
| :--- | :--- | :--- | :--- | :---: | :--- | :--- |
| `06` | [`tasks/06-raft-consensus-kv`](tasks/06-raft-consensus-kv) | Go 1.24 (stdlib, `-race`) | 分布式共识系统 | **L5** | 完整 Raft（分区选举、丢包乱序分歧快速回退、**Figure 8 提交安全性**、崩溃重启持久化、`InstallSnapshot`）+ 线性一致 KV 去重与自动快照 | `go test -v -race -run TestSmoke ./...` |
| `07` | [`tasks/07-mvcc-sql-engine`](tasks/07-mvcc-sql-engine) | Python 3.12 (stdlib, 禁 `sqlite3`) | 数据库内核实现 | **L5-L6** | 手写 SQL 解析与三值 NULL、`JOIN`/`GROUP BY`/`SAVEPOINT` + **真 MVCC 快照隔离** + **Wait-For Graph 死锁环检测**（禁粗锁）+ **Serializable 防写偏斜（Write Skew）** + 索引 SLA & WAL | `python3 -m unittest discover -s tests -v` |
| `08` | [`tasks/08-java-matching-saga`](tasks/08-java-matching-saga) | Java 21 (stdlib) | 高频撮合与分布式事务 | **L5** | 限价撮合引擎（`LIMIT`/`MARKET`/`IOC`/`FOK`/`POST_ONLY`/`STP`/价格改善退款/改单时间优先级）+ **慢钩子符号隔离（粗锁杀手）** + 2.4 万单高并发吞吐 + 确定性 WAL 重放 + 崩溃可恢复 Saga 补偿引擎 | `mkdir -p build && javac -d build $(find src -name '*.java') && java -ea -cp build exchange.SmokeTest` |

> **防作弊原则**：本仓库仅存放题目规格、初始代码与基础冒烟/回归测试；所有高并发压测、混沌分区、死锁/写偏斜、粗锁检测与自动化评分脚本保存在物理隔离的独立评测环境中，绝不出现在本仓库的任何分支中。

## 三、多 Harness × 多模型标准化做题流程

统一分支命名规范：

```text
attempt/<harness>/<model>/<task-XX>
```

示例：`attempt/workbuddy/hunyuan-hy/task-06`、`attempt/claude-code/kimi-k3.2-flash/task-07`、`attempt/codex/gpt-5/task-08`。

### 给任意 Coding Agent 的标准 Prompt 模板

> 请拉取仓库 `https://github.com/TJ1024yjy/Antgravity.`，从默认分支切出新分支 `attempt/<harness名>/<模型名>/<task-XX>`。
> 进入对应题目目录 `tasks/<XX-...>`，仔细阅读 `PROBLEM.md` 中的全部需求、接口约定与 SLA 约束，完成代码修复或实现。
> 要求：
> 1. 不得破坏题目要求的公开签名，不得删除或削弱原有冒烟/回归测试，不得修改题目指定的底层模拟器文件；
> 2. 禁止引入题目明确禁止的第三方依赖或作弊模块；
> 3. 建议自行编写覆盖并发、故障恢复、边界或性能 SLA 的测试并全部跑通；
> 4. 完成后提交代码并推送到你的答题分支（不要直接推送默认分支）。
