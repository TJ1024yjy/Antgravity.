# Antgravity Backend Benchmark

一个面向 **AI Coding Agent（Harness × Model）** 的多语言后端工程能力实战评测题库。

与传统算法题不同，本项目专注于真实后端开发中最能拉开模型与 Agent Harness 差距的硬核工程维度：**高并发一致性、崩溃安全存储引擎（WAL/Compaction）、异步分布式容错（熔断/背压/持久化）、线上死锁与慢查询排障、开源多文件复杂 Bug 联合修复**，同时支持按 `(harness, model)` 维度横向对比同一模型在不同 Agent 平台上的真实表现。

## 题库总览（5 题全栈就绪，零外部网络依赖）

| ID | 目录 | 技术栈 | 题型 | 难度 | 核心考察点 | 冒烟测试命令 |
| :--- | :--- | :--- | :--- | :---: | :--- | :--- |
| `01` | [`tasks/01-flash-sale-ledger`](tasks/01-flash-sale-ledger) | Python (FastAPI / SQLite) | 原创实战综合 | L2 | 并发防超卖、持久化幂等、状态机防重入、IDOR/SQLi 修复、账本分页 | `python3 -m unittest discover -s tests -v` |
| `02` | [`tasks/02-wal-kv-engine`](tasks/02-wal-kv-engine) | Go 1.24 (stdlib) | 底层组件实现 | L3-L4 | 二进制 WAL/CRC32、崩溃截断恢复、原子 Batch、TTL、在线并发 Compaction、0 `-race` | `go test -v -run TestSmoke ./...` |
| `03` | [`tasks/03-webhook-delivery-engine`](tasks/03-webhook-delivery-engine) | TypeScript (Node 22 原生) | 原创实战综合 | L3 | HMAC 签名轮换、防队头阻塞并发调度、超时中止/Retry-After、熔断器、DLQ & 停机持久化 | `node --test tests/smoke.test.ts` |
| `04` | [`tasks/04-java-ledger-clinic`](tasks/04-java-ledger-clinic) | Java 21 (stdlib) | 性能与故障排障 | L3-L4 | AB-BA 死锁根治、批处理原子幂等、5 万流水 <250ms 索引与游标分页、LRU/ThreadLocal 泄漏、HTTP 线程池 | `mkdir -p build && javac -d build $(find src -name '*.java') && java -ea -cp build ledger.SmokeTest` |
| `05` | [`tasks/05-oss-routing-bugfix`](tasks/05-oss-routing-bugfix) | Python 3.12 (stdlib) | 开源多文件 Bug 改编 | L3-L4 | Radix 路由回溯/正则/HEAD/405、洋葱中间件异常与多值 Header、RFC 内容协商/嵌套 Mount、路径穿越与并发 State 污染 | `python3 -m unittest discover -s tests -v` |

> **防作弊原则**：本仓库仅存放题目规格、初始代码与基础冒烟/回归测试；所有高并发压测、崩溃注入、性能 SLA、安全攻击用例与自动化评分脚本保存在物理隔离的独立评测环境中，绝不出现在本仓库的任何分支中。

## 多 Harness × 多模型标准化做题流程

为了能够同时评估**模型能力**与**不同 Agent Harness（如 WorkBuddy、Claude Code、Codex、Cursor、Antigravity 等）对同一模型的影响**，请统一按以下分支命名规范提交：

```text
attempt/<harness>/<model>/<task-XX>
```

示例：
- `attempt/workbuddy/kimi-k3.2-flash/task-02`
- `attempt/claude-code/kimi-k3.2-flash/task-02`
- `attempt/codex/gpt-5/task-04`
- `attempt/cursor/claude-sonnet/task-05`

### 给任意 Coding Agent 的标准 Prompt 模板

> 请克隆/拉取仓库 `https://github.com/TJ1024yjy/Antgravity.`，从默认分支切出新分支 `attempt/<harness名>/<模型名>/<task-XX>`。
> 进入对应题目目录 `tasks/<XX-...>`，仔细阅读 `PROBLEM.md` 中的全部需求、接口约定与 SLA 约束，完成代码修复或实现。
> 要求：
> 1. 不得破坏题目要求的导出签名，不得删除或削弱原有冒烟/回归测试；
> 2. 禁止引入题目明确禁止的第三方依赖；
> 3. 建议自行编写覆盖并发、边界、故障恢复或性能 SLA 的测试并全部跑通；
> 4. 完成后提交代码并推送到你的答题分支（不要直接推送默认分支）。
