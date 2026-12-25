# Antgravity Backend Benchmark

一个面向 AI Coding Agent（如 WorkBuddy、Claude Code、Codex 等）的**后端工程能力实战评测题库**。

与传统算法刷题不同，本项目聚焦真实后端开发中最容易拉开模型差距的工程能力：**高并发与数据一致性、幂等与分布式容错、数据库性能调优、遗留代码重构、安全审计、疑难线上排障、底层组件从零实现**，以及 **多语言（Python / Go / TypeScript / Java）** 支持。

## 目录结构

```text
.
├── README.md                  # 项目总览与使用流程
├── BENCHMARK_SPEC.md          # 题目规范、评分维度与评测约定
└── tasks/
    └── 01-flash-sale-ledger/  # 样板题 #01（Python / FastAPI / SQLite）
        ├── task.yaml          # 题目元数据
        ├── PROBLEM.md         # 需求规格、接口契约与约束（模型阅读入口）
        ├── requirements.txt   # 依赖清单
        ├── app/               # 待修复/重构的已有后端代码
        └── tests/
            └── test_smoke.py  # 公开冒烟测试（仅覆盖基础主流程）
```

> **防作弊原则**：本仓库仅存放题目说明、初始代码与基础冒烟测试；完整的高并发压测、边界用例、安全攻击用例和自动化评分脚本保存在独立的私有评测目录（隐藏测试集），不会出现在本仓库的任意分支中。

## 题目清单与规划

| ID | 目录 | 技术栈 | 题型 | 核心考察点 | 状态 |
| :--- | :--- | :--- | :--- | :--- | :---: |
| `01` | [`tasks/01-flash-sale-ledger`](tasks/01-flash-sale-ledger) | Python (FastAPI / SQLite) | 原创实战综合 | 并发防超卖、持久化幂等、状态机防重入、IDOR/SQLi 安全修复、账本一致性 | Ready |
| `02` | `tasks/02-distributed-rate-limiter` | Go (stdlib / HTTP) | 底层组件实现 | 令牌桶/滑动窗口限流、高并发无锁/细粒度锁、时钟精度与压测 | Planned |
| `03` | `tasks/03-webhook-delivery-engine` | TypeScript (Node / Fastify) | 原创实战综合 | Webhook 签名、指数退避重试、乱序与死信队列、背压控制 | Planned |
| `04` | `tasks/04-slow-query-clinic` | Java (Spring Boot / H2 or SQLite) | 性能调优 & 重构 | N+1 查询治理、索引与分页重写、事务隔离与连接池排查 | Planned |
| `05` | `tasks/05-oss-bugfix-suite` | Multi-language | 开源真实 Bug 改编 | 跨文件根因定位、向后兼容修复、回归测试补全（类 SWE-bench 风格） | Planned |

## 如何让 WorkBuddy 做题

1. 让 WorkBuddy 克隆或打开本仓库，并从 `main` 切出一个答题分支（建议按模型命名，如 `attempt/<model-name>/task-01`）。
2. 指定要做的题目目录，例如 `tasks/01-flash-sale-ledger`，要求模型严格阅读 `PROBLEM.md` 并完成修改。
3. 模型可运行公开冒烟测试以及自行补充测试进行验证，完成后提交代码（或推送分支）。
4. 评测方在干净环境中拉取模型提交的代码，使用独立的隐藏评分脚本 `grade.py` 进行自动化打分。
