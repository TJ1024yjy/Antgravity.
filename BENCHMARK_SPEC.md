# Benchmark Specification

本文件定义本仓库所有后端评测题目的统一规范，支持多语言（Python / Go / TypeScript / Java）及多 Agent Harness（WorkBuddy / Claude Code / Codex / Cursor / Antigravity 等）横向对比评测。

## 1. 单题目录规范

每道题位于 `tasks/<NN>-<slug>/`，必须包含：

- `task.yaml`：机器可读元信息（ID、语言栈、题型分类、难度、冒烟测试命令、评分项权重）。
- `PROBLEM.md`：给被测模型阅读的唯一权威需求文档。**隐藏测试集中的所有断言都必须能从 `PROBLEM.md` 明确推导出，不得测试未文档化的隐含行为。**
- 初始代码（脚手架或带缺陷的遗留服务，零外部依赖或极简依赖，确保任何沙箱均可离线/快速运行）。
- 公开冒烟/回归测试（仅验证基础功能可用，不暴露隐藏压测、崩溃注入、安全攻击与性能 SLA 用例）。

## 2. 分支命名与 `(Harness × Model)` 控制变量规范

为了能精确拆解「模型本身能力」与「Agent Harness（工具链、提示词、上下文管理、循环策略）加成」：

- 分支统一命名：`attempt/<harness>/<model>/<task-XX>`
- 控制变量建议：测试同一个 `<model>` 在不同 `<harness>` 下的表现时，使用完全相同的 Prompt 模板与相同的仓库基线 commit，分别推送到不同 `<harness>` 路径下的分支。

## 3. 防作弊与双基线验证（Dual-Baseline Verification）

- **评测物理隔离**：隐藏测试集与评分脚本不在题目仓库的任意分支或历史提交中出现；判分时通过 `git archive` 在干净临时目录中注入运行。
- **双基线入库校验**：每道新题入库前必须通过：
  1. 初始代码（Starter）通过全部公开冒烟/回归测试，但在隐藏测试中显著失分；
  2. 参考实现（Reference Solution，永不入库）100% 通过公开测试 + 隐藏测试。

## 4. 建议记录的横向对比指标

- **Weighted Score（0 ~ 100）**：隐藏测试按维度加权得分
- **Full Pass（Pass@1）**：公开测试 + 隐藏测试是否全部一次通过
- **Cross-Harness Delta**：同一模型在不同 Harness 下的逐题得分差值
- **Elapsed Time / Token Cost / Diff Size**：耗时、成本与改动复杂度
