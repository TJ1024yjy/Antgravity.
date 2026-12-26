# Task 06 [L5]: Distributed Raft Consensus & Linearizable KV Store (Go)

## 背景

`raft/` 目录下提供了一个带有完整内建混沌网络层（`network.go`，支持网络分区、丢包、延迟、消息乱序）与持久化模拟器（`persister.go`）的分布式共识框架脚手架，以及一个极简的 Raft + KV 原型（仅能勉强跑通单次正常选举与简单读写的冒烟测试 `go test -v -run TestSmoke ./...`）。

你的任务是在**仅使用 Go 标准库**、且**不破坏任何导出 API 与 `network.go` / `persister.go` 底层模拟语义**的前提下，完整实现生产级 **Raft 共识算法（论文 Extended Version，含日志压缩快照）** 以及构建其上的 **线性一致（Linearizable）容错 KV 服务**。

---

## 导出接口约定（不可破坏）

包名：`raft`（模块路径 `antgravity/task06/raft`）

1. **禁止修改 `network.go` 和 `persister.go` 的行为**（隐藏评分集将直接使用它们注入网络分区、丢包、乱序、节点崩溃与重启）。
2. **Raft 核心导出接口**：
   - `ApplyMsg` 结构体（`CommandValid`, `Command`, `CommandIndex`, `SnapshotValid`, `Snapshot`, `SnapshotTerm`, `SnapshotIndex`）
   - `Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft`
   - `(rf *Raft) Start(command any) (index int, term int, isLeader bool)`
   - `(rf *Raft) GetState() (term int, isLeader bool)`
   - `(rf *Raft) Snapshot(index int, snapshot []byte)`
   - `(rf *Raft) Kill()`
   - `(rf *Raft) Killed() bool`
3. **线性一致 KV 服务与客户端导出接口**：
   - `StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer`
   - `(kv *KVServer) Kill()`
   - `MakeClerk(servers []*ClientEnd) *Clerk`
   - `(ck *Clerk) Get(key string) string`（不存在的 key 返回 `""`）
   - `(ck *Clerk) Put(key, value string)`
   - `(ck *Clerk) Append(key, value string)`（将 `value` 追加到当前值末尾；若 key 不存在则等价于 `Put`）

> 注意：`go.mod` 必须保持零第三方依赖；不得删除或削弱 `raft/smoke_test.go`。所有隐藏测试均在 `go test -race` 下运行。

---

## 详细工程规范（严格对标 Raft 论文与线性一致性）

### 1. 领导人选举与分区安全（Election Safety）

- 任意给定任期（term）内最多只能选出 **1 个** Leader。
- 当网络稳定时，集群必须在合理时间内（`< 2s`）完成选主；Leader 断网或 `Kill()` 后，其余多数派节点必须重新选出新 Leader。
- 少数派分区（例如 5 节点中的 2 个节点被隔离）**绝不得**提交任何新日志或成为持久有效 Leader。
- 选举限制（Election Restriction，§5.4.1）：候选人日志必须至少与投票者一样新（比较最后一条日志的 `Term`，相同时比较 `Index`）。
- 心跳频率受控：不得无节制广播（空闲时心跳间隔建议 `50ms ~ 120ms`，选举超时建议 `250ms ~ 500ms` 随机化）。

### 2. 不可靠网络下的日志复制与快速分歧收敛

- 在 **丢包（Unreliable）、消息延迟、乱序重排（Long Reordering）** 与频繁切换 Leader 的混沌网络下：
  - 所有提交并发送到 `applyCh` 的命令，在所有节点上必须按 **完全一致的 `CommandIndex` 顺序** 应用（Log Matching & State Machine Safety）。
  - 面对落后数百条且存在冲突分支的 Follower，必须实现 **冲突加速回退（ConflictTerm / ConflictIndex）**，确保分歧节点能在有限 RTT 内迅速追平，不得因逐条 `nextIndex--` 导致超时。
  - 必须正确防御过期/乱序 RPC 回复（例如 `matchIndex` 单调不减、校验当前 `term` 与角色）。

### 3. 持久化、崩溃重启与 Figure 8 安全性（§5.4.2）

- 每次修改 `currentTerm`、`votedFor` 或 `log` 后，在回复 RPC 或发送依赖新状态的 RPC 前，必须通过 `persister.Save(raftState, snapshot)` 持久化。
- 节点崩溃后使用同一个 `Persister` 调用 `Make(...)` 重启，必须完整恢复任期、投票记录、日志与快照状态，不得出现同一任期重复投票或丢失已提交日志。
- **严格满足 Raft 论文 Figure 8 规则**：新任期的 Leader **绝不得**仅凭多数派副本数就直接推进 `commitIndex` 到旧任期的日志条目；只有当**当前任期**的某条日志复制到多数派后，才可连带提交之前任期的日志条目。

### 4. 日志压缩快照与 `InstallSnapshot` RPC（§7）

- `(rf *Raft) Snapshot(index int, snapshot []byte)`：
  - 丢弃 `<= index` 的历史日志（保留 `lastIncludedIndex` / `lastIncludedTerm` 元信息），并通过 `persister.Save(raftState, snapshot)` 原子保存 Raft 状态与快照，显著减小 `persister.RaftStateSize()`。
  - 若 `index <= lastIncludedIndex`，安全忽略。
- 当 Leader 发现某个 Follower 需要的 `nextIndex <= lastIncludedIndex` 时，必须发送 `InstallSnapshot` RPC 将最新快照同步给该 Follower。
- Follower 收到比本地更新的快照后，必须更新截断日志、持久化状态与快照，并通过 `applyCh` 发送 `ApplyMsg{SnapshotValid: true, Snapshot: ..., SnapshotTerm: ..., SnapshotIndex: ...}` 通知上层状态机加载快照。

### 5. 线性一致 KV 服务、客户端去重与自动快照

- `Clerk` 的 `Get` / `Put` / `Append` 在面对 Leader 切换、网络分区、RPC 丢包和超时时必须自动重试寻找新 Leader，直到操作成功提交返回。
- **严格至多一次执行（At-Most-Once / Linearizability）**：
  - 每个 `Clerk` 分配唯一 `clientId` 与单调递增 `seqNum`；
  - 若 `Put` 或 `Append` 因网络丢包导致客户端重试，即使命令在 Raft 日志中出现多次，状态机也必须去重保证**只执行一次**（例如 `Append("k", "a")` 绝不会因为重试变成 `"aa"`！）。
  - `Get` 必须满足线性一致性（不能从被隔离的旧 Leader 本地内存直接读出过时旧值！必须经过 Raft 共识确认）。
- **KV 自动快照（`maxraftstate`）**：
  - 当 `maxraftstate > 0` 且 `persister.RaftStateSize() >= maxraftstate` 时，`KVServer` 必须将完整 KV 状态 + 客户端去重表编码为快照并调用 `rf.Snapshot(lastApplied, snapshot)`，使 `RaftStateSize()` 始终保持受控；节点重启或收到 `InstallSnapshot` 后必须完整恢复 KV 数据和去重表！
- **并发与资源清理**：
  - `Kill()` 后所有后台 goroutine 必须尽快退出，且在 `go test -race` 下**零数据竞争**。

---

## 本地运行与测试

```bash
go test -v -race -run TestSmoke ./...
```
