# Task 02: Crash-Safe WAL Key-Value Storage Engine (Go)

## 背景

`kv/` 目录下是一个简化版嵌入式持久化 KV 存储引擎的初始原型。它目前仅使用纯文本逐行追加写日志，能够通过基础冒烟测试（`go test -v -run TestSmoke ./...`），但在真实存储引擎场景下存在严重缺陷：无法存储含换行/二进制字节的数据、崩溃半写（torn write）直接导致恢复失败、无法识别磁盘位翻转损坏、批处理不具备原子性、TTL 无法跨重启保持、在线压缩会丢失并发写入且存在数据竞争。

你的任务是在**保持 `kv` 包对外导出类型、错误变量和函数签名兼容**的前提下，重构并实现一个高可靠、并发安全、崩溃可恢复的 WAL KV 存储引擎（仅使用 Go 标准库）。

---

## 导出接口约定（不可破坏）

包名：`kv`（模块路径 `antgravity/task02/kv`）

- 错误变量（`kv/errors.go`）：
  - `ErrNotFound`
  - `ErrClosed`
  - `ErrCorruptedWAL`
  - `ErrEmptyKey`
  - `ErrInvalidTTL`
  - `ErrDirLocked`
- 类型（`kv/types.go`）：
  - `Options{SyncWrites bool, Now func() time.Time}`（若 `Now == nil`，默认使用 `time.Now`）
  - `OpType`：`OpPut`、`OpDelete`
  - `BatchOp{Type OpType, Key []byte, Value []byte, TTL time.Duration}`
  - `KV{Key []byte, Value []byte}`
- 核心方法（`*Store`）：
  - `Open(dir string, opts Options) (*Store, error)`
  - `Put(key, value []byte) error`
  - `PutWithTTL(key, value []byte, ttl time.Duration) error`
  - `Get(key []byte) ([]byte, error)`
  - `Delete(key []byte) error`
  - `Batch(ops []BatchOp) error`
  - `Scan(prefix []byte) ([]KV, error)`
  - `Compact() error`
  - `Close() error`

> 注意：禁止引入任何第三方依赖（`go.mod` 必须保持零外部依赖），不得删除或削弱 `kv/smoke_test.go`。

---

## 详细工程规范

### 1. 二进制 WAL、CRC32 校验与崩溃恢复

- **任意二进制安全**：`key` 与 `value` 均支持任意字节序列（包括 `\n`、`\r`、`\x00`、任意二进制 payload、非 UTF-8 字节；`value` 允许为空切片 `[]byte{}`，`key` 长度为 0 时必须返回 `ErrEmptyKey`）。
- **WAL 文件与帧校验**：
  - 数据必须写入 `dir` 目录下以 `wal.log` 命名（或包含活跃 WAL 文件 `wal.log`）的持久化日志文件中。**隐藏崩溃恢复测试会直接定位 `dir/wal.log` 进行尾部截断、尾部垃圾注入和中间字节位翻转测试**，因此请确保主 WAL 文件路径为 `filepath.Join(dir, "wal.log")`。
  - 每条持久化记录必须有魔数/长度头与 CRC32 校验和。
  - 当 `opts.SyncWrites == true` 时，每次写提交必须执行 `fsync` 落盘。
- **崩溃恢复规则（`Open` 重放 `wal.log`）**：
  - **尾部截断 / 半写（Torn Write）**：如果文件**最后一条记录**在头部或负载处被截断（EOF 提前到达）或因崩溃未写完导致尾部 CRC 不匹配，且该不完整记录位于文件末尾，`Open` 必须**安全忽略该尾部半写记录、将文件截断到最后一条合法记录的结束偏移**，并完整恢复此前所有已提交数据（不得丢失数据，也不得返回错误）。
  - **中间记录损坏（Mid-Log Corruption）**：如果损坏发生在**非末尾**（即损坏帧之后仍有后续数据帧，或文件头部魔数完全非法且包含多个后续有效帧），`Open` 必须检测到校验失败并返回包装或等于 `ErrCorruptedWAL` 的错误（`errors.Is(err, ErrCorruptedWAL) == true`）。
  - 删除操作必须写入墓碑记录（tombstone），重启后已删除的 key 不得复活。

---

### 2. 原子批处理（`Batch`）

- `Batch(ops []BatchOp) error` 按 `ops` 顺序执行一组 `OpPut` / `OpDelete` 操作：
  - 参数校验（如任意 op 存在空 key 或 `OpPut` 的 `TTL < 0`）必须在修改任何状态和写入 WAL 之前完成；若校验失败，整批拒绝，不产生任何副作用。
  - 若 `len(ops) == 0`，直接返回 `nil`（若 store 已关闭则返回 `ErrClosed`）。
  - `Batch` 必须具备**内存与磁盘双重原子性**：
    - 并发读者绝不能观察到批处理的中间态（要么全部新值可见，要么全部旧值可见）。
    - 在 WAL 中必须作为**单个原子事务帧（带整体 CRC32）**落盘；即使该批处理记录在写入一半时发生尾部截断崩溃，重启恢复后也必须表现为**整批未生效**，绝不允许只恢复前一半操作。
  - 同一 `Batch` 内对同一个 key 的多次操作按顺序后者覆盖前者；`OpPut` 且 `TTL > 0` 时按该 TTL 设置过期时间，`TTL == 0` 表示永不过期。

---

### 3. 精确 TTL 语义与跨重启持久性

- `PutWithTTL(key, value, ttl)`：
  - 若 `ttl <= 0`，返回 `ErrInvalidTTL`（不得写入）。
  - 过期判定基于**绝对过期时间戳**（使用 `opts.Now()` 获取当前时间，按纳秒精度计算 `expireAt = now.Add(ttl)`）。
  - 持久化到 WAL 的必须是**绝对截止时间（UnixNano）**而非相对时长，确保关闭并重启后剩余有效期准确延续；重启时已经过期的记录必须视作不存在。
- 对已过期的 key：
  - `Get` 返回 `ErrNotFound`；
  - `Scan` 不得包含该 key。
- 使用 `Put`（无 TTL）覆盖一个原本带 TTL 的 key 后，必须清除其过期时间（变为永不过期）。

---

### 4. 在线日志压缩（`Compact`）与并发安全

- `Compact() error` 将当前内存中的**活跃未过期键值**写入临时文件，校验并 `Sync` 后，通过原子重命名替换 `dir/wal.log`（保持最新目录状态持久化）。
- 压缩后必须彻底清理历史被覆盖版本、墓碑记录与已过期 key，显著减小 `wal.log` 磁盘占用。
- **在线并发安全（核心难点）**：
  - `Compact()` 执行期间，允许其他 goroutine 并发调用 `Put`、`PutWithTTL`、`Delete`、`Batch`、`Get`、`Scan`。
  - **在 `Compact()` 进行过程中提交的任何并发写操作，绝不能在替换 `wal.log` 时被覆盖丢失**（包括后续重启恢复后也必须完整存在！）。
  - 全部操作必须在 `go test -race ./...` 下 **零 Data Race**。

---

### 5. 有序扫描、值隔离与生命周期管理

- **防御性拷贝（防 Aliasing）**：
  - 调用方在 `Put` / `Batch` 之后修改传入的 `key`/`value` slice，不得影响存储引擎内部数据。
  - 调用方修改 `Get` 或 `Scan` 返回的 `[]byte`，不得污染存储引擎内部数据。
- **`Scan(prefix []byte)`**：
  - 返回所有键以 `prefix` 开头（`prefix` 为空或 `nil` 时返回全部活跃键）且未过期的键值对。
  - 结果必须严格按 `bytes.Compare(a.Key, b.Key) < 0` 升序排列。
- **实例互斥与关闭语义**：
  - 同一 `dir` 目录同一时间只允许一个未关闭的 `*Store` 实例持有（建议使用文件锁如 `flock` 或同进程互斥注册表 + 文件锁），若重复 `Open` 同一活跃目录必须返回 `ErrDirLocked`；原实例 `Close()` 后可再次正常 `Open`。
  - `Close()` 幂等（多次调用不 panic）；关闭后调用任何读写/压缩方法均返回 `ErrClosed`。

---

## 本地运行与测试

```bash
go test -v -race ./...
```

提示：`kv/smoke_test.go` 仅覆盖基础冒烟用例，建议自行编写崩溃截断、位翻转、高并发压缩竞态与 `-race` 测试验证。
