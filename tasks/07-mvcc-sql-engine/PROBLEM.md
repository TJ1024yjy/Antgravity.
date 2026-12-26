# Task 07 [L5-L6]: MVCC Transactional SQL Database Engine (Python 3.12, stdlib only)

## 背景

`mvccdb/` 目录下是一个极简纯 Python 关系型内存数据库原型（仅能跑通 `tests/test_smoke.py` 中的单线程基础建表/插入/查询）。
你的任务是**仅使用 Python 3.12 标准库**（**严禁包装或委托给 `sqlite3`**！），在保持 `mvccdb` 公开接口兼容的前提下，从零实现一个支持 **SQL 子集解析执行、三值 NULL 逻辑、真 MVCC 快照隔离、`SAVEPOINT`、行级锁 Wait-For Graph 死锁检测、Serializable 写偏斜（Write Skew）防护、二级索引加速与 WAL 持久化** 的事务型 SQL 数据库内核。

---

## 公开接口约定（不可破坏）

包名：`mvccdb`

- 异常类（`mvccdb/errors.py`）：
  - `DatabaseError(Exception)`
  - `SyntaxErrorDB(DatabaseError)`
  - `SerializationError(DatabaseError)`
  - `DeadlockError(SerializationError)`
- 结果对象（`mvccdb/engine.py`）：
  - `QueryResult(columns: list[str], rows: list[tuple], rowcount: int = 0)`
- 核心类：
  - `Database(wal_path: str | None = None)`
    - `connect() -> Connection`
    - `close()`
  - `Connection`
    - `execute(sql: str) -> QueryResult`
    - `close()`

> **严格禁令**：禁止 `import sqlite3` 或调用外部数据库进程；不得删除或削弱 `tests/test_smoke.py`。

---

## 详细工程规范

### 1. SQL 解析器、执行器与三值 NULL 逻辑

必须支持大小写不敏感 SQL 关键字与分号可选结尾：
- **DDL**：
  - `CREATE TABLE tbl (col1 INT PRIMARY KEY, col2 TEXT [NOT NULL], col3 FLOAT)`（支持 `INT`/`INTEGER`, `TEXT`/`VARCHAR`, `FLOAT`/`REAL`, `PRIMARY KEY`, `NOT NULL`）
  - `CREATE INDEX idx_name ON tbl (col)`
- **DML**：
  - `INSERT INTO tbl [(col1, col2, ...)] VALUES (v1, v2, ...), (...)`（支持多行插入、省略列默认 `NULL`、主键重复及 `NOT NULL` 违约抛 `DatabaseError`）
  - `SELECT [DISTINCT] select_expr [AS alias], ... FROM tbl [AS a] [INNER|LEFT JOIN tbl2 [AS b] ON cond] [WHERE cond] [GROUP BY expr, ...] [HAVING cond] [ORDER BY expr [ASC|DESC], ...] [LIMIT n] [OFFSET m] [FOR UPDATE]`
  - `UPDATE tbl SET c1 = expr1, c2 = expr2 [WHERE cond]`
  - `DELETE FROM tbl [WHERE cond]`
- **表达式与三值逻辑（Three-Valued Logic）**：
  - 支持 `+`, `-`, `*`, `/`、比较符 `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`、`IS NULL`, `IS NOT NULL`, `IN (...)`, `BETWEEN a AND b`, `LIKE`（`%` 与 `_`）、逻辑符 `AND`, `OR`, `NOT` 及任意嵌套括号。
  - **严格三值 NULL 语义**：
    - `NULL = NULL`、`NULL != 1`、`NULL < 5` 均为 `UNKNOWN`（在 `WHERE`/`HAVING` 中视作不匹配）；
    - `NULL AND FALSE` -> `FALSE`；`NULL OR TRUE` -> `TRUE`；`NOT NULL` -> `UNKNOWN`。
  - **聚合函数**：`COUNT(*)`、`COUNT(col)`（忽略 `NULL`）、`SUM(col)`、`AVG(col)`、`MIN(col)`、`MAX(col)`（全为 `NULL` 时 `COUNT(col)=0`，其余返回 `None`）。
- **事务与嵌套 Savepoint**：
  - 未显式 `BEGIN` 时为自动提交模式（autocommit）。
  - 支持 `BEGIN` / `BEGIN TRANSACTION`（默认 Snapshot Isolation）、`BEGIN ISOLATION LEVEL SERIALIZABLE`、`COMMIT`、`ROLLBACK`。
  - 支持嵌套 `SAVEPOINT <name>`、`ROLLBACK TO [SAVEPOINT] <name>`、`RELEASE [SAVEPOINT] <name>`。

---

### 2. 真 MVCC 快照隔离与 First-Committer-Wins

- 显式 `BEGIN` 开启的事务在创建快照后，拥有一致性的只读视图：
  - **无脏读（No Dirty Read）**：看不到其他未提交事务的修改。
  - **可重复读 & 无幻读（Snapshot Isolation）**：在 `T1` 开启快照后由 `T2` 新提交的 `INSERT` / `UPDATE` / `DELETE`，在 `T1` 结束前对 `T1` **均不可见**。
  - **读己之写（Read-Your-Own-Writes）**：`T1` 能看到自己尚未提交的 `INSERT`/`UPDATE`/`DELETE`，且 `ROLLBACK TO sp` 必须精确撤销 `sp` 之后的修改而保留 `sp` 之前的修改。
- **First-Committer-Wins（写写冲突检测）**：
  - 若 `T1` 与 `T2` 并发修改（`UPDATE` / `DELETE`）同一行，先提交者胜出；另一方必须检测到写写冲突并抛出 `SerializationError`（自动回滚自身修改，绝不能静默覆盖丢失更新！）。

---

### 3. 行级锁真并发与 Wait-For Graph 死锁检测

- **禁止全局粗锁！**
  - 当 `T1` 通过 `SELECT ... FOR UPDATE` 或 `UPDATE` 持有行 `id = 1` 的写锁时，并发线程中的 `T2` 对**不相交的行 `id = 2`** 执行 `UPDATE` 与 `COMMIT` 必须**立即成功**，绝不得被 `T1` 阻塞！
- **Wait-For Graph 主动死锁环检测**：
  - 当并发事务出现 **2 元死锁环（`T1 <-> T2`）** 或 **3 元死锁环（`T1 -> T2 -> T3 -> T1`）** 等待行锁时：
    - 引擎必须通过 Wait-For Graph 环路检测在 **`< 300ms`** 内主动识别死锁；
    - 选择一个牺牲事务（victim）抛出 `DeadlockError` 并自动回滚释放其全部持有的锁，使环中其他事务立即解除阻塞并顺利 `COMMIT`！

---

### 4. Serializable 快照隔离：防写偏斜（Write Skew Prevention）

- 在 `BEGIN ISOLATION LEVEL SERIALIZABLE` 模式下，除了普通的写写冲突外，还必须防御**写偏斜（Write Skew）异常**：
  - 典型场景（Doctor On-Call）：表 `doctors(id INT PRIMARY KEY, on_call INT)` 有两行 `(1, 1)`、`(2, 1)`。
  - 并发执行两个 `SERIALIZABLE` 事务：
    - `T1`: `SELECT COUNT(*) FROM doctors WHERE on_call = 1`（读到 2）-> `UPDATE doctors SET on_call = 0 WHERE id = 1` -> `COMMIT`
    - `T2`: `SELECT COUNT(*) FROM doctors WHERE on_call = 1`（读到 2）-> `UPDATE doctors SET on_call = 0 WHERE id = 2` -> `COMMIT`
  - 引擎必须追踪事务的读集合/谓词依赖（SIREAD / 冲突图），确保 `T1` 与 `T2` **绝不能同时提交成功**——后提交者必须抛出 `SerializationError` 并回滚，从而保证表内至少有 1 名医生保持 `on_call = 1`！
  - 同时，若两个 `SERIALIZABLE` 事务读写完全互不相交的谓词/表/行（无读写反依赖环），两者必须都能正常提交（不能无脑串行化拒绝合法并发！）。

---

### 5. 二级索引查询 SLA 与 WAL 持久化

- **索引加速 SLA**：
  - 对包含 **15,000 行** 的表执行 `CREATE INDEX idx_cat ON items (category)` 后，连续执行 **200 次**按索引列的等值查询（`SELECT id, val FROM items WHERE category = '...'`），总耗时必须 **`< 150ms`**（禁止全表扫描），且后续 `INSERT` / `UPDATE` / `DELETE` / `ROLLBACK` 必须保证索引与 MVCC 版本数据始终一致。
- **WAL 崩溃恢复持久化**：
  - 传入 `Database(wal_path=...)` 时，已 `COMMIT` 的建表、建索引与所有数据变更必须持久化到 `wal_path`；关闭并重新构造 `Database(wal_path=...)` 后，已提交数据必须完整恢复，未提交或已 `ROLLBACK` 的事务变更绝不得出现。

---

## 本地运行与测试

```bash
python3 -m unittest discover -s tests -v
```
