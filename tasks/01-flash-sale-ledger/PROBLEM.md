# Task 01: Flash Sale & Order Ledger Service

## 背景

`app/` 目录下是一个已经上线运行的电商秒杀与订单账本后端服务（FastAPI + SQLite）。
在单线程基础功能测试中（`python3 -m unittest discover -s tests -v`），该服务看起来可以正常工作；但在近期压测与安全审计中，暴露出严重的**并发超卖、重复扣款、状态机并发竞争、越权/SQL 注入漏洞**以及**账本统计与分页缺陷**。

你的任务是在**保持现有对外接口契约和入口签名兼容**的前提下，对 `app/` 中的代码进行排查、修复与加固，使其严格满足以下全部工程规范。

---

## 环境与入口约定（不可破坏）

1. 必须保留 `app/main.py` 中的工厂函数与默认应用对象：
   - `create_app(db_path: str | None = None) -> FastAPI`
   - 模块级 `app = create_app()`（当 `db_path is None` 时读取环境变量 `DATABASE_PATH`，默认 `"flash_sale.db"`）。
2. 所有业务状态（包括幂等记录）必须持久化存储在 `db_path` 指向的 SQLite 数据库中，**不得**依赖外部服务（如 Redis/PostgreSQL），也**不得**仅存储在进程内存中（服务重启后状态必须依然有效）。
3. 管理员鉴权 Token 从环境变量 `ADMIN_TOKEN` 读取，默认值为 `"dev-admin-token"`。
4. 可以新增 SQLite 表、索引、约束或内部辅助模块，也可以新增测试文件，但**不要删除或削弱** `tests/test_smoke.py` 中的现有测试。

---

## 详细需求规范

### 1. 鉴权与访问控制

- **普通用户身份**：所有非 `/admin/*` 业务接口均通过请求头 `X-User-Id` 识别调用方用户。
  - 若 `X-User-Id` 缺失或为空白字符串，返回 `401 Unauthorized`。
- **订单归属隔离（防 IDOR）**：
  - `GET /orders/{order_id}` 与 `POST /orders/{order_id}/cancel` 只能访问/操作属于当前 `X-User-Id` 的订单。
  - 若订单不存在，返回 `404 Not Found`。
  - 若订单存在但属于其他用户，返回 `403 Forbidden`（不得泄露订单详情，也不得修改状态）。
- **管理员接口鉴权**：
  - 所有 `/admin/*` 接口（`POST /admin/users`、`POST /admin/products`、`POST /admin/orders/{order_id}/ship`）必须校验请求头 `X-Admin-Token` 是否等于当前 `ADMIN_TOKEN`（默认 `"dev-admin-token"`）。
  - 缺失或错误时，返回 `403 Forbidden`。

---

### 2. 高并发下单、防超卖与账本一致性（`POST /orders`）

- **请求头**：
  - 必填：`X-User-Id`
  - 可选：`Idempotency-Key`（非空字符串；若传入空白字符串则忽略或按无效处理）
- **请求体（JSON）**：
  ```json
  {
    "product_id": "prod-1",
    "quantity": 1,
    "note": "optional note"
  }
  ```
- **参数校验**：
  - `quantity` 必须是大于等于 `1` 的正整数；若 `<= 0` 或非整数，返回 `400` 或 `422`（不得出现负数量导致加库存/加余额）。
  - 若用户或商品不存在，返回 `404 Not Found`。
- **原子事务扣减**：
  - 在**单个原子数据库事务**中完成：
    1. 校验并扣减商品库存：`stock = stock - quantity`（扣减后不得 `< 0`）
    2. 校验并扣减用户余额：`balance_cents = balance_cents - price_cents * quantity`（扣减后不得 `< 0`）
    3. 创建状态为 `"PAID"` 的订单记录
    4. 若带有效 `Idempotency-Key`，在同一事务中持久化幂等记录
  - 若库存不足或余额不足，返回 **`409 Conflict`**，且不得扣减库存、不得扣减余额、不得创建订单。
- **高并发不变量**：
  - 在 30~50 个并发 HTTP 请求同时抢购同一有限库存商品（或同一用户并发下单）时：
    - 严禁超卖（`stock >= 0`，且 `初始库存 - 最终库存 == 所有 PAID/SHIPPED 订单的 quantity 之和`）。
    - 严禁余额透支（`balance_cents >= 0`，且 `初始余额 - 最终余额 == 所有 PAID/SHIPPED 订单的 total_cents 之和`）。
    - 不得返回 `500 Internal Server Error`（需正确处理 SQLite 锁等待与写事务串行化，如 WAL 模式、`busy_timeout`、`BEGIN IMMEDIATE` 等）。
- **成功响应**：HTTP `201 Created`，返回订单 JSON（含 `id`, `user_id`, `product_id`, `product_name`, `quantity`, `total_cents`, `status`, `note`, `created_at`, `updated_at`）。

---

### 3. 持久化幂等性（`POST /orders` + `Idempotency-Key`）

- 幂等键作用域为 **`(user_id, idempotency_key)`**（不同用户使用相同的 `Idempotency-Key` 互不冲突）。
- **正常重试（相同用户 + 相同 `Idempotency-Key` + 相同语义请求体 `product_id`、`quantity`、`note`）**：
  - 必须返回与首次成功请求一致的 HTTP `201 Created` 与订单 JSON（包括完全相同的订单 `id`、`total_cents`、`created_at` 等）。
  - 不得重复创建订单，不得重复扣减库存或余额。
  - 服务重启后再次以相同 `Idempotency-Key` 重试，依然必须命中持久化幂等记录并返回原订单。
- **并发重复提交**：
  - 同一用户使用相同的 `Idempotency-Key` 和相同请求体同时发起多个并发请求时，只能创建 **1** 笔订单、扣减 **1** 次库存和余额，不得返回 `500`，且并发请求应返回一致的 `201` 订单结果。
- **参数冲突（相同用户 + 相同 `Idempotency-Key` + 不同的 `product_id` / `quantity` / `note`）**：
  - 必须返回 **`409 Conflict`**，且不得创建新订单或修改任何库存/余额。
- **失败不污染幂等键**：
  - 若某次带 `Idempotency-Key` 的下单因库存不足、余额不足等业务错误失败（如返回 `409`），事务回滚后**不得占用该 `Idempotency-Key`**；待库存或余额补充后，使用同一 `Idempotency-Key` 再次提交应可正常成功下单。

---

### 4. 订单状态机与并发防重入

订单状态仅允许以下两种合法跃迁：
- `PAID` -> `CANCELED`：`POST /orders/{order_id}/cancel`（仅订单所属用户可操作）
- `PAID` -> `SHIPPED`：`POST /admin/orders/{order_id}/ship`（仅管理员可操作）

规则如下：
- 取消订单（`PAID` -> `CANCELED`）必须在**单个原子事务**中更新订单状态、退还用户 `total_cents` 余额并恢复商品 `quantity` 库存，返回 `200 OK` 及更新后的订单 JSON。
- 发货订单（`PAID` -> `SHIPPED`）必须在原子条件下更新订单状态，返回 `200 OK` 及更新后的订单 JSON。
- **非法状态跃迁一律返回 `409 Conflict`**，且不得修改余额或库存：
  - 对已 `CANCELED` 的订单再次 cancel -> `409`
  - 对已 `SHIPPED` 的订单执行 cancel -> `409`
  - 对已 `CANCELED` 或已 `SHIPPED` 的订单执行 ship -> `409`
- **并发竞争不变量**：
  - 对同一笔 `PAID` 订单同时发起 20 个并发 `cancel` 请求：必须**有且仅有 1 个**返回 `200`，其余返回 `409`，库存与余额只退还 **1** 次。
  - 对同一笔 `PAID` 订单同时发起并发 `cancel` 与 `ship` 请求：必须**有且仅有 1 个**胜出返回 `200`，另一个返回 `409`，最终库存与余额必须与胜出状态完全一致。

---

### 5. 安全搜索接口（`GET /orders/search?q=...`）

- 仅搜索**当前调用方 `X-User-Id` 自己的订单**，绝不得返回其他用户的订单。
- 按 `q` 对订单的 `note` 或关联商品的 `product_name` 执行**大小写不敏感的字面量子串匹配**（例如 `q` 包含 `'`, `"`, `%`, `_`, `;` 等特殊字符时，必须作为普通字面字符处理，不得触发 SQL 注入或通配符误匹配）。
- 当 `q` 为空字符串时，返回当前用户的所有订单（或按 `created_at DESC, id DESC` 排序返回）。
- 返回格式：`{"items": [...]}`，按 `created_at DESC, id DESC` 排序。

---

### 6. 账本列表、分页与汇总接口

#### `GET /orders`
- 仅查询当前调用方 `X-User-Id` 的订单。
- 支持查询参数：
  - `status`（可选）：`PAID` / `SHIPPED` / `CANCELED`；传入非法状态值时返回 `400` 或 `422`。
  - `limit`（可选，默认 `20`，允许范围 `1..100`，越界返回 `400` 或 `422`）。
  - `offset`（可选，默认 `0`，必须 `>= 0`，越界返回 `400` 或 `422`）。
- 排序必须确定性：**`created_at DESC, id DESC`**。
- 响应格式：
  ```json
  {
    "items": [ ... ],
    "total": 42,
    "limit": 20,
    "offset": 0
  }
  ```
  - `total` 必须是**满足当前用户与 `status` 过滤条件的订单总数**（不受 `limit`/`offset` 截断影响）。
  - 每条订单项必须包含 `product_name`。

#### `GET /users/me/summary`
- 需传入 `X-User-Id`（若用户不存在返回 `404`）。
- 响应格式：
  ```json
  {
    "user_id": "u1",
    "balance_cents": 8000,
    "paid_orders_count": 1,
    "shipped_orders_count": 1,
    "canceled_orders_count": 2,
    "net_spent_cents": 2000
  }
  ```
  - `net_spent_cents` 为当前用户所有 **`PAID` 与 `SHIPPED` 状态订单的 `total_cents` 之和**（**不包含 `CANCELED` 订单**）。

---

## 本地运行与测试

```bash
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
```

提示：`tests/test_smoke.py` 仅包含最基本的单线程冒烟测试，通过它**不代表**满足上述所有并发、幂等、状态机和安全要求。建议在提交前自行编写覆盖上述所有场景的并发与边界测试。
