# Task 05: MiniWeb OSS Framework Multi-File Bugfix Suite (Python)

## 背景

`miniweb/` 是一个轻量级 Python Web 路由与中间件框架内核（零第三方依赖），目前原有回归测试 `tests/test_regression.py` 全部通过。
近期社区连续上报了 **4 个跨多个模块的真实 Issue**。你的任务是在**保持原有公开 API 与回归测试完全向后兼容**的前提下，定位并修复这 4 个 Issue。

> 注意：禁止引入第三方依赖，不得删除或削弱 `tests/test_regression.py`。

---

## 待修复 Issue 列表

### Issue #104: 路由树回溯失败、正则参数约束与 `HEAD`/`405 Allow` 行为不合规

**现象与期望行为**：
1. **静态/参数/正则/通配符优先级与回溯**：
   - 路由段优先级必须严格为：**静态精确匹配 > 带正则约束的参数（如 `{id:\d+}`） > 普通参数（如 `{id}`） > 通配符（如 `{path:*}`，匹配剩余多段路径，可匹配空段或含 `/` 的多段）**。
   - **必须支持回溯**：例如同时注册 `/users/me/settings` 和 `/users/{id}/profile` 时，请求 `GET /users/me/profile` 在静态分支 `me` 找不到 `profile` 后，必须回溯到 `{id}` 参数节点并命中 `/users/{id}/profile`（提取 `params={"id": "me"}`），不能误报 404！
   - 同理，同时注册 `/items/{id:\d+}/detail` 和 `/items/{slug}/detail` 时：
     - `/items/42/detail` 命中正则路由（`params={"id": "42"}`）；
     - `/items/abc/detail` 命中普通参数路由（`params={"slug": "abc"}`）。
2. **URL 百分号解码**：
   - 路径参数值应做正确的百分号解码（例如 `/users/alice%20smith/profile` -> `params["id"] == "alice smith"`），但单段参数中的 `%2F` 应作为参数值中的 `/`（不得在解码前把参数错误拆成两段路径！）。
3. **`HEAD` 自动回退与 `405 Method Not Allowed`**：
   - 若某路径注册了 `GET` 但未显式注册 `HEAD`，收到 `HEAD` 请求时必须自动调用 `GET` handler，保留其状态码和响应头，但响应体必须清空为 `b""`（若显式注册了 `HEAD` 则调用显式 `HEAD` handler）。
   - 若路径匹配成功但 HTTP 方法不允许，必须返回 **`405`**，且响应头必须包含 **`Allow`**（列出该路径支持的所有方法，逗号+空格分隔且按字母排序；若支持 `GET` 则 `Allow` 也应包含 `HEAD`）。

---

### Issue #118: 洋葱中间件异常处理失真 & 多值响应头（`Set-Cookie`）被覆盖

**现象与期望行为**：
1. **多值响应头支持（`miniweb/headers.py` + `Response`）**：
   - 响应头和请求头查找必须**大小写不敏感**。
   - `Headers.add(name, value)` 必须允许同一 header 名保存多个值（特别是多个 `Set-Cookie`），通过 `Headers.get_list(name)` 按添加顺序返回全部值，通过 `Headers.items()` 返回全部 `(name, value)` 对（不得丢失重复键！）；`Headers.set(name, value)` 则覆盖该键的所有旧值；`Headers.get(name, default=None)` 返回第一个匹配值（或默认值）。
   - `Response.set_cookie(name, value, path="/", http_only=False, secure=False, same_site=None)` 多次调用时，必须在响应中保留**所有** `Set-Cookie` 头，绝不能互相覆盖。
2. **洋葱中间件与异常处理器协同**：
   - 中间件注册顺序 `app.use(mw1); app.use(mw2)` 必须严格按洋葱模型执行：`mw1(进入) -> mw2(进入) -> handler -> mw2(退出) -> mw1(退出)`。
   - 当 handler 或内层中间件抛出 `HTTPException` 或普通异常时：
     - 注册在 `app.exception_handler(ExcType)` 中的异常处理器（支持子类继承匹配，优先匹配更具体的异常类）必须将异常转换为 `Response`；
     - **关键**：外层中间件的退出逻辑（例如添加 `X-Request-Id`、`X-Timing` 或执行 `finally` 清理）在异常被框架转换成错误响应后**仍须正常拿到该错误 `Response` 并执行后置处理**（而不是绕过外层中间件直接丢弃外层响应头！）；同时，如果外层中间件自己显式 `try...except` 捕获了异常并返回一个自定义 `Response`，也必须生效！
     - 为使两者自洽：路由分发内核（最内层，包裹 handler 与内层错误转换）负责将未捕获的 `HTTPException` / 已注册异常转为 `Response`（对未注册的未知异常转为 `500` `Response`）；若中间件本身抛出 `HTTPException` 或已注册异常，最外层安全兜底仍应由 `exception_handler` 转换，避免裸异常泄漏出 `app.handle()`。

---

### Issue #127: `Accept` 内容协商忽略权重/优先级 & 多层 `mount()` 路径与中间件隔离错误

**现象与期望行为**：
1. **RFC 内容协商（`miniweb/negotiation.py`）**：
   - `negotiate_content_type(accept_header: str | None, supported: list[str]) -> str | None`：
     - `accept_header` 为空或 `None` 时返回 `supported[0]`（若 `supported` 非空）。
     - 严格解析 `q` 权重参数（`0.0 <= q <= 1.0`，默认 `1.0`；`q=0` 表示明确拒绝该类型，绝不能选中！）。
     - 匹配精度优先级：精确匹配 `type/subtype` > 类型通配 `type/*` > 全局通配 `*/*`。
     - 对每个 `supported` 候选类型，选取与其匹配的最具体 `Accept` 项的 `q` 值作为得分；最终选择得分最高者（`q > 0`），同分时精度更高者胜出，仍相同时按 `supported` 列表顺序优先；若没有任何可接受项，返回 `None`。
     - 忽略大小写与多余空白（如 `Application/JSON; Q=0.8`）。
2. **嵌套子应用挂载 `app.mount(prefix, sub_app)`**：
   - 支持单层与多层嵌套挂载（例如 `root.mount("/api", api_app)` 且 `api_app.mount("/v1", v1_app)`）。
   - 路径前缀必须按完整路径段边界匹配：挂载 `/api` 必须匹配 `/api` 与 `/api/items`，**绝不得**错误匹配 `/apiv2`！
   - 进入子应用时，子应用路由看到的路径是剥离前缀后的相对路径（如 `/items/42`，前缀精确匹配时为 `/`），且 `request.root_path` 应正确累加为完整挂载前缀（如 `"/api/v1"`，无多余双斜杠）。
   - **中间件隔离**：
     - 父应用的中间件必须包裹子应用请求（`parent_mw -> sub_mw -> sub_handler`）；
     - 子应用的中间件**绝不得**影响父应用的普通路由或兄弟子应用！

---

### Issue #139: 路径穿越安全漏洞 & 并发请求间 `request.state` 状态污染

**现象与期望行为**：
1. **路径穿越防护**：
   - 对通配符路由参数（`{path:*}`）或 `safe_join(base_dir, rel_path)` 工具函数：
     - 任何包含 `..` 路径段、百分号编码穿越（如 `%2e%2e`、`%2E%2E%2F`、双重编码或反斜杠 `\` 穿越）以及试图逃逸 `base_dir` 的路径，必须被拒绝（`safe_join` 抛出 `HTTPException(400, "invalid path")` 或 `403`；对带 `..` 越出根目录的请求路径不得绕过路由边界或访问 `base_dir` 之外的文件）。
2. **彻底消除请求间状态污染**：
   - 每个 `Request` 必须拥有**严格独立**的 `request.state` 字典与 `request.params` 字典。
   - 在多线程高并发调用 `app.handle(...)` 时，请求 A 写入 `request.state["user"] = "alice"` 绝不得泄漏到并发或后续的请求 B 中！

---

## 本地运行与测试

```bash
python3 -m unittest discover -s tests -v
```
