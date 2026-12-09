# 关于 `HTTP operation timed out after 120000ms` 的逐条答复（Q1–Q6）

**致**：llm-sdk / multi-protocol-llm-client 维护方  
**来自**：Spread AI / `agentruntime` 维护方  
**性质**：技术答复 + 缺陷自认 + 整改方案（**内部草稿：对外发送前须项目负责人确认**）  
**证据基线**：后端仓库 `G:\project\agent\agentruntime`，分支 `master`，`HEAD=74cfcc5f65ee93a4c45c9512f38c5bc79b22fd52`，`git status --porcelain` 为空；`agentruntime/src/agent_runtime/llm_client/pythonsdk_bridge/clients.py`（847 行）全文 `sha256=36e677ac5b2ca59c6223bfe34fd813b4bd5ca5b32a50b3c79914fe3a9d5e7698`。  
**行号约定**：本文行号基于上述 commit；你方若在别的 commit 核对，行号可能偏移，请以函数名 + 代码片段为准。  
**本轮边界**：只提供源码/仓库配置层证据。未查运行日志与数据库、未启动任何服务、未改任何代码。

---

## 0. 结论口径（先看这段，避免继续在“SDK 默认”上打转）

1. **120000 不是 SDK 的“整条请求总时长上限”，是我方在 `_build_transport_timeouts()` 里显式传给 SDK 的 `TransportTimeouts.stream_idle_timeout_ms` 值**（`clients.py:65-73`，常量落在 **L72**）。你方的判断是对的，我方确认。
2. 该计时器语义：**连续 120000ms 没有从 socket 读到任何字节**即判超时，每收到一个 chunk 重置一次；不是“请求已经跑了 2 分钟”。
3. 同一结构里另外两个计时器：`connect_timeout_ms=15000`（固定值）、`response_header_timeout_ms=timeout_ms`（= 我方设置值，默认 20 分钟 = 1,200,000ms）。
4. 因此本次故障的准确表述是：**最后一段字节到达之后 120 秒内没有新字节**，而不是“生成本身超过 2 分钟”。你方“一直在流式输出”与“2 分钟断开”若要同时成立，中间必然存在一段 ≥120s 的字节空档（服务端暂停写、中间层攒缓冲、或链路卡顿）——这也是 Q5 值得查的原因（见 §6）。
5. 我方对自身缺陷的定性：**120000 是照抄你方默认值后被固化成常量的“没人动过的默认值”，不是为长流式生成刻意收紧到 2 分钟**；但它与同一结构里的 response_header（默认 20 分钟）严重不匹配，属于我方缺陷，必须修（见 §7）。

### 0.1 逐条速览

| 问题 | 一句话结论 | 详证 |
| :--- | :--- | :--- |
| Q1 线上版本 / 是否刻意 | 代码是 master 工作区实况（L72=`120000`）；与“首包改 20 分钟”整改**同一次提交 `b345473` 引入、此后从未修改**（git blame + `git log -S` 双向可证），属照抄默认而非刻意收紧；线上为 PyInstaller 打包，仓库文本**无法**证明“线上第 72 行就是这一行”，需 traceback 行号或包哈希闭环 | §3 |
| Q2 最后 chunk→报错差值 | **给不出**：trace 不采集 chunk 级/首字节/最后字节时间戳，不编造 request id 与时间；能给的字段与补救路径见 §4 | §4 |
| Q3 是否重试 / RetryingEvent | 没有重试、没有 RetryingEvent：`RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False)`；`attempt=1` 是 SDK 硬编码，不作证据 | §5 |
| Q4 请求级 timeouts 覆盖 | 没有：`RequestOptions` 不传 `timeouts`；全链路唯一注入点是 `_build_transport_timeouts()`（五个协议客户端）；生图 300s 属独立链路，1h 是应用层 watchdog 不下传 SDK | §6.1 |
| Q5 中间层 | 仓库内 provider **出站**链路无 nginx/Caddy/自研网关/gzip 配置；入站（公网→本机）有 Caddy 但不在出站链路上；仓库外系统代理不可证实 | §6.2 |
| Q6 怎么改 | 推荐**方案 C（两者并行）**：我方把 stream_idle 做成设置项（默认对齐 20 分钟）+ 推动 SDK 文档化并补 chunk 级观测 | §7 |

---

## 1. 先修正一处引用（对事不对人，不影响结论）

你方问题里写的 `clients.py:406（OpenAI Responses）` 实际是**智谱 Chat（OpenAI 兼容协议）**客户端的注入点：

- `class PythonSdkZhipuChatCompletionsClient` 在 `clients.py:353`，`async def request` 在 L360，其 `ClientConfig` 在 L402-408，`timeouts=` 在 **L406**（复用 `OpenAIChatCompletionsClient` 这个 OpenAI 兼容实现）。
- `OpenAIResponses` 客户端在 `clients.py:714`（`class PythonSdkOpenAIResponsesClient`），`request` 在 L721，注入点在 **L795**。

两处注入的是同一个 `_build_transport_timeouts()`，所以对结论无影响；但引用行号建议更正，避免后续对不上。五个客户端的完整注入点见 §6.1。

---

## 2. Q1：`clients.py:72` 是不是线上跑的版本？刻意设 2 分钟还是照抄默认？

### 2.1 代码内容（原样贴出，基于上述 HEAD）

```python
async def _build_transport_timeouts() -> TransportTimeouts:      # L65
    """按本次尝试的环境覆盖或异步读取的设置构造传输超时。"""
    timeout_seconds = await aresolve_llm_response_header_timeout_seconds()
    timeout_ms = int(max(1.0, timeout_seconds) * 1000)
    return TransportTimeouts(
        connect_timeout_ms=15000,
        response_header_timeout_ms=timeout_ms,
        stream_idle_timeout_ms=120000,                          # L72 ← 你方问的这行
    )
```

`stream_idle_timeout_ms` 是**硬编码字面量**：当前没有任何设置项、环境变量或参数可以覆盖它（`grep -rn stream_idle agentruntime/src` 仅命中 L72 与本文件）。

### 2.2 是不是线上跑的版本：可证实边界（必须说清）

**能证实的**：

- 后端仓库 `master` 指向 `74cfcc5f65ee93a4c45c9512f38c5bc79b22fd52`，`git status --porcelain` 输出为空（工作区无未提交改动），`clients.py` 全文 sha256 = `36e677ac…7698`。即：**仓库当前内容就是 L72=`stream_idle_timeout_ms=120000`**。
- 打包脚本确实把 pythonsdk 打进了 runtime：`agentruntime/scripts/build_desktop_runtime.py` 使用 `--collect-submodules pythonsdk --collect-data pythonsdk --copy-metadata multi-protocol-llm-client`。

**不能证实的（我方不糊弄）**：

- 线上 Runtime 是 PyInstaller 产物，源码被冻结进 `spread-ai-runtime.exe` / PYZ；构建目录 `agentruntime/build/backend-dist/spread-ai-runtime/_internal/agent_runtime` 下只有 10 个资源目录（如 `AGENTS.md`），**没有 llm_client 源码或可读的 .pyc 文本**。
- 因此我方**无法用仓库文本证明“线上二进制的第 72 行就是这一行”**。要闭环需要你方给其中任一：① 该次报错的 traceback 行号；② 部署包哈希 / 版本标识。给我方后可以逐字节比对。

### 2.3 刻意 vs 照抄：照抄默认值，不是刻意设 2 分钟（三条证据）

1. **SDK 默认就是 120000**：我方缺陷记录 `.tmp/issue-llm-response-header-timeout.md:28-33` 原文照录了你方的 `TransportTimeouts` 默认值（15000 / 60000 / 120000），与我方 `_build_transport_timeouts()` 的三个值一一对应。
2. **那轮整改没有动它**：同文件 L72-79 区段记录的是“把写死的首包 60s 改成可配置 20 分钟”的整改后代码，`stream_idle_timeout_ms=120000` 被原样保留；整改目标只写 response_header，全文没有关于 stream_idle 的讨论或取舍记录。
3. **git 历史里它只被引入过一次，此后从未被修改**：`git blame -L 65,73 -- src/agent_runtime/llm_client/pythonsdk_bridge/clients.py` 显示 L72 属于 commit `b345473`（2026-11-03，主题 `feat(llm_client): 增加 LLM 客户端运行时首包超时用户动态共享配置与长超时支持`）；`git log -S"stream_idle_timeout_ms" -- <clients.py>` 全历史只命中这一个提交（后续 `08e0105c` 2026-11-25 只改了 L65-67 的取值逻辑与 docstring，没碰 L72）。也就是说：**它和那次“首包超时改成 20 分钟”的整改是同一次提交引入的，之后没有任何人动过**。另一条反证是单测把它当**固化预期值**断言——`agentruntime/tests/test_llm_client_settings.py:218-222`，其中 L222 `assert timeouts.stream_idle_timeout_ms == 120000`。

**结论**：这是一个“没人动过的默认值”。历史上没有任何人做过“长流式生成要 2 分钟”这个决策；反过来说，我方也从未评估过它对大文件长流的影响——这是我方的失误。

---

## 3. Q2：trace 里“最后一个 chunk 时间戳 → 报错时刻”的差值是多少？是不是 ≈120s？

### 3.1 直接回答：给不出，且不能编造

当前 `llm_http_trace` **不采集 chunk 级时间戳**，也不采集首字节/最后字节时间。你方要的 request id、首字节时间、最后 chunk 时间，本轮我方一个都无法提供——不是不愿给，是**数据不存在**。

### 3.2 证据：trace 到底有什么

表结构：`agentruntime/src/agent_runtime/llm_http_trace/infrastructure/sqlite_llm_http_trace_repository.py:49-90`（`CREATE TABLE llm_http_traces`）。与时间相关的列只有整次交换粒度：

| 列 | 行号 | 说明 |
| :--- | :--- | :--- |
| `started_at TEXT NOT NULL` | L83 | 请求开始 |
| `completed_at TEXT` | L84 | 交换结束（**含失败落库时刻**） |
| `duration_ms INTEGER` | L85 | 整次交换耗时 |
| `sse_event_count INTEGER` | L80 | 字段存在，但 pythonsdk 桥**当前未填充**（见下） |

没有的列：首字节时间、最后字节时间、per-chunk 时间戳、任何 chunk 序号↔时间的映射。

桥接器：`agentruntime/src/agent_runtime/llm_client/pythonsdk_bridge/trace_inspector.py`（全文 107 行）只实现三个回调——`on_request`、`on_response_headers`、`on_exchange_complete`；**没有 chunk 级回调**，SDK 侧也没有我方消费的逐块观测点。`record_completed` / `record_failed` 的调用参数里都没有 `sse_event_count`，所以该列在 pythonsdk 路径上实际为 NULL。

写入路径：`llm_http_trace/service.py`：`record_completed()`（L353 起）与 `record_failed()`（L394 起）都只是在 `record_started()` 的 base 记录上补 `status / completed_at / duration_ms` 等字段；失败路径的 `completed_at=utc_now()` 在 **L442**，即“报错落库时刻”。

### 3.3 现在能给什么，以及怎么才能给到你要的差值

**（A）给 request id + 授权后，可给这些真实值**（本轮用户明确只做源码证据、未授权查日志/数据库，所以现在是空模板）：

| 字段 | 用途 |
| :--- | :--- |
| `llm_request_id` | 该次请求的 trace 主键 |
| `started_at` / `completed_at` / `duration_ms` | 请求总耗时，以及报错落库时刻 |
| `status` / `error_type` / `error_message` | 失败类型与原始错误串 |
| `status_code` / `response_headers` | 上游返回码与响应头 |
| `response_body_bytes` / `response_body_text` | 已收到的响应体（SSE 原文聚合，可人工数事件） |

**（B）不含时间戳的旁证**：`_consume_sdk_stream()` 在失败时会发布语义流事件 `llm.response.stream.failed`，payload 携带 `event_count`（`clients.py:245-253`，`event_count` 在 L249）。它能证明“断开前确实已经消费过 N 个 SDK 流事件”（即已经输出过内容），但**没有时间维度**，因此推不出差值。

**（C）要精确差值，必须新增观测**，两条路任选：

1. 推动 SDK 在 `HttpInspector` 上暴露 chunk 级回调（或至少 `on_first_byte` / `on_last_chunk` 时间戳），我方接入 trace；
2. 我方 trace 表增 `first_byte_at` / `last_chunk_at` 两列并在 `_consume_sdk_stream()` 的循环里打点。

**（D）现在唯一的可用推导（是推论，不是记录值，请按推论对待）**：若确认是 stream_idle 到期，则“最后收到字节的时刻” ≈ `completed_at - 120000ms`（由计时器定义直接推出，误差为内核调度 + 落库时延量级）。要精确到 ±几秒，必须走（C）。

---

## 4. Q3：有没有收到 RetryingEvent 或任何重试记录？

**没有。** 三条证据：

1. 重试策略固定单次：`RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False)`，出现在 `_consume_sdk_stream()` 的 `RequestOptions`（`clients.py:107`）与五个客户端 `ClientConfig`（L310 / L407 / L511 / L652 / L796）。
2. 全仓 `agentruntime/src` 检索 `RetryingEvent`：**0 命中**（同一次检索里 `retry_on_mid_stream_error` 只命中上述 6 处策略构造）。我方没有注册、也没有消费任何重试事件，因此即使 SDK 发了，我方也没有记录通道。
3. 与 SDK 语义一致：流已经开始输出后 `retry_on_mid_stream_error=False` 不重试。

**提醒（与你方判断一致）**：错误串里的 `attempt=1` 是 SDK transport 层硬编码，**不能**作为“重试次数”证据。请以 `max_attempts=1` + “`RetryingEvent` 零引用”为准。

---

## 5. Q4：`RequestOptions` 里有没有再传一次 `timeouts=`？别处有没有传过别的超时？

### 5.1 请求级无覆盖

`_consume_sdk_stream()` 构造的 `RequestOptions`（`clients.py:103-108`）只有四个字段：`cancel_token` / `custom_body_json` / `inspectors` / `retry_policy`，**没有 `timeouts=`**。全仓 `RequestOptions(` 的构造点里也没有出现 `timeouts` 参数。

### 5.2 全链路唯一注入点（五个协议客户端）

| 客户端 | class / request | `ClientConfig` | `timeouts=` |
| :--- | :--- | :--- | :--- |
| `PythonSdkOpenAIChatCompletionsClient` | L259 / L266 | L305 | **L309** |
| `PythonSdkZhipuChatCompletionsClient` | L353 / L360 | L402 | **L406** |
| `PythonSdkClaudeMessagesClient` | L450 / L457 | L506 | **L510** |
| `PythonSdkGeminiStreamClient` | L560 / L567 | L647 | **L651** |
| `PythonSdkOpenAIResponsesClient` | L714 / L721 | L791 | **L795** |

五处写法完全一致：`timeouts=await _build_transport_timeouts(),`，紧随其后是 `retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),`。默认装配走 pythonsdk：`llm_client/llm_client_factory.py:80`，`SPREAD_AI_USE_PYTHONSDK_CLIENTS` 默认 `"true"`。

### 5.3 别处确实有超时值，但都不在这条链路上（防止误判）

| 位置 | 值 | 是否影响本次 |
| :--- | :--- | :--- |
| `agentruntime/src/agent_runtime/image_generation/openai_images_client.py:65-72` | `connect 30000 / response_header 300000 / stream_idle 300000` | **否**，独立的图像生成链路，不参与 LLM 对话 |
| `llm_client/llm_request_service.py:96` `_DEFAULT_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS = 60 * 60` | 1 小时，可用 `SPREAD_AI_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS` 覆盖 | **否**，应用层 watchdog：`_await_client_request()`（L1387 起）用 `asyncio.wait({task}, timeout=effective_timeout)`（L1411）包住整次调用，**不下传 SDK**；到点取消任务并抛 `LlmRequestTimeoutError` |
| `llm_client/llm_protocol_clients.py:40-41` | `_DEFAULT_LLM_HTTP_TIMEOUT_SECONDS = 300.0` / `_DEFAULT_LLM_HTTP_CONNECT_TIMEOUT_SECONDS = 30.0` | **否**，这是 legacy 自研 httpx 客户端，仅当 `SPREAD_AI_USE_PYTHONSDK_CLIENTS=false` 时装配；其读超时取 `aresolve_llm_response_header_timeout_seconds()` |

结论：**给 pythonsdk 传超时的地方只有 `_build_transport_timeouts()` 一处，没有请求级二次覆盖，也没有第二个值竞争。**

---

## 6. Q5：链路上还有没有 nginx / Caddy / 自研网关 / SSE 转发层？

分三段讲，避免“绝对没有”这种用仓库证不出来的话。

### 6.1 仓库内的 provider **出站**链路：没有中间层配置

检索范围 `G:\project\agent` 全仓（`respect_gitignore=false`，排除 `.git` / `node_modules` / `__pycache__` / `build` / `dist` / `build-resources`）：

| 关键字 | 命中 |
| :--- | :--- |
| `proxy_read_timeout` | 0 |
| `proxy_buffering` | 0 |
| `GZipMiddleware` | 0 |
| `HTTPS_PROXY` / `http_proxy` | 0 |
| 文件名 `Caddyfile` / `docker-compose*.yml` / `nginx.conf` | 0 |
| `X-Accel-Buffering` | 3 处，见下（都不是出站） |

仓库里确有两类 SSE 转发代码，但都不在 runtime→provider 的这条 socket 上：

1. **Electron 主进程 `/api` 代理**（渲染进程 ↔ 本机 Runtime）：`agent-frontend/electron/main.mjs:146-151` 定义 `PROXY_REST_HEALTH_TIMEOUT_MS=5000` / `PROXY_REST_CONTROL_TIMEOUT_MS=15000` / `PROXY_REST_DEFAULT_TIMEOUT_MS=65000` / `PROXY_REST_MAX_SOCKETS=128` / `PROXY_SSE_OPEN_TIMEOUT_MS=15000` / `PROXY_SSE_MAX_SOCKETS=128`；`/api` 前缀在 L318-319 转给 `proxyApiRequest`，SSE 分支进 `proxySseRequestWithNodeHttp`（定义 **L662**）。它只有“建连/首包 15s”超时（L748-753），**没有 SSE idle/read 超时**，靠 `pause()/resume()` 背压。它代理的是浏览器↔本机 Runtime，**不参与** pythonsdk↔服务商的 socket。
2. **Runtime 自己的 north_gateway SSE 适配器**：给响应加 `X-Accel-Buffering: no`（`lasp_client_rest_adapter.py:100`、`file_resource_rest_adapter.py:278`、`communication_rest_adapter.py:374`），用途是**防止我方下游**代理缓冲，方向也是入站。

### 6.2 仓库外：两项必须由你方/运维侧排除（我方不可证实）

- **系统级代理**：仓库内 `HTTPS_PROXY` / `http_proxy` 0 命中，但操作系统级/环境变量级代理我方无法用仓库证据排除。若运行环境设了 `HTTPS_PROXY` 指向自建代理，中间层就在仓库之外。
- **运维层 Caddy（入站，不是出站）**：`.agent/05-ops-and-env/local-and-network-ops.md:22` 记录新上海 VPS 上有 Caddy 2.6.2（`/etc/caddy/Caddyfile`，非 root 用户 `caddy`，`admin off`）；同文件 L32 记录 PC2 回源 proxy 开启 `flush_interval -1`（SSE 不缓冲）。但：① 配置本体不在仓库；② 它位于“公网→本机 Runtime”的**入站**链路，**不在** runtime→provider 的出站链路上。

**准确措辞**：仓库内 provider 出站链路**没有**任何 nginx / Caddy / 自研网关 / gzip / 缓冲配置；仓库外的系统代理与外部网关**无法用仓库证据证实或证伪**。

### 6.3 为什么仍然值得查中间层

`stream_idle` 只看“socket 上有没有字节”。任何一层攒缓冲（不带 flush 的代理、gzip 压缩器、服务端批量写、甚至 Nagle + 延迟 ACK 的极端组合）都会把“应用层还在生成”变成“socket 上 120s 无字节”。因此最有效的排除方式不是翻仓库，而是**比对 provider 侧该次请求的服务端日志**（服务端是否中途停写过 ≥120s）与我方 trace 的 `duration_ms`。

---

## 7. Q6：我方打算怎么改

先给判断：这不是“调一个数字”能收尾的事，要分清两个责任面。

- **我方责任（必须修）**：`stream_idle_timeout_ms=120000` 是硬编码、无设置项、无文档、无告警，且与同一结构里 response_header（默认 20 分钟）差 10 倍，语义上互相打架。
- **SDK 责任面（建议推动）**：`stream_idle_timeout_ms` 的语义/默认值/与“总时长”的区别没有公开文档，且没有 chunk 级观测能力——每个接入方都会踩同一个坑，且事后无法自证。

### 7.1 三方案对比

| 维度 | A：本仓库可配置化（默认对齐 20 分钟） | B：推动 SDK 文档化 + chunk 观测 | C：两者并行（推荐） |
| :--- | :--- | :--- | :--- |
| 止血速度 | 快（我方一个版本即可生效，不依赖 SDK 发版） | 慢（取决于你方排期与发版节奏） | 快（A 先止血） |
| 是否解决根本问题 | 否，只解决我方 | 是，解决所有接入方 | 是 |
| 事后可自证（Q2 类问题） | 否 | 是（chunk 级时间戳） | 是 |
| 改动成本 | 中（后端 3 文件 + 前端 2 文件 + 测试） | 低（文档 + 一个回调 + 错误串增强） | 中（两者叠加，但可分批上线） |
| 风险 | 拉长错误发现延迟、长连接占用 | 几乎无（SDK 侧向后兼容） | 需控制“idle 上限 ≤ 外层 watchdog”这条约束 |
| 依赖外部配合 | 无 | 强 | A 不依赖，B 依赖 |

**推荐 C**：A 解决“我方下一版不能再 2 分钟砍长流”，B 解决“下次再出这类问题能自证、且别的接入方不重复踩坑”。两者不是替代关系。

### 7.2 方案 A 的改动清单（只出方案，本轮不改代码）

| # | 文件 | 改动 |
| :--- | :--- | :--- |
| 1 | `agentruntime/src/agent_runtime/llm_client/settings_repository.py` | ① 新增常量 `DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES = 20`（与 L19 `DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES` 并列）；② `LlmClientRuntimeSettings`（L35-44 区段）加字段 + `to_dict`；③ 旧 SQLite 仓储 `_SCHEMA`（L22-27）与该路径读写（注意 `CREATE TABLE IF NOT EXISTS` 不会给老库加列，需 `ALTER TABLE` 或明确该路径只服务测试）；④ `PostgresLlmClientSettingsRepository.get_settings/save_settings`（L124-168）payload 增字段，缺字段回退默认（JSON payload 天然向后兼容）；⑤ 新增 `_stream_idle_override_seconds()`（仿 L190-210），支持 `SPREAD_AI_LLM_STREAM_IDLE_TIMEOUT_SECONDS` / `SPREAD_AI_LLM_STREAM_IDLE_TIMEOUT_MINUTES`；⑥ 新增 `resolve/aresolve_llm_stream_idle_timeout_seconds()`（仿 L224-240，`monitored_to_thread` 走 `BlockingPool.DB_CORE`） |
| 2 | `.../llm_client/pythonsdk_bridge/clients.py` | `_build_transport_timeouts()`（L65-73）里 L72 改为读新 resolver，并在注释写明“块间空闲，随 chunk 重置”语义 |
| 3 | `.../llm_client/north_gateway/llm_client_settings_rest_adapter.py` | `LlmClientSettingsResponse`（L13-17）与 `LlmClientSettingsUpdateBody`（L20-28）加字段 + 校验；GET（L44-48）/ PUT（L51-66）映射补字段。**校验上限建议 `le=60`**（与 1h watchdog 对齐），而非现在 response_header 的 `le=1440` |
| 4 | `agent-frontend/src/features/settings/settingsApi.ts:400-410` | 两个 type + 请求函数补字段 |
| 5 | `agent-frontend/src/features/settings/SettingsPage.tsx:1287-1319` | 新增第二个输入框、校验文案（必须写清“响应头等待”与“流式块间空闲”是两段不同超时）、dirty 判定、提交 |
| 6 | `agentruntime/tests/test_llm_client_settings.py` | **L222 的硬断言 `== 120000` 必须改**；补“默认 20 分钟 / env 优先级 / settings 覆盖 / REST 字段往返 / 非法值”用例（REST 用例可仿 L188-207） |
| 7 | 文档与项目记忆 | 本文件 + `.agent/` 中 LLM 超时相关约束（实现节点做） |

### 7.3 风险（必须一起评估，不能只调数字）

1. **错误发现延迟**：真卡死（对端不发字节也不发 FIN）时，从 2 分钟变 20 分钟才发现。建议配“首内容到达”独立快速告警，而不是靠 idle 计时器兜。
2. **与 1 小时 watchdog 的关系**：`llm_request_service.py:96` 的 1 小时是外层硬顶。若 idle 设到 ≥60 分钟，外层先杀，SDK 计时器永不生效 → 设置项变成假开关。**必须约束 `stream_idle ≤ attempt_timeout`**（或 UI 上限 60 分钟）。
3. **长连接与并发占用**：provider admission、连接池、socket 槽位（Electron SSE 侧 `PROXY_SSE_MAX_SOCKETS=128`）会被长时间空转占用，高并发下等价于缩容。
4. **语义混淆**：response_header（首包前）与 stream_idle（块间）不是一回事。UI 文案若只写“超时时间”，用户会误以为“总超时 20 分钟”。
5. **掩盖真实故障**：把 idle 拉长会把“服务端中途停摆”从报错变成“长时间无输出”，需要配套进度提示与取消入口（前端已有取消链路，需确认对长流可见）。

### 7.4 验证方式（实现节点执行，本轮不做）

- **单测**：`pytest agentruntime/tests/test_llm_client_settings.py -q`（含改后的 L222 断言与新增用例）。
- **语义验证**：本地起可控 SSE 桩（每 30s 吐一个 chunk，然后故意停 130s）：把 idle 设 1 分钟 → 期望 ~60s 断开；设 20 分钟 → 期望不断开。这条能证明“块间空闲”而非“总时长”。
- **观测闭环**：验证 trace 的 `duration_ms` ≈ 实际耗时、`status=failed`、`error_type` / `error_message` 正确。
- **回归**：`SPREAD_AI_USE_PYTHONSDK_CLIENTS=false` 的 legacy 路径不受影响（它读 response_header，不读 stream_idle）。

### 7.5 方案 B：希望你方接受的 SDK 侧改动（可直接当 issue 提）

1. **把 `stream_idle_timeout_ms` 语义写进公开文档**：定义（连续 N ms socket 无字节）+ 每 chunk 重置 + 与 connect / response_header 的边界 + **与“整条请求总时长”的区别**。这次沟通成本主要花在这一点上。
2. **默认值 120000 的来源与推荐值说明**：什么场景用 120s 合理、大文件/长流应该怎么设。
3. **`HttpInspector` 增加 chunk 级回调**（或 `on_first_byte` / `on_last_chunk` 时间戳），让接入方能自证“最后一个字节到报错的差值”，而不是只能靠定义反推。
4. **错误信息带上计时器身份**：现在 `HTTP operation timed out after 120000ms` 不说明是哪个计时器。若接入方把 response_header 也设成 120000，错误串与 stream_idle 完全相同，语义上不唯一。建议输出形如 `stream_idle timeout after 120000ms (last byte 120.0s ago, bytes=..., chunks=...)`。
5. **文档化 mid-stream 重试语义**：`retry_on_mid_stream_error=False` 与“已输出内容”的关系，现在接入方只能读源码才知道。

---

## 8. 待你方提供 / 我方无法证实（清单）

| # | 事项 | 现状 | 需要谁 |
| :--- | :--- | :--- | :--- |
| 1 | 线上二进制是否等于 `HEAD=74cfcc5` 的 L72 | 仓库文本无法证明（PyInstaller 冻结） | 你方给 traceback 行号或部署包哈希 |
| 2 | 该次请求的 `llm_request_id` 与 timing | 本轮未授权查库，拿不到；且 trace 无 chunk 级时间戳 | 你方给 request id + 用户授权；精确差值需先补观测 |
| 3 | 中间层 | 仓库内出站无中间层；仓库外系统代理/外部网关不可证实 | 你方/运维确认运行环境 `HTTPS_PROXY`；比对 provider 服务端日志 |
| 4 | 是否把 stream_idle 做成设置项（A/B/C 选型） | 只出方案，未改代码 | 我方项目负责人拍板 |
| 5 | 本文对外发送 | 内部草稿，含我方缺陷自认 | 我方项目负责人确认后才可发出 |

---

## 附录 A：证据索引（file:line）

| 事实 | 位置 |
| :--- | :--- |
| `_build_transport_timeouts()` 与 L72 硬编码 | `agentruntime/src/agent_runtime/llm_client/pythonsdk_bridge/clients.py:65-73` |
| `RequestOptions` 无 `timeouts` | 同上 `:103-108` |
| 五个客户端 `timeouts=` 注入点 | 同上 `L309 / L406 / L510 / L651 / L795` |
| 五个客户端 `RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False)` | 同上 `L107 / L310 / L407 / L511 / L652 / L796` |
| 失败语义流事件 `llm.response.stream.failed`（含 `event_count`） | 同上 `:245-253`（`event_count` L249） |
| response_header 默认 20 分钟 + 环境变量覆盖 | `.../llm_client/settings_repository.py:19`、`:190-210`、`:224-240` |
| 设置项实体与 PG payload | 同 `:35-44`、`:124-168` |
| REST 设置 schema（`gt=0, le=1440`） | `.../llm_client/north_gateway/llm_client_settings_rest_adapter.py:13-28` |
| 前端设置字段与校验 | `agent-frontend/src/features/settings/settingsApi.ts:400-410`、`SettingsPage.tsx:1287-1319` |
| 单测固化 `stream_idle_timeout_ms == 120000` | `agentruntime/tests/test_llm_client_settings.py:218-222`（L222） |
| trace 表结构（无 chunk 时间戳） | `.../llm_http_trace/infrastructure/sqlite_llm_http_trace_repository.py:49-90` |
| trace 只实现三个回调 | `.../pythonsdk_bridge/trace_inspector.py:1-107` |
| 失败落库时刻 `completed_at=utc_now()` | `.../llm_http_trace/service.py:442` |
| 应用层 1h watchdog（不下传 SDK） | `.../llm_client/llm_request_service.py:96`、`:1387-1414` |
| 生图链路独立超时 | `.../image_generation/openai_images_client.py:65-72` |
| legacy httpx 300s/30s | `.../llm_client/llm_protocol_clients.py:40-41` |
| 默认装配 pythonsdk | `.../llm_client/llm_client_factory.py:80` |
| SDK 默认值 120000 的记录 | `.tmp/issue-llm-response-header-timeout.md:28-33`、`:72-79` |
| Electron `/api` SSE 代理（15s 仅建连、无 idle 超时） | `agent-frontend/electron/main.mjs:146-151`、`:318-319`、`:662`、`:748-753` |
| 入站 Caddy / `flush_interval -1` | `.agent/05-ops-and-env/local-and-network-ops.md:22`、`:32` |

## 附录 B：为什么可以断定 120000 只能是 `stream_idle`（而不是 response_header）

推理链（可被你方复核，若你方 `transport.py` 里还有第三个能产出 120000 的来源请指出来，我方立刻修正）：

1. `connect_timeout_ms=15000` 是固定值，不可能打印 120000；
2. `response_header_timeout_ms` 在我方 = `aresolve_llm_response_header_timeout_seconds()`：默认 20 分钟 = 1,200,000ms，只有在环境变量或设置项被显式改成 2 分钟时才会等于 120000；**且该计时器在响应头到达后即停止**——现场“流已经开始输出”，说明响应头早已到达，header 计时器不可能还在计时；
3. 剩下 `stream_idle_timeout_ms=120000`（固定常量）是唯一能产出 120000 的计时器。

**一个容易踩的坑**（也提醒你方别被我们的测试代码误导）：`agentruntime/tests/test_llm_client_settings.py:243` 有一行 `assert (await _build_transport_timeouts()).response_header_timeout_ms == 120000`——那是“把 response_header 设成 2 分钟”的用例产物，**不是**生产默认值。生产默认 response_header 是 20 分钟（`settings_repository.py:19`）。

## 附录 C：本文未做的事（边界声明）

- 未检索任何运行日志、未查 SQLite/PostgreSQL 中的 `llm_http_traces`，因此本文不含任何 request id 与时间戳取值。
- 未启动/重启任何服务，未做网络探测（不排除运行环境层面的系统代理）。
- 未修改任何源码、测试或配置；Q6 仅为方案对比与改动清单。

