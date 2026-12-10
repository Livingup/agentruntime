# Spread AI — AgentRuntime

**Spread AI** 本机多 Agent 协作运行时后端服务（Python 3.11 + FastAPI + asyncio + SQLite），为长程复杂软件工程任务提供**多协议 LLM 调度、多 Agent 状态编排、上下文渐进压缩、LACP/LASP 跨端协作**以及**零反向依赖的高并发本地文件 I/O、SQLite 与性能监控底座**。

> **生态仓库一览**
> - **AgentRuntime（本仓库）**：本机后端运行时服务，承载 Spread AI 全平台 **28 个业务域中的全部 27 个后端业务域**（530+ 个核心 Python 模块、169 套后端自动化测试）。
> - **Agent-Frontend**：三端同构工作台（Electron / Web / Mobile-Web，承载第 28 个域 `app_shell` 与前端视图）— `https://gitee.com/mindloop/agent-frontend`
> - **Codebase RAG**：Git 感知多模态代码语义知识库 MCP 服务 — `https://gitee.com/mindloop/codebase-rag`
> - **LACP**：跨设备 / 跨应用 Agent 协作注册中心协议服务 — `https://gitee.com/mindloop/lacp`

---

## 一、核心架构特性

1. **全维度可自定义 Agent 底座**：不写死固定角色与硬编码工作流——系统提示词片段、本地工具、Skill 资产、MCP 服务、可派生子 Agent 与模型策略组全部支持动态配置与实时重读，运行时聚焦业务无关的通用执行与隔离能力。
2. **统一消息事实 + 5 种主流对话协议动态投影**：底层以 8 类不可变消息事实落库，每次请求与重试按目标协议实时投影（覆盖 `openai_responses`、`openai_chat_completions`、`anthropic_messages`、`gemini_generate_content`、`zhipu_chat_completions`，外加独立生图协议 `openai_images_generations` 与 5 种官方联网接口），支持跨协议无缝切换、多协作来源信封注入、协议媒体能力矩阵（公网 OSS URL 与内联 Base64 体积预算动态降级）以及权限回收即时生效。
3. **多 Agent 协作、5 态任务编排图与跨端路由**：
   - 有状态子 Agent 租约树（多轮异步纠偏、批量级联释放与原子完成临界区）；
   - `task_orchestration` 5 态自由演进问题依赖图（双事件拓扑判环、乐观锁无锁死返工、证据血缘失效传播与 ≤6KB 有界 `TurnDigest`）；
   - 同时支持 **LACP**（跨应用点对点协作）与内置 **LASP Hub / Client**（WS 自鉴权注册中心 + 两阶段七态有界持久化派单队列 + `RouterAgentRunner` 语义意图路由与连续会话澄清/双保险授权 + 滚动分片只读封存）。
4. **缓存友好的三层渐进上下文压缩（T0 / T1 / T2）**：基于 `focus / resolve` 单焦点线性分段与顶层固定工具全集前缀，保住上游 Prompt Cache 命中率；结合远端 `count_tokens` 精确计数与本地比例校准控制水位，按需执行 T0（派生子 Agent 视角提炼）、T1（焦点闭合归并净 diff 与异步过滤读噪声）、T2（高水位旁路价值剪枝与尾部/租约硬保护），并与 OpenAI Responses 云端流内压缩自动互斥。
5. **主事件循环纯度治理 + 三大零反向依赖高并发底座**：主 `asyncio` 线程严格收口为轻量控制平面，严禁同步文件 I/O、同步 SQLite、慢锁反转与重 CPU 阻塞；底层自研 `file_io`、`sqlite_engine`、`perf_monitor` 三大通用底座并形成严格无环依赖 DAG。

---

## 二、运行期分层与严格单向依赖 DAG

所有运行期模块之间的依赖严格自上而下形成**有向无环图（DAG）**；唯一允许交叉装配依赖的层级是最外层模块 `*Factory` 与全局组合根 `server.create_app`：

```text
Layer 3 [领域编排与上层业务域]
   agent_execution / conversation_message / focus_context / task_orchestration /
   workspace / scene / file_resource / image_generation / lasp_hub / lasp_client ...
        │  (仅经 *Service / Gateway 异步调用；严禁跨模块直连对方 infrastructure)
        ▼
Layer 2 [运行期核心管道、日志、通信与工具调度]
   logging_setup / communication / tool / terminal / llm_client / mcp / auth / cloud_user_config
        │  (普通文件与 SQLite 统一接入 Layer 0；不反向被底座感知)
        ▼
Layer 1 [纯系统视角后端性能监控内核]
   perf_monitor ──(仅 perf_monitor/infrastructure/*_probe.py 单向观测公开 SPI)──┐
        │  (独立"救生艇" JSONL 写盘线程，零 import logging / 业务域，绝不反压业务)  │
        ▼                                                                          ▼
Layer 0 [零反向依赖通用内核底座 —— 相互物理隔离]
   file_io                                  sqlite_engine
   (三轨舱壁本地文件 I/O SDK)                 (冷热分层 + 双读池 + WAL 维护引擎)
   禁 import perf_monitor/logging/上层        禁 import perf_monitor/logging/上层
```

### 后端模块内分层规约（`src/agent_runtime/<模块>/`）

```text
src/agent_runtime/<模块>/
├── <模块>_service.py         领域服务：业务规则、编排、事务与锁边界的唯一承载者
├── <模块>_definition*.py     领域模型与契约（frozen dataclass / value object / 枚举）
├── models/                   领域模型子包（事实模型、投影、归一化等）
├── infrastructure/           基础设施实现（Sqlite*Repository、文件仓储、外部 SDK 适配）
├── north_gateway/            入站适配器（FastAPI Router / REST Adapter，禁止业务分支）
├── south_gateway/            出站适配器（外部服务调用与资源解析，强制超时）
└── <模块>_factory.py         模块组合根（装配依赖、惰性注入配置 accessor）
```

**FastAPI 中间件固定顺序**（`server.py`）：`CORS → 安全响应头 → 网络监控 → Bootstrap 守卫 → 本地认证`；`/lasp/ws`、`/.well-known/lasp` 与 `/lasp/files/{file_id}` 先于前端静态 SPA catch-all 挂载并独立鉴权。

---

## 三、全平台 28 业务域架构全景

Spread AI 全平台共划分 **28 个高内聚业务域**（4 个核心域 + 19 个支撑域 + 5 个平台底座域）。其中 **27 个后端/全栈域落在本仓库 `src/agent_runtime/`**，第 28 个域 `app_shell` 位于配套前端仓 `agent-frontend` 中协同工作。

### 3.1 核心域（4 个）

| 域 ID | 域名称 | 缩写 | 核心职责 | 本仓模块目录 |
| :--- | :--- | :--- | :--- | :--- |
| `agent_execution` | Agent 执行 | `EXEC` | 单实例单执行循环、LLM 轮次推进、工具派发、父子租约树、生命周期工具与压缩触发 | `agent/`、`subagent/`、`agent_lifecycle/` |
| `conversation_message` | 会话消息 | `MSG` | 8 类不可变消息落库、5 种对话协议动态投影与多模态降级、展示气泡持久化、历史候选列表与增量水合 | `conversation_message/`、`chat_bubble/` |
| `focus_context` | 问题焦点与上下文压缩 | `FOCUS` | `focus/resolve` 生命周期、分段结论、T0/T1/T2 后台压缩内脑、精简写回与会话快照 | `focus_context/`、`context_compression/` |
| `task_orchestration` | 任务级问题编排 | `ORCH` | 任务宪章、5 态问题依赖图与双事件判环、派单账本、证据血缘失效传播、有界摘要与叙事过程日志 | `task_orchestration/` |

### 3.2 支撑域（19 个）

| 域 ID | 域名称 | 缩写 | 核心职责 | 本仓模块目录 |
| :--- | :--- | :--- | :--- | :--- |
| `llm` | 模型接入 | `LLM` | 服务商与模型注册、策略组故障转移与 Key 轮换、远端 `count_tokens` 计数与流式 HTTP 留痕 | `llm_client/`、`llm_model_registry/`、`llm_http_trace/` |
| `agent_definition` | Agent 定义与提示词 | `AGDEF` | Agent 静态模板、提示词片段资产、动态运行时变量与内置模板首装 | `agent_definition/`、`prompt_template/` |
| `tool` | 工具协议 | `TOOL` | 本地工具注册、`direct/blocking` 执行分流、多平台 JSON Schema 版本缓存、前端元素调试工具 | `tool/`、`frontend_debug/`、`agent/tool_dispatch/` |
| `workspace` | 工作区 | `WS` | 文件树、Git 状态、项目记忆 `memory.md`、工作区读写/切片/检索工具与同路径 SHA256 CAS 写锁 | `file_tools/` |
| `web_tools` | 网络工具 | `WEB` | 5 种官方内置联网协议（含 DeepSeek 独立搜索接口直连）显式绑定、批量搜索与 URL 正文读取 | `web_tools/` |
| `terminal` | 终端 | `TERM` | 实例级 PTY 会话、Shell Integration 命令终态标记、控制/输出通道隔离与微批持久化 | `terminal/` |
| `mcp` | MCP 协议 | `MCP` | 外部 MCP 服务定义、连接池与退避重连、元数据 30s 刷新缓存与元工具暴露 | `mcp/` |
| `skill` | Skill 资产 | `SKILL` | Skill 目录热发现、`SKILL.md` 解析、分组管理及内置向导/零入聊凭据安全配置治理 Skill 自动安装 | `skill/`、`builtin-skills/` |
| `scene` | 场景与项目 | `SCENE` | 工作区项目清单、场景聚合、前端 presence 心跳/多标签 claim 与空置释放 | `scene/` |
| `file_resource` | 文件资源 | `FILE` | 统一文件上传、内容哈希去重、URL 导入、上传取消补偿与 OSS 对象存储集成 | `file_resource/` |
| `image_generation` | 图片生成 | `IMG` | 图片生成/编辑策略组、OpenAI Images 适配与产物落盘归档 | `image_generation/` |
| `cloud_user_config` | 云端用户配置 | `CFG` | 本机 PostgreSQL 引导凭据、共享配置 `revision` 轮询同步、换库重配置与系统设置只读视图 | `cloud_user_config/`、`system_settings/` |
| `machine_network` | 本机网络暴露面 | `MNET` | 局域网可达性开关、`service_host` 原子更新、局域网地址枚举与重启生效判定 | `machine_network/` |
| `logs_management` | 日志治理 | `LOG` | 11 类落盘存储四层生命周期治理（分片高低水位淘汰、定时延迟删除队列、孤儿清扫与空闲页自动物理压缩） | `logs_management/` |
| `lacp` | 远程 Agent 协作 | `LACP` | LACP 远程实例按需注册、断线重连与本进程恢复、入站消息桥接与远程观察事件 | `lacp/` |
| `lasp_hub` | LASP 注册中心与聚合路由 | `LASPHUB` | 内置 LASP v0.1 WS 自鉴权注册中心、七态有界派单队列、`RouterAgentRunner` 与分片只读封存 | `lasp_hub/` |
| `lasp_client` | LASP 受管客户端 | `LASPCLI` | Spread AI 作为 LASP 受管端接入注册中心、原生人类注入回声抑制、双协议隔离与暴露开关 | `lasp_client/` |
| `auth` | 本机认证 | `AUTH` | 本地账号初始化、Bearer 会话签发与节流续期、401/403 边界与认证失败诊断采样 | `auth/`、`runtime_network_monitor.py` |
| `communication` | 逻辑通信流 | `COMM` | 业务无关单场景单 SSE 通信流、双 deque（MAIN/TERM）有界环形缓冲、fan-out 与游标追平 | `communication/` |

### 3.3 平台与底层底座域（5 个）

| 域 ID | 域名称 | 缩写 | 核心职责 | 归属目录 |
| :--- | :--- | :--- | :--- | :--- |
| `platform_baseline` | 运行时平台基线 | `PLAT` | FastAPI 组合装配、YAML 配置热更新、`RuntimeTaskRegistry`、日志分流、Windows 隐藏子进程与离线压缩维护 | `infrastructure/`、顶层装配/日志/打包模块、`config/` |
| `file_io` | 通用本地文件 I/O 底座 | `FIO` | 三轨舱壁本地文件 SDK：顺序追加双缓冲/Group Commit、点读写 `Singleflight`/路径锁/CoW CAS、扫描 `FairScheduler`/零拷贝 | `file_io/` |
| `sqlite_engine` | 通用本地 SQLite 底座 | `SQLITE` | HOT 独占单写线程与乐观批提交（`SAVEPOINT` 异常隔离）、COLD 共享写池、`FAST/HEAVY` 双读池、`conn.interrupt()` 熔断、WAL 维护与封存只读句柄 | `sqlite_engine/` |
| `perf_monitor` | 后端性能监控内核 | `PERF` | 进程/GC/EventLoop 周期采样、64 分片无锁直方图、独立救生艇 JSONL 写盘与单向只读探针（与前端 Schema v1 对齐） | `perf_monitor/`、`infrastructure/runtime_perf_probes.py` |
| `app_shell` | 三端应用壳 *(前端协同域)* | `SHELL` | Desktop / Web / Mobile-Web 三端同构启动门禁、常驻布局、Electron 桌面代理与 Release SPA 托管 | 位于配套仓 `agent-frontend` |

---

## 四、压测说明与实测基准数据

仓库 `scripts/` 内置了一套**完全离线、基于临时目录隔离运行的可复现微基准与回归检查套件**（不连接真实 LLM Provider、不依赖外部凭据、不触碰正式或开发业务数据目录）。

> **口径声明**：以下基准均在本地 **Windows 11 / Python 3.11.8** 环境下实测采集，用于度量底层存储 SDK、事件流、认证并发与单组件隔离能力，**不直接等同于携带真实公网 LLM 延迟的端到端 Agent 吞吐**。

### 4.1 `file_io` 高并发本地文件 I/O 底座基准

```powershell
python scripts/benchmark_file_io_perf.py --soak-seconds 2.0
```

| 压测项 | 对比基线 | `file_io` 实测结果 | 核心收益 |
| :--- | :--- | :--- | :--- |
| **高频顺序追加（缓冲模式）** | Python `RotatingFileHandler`（20k 条）：`3,153.2 ops/s`，主循环最大阻塞 **`6,332.79 ms`** | `BUFFERED` 双缓冲（50k 条）：**`57,693.3 ops/s`**，`dropped = 0`，主循环最大延迟 **`20.83 ms`** | 吞吐提升 **18.3x**，消除主事件循环秒级卡死 |
| **强持久顺序追加（Group Commit）** | 逐条同步落盘 | `GROUP_SYNC`（5k 条）：**`7,771.1 durable ops/s`**，合并为仅 **51 次 `fsync`**，主循环最大延迟 **`6.08 ms`** | Group Commit 合并比 **98.0x** |
| **热点并发点读（5,000 次）** | 裸 `to_thread` 读盘：`0.988 s` | `Singleflight` + 指纹 LRU：**`0.267 s`**，命中率 **`98.04%`**，去重 **`4,950` 次** | 读取提速 **3.70x** |
| **三轨舱壁隔离（拷贝/扫描风暴）** | 单池混跑易被大拷贝/大目录拖垮 | 并发流读+拷贝+扫描风暴下 1,500 次快读 **`P50 = 5.27 ms`、`P95 = 18.93 ms`**，循环最大延迟 **`9.91 ms`** | 快慢物理隔离，无噪邻饥饿 |
| **过载背压、轮转与停机回收** | — | `try_append` **`115,335.3 ops/s`**，丢弃/落盘守恒校验通过，停机线程完整回落至基线，`perf_monitor` 零丢告警、零写失败 | 有界防 OOM + 零句柄/线程泄漏 |

### 4.2 `sqlite_engine` 冷热分层 SQLite 引擎基准

```powershell
python scripts/benchmark_sqlite_engine_perf.py --soak-seconds 2.0
```

| 压测项 | 对比基线 | `sqlite_engine` 实测结果 | 核心收益 |
| :--- | :--- | :--- | :--- |
| **高并发写入吞吐（2k / 20k 写）** | 单连接 `RLock`（2k 写）：`3,767.5 ops/s`，循环延迟 `5.34 ms` | `HOT` 同步 Group Commit：**`6,229.1 ops/s`（1.65x）**，平均批 `62.5` 条、`busy_errors = 0`、循环延迟 **`0.0 ms`**；`BUFFERED_ASYNC`（20k 写）：**`13,215.0 ops/s`** | 主循环零阻塞 + 零 `SQLITE_BUSY` |
| **混合并发读写（100 读 + 50 批写）** | 单连接 `RLock` 串行：`0.966 s` | `HOT` + `DualReadPool` WAL 读写分离：**`0.247 s`（实测 3.91x；静默对照 4.52x）**，RYOW 屏障校验通过 | 释放 WAL 并发读能力 |
| **多库隔离与 Windows 时钟调优** | Windows `Event.wait(2ms)` 被 OS 对齐至 ~15.6ms；热路径 `Path.resolve()` ~1.35ms | 消除时钟对齐与路径解析热点后，洪泛背景下的干净热库单写 **`P50 = 0.552 ms`**（solo **`0.586 ms`**）；冷库 C1 阻塞时 C2 写入 **`P50 = 7.395 ms`** | 消除跨库队头阻塞与 Windows 15.6ms 毛刺 |
| **双读池舱壁 + 读超时精确熔断** | 慢查询拖死读池与 WAL checkpoint | 重扫描干扰下 1,500 次 `FAST` 读 **`P50 = 8.383 ms`**；`generation` 保护 `conn.interrupt()` 精确熔断耗时 **`122.63 ms`** | 毫秒点查不被慢聚合拖垮 |
| **WAL 维护 + `SAVEPOINT` 批量隔离** | 同批单条坏 SQL 拖垮整批写 | `PASSIVE` checkpoint **`4.294 ms`**（WAL 370 KB → 0，`ckpt_busy = 0`）；同批 20 条冲突精确回滚、80 条合法照常落盘 | 兼顾乐观批吞吐与单条故障隔离 |
| **认证库 100 并发续期写对照** | 短连接：`50.5 ops/s`，`P99 = 1,925.86 ms`；COLD：`180.4 ops/s`，`P99 = 546.03 ms` | **`HOT`：`862.2 ops/s`（17x 于短连接），`P99 = 110.25 ms`（降幅 94%）** *(对应测试 `tests/test_auth_storage_concurrency.py`)* | 验证 `runtime_auth.sqlite3` 选型依据 |

### 4.3 Runtime 事件流、终端持久化与扩展组件基准

```powershell
# 1. EventHub (20k 事件 / 200 并发流 / 4MiB 环) + Terminal SQLite 微批写入 (10k chunks)
python scripts/benchmark_runtime_concurrency.py --events 20000 --streams 200 --terminal-chunks 10000

# 2. 本地文件资源归档 128 并发去重、故障注入与换代测试（实测 182.1 flows/s）
python scripts/benchmark_archive_concurrency.py --clients 1 100 128 --rounds 3 --faults --cutover

# 3. 本地 Agent 轮次与混合组件并发基准（真实 dispatcher + uncached file + committed SQLite 回读）
python scripts/benchmark_agent_turns.py --agents 1 100 128 --rounds 3 --prove-overlap
python -B scripts/benchmark_agent_mixed_turns.py --agents 1 100 128 --rounds 3 --prove-overlap
```

**`benchmark_runtime_concurrency.py` 实测摘要**：
- **EventHub（20,000 事件 / 200 流 / 4MiB 全局上限）**：吞吐 **`20,146.5 events/s`**，单次发布 `P50 = 0.047 ms`、`P95 = 0.068 ms`、`P99 = 0.175 ms`，全局内存环排空合规且重放严格有序。
- **Terminal SQLite 微批写入（10,000 chunks）**：接收速率 **`29,569.4 chunks/s`**，排空后 `pending = 0`、`consecutive_failures = 0`，按上限稳定保留最近 `5,000` 条记录。

### 4.4 底座隔离与故障注入回归门禁

```powershell
# 验证 file_io (20 源文件) 与 sqlite_engine (17 源文件) 零反向依赖业务/监控/日志，且停机完整排空
python scripts/check_storage_sdk_isolation.py

# 验证性能监控故障隔离（写盘故障/探针异常绝不反压主业务）与提示词卸载边界
python scripts/check_perf_monitor_faults.py
python scripts/check_agent_prompt_offload.py
```

---

## 五、本地开发与测试指南

### 5.1 环境准备（Python >= 3.11）

```powershell
# 在本仓库根目录执行可编辑安装（含开发测试依赖）
python -m pip install -e ".[dev]"
```

### 5.2 开发态独立启动（严格沙箱隔离）

本仓库不提供传统直连数据库的 OS CLI，运行与配置管理统一走 Runtime 后端服务与 REST API（或随包内置的 `spread-ai-config-management` Skill 脚本）：

```powershell
# 使用开发沙箱数据根（默认 ~/.spread-ai-dev）与独立端口（推荐 18000），避免污染正式版 ~/.spread-ai
python -m agent_runtime.desktop_server --config-file config/agent_runtime.yaml --env-file config/.env.dev
```

- 正式发行版由前端打包产出的 `Spread AI.exe` 自动拉起 PyInstaller sidecar（入口 `agent_runtime.desktop_server:main`），无需手动启动后端。
- 运行期后端日志级别唯一开关为环境变量 `SPREAD_AI_RUNTIME_LOG_LEVEL`（默认 `INFO`）。

### 5.3 运行单元测试

```powershell
# 全量运行后端单元测试套件（169 套测试文件）
pytest

# 运行单模块测试示例
pytest tests/test_task_orchestration_service_and_tools.py tests/test_auth_storage_concurrency.py
```
