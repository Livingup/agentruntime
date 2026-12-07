# 日志诊断完整参考 (Log Diagnostics Reference)

> 本文件是 `SKILL.md` 第七节的落地参考：先定根解析规则、完整存储地图、只读命令库与数据库表结构口径。
> 诊断只读业务数据；登录/登出仅用于授权查询。先确认实际PID、可执行文件、启动时间、端口与release/dev配置。本文描述当前源码能力，运行实例可能仍是旧版本；字段或日志缺失须注明版本/覆盖缺口，不能拿工作区源码替代运行证据。

## 0. 先定根：数据根与桌面日志根（闭环第一步）

定位任何日志/库之前，先确定两个**互相独立**的根——不要假设默认值一定生效：

| 根 | 决定方 | 解析规则 |
| :--- | :--- | :--- |
| **数据根**（`llm_http_traces-*.db`、`agent_runtime.db`、`agent-traces\`、`orchestrator-logs\`、`messages_log\` 等所有业务/留痕库的父目录） | 环境变量 `SPREAD_AI_DATA_ROOT` | 未设置时默认 `~/.spread-ai`；源码 dev 由 `config/.env.dev` 注入 `~/.spread-ai-dev`。后端全部配置路径都是 `${SPREAD_AI_DATA_ROOT:-~/.spread-ai}/<子目录>` 的派生 |
| **桌面日志根**（后端 stdout/stderr/error、`electron-*`、`frontend-performance.jsonl`） | Electron `userData`，**不受数据根影响** | 打包版 = `%APPDATA%\spread-ai-web\logs\`；`electron:dev` = `%APPDATA%\spread-ai-web-dev\logs\`。前端性能日志在该根，后端性能日志可单独指定，见下文。 |

**闭环作业顺序**——先读系统配置拿真实路径，再定位文件；默认值只作最后兜底：

1. **首选：读系统配置接口（命令 ⑫）**：`GET /api/system-settings`（需 Bearer，凭据文件登录）。返回三样关键信息：
   - `config_path` / `env_file_path`：运行时**实际加载**的 YAML 与 env 文件位置（打包版在 `%APPDATA%\spread-ai-web\runtime-config\`，不是安装目录）；
   - `raw_config`：**已解析的真实路径**——各 section 的 `data_dir` / `trace_dir` 等，`${SPREAD_AI_DATA_ROOT:-...}` 占位符已展开为实际路径；
   - `persistence_inventory`：全量持久化位置清单（含云端 PG 条目）。⚠️ 清单里 `terminal` / `chat-bubble` / `auth` 条目是**未解析的占位符字面量**，且 `auth` 条目与实际落盘不符（真实 `runtime_auth.sqlite3` 在 `agent-runtime\` 下，不存在 `auth\` 子目录）——一律以 `raw_config` 已解析路径为准。
2. **次选**：`node scripts/manage-config.mjs skill get --id settings --login-file <auth>`，从返回的 `db_path`（形如 `<数据根>\skill\skill_settings.db`）推导数据根再拼相对路径；**勿用 `skills_dir` 推导**——它可被用户自定义到数据根之外。
3. **兜底（未登录/接口不可用）**：数据根取 `~/.spread-ai`（dev 为 `~/.spread-ai-dev`），桌面日志根取 `%APPDATA%\spread-ai-web\logs\`（`electron:dev` 为 `spread-ai-web-dev`）。
4. 独立源码启动（无 Electron）时没有 backend-stdout/stderr 文件，`backend-error.log` 兜底落在**数据根**的 `logs\` 下。
5. **后端性能日志**：以目标 Runtime 的启动环境为准，不拿当前终端的环境变量当现场。显式 `SPREAD_AI_BACKEND_PERF_LOG` 优先；未显式指定时，test 宿主在 `agent_runtime.data_dir` 的父目录下用 `logs/backend-performance.jsonl`；通常桌面实例在 `SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG` 同目录写 `backend-performance.jsonl`，独立启动则回退到 `${SPREAD_AI_DATA_ROOT:-~/.spread-ai}/logs/backend-performance.jsonl`。只核实相关路径，不倾倒环境或凭据。

## 1. 诊断证据入口地图（区分内存、API与落盘日志）

> 「设计上限」是**代码里的配置值，不代表当前文件已在轮转**；判断实际状态看最后一列（是否存在轮转副本 + 当前文件大小）。
> 路径列为默认约定；数据根与桌面日志根的实际解析和动态发现流程见 §0。

| # | 数据源 | 物理路径 | 内容与排错价值 | 设计上限（配置值，非现状） | 实际是否在轮转怎么看 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `backend-error.log` | `%APPDATA%\spread-ai-web\logs\`（桌面日志根；dev 变体与独立启动的解析见 §0） | 仅 ERROR/CRITICAL：未捕获异常、500 堆栈、全局崩溃。后端报错**首选** | 10MB×5（代码配置） | 看同目录是否存在 `.1`~`.5` 轮转副本 |
| 2 | `backend-stdout.log` | 同上 | 捕获实际stdout；当前run_server关闭uvicorn access_log，不提供逐请求流水，缺access行不代表未启动 | 5MB×5 | 检查副本、大小、mtime与进程版本；文件超限需核验实际写入者，≥50MB限量读 |
| 3 | `backend-stderr.log` | 同上 | root异步日志、Runtime HTTP慢/失败/关键路径诊断、uvicorn/第三方日志；当前完整请求记录不是全流量样本 | 5MB×5 | 检查副本与目标时间窗 |
| 4 | `electron-main.log` / `electron-error.log` | 同上 | 主进程崩溃、窗口生命周期、渲染进程崩溃、本地资源加载失败 | 10MB×5（代码配置） | 看 `.1`~`.5` 副本 |
| 5 | Runtime网络聚合 | `GET /api/health` 的 `network.http` | 先于完整记录采样统计所有已观察HTTP结果；累计/近60秒直方图、错误/慢/取消分开；阶段为response.headers | 有界内存，非文件 | 不轮转；进程重启清零，字段缺失按版本缺口记录 |
| 6 | 认证并发细节 | `GET /api/runtime-diagnostics/concurrency?detail=true`，需Bearer | 命名阻塞池排队与操作、独立AnyIO线程容量、近期lag、event_hub、路由HTTP聚合；`resource_stages` 给出当前资源阶段与终端容量（⑭） | 有界内存，非文件 | 复用一次登录，仅取所需字段；不代表历史窗口 |
| 7 | `llm_http_traces-*.db` | `~/.spread-ai/llm-http-traces/llm_http_traces-*.db`（兼容遗留只读单库 `llm_http_traces.db`） | **排查大模型调用的黄金证据库**（表 `llm_http_traces`）：状态码、耗时、错误、候选/Key/重试索引、完整请求响应报文；证据完整无采样 | 滚动分片自动淘汰：保留 14 天 / 5GB 高水位回落 4GB 低水位（旧单库若存在仅只读） | 看分片数量、总大小与目录 mtime（或 `/logs/overview` 的 `llm_http_trace` 项） |
| 8 | `agent_runtime.db` | `~/.spread-ai/agent-runtime/agent_runtime.db` | 表 `agent_tasks` / `agent_instances`：任务状态机、`failure_message`、实例归属 | 单行极小，作为活跃/孤儿判断权威事实表 | — |
| 9 | `agent-traces\<task_id>\*.md` | `~/.spread-ai/agent-traces\` | 每任务一个 Markdown：工具调用参数与结果全文 | 排障自动淘汰：保留 14 天 / 512MB 高水位回落 384MB（活跃任务目录永久保护） | 每日 `04:00` 自动淘汰，查前先确认未超过保留期 |
| 10 | `agent-execution-loop\<instance_id>.log` | `~/.spread-ai/agent-traces\agent-execution-loop\` | 执行循环逐帧日志：观察**执行收敛、暂停帧（`status`/`loop_decision`）与英文 `is_error` 字段**；⚠️ **loop log 不记录工具失败的错误文案**——它只记执行帧，工具失败事实统一落在 `messages_log` 的 `is_error` 字段，在 loop log 里搜失败关键词会一无所获 | 排障自动淘汰：保留 14 天 / 256MB 高水位回落 192MB（活跃实例日志永久保护） | 每日 `04:00` 自动淘汰 |
| 11 | `messages_log\<task_id>\<conversation_id>.jsonl` | `~/.spread-ai/conversations\messages_log\<task_id>\` | 会话逐消息 JSONL，含工具结果错误标记（`is_error`）；**工具调用失败的主证据源** | 执行期状态：任务终态 24h 后于每日 `04:00` 延迟队列自动清理（含 >24h 孤儿目录清扫与 freelist 超阈值物理压缩） | 超过 24h 宽限窗的已结束任务可能已清理；缺文件时先查 `logs_cleanup_queue.db` |
| 12 | 存储盘点与治理入口 | 产品 `/logs/overview`（REST `GET /api/logs/overview`，需Bearer） | **11 类受控存储**三层治理盘点与 `automation` 每日 `04:00` 调度摘要；`/logs/cleanup` 手动清理**仅限 `Chat Bubbles`** | 策略阈值见 `logs_retention` 配置 | 看页面顶部 `automation` 横幅或命令 ⑦ |
| 13 | `chat_bubbles.db` | `~/.spread-ai/agent-runtime/chat_bubbles.db` | 前端聊天气泡持久化（用户可见历史，唯一支持 `/logs/cleanup` 手动清理与安全物理释放的存储） | **绝不自动删除或设 TTL**，仅用户手动清理 | — |
| 14 | LLM Registry配置 | 运行实例的配置API；同名本地文件不自动等于当前权威存储 | 走 `manage-config.mjs llm-provider / llm-model / llm-policy`，不直接读库；resolved输出可能含Key，只提取非敏感字段 | — | — |
| 15 | `runtime_auth.sqlite3` | `~/.spread-ai/agent-runtime/runtime_auth.sqlite3` | 登录会话存储（Bearer 签发/续期/撤销）；**不要碰**——删除或改动会导致全部登录会话失效 | — | — |
| 16 | `frontend-performance.jsonl` | 桌面日志根（release `spread-ai-web`，dev `spread-ai-web-dev`） | renderer长任务/交互/React/stream/内存及Electron网络阶段；同trace关联后端stderr。monitor含queue/drop与electron.performance_writer.health | 10MB×5；renderer5秒聚合、100条/批、1秒flush；writer复用15秒健康采样 | 查副本与目标session/time；缺失按证据缺口处理，不要求重启或复现 |
| 17 | `backend-performance.jsonl` | 按 §0 第 5 条解析 | Runtime 进程、loop lag、阻塞池、FileIo/SQLite、EventHub、`resource_stages.summary` 和写入器健康 | 默认约 15 秒一期，10 MiB/文件、最多 5 个轮转副本 | 限定后端会话与 UTC 窗口；磁盘故障/队列满可丢记录，无行不是健康证据 |
| 18 | `orchestrator-logs\<task_id>.md` | `~/.spread-ai/orchestrator-logs/`（不规范或超长 ID 为 `~<sha256>.md`；只读接口 `GET /api/task-orchestration/tasks/{task_id}/process-log`） | **专门记录 `task-orchestrator` Agent（任务中枢大脑）的规划过程日志**（亦含启用 `orchestration_*` 工具 / `runtime.task_orchestrator` 模板的编排 Agent；不记 `problem-worker`、`Scout` 与普通子 Agent）：按时间线记录输入消息及宪章、规划、派单、裁决、协作与交付调用和结果（已脱敏并过滤循环启停噪声） | 排障自动淘汰：保留 14 天 / 256MB 高水位回落 192MB（活跃任务日志永久保护） | **审查 `task-orchestrator` 的任务规划、拆解与派单是否合理**；每日 `04:00` 自动淘汰 |
| 19 | `task_orchestration.db` | `~/.spread-ai/agent-runtime/task_orchestration.db` | 任务级问题图、派单账本与证据摘要/事件流（可查只读接口 `/api/task-orchestration/tasks/{task_id}/{digest,events}`） | 执行期状态：任务终态 24h 后于每日 `04:00` 延迟队列按外键安全序自动清理 | 查卡住的编排任务，或在 24h 内配合 18 号日志复盘结构化规划与派单；不要直写 |
| 20 | `logs_cleanup_queue.db` | `~/.spread-ai/agent-runtime/logs_cleanup_queue.db` | `deferred_cleanup_queue`（待清理队列）与 `cleanup_scheduler_state`（每日 `04:00` 上次运行时间/摘要） | completed 行保留 30 天；排障**仅可只读** | 用于核实某任务数据是被定时清理还是从未落盘 |
| 21 | `lacp-registry.log` | `~/.spread-ai/lacp/logs/lacp-registry.log` | LACP 注册中心守护进程运行日志 | 运行期实时 10MB 轮转，保留 1 份 `lacp-registry.old.log` | 若缺失 `.old.log` 且单文件 >10MB 说明运行着旧版未修守护进程 |

**不在排查链路里的通道（取舍理由）**：

- `focus_context.db`：只在压缩相关问题有明确证据需求时按只读方式查询；禁止直接删改。已纳入11类受控存储的执行期状态组，job为 `applied/failed/aborted` 且 task 属于终态 24h 后由 `04:00` 队列自动清理并在 freelist 超阈值时压缩，活跃 job/未终态 task 受保护；
- `_backup_pre_upgrade_*`：升级前静态回滚资产，无诊断价值；
- Conversation history 正文（`conversations.db` 主体）：业务过程状态，任务终态 24h 后随 `04:00` 队列自动清理；排系统错误只需要 `messages_log` 的 `is_error`；
- dev 数据根（`~/.spread-ai-dev`）：源码自测态，排查用户日常问题用 release 根。

## 2. 数据库表结构口径

- `llm_http_traces` 关键列：`llm_request_id, provider_id, model_id, url, status_code, error_type, error_message, duration_ms, candidate_index, api_key_index, attempt_count, is_stream, sse_event_count, started_at, request_body_text, response_body_text`
- `agent_tasks` 关键列：`task_id, root_agent_instance_id, agent_instance_ids, status, created_at, updated_at, started_at, paused_at, finished_at, failed_at, failure_message, scene_id`
- 任务状态枚举：进行中 `created / paused / running / unfinished`；终态 `completed / failed / cancelled`。**不存在 `ended` 状态**；终态集合与 `/logs/cleanup` 的"已结束任务"生命周期过滤口径一致。
- ⚠️ 任务/实例的**活库只有一个：`agent_runtime.db`**；`agent-runtime/` 下出现的任何相近命名文件（如 `agent_runtime.sqlite3`）都不是活库，**勿连接**。
- loop 日志文件名是 `agent-instance-<instance_id>.log` 形式的**实例 ID**，不是 task_id；定位文件必须先经 `agent_tasks.root_agent_instance_id` 换算。
- 时间口径：数据库字段与Electron/性能JSONL的ISO Z时间按UTC，Python文本日志通常为本地时间；按每源实际格式统一后关联，不能把全部日志一律当本地时间。monotonic_ms只适合同进程/session内比较。
- `sse_event_count` 可能为NULL；即使有值，上游服务商SSE与下游通信事件也不是同粒度，不能直接相减判丢包。当前没有统一first_token_ms指标，parse/flush与像素上屏也不是同一阶段。

## 3. 只读命令库

> `python -c` 命令兼容 PowerShell 5.1 与 bash（参数化查询规避引号转义陷阱；SQL 字面量一律走 `?` 占位符，勿在命令里内嵌双引号）。库路径按 §0 定根结果替换 `~/.spread-ai` 前缀。

### ① 后端最新 50 行错误堆栈
```powershell
Get-Content "$env:APPDATA\spread-ai-web\logs\backend-error.log" -Tail 50
```

### ② LLM 最近 5 次失败请求（无响应或状态码 ≥ 400，按最新滚动分片优先并兼容旧单库）
```bash
python -c "import glob, sqlite3, os, json; d = os.path.expanduser('~/.spread-ai/llm-http-traces'); files = sorted(glob.glob(os.path.join(d, 'llm_http_traces-*.db')), reverse=True) + ([os.path.join(d, 'llm_http_traces.db')] if os.path.exists(os.path.join(d, 'llm_http_traces.db')) else []); exit('trace db missing') if not files else None; rows = []; sql = 'SELECT llm_request_id, provider_id, model_id, url, status_code, error_type, error_message, duration_ms, candidate_index, api_key_index, attempt_count, started_at FROM llm_http_traces WHERE status_code IS NULL OR status_code >= 400 ORDER BY started_at DESC LIMIT ?'; [rows.extend(sqlite3.connect('file:' + p + '?mode=ro', uri=True).execute(sql, (5 - len(rows),)).fetchall()) for p in files if len(rows) < 5]; print(json.dumps(rows, ensure_ascii=False, indent=2)) if rows else print('无失败模型请求')"
```

### ③ 桌面主进程最新报错
```powershell
Get-Content "$env:APPDATA\spread-ai-web\logs\electron-error.log" -Tail 30
```

### ④ 最近 5 个失败任务
```bash
python -c "import sqlite3, os, json; p = os.path.expanduser('~/.spread-ai/agent-runtime/agent_runtime.db'); exit('runtime db missing') if not os.path.exists(p) else None; conn = sqlite3.connect('file:' + p + '?mode=ro', uri=True); cur = conn.cursor(); cur.execute('SELECT task_id, status, failure_message, updated_at FROM agent_tasks WHERE status = ? ORDER BY updated_at DESC LIMIT 5', ('failed',)); rows = cur.fetchall(); print(json.dumps(rows, ensure_ascii=False, indent=2)) if rows else print('无失败任务')"
```

### ⑤ 由任务定位执行循环日志
```bash
python -c "import sqlite3, os, json; p = os.path.expanduser('~/.spread-ai/agent-runtime/agent_runtime.db'); exit('runtime db missing') if not os.path.exists(p) else None; conn = sqlite3.connect('file:' + p + '?mode=ro', uri=True); row = conn.execute('SELECT root_agent_instance_id, agent_instance_ids FROM agent_tasks WHERE task_id = ?', ('<task_id>',)).fetchone(); print(json.dumps(row, ensure_ascii=False))"
```
拿到实例 ID 后：
```powershell
Get-ChildItem "$env:USERPROFILE\.spread-ai\agent-traces\agent-execution-loop" -Filter "*<instance_id>*.log" | Select-Object -First 1 -ExpandProperty FullName
Get-Content "<上一步输出的文件>" -Tail 50
```
（loop log 的价值与局限见存储地图 #10：看收敛/暂停帧用命令 ⑩，勿用关键词检索在 loop log 定位工具失败。）

### ⑥ 流式 / 网络侧快速截尾
```powershell
$logs = Join-Path $env:APPDATA 'spread-ai-web\logs' # 以§0确认的实际根为准
Get-Content (Join-Path $logs 'backend-stderr.log') -Tail 100
Get-Content (Join-Path $logs 'frontend-performance.jsonl') -Tail 500 | ForEach-Object {
  try { $_ | ConvertFrom-Json } catch {}
} | Where-Object { $_.category -in @('network','stream','monitor') } | ConvertTo-Json -Depth 12
```
当前源码不再写network-backend/network-electron/llm-stream独立文件；磁盘旧文件即使存在，也须先核对mtime、session和实际运行版本，不能把历史残留当当前现场。尾部仅初筛，目标窗口超出时按大小规范查轮转文件。

### ⑦ 存储大小盘点（文件系统兜底）
```powershell
"$env:USERPROFILE\.spread-ai\llm-http-traces", "$env:USERPROFILE\.spread-ai\agent-runtime", "$env:USERPROFILE\.spread-ai\conversations", "$env:USERPROFILE\.spread-ai\agent-traces", "$env:USERPROFILE\.spread-ai\orchestrator-logs", "$env:USERPROFILE\.spread-ai\lacp\logs", "$env:APPDATA\spread-ai-web\logs" | ForEach-Object { $s = (Get-ChildItem $_ -Recurse -File -ErrorAction SilentlyContinue | Measure-Object Length -Sum).Sum; "{0}  {1:N0} MB" -f $_, ($s/1MB) }
```

### ⑧ 疑似卡住的任务（进行中 + 按 `updated_at` 升序，停滞一目了然）
```bash
python -c "import sqlite3, os, json; p = os.path.expanduser('~/.spread-ai/agent-runtime/agent_runtime.db'); exit('runtime db missing') if not os.path.exists(p) else None; conn = sqlite3.connect('file:' + p + '?mode=ro', uri=True); cur = conn.cursor(); cur.execute('SELECT task_id, status, started_at, updated_at FROM agent_tasks WHERE status IN (?,?,?,?) ORDER BY updated_at ASC LIMIT 10', ('created','paused','running','unfinished')); rows = cur.fetchall(); print(json.dumps(rows, ensure_ascii=False, indent=2)) if rows else print('无进行中任务')"
```

### ⑨ 按 `llm_request_id` 深查请求/响应报文（遍历滚动分片与旧库，截断 2000 字符防爆屏）
```bash
python -c "import glob, sqlite3, os, json; d = os.path.expanduser('~/.spread-ai/llm-http-traces'); files = sorted(glob.glob(os.path.join(d, 'llm_http_traces-*.db')), reverse=True) + ([os.path.join(d, 'llm_http_traces.db')] if os.path.exists(os.path.join(d, 'llm_http_traces.db')) else []); exit('trace db missing') if not files else None; row = next((r for p in files if (r := sqlite3.connect('file:' + p + '?mode=ro', uri=True).execute('SELECT status_code, error_type, duration_ms, request_body_text, response_body_text FROM llm_http_traces WHERE llm_request_id = ?', ('<llm_request_id>',)).fetchone()) is not None), None); print(json.dumps({'status_code': row[0], 'error_type': row[1], 'duration_ms': row[2], 'request_body': str(row[3])[:2000], 'response_body': str(row[4])[:2000]}, ensure_ascii=False, indent=2)) if row else print('未找到该请求')"
```
（按时间窗深查：把 WHERE 改为 `started_at >= ?` 并传入 ISO 起始时间即可。）

### ⑩ loop 日志按关键词过滤（先确认 <50MB，再全文件过滤）
```powershell
Get-Item "<loop日志路径>" | Select-Object Name, Length
Select-String -Path "<loop日志路径>" -Pattern 'is_error|pause' | Select-Object -Last 20
```
用于观察**执行收敛、暂停帧（`status`/`loop_decision`）与英文 `is_error` 字段**；loop log 不记录工具失败文案，勿用它定位失败（见存储地图 #10）。

### ⑪ 健康与并发快照（health免鉴权，detail需Bearer）
```powershell
$base = 'http://127.0.0.1:8000' # 使用实际运行端口，不自行启动或切到dev
$h = Invoke-RestMethod "$base/api/health" -TimeoutSec 5
$h | Select-Object status,event_loop,network,event_hub,runtime_tasks,llm_runtime_event_publish,concurrency | ConvertTo-Json -Depth 12
```
- 顶层status=ok仅表示存活；event_loop.status使用近300秒窗口，last_tick_status/age与历史max_lag_ms分开看。当前快照不能证明历史故障，超时也不能单独证明CPU或线程瓶颈。
- network.http是采样前全结果、response.headers阶段的累计/近60秒直方图；p50/p95是桶上界，不是精确分位。null可能是无样本或超过最大有限桶，须结合桶计数。慢日志条数、SSE存活时间、认证抑制计数不能代替总体HTTP指标。
- concurrency包含命名阻塞池与独立anyio_thread_pool；同时看admission等待、执行时间、容量/active/waiting。event_hub与network同级。缺少新字段视为运行版本缺口，不编造成0。
- 需要路由/操作细节时，在⑫的同一次登录try内按需执行以下只读请求（不要额外反复登录）：
```powershell
$r = Invoke-WebRequest "$base/api/runtime-diagnostics/concurrency?detail=true" -UseBasicParsing -Headers $headers -TimeoutSec 10
$detail = [Text.Encoding]::UTF8.GetString($r.RawContentStream.ToArray()) | ConvertFrom-Json
$detail.resource_stages | ConvertTo-Json -Depth 6 # 资源为问题时只取这个字段；其余诊断按需选择
```
匿名 health 和默认 detail=false 都不含 `resource_stages`。返回缺字段、`available=false`、`terminal_capacity=null` 时记为不可用，不写成 0。连续采样须记录 UTC 窗口、间隔、次数与超时；不要把少量探活样本当作全用户 SLA。

### ⑫ 读取系统配置快照（闭环第一步：直接取已解析路径与持久化清单）
```powershell
$pairs = @{}
Get-Content -LiteralPath "<凭据文件>" | ForEach-Object { if ($_ -match '^\s*([^=]+?)\s*=\s*(.+?)\s*$') { $pairs[$matches[1].Trim()] = $matches[2] } }
$bodyJson = @{ username = $pairs['username']; password = $pairs['password'] } | ConvertTo-Json
$base = 'http://127.0.0.1:8000' # 使用已确认的运行端口
$login = Invoke-RestMethod -Method Post -Uri "$base/api/auth/login" -ContentType 'application/json; charset=utf-8' -Body ([Text.Encoding]::UTF8.GetBytes($bodyJson))
$token = $login.token; if (-not $token) { $token = $login.access_token }
$headers = @{ Authorization = "Bearer $token" }
try {
  $r = Invoke-WebRequest "$base/api/system-settings" -UseBasicParsing -Headers $headers -TimeoutSec 10
  $h = [Text.Encoding]::UTF8.GetString($r.RawContentStream.ToArray()) | ConvertFrom-Json
  "config_path: $($h.config_path)"
  "env_file_path: $($h.env_file_path)"
  $h.raw_config.PSObject.Properties | ForEach-Object {
    $sec = $_.Name
    if ($_.Value -is [System.Management.Automation.PSCustomObject]) {
      $_.Value.PSObject.Properties | Where-Object { $_.Name -match 'dir$|path$' -and $_.Value -is [string] } | ForEach-Object { "{0}.{1} = {2}" -f $sec, $_.Name, $_.Value }
    }
  }
  $h.persistence_inventory | ForEach-Object { "{0}  ->  {1}" -f $_.item_id, $_.storage_location }
} finally {
  try { Invoke-RestMethod -Method Post -Uri "$base/api/auth/logout" -Headers $headers -TimeoutSec 10 | Out-Null } catch {}
}
```
输出仅配置位置、已解析路径和存储清单，不回贴raw_config全文/凭据。响应字节在PowerShell内按UTF-8解码，Bearer不放入外部curl进程参数，也不落敏感临时设置文件。`.ps1`含中文路径时用参数传入或UTF-8 BOM；同一次登录复用查询，finally登出。

### ⑬ 前端性能日志（只读既有现场，再按时间窗扩大范围）
```powershell
$performanceLog = Join-Path $env:APPDATA 'spread-ai-web\logs\frontend-performance.jsonl' # 实际根以§0为准
if (Test-Path -LiteralPath $performanceLog) {
  Get-Content -LiteralPath $performanceLog -Tail 100
  Get-Content -LiteralPath $performanceLog -Tail 500 | ForEach-Object {
    try { $_ | ConvertFrom-Json } catch {}
  } | Where-Object { $_.category -in @('alert', 'error', 'long_task') } | ConvertTo-Json -Depth 8
} else {
  '该时段没有性能日志覆盖：改查backend-stderr、LLM留痕与现有health证据并标明覆盖缺口，不要求重启或复现。'
}
```
仅排查已确认的dev实例时改为spread-ai-web-dev。每行独立JSON，当前文件不足时查.1～.5并限定目标时间窗/session；按scene/agent/trace_id关联同文件network/stream与后端stderr。renderer stats只保留每组最近最多128样本；backend HTTP分位则是全结果直方图桶上界，两者不能直接混合。age_on_flush/xterm callback不代表像素时间。

### ⑭ 后端 Runtime 资源争用：按 UTC 时间窗读既有 JSONL

先将按 §0 核实的日志绝对路径赋给 PowerShell 变量 `$perfPath`。示例读最近 5 分钟的路径等待；排历史故障要改成实际起止时间与阶段。输出按后端 `session_id` 区分，不要求它与前端 session ID 相等。此查询不需要凭据、SQL 或任务正文。

```powershell
if ([string]::IsNullOrWhiteSpace($perfPath) -or -not [IO.Path]::IsPathRooted($perfPath)) { throw '先设置已核实的日志绝对路径 $perfPath' }
$matched = 0
$end = [DateTimeOffset]::UtcNow; $start = $end.AddMinutes(-5)
$stage = 'workspace.path_wait'
foreach ($suffix in @('.5','.4','.3','.2','.1','')) {
  $file = $perfPath + $suffix
  if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { continue }
  $opts = @{ LiteralPath=$file; Encoding='UTF8' }
  if ((Get-Item -LiteralPath $file).Length -ge 50MB) { $opts['Tail']=500; Write-Warning '大文件仅读尾部，窗口可能不完整' }
  Get-Content @opts | Where-Object { $_ -like '*resource_stages.summary*' } | ForEach-Object {
    try { $r = $_ | ConvertFrom-Json -ErrorAction Stop; $at = [DateTimeOffset]$r.timestamp } catch { Write-Warning '跳过不完整记录'; return }
    if ($r.source -ne 'backend' -or $r.name -ne 'resource_stages.summary' -or $at -lt $start -or $at -ge $end) { return }
    $v = $r.stats.stage_latencies.$stage
    if ($r.context.available -ne $true -or $null -eq $v) { Write-Warning '阶段数据不可用，不按零处理'; return }
    $matched++
    $p95 = if ($v.count -gt 0) { $v.p95_ms } else { $null }
    [pscustomobject]@{ utc=$at.UtcDateTime; session=$r.session_id; stage=$stage; active=$r.stats.gauges."$stage.active"; count=$v.count; p95_ms=$p95 }
  }
}
if ($matched -eq 0) { Write-Warning '未找到该窗口和阶段的有效记录，请核对路径、轮转、运行版本与监控覆盖' }
```

同时间窗内排查 `file_io.slow_op`、`sqlite.slow_op`、`sqlite.wal_alert` 及健康状态跳变（`*.health_changed`）：

```powershell
foreach ($suffix in @('.5','.4','.3','.2','.1','')) {
  $file = $perfPath + $suffix
  if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { continue }
  $opts = @{ LiteralPath=$file; Encoding='UTF8' }
  if ((Get-Item -LiteralPath $file).Length -ge 50MB) { $opts['Tail']=1000 }
  Get-Content @opts | ForEach-Object {
    try { $r = $_ | ConvertFrom-Json -ErrorAction Stop; $at = [DateTimeOffset]$r.timestamp } catch { return }
    if ($r.source -ne 'backend' -or $at -lt $start -or $at -ge $end) { return }
    if ($r.severity -notin @('warning','error') -and $r.name -notmatch '\.(slow_op|wal_alert|health_changed)$') { return }
    [pscustomobject]@{
      utc=$at.UtcDateTime; session=$r.session_id; name=$r.name; severity=$r.severity; duration_ms=$r.duration_ms;
      dominant_stage=$r.context.dominant_stage; caller_id=$r.context.caller_id; path_hint=$r.context.path_hint;
      db_id=$r.context.db_id; sql_fingerprint=$r.context.sql_fingerprint; full_scan=$r.context.has_full_table_scan; reasons=$r.context.reasons
    }
  }
}
```

| 先查哪段 | 怎样读 |
| --- | --- |
| 整体 / 池 / 存储 | 同窗口看 `process.resources`、`event_loop.summary`、`blocking_pool.summary`、`file_io.summary`、`sqlite.summary`、`event_hub.summary`，并结合实时的 `file_io.slow_op`、`sqlite.slow_op`、`sqlite.wal_alert` 与 `*.health_changed` 看 `dominant_stage`、`caller_id`、`path_hint`、`sql_fingerprint` 和 `has_full_table_scan`。宿主业务文件 I/O 与受管本地 SQLite 已分别统一收口到 `FileIoService` / `SqliteEngineService`（仅启动前系统原语与未纳管外部文件在其覆盖范围外）。 |
| 工作区 | `workspace.path_wait` 是写者等冲突路径；`workspace.visibility_wait` 只统计显式调用写可见性等待原语。普通行读、切片、文本搜索和终端命令发送均不经过它。`workspace.write_work` 是文件工具/图片写工人实际接手后的工作；REST 保存分为 `workspace.rest_save_prepare`、`workspace.rest_save_work`。等路径不占用文件 worker，调用方取消不表示已接手的写完成。 |
| 终端 | `terminal.selection_wait` 等实例选择锁；`terminal.same_start_wait` 等同 ID 的创建者；`terminal.launch` 平台启动至取得会话；`terminal.ready_wait` 只等首次 READY，不是命令耗时。`context.terminal_capacity`（即时：`resource_stages.terminal_capacity`）中 `reserved` 含启动中；看 `limit`、`per_agent_limit`、`peak_reserved` 和 `rejected_global/rejected_agent` 的增量。满槽立即拒绝，不排队；独立脚本不计入宿主阶段。 |
| PostgreSQL / 模型准入 | 共享配置按操作短连：`postgres.connect` 建连，`postgres.connection_use` 含调用方工作、SQL、提交与关闭，不是连接池等待或逐 SQL 时间。`provider.admission` 是申请至获准/拒绝/取消/截止，不含模型推理；和同期 inflight/waiting/cooldown 一起看。 |

`stats.gauges` 的 `active` 是采样瞬间正在进行的数量，`peak` 是本次订阅期间的峰值；`finished` 是所有退出数，`failed/cancelled/timed_out` 是互斥异常子集。`stats.stage_latencies.<阶段>` 的 count、P50/P95/P99/max 按最近 **60 秒内至多 256 个完成样本/阶段** 计算。即查位置为 `resource_stages.stages.<阶段>.latency_ms`。未结束的不会进分位；count=0 不是耗时为零。不要累加重叠窗口的 count，也不要把不同阶段的 P99 相加。
无记录先核对路径、窗口、版本与 `perf_monitor.writer_health`。比较同会话的 `queue_depth/max_queue_size`、`dropped_records_total`、`write_failures_total` 和 `consecutive_failures`。写入受阻可丢监控记录而业务继续；写入器自己的健康记录也可能无法落盘。列出缺口，不把静默判为健康，不为制造样本要求重启、复现或调限。

## 4. 401 判定细则（勿单因归因）

1. **两类 401 证据口径不同，先分清**：
   - LLM HTTP留痕中的401是服务商/代理侧认证拒绝，不经过Runtime认证日志采样；仍需核对目标链路的记录完整度与配置，不能只凭状态码确认是哪把Key失效；
   - backend-stderr中的Runtime认证401完整诊断按方法+路径每60秒采样，另有suppressed计数；network.http先统计所有结果，采样不减请求/错误/延迟分布。
2. 先看候选/Key/重试索引，再结合相同调用链的成功记录；部分候选失败不等于全部Key失效，未尝试的候选不能默认可用。
3. 结合 `node scripts/manage-config.mjs llm-policy resolved --id <policy_id> --login-file <auth>` 核对候选顺序后，再建议用户换 Key 或调候选，勿一见到 401 就让用户改 Key。⚠️ **该命令输出明文回显 API Key**：管家只提取候选索引、provider/model、状态三要素向用户汇报，**禁止整段回贴输出、禁止在任何日志或对话中打印 key 字段**（与登录凭据同级的敏感红线）。

## 5. 已知缺口（如实告知用户，勿编造查法）

- **renderer 日志覆盖边界**：新版 `frontend-performance.jsonl` 记录 `window.error` / `unhandledrejection` 和性能指标，但不完整持久化普通 `console.log/debug`；旧进程/旧时段无数据，普通浏览器 snapshot/download 也只是最近快照，不是完整历史。历史证据不足时如实报告，不要求用户复现。
- **性能指标语义边界**：renderer p95为有界样本估计，backend HTTP p95为桶上界；慢/错误日志不能推出全量P95。response.headers、response.complete、sse.handshake、sse.lifetime和像素上屏是不同阶段。
- **监控自身可能失去覆盖**：查看queue/drop与electron.performance_writer.health的累计丢弃、失败、最后成功时间；同一writer坏掉时自观测也可能无法写盘，日志静默不是健康证据。
- **自动清理时间窗边界**：执行期状态（`conversations` / `messages_log` / `focus_context` / `task_orchestration` / `communication` / `terminal`）在任务终态 24h 后可能已被 `04:00` 队列自动清理；排障日志（`llm_http_traces-*.db`、`agent-traces`、`agent-execution-loop`、`orchestrator-logs`）按 14 天及容量水位自动淘汰。排查陈旧历史时应先只读核对 `logs_cleanup_queue.db` 或 `/logs/overview` 确认是否已被清理，再报告缺失证据。
- **无自动/手动清理入口的业务资产**：仅剩 `File resources/archive`（`Chat Bubbles` 开放用户手动清理；`Conversation history` 与 `focus_context` 均已纳入自动治理，不再列作缺口）。
