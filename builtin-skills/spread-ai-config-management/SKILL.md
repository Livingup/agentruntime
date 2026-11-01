---
name: spread-ai-config-management
description: Manage Spread AI configuration, author local Skill packages, and perform system error diagnosis. Use for Agent definition lifecycle (references, tools, policies), prompt snippets (CRUD and line-based edits), LLM provider/model/policy configuration, MCP service definitions, local Skill authoring and discovery, and system error troubleshooting (backend error logs, LLM HTTP wire traces, desktop Electron logs).
compatibility: Cross-platform through Node.js 18+, shell commands, and native file manipulation tools.
metadata:
  display-name: Spread AI 系统管理与运维排错
  version: "1.3.0"
  managed-by: spread-ai-runtime
  entrypoint.node: scripts/manage-config.mjs
allowed-tools: terminal_execute_command terminal_read_output file_read file_create file_modify directory_explore text_search
---

# Spread AI 系统管理与运维排错 (Spread AI System Management & Diagnostics)

本 Skill 是 Spread AI **管家 Agent（Housekeeper / System Admin Agent）** 的核心工作手册。赋能管家 Agent 全面治理系统配置资产、扩展 Skill 技能包，并针对运行时出现的各类应用报错进行深入分析与排错。

---

## 一、系统管家三大职责边界划分

管家 Agent 在管理系统时，必须严格区分三类不同性质的资产与操作路径：

```mermaid
flowchart TD
    Housekeeper["管家 Agent (Housekeeper)"] --> CloudConfig["1. 云端通用配置资产<br/>(Agent, Prompt, LLM, MCP)"]
    Housekeeper --> LocalSkills["2. 本地 Skill 技能包<br/>(SKILL.md, 脚本, 示例)"]
    Housekeeper --> Diagnostics["3. 运行诊断与排错分析<br/>(系统错误日志, LLM HTTP 跟踪)"]

    CloudConfig -->|必须走 REST API 鉴权调用| ManageScript["node scripts/manage-config.mjs"]
    ManageScript -->|领域校验 / 敏感加密 / revision递增| PostgreSQL[(云端 PostgreSQL 权威库)]

    LocalSkills -->|查询根目录| SkillSettingsAPI["manage-config.mjs skill get --id settings"]
    LocalSkills -->|直接本地文件读写| SkillDir["skills_dir/skill-name/SKILL.md"]
    SkillDir -->|Runtime 自动扫描热发现| RuntimeSkillScan[Runtime Skill 仓库]

    Diagnostics -->|本地只读分析| LogFiles["backend-error.log / llm_http_trace.sqlite3"]
    LogFiles -->|Agent 终端命令 / Python / sqlite3| RootCauseReport["定位根因并汇报用户"]
```

1. **云端通用配置数据 (PostgreSQL 权威存储)**：
   - **管辖对象**：Agent 静态定义、Prompt 模板、LLM 提供商/模型元数据/执行策略组、MCP 服务定义。
   - **操作途径**：**必须通过 `node scripts/manage-config.mjs` 调用 Runtime REST API**。
   - **架构约束**：严禁直接裸写 PostgreSQL 数据库或本地 YAML。必须通过 Runtime REST 执行领域规则校验、敏感信息加密掩码，并自动触发 PostgreSQL 单调递增版本号（`revision`）以驱动多端缓存热失效与同步。
2. **Skill 文件资产 (文件系统本地管理)**：
   - **管辖对象**：本地安装与自定义扩展的 Skill 技能包。
   - **操作途径**：**纯文件系统操作，不走 HTTP 写入接口**。
   - **工作方式**：管家 Agent 通过命令查询系统配置的 Skill 根目录（`skills_dir`），直接使用文件工具在磁盘上创建或维护 `<skills_dir>/<skill-name>/SKILL.md`，最后调用 `skill list` 验证 Runtime 自动扫描识别。
3. **系统排错与日志诊断 (本地文件与命令行只读分析)**：
   - **管辖对象**：后端错误日志、大模型网络请求追踪库、桌面端 Electron 日志、会话工具报错等。
   - **操作途径**：**直接使用终端命令和只读文件工具走文件系统分析**，无需通过 `manage-config.mjs` 绕弯。
   - **工作方式**：依据本文档第七节《系统排错与日志定位全景手册》，检索本地日志与 SQLite 数据库，提取报错堆栈与关键错误信息，完成根本原因分析（RCA）并向用户汇报。

---

## 二、认证凭据与 `manage-config.mjs` 调用契约

### 1. 入口与支持的资源/动作
- **脚本入口**：`node scripts/manage-config.mjs <resource> <action> [options]`
- **资源类型 (`<resource>`)**：`agent`, `prompt`, `llm-provider`, `llm-model`, `llm-policy`, `mcp`, `skill`, `tool`
- **操作动作 (`<action>`)**：`list`, `get`, `create`, `update`, `patch`, `delete`, `enable`, `disable`, `resolved`, `reorder`, `edit-content` (或 `edit`)

### 2. 身份认证与凭据约定
- **当前工作区凭据文件约定**：`<workspace-root>/账户密码.txt`（如 `G:\project\agent\账户密码.txt`），包含 `username=...` 和 `password=...`。
- **调用方式**：通过 `--login-file <path>` 传递，或预设环境变量 `SPREAD_AI_RUNTIME_LOGIN_FILE`。
- **安全红线**：
  - 严禁通过命令行参数或 Query String 传递明文账号密码；
  - 严禁在任何日志或对话输出中打印凭据文件正文；
  - 脚本执行时会请求 `POST /api/auth/login` 并在内存中持有 Bearer Token，调用完毕后自动调用 `POST /api/auth/logout` 登出。

---

## 三、Agent 静态定义管理与级联编排规范

### 1. 核心数据模型契约
Agent 定义属于纯逻辑元数据定义，其 JSON Payload 必须严格遵循以下约定（参考 `examples/agent-definition.json` 与 `schemas/agent-definition.json`）：

- `agent_id`（必填）：唯一英文标识符（如 `devops`, `frontend-architect`）。
- `name`（必填）：中文或用户友好名称。
- `description`（必填）：详细描述该 Agent 的业务职责与派发时机。
- `group`：分组标签（如 `coding`, `assistant`, `computer-use`, `super`, `default`）。
- `system_prompt`（必填）：**必须是模板引用列表** `[{"template_id": "xxx"}]`。
  > [!WARNING]
  > 严禁在 `system_prompt` 中硬编码大段提示词正文快照！会话运行时会根据 `template_id` 动态装配最新提示词。
- `tool_ids`：允许调用的系统内置工具 ID 列表。
- `mcp_tools`：挂载的 MCP 工具，格式为 `[{"service_id": "codebase-rag", "tool_ids": ["codebase_search"]}]`。
- `skill_ids`：挂载的 Skill ID 列表，如 `["spread-ai-config-management"]`。
- `default_llm_policy_group_id`（必填）：默认绑定的 LLM 执行策略组 ID（如 `gpt-6-astra`）。
- `builtin_background_agent`：普通业务 Agent 设为 `false`。
- `disabled`：启停状态（布尔值）。

### 2. 管家创建 Agent 标准作业流程 (SOP)
管家 Agent 在为用户创建新 Agent 时，必须遵循“依赖前置检查”心智，严禁盲目创建无效引用：

1. **Step 1: 检查提示词模板**：
   执行 `node scripts/manage-config.mjs prompt list --login-file <auth>`，确认所需的 `template_id` 是否已存在；若缺失，先通过 `prompt create` 创建。
2. **Step 2: 检查可用工具**：
   - 查系统工具：`node scripts/manage-config.mjs tool list --login-file <auth>`（或 `tool get --id <name>` 查看参数契约）；
   - 查 MCP 工具：`node scripts/manage-config.mjs mcp list --login-file <auth>`。
3. **Step 3: 检查模型策略组**：
   执行 `node scripts/manage-config.mjs llm-policy list --login-file <auth>`，确认填入的策略组 ID（如 `gpt-6-astra`）存在且已配置候选项。
4. **Step 4: 组装 Payload 并提交创建**：
   将 JSON 写入临时文件，执行：
   ```bash
   node scripts/manage-config.mjs agent create --id <agent_id> --file <payload.json> --login-file <auth>
   ```
5. **Step 5: 验证生效**：
   执行 `node scripts/manage-config.mjs agent get --id <agent_id> --login-file <auth>` 确认已持久化成功。

---

## 四、系统提示词模板 (Prompt Snippet) 管理规范

### 1. 模板机制与生效范围
- 提示词以独立对象保存在云端 PostgreSQL 数据库（命名空间 `prompt_snippet`）。
- **修改影响范围**：修改某个提示词模板正文后，所有引用该模板的 Agent 在**下一次启动新会话实例时立即自动生效**；已在运行中的旧会话实例保持启动时的正文。
- **动态内置变量**：提示词正文中可使用系统运行时动态注入的变量插槽：
  - `{{agent_name}}`, `{{agent_instance_id}}`
  - `{{parent_agent_name}}`, `{{parent_instance_id}}`
  - `{{subagent_name}}`, `{{subagent_role_description}}`, `{{subagent_initial_task}}`
  - `{{available_multimodal_resources_list}}`

### 2. 精细化行级编辑 (edit-content)
对于大段提示词，强烈建议使用行级编辑指令，避免全量覆盖引发并发覆盖冲突：
```bash
node scripts/manage-config.mjs prompt edit-content --id <template_name> --file <edit_payload.json> --login-file <auth>
```
Payload 格式：
```json
{
  "edits": [
    {
      "search_lines": ["旧的一行内容或多行内容"],
      "replace_lines": ["替换后的新内容", "新增的第二行内容"]
    }
  ],
  "expected_text_sha256": "可选的当前正文SHA256哈希，用于乐观并发锁校验"
}
```

### 3. 全量替换正文 (update content)
```bash
node scripts/manage-config.mjs prompt update --id <template_name> --sub-path content --file <body.json> --login-file <auth>
```
Payload 格式：`{ "text": "完整的新提示词文本内容" }`

> [!IMPORTANT]
> **安全防范原则**：修改提示词前，务必先通过 `prompt get --id <template_name>` 将旧正文留存备份；向用户展示 diff 并获得确认后再执行提交。

---

## 五、Skill 本地文件创建与管理指南 (文件系统驱动)

Spread AI 的 Skill 遵循 Agent Skills 开放标准，**完全依托本地文件系统组织，不需要走 HTTP 上传接口**。管家 Agent 直接操作文件系统即可实现 Skill 的新建、修改与扩充。

### 1. 查找系统生效的 Skill 根目录
执行以下命令读取当前系统配置的 Skill 根目录：
```bash
node scripts/manage-config.mjs skill get --id settings --login-file <auth>
```
返回结果示例：
```json
{
  "skills_dir": "G:\\project\\evolution\\skills",
  "db_path": "C:\\Users\\李运\\.spread-ai\\skill\\skill_settings.db"
}
```
其中 `skills_dir` 即为当前生效的 Skill 存储根目录（默认兜底为 `${SPREAD_AI_DATA_ROOT:-~/.spread-ai}/skills`）。

### 2. 创建或修改 Skill 目录与标准文件
管家 Agent 使用自身拥有的文件工具（`file_create`, `file_modify`, 命令行终端等），在 `<skills_dir>/<skill-name>/` 下组织目录结构：

```text
<skills_dir>/<skill-name>/
├── SKILL.md             # 必须：YAML frontmatter + 详细操作指南 Markdown
├── scripts/             # 可选：该技能执行依赖的 Python/Node 脚本
├── references/          # 可选：详细 API 规范或背景参考文档
└── examples/            # 可选：输入输出与调用样例
```

#### `SKILL.md` 格式规范与模板
`SKILL.md` 的 YAML frontmatter 是 Runtime 识别和路由的核心依据，必须严格合规：

```markdown
---
name: my-new-skill
description: 详细说明该 Skill 具备什么能力、用于什么业务场景、何时应该触发调用。这是 Agent 理解与路由的唯一语义凭据。
compatibility: Cross-platform through Node.js 18+ / Python 3.11+
metadata:
  display-name: 技能友好中文显示名
  version: "1.0.0"
allowed-tools: terminal_execute_command terminal_read_output file_read file_modify
---

# 技能标题

## 概述与触发场景
...

## 详细使用指南与命令样例
...
```

### 3. 验证 Runtime 自动发现与识别
写入或修改文件后，Spread AI Runtime 在下次请求或扫描时会自动热识别。执行以下命令验收：
```bash
node scripts/manage-config.mjs skill get --id <skill-name> --login-file <auth>
```
若返回了该 Skill 的 `directory_path`、`description` 和元数据，则说明 Skill 创建并识别成功。

---

## 六、LLM 服务商、模型与执行策略组管理

LLM 接入体系遵循三层架构：
1. **服务商定义 (`llm-provider`)**：配置 API Base URL、请求头模板、协议类型（OpenAI / Claude / Gemini / 智谱等）及 API Key；
2. **模型元数据 (`llm-model`)**：声明模型 ID、上下文窗口大小、最大输出 Token、是否支持视觉多模态、计费单价；
3. **执行策略组 (`llm-policy`)**：聚合一个或多个已绑定的提供商模型候选，配置调用优先级顺序、降级重试链与容错规则。

### 常用操作命令
- **查看所有策略组**：`node scripts/manage-config.mjs llm-policy list --login-file <auth>`
- **查看策略组解析详情 (含候选模型与状态)**：
  ```bash
  node scripts/manage-config.mjs llm-policy resolved --id gpt-6-astra --login-file <auth>
  ```
- **查看所有服务商**：`node scripts/manage-config.mjs llm-provider list --login-file <auth>`
- **查看所有模型**：`node scripts/manage-config.mjs llm-model list --login-file <auth>`

---

## 七、系统异常排查与日志定位全景手册 (Diagnostic Playbook)

当用户反馈“系统报错”、“AI 不回复”、“功能执行失败”等问题时，管家 Agent 必须运用只读终端命令与文件工具，按照本手册精准定位根因。

### 1. 核心日志与跟踪文件存储地图

| 日志 / 追踪数据源 | 物理存储路径 | 记录内容与排错价值 |
| :--- | :--- | :--- |
| **后端专用系统错误日志**<br>`backend-error.log` | `%APPDATA%\spread-ai-web\logs\backend-error.log`<br>*(dev 环境为 `~/.spread-ai-dev/logs/backend-error.log`)* | **系统核心错误日志**（10MB x 5 自动轮转）。集中收集所有 Python 未捕获异常、全局崩溃、500 异常堆栈、CRITICAL 与 ERROR 级别日志。排查系统崩盘与接口报错的首选！ |
| **大模型网络调用 Wire 审计**<br>`llm_http_trace.sqlite3` | `~/.spread-ai/llm-http-traces/llm_http_trace.sqlite3` | **排查大模型调用的黄金证据库**。记录每次发送给 LLM 服务商的完整 HTTP 状态码、耗时、错误响应 JSON。用于排查 401 密钥失效、429 频控超限、500 服务商故障、模型名不存在等。 |
| **桌面端 Electron 错误日志**<br>`electron-error.log` | `%APPDATA%\spread-ai-web\logs\electron-error.log` | 桌面端主进程崩溃、窗口生命周期错误、渲染进程崩溃、本地资源加载失败。 |
| **后端运行标准输出/标准错误**<br>`backend-stderr.log` | `%APPDATA%\spread-ai-web\logs\backend-stderr.log`<br>`backend-stdout.log` | Uvicorn 启动输出、第三方库底层标准错误输出、PyInstaller 运行时 stderr。 |
| **任务与 Agent 实例状态库**<br>`agent_runtime.sqlite3` | `~/.spread-ai/agent-runtime/agent_runtime.sqlite3` | 记录任务表（`tasks`）和实例表（`agent_instances`）的运行状态（`running`, `ended`, `failed` 及 `error_message`）。 |
| **会话历史与工具执行日志**<br>`messages/*.jsonl` | `~/.spread-ai/conversations/messages/*.jsonl` | 会话中每个执行步骤的详细记录，包含 Tool 输入输出及错误事实（`is_error: true`）。 |

### 2. Agent 推荐的常用排查终端命令

管家 Agent 直接使用 `terminal_execute_command` 运行以下免污染的只读探测命令：

#### ① 快速提取后端最新 50 行错误堆栈
```powershell
Get-Content "$env:APPDATA\spread-ai-web\logs\backend-error.log" -Tail 50
```

#### ② 查询大模型最近 5 次失败请求 (状态码 != 200)
```bash
python -c "import sqlite3, os, json; p = os.path.expanduser('~/.spread-ai/llm-http-traces/llm_http_trace.sqlite3'); conn = sqlite3.connect(p); cur = conn.cursor(); cur.execute('SELECT id, provider_id, model_id, request_url, response_status, error_message, latency_ms FROM http_traces WHERE response_status != 200 ORDER BY id DESC LIMIT 5'); rows = cur.fetchall(); print(json.dumps(rows, ensure_ascii=False, indent=2)) if rows else print('无失败模型请求')"
```

#### ③ 查看桌面主进程最新报错
```powershell
Get-Content "$env:APPDATA\spread-ai-web\logs\electron-error.log" -Tail 30
```

#### ④ 查询最近 5 个失败或异常的任务
```bash
python -c "import sqlite3, os, json; p = os.path.expanduser('~/.spread-ai/agent-runtime/agent_runtime.sqlite3'); conn = sqlite3.connect(p); cur = conn.cursor(); cur.execute('SELECT task_id, status, error_message, updated_at FROM tasks WHERE status=\"failed\" ORDER BY updated_at DESC LIMIT 5'); rows = cur.fetchall(); print(json.dumps(rows, ensure_ascii=False, indent=2)) if rows else print('无失败任务')"
```

### 3. 三大典型故障排查 SOP

#### SOP 1: 用户反馈“AI 突然不说话了 / 提示模型调用失败 / 报 401 或 429”
1. **查模型 Trace**：运行命令 ② 查询 `llm_http_trace.sqlite3` 中最近的非 200 请求；
2. **分析状态码与错误内容**：
   - `401 Unauthorized`：说明服务商的 API Key 填写错误、已过期或已被服务商停用；
   - `429 Too Many Requests`：说明服务商并发超频、账号欠费或账户余额不足；
   - `404 Not Found`：说明服务商 Base URL 配置错误，或模型名在服务商端不存在；
   - `500/502/503/504`：说明大模型服务商上游服务暂时宕机或网络代理故障。
3. **查策略组配置**：运行 `node scripts/manage-config.mjs llm-policy resolved --id <policy_id>`，检查该 Agent 使用的策略组候选项顺序，协助用户调整可用候选项或更新 API Key。

#### SOP 2: 用户反馈“点击某功能报 500 / 页面弹红字错误 / 系统功能异常”
1. **查后端错误日志**：运行命令 ① 读取 `backend-error.log` 最后 50~100 行，提取完整的 Python Traceback 堆栈；
2. **分析根因**：定位是模块内部抛出的 `KeyError`/`ValueError`、数据库约束冲突、网络超时还是配置缺失；
3. **排查数据库健康度**：若涉及配置保存失败或数据无法加载，检查本地 Docker PostgreSQL（`docker ps` 检查容器 `agent-runtime-postgres` 是否运行）以及本地 `cloud_user_config_bootstrap.db` 的连接配置。

#### SOP 3: 用户反馈“某个 Agent 执行工具报错 / 卡在某一步”
1. **查会话工具输出**：读取该任务在 `~/.spread-ai/conversations/messages/` 目录下对应的 `.jsonl` 文件，搜索 `is_error`；
2. **定位工具原因**：查看是工具参数校验不通过、操作系统权限不足、文件路径不存在还是外部进程超时；
3. **核查 Agent 定义**：调用 `agent get --id <agent_id>` 检查其 `tool_ids` 或 `mcp_tools` 中声明的工具权限是否匹配。

---

## 八、管家 Agent 实战避坑指南

1. **PowerShell 编码陷阱**：在 Windows PowerShell 5.1 环境下，`node ... > file` 默认会输出 UTF-16 LE。重定向 JSON 时，建议在 Node 内直接写文件，或通过 `cmd /c "node ... > out.json"` 保持 UTF-8。
2. **登录频率限制 (Rate Limit)**：Runtime 对 `/api/auth/login` 设有频控保护（约 10 次/分钟）。管家 Agent 应尽量合并批量查询，避免在极短时间内发起密集的单次命令行调用触发 `429 login_rate_limited`。
3. **路径绝对化**：在 Windows 运行命令时，文件路径（如 `--login-file`、`--file`、日志文件路径）尽量使用绝对路径，避免因终端当前目录变化导致找不到文件。
4. **URL 斜杠细节**：Runtime 部分集合路由（如 `/api/agents`, `/api/skills`）末尾不带斜杠，带 `?summary=true` 时切勿随意追加斜杠；使用 `manage-config.mjs` 内置封装即可自动保证路由精确拼接。
