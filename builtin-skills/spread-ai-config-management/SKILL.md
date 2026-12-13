---
name: spread-ai-config-management
description: Manage Spread AI configuration, author local Skill packages, and diagnose system errors and performance. Use for Agent definitions, prompt snippets, LLM and OpenAI image-generation provider/model/policy/settings, MCP services, Skill discovery, backend Runtime contention (file I/O, terminal, database and provider admission), frontend rendering, Electron logs, execution loops and LLM HTTP traces.
compatibility: Cross-platform through Node.js 18+, shell commands, and native file manipulation tools.
metadata:
  display-name: Spread AI 系统管理与运维排错
  version: "1.9.0"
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

    Diagnostics -->|只读取证| LogFiles["backend-error.log / llm_http_traces-*.db / backend-performance.jsonl / frontend-performance.jsonl"]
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
   - **内置包与引导资源联动同步是例外**：维护 `spread-ai-config-management` 或 `spread-ai-onboarding-guide` 时，须先在 Runtime 仓库 `builtin-skills/` 发布源合并有效差异、修改并跑通 `tests/test_builtin_config_skill_payload.py`，再同步至用户指定的本地安装副本并核对哈希（绝不让安装器自动覆盖已有目录）；改动 `spread-ai-onboarding-guide/resources/skills/` 内置的 15 个核心 Skill 或线上三大编排核心模板（`scout`、`problem-worker-core`、`task-orchestrator-core` 及共用基座片段）时，同样须同步更新对应引导包资源与 `references/orchestration-blueprints.md` 双副本，保持新装出厂蓝图与线上一致。
3. **系统排错与日志诊断（只读）**：
   - **管辖对象**：后端错误与 Runtime 性能日志、模型请求留痕、执行循环与任务 Trace、Electron 网络与前端渲染性能、会话工具报错。当前水位用已有诊断接口，过去的卡顿用对应时段的日志。
   - **操作途径**：**直接使用终端命令和只读文件工具走文件系统分析**，无需通过 `manage-config.mjs` 绕弯。
   - **工作方式**：依据本文档第七节《系统排错与日志定位全景手册》，检索本地日志与 SQLite 数据库，提取报错堆栈与关键错误信息，完成根本原因分析（RCA）并向用户汇报。

---

## 二、认证凭据与 `manage-config.mjs` 调用契约

### 1. 入口与支持的资源/动作
- **脚本入口**：`node scripts/manage-config.mjs <resource> <action> [options]`
- **资源类型 (`<resource>`)**：
  - 会话、体检与隐私模板：`auth` (`login`, `logout`)、`env` (`inspect`)、`secret` (`init`, `verify`, `clean`)
  - 通用与编排：`agent`, `prompt`, `mcp`, `tool`, `skill`, `skill-settings`, `skill-group`, `system-settings`
  - LLM 与生图：`llm-model`, `llm-provider`, `llm-policy`, `llm-metadata`, `image-model`, `image-provider`, `image-policy`, `image-settings`, `image-responses-models`
  - 工具与平台：`web-tools`, `object-storage`, `lacp-settings`, `lacp-status`
- **操作动作 (`<action>`)**：`list`, `get`, `create`, `update`, `patch`, `delete`, `enable`, `disable`, `resolved`, `reorder`, `edit-content` (或 `edit`), `refresh`, `connect`, `test`, `inspect`, `tools`, `login`, `logout`, `init`, `verify`, `clean`
- **本机地址自动发现（无需询问用户端口）**：未显式传入 `--runtime-url` 时，脚本依次读取环境变量 `SPREAD_AI_RUNTIME_URL`（服务端启动自动注入至子终端）、会话/登录文件中的 `runtime_url`，以及桌面端 `backend-state.json`（`SPREAD_AI_BACKEND_RUNTIME_DIR` 或 `%APPDATA%\spread-ai-web\backend-runtime\backend-state.json`），最终兜底 `http://127.0.0.1:8000`。

### 2. 身份认证与一次登录会话复用（防 429 与工作区零污染）
- **单次便捷用法**：单条命令可直接传 `--login-file <path>`（或环境变量 `SPREAD_AI_RUNTIME_LOGIN_FILE`），脚本自动完成当次登录并登出。
- **多步批处理/初始化推荐用法（必须复用 `--session-file`）**：连续执行多条读取/修改/测试命令时，**严禁**循环传 `--login-file` 触发登录 429 限流，且临时文件**必须写在系统临时目录**（`$env:TEMP` / `/tmp`），严禁污染用户工作区：
  ```bash
  # 1. 登录一次并立刻删除含明文密码的临时登录文件
  node scripts/manage-config.mjs auth login --login-file "$env:TEMP/spread-ai-login.properties" --session-file "$env:TEMP/spread-ai-session.json" --delete-login-file
  # 2. 单次调用聚合盘点全部 14 类配置现状
  node scripts/manage-config.mjs env inspect --session-file "$env:TEMP/spread-ai-session.json"
  # 3. 后续读写/测试命令统一传 --session-file "$env:TEMP/spread-ai-session.json"
  # 4. 全部完成后安全登出并删除临时会话文件
  node scripts/manage-config.mjs auth logout --session-file "$env:TEMP/spread-ai-session.json"
  ```
- **Token 解析兼容**：`--session-file`、`--token-file` 与 `--auth-file` 统一兼容纯文本裸 Token 与含 `access_token`/`token` 字段的 JSON 文件，避免误传引发 `401`。
- **隐私零入聊与占位符注入（`secret` + `--secrets-file`）**：向用户收集任何敏感凭据（登录密码、API Key、OSS AK/SK、LACP Key、`.env` 密钥）时，**严禁让用户在聊天消息发送明文，也严禁 `file_read` 用户填写后的凭据文件**：
  ```bash
  # 1. 在系统临时目录创建占位符模板文件（可选 --template login|provider-key|oss|lacp|generic），把文件路径发给用户填好保存
  node scripts/manage-config.mjs secret init --template provider-key
  # 2. JSON Payload 中写 "{{secret:api_key}}" 占位符，提交时用 --secrets-file 注入并自动销毁
  node scripts/manage-config.mjs llm-provider create --id <provider_id> --file <provider.json> --secrets-file "$env:TEMP/spread-ai-onboarding/provider-secret.properties" --delete-secrets-file --delete-file --session-file "$env:TEMP/spread-ai-onboarding/spread-ai-session.json"
  # 3. 检查外部 .env（如 codebase-rag）就绪度但不读取明文：
  node scripts/manage-config.mjs secret verify --file "<repo>/.env" --keys GEMINI_EMBED_KEY_1
  ```
- **安全红线**：
  - 严禁通过命令行参数、Query String 或聊天对话传递明文账号密码、API Key 或 AccessKey；
  - 严禁调用 `file_read` 读取用户填好后的凭据文件或 `.env` 文件，防止明文泄漏进 LLM 上下文与 Trace；
  - 严禁在任何日志、回复或用户工作区中留存明文凭据；
  - 开发环境若存在约定凭据文件（如 `<workspace-root>/账户密码.txt`），仍可通过 `--login-file <path>` 传入 `auth login`。

---

## 三、Agent 静态定义管理与级联编排规范

> [!TIP]
> **先设计再落盘**：新建、重构或评审 Agent 职责边界、提示词分层、记忆权限与动态防漏编排前，先读取并遵循 `spread-ai-agent-design` Skill 完成架构设计；本节仅负责将其通过 REST API 校验并持久化到系统。

### 1. 核心数据模型契约
Agent 定义属于纯逻辑元数据定义，其 JSON Payload 必须严格遵循以下约定（参考 `examples/agent-definition.json` 与 `schemas/agent-definition.json`）：

- `agent_id`（必填）：唯一英文标识符（如 `devops`, `frontend-architect`）。
- `name`（必填）：中文或用户友好名称。
- `description`（必填）：详细描述该 Agent 的业务职责与派发时机。
- `group`：分组标签（如 `coding`, `assistant`, `computer-use`, `super`, `default`）。
- `general_system_prompt`（两层第一层，顶层通用系统提示词 / `instructions`）：支持 `{"template_id": "runtime.general"}` 或 `{"text": "..."}` 二选一；缺省默认 `"runtime.general"`（中枢大脑应设为 `{"template_id": "runtime.task_orchestrator"}`）。
- `system_prompt`（必填，两层第二层）：**必须是模板引用列表** `[{"template_id": "xxx"}]`。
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
- **动态内置变量**：提示词正文中可使用系统运行时动态注入的变量插槽（以 `prompt_variables.py` 为准）：
  - 实例与拓扑：`{{agent_name}}`, `{{agent_instance_id}}`, `{{parent_agent_instance_id}}`
  - 工作空间与环境：`{{current_working_directory}}`, `{{git_repo_roots}}`, `{{os_platform}}`, `{{os_release}}`, `{{os_version}}`, `{{system_architecture}}`, `{{python_version}}`
  - 专属经验与能力清单：`{{skill_root_directory}}`, `{{dedicated_skill_file}}`, `{{dedicated_memory_file}}`, `{{available_tools}}`, `{{available_skills}}`, `{{available_mcp_services}}`, `{{available_subagents}}`
  - 通道排版：`{{frontend_channel}}`, `{{supported_text_formats}}`, `{{preferred_text_format}}`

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

### 1. 查找与修改系统生效的 Skill 根目录
执行以下命令读取或修改当前系统配置的 Skill 根目录（设置命令走 `skill-settings`，分组走 `skill-group`，列表只读仍走 `skill list/get`）：
```bash
node scripts/manage-config.mjs skill-settings get --login-file <auth>
node scripts/manage-config.mjs skill-settings update --file examples/skill-settings.json --login-file <auth>
node scripts/manage-config.mjs skill refresh --login-file <auth>
```
`skill-settings get` 返回结果示例：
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

### 常用操作命令（多步操作统一复用 `--session-file <session>`）
- **一键全量环境体检**：`node scripts/manage-config.mjs env inspect --session-file <session>`
- **查看支持协议与枚举**：`node scripts/manage-config.mjs llm-metadata get --session-file <session>`
- **查看所有策略组 / 服务商 / 模型**：
  `node scripts/manage-config.mjs llm-policy list --session-file <session>`
  `node scripts/manage-config.mjs llm-provider list --session-file <session>`
  `node scripts/manage-config.mjs llm-model list --session-file <session>`
- **查看策略组解析详情 (注意脱敏，禁止回贴明文 API Key)**：
  `node scripts/manage-config.mjs llm-policy resolved --id <policy_id> --session-file <session>`
- **轻量测试 LLM 策略组连通性**：
  `node scripts/manage-config.mjs llm-policy test --id <policy_id> --session-file <session>`
- **轻量测试图片生成 / 网络工具**：
  `node scripts/manage-config.mjs image-settings test --session-file <session>`
  `node scripts/manage-config.mjs web-tools get --session-file <session>`
  `node scripts/manage-config.mjs web-tools update --file examples/web-tools-settings.json --session-file <session>`
  `node scripts/manage-config.mjs web-tools test --session-file <session>`

> **完整配置流与实测排错指引**（LLM 三层新增、生图直连 vs GPT Responses 复用主 LLM 元数据、网络工具 5 种官方协议绑定）：见 [`references/llm-image-web-config.md`](references/llm-image-web-config.md)。
> **MCP 服务、`connect/test/inspect/tools`、阿里云 OSS（及海外地域指引）与 LACP 设置**：见 [`references/mcp-and-oss-config.md`](references/mcp-and-oss-config.md)。

### 图片生成工具配置管理 (`image-*`)

本节只管理 **Spread AI 自身的图片生成工具配置资产**，与 UI 的“图片生成设置”共用后端接口；不讲解或执行任何 LLM API 请求，也不代替 `generate_image` 工具。

| 资源 | 管理的系统配置 | Runtime 配置接口 |
| :--- | :--- | :--- |
| `image-model` | custom OpenAI `gpt-image-*` 生图模型元数据 | `/api/image-generation/llm-registry/models` |
| `image-provider` | 服务商、密钥、模型接入与重试配置 | `/api/image-generation/llm-registry/providers` |
| `image-policy` | 图片生成专用服务商策略与候选顺序 | `/api/image-generation/llm-registry/execution-policies` |
| `image-settings` | 当前生效的图片策略 ID（单例） | `/api/image-generation/settings` |

图片专用配置与通用 LLM 配置完全分离，**禁止直接写数据库**。图片服务商、Base URL、API Key、接入项、策略和生效设置均只读写图片 Registry，不从通用 LLM 服务商或策略合并、回退。唯一跨域复用是 Responses 接入的模型型号选项只读引用通用 LLM Registry 中 `gpt` 开头且非 `gpt-image-*` 的模型元数据。

#### 配置范围与限制

- **只支持 OpenAI 生图模型**。服务商接入的 `api_format` 只允许系统现有配置值 `openai_images_generations` 或 `openai_responses`。
- **不支持 Gemini、Claude、智谱等其他厂商生图模型**；即使通用 `llm-*` 资源能管理其他厂商的文本模型，也不得将它们加入图片生成策略。
- `source=builtin` 的模型是程序内置只读配置，不通过接口修改。后续同协议的新 OpenAI 生图模型直接创建 custom 配置，不需要改程序内置清单。
- `image-model` 只允许 `group=image_generation`、`gpt-image-*`、text+image 输入模态且不支持工具调用的生图模型。Responses 顶层 `gpt*` 模型元数据用既有 `llm-model` 在通用 LLM 设置中维护，**不得**用 `image-model` 创建。
- 新模型若改变了系统现有配置结构或引入不支持的协议，应先升级 Runtime；本 Skill 不通过任意自定义字段绕过系统校验。

#### 标准配置顺序

**模型元数据 → 服务商及接入项 → 服务商策略 → 当前生效设置**。示例文件都只是提交给我们系统配置接口的 payload，不是上游 LLM 请求样例。配置 Responses 接入前，先用 `llm-model get --id <gpt_model_id>` 确认通用 GPT 元数据存在；这一步不复制通用服务商、密钥或策略。

1. **创建或更新模型元数据**：
   ```bash
   node scripts/manage-config.mjs image-model create --id gpt-image-2.6-flare --file examples/image-model.json --login-file <auth>
   ```
   `examples/image-model.json` 只包含分组、上下文窗口、输出 Token、输入模态和能力标记等系统元数据。按实际模型能力调整后复用，不需要为每个模型新增示例文件。
2. **创建或更新服务商配置**：
   ```bash
   node scripts/manage-config.mjs image-provider create --id openai-images --file examples/image-provider.json --login-file <auth>
   ```
   Provider 的整体保存会覆盖该图片专用服务商的旧定义。更新前必须先 `image-provider get --id <provider_id>`，保留仍需存在的接入项、密钥和自定义参数。示例中的 `${OPENAI_IMAGE_API_KEY}` 是运行时环境变量引用，不是真实密钥。
3. **创建策略并验证解析**：
   ```bash
   node scripts/manage-config.mjs image-policy create --id openai-image-main --file examples/image-policy.json --login-file <auth>
   node scripts/manage-config.mjs image-policy resolved --id openai-image-main --login-file <auth>
   ```
   候选引用的是系统内的 `provider_id + model_binding_id`。候选重排使用 `image-policy reorder --id <policy_id> --sub-path candidates --file <ids.json>`。
4. **设置当前生效策略并复核**：
   ```bash
   node scripts/manage-config.mjs image-settings update --file examples/image-settings.json --login-file <auth>
   node scripts/manage-config.mjs image-settings get --login-file <auth>
   ```
   `image-settings` 是单例配置，`get` / `update` 均不得传 `--id` 或 `--sub-path`。

#### 服务商接入字段注意事项

- Images 接入的 `model_id` 必须引用图片专用 `gpt-image-*` 元数据；Responses 接入的 `model_id` 必须引用通用 LLM Registry 中 `gpt*` 顶层模型元数据。两种接入都保存在图片专用服务商中，`model_alias` 是该图片服务商实际使用的模型名。
- 当 `api_format=openai_responses` 时，`model_alias` 与 `custom_request_params.image_generation_tool.model` 是两个独立的系统配置字段；后者缺省为 `gpt-image-2.6-flare`，保存服务商时应保留其他已有自定义参数。
- 后续 OpenAI 新模型只需按真实模型名调整 custom 模型与服务商接入配置，再加入策略。用户通过 UI 手工配置与管家通过本 Skill 配置，最终写入的是同一套系统配置。

#### 安全与删除规则

- `image-policy resolved` 可能包含明文 API Key：只向用户汇报候选索引、provider/model、api_format 和状态，禁止回贴完整输出或任何 key 字段。
- 删除顺序与依赖相反：先解除生效设置和策略引用，再删除策略、服务商、接入项和模型。Runtime 拒绝删除仍被引用的配置时不得绕过。
- 本 Skill 只负责配置管理，不新增 `/api/tools/{name}/exec` 或任何工具执行旁路。

---

## 七、系统异常排查与日志定位手册 (Diagnostic Playbook)

当用户反馈“系统报错”、“AI 不回复”、“功能执行失败”等问题时，管家 Agent 按**症状 → 证据源 → 读取命令 → 判定要点**的路径只读排查。

> **收录原则**：只收录「症状可达」的证据源——用户遇到某类报错时确实能读出直接证据的通道；纯开发期调试物、业务正文深挖与误碰即有害的对象一律不进排查链路（见下文《不要碰清单》）。
> **先定根、证据入口地图、只读命令①~⑭、数据库口径、401与性能指标解释，见 [`references/log-diagnostics.md`](references/log-diagnostics.md)**。

> **先核对运行版本**：确认实际PID、可执行文件、启动时间、release/dev数据根和日志时间窗。本文描述当前源码能力，不代表已运行的安装版本已包含；诊断字段缺失须记录为版本/覆盖缺口，不能用工作区源码替代运行证据。不得为排障要求用户重启或重新复现。

### 1. 症状速查表：症状 → 证据源 → 判定要点

| 症状 | 证据源（按优先级） | 判定要点 |
| :--- | :--- | :--- |
| AI 不回复 / 模型调用失败（401/429/404/5xx） | ① `llm_http_traces-*.db`（滚动分片，兼容遗留 `llm_http_traces.db`，或 `/api/llm-http-traces/{id}`） ② `backend-stderr.log` ③ `llm-policy resolved` | **401 ≠ Key全失效**：先看候选/Key/重试索引；LLM留痕不经过Runtime认证日志采样；滚动分片受 14 天 / 5GB→4GB 自动淘汰，仍须确认目标时段分片存在 |
| 任务卡住或失败 | ① `agent_tasks.failure_message`（命令 ④）② 进行中任务停滞扫描（命令 ⑧） | 卡住 = `running/paused/unfinished` 且 `updated_at` 长时间停滞（命令 ⑧ 按 `updated_at` 升序直接暴露陈旧任务）；终态只有 `completed/failed/cancelled`（**没有 `ended` 状态**） |
| 工具调用报错 | ① `messages_log\<task_id>\*.jsonl` 的 `is_error` ② `agent-traces\<task_id>\*.md` ③ `agent-execution-loop\<instance_id>.log`（收敛/暂停帧，命令 ⑩）④ `orchestrator-logs\<task_id>.md`（`task-orchestrator` 规划过程） | **主证据是 jsonl 的 `is_error`**；loop log **不记录工具失败的错误文案**。若任务终态已超过 **24 小时** 缓冲窗，执行期状态（`messages_log` / `focus_context` / `task_orchestration`）可能已被 `04:00` 延迟队列清理；排障文件受 **14 天** 与双水位自动淘汰 |
| 评估 `task-orchestrator` 任务规划 / 拆解与派单合理性 | ① `~/.spread-ai/orchestrator-logs/<task_id>.md`（不规范或超长 ID 为 `~<sha256>.md`，亦可只读调 `GET /api/task-orchestration/tasks/{task_id}/process-log`）② 24h 内可辅查 `task_orchestration.db`（或 `/api/task-orchestration/tasks/{task_id}/{digest,events}`） | **专门记录 `task-orchestrator` Agent（任务中枢大脑，或启用 `orchestration_*` 工具 / `runtime.task_orchestrator` 模板的编排 Agent）的规划过程日志**（不记录 `problem-worker`、`Scout` 与普通子 Agent）：按时间线记录收到的用户/子 Agent/远程消息，以及宪章、规划、派单、裁决、协作、交付等核心决策调用与结果（自动脱敏并过滤循环启停噪声），用于审查任务规划、拆解与派单是否合理 |
| 前端卡顿 / UI掉帧 / 高频SSE渲染慢 | ① `frontend-performance.jsonl`（⑬）② health与认证并发诊断（⑪） | 同时间窗/会话/scene/agent对齐long_task、React、span、stream、memory；renderer、网络与后端事件循环是不同层，不能互相代替（SOP7） |
| 流式卡顿 / SSE断裂 | ① 性能日志的Electron network与renderer stream ② `llm_http_traces-*.db`（命令 ②/⑨）③ 后端stderr/EventHub快照 | 区分握手、连接存活与parse/flush/replay；上游SSE事件数可能为空，且上游/下游并非同粒度，不能直接拿计数差推断丢包（SOP4） |
| Runtime 变慢 / 文件并发 / 终端启动慢 | 历史：`backend-performance.jsonl`（⑭）；当前：health 与认证并发详情（⑪） | 对齐时间窗，区分资源等待、池内排队、实际工作和满额拒绝；不要用前端掉帧或当前存活反推过去的瓶颈（SOP8） |
| 网络 / HTTP异常 | ① `backend-stderr.log` 的Runtime HTTP诊断② 性能JSONL的network③ health的HTTP分布 | 依据status/真实error判失败，不把error_slow当失败；401完整日志每方法+路径60秒采样，完整记录少不代表错误少；全结果指标先于采样 |
| 数据库膨胀 / 磁盘占用 | ① 产品 `/logs/overview` 页面（11 类三层治理 + `automation` 状态）② 文件大小探测（命令 ⑦） | 执行期状态由 `04:00` 延迟队列自动清理并按 freelist 阈值压缩，排障日志按天数+双水位自动淘汰；`/logs/cleanup` 手动清理**仅限 `Chat Bubbles`**（管家不得代删） |
| 启动失败 / 白屏 | ① `electron-error.log`② backend-stderr/error③ health与进程/端口 | 当前关闭uvicorn access_log；没有access行不是启动失败，横幅也不能单独证明路由与依赖正常 |
| 后端500 / 页面弹红字 | ① `backend-error.log`② 同trace的stderr③ 任务/工具证据链 | Traceback末帧先定位抛错点，再核对调用链与依赖，不直接宣称唯一根因 |

> **release 与 dev 数据根区分**：用户日常正式版数据根是 `~/.spread-ai`；源码 dev 自测是 `~/.spread-ai-dev`（后端 `127.0.0.1:18000`）。排查用户日常问题一律用 release 根，勿查错库。

### 2. 安全读取规范（硬约束）

1. **一律只读**：禁止删除 / 清空 / 移动 / 压缩任何日志文件与数据库；禁止对任何 DB 执行 `VACUUM` / `DELETE` / `UPDATE`。执行期状态与排障日志由后台三层治理自动清理；`/logs/cleanup` 手动清理**仅限用户可见历史 `Chat Bubbles`**，且只能由用户在页面主动触发。
2. **先量大小，再选读法**（`Get-Item <路径> | Select-Object Name, Length`）：<50MB 的文件允许**按关键词/时间做全文件过滤**（`Select-String` 等）作为排查主手段；≥50MB 只允许 `-Tail` / `-TotalCount` 限量读。**Tail 只用于快速看一眼尾部，不作为排查主手段**——失败可能发生在文件任意位置，Tail 只覆盖尾部。旧版 `backend-stdout.log` 不含轮转，遗留文件可能极大——先量再读。
3. **SQLite 一律只读 URI 打开**：`sqlite3.connect('file:' + p + '?mode=ro', uri=True)`，且连接前必须 `os.path.exists(p)` 检查——`sqlite3.connect` 对不存在的文件会**静默新建空库**，既污染磁盘又误导排查。
4. 复杂查询建议先写入 `%TEMP%` 下的临时 `.py` 文件再执行，规避 PowerShell 对 `python -c` 的引号转义陷阱。
5. **先识别每个源的时区**：数据库时间与Electron/性能JSONL的ISO `Z` 时间按UTC解释；Python文本日志通常按本地时间。先统一到同一时区再关联，不能把所有日志都当本地时间。`monotonic_ms` 仅在同一进程/会话内比较，不与墙上时钟或另一个进程直接相减。
6. **先读系统配置，再定位文件**：数据根（`SPREAD_AI_DATA_ROOT`，默认 `~/.spread-ai`）与桌面日志根（Electron userData，`%APPDATA%\spread-ai-web\logs\`）是**两套独立配置**，勿混。闭环第一步是执行命令 ⑫ 读 `GET /api/system-settings`，直接取**已解析的真实路径**（`raw_config` 各 `data_dir` / `trace_dir`）与持久化清单，不靠猜默认值——完整解析规则与发现流程见 [`references/log-diagnostics.md`](references/log-diagnostics.md) §0。

### 3. 不要碰清单（排错期间禁止操作）

| 对象 | 原因 |
| :--- | :--- |
| `focus_context.db`（`~/.spread-ai/conversations/`） | 禁止直接删改；已纳入受控11类执行期状态组，由 `04:00` 延迟队列按 job 为 `applied/failed/aborted` 且 task 属于终态双门禁自动清理并触发超阈值物理压缩，活跃压缩任务与未终态 task 受保护 |
| `logs_cleanup_queue.db`（`~/.spread-ai/agent-runtime/`） | 延迟删除队列与每日 `04:00` 调度状态库；排障可只读查调度状态，禁止直接删改或清表 |
| `_backup_pre_upgrade_*`（数据根） | 升级前回滚资产；删与不删是**用户决策**，不是排错动作 |
| 所有 `*.db-wal` / `*.db-shm` 伴生文件 | SQLite WAL 机制内部文件，删除 = 损坏数据库 |
| 运行中的日志文件本体 | 进程句柄持有；删除/清空既可能失败又毁灭证据；容量由轮转机制自管 |
| `conversations.db` 深挖 | 会话正文属业务内容；排系统错误用 `messages_log` 的 `is_error` 即可，确需读时同样 `mode=ro` |
| `runtime_auth.sqlite3`（`~/.spread-ai/agent-runtime/`） | 登录会话库（Bearer 签发/续期/撤销）；删除或改动 = 全部登录会话失效 |

### 4. 典型故障排查 SOP

> 命令编号 ①~⑭ 对应 [`references/log-diagnostics.md`](references/log-diagnostics.md) 的命令库；执行前先过一遍第 2 条《安全读取规范》。

#### SOP 1: “AI 突然不说话了 / 提示模型调用失败 / 报 401 或 429”
1. **查模型 Trace**：运行命令 ② 查滚动分片 `llm_http_traces-*.db`（兼容旧环境 `llm_http_traces.db`）最近失败请求，关注 `status_code`、`error_type`、`candidate_index`、`api_key_index`、`attempt_count`；
2. **正确判定（勿单因归因）**：
   - `401 Unauthorized`：**不必然是Key全部失效**。结合候选/Key索引和同链成功记录判断哪些候选可用；观察到全部尝试失败才进一步核对配置与服务商。LLM留痕不经Runtime认证日志采样；后端stderr的Runtime自身401完整诊断才受采样限制。
   - `429 Too Many Requests`：服务商频控、并发超限或账户欠费；
   - `404 Not Found`：Base URL 配置错误或模型名在服务商端不存在；
   - `500/502/503/504`：服务商上游故障或网络代理问题。
3. **查策略组**：`node scripts/manage-config.mjs llm-policy resolved --id <policy_id> --login-file <auth>` 核对候选顺序，协助用户调整候选或更新 Key。⚠️ **该命令输出明文回显 API Key**：只提取候选索引、provider/model、状态三要素向用户汇报，**禁止整段回贴输出、禁止打印任何 key 字段**；
4. **看报文**：完整请求/响应在 `llm_http_traces-*.db` 的 `request_body_text` / `response_body_text`（命令 ⑨），或引导用户打开产品 `/logs/llm-http` 页面按 `llm_request_id` 检索。

#### SOP 2: “点击某功能报 500 / 页面弹红字错误”
1. 运行命令①读取backend-error目标时段的Traceback；末帧用于定位抛错点，再结合调用链、请求trace与依赖证据确认根因，不以末帧直接替代归因；
2. 定位是 `KeyError`/`ValueError`、数据库约束冲突、网络超时还是配置缺失；
3. 若涉及配置保存失败/数据无法加载：先从实际运行配置和引导状态确认数据库部署位置，再核对对应连接/服务；不得默认所有release都使用本机Docker或127.0.0.1:5432，也不得输出连接密码。

#### SOP 3: “某个 Agent 执行工具报错 / 卡在某一步”
1. 运行命令 ④ 拿到 `task_id`、`status` 与 `failure_message`；疑似卡住用命令 ⑧（进行中任务按 `updated_at` 升序，停滞一目了然）；
2. **主证据——`messages_log` 的 `is_error`**：对 `~/.spread-ai/conversations\messages_log\<task_id>\*.jsonl` 做全文件过滤（jsonl 单文件通常 <50MB，按第 2 条《安全读取规范》允许全文件过滤；工具失败事实统一记录在此）：
   ```powershell
   Select-String -Path "$env:USERPROFILE\.spread-ai\conversations\messages_log\<task_id>\*.jsonl" -Pattern '"is_error":\s*true'
   ```
   > 该目录**可能不存在**（任务无会话记录、或任务终态已超过 **24 小时**宽限窗并经过 `04:00` 自动延迟清理）：此时退到下面的 Markdown trace、loop log 或 `task-orchestrator` 规划过程日志 `orchestrator-logs\<task_id>.md`（上述排障日志均受 **14 天** 与双水位自动淘汰；必要时只读 `logs_cleanup_queue.db` 确认是否已清理，区分“已清理”与“未落盘”）。
3. 辅助：打开 `~/.spread-ai/agent-traces\<task_id>\` 下的 Markdown trace（编排任务兼查 `~/.spread-ai/orchestrator-logs\<task_id>.md`），查看该步骤完整工具参数与结果；
4. loop log（经命令 ⑤ 定位 `agent-execution-loop\<instance_id>.log`，用命令 ⑩ 过滤）用于观察**执行收敛、暂停帧（`status`/`loop_decision`）与英文 `is_error` 字段**；⚠️ **勿用关键词检索在 loop log 里定位工具失败**——它不记录工具失败的错误文案，失败事实只在 `messages_log` 的 `is_error`；
5. 调用 `agent get --id <agent_id>` 核对 `tool_ids` / `mcp_tools` 声明的工具权限是否匹配。

#### SOP 4: “流式卡顿 / 回复断流 / SSE 断裂”
1. 命令⑥/⑬读取当前性能JSONL：Electron network看连接握手/关闭/错误，renderer stream看parse、flush、gap replay与待处理深度；按session/scene/agent及同时间窗对齐。
2. 再查LLM HTTP留痕的 `is_stream/duration_ms/sse_event_count`，先确认目标请求字段是否有值；计数表示服务商侧事件，不等于通信流下游事件数，不能直接相减判断丢事件。
3. 联合后端stderr与 `event_hub` 的队列深度、overflow、publish_to_yield判断哪一段存在证据；只看到单侧静默时明确缺口，不能断言上游故障或把SSE存活时间当响应耗时。当前没有可依赖的llm-stream磁盘写入通道，也没有已实现的统一first_token_ms指标。

#### SOP 5: “启动失败 / 白屏”
1. 命令 ③ 读 `electron-error.log -Tail 30`；
2. 读backend-stderr/stdout的启动记录，结合实际PID、端口与health判断启动阶段；当前access_log关闭，不能要求出现access行或仅凭横幅排除后端问题；
3. 命令 ① 读 `backend-error.log -Tail 50`；
4. 探活：本机 release Runtime 监听 `127.0.0.1:8000`，`GET http://127.0.0.1:8000/api/health`（命令 ⑪，免鉴权，兼看并发诊断快照）。

> [!IMPORTANT]
> **覆盖边界**：支持性能监控的运行版本会记录window.error/unhandledrejection及长任务、React、网络和内存，但不完整持久化普通console。缺文件时只读核对进程版本、路径与时间窗并报告缺口，不要求重启/复现；当前DevTools输出也不能补成历史现场。

#### SOP 6: “磁盘占用暴涨 / 数据库膨胀”
1. 引导用户打开产品 `/logs/overview` 页面：共展示 **11 类受控存储**（按三层分组）及顶部 `automation` 自动治理摘要（开关、每日 `04:00` 调度时刻、终态宽限窗、待清理延迟队列项数、上次运行状态与下次计划时间）；
2. 或运行命令 ⑦ 做只读文件大小盘点；若怀疑后台自动清理未生效，可只读查 `logs_cleanup_queue.db` 的 `cleanup_scheduler_state` / `deferred_cleanup_queue`，核对近期运行摘要与待清任务；
3. `/logs/cleanup` 手动清理页**仅限 `Chat Bubbles`**（用户可见聊天历史绝不自动删），且**只能由用户**主动预览/执行（支持安全物理释放），管家不得代删；
4. 其余执行期状态（`conversations`、`focus_context`、`task_orchestration`、`communication_messages`、`terminal_history`、`context_compression_archive`）在任务终态 24h 后由每日 `04:00` 队列自动清理并在 freelist 超过阈值（≥50MB 且 ≥30%）时自动安全压缩；排障日志（`llm_http_trace`、`agent_trace_markdown`、`agent_execution_loop_log`、`orchestrator_logs`）按 14 天与双水位自动淘汰；唯一仍属业务资产且无自动清理入口的是 `File resources/archive`（不再将 `Conversation history` 或 `focus_context` 列为缺口）。

#### SOP 7: “前端卡顿 / 多 Agent 高频 SSE 背压 / Timeline 或终端卡顿”
1. **直接分析既有日志**：release 默认 `%APPDATA%\spread-ai-web\logs\frontend-performance.jsonl`，`electron:dev` 为 `%APPDATA%\spread-ai-web-dev\logs\frontend-performance.jsonl`；当前文件覆盖不到目标时段时继续查 `.1`～`.5` 轮转。不得要求用户重启或复现；用户时间不明确时，先从既有 alert、严重 long_task、gap replay 和内存尖峰中找候选窗口，再按 `session_id` 区分启动会话。
2. **日志缺失按证据缺口处理**：改查backend-stderr、LLM留痕与已有诊断快照，并注明它们是否覆盖目标时段；首次部署验收与真实故障事后分析分开，不能用当前探活倒推历史现场。
3. 用命令 ⑬ 读取既有尾部和 alert/error/long_task，随后按投诉或告警对应的实际卡顿时间窗扩大过滤，不要只看全局平均 CPU。
4. **按同一时间窗 + `session_id` + `scene_id` + `agent_instance_id` 对齐证据**：
   - `long_task` / `interaction` / `render`：renderer 主线程、慢交互和 React commit；
   - `stream` / `span`：SSE parse/flush/gap replay、Execution reducer、canonical、Conversation/Timeline store 等同步耗时；
   - `network`：以trace_id关联同文件的renderer/Electron记录和backend-stderr；分开看response.headers、response.complete、sse.handshake、sse.lifetime，不能混算耗时或把成功error_slow当失败；
   - `memory` / `gauge`：JS/Electron 内存与 Scene 消息、raw event、Timeline、terminal 规模；
   - `monitor` 的dropped/queue及 `electron.performance_writer.health`：看待发/飞行、累计丢弃、写入失败/连续失败、最近成功时间；同通道写入故障可能连自观测也无法落盘，静默不是健康证据。
5. **区分总体、样本与阶段**：renderer的stats.p50/p95来自每组最近最多128个样本；后端network.http才统计采样前全部HTTP结果，区分累计与近60秒，分位为直方图桶上界而非精确值。只有慢/错误的stderr或Electron记录不能推算总体P95。headers不等于下载完成，SSE lifetime不等于请求慢；age_on_flush/xterm callback不等于像素时间，本地alert不等于外部报警。
6. 只有证据指向明确热路径后才讨论优化；网络慢、后端 event-loop blocked、renderer long task 是三个不同事实，禁止相互替代。
7. 普通浏览器没有 Electron 文件通道时，可用 `window.spreadPerformance.snapshot()` 或 `download()` 取最近快照，但快照不是完整历史。
8. **health不是单一性能判决**：顶层ok仅存活；看event_loop近300秒状态、last_tick_status与历史max的区别，并读命名池排队/执行、独立anyio_thread_pool及event_hub。字段缺失按运行版本缺口处理；当前快照不能证明历史时段的根因。

#### SOP 8: “后端文件读写、终端启动或多个 Agent 一起变慢”
先确认进程和故障 UTC 窗口，按命令⑭读该次后端会话的周期摘要，先看 loop lag、命名池和存储水位，再区分具体资源阶段。问题仍在时按命令⑪读取认证详情里的 `resource_stages`；不要用当前快照补过去的现场。同路径等待不等于线程池满，终端满槽是拒绝，不是等候。结论要说清是哪段在等、独立操作能否推进，以及是否缺样本。

---

## 八、管家 Agent 实战避坑指南

1. **PowerShell 编码陷阱**：在 Windows PowerShell 5.1 环境下，`node ... > file` 默认会输出 UTF-16 LE。重定向 JSON 时，建议在 Node 内直接写文件，或通过 `cmd /c "node ... > out.json"` 保持 UTF-8。
2. **登录频率限制 (Rate Limit)**：Runtime登录入口按客户端/用户名固定窗口限制为8次/60秒，bootstrap为5次/300秒。应复用单次登录完成批量只读查询，避免密集登录触发429，并遵守Retry-After。
3. **路径绝对化**：在 Windows 运行命令时，文件路径（如 `--login-file`、`--file`、日志文件路径）尽量使用绝对路径，避免因终端当前目录变化导致找不到文件。
4. **URL 斜杠细节**：Runtime 部分集合路由（如 `/api/agents`, `/api/skills`）末尾不带斜杠，带 `?summary=true` 时切勿随意追加斜杠；使用 `manage-config.mjs` 内置封装即可自动保证路由精确拼接。
5. **`llm-policy resolved` / `image-policy resolved` 可能明文回显 API Key**：管家只向用户提取/汇报**候选索引、provider/model、api_format、状态**；**禁止整段回贴命令输出，禁止在任何日志或对话中打印 key 字段**（与登录凭据同级的敏感红线）。
6. **PowerShell5.1编码与凭据边界**：响应缺charset时可能误解码中文；命令⑫使用Invoke-WebRequest并在进程内按UTF-8解码RawContentStream，不把Bearer传给外部curl参数、不落敏感配置临时文件。无BOM的.ps1可能误读中文路径，使用参数或UTF-8 BOM；查询复用一次登录并finally登出。
