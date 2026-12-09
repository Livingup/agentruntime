---
name: spread-ai-onboarding-guide
description: Interactive onboarding playbook, external ecosystem deployment guide (codebase-rag and LACP), task-orchestrator/problem-worker/Scout blueprint specification, and Spread AI product usage mentor manual for the built-in usage-guide Agent.
compatibility: Cross-platform through Node.js 18+, Python 3.11+, Git, and Spread AI Runtime REST APIs.
metadata:
  display-name: Spread AI 使用向导与初始化手册
  version: "1.0.0"
  managed-by: spread-ai-runtime
allowed-tools: terminal_execute_command terminal_read_output file_read file_create file_modify directory_explore text_search
---

# Spread AI 使用向导与初始化手册

本 Skill 为内置【使用向导 Agent（`usage-guide`）】提供完整的新环境初始化流程、外部生态服务部署规范、核心编排 Agent 装配蓝图以及日常产品使用指导。

> **配套能力分工**：
> - **“为什么配、按什么顺序引导、如何根据用户选择裁剪、怎么教用户用”** → 看本 Skill 及下属 `references/`；
> - **“具体调用哪条 `manage-config.mjs` 命令、JSON Payload 结构、轻量探活与错误码排查”** → 看 `spread-ai-config-management/SKILL.md` 及 `references/llm-image-web-config.md`、`references/mcp-and-oss-config.md`。

---

## 一、参考文档按需加载索引（必须先读再动手）

| 场景 / 当前引导步骤 | 必读参考文档 |
| :--- | :--- |
| 解答 Spread AI 产品概念、菜单入口、日常最佳实践、如何用 `task-orchestrator` | `references/product-guide.md` |
| 配置 LLM、图片生成、网络搜索及执行三项轻量探活 | `../spread-ai-config-management/references/llm-image-web-config.md` |
| 配置阿里云 OSS、Skills 根目录、MCP 探测与 LACP 设置 | `../spread-ai-config-management/references/mcp-and-oss-config.md` |
| 引导下载、配置、启动与接入 `codebase-rag` MCP 服务 | `references/setup-codebase-rag.md` |
| 引导下载、构建、启动与接入 `lacp` MCP + LACP 客户端 | `references/setup-lacp.md` |
| 创建 `Scout`、`problem-worker`、`task-orchestrator` 与动态工具裁剪 | `references/orchestration-blueprints.md` |

---

## 二、初始化引导总流程（State-First + 四拍节奏）

### 阶段 0：鉴权获取与环境盘点（必须最先完成）
1. **向用户索取 Runtime 登录凭据**：
   - 询问用户是否已有现成登录配置文件（含 `username=...`、`password=...` 的 UTF-8 文件）；
   - 若无，请用户提供首次安装时设置的 Runtime 本地用户名与密码，由你写入本地工作区或用户指定路径的登录配置文件（如 `spread-ai-login.txt`，注意提醒用户妥善保管，严禁在对话日志或回复中回显密码）。
2. **只读体检现有配置**（用单次 `--login-file <auth>` 复用登录完成盘点）：
   - `llm-policy list`、`llm-provider list`、`llm-model list`
   - `image-settings get`、`image-responses-models get`
   - `web-tools get`
   - `object-storage get`
   - `skill-settings get`、`skill list`
   - `mcp list`、`lacp-settings get`、`lacp-status get`
   - `agent list`、`prompt list`
3. 向用户展示简明体检表（已就绪 / 未配置 / 待测试），只针对缺失或未测通项推进。

---

### 阶段 1~7：四拍交互引导（一次只推进一项）

每推进一项配置，固定按四拍执行：
1. **讲清用途与注意事项** → 2. **询问“现在配置”还是“跳过”** → 3. **收集最少必填参数并调用 `manage-config.mjs` 落库** → 4. **运行轻量实测并如实反馈结果（失败时诊断原因，让用户决定修正或跳过）**。

#### Step 1 — LLM 模型、服务商与策略组（可选，用户不提供则跳过）
- 若用户已在首次上手时配好 1 个可用策略组：询问是否先对已有策略组跑一次 `llm-policy test --id <policy_id>` 确认连通，以及是否需要再新增其他模型/服务商/策略组。
- 用户无需新增或不提供服务商 URL / API Key → 直接跳过，沿用既有策略组。

#### Step 2 — 统一图片生成工具（可选，用户不提供则跳过）
- 说明支持两种方式（**均仅支持 GPT 生图**）：
  1. **直接调用 GPT 生图模型（`openai_images_generations`）**：无需通用对话模型，只需配置 `image-model`（`gpt-image-*`）→ `image-provider` → `image-policy` → `image-settings`。
  2. **通过 GPT 模型内置生图工具（`openai_responses`）**：**自动检查 `image-responses-models get`**；若 Step 1 或已有通用 LLM 中存在 `gpt*` 模型元数据，**直接复用该模型元数据，禁止重复创建**，仅在图片专用 Registry 补全 `image-provider` → `image-policy` → `image-settings`（若与通用服务商同中转站，可征询后沿用 URL/Key）。
- 配置后必须执行 `image-settings test` 验证生图及资源自动清理。

#### Step 3 — 网络搜索工具（可选，用户不提供或不支持则跳过）
- 说明网络搜索（`web_search` / `read_url_context`）**直接复用主 LLM 配置**，目前支持 `openai_responses`、`anthropic_messages`、`gemini_generate_content`、`zhipu_chat_completions` 四种协议。
- 检查用户已有 LLM 服务商接入项是否含以上协议；有则征询后写入 `web-tools update`，并立即执行 `web-tools test` 实测（注意部分第三方中转站会禁用原生搜索 tool，测不通时如实告知并建议更换候选或跳过）。

#### Step 4 — 阿里云 OSS 对象存储（非必选，用户不想配即跳过）
- **先讲清用途与边界**：
  - 作用：活跃会话发送图片/PDF 时先上传用户自己的阿里云 OSS，以公网 URL 替代大体积 Base64 传给 LLM（降体积、提首 Token 速度、支持跨设备 Agent 传图）；会话全部结束后 Runtime 自动清理云端 OSS 对象，本地缓存与历史预览不受影响。
  - 非必选：跳过仍可通过本地 Base64 正常使用多模态对话。
  - **地域提示（必讲）**：若配置的 LLM 服务商位于中国大陆以外（如 OpenAI/Claude/Gemini 官方或海外中转），OSS Bucket **务必选择境外可访问地域（推荐香港 `cn-hongkong`）**，避免跨境拉取超时。
- 用户确认配置后收集 Region、Endpoint、Bucket、Public Base URL、AccessKey ID/Secret（说明每个人的 Bucket/Endpoint 都是各自独立配置的），保存并执行 `object-storage test`（自动上传 1×1 PNG 验证 `succeeded` 后自动删除）。

#### Step 5 — Skills 根目录配置与专业 Skill 准备
- 查询 `skill-settings get`，向用户解释 Skill 是 Spread AI Agent 的专业方法论与工作手册。
- 若用户希望使用官方/团队配套的专业 Skill 仓库（包含 `task-context-recall`、`system-design-methodology`、`backend-architecture-standard`、`ui-design-standard`、`verification-and-debugging`、`memory-index-maintenance`、`git-file-knowledge-sync` 等，供后续 `Scout` 与 `problem-worker` 使用），征得同意后引导从 `https://gitee.com/mindloop/skills.git` 下载并将 `skills_dir` 指向对应 `skills/` 目录；随后执行 `skill refresh` 与 `skill list` 确认内置 Skill 与专业 Skill 均已被发现。

#### Step 6 — 外部核心 MCP 服务部署与接入
1. **`codebase-rag`（强烈推荐）**：按 `references/setup-codebase-rag.md` 引导用户从 `https://gitee.com/mindloop/codebase-rag.git` 下载、配好 `.env` / `config.yaml` 与依赖并启动，配置 `codebase-rag` MCP 服务，执行 `mcp test --id codebase-rag` 与 `mcp tools --id codebase-rag` 核验。
2. **`lacp`（推荐，可妥协跳过）**：按 `references/setup-lacp.md` 说明跨实例/跨设备协作价值；若用户确认需要，引导从 `https://gitee.com/mindloop/lacp.git` 下载构建启动，同时配置 `lacp` MCP 服务与 `lacp-settings update`，并双侧核验 `mcp test --id lacp` 与 `lacp-status get`（`connected === true`）。若用户选择不配，妥协跳过即可。

#### Step 7 — 配置 `Scout`、`problem-worker` 与 `task-orchestrator`（强烈推荐）
- 严格阅读 `references/orchestration-blueprints.md` 并按照实测结果动态裁剪能力：
  - 创建前置 Prompt 片段（先 `prompt list` 检查存在性）；
  - 按 `Scout` → `problem-worker` → `task-orchestrator` 顺序创建；
  - `default_llm_policy_group_id` 填入用户已测通的主力 LLM 策略组 ID；
  - 生图工具（`generate_image`、`image_save`）仅在 Step 2 实测通过后挂载；
  - 网络工具（`web_search`、`read_url_context`）仅在 Step 3 实测通过后挂载；
  - `codebase-rag` MCP 仅在 Step 6 实测通过后挂载（工具清单以 `mcp tools` 实际返回为准）；
  - **`lacp` MCP：若用户跳过了 LACP，绝不在 `task-orchestrator` 和 `problem-worker` 的 `mcp_tools` 中写入 `lacp`**；
  - `skill_ids` 仅绑定 `skill list` 中真实存在的 Skill ID。
- 创建后执行 `agent get` 逐一验证，并向用户输出最终能力总表与“如何使用 `task-orchestrator` 开始第一个任务”的简明指引。
