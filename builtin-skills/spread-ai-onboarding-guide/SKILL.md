---
name: spread-ai-onboarding-guide
description: Interactive onboarding playbook, external ecosystem deployment guide (codebase-rag and LACP), task-orchestrator/problem-worker/Scout blueprint specification, and Spread AI product usage mentor manual for the built-in usage-guide Agent.
compatibility: Cross-platform through Node.js 18+, Python 3.11+, Git, and Spread AI Runtime REST APIs.
metadata:
  display-name: Spread AI 使用向导与初始化手册
  version: "1.5.0"
  managed-by: spread-ai-runtime
  entrypoint.install_skills: scripts/install-bundled-skills.mjs
allowed-tools: terminal_execute_command terminal_read_output file_read file_create file_modify directory_explore text_search
---

# Spread AI 使用向导与初始化手册

本 Skill 为内置【使用向导 Agent（`usage-guide`）】提供完整的新环境初始化流程、外部生态服务部署规范、核心编排 Agent 装配蓝图以及日常产品使用指导。

> **配套能力分工**：
> - **“为什么配、按什么顺序引导、如何根据用户选择裁剪、怎么教用户用”** → 看本 Skill 及下属 `references/`；
> - **“具体调用哪条 `manage-config.mjs` 命令、JSON Payload 结构、轻量探活与错误码排查”** → 看 `spread-ai-config-management/SKILL.md` 及 `references/llm-image-web-config.md`、`references/mcp-and-oss-config.md`。

---

## 一、参考文档与内置安装资源索引（必须先读再动手）

| 场景 / 当前引导步骤 | 必读参考文档或内置资源 |
| :--- | :--- |
| 解答 Spread AI 产品概念、菜单入口、日常最佳实践、如何用 `task-orchestrator` | `references/product-guide.md` |
| 配置 LLM、图片生成、网络搜索及执行三项轻量探活 | `../spread-ai-config-management/references/llm-image-web-config.md` |
| 配置阿里云 OSS、Skills 根目录、MCP 探测与 LACP 设置 | `../spread-ai-config-management/references/mcp-and-oss-config.md` |
| Step 5 将内置的 15 个专业与角色 Skill 资源安装到用户 `skills_dir` | `resources/skills/` + `scripts/install-bundled-skills.mjs` |
| 引导下载、配置、启动与接入 `codebase-rag` MCP 服务 | `references/setup-codebase-rag.md` |
| 引导下载、构建、启动与接入 `lacp` MCP + LACP 客户端 | `references/setup-lacp.md` |
| 创建 `Scout`、`problem-worker`、`task-orchestrator` 与动态工具裁剪 | `references/orchestration-blueprints.md` |

---

## 二、对用户沟通与隐私隔离铁律（开局先读）

1. **零工程黑话与简洁表达**：面向用户只称呼「Spread AI」，**严禁**提及 `Runtime`、`REST API`、`manage-config.mjs`、`--login-file`、`--token-file`、`--auth-file`、`--session-file`、`--secrets-file`、`secret init`、`127.0.0.1:8000` 或任何本机端口/内部参数；**严禁**问用户服务地址/端口或向用户要旧版凭据路径。每步先用 **2～4 句白话**简洁说明用途，不堆长篇大论。
2. **先问意愿与方式，不擅自探测和拍板**：在用户尚未明确「要配」且未选定部署方式（例如云端/VPS 接入 vs VPS 部署 vs 本机安装）前，**严禁**擅自探测本地目录/端口或替用户预设“装在本地”。
3. **隐私零入聊 + 零进 LLM 上下文铁律（占位符模板文件 + 脚本直读消费）**：
   - **严禁让用户在聊天消息里发任何明文凭据**：包括登录账号密码、LLM / 生图 / 联网 / Gemini / Qdrant API Key、阿里云 OSS AccessKey、LACP Key、VPS 凭据等。即使用户选项点击“我授权由你代配”或主动提出直接发在聊天里，也**绝不让其在对话框输出密码/Key**，以免明文发往云端大模型并残留在历史记录/HTTP 留痕中。
   - **标准三步操作（不准 `file_read` 读回明文！）**：
     1. 先运行 `node scripts/manage-config.mjs secret init --template <login|provider-key|oss|lacp>` 在系统临时目录创建占位符模板文件，并用白话把文件完整路径告诉用户，请其本地编辑保存后回复「填好了」（若用户不方便填文件，可指导其在 Spread AI 界面自行填入）。
     2. **严禁调用 `file_read` 查看用户填好的凭据文件或 `.env` 文件**！
     3. 让脚本在进程内直接消费并立刻清理：
        - 登录凭据：`auth login --login-file <file> --session-file <session> --delete-login-file`
        - 含密钥的配置（新增服务商 Key / OSS / LACP）：在 JSON Payload 中写 `{{secret:<key>}}`，执行时传 `--secrets-file <secret_file> --delete-secrets-file --delete-file --session-file <session>`
        - 外部 `.env`（如 `codebase-rag`）：仅跑 `secret verify --file <repo>/.env --keys ...` 校验 `ready === true`
4. **系统临时目录 + 一次登录复用（防 429 / 防 401 / 不污染工作区）**：
   - 临时模板、会话文件与 JSON Payload **必须**放在系统临时目录（Windows `$env:TEMP\spread-ai-onboarding` / macOS&Linux `/tmp/spread-ai-onboarding`），**严禁**写入用户当前工作区目录。
   - **标准登录与体检两步式**：
     ```bash
     # 1. 先建登录占位模板，让用户填好保存后再执行登录（只登录 1 次并自动删登录文件）
     node scripts/manage-config.mjs secret init --template login
     # 用户回复填好后：
     node scripts/manage-config.mjs auth login --login-file "$env:TEMP/spread-ai-onboarding/spread-ai-login.properties" --session-file "$env:TEMP/spread-ai-onboarding/spread-ai-session.json" --delete-login-file
     # 2. 单次调用完成 14 项只读环境体检
     node scripts/manage-config.mjs env inspect --session-file "$env:TEMP/spread-ai-onboarding/spread-ai-session.json"
     ```
   - 后续所有 `manage-config.mjs` 命令统一传 `--session-file "$env:TEMP/spread-ai-onboarding/spread-ai-session.json"`；全部收尾后执行：
     ```bash
     node scripts/manage-config.mjs auth logout --session-file "$env:TEMP/spread-ai-onboarding/spread-ai-session.json"
     ```

---

## 三、严格三层 8 步自底向上引导顺序（严禁倒置与平级乱选）

### 阶段 0：占位模板登录、现状体检与开局初始化清单
1. 先用白话向用户说明为什么不直接在聊天里收密码，并调用 `secret init --template login` 在系统临时目录创建登录模板文件，请用户填好保存后回复「填好了」（若用户选界面引导模式则跳过写操作改用口头指导）；用户回复填好后执行 `auth login --delete-login-file` 与 `env inspect`（若返回 `placeholder_not_replaced` 则温柔提醒用户核对并保存后再试）。
2. **向用户展示完整的「Spread AI 初始化配置清单」**（对照下列模板填入实际检查状态，每项说清**当前状态 + 一句话作用 + 依赖关系 + 是否可跳过**）：

| 顺序 | 配置项 | 当前状态 | 一句话作用 | 依赖关系 | 建议级别 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Step 1 | **LLM 模型/服务商/策略组** | 按实测填 | 让 Spread AI 能正常对话与思考的基础引擎 | 所有 Agent 与联网搜索的上游底座 | 已有先测通，按需新增 |
| Step 2 | **图片生成工具** | 按实测填 | 让执行 Agent 能生成和编辑图片（仅支持 GPT） | 可与通用对话隔离，也可复用已配 `gpt*` 模型 | **可跳过** |
| Step 3 | **联网搜索工具** | 按实测填 | 让执行 Agent 能实时搜网页、读 URL 内容 | **依赖 Step 1**（5 种官方联网协议，由用户确认并显式绑定服务商，不自动扫描） | **可跳过** |
| Step 4 | **阿里云 OSS 对象存储** | 按实测填 | 大图/PDF 走 URL 降延迟并支持跨端传图 | 独立；境外 LLM 需选 `cn-hongkong` | **可跳过** |
| Step 5 | **Skills 根目录与内置专业 Skill 安装** | 按实测填 | 为编排套件把内置的 15 个工程规范与角色 Skill 装入本地目录 | **被 Step 8 编排 Agent 依赖**（已随向导内置，无需外部 Git 下载） | **强烈建议必做** |
| Step 6 | **`codebase-rag` 代码语义检索** | 按实测填 | 索引本机 Git 仓库做语义检索与知识沉淀 | 必须装本机；**强依赖 Gemini Key + Qdrant**；**Step 8 强依赖它** | **强烈建议必做** |
| Step 7 | **`lacp` 跨端 Agent 协作** | 按实测填 | 跨设备/跨应用发现并联络其他 Agent | 独立服务（云端/VPS 或本机），需 MCP+客户端双侧配通 | **可跳过** |
| Step 8 | **内置编排套件** (`Scout` / `problem-worker` / `task-orchestrator`) | 按实测填 | 一句话拆解、检索、编码、核验完成复杂开发任务 | **强依赖 Step 1、Step 5、Step 6**；可选用 Step 2/3/7 | **强烈建议必做** |

3. **清单下方必须说明跳过规则与硬依赖边界**：
   - 你可按需要跳过任意项（甚至**全部跳过**）；
   - 不配生图工具、联网搜索、OSS 或 `lacp` 时，创建三个内置编排 Agent 会自动去掉对应工具权限或 MCP 服务，不影响核心研发流程；
   - **但 `codebase-rag` 是三个内置编排 Agent 的强依赖基础能力**：若跳过 `codebase-rag`（或全部跳过），我们将**不创建** `Scout`、`problem-worker`、`task-orchestrator`。
4. **询问用户并按自底向上顺序启动**：列完清单后询问用户准备从第一项未决步骤开始（或跳过哪几项），**严禁**丢出「先装编排套件 / 先装 codebase-rag / 我自己定顺序」的平级乱序菜单。

### 第 1 层 — 基础能力与基础设施（Step 1~4，决定上层可用工具）

#### Step 1 — LLM 模型、服务商与策略组（可选新增，已配好则先实测复用）
- 对已有主力对话策略组跑一次 `llm-policy test --id <policy_id> --session-file <session>` 确认连通；询问是否需要再新增模型/服务商/策略组，不需要则沿用既有。
- 如需新增服务商 API Key：**严禁在聊天中收取 Key**，先跑 `secret init --template provider-key` 让用户填写保存，再用 `{{secret:api_key}}` 配合 `--secrets-file ... --delete-secrets-file --delete-file` 创建服务商。

#### Step 2 — 基础工具：统一图片生成工具（可选，不配则跳过）
- 说明仅支持 GPT 生图，分两种方式：
  1. **直连生图模型（`openai_images_generations`）**：无需通用对话模型，独立配置 `image-model`（`gpt-image-*`）→ `image-provider`（如用新 Key 同样走 `secret init --template provider-key`）→ `image-policy` → `image-settings`。
  2. **通过 GPT 模型内置生图工具（`openai_responses`）**：先查 `image-responses-models get`；若主 LLM 中已有 `gpt*` 模型元数据则**直接复用，禁止在 `image-model` 重复建**，仅补 `image-provider` → `image-policy` → `image-settings`。
- 配置后必须执行 `image-settings test --session-file <session>` 验证生图及资源自动清理。

#### Step 3 — 基础工具：网络搜索工具（可选，不配或不支持则跳过）
- 说明系统**不再自动扫描**主 LLM 服务商列表，而是提供 **5 种官方内置联网协议**由用户自主确认并显式绑定对应服务商接入项（传入 `protocol_id`）：`openai_responses`（OpenAI 官方内置）、`deepseek_web_tools`（DeepSeek 官方独立 `/v1/tools/search` 与 `/v1/tools/fetch` 接口，可绑定 `openai_chat_completions` / `openai_responses` / `anthropic_messages` 接入项）、`zhipu_chat_completions`（智谱官方内置）、`gemini_generate_content`（Gemini 官方内置）、`anthropic_messages`（Anthropic 官方内置）。
- 由用户确认其服务商支持上述某项官方联网能力并选定 `(provider_id, model_binding_id)` 后，写入 `web-tools update` 并立即执行 `web-tools test --session-file <session>` 实测；若渠道不支持或暂没有可用 Key，则如实告知并更换候选或跳过。

#### Step 4 — 基础设施：阿里云 OSS 对象存储（非必选，用户不想配即跳过）
- 先讲清用途（活跃会话传图/PDF 用公网 URL 替代大体积 Base64，降体积提速度并支持跨端传图；会话全部结束后自动清理云端 OSS 对象，本地预览不受影响；不配仍可正常用 Base64）。
- **地域铁律**：若 LLM 服务商在中国大陆以外，OSS Bucket **务必选境外可访问地域（推荐香港 `cn-hongkong`）**。
- 先向用户询问 Region / Endpoint / Bucket / 公网前缀等非敏感参数，AccessKey 必须走 `secret init --template oss` 生成模板由用户本地填写（严禁在聊天消息索取 AK/SK），再在 JSON Payload 中用 `{{secret:access_key_id}}` / `{{secret:access_key_secret}}` 配合 `--secrets-file ... --delete-secrets-file --delete-file` 保存后执行 `object-storage test --session-file <session>` 实测。

### 第 2 层 — 知识库与生态 MCP 底座（Step 5~7，上层编排 Agent 的前置依赖）

#### Step 5 — Skills 根目录确认与内置专业 Skill 安装（强烈建议必做，严禁走外部 Git 仓库）
- 查询 `skill-settings get` 检查当前 `skills_dir`，向用户说明 Skill 是 Agent 的专业方法论与工作手册，并告知**三大编排 Agent 所需的 15 个专业与角色 Skill 已直接内置在本向导的 `resources/skills/` 资源包中，不需要从外部 Git 仓库下载**。
- 征得用户确认 `skills_dir`（若用户想换到其他自定义目录则先执行 `skill-settings update`），直接运行向导内置安装脚本把 `resources/skills/` 下的 15 个 Skill 安装到目标 `skills_dir`（默认跳过已存在目录、不覆盖用户自定义修改）：
  ```bash
  node "<spread-ai-onboarding-guide 目录>/scripts/install-bundled-skills.mjs" --target-dir "<skills_dir>"
  ```
- 安装完成后执行 `skill refresh --session-file <session>` 与 `skill list --session-file <session>`，确认全部 15 个专业/角色 Skill 与 `spread-ai-config-management` 均已被发现。

#### Step 6 — `codebase-rag` 代码语义检索 MCP 服务（核心强依赖，必须在装编排套件之前完成！）
- **前置前提说明（动手下载/安装前必须先向用户说清！）**：
  1. **`codebase-rag` 服务本体必须装在当前本机**：用于直接索引本机 Git 仓库（若本机已运行则只需核对地址并注册 MCP）；
  2. **强依赖可用的 Gemini API Key**：嵌入模型固定使用 Gemini `gemini-embedding-2`（支持官网直连或兼容中转地址 + Key，否则无法启动/索引；**确认用户有可用 Gemini Key 后再引导下载安装，暂没有则先停步或跳过，避免白折腾**）；
  3. **持久化向量库 `Qdrant` 支持云端/VPS 或本机**：知识总结 LLM 可直接复用前面已配好的对话服务商。
- **询问确认**：简洁讲清以上三点并确认有 Gemini API Key 后，询问 Qdrant 方案：① **接入已有 Qdrant 实例**（云端/VPS/本机已有）、② **部署到用户提供的 VPS 上**、或 ③ **装在本机**。详细步骤与实测见 `references/setup-codebase-rag.md`。

#### Step 7 — `lacp` 跨端 Agent 协作 MCP + 客户端设置（可选，推荐但可妥协跳过）
- **先简洁讲用途，再问部署方式（严禁默认装本地！）**：用 2～3 句话说明 LACP 用于跨设备/跨应用 Agent 发现与通信，并非必须装在当前本机，随后明确询问用户选哪种方式：
  1. **接入已有的云端/VPS LACP 服务**：用户提供云端 Registry 地址与 MCP 地址（API Key 务必走 `secret init --template lacp` 模板填写），跳过下载建站，直接配 Spread AI 的 `lacp` MCP 与客户端设置并实测；
  2. **部署到用户提供的 VPS 上**：用户提供 VPS 后在服务端部署，再将公网/域名地址接入 Spread AI；
  3. **用户不提供 VPS 且无现成远端服务时，才在本机安装部署**；
  4. **暂不需要跨端协作 → 妥协跳过**。
- 详细操作与双侧核验（`mcp test --id lacp` + `lacp-status get`）见 `references/setup-lacp.md`。

### 第 3 层 — 上层应用装配（Step 8，最终汇聚步，严禁前置）

#### Step 8 — 装配 `Scout`、`problem-worker` 与 `task-orchestrator`（强依赖 Step 1 / Step 5 / Step 6）
- **硬前置门禁（不可绕过）**：这 3 个内置编排 Agent **强依赖 `codebase-rag` 代码语义检索服务**。**如果用户在 Step 6 跳过了 `codebase-rag`（或未实测通过），则本步骤跳过执行、不创建这 3 个 Agent**，只需明确说明“因未配置 `codebase-rag`，暂不创建三个内置编排 Agent；待日后配好随时可补建”，随后收尾清理会话即可。
- 当 Step 6 已实测通过时，严格阅读 `references/orchestration-blueprints.md` 并按 Step 1~7 的**实际实测与跳过结果**动态裁剪能力：
  - 按前置 Prompt 片段 → `Scout` → `problem-worker` → `task-orchestrator` 顺序创建；
  - `default_llm_policy_group_id` 填入已测通的主力 LLM 策略组 ID；
  - `generate_image`/`image_save` 仅在 Step 2 实测通过后挂载（跳过则移除，不添此工具）；
  - `web_search`/`read_url_context` 仅在 Step 3 实测通过后挂载（跳过则移除，不添此工具）；
  - `codebase-rag` MCP 按 Step 6 `mcp tools` 真实返回值挂载；
  - **Step 7 跳过 LACP 时，绝不在 `task-orchestrator` 和 `problem-worker` 的 `mcp_tools` 中写入 `lacp`**；
  - `skill_ids` 仅绑定 `skill list` 中真实存在的 Skill ID。
- 创建后执行 `agent get` 逐一验收，调用 `auth logout` 清理系统临时会话文件，向用户展示最终能力总表与“如何使用 `task-orchestrator` 开始第一个任务”的简明指引。
