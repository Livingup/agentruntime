# Spread AI 产品使用指南（导师参考手册）

当用户询问“Spread AI 怎么用”、“某个页面或概念是干什么的”、“我配完之后怎么开始干活”或“遇到问题去哪里看”时，结合本手册给出准确、通俗且可操作的解答。

---

## 一、核心设计理念（一句话看懂 Spread AI）

Spread AI 是一个**本机 AI Agent 运行时 + 三端工作台（桌面端 / Web / 手机端）**：
- **配置集中、状态清晰**：云端通用配置（Agent 定义、提示词模板、LLM 注册表、MCP 服务、OSS/Web/LACP 设置）统一存储在你的 PostgreSQL 库中，多端实时同步；Skill 资产与项目工作区留在本地磁盘。
- **不把上下文撑爆的运行时**：通过独立 `focus / resolve` 分段注意力管理与 T0/T1/T2 后台压缩，让 Agent 既能长时间做复杂工程任务，又能保持核心推理清晰。
- **分层多 Agent 协作**：用 `task-orchestrator` 做总指挥、`Scout` 做只读项目背景召回、`problem-worker` 做实际工程求解与自沉淀。

---

## 二、工作台页面与核心概念速览

| 模块 / 页面 | 解决什么问题 | 使用要点 |
| :--- | :--- | :--- |
| **Chat / 对话工作台** | 创建 Scene（场景）并与不同 Agent 对话执行任务 | 每个 Scene 绑定一个工作区目录；可切换不同 Agent、查看执行时间线（Timeline）、终端输出与消息历史。 |
| **Agent 页面** | 定义不同类型的 Agent 及其能力边界 | 每个 Agent 有两层提示词（顶层 `general_system_prompt` + `system_prompt` 片段引用）、本地工具权限、MCP 工具权限、Skill 列表、可用子 Agent 与默认 LLM 策略组。 |
| **Prompt 页面** | 管理可复用的系统提示词片段与内置动态变量 | 修改提示词片段后，所有引用它的 Agent 在下次启动新会话时自动生效；`runtime.*` 核心模板随 Runtime 版本升级自动维护。 |
| **LLM 页面** | 三层管理模型、服务商与执行策略组 | `Model`（窗口/价格/多模态能力）→ `Provider`（Base URL、协议、多 Key、模型接入项）→ `Policy`（按候选顺序容错降级切换）。 |
| **Tools 页面** | 统一工具目录、图片生成设置与网络工具设置 | 图片生成（`generate_image`）使用独立 GPT 策略；网络搜索（`web_search` / `read_url_context`）提供 5 种官方内置联网协议列表（OpenAI Responses、DeepSeek 官方独立搜索接口、智谱官方、Gemini 官方、Anthropic 官方），由用户确认并按协议过滤绑定主 LLM 服务商接入项，不再自动扫描。 |
| **Skill 页面** | 查看与分组本地 `SKILL.md` 技能包 | Skill 直接放在本机 `skills_dir` 目录中，Runtime 自动监听热发现；分组信息独立保存，不污染原技能文件。 |
| **MCP 页面** | 接入外部 MCP 服务（如 `codebase-rag`、`lacp`） | 支持 `streamable-http` 与 `stdio`；支持 `persistent`（常驻）与 `on_demand`（按需唤醒+空闲回收）；Agent 通过 5 个通用元工具按需发现 Schema 并调用。 |
| **LACP 页面** | 跨进程 / 跨设备 Agent 发现与点对点协作 | 启用需配齐 Registry URL 与 API Key；在具体 Chat 会话中手动开启某个实例的 LACP 注册后，其他 Agent 才可通过 `lacp` MCP 发现并给它发消息。 |
| **Compression 页面** | 上下文自动压缩与内脑设置 | 达到阈值后自动在后台对已闭合分段提取记忆并裁剪旧上下文，保留关键约束不丢失。 |
| **Settings 页面** | 本机 PG 连接、阿里云 OSS、LLM 超时、局域网访问与只读系统设置 | 换 PG 目标或改局域网访问开关后需重启 Runtime；OSS 密钥写后脱敏掩码保护。 |
| **Logs 页面** | 盘点运行期存储、查看 LLM HTTP 报文与手动清理聊天记录 | 排障日志与执行中间态自动按窗口/水位治理；`/logs/cleanup` 仅用于用户主动清理历史 Chat Bubbles。 |

---

## 三、如何用 `task-orchestrator` 高效完成复杂任务

初始化完成后，日常做开发、调研或排障任务推荐这样使用：
1. **选对工作区与 Agent**：在对话页新建 Scene，选择目标项目目录，并选择 **`task-orchestrator`（任务指挥中枢）**（简单单点问题也可以直接选 `problem-worker` 或 `Scout`）。
2. **先说清目标与约束**：直接描述你想实现什么、有什么边界或禁止改动的地方；需求还不清晰时，先和它多轮对话澄清，确认后再让它立项推进。
3. **理解分工**：
   - 缺项目上下文时，中枢会自动派 **`Scout`** 去检索 `.agent/` 约束、`codebase-rag` 知识库和源码；
   - 具体调研、设计、写代码、测试和验证会派给 **`problem-worker`**；
   - 遇到需要你拍板的方案取舍、UI 审图、非 Git 初始化或是否注册 `codebase-rag` 时，中枢会主动发消息请你确认。
4. **交付与闭环**：`problem-worker` 改完代码验证通过后，会自动完成 `.agent/` 约束更新（如有长期约束变化）、`codebase-rag` 文件知识同步（如已注册）和本地精确 `git commit`（不会自动 push）。

---

## 四、常见问题与快速排查方向

- **AI 没反应或报错 401/429/404**：先对策略组跑一次 `llm-policy test --id <policy_id>`，或打开 `Logs → LLM HTTP` 页面查看具体失败候选、状态码与上游返回信息。
- **修改了 Skill 没看到**：确认目录直接位于 `skills_dir` 一级子目录下且包含合规 `SKILL.md`（`name` 与文件夹名一致、`description` 非空），然后执行 `skill refresh` 或 `skill list`。
- **MCP 显示未连接或调用失败**：先在外部确认对应服务进程（如 `codebase-rag` `19090` 端口或 `lacp` `12589` 端口）正在运行，再运行 `mcp test --id <service_id>` 查看报错。
- **生图或联网搜报错**：先确认对应功能是否已绑定有效策略/候选，并在页面点击「测试连通性」或跑 `image-settings test` / `web-tools test`；网络工具仅支持 OpenAI Responses、DeepSeek 官方独立搜索接口、智谱官方、Gemini 官方、Anthropic 官方这 5 种官方内置联网协议，若第三方中转站不支持对应官方内置联网工具或 OpenAI Responses 内置生图，需更换官方/兼容服务商或改用直连生图模式。
