# `codebase-rag` 部署、启动与 MCP 接入指南

`codebase-rag` 是面向 Git 仓库的语义代码知识库服务，提供 REST 管理后台（默认 `127.0.0.1:18080`）与 Streamable HTTP MCP 服务（默认 `127.0.0.1:19090/mcp`），也是 `Scout` 与 `problem-worker` 实现快速语义定位与知识沉淀的核心基础设施。

---

## 零、先简洁说明前置条件并确认 Gemini Key 与 Qdrant 方案（严禁未确认就下载安装）

动手 `git clone` 或安装任何依赖前，必须先用 2～4 句话向用户一次性说清三个关键前提并确认：
1. **`codebase-rag` 服务本体必须装在当前本机**：因为它需要直接读取并索引用户本机的 Git 仓库（若本机已跑着 `codebase-rag`，跳过下载安装直接核对地址、注册 MCP 并实测）。
2. **必须具备可用的 Gemini API Key（前置硬条件）**：`codebase-rag` 的向量嵌入目前固定使用 Gemini `gemini-embedding-2`（支持 Google 官方或 Gemini 兼容中转地址 + Key，对应 `.env` 中的 `GEMINI_EMBED_KEY_1`），**没有它服务无法启动和建立索引**；若用户暂时没有 Gemini API Key，**不要先下载仓库装环境**，直接说明影响并让用户决定先跳过或等拿到 Key 再配。至于知识总结所用的对话 LLM，可直接复用前面已配好的 LLM 服务商。
3. **持久化向量数据库 `Qdrant` 支持云端/VPS 或本机**：确认有 Gemini API Key 后，再让用户选定以下三种之一：
   - **方案 A：接入已安装好的 Qdrant 实例**（云端托管 / 用户已有 VPS / 本机已运行）→ 请用户提供连接地址（`QDRANT_HOST`、`QDRANT_PORT` / `QDRANT_GRPC_PORT`、是否启用 `QDRANT_HTTPS` 与 `QDRANT_API_KEY`）；
   - **方案 B：部署 Qdrant 到用户提供的 VPS 上** → 用户提供 VPS 后完成服务端 Qdrant 部署，再将连接信息写入 `.env`；
   - **方案 C：用户不提供 VPS 也没有现成 Qdrant 实例 → 在用户当前本机安装 Qdrant**（如本机 Docker 或二进制运行，需先征得用户同意）。

---

## 一、下载与环境准备（需先征求用户同意再执行）

1. **仓库地址**：
   - Gitee（国内推荐）：`https://gitee.com/mindloop/codebase-rag.git`
   - GitHub：`git@github.com:Livingup/codebase-rag.git`
2. **环境要求**：Python **>= 3.11**、Git、以及可用的 **Qdrant** 向量数据库（本地 Docker/二进制或远端 Qdrant 实例，服务端需与 `qdrant-client>=1.12.0,<1.19.0` 兼容，推荐 1.17.x）。
3. **克隆与安装依赖**：
   ```powershell
   git clone https://gitee.com/mindloop/codebase-rag.git <目标目录>
   cd <目标目录>
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1   # Linux/macOS: source .venv/bin/activate
   # 注意：multi-protocol-llm-client 随仓库 wheels/ 目录分发，务必带 --find-links ./wheels
   pip install --find-links ./wheels -e .
   ```

---

## 二、配置文件与环境变量

1. 复制模板文件：
   - `.env.example` → `.env`
   - `config.example.yaml` → `config.yaml`
2. **引导用户本地填写敏感配置（严禁索取进聊天，严禁 `file_read` `.env`）**：
   - 提示用户在终端或编辑器打开刚复制好的 `<目标目录>\.env` 与 `config.yaml`，自行填入敏感密钥与非敏感配置：
     - **Embedding 服务（`.env`）**：在 `GEMINI_EMBED_KEY_1` 填入可用的 Gemini API Key（支持官网或兼容中转），并在 `config.yaml` 核对 `embedding.dense` 与中转 `base_url`（如有）；
     - **Qdrant 连接（`.env`）**：核对 `QDRANT_HOST`、`QDRANT_PORT`、`QDRANT_GRPC_PORT`、`QDRANT_HTTPS`、`QDRANT_API_KEY`；确认 `config.yaml` 中 `qdrant_storage.collection.dense_vector.size` 与 Embedding 维度一致（默认 Gemini embedding 为 `3072`）；
     - **知识总结 Agent 所用 LLM（`config.yaml` + `.env`）**：在 `config.yaml` 的 `agent.llm` 中确认可用服务商/模型（支持 `gemini`、`openai_chat`、`openai_responses`、`anthropic`、`zhipu`、`deepseek`），并由用户自行把对应 Key 填入 `.env`；
     - **数据目录（`.env`）**：确认 `CODEBASE_RAG_DATA_DIR`。
   - 用户回复「填好了」后，**严禁使用 `file_read` 读取 `.env` 或打印其内容**！改为运行只返回键状态而不回显值的就绪检查命令：
     ```bash
     node scripts/manage-config.mjs secret verify --file "<目标目录>/.env" --keys GEMINI_EMBED_KEY_1
     ```
     （如使用了远程加密 Qdrant 或单独 LLM Key，可把对应 Key 名一并加入 `--keys`，确认 `ready === true` 再启动服务。）

---

## 三、启动与端口自检

1. 启动命令（建议在独立终端窗口运行，或由用户确认后启动）：
   ```powershell
   python -m codebase_rag --config .\config.yaml
   ```
   （Windows 也可在调整 `start.bat` 中的配置路径后使用脚本启动。）
2. 本机健康检查（确认两个核心端口均已监听）：
   - 管理后台 / REST API：`http://127.0.0.1:18080/`（或 `/api/v1/projects`）
   - MCP Streamable HTTP 端点：`http://127.0.0.1:19090/mcp`

---

## 四、在 Spread AI 中注册并实测 `codebase-rag` MCP 服务

1. 构造 Payload（可参考 `spread-ai-config-management/examples/mcp-service-http.json`）：
   ```json
   {
     "service_id": "codebase-rag",
     "name": "Codebase RAG 语义检索",
     "description": "Git 仓库语义搜索、文件知识提取与项目注册管理",
     "enabled": true,
     "group": "coding",
     "lifecycle_mode": "persistent",
     "max_concurrent_calls": 16,
     "call_queue_timeout_seconds": 30.0,
     "transport": {
       "type": "streamable-http",
       "url": "http://127.0.0.1:19090/mcp",
       "headers": {}
     }
   }
   ```
   > 若用户修改了 `config.yaml` 中 `mcp.servers.codebase_rag.host/port`，按用户实际地址填写 URL。
2. 写入并实测：
   ```bash
   node scripts/manage-config.mjs mcp create --file <codebase-rag-mcp.json> --session-file <session>
   node scripts/manage-config.mjs mcp connect --id codebase-rag --session-file <session>
   node scripts/manage-config.mjs mcp test --id codebase-rag --session-file <session>
   node scripts/manage-config.mjs mcp tools --id codebase-rag --session-file <session>
   ```
3. **验收标准**：
   - `mcp test` 返回 `success === true` 且 `supports_tools === true`；
   - `mcp tools` 返回真实工具列表（典型包含 `codebase_search`、`list_projects`、`get_file_knowledge`、`add_file_knowledge`、`manage_project_ignore`、`register_project`、`project_status` 等），并把该真实工具清单用于后续 `Scout` 与 `problem-worker` 的 `mcp_tools` 装配。
