# `codebase-rag` 部署、启动与 MCP 接入指南

`codebase-rag` 是面向 Git 仓库的语义代码知识库服务，提供 REST 管理后台（默认 `127.0.0.1:18080`）与 Streamable HTTP MCP 服务（默认 `127.0.0.1:19090/mcp`），也是 `Scout` 与 `problem-worker` 实现快速语义定位与知识沉淀的核心基础设施。

---

## 零、先确认接入方式（不默认从头装起）

先用 2～3 句话向用户讲清 `codebase-rag` 的用途，再询问用户当前情况：
1. **如果用户已在本地或远端跑着 `codebase-rag`**：无需重新下载和安装依赖，直接让用户提供 MCP 地址（及如有自定义端口/鉴权头），直接跳到「第四节」完成 Spread AI MCP 注册与实测。
2. **如果需要从头安装部署**：征得用户同意后，按「一 → 四」节在本机完成下载、配置、启动与接入实测。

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
2. 引导用户核对并填写关键配置：
   - **数据目录**（`.env` 中的 `CODEBASE_RAG_DATA_DIR`）：用于存放日志、Agent traces 与注册信息；
   - **Qdrant 连接**（`.env` 中的 `QDRANT_HOST`、`QDRANT_PORT`、`QDRANT_GRPC_PORT`、`QDRANT_HTTPS`、`QDRANT_API_KEY`）：确认 `config.yaml` 中 `qdrant_storage.collection.dense_vector.size` 与 Embedding 维度一致（默认 Gemini embedding 为 `3072`）；
   - **Embedding 服务**：`config.yaml` 的 `embedding.dense` 与 `.env` 中对应的 API Key（如 `GEMINI_EMBED_KEY_1`）；
   - **知识总结 Agent 所用 LLM**：在 `config.yaml` 的 `agent.llm` 中确认可用服务商/模型与 `.env` 中对应的 API Key（支持 `gemini`、`openai_chat`、`openai_responses`、`anthropic`、`zhipu`、`deepseek`）。
   > 严禁在对话日志或输出中打印 `.env` 中的明文 API Key。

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
