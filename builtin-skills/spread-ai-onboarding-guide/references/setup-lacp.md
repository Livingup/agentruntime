# `lacp` 部署、接入与双侧实测指南（可妥协跳过）

LACP（Local Agent Communication Protocol Registry）是用于**跨进程、跨应用或跨设备 Agent 发现与点对点消息路由**的中心服务。

---

## 一、先向用户简洁说明用途并确认部署方式（严禁默认装本地）

在探测任何本地端口、目录或提出本机安装目录前，先用 2～3 句话向用户讲清 LACP 的作用（跨设备/跨应用 Agent 通讯总机），并**必须先让用户选定以下四种路径之一**：

1. **路径 A：接入用户已有的云端 / VPS LACP 服务（直接跳到第二节）**
   - 用户已经在云端或 VPS 跑好了 LACP 注册中心时，**绝不在本机下载或启动 LACP 服务**。
   - 仅在对话中请用户提供非敏感地址：`Registry URL`（如 `https://lacp.example.com`）与 `MCP URL`（如 `https://lacp.example.com/mcp`，通常即 Registry URL + `/mcp`）；至于 **`API Key` 严禁让用户在聊天里发送**，必须先运行 `node scripts/manage-config.mjs secret init --template lacp` 生成模板文件，让用户本地填入并保存后再进入第二节完成双侧配置。
2. **路径 B：部署到用户提供的 VPS 上**
   - 用户希望新建并愿意提供一台 VPS 时，先与用户确认 VPS 连接方式与部署方式，完成服务端下载、构建、启动与反向代理/鉴权配置后，再拿着公网或域名地址进入第二节。
3. **路径 C：用户不提供 VPS 且无现成远端服务 → 在本机安装部署（再看 1.1 节）**
   - 仅在用户明确没有云端/VPS 或主动要求装在当前本机时，才检查本机 Node.js / npm / Git / 12589 端口并征询本机安装目录。
4. **路径 D：暂不需要跨端/跨应用协作 → 妥协跳过**
   - 不配置 `lacp` MCP 与 LACP 客户端；后续在 Step 8 中**严禁**向 `task-orchestrator` 与 `problem-worker` 挂载 `lacp`。

### 1.1 本机（或 VPS）下载、构建与启动 Registry（仅路径 B / C 执行，需先征求用户同意）

1. **仓库地址**：`https://gitee.com/mindloop/lacp.git`
2. **环境要求**：Node.js 18+、npm、Git。
3. **克隆与构建**：
   ```powershell
   git clone https://gitee.com/mindloop/lacp.git <目标目录>
   cd <目标目录>
   npm install
   npm run build
   ```
4. **配置文件（`lacp.registry.json`）**：
   复制 `lacp.registry.example.json` 为 `lacp.registry.json`。常见配置：
   - `listen_host`: 本机仅自用填 `"127.0.0.1"`；VPS 上经反代监听可配 `"127.0.0.1"` 或按部署需要绑定；
   - `listen_port`: `12589`
   - `ws_path`: `"/ws"`
   - `mcp_path`: `"/mcp"`
   - `auth`: 对外暴露（VPS）**务必**设置 `auth.required: true` 并配置高强度 `auth.api_keys`；即使纯本机运行 `auth.required: false`，Spread AI 客户端开启时也要求填写非空 `api_key`。
5. **启动与健康检查**：
   - 启动：`npm start`（或 `node dist/index.js --config ./lacp.registry.json`，Windows 亦可用 `.\start-lacp.ps1` / `start-lacp.bat`）。
   - 验证：检查 `<LACP_REGISTRY_URL>/health` 与 `<LACP_REGISTRY_URL>/.well-known/lacp` 返回正常 JSON。

---

## 二、Spread AI 双侧配置（MCP 服务 + LACP 客户端设置，密钥通过 `--secrets-file` 注入）

LACP 启用时必须在 Spread AI 完成两处配置，缺一不可（无论路径 A / B / C 均一致，以下命令统一复用 `--session-file <session>`）。**如使用现有远端或手工填入的 LACP API Key，严禁把明文 Key 写进对话消息或直接硬编码进 JSON Payload；若已执行 `secret init --template lacp` 并由用户填好保存，按下方占位符方式注入并自动清理**：

### 1. 注册 `lacp` MCP 服务（供 Agent 主动调用 `lacp_discover` / `lacp_send_message` / `lacp_query_status`）
将 `<LACP_MCP_URL>` 替换为实际地址（例如云端 `https://lacp.example.com/mcp` 或本机 `http://127.0.0.1:12589/mcp`）；若 LACP Registry 启用了 API Key 鉴权，在 `transport.headers` 中写 `"Authorization": "Bearer {{secret:api_key}}"`：
```json
{
  "service_id": "lacp",
  "name": "LACP 跨实例协作",
  "description": "跨进程/跨设备 Agent 实例发现、发信与状态查询",
  "enabled": true,
  "group": "collaboration",
  "lifecycle_mode": "persistent",
  "max_concurrent_calls": 16,
  "call_queue_timeout_seconds": 30.0,
  "transport": {
    "type": "streamable-http",
    "url": "<LACP_MCP_URL>",
    "headers": {
      "Authorization": "Bearer {{secret:api_key}}"
    }
  }
}
```
> 注意：第一次执行先**不要**加 `--delete-secrets-file`，因为紧接着第 2 步配置客户端还需要同一份 `<lacp_secret>`；可以加 `--delete-file` 清理该 JSON Payload。
```bash
node scripts/manage-config.mjs mcp create --file <lacp-mcp.json> --secrets-file <lacp_secret> --delete-file --session-file <session>
node scripts/manage-config.mjs mcp connect --id lacp --session-file <session>
node scripts/manage-config.mjs mcp test --id lacp --session-file <session>
node scripts/manage-config.mjs mcp tools --id lacp --session-file <session>
```

### 2. 配置 Spread AI LACP 客户端（供本机接收远程消息并上报注册）
准备 Payload（将 `<LACP_REGISTRY_URL>` 替换为实际地址，如 `https://lacp.example.com` 或 `http://127.0.0.1:12589`；`enabled: true` 时 `registry_url` 和 `api_key` 均必须非空，`api_key` 使用 `"{{secret:api_key}}"` 占位符）：
```json
{
  "enabled": true,
  "registry_url": "<LACP_REGISTRY_URL>",
  "api_key": "{{secret:api_key}}"
}
```
保存并热重载 LACP 客户端，同时在本步**一并自动销毁 `<lacp_secret>` 与临时 JSON**，随后验证 WebSocket 连接状态：
```bash
node scripts/manage-config.mjs lacp-settings update --file <lacp-settings.json> --secrets-file <lacp_secret> --delete-secrets-file --delete-file --session-file <session>
node scripts/manage-config.mjs lacp-status get --session-file <session>
```
**验收标准**：`mcp test --id lacp` 返回 `success === true`，且 `lacp-status get` 返回 `enabled === true` 与 `connected === true`。
