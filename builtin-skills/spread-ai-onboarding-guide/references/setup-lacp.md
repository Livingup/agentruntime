# `lacp` 部署、启动与双侧接入指南（可妥协跳过）

LACP（Local Agent Communication Protocol Registry）是用于**跨进程、跨应用或跨设备 Agent 发现与点对点消息路由**的中心服务。
- 若用户暂不需要跨应用/跨设备 Agent 协作，**本步骤完全可以妥协跳过**；跳过时不要在 Spread AI 中配置 `lacp` MCP 或开启 LACP 客户端，也**不要**在 `task-orchestrator` / `problem-worker` 的 `mcp_tools` 中挂载 `lacp`。

---

## 一、下载、构建与启动 Registry（需先征求用户同意再执行）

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
   复制 `lacp.registry.example.json` 为 `lacp.registry.json`。默认配置：
   - `listen_host`: `"127.0.0.1"`
   - `listen_port`: `12589`
   - `ws_path`: `"/ws"`
   - `mcp_path`: `"/mcp"`
   - `auth`: 如需鉴权，设置 `auth.required: true` 并配置 `auth.api_keys`；即使本地运行 `auth.required: false`，Spread AI 客户端设置开启时也要求填写非空 `api_key`（可约定一个本地密钥或填入注册中心签发的 Key）。
5. **启动与健康检查**：
   - 启动：`npm start`（或 `node dist/index.js --config ./lacp.registry.json`，Windows 亦可用 `.\start-lacp.ps1` / `start-lacp.bat`）。
   - 验证端口：检查 `http://127.0.0.1:12589/health` 与 `http://127.0.0.1:12589/.well-known/lacp` 返回正常 JSON。

---

## 二、Spread AI 双侧配置（MCP 服务 + LACP 客户端设置）

LACP 启用时必须在 Spread AI 完成两处配置，缺一不可：

### 1. 注册 `lacp` MCP 服务（供 Agent 主动调用 `lacp_discover` / `lacp_send_message` / `lacp_query_status`）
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
    "url": "http://127.0.0.1:12589/mcp",
    "headers": {}
  }
}
```
> 若 LACP Registry 启用了 API Key 鉴权，需按 Registry 要求在 `transport.headers` 中配置 `Authorization: Bearer <API_KEY>`。
```bash
node scripts/manage-config.mjs mcp create --file <lacp-mcp.json> --login-file <auth>
node scripts/manage-config.mjs mcp connect --id lacp --login-file <auth>
node scripts/manage-config.mjs mcp test --id lacp --login-file <auth>
node scripts/manage-config.mjs mcp tools --id lacp --login-file <auth>
```

### 2. 配置 Spread AI LACP 客户端（供本机 Runtime 接收远程消息并上报注册）
准备 Payload（`enabled: true` 时 `registry_url` 和 `api_key` 均必须非空）：
```json
{
  "enabled": true,
  "registry_url": "http://127.0.0.1:12589",
  "api_key": "<LACP_API_KEY>"
}
```
保存并验证 WebSocket 连接状态：
```bash
node scripts/manage-config.mjs lacp-settings update --file <lacp-settings.json> --login-file <auth>
node scripts/manage-config.mjs lacp-status get --login-file <auth>
```
**验收标准**：`mcp test --id lacp` 返回 `success === true`，且 `lacp-status get` 返回 `enabled === true` 与 `connected === true`。
