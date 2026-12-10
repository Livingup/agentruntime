# 阿里云 OSS、Skills 根目录、MCP 与 LACP 配置及实测指南

> 多步连续操作请先执行 `auth login` 并统一复用 `--session-file <session>`（单条命令也可用 `--login-file <auth>`）。

---

## 一、阿里云 OSS 对象存储配置与实测

### 1.1 业务作用与“非必选”原则
- **作用**：活跃会话中向多模态 LLM（或经 LACP 跨设备向远程 Agent）发送图片/PDF 时，Runtime 会先将附件上传至用户自己的阿里云 OSS，在支持的情况下用公网 URL 替代大体积 Base64 内联请求体，从而显著减少请求体体积与首 Token 延迟；且当关联会话全部结束后，Runtime 会自动清理云端 OSS 对象（保留本地缓存供历史聊天记录预览）。
- **非必选原则**：不配置 OSS 依然可以通过本地 Base64 正常对话图片与 PDF。若用户暂无 OSS 或不想配置，直接跳过即可。
- **地域选择铁律（极重要）**：如果用户配置的 LLM 服务商位于中国大陆以外（例如 OpenAI 官方、Anthropic、Google Gemini 或境外中转站），**阿里云 OSS Bucket 必须选择境外可访问的地域（强烈推荐中国香港 `cn-hongkong`，Endpoint 为 `https://oss-cn-hongkong.aliyuncs.com`）**；否则海外 LLM 服务端拉取中国大陆内网/跨境受限 Bucket URL 会频繁超时或失败。

### 1.2 配置字段与接口操作
> OSS 的 Endpoint、Region、Bucket、Public Base URL 均为用户自有资产，**不存在通用内置值**。

1. 查看当前 OSS 配置（AK/SK 仅返回 `*_configured` 布尔值，绝不回显明文）：
   ```bash
   node scripts/manage-config.mjs object-storage get --session-file <session>
   ```
2. 保存 OSS 配置（参考 `examples/object-storage-settings.json`）：
   - `gateway_provider`: 固定 `"aliyun_oss"`
   - `object_storage_region`: 如 `"cn-hongkong"`
   - `object_storage_endpoint`: 如 `"https://oss-cn-hongkong.aliyuncs.com"`
   - `object_storage_bucket_name`: 用户自己的 Bucket 名称
   - `object_storage_public_base_url`: 公网访问前缀（通常为 `https://<bucket>.oss-<region>.aliyuncs.com/<prefix>`）
   - `object_storage_object_key_prefix`: 默认 `"agent-runtime/file-resource"`
   - `object_storage_access_key_id` / `object_storage_access_key_secret`: RAM 子账号 AccessKey（仅更新其他字段时可省略不覆盖；**新增/修改 AK/SK 时严禁让用户发进聊天框**，先跑 `secret init --template oss` 让用户填好保存，在 JSON Payload 中填 `"{{secret:access_key_id}}"` 与 `"{{secret:access_key_secret}}"`，提交时传 `--secrets-file <oss_secret> --delete-secrets-file --delete-file`）
   - `connect_timeout_seconds`: 建议不低于 `120`
   - `replace_base64_with_url`: 默认 `true`
   ```bash
   node scripts/manage-config.mjs object-storage update --file <oss.json> --secrets-file <oss_secret> --delete-secrets-file --delete-file --session-file <session>
   ```

### 1.3 轻量连通性实测（必须执行）
```bash
node scripts/manage-config.mjs object-storage test --session-file <session>
```
脚本会自动上传一张 1×1 像素透明测试 PNG 到 Runtime `/api/file-resources`，检查 `object_storage_status === "succeeded"` 且成功生成 `object_storage_url`，随后自动调用 `DELETE /api/file-resources/{id}` 清理测试对象与档案：
- `oss_auth_error`：AccessKey ID/Secret 错误或 RAM 权限不足（需 `AliyunOSSFullAccess` 或对应 Bucket 读写/删权限）。
- `oss_bucket_error`：Bucket 名称、Region 或 Endpoint 不匹配，或 Bucket ACL/防盗链拦截。
- `oss_network_error` / `oss_upload_timeout`：本机到该 Endpoint 网络不通或超时。

---

## 二、Skills 根目录与分组配置

### 2.1 查询、修改根目录与刷新验证
1. 查询当前生效的 `skills_dir`：
   ```bash
   node scripts/manage-config.mjs skill-settings get --session-file <session>
   ```
2. 修改 `skills_dir`（参考 `examples/skill-settings.json`）：
   ```bash
   node scripts/manage-config.mjs skill-settings update --file <skill-settings.json> --session-file <session>
   ```
3. 强制重新扫描并列出已发现 Skill：
   ```bash
   node scripts/manage-config.mjs skill refresh --session-file <session>
   node scripts/manage-config.mjs skill list --session-file <session>
   ```
4. 按需设置 Skill 分组（分组独立保存在本机 YAML，不改 `SKILL.md`）：
   ```bash
   # payload: {"group": "coding"}
   node scripts/manage-config.mjs skill-group update --id <skill_id> --file <group.json> --session-file <session>
   ```

---

## 三、MCP 服务配置与完整探测闭环

### 3.1 服务定义字段规范
- `service_id`：3~64 位小写字母、数字、`-` 或 `_`，首尾必须为小写字母或数字（如 `codebase-rag`、`lacp`）。
- `transport`（二选一）：
  - `streamable-http`：`{"type": "streamable-http", "url": "http://127.0.0.1:19090/mcp", "headers": {}}`（参考 `examples/mcp-service-http.json`）
  - `stdio`：`{"type": "stdio", "command": "node", "args": ["..."], "env": {}}`（参考 `examples/mcp-service-stdio.json`）
- `lifecycle_mode`：`"persistent"`（启动预热常驻，默认）或 `"on_demand"`（按需拉起 + 空闲 `idle_timeout_seconds` 秒自动回收）。
- **敏感字段掩码规则**：`mcp get` 默认把 `env`/`headers` 中含 `authorization`/`api-key`/`token`/`secret`/`password`/`key` 的值掩码为 `********`；新增（`create`）严禁提交 `********`；更新（`update`）若保持未改动的敏感字段为 `********`，后端会自动保留旧值。

### 3.2 创建/更新与四步连通性验证
1. 创建服务：`node scripts/manage-config.mjs mcp create --file <mcp.json> --session-file <session>`
   （更新已有服务：`mcp update --id <service_id> --file <patch.json> --session-file <session>`；启停：`mcp enable --id <id> --session-file <session>` / `mcp disable --id <id> --session-file <session>`）
2. 手动建连（若尚未连接）：`node scripts/manage-config.mjs mcp connect --id <service_id> --session-file <session>`
3. **测试连接**：`node scripts/manage-config.mjs mcp test --id <service_id> --session-file <session>`
   核验 `success === true` 且 `supports_tools === true`。
4. **拉取真实工具名清单（创建 Agent 前必查）**：
   `node scripts/manage-config.mjs mcp tools --id <service_id> --session-file <session>`
   `node scripts/manage-config.mjs mcp inspect --id <service_id> --session-file <session>`
   创建 Agent 定义时的 `mcp_tools[].tool_ids` 必须以 `mcp tools` 返回的真实工具名为准。

---

## 四、LACP 注册中心客户端设置与状态核验

LACP 跨设备/跨实例协作需要**两处配合**（如果用户跳过 LACP，两处均不配置）：
1. **`lacp` MCP 服务**：供本地 Agent 主动调用 `lacp_discover`、`lacp_send_message`、`lacp_query_status`。
2. **Runtime LACP 客户端设置（`lacp-settings`）**：供本机 Runtime 通过 WebSocket 连接 LACP 注册中心，接收远程入站消息并上报状态。

常用命令：
- 查看当前设置与连接状态：
  ```bash
  node scripts/manage-config.mjs lacp-settings get --session-file <session>
  node scripts/manage-config.mjs lacp-status get --session-file <session>
  ```
- 保存并热重载 LACP 客户端（参考 `examples/lacp-settings.json`）：
  - 注意：`enabled: true` 时，`registry_url` 和 `api_key` 均**必须非空**（若 LACP Registry 本地未强制校验 key，也需与 Registry 配置一致或按服务要求填入非空 key；如由用户输入已有远端 Key，务必通过 `secret init --template lacp` + `{{secret:api_key}}` + `--secrets-file` 注入，严禁在聊天消息收取明文）。
  ```bash
  node scripts/manage-config.mjs lacp-settings update --file <lacp-settings.json> --secrets-file <lacp_secret> --delete-secrets-file --delete-file --session-file <session>
  ```
- 核验结果：再次运行 `lacp-status get`，确认 `connected === true` 且 `last_error` 为空。
