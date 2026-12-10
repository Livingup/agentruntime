# LLM、图片生成与网络工具配置及实测指南

> 本文档说明 Spread AI 三套紧密相关但边界分明的能力配置与轻量连通性实测方法。所有操作均通过 `node scripts/manage-config.mjs` 调用 Runtime REST API，严禁直写数据库。多步连续操作请先执行 `auth login` 并统一复用 `--session-file <session>`（单条命令也可用 `--login-file <auth>`）。

---

## 一、主 LLM 三层配置与轻量测试

### 1.1 三层结构与配置顺序
1. **查支持枚举**：
   ```bash
   node scripts/manage-config.mjs llm-metadata get --session-file <session>
   ```
   返回当前支持的 `api_formats`（含 `openai_responses`、`openai_chat_completions`、`anthropic_messages`、`gemini_generate_content`、`zhipu_chat_completions`）、`input_modalities` 与 `unsupported_input_modality_strategies`。
2. **创建/更新模型元数据 (`llm-model`)**：
   参考 `examples/llm-model.json`，命令：
   ```bash
   node scripts/manage-config.mjs llm-model create --id <model_id> --file <model.json> --session-file <session>
   ```
3. **创建/更新服务商及模型接入项 (`llm-provider`)**：
   参考 `examples/llm-provider.json`（支持 `api_keys` 多 Key 轮换、`retry` 策略、`models` 接入项数组）。
   > [!IMPORTANT]
   > - 如需用户提供新服务商的 API Key：**严禁在聊天消息收取明文，也严禁 `file_read` 用户填写的文件**！先执行 `node scripts/manage-config.mjs secret init --template provider-key` 让用户填写保存，在 Payload JSON 中将 `key` 字段设为 `"{{secret:api_key}}"`，再执行时追加 `--secrets-file <secret_file> --delete-secrets-file --delete-file`。
   > - `llm-provider create/update`（`PUT`）会整体覆盖该服务商定义；若仅新增单个模型接入项而不覆盖已有接入项，可用 `--sub-path models` 走 `POST /api/llm-registry/providers/{id}/models`，或先 `llm-provider get --id <id>` 合并后再写回。
   ```bash
   node scripts/manage-config.mjs llm-provider create --id <provider_id> --file <provider.json> --secrets-file <secret_file> --delete-secrets-file --delete-file --session-file <session>
   ```
4. **创建/更新执行策略组 (`llm-policy`)**：
   参考 `examples/llm-policy.json`，将 `provider_id + model_binding_id` 编入 `candidates`：
   ```bash
   node scripts/manage-config.mjs llm-policy create --id <policy_id> --file <policy.json> --session-file <session>
   ```

### 1.2 轻量连通性测试（必须执行）
配置完策略组后，**不要假设可用**，立即执行一次轻量探活：
```bash
node scripts/manage-config.mjs llm-policy test --id <policy_id> --session-file <session>
```
返回字段示例：
- `success`: `true` / `false`
- `provider_id`, `model_binding_id`, `model_id`, `model_alias`, `api_format`, `candidate_index`, `latency_ms`
- `reply_preview`: 成功时的简短回复预览
- `error_type`, `error_message`: 失败时的脱敏诊断原因

> [!CAUTION]
> **密钥安全**：`llm-policy resolved` 会回显明文 API Key，**禁止回贴完整 JSON**；而 `llm-policy test` 返回结果不含任何 API Key，可直接据此向用户反馈排查结论（401 Key 失效/权限不足、404 Base URL 或 `model_alias` 错误、429 频控/余额不足、超时或代理故障）。

---

## 二、统一图片生成工具配置（`generate_image`）

### 2.1 核心约束：只支持 GPT 生图，且与主 LLM 密钥隔离
Spread AI 图片生成使用**独立的图片专用 Registry**（`image-model`、`image-provider`、`image-policy`、`image-settings`），仅支持两类协议：

| 方式 | `api_format` | 模型元数据来源 | 何时选用 |
| :--- | :--- | :--- | :--- |
| **方式 A：直连生图模型** | `openai_images_generations` | 需在 `image-model` 创建 `gpt-image-*`（`group="image_generation"`, `supports_tool_calling=false`, `supported_input_modalities=["text","image"]`） | 服务商直接提供 `/images/generations` 与 `/images/edits` 端点；**无需通用 LLM 对话模型** |
| **方式 B：GPT 内置生图工具** | `openai_responses` | **直接只读复用主 LLM Registry 中已配好的 `gpt*`（非 `gpt-image-*`）模型元数据**，**禁止在 `image-model` 重复创建** | 服务商通过 OpenAI Responses 协议内置 `image_generation` 工具生图 |

### 2.2 两种方式的完整配置流

#### 方式 A：直连生图模型（`openai_images_generations`）
1. `image-model create --id gpt-image-2.6-flare --file examples/image-model.json --session-file <session>`
2. `image-provider create --id <img_provider_id> --file <img_provider.json> --session-file <session>`（参考 `examples/image-provider.json`）
3. `image-policy create --id <img_policy_id> --file <img_policy.json> --session-file <session>`（注意 `unsupported_input_modality_strategy` 必须设为 `"skip_candidate"`）
4. `image-settings update --file <img_settings.json> --session-file <session>`（`{"llm_policy_group_id": "<img_policy_id>"}`）

#### 方式 B：通过 GPT 模型内置生图工具（`openai_responses`）
1. **查可复用的 `gpt*` 顶层模型**：
   ```bash
   node scripts/manage-config.mjs image-responses-models get --session-file <session>
   ```
   若用户前面已在主 LLM 中配置了 `gpt*` 模型，这里会直接列出该 `model_id`，**无需在 `image-model` 重复配置**；若列表为空，先用 `llm-model create` 补一条通用 `gpt*` 模型元数据。
2. **创建图片专用服务商 (`image-provider`)**：
   - 虽然模型元数据复用主 LLM，但图片专用服务商（Base URL、API Key、接入项）仍需保存在 `image-provider`（若用户与主 LLM 共用同一家 OpenAI/中转服务商，向导可征询后沿用同源 Base URL 与 API Key，省去用户重复查找）。
   - 接入项中 `api_format` 设为 `"openai_responses"`，`model_id` 填第 1 步选定的 `gpt*` ID，`model_alias` 填服务商侧模型名；`custom_request_params` 可传入 JSON 字符串指定内置生图子模型，例如：
     `"{\"image_generation_tool\": {\"model\": \"gpt-image-2.6-flare\"}}"`（省略时后端默认使用 `gpt-image-2.6-flare`）。
3. **创建策略 (`image-policy`) 并绑定生图设置 (`image-settings`)**：
   - `unsupported_input_modality_strategy` 同样设为 `"skip_candidate"`。
   - 用 `image-settings update` 绑定该策略 ID。

### 2.3 轻量生图实测（必须执行）
```bash
node scripts/manage-config.mjs image-settings test --session-file <session>
```
后端会用当前生效的生图策略生成一张最小测试图并自动清理临时产生的测试资源（`resource_cleaned: true`）。根据 `success`、`api_format`、`error_type` 和 `error_message` 向用户反馈真实结果。

---

## 三、网络搜索工具配置（`web_search` / `read_url_context`）

### 3.1 设计机制
- 网络搜索工具采用**「官方内置联网搜索协议列表 + 用户确认并显式绑定服务商模型」**机制：系统不自动扫描或猜测第三方服务商是否支持联网，仅按选定官方协议允许的 `api_format` 过滤待选项。
- 后端当前支持的官方内置联网协议共 **5 种**（字段 `protocol_id`）：
  1. `openai_responses` — OpenAI 官方内置联网搜索（允许 `openai_responses`）
  2. `deepseek_web_tools` — DeepSeek 官方独立搜索接口（直接调用 `POST /v1/tools/search` 与 `POST /v1/tools/fetch`，复用服务商 `api_base_url` 与 `api_keys`，允许 `openai_chat_completions` / `openai_responses` / `anthropic_messages`）
  3. `zhipu_chat_completions` — 智谱官方内置联网搜索（允许 `zhipu_chat_completions`）
  4. `gemini_generate_content` — Gemini 官方内置联网搜索（允许 `gemini_generate_content`）
  5. `anthropic_messages` — Anthropic 官方内置联网搜索（允许 `anthropic_messages`）
- 每次查看现状：`node scripts/manage-config.mjs web-tools get --session-file <session>` 会返回当前 `candidates`、`status`（`ok` / `unset` / `missing` / `invalid`）、`supported_protocols` 与 `supported_api_formats`。

### 3.2 配置与轻量实测
1. 让用户确认其支持某项官方联网协议（`protocol_id`），从 `llm-provider list` / `llm-provider get --id <pid>` 中按该协议允许的 `api_format` 过滤出 `(provider_id, model_binding_id)`；
2. 构造 `web-tools-settings.json`（参考 `examples/web-tools-settings.json`，建议显式带上 `"protocol_id"`）并提交：
   ```bash
   node scripts/manage-config.mjs web-tools update --file <web_settings.json> --session-file <session>
   ```
3. **执行轻量联网实测**：
   ```bash
   node scripts/manage-config.mjs web-tools test --session-file <session>
   ```
   若上游中转站屏蔽了原生联网工具（如 Responses `web_search` tool 或 Gemini Google Search grounding），测试会返回真实报错（如 `400` 不支持的 tool type 或无结果），此时应如实告知用户更换支持的候选接入项或跳过网络工具。
