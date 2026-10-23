# 会话消息 conversation_message · 技术设计

## 会话持久化
- 方案：SQLite `conversations.db` 保存会话归属、派生状态、配置时间线与待补工具结果；当前消息按 `messages/{task_id}/{conversation_id}.jsonl` 存储。
- 不变量：messages 是会话唯一真相源；`append_message` 是唯一新增入口，同时维护派生 state。
- 不变量：问题整理按单元整体替换消息时，配置时间线锚点所在单元不得删除（依据 CONVERSATION_MESSAGE-01）。

## 多协议编解码
- 方案：每种 api_format 静态注册一个 ProviderAdapter，负责响应归一化、历史渲染、可选的会话态更新与预检。
- 不变量：assistant 消息同协议渲染必须回灌 providerExtras.raw；跨协议渲染仅限使用公共 content[] 降级。
- 不变量：user/tool 消息不得携带 source_provider 或 provider_extras。
- 禁止：ProviderAdapter 不得处理 model、temperature、max_tokens、reasoning effort 等请求参数。

## 配置时间线
- 方案：Agent 首轮向会话写入提示词与工具各一个 active 事件；历史事件携带冻结快照，active 事件在同次请求中实时解析。
- 不变量：提示词与工具时间线各自最多一个 active 事件；event_id 在两条时间线间不得重复。
- 不变量：历史事件必须携带 snapshot，active 事件必须与 current 解析结果的 event_id、definition_id 一致。
- 禁止：非 OpenAI Responses 协议不得消费配置时间线。

## 中断修复与前端气泡
- 方案：tool_result 未落库时按 conversation_id + assistant_message_index + tool_use_ref 暂存；执行启动时把缺失结果聚合补齐。
- 不变量：Chat Bubble 以 scene_id 为主归属，sort_order 在 Scene 内递增；前端传入 bubble_id 时按该 ID 幂等写入。
- 禁止：前端历史气泡不得从通信流事件回放或 LLM 会话反推（依据 CONVERSATION_MESSAGE-02）。
