# 会话消息 conversation_message

## 边界
- 不负责：执行循环与工具派发（→ agent_execution）、问题生命周期整理（→ focus_context）
- 负责：统一消息模型与多协议编解码、会话持久化、前端展示气泡（chat_bubble）持久化

## 关键概念
- UniMessage：统一消息模型；user/tool 为纯通用 POJO，assistant 额外携带 providerExtras[provider].raw 平台原始层。
- UniPart：消息内容块，取值为 text、image、pdf、thinking、tool_use、tool_result；image/pdf 通过 resource_id 引用文件资源。
- Conversation：messages 是唯一真相源，正常执行只追加；问题整理可按单元整体替换消息，配置时间线锚点所在单元受保护。
- provider_state：按 API 协议格式保存各平台会话态，如 Claude 缓存断点、OpenAI prompt_cache_key、Gemini cached_content。
- 配置时间线：提示词与工具组件切换事件；historical 事件携带冻结快照，最多一个 active 事件；仅 OpenAI Responses 消费。
- Instructions 快照：首次解析 Agent 提示词时冻结的稳定前缀，会话全生命周期不可变。
- 待补工具结果：assistant 已发出工具调用但尚未写入 tool_result 时的暂存记录。
- Chat Bubble：前端展示气泡，按 scene_id 归属并独立于 LLM 会话；role 含 user、agent、local_agent、remote_agent、system。

## 状态流转
气泡：sending →(后端受理) accepted →(流式输出) streaming →(输出完成) completed；任一阶段失败 → failed。
气泡交互：none →(需要用户回应) pending →(用户选择或回复) answered。

## 需求约束
- CONVERSATION_MESSAGE-01 配置时间线中提示词与工具各自最多一个 active 事件；历史事件内容必须冻结。
- CONVERSATION_MESSAGE-02 前端历史气泡不得从通信流事件回放或 LLM 会话反推；同一 scene 内 sort_order 必须递增。
