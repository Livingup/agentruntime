# 会话消息 conversation_message

## 边界
- 不负责：执行循环与工具派发（→ agent_execution）、问题生命周期整理（→ focus_context）
- 负责：8 类统一消息模型与多协议编解码、请求时动态定义解析与多协议投影、会话持久化、前端展示气泡（chat_bubble）持久化

## 关键概念
- 统一消息模型：由 8 类不可变消息构成（UserMessage、SystemMessage、AgentDefinitionMessage、LocalAgentMessage、RemoteAgentMessage、AssistantMessage、ToolMessage、CompactionMessage）。
- MediaPart：多模态内容块，支持 image 与 pdf，包含 resource_id、detail 或 source。
- Conversation：messages 是唯一真相源，正常执行只追加；通用系统提示词模板通过 general_system_prompt_template_id 引用，可用工具通过 tool_ids 引用，角色通过 AgentDefinitionMessage.agent_definition_id 引用，无任何冻结快照或配置时间线。
- RequestDefinitionResolver：请求时根据目标大模型协议及各 ID 动态组装最新系统提示词、角色提示词及 Tool Schema，实现权限热更新与跨平台协议自适应。
- 待补工具结果：assistant 已发出工具调用但尚未写入 tool_result 时的暂存记录，启动或中断恢复时配对补齐。
- Chat Bubble：前端展示气泡，按 scene_id 归属并独立于 LLM 会话；role 含 user、agent、local_agent、remote_agent、system。

## 状态流转
气泡：sending →(后端受理) accepted →(流式输出) streaming →(输出完成) completed；任一阶段失败 → failed。
气泡交互：none →(需要用户回应) pending →(用户选择或回复) answered。

## 需求约束
- CONVERSATION_MESSAGE-01 会话通用系统提示词模板、角色 Agent 定义及可用工具必须通过 ID 引用，禁止在消息或会话中快照冻结正文与 Schema；向目标 LLM 发送请求时按目标协议实时解析最新定义，权限修改即时生效；会话对象不做历史格式兼容。
- CONVERSATION_MESSAGE-02 前端历史气泡不得从通信流事件回放或 LLM 会话反推；同一 scene 内 sort_order 必须递增。
