# 会话消息 conversation_message · 技术设计

## 会话持久化
- 方案：SQLite `conversations.db` 保存会话聚合（general_system_prompt_template_id、tool_ids、派生状态、待补工具结果）；消息序列按 `messages/{task_id}/{conversation_id}.jsonl` 存储。
- 不变量：messages 是会话唯一真相源；`append_message` 是唯一新增入口，同时维护派生 state。
- 不变量：通用系统提示词模板、Agent 定义与 Tool Schema 仅持久化 ID 引用，禁止在数据库或 JSONL 消息中持久化快照正文。

## 多协议投影与动态解析
- 方案：请求组装时由 RequestDefinitionResolver 根据目标大模型协议（anthropic、gemini、openai_responses、openai_chat_completions、deepseek_r1_chat_completions、thinking_budget_chat_completions）实时解析模板与 Schema，经 projection 模块组装最终 payload。
- 不变量：OpenAI Responses 协议禁止在 developer 消息中使用 additional_tools，必须使用顶级 instructions + 顶级 tools 列表，Agent 允许调用的工具白名单在 AgentDefinitionMessage 的系统段落中声明。
- 不变量：assistant 消息同协议渲染必须回灌 provider_extra.raw；跨协议渲染仅限使用公共 text、thinking 与 tool_calls 降级重投影。
- 不变量：user、tool、agent 角色消息不得携带 source_provider 或 provider_extra。
- 禁止：统一会话对象不做历史版本兼容探测与回退；格式不兼容数据直接按异常报错或由用户清理。

## 工具结果配对与前端气泡
- 方案：tool_result 未落库时按 conversation_id + assistant_message_index + tool_use_ref 暂存；执行启动时把缺失结果聚合补齐。
- 不变量：Chat Bubble 以 scene_id 为主归属，sort_order 在 Scene 内递增；前端传入 bubble_id 时按该 ID 幂等写入。
- 禁止：前端历史气泡不得从通信流事件回放或 LLM 会话反推（依据 CONVERSATION_MESSAGE-02）。
