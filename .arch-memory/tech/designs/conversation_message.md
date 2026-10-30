# 会话消息 conversation_message · 技术设计

## 会话持久化
- 方案：SQLite 保存会话身份、定义引用、派生状态与待补工具结果，JSONL 保存活动消息；展示气泡采用独立存储。
- 不变量：messages 是会话唯一真相源；`append_message` 是唯一新增入口，同时维护派生 state。
- 不变量：通用系统提示词模板、Agent 定义与 Tool Schema 仅持久化 ID 引用，禁止在数据库或 JSONL 消息中持久化快照正文。

## 多协议投影与动态解析
- 方案：anthropic_messages、gemini_generate_content、openai_responses、codex_responses、openai_chat_completions、zhipu_chat_completions 共用消息投影与工具轮次配对；目标协议的工具引用映射与消息事实分离。
- 方案：用户、系统、本地 Agent 与远端 Agent 的来源信封在投影时生成；Agent 定义按目标协议投影为 developer 或带角色标记的 user 消息。
- 方案：目标协议无法原生承载的媒体采用资源文本引用；原生压缩密文按来源协议回放，含明文的压缩摘要支持公共语义投影。
- 不变量：OpenAI Responses 协议禁止在 developer 消息中使用 additional_tools，必须使用顶级 instructions + 顶级 tools 列表，Agent 允许调用的工具白名单在 AgentDefinitionMessage 的系统段落中声明。
- 不变量：assistant 消息同协议渲染必须回灌 provider_extra.raw；跨协议渲染仅限使用公共 text、thinking 与 tool_calls 降级重投影。
- 不变量：user、tool、agent 角色消息不得携带 source_provider 或 provider_extra。
- 禁止：统一会话对象不做历史版本兼容探测与回退；格式不兼容数据直接按异常报错或由用户清理。

## 工具结果配对与前端气泡
- 方案：待补工具结果按所属 assistant 轮次暂存，执行启动时配对补齐未闭合调用。
- 不变量：Chat Bubble 以 scene_id 为主归属，sort_order 在 Scene 内递增；前端传入 bubble_id 时按该 ID 幂等写入。
- 禁止：前端历史气泡不得从通信流事件回放或 LLM 会话反推（依据 CONVERSATION_MESSAGE-02）。

## 格式升级
- 方案：会话格式升级采用独立运维入口；Runtime 初始化只建表，不自动迁移存量结构。clean 重建底层会话并解除实例会话绑定，保留前端展示气泡；alter 仅补齐表结构，不转换消息格式。

## 上下文 Token 估算
- 方案：上下文 Token 估算优先采用 tiktoken o200k_base 编码器（4096 字符分块安全编码并放行特殊 token 规避正则回溯退化）；环境缺失或异常时平滑回退字符比例估算。
- 不变量：估算异常绝不得抛出中断业务，必须回退启发式估算保障链路可用。
