# LLM 调用 llm

## 边界
- 不负责：会话上下文与消息存储（→ conversation_message）、调用时机与循环编排（→ agent_execution）

## 关键概念
- 模型元数据：模型型号能力（上下文窗口、输入模态、思考配置等），与供应商定义分离。
- 供应商定义：服务商级 api_base_url、API Key、custom_headers 与重试策略。
- 模型接入项（binding）：服务商下的具体模型绑定，可覆盖服务商级 base URL、API Key 与请求参数。
- 执行策略组：有序候选项与“不支持输入模态”策略，候选项由 provider_id + model_binding_id 组成。
- 解析快照：服务商默认值、接入项覆盖与模型元数据合并后的单次请求稳定配置。
- 托管 Codex：走 Codex OAuth 凭据与 Codex SDK 协议，不读取 API Key。
- 请求留痕：按 llm_request_id 保存每次上游尝试，敏感 header、query、body 字段脱敏。

## 状态流转
候选请求：发送 →(可重试错误且未产生输出) 同 Key 按退避重试 → 下一 Key → 下一策略候选；产生部分输出或不可重试错误时直接结束。
请求：started →(流式事件) response.started →(完整响应) response.completed；失败 → request.failed；用户中断 → request.cancelled。

## 需求约束
- LLM-01 执行策略组至少包含一个候选项；禁用策略组与无启用候选的策略组不得用于发起请求。
- LLM-02 可重试错误必须先同 API Key 重试，再切换下一 Key；已产生部分输出后失败时，不得重试或切换候选，必须直接失败。
- LLM-03 只有服务不可用错误允许切换到下一策略候选；其他错误必须直接失败。
- LLM-04 用户中断必须取消当前上游 LLM 请求，且不得把不完整响应写入会话。
- LLM-05 托管 Codex 必须使用 Codex OAuth 凭据，不得读取或回退到 API Key。
- LLM-06 请求留痕中的 Authorization、API Key、Cookie 等敏感信息不得以明文保存。
- LLM-07 模型元数据被任一模型接入项引用时不得删除。
- LLM-08 不支持输入模态时必须按策略组的 degrade 或 skip_candidate 处理；skip_candidate 不得向该候选发请求。
- LLM-09 托管 Codex 的 OAuth 凭据与账号状态必须由本机 Codex SDK 存储独占，Runtime 不得复制、导出或另行持久化凭据。
- LLM-10 模型接入项声明支持 OpenAI Responses 云端上下文压缩（support_openai_responses_compact）时，其 API 协议仅限 openai_responses。
- LLM-11 执行策略组开启 OpenAI Responses 云端上下文压缩（enable_openai_responses_compact）仅限在创建时选择，创建后必须保持只读，不得修改。
- LLM-12 开启 OpenAI Responses 云端上下文压缩的执行策略组，仅限绑定已标记支持该特性的候选模型。
