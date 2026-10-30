# Agent 执行 agent_execution

## 边界
- 不负责：Agent 静态定义与授权（→ agent_definition）、消息持久化（→ conversation_message）、LLM 请求执行（→ llm）、场景与项目身份（→ scene）

## 关键概念
- AgentTask：任务生命周期聚合根，只表达 unfinished、completed、failed 三态；每个任务只有一个根 Agent 实例。
- AgentInstance：执行载体，只有 ready、running 两态；Scene 绑定的 root 实例长期复用，同一时间只绑定一个当前 task。
- 父子关系租约：任务内 Agent 实例树边；关系作为事实保留，释放只写 released_at、release_reason、released_by_instance_id。
- 待处理用户消息队列：用户消息先入队，执行循环只在完整轮次边界按 FIFO 消费，不打断 LLM 请求或工具执行。
- loop_control：工具结果携带的循环决策 continue、pause、complete、fail；同一批工具结果按 fail > complete > pause > continue 取最终值。
- plain-text fallback：assistant 未返回工具调用时的重试策略，连续达到阈值后 Runtime 主动暂停任务。
- note_update：AgentInstance 的执行子状态，表示正在执行 Note 上下文压缩更新。

## 状态流转
Task：unfinished →(end_task 或用户确认完成) completed；unfinished →(fail_task 或用户取消) failed。
Instance：ready →(执行循环启动) running →(暂停、完成、失败或中断) ready。
父子关系：活跃租约 →(父 Agent 释放、子 Agent 结束、级联释放或 task 终态) 已释放。
暂停：pause_task(timeout>0) →(外部消息或超时先到) 恢复；pause_task(-1) →(外部消息) 恢复。

## 需求约束
- AGENT_EXECUTION-01 用户消息必须先进入待处理队列，只在完整轮次边界按 FIFO 进入会话，不得插入正在进行的 LLM 请求或工具执行。
- AGENT_EXECUTION-02 同一批工具结果仅限产生一个最终循环决策，优先级为 fail > complete > pause > continue。
- AGENT_EXECUTION-03 任务成功结束仅限由 root Agent 的 end_task 或用户“完成当前任务”入口触发；子 Agent end_task 只释放自身，不得结束任务。
- AGENT_EXECUTION-04 用户“完成当前任务”时，只要任务内仍有 running Agent、活跃执行或待处理用户消息，必须拒绝完成。
- AGENT_EXECUTION-05 每个新 task 必须使用独立的 task_id、thread_id、trace_id 与 conversation_id；Scene root Agent 只复用实例身份、Agent 定义、工作目录与 LLM 策略。
- AGENT_EXECUTION-06 任务成功完成时必须释放全部未释放的子 Agent 租约并把 Scene root 实例恢复为待命；任务进入终态时必须清理该任务的终端。
- AGENT_EXECUTION-07 用户中断时已产出的 assistant 消息必须落库；已发出的工具调用必须补齐中断结果后才能暂停。
- AGENT_EXECUTION-08 Agent 创建子 Agent 的权限由 available_sub_agent_ids 决定；协作消息仅限未释放的直接父子；释放子树中存在 running 实例时必须拒绝。
- AGENT_EXECUTION-09 场景存在非终态任务时必须复用其 root Agent 实例；否则必须复用最近一次 root Agent 实例；仅限首次 attach 创建任务与 root 实例。
- AGENT_EXECUTION-10 场景首次 attach 必须提供 fallback LLM；已存在 root Agent 实例时不得要求 fallback LLM。
- AGENT_EXECUTION-11 场景显式停止必须把未终态任务置为失败并取消其 Agent 实例；已终态任务不得受影响。
- AGENT_EXECUTION-12 Agent 实例当前会话已存在消息且绑定了开启云端上下文压缩的策略组时，禁止中途切换至未开启云端上下文压缩的策略组。
- AGENT_EXECUTION-13 绑定开启 OpenAI Responses 云端上下文压缩策略组的 Agent 实例，必须禁用并跳过后台内脑整理（Focus Context）的 Worker 压缩作业与 Patch 写回，但必须完整保留问题列表（Focus Problem）的生命周期、状态对齐与事件广播；在上下文达到压缩阈值时，必须通过倒序寻界向底层发送流内压缩请求，且保留切片必须以 assistant 开头、总 Token 不超过 30k 且最多保留尾部 10 次 LLM 请求（若末尾单一 assistant 消息及其工具结果超过 30k tokens 则全量送去压缩）。
- AGENT_EXECUTION-14 支持配置全局 OpenAI Responses 原生云端流内压缩策略组（openai_responses_compaction_policy_group_id），使云端流内压缩服务商与业务 Agent 大模型服务商解耦；压缩请求必须使用 stream=True 消费 SSE 流并实时推送 llm.request.* 事件至前端 LLM TimeLine 面板。
- AGENT_EXECUTION-15 同一 task_id 下的业务 Agent（根 Agent 及子 Agent）、后台辅助 Agent（内脑整理 Worker / Focus Context）及云端上下文压缩请求，必须统一使用 task_id 作为 OpenAI Responses 的 prompt_cache_key，最大化提升前缀上下文命中率与 GPU KV 缓存复用效率。
