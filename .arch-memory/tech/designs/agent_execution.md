# Agent 执行 agent_execution · 技术设计

## 任务与实例状态
- 方案：Task 只保留 unfinished/completed/failed 三态，Instance 只保留 ready/running 两态；读取历史状态时归一化。
- 不变量：Task 仅限从 unfinished 进入终态，任务状态不得由实例状态推导。
- 不变量：每个 Task 恰有一个根实例；非根实例恰有一个父实例，关系树单根、无环、全部可达。
- 不变量：父子关系作为事实保留，释放只写 released_at、release_reason、released_by_instance_id。

## 执行循环
- 方案：单实例单循环，轮次为 drain 用户消息 → 解析执行策略 → 构建提示词与工具 → LLM 请求 → 工具批次 → loop_control。
- 不变量：用户消息只在完整轮次边界 drain；工具批次结束后统一按 fail > complete > pause > continue 决策（依据 AGENT_EXECUTION-01、AGENT_EXECUTION-02）。
- 不变量：assistant 已落库但工具未执行时被中断，必须为该批全部 tool_use 补齐中断结果（依据 AGENT_EXECUTION-07）。
- 禁止：plain-text fallback 达到阈值后不得继续请求，必须暂停 task 与 instance。

## 完成提交
- 方案：root end_task 与用户完成入口汇入 AgentTaskCompletionCoordinator，按 scene 或 task 加进程内操作锁串行提交。
- 不变量：只有 root Agent 能完成整个 Task；子 Agent end_task 只释放自身租约并发布 agent.subagent.completed（依据 AGENT_EXECUTION-03）。
- 不变量：task 终态、Scene root 重置、子租约释放、终端清理与完成事件必须在同一临界区提交（依据 AGENT_EXECUTION-06）。
- 禁止：用户完成入口不得在存在 running 实例、活跃执行或待处理消息时执行（依据 AGENT_EXECUTION-04）。

## 暂停与中断
- 方案：pause_task 由工具结果 loop_control 触发；timeout>0 注册进程内定时唤醒，与外部消息形成双通道，timeout=-1 只等外部事件。
- 方案：用户中断取消当前 LLM 请求；已产出 assistant 消息则落库，未执行工具补齐中断结果后暂停。
- 方案：超时唤醒是进程内定时器，Runtime 重启后不恢复。

## 子 Agent 协作
- 方案：create_subagent 从父会话前缀派生独立子会话并追加父子历史边界消息；子 Agent 继承父工作目录，LLM 策略按子定义授权解析。
- 不变量：创建权限由父定义 available_sub_agent_ids 决定；协作消息仅限未释放的直接父子；释放子树存在 running 实例时必须拒绝（依据 AGENT_EXECUTION-08）。
- 不变量：释放子 Agent 必须级联释放其未释放后代。

## Scene attach 与停止
- 方案：attach 先拒绝 archived 场景；存在非终态任务时复用其 root 实例，否则复用最近 root 实例，仅首次 attach 创建任务与 root 实例（依据 AGENT_EXECUTION-09）。
- 不变量：fallback LLM 仅在首次创建路径读取，复用路径不得解析 fallback LLM（依据 AGENT_EXECUTION-10）。
- 方案：场景通信流固定为 `stream-scene-{scene_id}`，首次 attach 创建并写入场景与任务元数据，后续任务复用（依据 SCENE-08）。
- 方案：显式 stop 遍历场景下未终态任务，取消实例后把任务置为失败；已终态任务跳过（依据 AGENT_EXECUTION-11）。
- 方案：前端 detach 只关闭客户端连接，不调用 stop（依据 SCENE-06）。

## OpenAI Responses 云端上下文压缩
- 方案：当策略组开启 enable_openai_responses_compact 时，仅跳过内脑 focus_service 的后台 Worker 作业生成（ensure_jobs）、调度唤起（scheduler.kick）与本地 Patch 写回（apply_ready_patches），但严格保留会话生命周期的 reconcile 对齐与 on_batch_saved 事件发布（agent.focus.updated），保证右侧边栏问题列表及状态正常展示与流转（依据 AGENT_EXECUTION-13）。
- 方案：在发送 LLM 提示词前检测上下文 Tokens（优先读取上一轮实际 LLM usage 的 context_window_used_tokens）达到 compression_threshold 时，调用 openai_responses_compactor 进行倒序寻界切分：保留切片总 token <= 40k 且首条消息为 assistant；若最后一条 assistant 连带其工具结果超过 40k 则全量送去压缩；复用引擎统一的 self._llm_request_service.request_standard_responses 分派分支压缩请求，追加 compaction_trigger 换取 encrypted_content 密文块，构造 CompactionMessage 重装会话并原子持久化，自动享受会话路由头注入、API Key 轮换与 HTTP Trace 链路追踪（依据 AGENT_EXECUTION-13）。
- 方案：当云端压缩分支请求失败（如上游服务商未配置压缩能力账号返回 502/503 或网络异常）时，执行引擎记录 failed 实例事件并优雅降级为保持当前上下文继续执行，绝不中断正在进行的 Agent 主业务循环（依据 AGENT_EXECUTION-13）。
- 不变量：会话已有消息且当前策略开启云端压缩时，REST 切换策略接口必须前置拦截切换到未开启云端压缩的策略组（依据 AGENT_EXECUTION-12）。
- 方案：支持配置全局 OpenAI Responses 原生云端流内压缩策略组（openai_responses_compaction_policy_group_id），配置后通过 self._llm_registry_gateway.resolve_execution_policy 解析专用策略组候选模型及多 API Key 派发压缩请求，实现云端压缩服务商与业务 Agent 大模型服务商解耦；未配置时回退使用业务 Agent 自身绑定的策略组（依据 AGENT_EXECUTION-14）。
- 方案：云端流内压缩派发强制 stream=True 消费 SSE 事件并广播实时的 llm.request.started、llm.request.failed 与 llm.response.completed 事件，使前端右侧 LLM TimeLine 面板同步投影展示云端压缩过程、重试轮次与耗时（依据 AGENT_EXECUTION-14）。
- 方案：在 _send_prompt_with_policy_failover、InnerBrainRunner.run 以及 execute_openai_responses_compaction 中，默认将 render_options 中的 prompt_cache_key 统一注入为 task.task_id（或 job.task_id），使同一任务下的业务执行与后台辅助作业在 OpenAI 端共享相同的 Prompt Cache Key（依据 AGENT_EXECUTION-15）。
