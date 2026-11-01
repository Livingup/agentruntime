# 焦点上下文整理 focus_context

## 边界
- 负责：扁平单焦点问题生命周期、挂起问题池与分段管理、问题作用域工具校验（必填 `call_id`、`problem_id`、请求 `type`）、T0/T1/T2 三层递进式上下文压缩体系（T0 父会话提取、T1 闭合段异步读写压缩与净 diff、T2 350k 高水位阻塞式全局编辑）、5 个后台压缩专属工具注册与权限拦截、问题列表与结论历史（`conclusion_history`）、`agent.focus.updated` 事件与压缩审计日志。
- 不负责：OpenAI Responses 原生云端流内压缩（→ agent_execution）、消息持久化与消息日志（→ conversation_message）、LLM 底层协议与请求发送（→ llm）、提示词模板首装与变量解析（→ agent_definition）。

## 关键概念
- 扁平单焦点模型：系统维护唯一当前焦点 `current_problem_id`（同一时刻最多 1 个），不设父子问题树形嵌套；遇到前置问题、外部打断或等待异步结果时，先调用 `resolve(outcome="shelved")` 阶段性闭合当前段，再调用 `focus` 开启新问题或恢复已挂起问题。
- 挂起问题池（shelved_problems）：记录所有处于 `shelved` 状态的未完结问题（含 `problem_id`、`title`、`last_conclusion`、`shelved_at`）；恢复时移出挂起池并设为当前焦点。
- 分段（segment）：消息列表中每个 `[focus .. resolve]` 区间构成严格连续线性的独立段，分配唯一 `segment_id`；同一问题被挂起后再次恢复将开启新段与新基线。
- 结论历史（conclusion_history）：记录问题此前历次阶段性闭合（shelved）的结论列表，在多次恢复处理后为模型与前端提供完整工作记忆。
- 工具四分类与显式参数：主会话 37 个工具分为拓扑沟通（4 个）、流程控制（5 个）、固定读（18 个）、固定写（7 个）、双面性工具（3 个）；进入消息列表的 34 个主会话工具必填 `call_id`，28 个业务工具必填请求 `type`（read / write / lacp_send_message）；入列前由 Runtime 执行确定性类型补正与 `call_id` 消歧（`normalize_assistant_message_for_enqueue`）。
- 置顶 tools 全集与权限隔离：会话顶层声明 42 个工具全集（37 个主会话工具 + 5 个系统压缩辅助工具），保证主会话与旁路分支（T0/T1/T2）共享字节级完全相同的 tools Schema 前缀以 100% 命中 Prompt Cache；普通业务 Agent 默认不分配压缩工具权限，通过 `AgentDefinitionMessage` 白名单与 `_execute_single_tool_use` 硬拦截隔离。
- T0 父系历史压缩：创建子 Agent 时父系历史 >= 20k tokens 触发，旁路启动 `context_extractor` 提炼子任务背景 Markdown 并挂载多模态资源，输出单条 `CompactionMessage` 替换父系历史。
- T1 闭合段异步读写压缩：resolve 闭合时冻结 `file_modify` 累计净 diff；旁路启动 `context_read_extractor` 提取核心读信息（skip / replace），Runtime 在下一合法请求边界一次原子合成为段首一条 `CompactionMessage` 替换对应读过程与可归并写记录（本段成功修改 ≥2 次或净 diff 更小）。
- T2 高水位历史编辑：业务请求前检查用量，总 token >= 350k 时阻塞主会话，等待在途 T1 完成并合入；若仍 >= 350k 则启动 `context_compactor` 旁路分支，通过 `edit_work`、`edit_communication`、`finish_compaction` 串行编辑完整历史副本，裁剪至 200k 目标预算后原子替换整个 messages。

## 状态流转
- 问题状态：open →(resolve: outcome=shelved) shelved →(focus: 恢复) open；open →(resolve: outcome=solved/unsolvable/obsolete) closed (终态)。
- T1 compaction 状态：none →(resolve 闭合) pending →(Job 开始) running →(Patch 就绪) ready →(轮次边界合入) applied；异常时转 failed。
- T2 压缩生命周期：触发时阻塞主会话并发布 `compaction_started`；30 轮有界循环编辑并逐轮记录 `t2_edit_logs` 审计链；提交后解除阻塞，异常时发布 `compaction_failed`。

## 需求约束
- FOCUS_CONTEXT-01 问题生命周期仅限业务 Agent 显式调用 focus 开启/恢复、resolve 闭合；系统不得自动开启或关闭问题。
- FOCUS_CONTEXT-02 focus 与 resolve 必须单独占一次 LLM 返回，严禁并发其他工具；当前已有活跃问题时再次调用 focus 会被系统拦截（返回 FOCUS_ALREADY_OPEN 并提示先 resolve 挂起）。
- FOCUS_CONTEXT-03 进入 Conversation.messages 的 34 个主会话工具请求模型必须声明必填 call_id；28 个业务工具必须声明必填请求 type（read/write/lacp_send_message）；除生命周期工具外必须绑定当前 open 的 current_problem_id。
- FOCUS_CONTEXT-04 顶层 tools 必须为 42 个全集工具定义；业务 Agent 默认不分配压缩专属工具权限，通过 AgentDefinitionMessage 白名单和拦截器硬隔离。
- FOCUS_CONTEXT-05 T0 仅限在创建子 Agent 且父系历史 >= 20k tokens 时触发，提炼单条 CompactionMessage 替换父系历史；< 20k 时原样继承。
- FOCUS_CONTEXT-06 T1 在 resolve 闭合段后异步触发，独立生成读摘要与 file_modify 净 diff，原子回写段首 CompactionMessage；读 skip 不阻止写压缩。
- FOCUS_CONTEXT-07 T2 仅在全部在途 T1 落地后上下文总用量仍 >= 350k tokens 时触发；T2 运行期间主会话严格阻塞等待；目标预算为 200k tokens。
- FOCUS_CONTEXT-08 T2 允许编辑已终结问题工作、挂起问题已闭合段及继承背景；活跃未闭合段及当前焦点问题完全受保护，禁止编辑。
- FOCUS_CONTEXT-09 T2 编辑历史沟通消息独立处理，不随问题工作连带删除；未释放子 Agent 的创建与释放硬保护，已释放子 Agent 仅在对话完全无用全删时才允许连带删除其创建与释放。
- FOCUS_CONTEXT-10 纯文本/纯思考 AssistantMessage 在 T1 与 T2 压缩中一律统一自动删除。
- FOCUS_CONTEXT-11 T2 Staging 必须记录逐轮工具调用与提交摘要的审计链（t2_edit_logs）。
- FOCUS_CONTEXT-12 会话用量使用 context_usage_tokens 计算：优先使用最近一次真实 usage 叠加新增消息估算，并在 T2 替换后即时刷新。
- FOCUS_CONTEXT-13 提示词模板与内脑提示词在前端仅限只读展示。
