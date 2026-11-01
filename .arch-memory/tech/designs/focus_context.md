# focus_context · 技术设计

## 扁平问题生命周期与分段
- 方案：系统维护唯一当前焦点 `current_problem_id` 与挂起池 `shelved_problems`（字典格式：`problem_id` → `{title, last_conclusion, shelved_at}`），不设父子问题树形嵌套；遇到前置问题或打断时，必须先单独调用 `resolve(problem_id, outcome="shelved", conclusion=...)` 闭合当前段，再调用 `focus` 开启新问题或恢复挂起问题。
- 方案：`focus` 开启新问题时必须传 `title`（`problem_id` 传 null）；恢复已挂起问题时必须传 `problem_id`（`title` 传 null）。当前有活跃问题时再次调用 focus 直接返回 `FOCUS_ALREADY_OPEN` 错误并提示先 resolve 挂起。
- 方案：消息列表中每个 `[focus .. resolve]` 严格构成线性连续的独立 segment，分配唯一 `segment_id`；恢复同一问题重新开启新段与新基线，历史段保留在原位置。
- 方案：`FocusProblemDto` 包含 `conclusion_history`，记录问题此前历次阶段性闭合（shelved）的结论列表，在多次恢复处理后为模型与前端提供完整工作记忆。
- 方案：`focus` 与 `resolve` 注册为 lifecycle 类工具，由引擎在主循环独占调度拦截，严禁与其他工具并发。

## 工具入列规范化与置顶 tools 全集
- 方案：进入 `Conversation.messages` 的 34 个主会话工具（`focus`、`resolve`、4 个拓扑沟通工具、28 个业务工具）均在请求参数声明必填 `call_id`；28 个业务工具均在请求参数声明必填 `type`（read / write / lacp_send_message）；除生命周期工具外均强制绑定当前 open 的 `current_problem_id`。
- 方案：LLM 返回后在入列落库前调用 `normalize_assistant_message_for_enqueue`：对固定读/写工具强制补正 `type`，对 `call_id` 进行查重和递增消歧（如 `c1_2`）；合规调用完整保留原始 `raw` 报文，仅在实际发生字段修正时置 `raw=None`。
- 方案：工具结果由 `projection.py` 在多协议请求投影装配时统一追加 `【工具结果 message_id=... call_id=...】` 头部。
- 方案：会话顶层声明 42 个工具全集（37 个主会话工具 + 5 个系统压缩辅助工具），保证主会话与旁路分支（T0/T1/T2）共享字节级完全相同的 tools Schema 前缀以 100% 命中 Prompt Cache。
- 方案：5 个压缩辅助工具注册为 `category="system"`, `group="context_compaction_internal"`, `public=True`，在系统工具管理页面公开可见；普通业务 Agent 的默认权限 `defaults` 排除 `INNER_BRAIN_TOOL_NAMES`，并通过 `_execute_single_tool_use` 硬拦截业务 Agent 误调。

## T0 父系历史提取
- 方案：创建子 Agent 实例时，若父系历史消息估算 >= 20k tokens，由 `T0ContextExtractorRunner` 基于父 Agent 历史前缀异步启动 `context_extractor` 旁路分支，跟随当前 Agent 的模型策略，调用 `submit_extracted_context` 提炼任务背景 Markdown 与多模态资源 ID，输出单条明文 `CompactionMessage` 替换父系历史；< 20k tokens 时原样继承。

## T1 闭合段读写压缩
- 方案：`file_modify` 在实际写入成功后通过内部钩子 `record_file_modify_diff` 记录首次基线与最新累计 unified diff（缓存键为 `会话/Agent + segment_id + 规范化路径`，不另存哈希、不重叠计算）。
- 方案：`resolve` 闭合段时冻结该段净 diff 缓存并按文件判定可归并性（本段成功修改 ≥2 次，或 1 次但净 diff 更小）；若存在候选读记录，基于截至 resolve 单元的不可变前缀启动 `context_read_extractor` 旁路分支，提交 `submit_read_extraction`（skip / replace）。
- 方案：若本段无候选读，走快速通道直接写压缩；若读提取 skip，原读记录不动，仅替换可归并的写记录；若 replace，删除候选读过程与可归并成功写调用及结果，Runtime 将核心读摘要与冻结净 diff 合成一条段首 `CompactionMessage`，在下一合法轮次边界一次原子应用。

## T2 高水位全局历史编辑
- 方案：通过 `context_usage_tokens` 获取最近真实 usage 叠加新增消息估算；业务请求前当上下文总用量 >= 350k tokens 时，主会话进入阻塞等待，先调用 `wait_for_conversation_jobs` 等待在途 T1 完成并合入，再根据开销投影复核；若仍 >= 350k tokens 则启动 `T2CompactorRunner`（`context_compactor` 旁路分支）。
- 方案：`T2StagingEditor` 在独立副本上串行执行 `edit_work`、`edit_communication`、`finish_compaction`；支持已终结问题整删/精确删、多对一归并（`compact_calls`）、单条工作消息替换（`replace_message`）、继承背景整体替换/删除；沟通消息独立 delete/replace，不随问题工作连带删除；未释放子 Agent 创建记录硬保护，已释放子 Agent 仅在对话完全无用全删时才允许成对删除其创建与释放。
- 方案：最多 30 轮有界循环；通过 `append_t2_edit_log` 在 `sqlite_focus_context_repository` 中逐轮记录请求、参数、结果与最终提交摘要的审计链。
- 方案：T2 发起 LLM 请求时使用 `purpose="t2_context_compaction"`，并发布 `tool.call.completed` / `failed` 事件，供前端 Execution Monitor 识别并渲染独立的压缩块；提交后发布 `compaction_started` / `compaction_failed` 事件，解除主会话阻塞，并即时更新 `last_context_usage`。
- 方案：统一 AssistantMessage 规则：原本不含工具调用的纯文本/纯思考 AssistantMessage 在 T1 与 T2 压缩中一律统一自动删除。

## 接口与推送
- 方案：`GET /api/agent-runtime/tasks/{task_id}/agents/{agent_instance_id}/focus` 返回 `problems` 列表，每项包含 `problem_id`、`title`、`state`、`outcome`、`conclusion`、`conclusion_history`、`compaction`、`tokens_before`、`tokens_after`。
- 方案：`agent.focus.updated`（payload 包含 `task_id`、`agent_instance_id`、`conversation_id`、`problem_id`、`change`）在状态或压缩变更时广播通知前端刷新。
