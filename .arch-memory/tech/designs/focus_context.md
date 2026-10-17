# focus_context · 技术设计

## 问题生命周期
- 方案：focus/resolve 注册为 lifecycle 类工具，由引擎在 _execute_tool_uses 拦截处理，不进分发器；工具函数体不可达
- 方案：问题表、applied_patches、session_version、inherited_until_message_id 存 ConversationState.focus_state（conversation_state.focus_state 列，JSON），随 save() 与消息一起写入
- 不变量：问题生命周期以继承边界之后的消息为准，加载会话时 reconcile 按 focus/resolve 的 tool_use.input 与结果 is_error 重算 state/outcome；applied_patches 与 compaction 只由 apply_ready_patches 修正（FOCUS_CONTEXT-16）
- 方案：子会话 seed 时在追加边界消息后设置 focus_state.inherited_until_message_id = 边界 message_id，随子会话 create/save 写入；子 Agent 以继承段问题为 parent_id 返回 FOCUS_PARENT_NOT_OPEN，resolve 继承段问题返回 FOCUS_PROBLEM_NOT_FOUND；focus_state 为 null 的老会话按根会话处理
- 方案：problem_id 存于会话中 tool_use.input，不另加消息字段；必填声明写在请求模型基类 ProblemScopedToolRequest，工具 schema 由扫描请求模型生成，不在下发前改写 schema、不在执行前剥离参数（FOCUS_CONTEXT-03）
- 方案：引擎在工具执行前经 focus_service.validate_problem_reference 校验 problem_id，不通过时返回 ValidationError 结果，并在错误信息中列出进行中的问题 ID，没有时提示先用 focus（FOCUS_CONTEXT-03）
- 方案：problem_id 为 focus 时分配的 UUID，不从会话内容推算；reconcile 从 focus 成功结果“已设定焦点 <ID>”识别 ID
- 方案：focus 工具描述规定问题大小为待办清单中的一项：不得是整个任务目标，也不得只是一次工具调用的动作
- 方案：假设所有 LLM 都支持历史中出现未声明的工具；问题驱动提示词不内置（FOCUS_CONTEXT-18）

## 工具保留级别
- 方案：保留级别集中登记在 retention_policy；mcp_call_tool(lacp, lacp_send_message) 按 locked 处理
- 方案：locked 含 message_user、send_agent_message、create_subagent、end_subagent、file_create、file_modify、file_delete、file_move、generate_image、image_save、focus、end_task、fail_task、pause_task
- 方案：free 含 file_read、file_read_line_slice、text_search、file_name_search、directory_explore、web_search、read_url_context、image_read、terminal_read_output、terminal_list、get_agent_status、list_subagents、mcp_get_service_detail、mcp_get_tool_detail、mcp_list_resources、mcp_read_resource

## 内脑整理
- 方案：resolve 成功后创建 Job(queued) 并 kick 调度器；没有父子依赖的 Job 并行执行
- 方案：Job、快照、编辑日志、Patch 存独立库 focus_context.db（focus_jobs、focus_snapshots、focus_edit_log、focus_patches），focus_jobs 按 (conversation_id, problem_id) 唯一；focus_patches 带 result_hashes（单元 id → 新单元 unit_hash 或 "drop"，commit 时由 draft_editor 计算）；Draft 只在内存
- 方案：本问题单元集合 = 归属本问题且位于 resolve 单元之前（含）的单元，只由 unit_slicer.problem_units_until_resolve 计算，快照收集与 unit_hashes、写回复核、三态判定、嵌套移动共用；resolve 之后仍标本 problem_id 的单元保持原文与原位，不导致复核失败
- 方案：快照与 Draft 中块到真实对象的映射用 (单元 id, 单元内块序号)，不得用 tool 引用在全会话查找
- 方案：单进程部署不设租约；启动时 running 改回 queued 并 attempt+1，超过 2 次置为 failed；中途不续跑，重启后从快照重来
- 方案：每个 Job 一个内存会话；system 提示词是代码常量，prompt_version 取其哈希
- 方案：内脑工具为 remove / excerpt / replace_result / write_digest / undo 及提交，注册为 business 类、group=focus_inner_brain；业务侧过滤该 group 并拦截调用
- 方案：LLM 未调用工具时追加提醒，提醒计入 FOCUS_CONTEXT-08 的次数；到上限时草稿通过 commit 校验即提交，否则 aborted
- 方案：replace_result 的程序校验只做结构检查（非空、短于原文）；“只复述原结果内容”由内脑提示词约束
- 不变量：调度器从生成快照到 Job 结束整段包在 try/finally 中，Job 必须落到终态

## 写回
- 方案：轮次开始 drain 之后按创建顺序取本会话 ready 的 Patch：按 result_hashes/unit_hashes 判定三态（未写回→复核并按单元替换或删除 → 嵌套移动；已写回→不改消息、补 applied_patches；其余→failed）→ 协议终检 → save 一次 → Patch/Job 标 applied → 发布 agent.focus.updated（FOCUS_CONTEXT-15）
- 方案：改写过的 assistant 消息清空 provider_extras、去掉 ThinkingPart，回放走公共层重建；沿用原 message_id 与 tool_use_id
- 方案：协议终检：每个 tool_use 在紧随其后的 tool 消息中恰有一个结果、无孤立结果、单元内 tool 引用不重复、全会话 message_id 不重复、无空 content；跨轮次同名引用（如 Gemini gemini_call_{index}_{name}）合法；不通过按 FOCUS_CONTEXT-09 处理
- 不变量：pending 工具结果日志非空时不写回

## 消息日志
- 方案：conversation_message 仓储维护只追加日志 messages_log/{task_id}/{conversation_id}.jsonl，append_message 与 save 时对未记录过的 message_id 追加一行（FOCUS_CONTEXT-12）
- 不变量：save 内顺序固定为日志追加并 fsync → JSONL replace → SQLite 提交；写回沿用原 message_id，精简内容不会进日志

## 上下文用量
- 方案：不设压缩门禁、观察触发与上下文替换；_record_last_context_usage 只供上下文用量展示

## Task Note 回退兼容
- 方案：Task Note 代码、工具、接口、事件、配置只从代码中移除，回退靠 git checkout，不做数据迁移（FOCUS_CONTEXT-13）
- 方案：新代码不连接、不清理 Task Note PG 表；tracking 两列保留列定义，不读不写
- 方案：配置只保留只读属性 ConfigRegistry.legacy_context_archive_dir（原始 YAML context_compression.archive_data_dir，缺省 "~/.spread-ai/context-compression"，不做 expanduser），供旧日志统计清理与 legacy 配置迁移；ContextCompressionConfig 及门禁、阈值读取已删除；YAML section 保留不动（FOCUS_CONTEXT-17）

## 接口与推送
- 方案：GET /api/agent-runtime/tasks/{task_id}/agents/{agent_instance_id}/focus?offset&limit（limit 默认 200、最大 500）返回 task_id、agent_instance_id、conversation_id、session_version、total、problems；problems 项含 problem_id、title、parent_id、state、outcome、compaction、tokens_before、tokens_after、error，按创建顺序；无会话时 problems 为空；404 detail 含 AGENT_INSTANCE_NOT_FOUND，503 detail 含 FOCUS_CONTEXT_STORAGE_UNAVAILABLE
- 方案：agent.focus.updated（payload task_id、agent_instance_id、conversation_id、problem_id、session_version、change∈focused/resolved/compaction_started/compaction_applied/compaction_failed；发往 stream-scene-{scene_id}，无 scene 时 stream-agent-task-{task_id}）表示该实例 /focus 已过期
- 方案：/api/context-compression/settings 字段为 {enabled, llm_policy_group_id, updated_at}，enabled 恒为 true，llm_policy_group_id 为内脑模型策略组（FOCUS_CONTEXT-14）；GET /api/context-compression/inner-brain-prompt 返回 {prompt_text, prompt_version}
- 方案：focus 入参 title（1~200 字符）、parent_id 可选；resolve 入参 problem_id、outcome∈solved/unsolvable/obsolete；错误码 FOCUS_CALL_MUST_BE_ALONE、FOCUS_PARENT_NOT_OPEN、FOCUS_PROBLEM_NOT_FOUND、FOCUS_PROBLEM_ALREADY_CLOSED
- 方案：GET …/note、GET /api/context-compression/observer-prompt 路由不存在；task_note.updated、agent.task_note.context_swapped、context_compression.* 不发布
