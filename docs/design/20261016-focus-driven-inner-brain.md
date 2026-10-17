# 20261016-focus-driven-inner-brain

## 0. 元信息
- 仓库：agentruntime master @ 762c941d74d2118915873f9b0b8b1164f783edda
- 仓库：agent-frontend master @ f308e8a
- 设计阶段：事实观察（Scout 召回 5 份源码报告）→ 后端设计 → 前端设计。跳过 UI 设计，用户原话：“UI就不用了，快速的让前端展示问题列表就行了吧。后面有问题再让uI设计参与！我想快速的看下效果”
- 设计档位：后端 重设计；前端 标准设计
- 用户确认记录：
  - 后端设计（第 3–5 节）：用户原话“通过”。崩溃后写回三态识别、子会话继承边界、单元内 tool 引用唯一、legacy_context_archive_dir 四项落地适配：用户原话“通过”。
  - problem_id 声明式必填与引用校验、问题驱动提示词模板注入、问题 ID 用 UUID、replace_result 结构校验、focus 粒度描述：用户直接指示（见第 1 节），不经后端设计师；代码经用户确认，原话“所有的修改都通过”。
  - 前端设计（第 6 节）：用户原话“通过”。
- 约束编号：agentruntime:FOCUS_CONTEXT-01~18；agent-frontend:FOCUS_CONTEXT-01~06
- 代码状态：已在两仓工作区实施，未提交

## 1. 需求原文
- “我就是想试试问题驱动的agent模式，想人脑那样能自动跟随当前关注的问题，自动过滤不重要的信息”
- “只出一份能落到代码的设计（设计文档 + 架构记忆）在当前agentruntime 的现状上修改进行重新设计，之前的task note那一套过时了。你可以理解为重新设计上下文自动整理”
- “对了，注意task note 表和数据先都别删除。我到时时候需要看下新版的效果，如果效果不好我可能会回退到当前的 task note git版本。所以先不要把表给删除了。”
- “UI就不用了，快速的让前端展示问题列表就行了吧。后面有问题再让uI设计参与！我想快速的看下效果”
- “字段是加在发给 LLM 的 schema 上!!!不要这个改！！！tool 的 schema 是程序扫描解析出来的，需要遵循声明式定义，约束像 Java 注解那样声明必填。”；“message_user 必填problem_id”
- LLM 填了不存在或已关闭的问题 ID 时，按参数校验不通过处理，直接跳过工具执行，返回执行失败
- 假设所有 LLM 都支持历史里出现未声明工具；“问题驱动”提示词不要硬编码进业务 Agent，用户已建好“问题驱动”提示词模板，自己挂到业务 Agent 上注入
- “现在不需要管后端设计了，你先修复代码的问题”；“新文本里的路径、数字、标识符都能在原文中找到”是语义约束，只能靠提示词让 LLM 自己把控，程序无法保证
- “问题id就用uuid吧”
- “有点像todo规划一个待办事项一个问题。警惕走向另一种极端，会不会变成一个工具调用一个focus啊”；“改 focus 工具描述”
- 参考设计：G:\project\agent\docs\context-compression\focus-driven-agent-inner-brain-design.md

## 3. 业务架构

== 零、结论 ==
- 新增 focus_context 模块，取代 Task Note。
- 业务 Agent 用 focus / resolve 声明当前正在解决的问题。
- 问题 resolve 之后，后台内脑把这个问题的过程消息整理成精简版；到下一个轮次边界，由业务循环按消息单元写回会话。
- 80k 增量触发、观察者、Note 快照替换、压缩门禁全部下线。
- Task Note 的 PG 16 张表和 SQLite tracking 两列连同数据全部保留，不删、不清、不改写。旧代码只从当前版本删除，git 回退即可恢复，回退后旧版本仍能正常读写。

== 一、整体流程 ==
业务 Agent 循环（会话的唯一写入方）
1. 轮次开始：drain 用户消息。
2. 写回：按创建顺序取本会话 ready 的 Patch → 复核哈希 → 按单元替换或删除 → 嵌套移动 → 协议终检 → 保存一次会话（消息 + focus_state）→ Patch/Job 标为 applied → 发布 agent.focus.updated。
3. 请求业务 LLM：业务工具、协作工具与 message_user 的 schema 含必填 problem_id，由请求模型声明、扫描生成。
4. 执行工具：focus/resolve 由引擎处理，不进分发器，且必须单独调用；其他带 problem_id 的调用先校验它指向进行中的问题，不通过则按参数校验失败返回、不执行。
5. 保存 tool 消息；focus/resolve 改动的 focus_state 随这次保存写入。
6. resolve 成功 → 创建 Job(queued) → 调度器 kick。

内脑 Worker（后台 asyncio，进程内）
- 依赖检查：子问题的 Job 全部到终态。
- 生成快照，Job=running。
- 内脑 LLM 循环，最多 30 次请求，可用工具：remove / excerpt / replace_result / write_digest / undo；每步重建单元并校验，最后做 commit 校验。
- 成功：Patch=ready、Job=ready，等下一个轮次边界写回。
- 任何失败：Job=failed 或 aborted，问题保持原文。

== 二、业务架构 ==
域：focus_context（焦点上下文整理，新增），取代 task_note 域；task_note 域整体废止。
边界：
- 负责：问题生命周期、problem_id 声明与引用校验、工具保留级别、单元切分与归属、快照、内脑、Patch 与写回、协议终检、故障对账、内脑模型选择、/focus 视图与 agent.focus.updated 事件。
- 不负责：Agent 循环与调用时机（→ agent 执行引擎）、消息持久化与消息日志（→ conversation_message）、LLM 调用（→ llm_client）、问题驱动工作方式的提示词（→ 用户在 AgentDefinition 上挂载的提示词模板）。
关键概念：
- 问题：problem_id（focus 时分配的 UUID）、title、parent_id、state、outcome、compaction。问题的大小相当于待办清单中的一项：有明确结论或成果，通常要连续多次工具调用；不是整个任务目标，也不是一次工具调用的动作。
- 问题作用域工具：请求模型继承 ProblemScopedToolRequest、声明必填 problem_id 的工具，即 business 类工具、协作类 system 工具与 message_user；pause_task、end_task、fail_task、focus、resolve 与内脑工具不在其内。
- 单元：
  - 轮次单元 = 带工具调用的 assistant + 紧随其后的 tool 消息
  - 文本单元 = 不带工具调用的 assistant
  - 用户单元 = 一条 user 消息
  - 单元 id 取首条消息的 message_id
- 块：调用 mN.k、文本 mN.tK。
- 保留级别：locked / call_locked / free。
- 快照：创建后不可变。
- Patch：单元 id → 新单元，或 drop。
状态流转：
- 问题：open →(resolve) closed；closed 是终态。
- compaction：none →(resolve) pending →(Job 开始) running →(写回成功) applied；任一环节失败 → failed。
- Job：queued → running → ready → applied；也可以进入 failed 或 aborted。
相对参考设计的适配：
- problem_id 保存在会话中 tool_use.input 内，不另加字段。
- 所有非 tool 的 user 消息都视为锁定的用户单元，包括本地 Agent 专线消息、LACP 消息、子 Agent 边界消息、旧 Task Note 快照消息。
- 子会话用 focus_state.inherited_until_message_id 标记继承边界；边界及之前的单元按任务级处理，不压缩；继承段里的问题不在本会话问题表中。
- problem_id 由 focus 分配 UUID，不从会话内容推算，与继承段不会冲突；旧会话中已有的 P 号照常识别。
- 问题驱动工作方式的提示词不内置，由用户在 AgentDefinition 上挂载提示词模板注入；假设所有 LLM 都支持历史中出现未声明的工具。

## 4. 接口契约

- 新增 GET /api/agent-runtime/tasks/{task_id}/agents/{agent_instance_id}/focus?offset=0&limit=200（limit 最大 500）
  - 200 返回：{task_id, agent_instance_id, conversation_id:string|null, session_version:int, total:int, problems:[...]}。
  - problems 每项：{problem_id, title, parent_id:string|null, state:"open"|"closed", outcome:"solved"|"unsolvable"|"obsolete"|null, compaction:"none"|"pending"|"running"|"applied"|"failed", tokens_before:int|null, tokens_after:int|null, error:string|null}，按创建顺序排列。
  - 实例还没有会话时，problems 为空数组。
  - 错误：404，detail 含 AGENT_INSTANCE_NOT_FOUND；503，detail 含 FOCUS_CONTEXT_STORAGE_UNAVAILABLE。
- 新增事件 agent.focus.updated
  - payload：{task_id, agent_instance_id, conversation_id, problem_id, session_version, change:"focused"|"resolved"|"compaction_started"|"compaction_applied"|"compaction_failed"}。
  - 发往 stream-scene-{scene_id}，没有 scene 时发往 stream-agent-task-{task_id}。
  - 语义：/focus 已过期，需要重新拉取。
- GET/PUT /api/context-compression/settings：路径和字段不变；enabled 恒为 true；llm_policy_group_id 改为“内脑模型策略组”，并开始生效。
- 新增 GET /api/context-compression/inner-brain-prompt：200 返回 {prompt_text:string, prompt_version:string}。
- 下线：
  - 路由删除，请求返回 404：GET …/note、GET /api/context-compression/observer-prompt。
  - 不再发布：task_note.updated、agent.task_note.context_swapped。
业务工具契约：
- focus(title:string 1~200, parent_id?:string) → “已设定焦点 {problem_id}”，problem_id 为 UUID
- resolve(problem_id:string, outcome:solved|unsolvable|obsolete) → “{problem_id} 已结束”
- 错误码：FOCUS_CALL_MUST_BE_ALONE、FOCUS_PARENT_NOT_OPEN、FOCUS_PROBLEM_NOT_FOUND、FOCUS_PROBLEM_ALREADY_CLOSED
- 问题作用域工具：请求必须带 problem_id（原样填写 focus 返回的 ID）；值不存在或问题已结束时返回 error_code=ValidationError，工具不执行，错误信息列出进行中的问题 ID，没有时提示先用 focus

## 5. 后端技术架构（含代码架构）与执行清单
档位：重设计。

== 三、技术架构与代码落点 ==
- 问题表与写回状态：ConversationState 新增 focus_state（JSON），持久化到 conversation_state 新增的 focus_state 列，由 save() 与消息一起写入。内容为 problems、applied_patches、session_version、inherited_until_message_id。问题生命周期以继承边界之后的消息为准：加载会话时 reconcile 按 focus/resolve 的 tool_use.input 与结果 is_error 重算 state/outcome；applied_patches 与 compaction 只由 apply_ready_patches 修正。focus_state 为 null 的老会话按根会话处理。
- 子会话：subagent_runtime._seed_child_conversation_from_parent_prefix 在追加边界消息后设置 focus_state = {problems:[], applied_patches:[], session_version:0, inherited_until_message_id: 边界 message_id}，随子会话 create/save 写入。子 Agent 以继承段问题为 parent_id 调用 focus 返回 FOCUS_PARENT_NOT_OPEN，resolve 继承段问题返回 FOCUS_PROBLEM_NOT_FOUND。
- 消息日志：conversation_message 仓储新增只追加日志 messages_log/{task_id}/{conversation_id}.jsonl。append_message 和 save 时，对未记录过的 message_id 追加一行；同一 id 只记首次原文。save 内顺序固定为：日志追加并 fsync → JSONL replace → SQLite 提交。写回沿用原 message_id，精简后的内容不会进日志。
- Job、快照、编辑日志、Patch：新库 {data_dir}/focus_context.db，4 张表：focus_jobs、focus_snapshots、focus_edit_log、focus_patches。focus_patches 带 result_hashes（单元 id → 新单元 unit_hash 或 "drop"）。Draft 只在内存中。单进程部署，不需要租约：启动时把 running 改回 queued 并 attempt+1，超过 2 次置为 failed。
- problem_id：
  - 声明式必填：tool/tool_execution_models.py 中的请求模型基类 ProblemScopedToolRequest 声明必填 problem_id；问题作用域工具的请求模型继承它，工具 schema 由扫描请求模型生成。不在下发前改写 schema，不在执行前剥离参数。
  - 引用校验：引擎在工具执行前调用 focus_service.validate_problem_reference，problem_id 不存在或问题已结束时返回 ValidationError 结果并跳过执行。
  - 分配：focus 分配 str(uuid.uuid4())；reconcile 从 focus 成功结果“已设定焦点 <ID>”识别 ID。
- 保留级别：在 focus_context/retention_policy.py 集中登记，未登记的工具一律为 call_locked；mcp_call_tool(lacp, lacp_send_message) 为 locked。
- 写回改写规则：
  - 改写过的 assistant 消息：清空 provider_extras，去掉 ThinkingPart，回放时走公共层重建。
  - 沿用原 message_id 和 tool_use_id。
  - 配置时间线锚点所在的单元不得整体删除。
  - 含最后一条 assistant 消息的单元推迟写回。
  - 只有 pending 工具结果日志为空时才写回。
- 写回复核：本问题单元集合 = 归属本问题、且位于本问题 resolve 单元之前（含）的全部单元，只由 unit_slicer.problem_units_until_resolve 计算，供快照收集与 unit_hashes、写回复核、三态判定、嵌套移动共用；resolve 之后仍标本 problem_id 的单元保持原文与原位。对每个 ready Patch 先判定三态：
  - 未写回：集合内单元全部存在且哈希等于快照 unit_hashes → 按单元替换或删除、嵌套移动。
  - 已写回：drop 的单元都不存在，新单元哈希等于 result_hashes，Patch 未列出的单元哈希等于 unit_hashes → 不改消息，补 applied_patches，compaction 置 applied，session_version+1。
  - 其余 → 丢弃 Patch，置 failed。
  - 单元哈希只取内容、不含位置。
- 协议终检：新增 protocol_check，不通过就丢弃 Patch 并置为 failed：
  - 每个 tool_use 在紧随其后的 tool 消息中恰好有一个结果
  - 没有孤立的结果
  - 单元内 tool 引用不重复；全会话 message_id 不重复；跨轮次同名引用（如 Gemini gemini_call_{index}_{name}）合法
  - 没有空的 content
- 快照与 Draft 中块到真实对象的映射一律用 (单元 id, 单元内块序号)，不得用 tool 引用在全会话查找。
- 内脑：
  - 每个 Job 一个内存会话。
  - system 提示词是代码常量，prompt_version 取其哈希。
  - 6 个内脑工具注册为 business 类工具，group=focus_inner_brain；业务侧过滤这个 group 并拦截调用。
  - LLM 没有调用工具时追加提醒，提醒也计入 30 次。
  - replace_result 的程序校验只做结构检查（非空、短于原文）；“只复述原结果内容”由内脑提示词约束。
  - 模型：/settings 中设置了 llm_policy_group_id 时，取该策略首个候选；否则取业务实例执行策略的首个候选（顺带修复冲突 C3）。
- 引擎挂接：
  - 轮次开始、drain 之后：apply_ready_patches。
  - 工具批次保存之后：on_batch_saved。
  - _execute_tool_uses：拦截 focus/resolve，并检查是否单独调用；其他调用执行前校验 problem_id 引用。
  - 删除：压缩门禁、观察触发、替换、usage 基线重置。
  - 保留 _record_last_context_usage，供上下文用量展示使用。
- 后台任务：经 RuntimeTaskRegistry 登记，owner_type=focus_context；没有父子依赖的 Job 并行执行。
- 配置：只保留只读属性 ConfigRegistry.legacy_context_archive_dir（原始 YAML context_compression.archive_data_dir，缺省 "~/.spread-ai/context-compression"，不做 expanduser，不读其他键），仅供旧日志统计清理与 legacy 配置迁移；YAML 的 context_compression section 保留不动。
- 缓存、MQ、分库：不引入，没有依据。
- 架构基线：删除 task_note 两行，新增两行：
  - 持久化：focus_context 使用独立的 SQLite 库 focus_context.db。
  - 横切：内脑由后台 asyncio 任务承载，经 RuntimeTaskRegistry 登记；单进程部署；服务由 AgentExecutionFactory 注入引擎，不用模块级单例。

== 五、执行步骤（按顺序执行，每步验收通过后再做下一步） ==
1｜新建 conversation_message/message/message_codec.py
- 内容：把仓储中的 _part_to_dict、_dict_to_part、_message_to_json_line、_json_line_to_message 移到这里，公开为 part_to_dict、part_from_dict、message_to_dict、message_from_dict；JSON 解析时忽略未知键。
- 接线：sqlite_conversation_repository 改为从这里导入。
- 验收：现有 timeline、ID 相关测试全部通过。

2｜修改 conversation_message/message/models.py、sqlite_conversation_repository.py
- ConversationState 新增 focus_state: dict|None（含 inherited_until_message_id），删除 task_note_tracking 字段。
- _migrate_schema 增加 focus_state TEXT 列。
- _SCHEMA 保留 task_note_tracking 两列。
- 删除 get_task_note_tracking、cas_task_note_tracking（接口和实现都删）。
- 新增 _append_message_log(conv)，在 append_message 和 save 中调用；save 内必须在 _write_messages_file 之前完成并 fsync。
- 接线：_upsert_state 和读取路径带上 focus_state；INSERT 不再写 tracking 两列。
- 验收：
  - focus_state 往返一致。
  - 同一 message_id 被改写后，日志里仍是原文。
  - 模拟“JSONL 已替换、SQLite 未提交”后重新加载，日志中仍是原文。
  - 已有 tracking 列的值在 save 前后不变。

3｜新建 conversation_message/message/context_token_estimator.py
- 内容：把 gate.py 的 estimate_full_context_tokens 及其辅助函数移到这里。
- 接线：engine._record_last_context_usage 改为从这里导入。
- 验收：把 gate 测试中的全量估算用例移过来，全部通过。

4｜新建 focus_context/models.py
- 内容：frozen dataclass：Problem、FocusState、Unit、Block、Snapshot、Patch（含 result_hashes: dict[str, str]）、FocusJob；枚举取值见第 3 节。
- 接线：只被本模块引用。
- 验收：可以导入；FocusState 与 dict 互相转换的测试通过。

5｜新建 focus_context/infrastructure/sqlite_focus_context_repository.py
- 内容：SqliteFocusContextRepository 建 4 张表；focus_jobs 上 UNIQUE(conversation_id, problem_id)，并存 scene_id；focus_patches 带 result_hashes TEXT NOT NULL。
- 方法：create_job、get_runnable_jobs、update_job、save_snapshot、append_edit_log、save_patch、list_ready_patches(conversation_id)、mark_applied、requeue_running_on_startup。
- 接线：由 factory 用 data_dir 构造。
- 验收：
  - 重复 create_job 返回已有的 job。
  - 重启后被 requeue 的 Job attempt+1，超过 2 次置为 failed。

6｜新建 focus_context/retention_policy.py
- RETENTION_TABLE：
  - locked：message_user、send_agent_message、create_subagent、end_subagent、file_create、file_modify、file_delete、file_move、generate_image、image_save、focus、end_task、fail_task、pause_task。
  - free：file_read、file_read_line_slice、text_search、file_name_search、directory_explore、web_search、read_url_context、image_read、terminal_read_output、terminal_list、get_agent_status、list_subagents、mcp_get_service_detail、mcp_get_tool_detail、mcp_list_resources、mcp_read_resource。
  - 其余工具为 call_locked。
- resolve_retention(name, input)：带 lacp 覆盖规则。
- 接线：由 unit_slicer 调用。
- 验收：表中每个工具名都在本地工具注册表里；lacp 覆盖规则生效。

7｜修改 tool/tool_execution_models.py 及各工具请求模型
- 新增 ProblemScopedToolRequest(BaseToolRequest)：problem_id: str = Field(min_length=1, description="本次调用所推进的问题 ID，原样填写 focus 返回的问题 ID。")，经 agent_runtime.tool 导出。
- business 类工具、协作类 system 工具与 message_user 的请求模型改为继承它；pause_task、end_task、fail_task、focus、resolve 与内脑工具不继承。
- 接线：schema 由现有扫描链生成，不改 build_llm_tools，不在分发前剥离。
- 验收：继承的工具在 6 种格式下 schema 的 required 含 problem_id；未继承的不含。

8｜新建 focus_context/focus_tools.py
- focus、resolve 用 @tool 注册，category=lifecycle；函数体抛 RuntimeError（这两个工具由引擎处理，不会走到函数体）。
- focus 的工具描述与 title 字段描述写明问题粒度：相当于待办清单中的一项，有明确结论或成果、通常需要连续多次工具调用；不是整个任务目标，也不是一次工具调用的动作；title 写成要回答的问句或要做成的结果，不照抄用户原话。
- 不内置问题驱动提示词（FOCUS_CONTEXT-18）。
- 接线：local_tool_factory 导入 focus_tools。
- 验收：两个工具在 6 种格式下都能生成 schema。

9｜新建 focus_context/unit_slicer.py
- slice_units(messages, problems, inherited_until_message_id)：切分单元，按参考设计 5.1、4.3 计算归属；不在问题表中的问题、继承边界及之前的单元按任务级处理。
- problem_units_until_resolve(units, problem_id)：本问题单元集合的唯一计算点。
- 块编号与映射使用 (单元 id, 单元内序号)。
- unit_hash：对 message_to_dict 的规范 JSON 取 sha256。
- referenced 标注：从工具结果中取长度 ≥ 6、且含 / \ . _ : 或数字的词元；该词元在之后的 assistant 文本、思考或工具参数中出现，就打标注。
- 接线：由 snapshot_builder、patch_applier 调用。
- 验收：覆盖穿插、混合轮次、继承段、用户消息归属；继承段中的 focus/resolve 不进入本会话问题表；同名 tool 引用跨轮出现时切分正确。

10｜新建 focus_context/snapshot_builder.py
- build_snapshot：
  - ① 稳定前缀：去掉本问题的单元、ThinkingPart 和 provider_extras。
  - ②③④ 文本：按参考设计 6.4；③ 与 unit_hashes 取自 problem_units_until_resolve。
  - 记录编号映射（(单元 id, 单元内序号)）和时间线锚点。
- 接线：由 job_scheduler 调用。
- 验收：同样的输入生成同样的文本。

11｜新建 focus_context/draft_editor.py、protocol_check.py
- 6 个操作的校验和单元重建：按参考设计 6.5。
- 重建出的 assistant 消息清空 provider_extras。
- replace_result 校验：新文本非空且比原文短。
- 锚点所在单元不得 drop。
- commit 校验：按 6.7；commit 时计算 result_hashes。
- check_messages(messages) -> list[str]：tool 引用在单元内检查唯一，message_id 在全会话检查唯一。
- 接线：由内脑工具和 patch_applier 调用。
- 验收：参考设计第 8 节的示例端到端得到同样的 Patch；对锁定内容的非法操作报错；Gemini 跨轮同名引用的会话通过终检。

12｜新建 focus_context/inner_brain_prompt.py、inner_brain_binding.py、inner_brain_tools.py
- system 提示词常量（参考设计 6.6），PROMPT_VERSION 取其哈希。
- ContextVar 绑定 job 与 draft。
- 6 个 @tool，group=focus_inner_brain，category=business。
- 接线：local_tool_factory 导入；engine.build_llm_tools 过滤这个 group；_execute_single_tool_use 拦截业务侧调用。
- 验收：业务 Agent 看不到这 6 个工具，也调用不了。

13｜新建 focus_context/inner_brain_runner.py
- run(job, snapshot) → Patch | 失败原因。
- 最多 30 次 LLM 请求；没有工具调用时追加提醒。
- 到上限时，草稿能通过 commit 校验就提交，否则 aborted。
- 模型选择：按本节“三、内脑”。
- 接线：LlmRequestService、settings_repository、LLM 注册网关由 factory 注入。
- 验收：用模拟 LLM 测三种情况：正常提交、到达上限、不调用工具。

14｜新建 focus_context/job_scheduler.py
- FocusJobScheduler.kick()：启动可运行的 Job，即 queued 且子问题的 Job 都已到终态。
- 每个 Job：生成快照 → running → runner → ready / failed / aborted；整段包在 try/finally 中，结束后再 kick()，并发布 agent.focus.updated。
- recover_on_startup()。
- 接线：经 RuntimeTaskRegistry.create_task 启动（owner_type=focus_context）。
- 验收：父 Job 等子 Job 到终态才开始；出现异常时 Job 状态一定落到终态。

15｜新建 focus_context/patch_applier.py
- apply(messages, patches, state)：先判定三态（第 5 节“写回复核”）→ 未写回的复核（参考设计 7.6）→ 按单元写回（7.4）→ 嵌套移动（7.5，只移动集合内的单元）→ check_messages；不通过的 Patch 丢弃并置为 failed。
- 接线：由 focus_service 调用。
- 验收：
  - 参考设计 7.4 的穿插例子和 7.5 的嵌套例子，结果一致。
  - 模拟“消息已写回、applied_patches 未落盘”后执行 apply，消息不变，applied_patches 补齐，Patch 和 Job 置为 applied。
  - resolve 之后再出现标本问题 problem_id 的 file_read 单元，Patch 正常写回，该单元保持原文、位置不变。

16｜新建 focus_context/focus_service.py
- FocusContextService：handle_lifecycle_call(conversation, tool_use)（focus 分配 UUID）、validate_problem_reference(conversation, tool_use)、on_batch_saved(conversation, ctx)、apply_ready_patches(conversation, ctx)（一次 save 后 mark_applied）、reconcile(conversation)（只认继承边界之后的消息，不改 applied_patches 与 compaction）、get_view(...)。
- 接线：由引擎、REST、调度器调用。
- 验收：
  - 重复调用 resolve 返回 FOCUS_PROBLEM_ALREADY_CLOSED；reconcile 以消息为准修正 focus_state。
  - 子 Agent 对继承段中的问题调用 focus/resolve，分别返回 FOCUS_PARENT_NOT_OPEN 和 FOCUS_PROBLEM_NOT_FOUND。
  - problem_id 不存在或问题已结束时，validate_problem_reference 返回 ValidationError，错误信息含进行中的问题 ID 或“先用 focus”；pause_task、resolve 不校验。
  - 两次 focus 得到不同的 UUID，不受会话内容（如 P8080、P99）影响。

17｜新建 focus_context/focus_context_factory.py
- 内容：组装仓储、调度器、runner、service。
- 接线：AgentExecutionFactory 调用它，把 service 注入引擎；server lifespan 调用 recover_on_startup。
- 验收：服务能正常启动。

18｜修改 agent/agent_execution_engine.py
- 删除：压缩门禁、观察触发、替换段、_reset_context_usage_baseline、Task Note 工具拦截、Task Note 清理。
- 新增：
  - 加载会话后调用 reconcile。
  - 每轮 drain 之后调用 apply_ready_patches。
  - _execute_tool_uses：先检查 focus/resolve 是否单独调用，再交给 service 处理；其他调用执行前调用 validate_problem_reference，不通过则以该结果作为工具结果、跳过执行。
  - 工具批次保存后调用 on_batch_saved。
- 接线：由第 17 步注入。
- 验收：
  - 在引擎文件中检索 “task_note”，只剩 note_update 子态重置。
  - 端到端：focus → 读文件 → resolve → 模拟内脑 → 下一轮会话已精简。

19｜修改 agent/tool_dispatch/tool_dispatcher.py
- build_llm_tools 过滤 group=focus_inner_brain；分发器拦截业务侧对内脑工具和 focus/resolve 的直接分发；删除 task_note.updated 发布段和 TASK_NOTE_TOOL_NAMES。
- 验收：业务 Agent 看不到内脑工具；工具实现收到的请求模型含 problem_id。

20｜修改 subagent_runtime.py、subagent_tool.py、file_edit_tools.py、terminal_tool.py、lacp/bridge.py、agent/task_completion.py、local_tool_factory.py、server.py
- 删除对 task_note 的导入和调用：init_child、事实记录、task_note.updated、Note 清理、ensure_task_note_schema、task_note_tool 导入。
- subagent_runtime 在 seed 时设置 focus_state.inherited_until_message_id = 边界 message_id。
- 验收：在 src 下检索 “task_note”，只出现在 sqlite 仓储的列定义和 note_update 子态处；子会话创建后 focus_state 带边界 ID。

21｜修改 agent/north_gateway/agent_runtime_rest_adapter.py、context_compression/north_gateway/context_compression_rest_adapter.py；新建 focus_context/north_gateway/focus_context_rest_adapter.py
- 删除 /note、/observer-prompt。
- 新增 /focus（create_focus_context_router）和 /inner-brain-prompt。
- settings 的 enabled 恒为 true。
- 接线：server 挂载新路由。
- 验收：契约测试覆盖 200、404、503 和分页上限。

22｜删除代码，不删除表和数据
- 删除 src/agent_runtime/task_note/**（含 infrastructure）。
- 删除 context_compression 下的 compression_service.py、event_publisher.py、gate.py、models.py、config.py。
- 删除 config.py 中的 ContextCompressionConfig 读取：ConfigRegistry.context_compression 与 _build_context_compression_config；新增只读属性 ConfigRegistry.legacy_context_archive_dir。
- 调用点改为 legacy_context_archive_dir：server.py 两个 legacy 仓储 accessor、cloud_user_config/migration.py、logs_management/service.py；persistence_inventory.py 原本就直接读原始 YAML，不改；context_compression REST 适配器删除 config_accessor，enabled 固定为 true。
- 保留 settings_repository.py、prompt_repository.py（迁移仍在使用）；YAML 的 context_compression section 不动。
- 不执行任何 DROP 或 DELETE。
- 验收：
  - 用现有配置文件启动服务不报错。
  - 旧日志统计和迁移读到的目录与修改前一致。
  - PG 16 张表的行数、tracking 两列的值，启动前后不变。

23｜测试清理
- 删除：tests/test_task_note_*.py、test_note_context_compression_flow.py、test_conversation_task_note_tracking.py、test_context_compression_gate.py、test_context_compression_closed_loop.py。
- 其他文件中导入 task_note 的用例逐个删除。
- test_tool_schema_sanitizer 的 create_mission 用例改用 file_read。
- 修改 test_context_compression_rest_adapter。
- 验收：pytest 全部通过。

== 六、Task Note 下线与回退 ==
- PG 16 张表及数据：保留，新代码不连接、不清理。回退后：旧版启动时执行幂等 DDL，可以直接使用；切换期间结束的 Agent 的 Note 行没有被清理，只是残留，不影响新任务。
- tracking 两列及数据：保留列定义，新代码不读也不写，值停在切换那一刻。回退后：如果断点消息已被内脑删除，旧版回退到快照标题；也找不到就从第 0 条开始，对该会话重新观察一次。能正常使用，代价是多一次观察。
- 新增的 focus_state 列、focus_context.db、messages_log：回退后旧版用显式列名读写，不会读到这些新数据，不受影响。
- 被内脑改写过的消息：仍然是合法的 UniMessage，只是 tool_use.input 中多了 problem_id、provider_extras 已清空。回退后旧版可以读取，回放时走公共层重建；历史中的 focus/resolve 调用只是普通的历史记录。不受影响。
- Task Note 的代码、工具、接口、事件、配置：从代码中删除（第 22 步），git 中保留。回退：git checkout 回旧提交即可，不需要数据迁移。

== 七、约束与记忆 ==
- TASK_NOTE-01~20：全部废止，task_note 域退役；designs/task_note.md 整体废止。
  - TASK_NOTE-16 由 FOCUS_CONTEXT-10 取代。
  - TASK_NOTE-20（200 轮）由 FOCUS_CONTEXT-08 取代。
  - TASK_NOTE-19 由 FOCUS_CONTEXT-09 取代。
- 架构基线：见本节“三、技术架构与代码落点”。
- business/overview.md：领域清单为 focus_context；域间关系按第 3 节与本节。
- structure.md：域映射与节点标注按本节执行步骤中的文件。
约束（agentruntime 正式编号）：
- FOCUS_CONTEXT-01 问题仅限业务 Agent 用 focus 打开、用 resolve 关闭；系统不得自动打开或关闭问题。
- FOCUS_CONTEXT-02 focus/resolve 必须单独占一次 LLM 返回；违反时不得执行，返回 FOCUS_CALL_MUST_BE_ALONE，同一返回中的其他调用照常执行。
- FOCUS_CONTEXT-03 business 类工具、协作类 system 工具与 message_user 的请求模型必须声明必填的 problem_id；pause_task、end_task、fail_task、focus、resolve 与内脑工具不得声明；problem_id 不存在或问题已结束时，该调用按参数校验失败处理，不得执行工具。
- FOCUS_CONTEXT-04 以下内容一律按任务级处理，不得压缩：未填 problem_id 的调用、混合轮次、不在本会话问题表中的问题。
- FOCUS_CONTEXT-05 仅限已 closed 的问题可以整理；整理的唯一触发是 resolve。
- FOCUS_CONTEXT-06 内脑不得写业务会话；业务会话仅限业务循环在轮次边界写回。
- FOCUS_CONTEXT-07 locked 调用不得删除，其结果不得编辑；call_locked 调用不得删除；用户单元不得删除或编辑；未登记的工具一律为 call_locked。
- FOCUS_CONTEXT-08 内脑一次整理最多 30 次 LLM 请求。
- FOCUS_CONTEXT-09 复核失败、终检失败或内脑失败时，问题保持原文并置为 failed，不得部分写回；终检中 tool 引用只要求单元内唯一，message_id 要求全会话唯一。
- FOCUS_CONTEXT-10 父问题的 Job 必须等它已结束的子问题的 Job 全部到终态后才能开始。
- FOCUS_CONTEXT-11 含最后一条 assistant 消息的单元必须推迟写回；配置时间线锚点所在的单元不得整体删除。
- FOCUS_CONTEXT-12 消息日志只追加，同一个 message_id 只记录首次原文；save 时日志追加必须在替换消息文件之前完成。
- FOCUS_CONTEXT-13 Task Note 的 PG 16 张表及数据、tracking 两列及数据不得删除、清空或改写。
- FOCUS_CONTEXT-14 内脑模型：/settings 中设置了策略组时取该策略首个候选，否则取业务实例执行策略的首个候选。
- FOCUS_CONTEXT-15 判断 Patch 是否已写回以 applied_patches 为准；applied_patches 缺失时，按 result_hashes 与 unit_hashes 判定三种状态；不得重复写回，也不得把已写回的 Patch 误判为失败。
- FOCUS_CONTEXT-16 子会话的问题生命周期只认继承边界之后的消息；继承段一律按任务级处理。
- FOCUS_CONTEXT-17 新代码只读取 context_compression.archive_data_dir，仅用于旧日志统计与清理、legacy 配置迁移；不得删除或改写 YAML 中的 context_compression section。
- FOCUS_CONTEXT-18 问题驱动工作方式的提示词不得硬编码进业务 Agent 系统提示词，仅限由用户在 AgentDefinition 上挂载提示词模板注入。

## 6. 前端技术架构（含代码架构）与执行清单
（仓库 G:\project\agent\agent-frontend，master @ f308e8a；契约按第 4 节；problem_id 作不透明字符串使用）

任务：Task Note 前端下线，改为展示 focus_context 问题列表；设置页改为“内脑”；下线时序图和旧压缩事件的实时投影。
设计档位：标准设计。判据：新接入 /focus、/inner-brain-prompt 接口，新增模块，删除模块。
项目形态：老项目。架构基线沿用 .arch-memory/tech/overview.md，本次不改。
本次不做：
- 视觉设计
- 删除 mermaid 依赖
- 修正 context-compression 已登记的偏差（内联 query key、组件内直接写 useQuery）

### 一、关键决定
1. 前端域：新增 focus_context，对应后端 focus_context 域，覆盖问题列表代码和 features/context-compression/**。task_note 域整体删除。
2. 分页：只发一次请求，offset=0、limit=500（FOCUS_PAGE_LIMIT）。total 大于已返回条数时，在底部显示“仅显示前 N 个问题，共 M 个”。不做翻页。
3. Query key：["focus-context", taskId, agentInstanceId]。staleTime=Infinity，gcTime=10 分钟，不轮询，窗口聚焦不刷新。
4. 事件刷新：收到 agent.focus.updated 时：
   - 用户正在看该 Agent 的问题列表 Tab：按 taskId:agentId 防抖 150ms，再用 refetchType=active 重新拉取
   - 其他情况：refetchType=none，只标记失效
   - 任务结束（agent.task.completed / failed / cancelled，或结束任务会话成功）：清除全部 focus-context 缓存
5. 层级：按 parent_id 组树，深度优先排列，同级保持创建顺序。parent_id 在列表中找不到的当作根节点。每深一级缩进 12px。
6. 状态文案：
   - state=open：进行中
   - state=closed：solved 已解决，unsolvable 无法解决，obsolete 已过时，outcome 为 null 时显示已关闭
   - compaction：none 不显示，pending 待整理，running 整理中，applied 已整理，failed 整理失败
   - tokens_before 与 tokens_after 都有值时，显示“before→after tokens”
   - error 有值时用红字显示
7. Inspector 宽度：两个 Tab 都用 timeline 宽度，取消 2W 切换。
8. 设置页：
   - 文案从“观察者”改为“内脑”
   - 提示词改从 /api/context-compression/inner-brain-prompt 读取，并显示“版本：prompt_version”
   - 删除时序图子 Tab 和 MermaidViewer，不重画（80k、Note 快照、旧工具名都已失效，重画要 UI 参与）
9. 旧 context_compression.* 事件：
   - 删除实时投影入口：coordinator 分支、projector 分支、事件清单条目
   - 保留 executionProcess 与 MessageList 对已持久化旧气泡的只读渲染，避免历史会话乱码

### 二、执行步骤（工作目录 G:\project\agent\agent-frontend）

步骤 1｜新建 src/features/chat/api/focusContextApi.ts（api 层）
- FocusProblemDto 字段与契约逐字一致：
  - problem_id、title
  - parent_id: string|null
  - state: "open"|"closed"
  - outcome: "solved"|"unsolvable"|"obsolete"|null
  - compaction: "none"|"pending"|"running"|"applied"|"failed"
  - tokens_before、tokens_after: number|null
  - error: string|null
- FocusSnapshotDto：{task_id, agent_instance_id, conversation_id: string|null, session_version: number, total: number, problems: FocusProblemDto[]}
- FOCUS_PAGE_LIMIT = 500
- fetchFocusSnapshot(taskId, agentInstanceId)：用 requestJson 请求 /api/agent-runtime/tasks/{enc(taskId)}/agents/{enc(agentInstanceId)}/focus?offset=0&limit=500。problems 不是数组时按 [] 处理；total 不是数字时取 problems.length
- focusContextKeys = { all: ["focus-context"], detail: (taskId?, agentInstanceId?) => ["focus-context", taskId ?? null, agentInstanceId ?? null] }
- FocusContextErrorKind = "storage_unavailable"|"agent_not_found"|"other"
- classifyFocusContextError：HttpError 503 → storage_unavailable，404 → agent_not_found，其他 → other
- shouldRetryFocusContextQuery(failureCount, error)：
  - isRuntimeAuthInvalidError 为真：返回 false
  - agent_not_found：返回 false
  - 其他：返回 failureCount < 1
- 验收：文件存在，字段名与契约一致

步骤 2｜新建 src/features/chat/model/focusProblemView.ts（model 层；前置步骤 1）
- FocusProblemNode = { problemId, title, depth, statusText, compactionText: string|null, tokensText: string|null, errorText: string|null }。组件只依赖这个类型，不 import DTO
- FocusProblemListView = { nodes, total, hiddenCount }，hiddenCount = max(0, total − problems.length)
- buildFocusProblemListView(snapshot?)：入参为空时返回 {nodes:[], total:0, hiddenCount:0}；组树、排序、文案按关键决定 5、6
- focusContextErrorView(kind, message)：
  - storage_unavailable：“问题列表存储暂不可用”，可重试
  - agent_not_found：“Agent 实例不存在”，不可重试
  - other：“无法加载问题列表”，可重试

步骤 3｜新建 src/features/chat/model/inspectorUiStore.ts（zustand）
- InspectorTab = "timeline"|"focus"
- useInspectorUiStore：activeTab 默认 "timeline"；activeTabByAgent；setActiveTab(tab, agentInstanceId?)；getActiveTab(agentInstanceId?)。逻辑照搬 taskNoteUiStore 的同名成员
- 不包含 densityMode 和 sectionCollapsed

步骤 4｜新建 src/features/chat/hooks/useFocusContextQuery.ts（前置步骤 1）
- useFocusContextQuery(taskId, agentInstanceId)，useQuery 配置：
  - queryKey：focusContextKeys.detail
  - enabled：Boolean(taskId?.trim() && agentInstanceId)
  - staleTime: Infinity，gcTime: 10 分钟
  - refetchOnWindowFocus: false
  - retry: shouldRetryFocusContextQuery
- 返回 {...query, errorKind}
- 验收：/focus 只有这一个 useQuery 入口

步骤 5｜新建 src/features/chat/components/FocusContext/FocusProblemPanel.tsx（前置步骤 2、4）
- Props：{ taskId?: string|null, agentInstanceId: string, headerLeading?: ReactNode }
- header 沿用 TaskNotePanel 的 header 类名，放入 headerLeading；isFetching 时显示 RefreshCw 旋转图标
- 渲染分支：
  1. taskId 为空：显示“任务会期尚未开始”，不发请求
  2. isLoading 且没有数据：显示“加载中…”
  3. 出错：显示 focusContextErrorView 的内容；retryable 时显示“重试”按钮，点击调用 refetch
  4. nodes 为空：显示“当前没有问题记录”
  5. 有数据：逐行显示
     - 每行 paddingLeft = depth*12
     - 依次显示 problemId（font-mono text-[10px] text-app-muted）、title（text-xs text-app-primary）、statusText
     - compactionText、tokensText 非空时显示（text-[10px] text-app-muted）
     - errorText 非空时另起一行（text-[11px] text-rose-600）
     - hiddenCount > 0 时在底部显示“仅显示前 {nodes.length} 个问题，共 {total} 个”
- 组件内不做状态判断；不 import FocusProblemDto

步骤 6｜修改 src/features/chat/components/TimelinePane.tsx（前置步骤 3、5）
- 删除 TaskNotePanel、useTaskNoteQuery、hasTaskNoteContent、useTaskNoteUiStore 的 import，删除 TASK_NOTE_PANE_WIDTH 和 hasNoteContent；改用 useInspectorUiStore
- 第二个 Tab 的值改为 "focus"，文案改为“问题列表”
- activeTab==="focus" 且有 agentInstanceId 时，渲染 <FocusProblemPanel taskId agentInstanceId headerLeading={tabSwitcher}/>
- 宽度固定为 SIDEBAR_MONITOR_WIDTH

步骤 7｜修改 src/features/chat/model/agentEvents.ts
- KNOWN_AGENT_EVENT_TYPES：删除 "task_note.updated" 和全部 "context_compression.*"，新增 "agent.focus.updated"
- 删除 TaskNoteUpdatedPayload
- 新增 FocusUpdatedPayload = { task_id, agent_instance_id, conversation_id, problem_id, session_version: number, change: "focused"|"resolved"|"compaction_started"|"compaction_applied"|"compaction_failed" }
- 保留 ContextCompressionPayload 等类型（executionProcess 仍在用）

步骤 8｜修改 src/features/chat/runtime/chatEventCoordinator.ts（前置步骤 1、3、7）
- import 替换：taskNoteKeys → focusContextKeys；useTaskNoteUiStore → useInspectorUiStore；TaskNoteUpdatedPayload → FocusUpdatedPayload
- 删除 buildContextCompressionConversationMessage、contextCompressionEventJobId、isContextCompressionEvent 的 import
- taskNoteDebounceTimers 改名为 focusDebounceTimers；clearScene 和 clearAll 中的引用同步改名
- 第 740–741 行改为 focusContextKeys.all
- 删除第 931–937 行的 isContextCompressionEvent 分支
- 第 954 行分支改为 event.type === "agent.focus.updated"：
  - 判定改为 getActiveTab(agentInstanceId)==="focus"，且当前选中的 Agent 就是该 Agent
  - queryKey 改为 focusContextKeys.detail(eventTaskId, agentInstanceId)
  - 防抖 150ms、refetchType active/none 不变
- 验收：
  - 在看问题列表时，连续事件只触发 1 次 /focus 请求
  - 在 Timeline Tab 或看其他 Agent 时，不发请求

步骤 9｜修改其余引用（前置步骤 8）
- ChatPage.tsx：第 33 行、第 1300 行的 taskNoteKeys 改为 focusContextKeys
- conversationEventProjector.ts：
  - 删除 buildContextCompressionConversationMessage
  - 删除 projectConversationEvent 中的 isContextCompressionEvent 分支（第 223–224 行）
  - 删除失效的 import
- contextCompressionApi.ts：
  - getObserverPrompt 改为 getInnerBrainPrompt()，请求 GET /api/context-compression/inner-brain-prompt
  - ObserverPromptDetail 改为 InnerBrainPromptDetail = { prompt_text: string, prompt_version: string }
  - 注释中的“观察者”改为“内脑”
- ContextCompressionPage.tsx：
  - 删除 MERMAID_SEQUENCE_CODE、MermaidViewer、CompressionSubTabButton、SystemSpecSubTab，以及 mermaid 和失效的图标 import
  - 主 Tab 文案改为“内脑模型策略”“内脑系统提示词”；ObserverPolicyPanel 改名为 InnerBrainPolicyPanel
  - 策略说明改为“配置内脑整理已解决问题时使用的 LLM 执行策略组。”
  - 保存成功提示改为“内脑模型策略已更新。”
  - 提示词 queryKey 改为 ["context-compression","inner-brain-prompt"]，queryFn 改为 getInnerBrainPrompt；Markdown 上方显示“版本：{prompt_version}”
- 验收：src/ 与 scripts/ 下搜索 observer-prompt|getObserverPrompt|taskNote|TaskNote|task_note，没有结果

步骤 10｜删除旧代码，新建测试（前置步骤 9）
- 删除：
  - src/features/chat/api/taskNoteApi.ts
  - src/features/chat/hooks/useTaskNoteQuery.ts
  - src/features/chat/model/taskNoteView.ts、taskNoteArtifacts.ts、taskNoteUiStore.ts
  - src/features/chat/components/TaskNote/ 下全部 8 个文件
  - scripts/task-note-view.test.mjs
- 新建 scripts/focus-context-view.test.mjs（vite ssrLoadModule），至少覆盖：
  - 父子交错时的深度优先顺序与 depth
  - 孤儿节点当作根节点
  - 4 种 outcome、5 种 compaction 的文案
  - tokens 只有一侧有值时 tokensText 为 null
  - total=600、返回 500 条时 hiddenCount=100
  - 503、404、其他错误的分类与重试判定
- package.json：test:task-note 改为 "test:focus-context": "node --test scripts/focus-context-view.test.mjs"

步骤 11｜验证
- 依次运行，全部通过：
  - npm run typecheck
  - npm run build
  - npm run test:focus-context
  - test:chat-persistence
  - test:chat-agent-cache
  - test:chat-ui-isolation
  - test:runtime-auth
  - node --test scripts/chat-projection-regressions.test.mjs
- 联调：对已经 focus/resolve 过的 Agent，问题列表的层级、状态、tokens 显示正确；后台整理时，“整理中”会自动变为“已整理”

### 三、既有约束变更（前端记忆 agent-frontend/.arch-memory/，agent-frontend 正式编号）
| 原条目 | 动作 | 新内容 |
|---|---|---|
| TASK_NOTE-01 | 删除，由 FOCUS_CONTEXT-01 取代 | FOCUS_CONTEXT-01 收到 agent.focus.updated 时，问题列表仅限在用户正查看该 Agent 的问题列表 Tab 时重新请求；其他情况只标记失效，不得发请求，不得显示未读标记。 |
| TASK_NOTE-02 | 删除，由 FOCUS_CONTEXT-02 取代 | FOCUS_CONTEXT-02 问题列表不得定时轮询，不得在窗口聚焦时刷新。 |
| TASK_NOTE-03 | 删除，由 FOCUS_CONTEXT-03 取代 | FOCUS_CONTEXT-03 任务结束（agent.task.completed / failed / cancelled，或结束任务会话成功）时必须清除全部问题列表缓存。 |
| TASK_NOTE-04 | 删除，由 FOCUS_CONTEXT-04 取代 | FOCUS_CONTEXT-04 Agent 实例不存在（404）时，问题列表不得自动重试，不得提供重试入口；认证失效时不得重试。 |
| TASK_NOTE-05 | 删除，由 FOCUS_CONTEXT-05 取代 | FOCUS_CONTEXT-05 taskId 为空时，问题列表不得发请求。 |
| TASK_NOTE-06、TASK_NOTE-07 | 删除 | 产物展示、Mission 展示随 Task Note 一起下线 |
| TASK_NOTE-08 | 删除，由 FOCUS_CONTEXT-06 取代 | FOCUS_CONTEXT-06 内脑系统提示词在前端仅限只读展示。 |

领域与结构：
- 删除 task_note 域（domains/task_note.md、designs/task_note.md、structure 中的映射与节点标注）
- 新增 focus_context 域，映射以下路径：
  - src/features/chat/api/focusContextApi.ts
  - src/features/chat/hooks/useFocusContextQuery.ts
  - src/features/chat/model/focusProblemView.ts
  - src/features/chat/components/FocusContext/**
  - src/features/context-compression/**
  - scripts/focus-context-view.test.mjs
- 以下文件仍算公共代码，只标注 focus_context 相关角色：
  - chatEventCoordinator：问题列表缓存失效（FOCUS_CONTEXT-01、FOCUS_CONTEXT-03）
  - TimelinePane：问题列表 Tab 容器
  - ChatPage：FOCUS_CONTEXT-03
  - src/features/chat/model/inspectorUiStore.ts：公共代码
- 节点建议：
  - useFocusContextQuery：FOCUS_CONTEXT-02、FOCUS_CONTEXT-05
  - focusContextApi：FOCUS_CONTEXT-04
  - contextCompressionApi：FOCUS_CONTEXT-06
- 设计决策建议写入 designs/focus_context.md：
  - 关键决定 2、3：单次请求加 total 截断提示，不做翻页
  - 关键决定 7：Inspector 统一宽度
  - 关键决定 8：时序图下线不重画
  - 关键决定 9：旧 context_compression.* 只保留历史气泡的只读渲染，不再做实时投影

架构基线：不变。

已知偏差：
- 保留 context-compression 的偏差（api 在模块根目录、组件内直接写 useQuery、内联 query key）
- 删除“model/components 直接 import Note DTO”这条，相关代码已删除

## 7. 跨端施工顺序
- 后端第 21 步删除 /note 与 /observer-prompt 后，未改造的前端 Task Note Tab 与提示词页会收到 404；前端第 11 步联调依赖后端 /focus、/inner-brain-prompt、agent.focus.updated 已可用。
- 顺序：前端步骤 1–10 可按第 4 节契约与后端并行开发；后端完成后做前端步骤 11 联调；两端同批发布。

## 8. 本次不做什么
- 后端：超长任务的 token 兜底（参考设计第 10 节）、长期记忆、过度压缩统计、内脑中途断点续跑（重启后从快照重来）；不删除 Task Note 的 PG 表、tracking 列及其数据；不内置问题驱动提示词
- 前端：视觉设计（UI 设计不参与）；删除 mermaid 依赖；修正 context-compression 已登记的偏差

## 9. 架构记忆变更
### agentruntime / backend（.arch-memory/）
- business/domains/task_note.md、tech/designs/task_note.md：删除（task_note 域退役，TASK_NOTE-01~20 全部废止，编号不再复用）
- business/domains/focus_context.md：边界、关键概念（问题为待办项大小、ID 为 UUID；问题作用域工具）、状态流转与 FOCUS_CONTEXT-01~18
- tech/designs/focus_context.md：问题生命周期（声明式必填、引用校验、UUID、focus 粒度描述、提示词不内置）、工具保留级别、内脑整理（replace_result 只做结构校验）、写回、消息日志、上下文用量、Task Note 回退兼容、接口与推送 8 节
- business/overview.md：领域清单 task_note 换为 focus_context；域间关系含引擎挂接与引用校验、tool 请求模型声明必填 problem_id
- tech/overview.md：架构基线删除 task_note 两行，新增 focus_context 持久化与横切两行
- tech/structure.md：域映射 task_note 换为 focus_context；删除 task_note 节点标注；新增 focus_context 节点标注（含 tool_execution_models.py、focus_tools.py、config.py、subagent_runtime.py）
- 编号分配：FOCUS_CONTEXT-01~18

### agent-frontend / frontend（.arch-memory/）
- business/domains/task_note.md、tech/designs/task_note.md：删除（TASK_NOTE-01~08 废止）
- business/domains/focus_context.md：新增 FOCUS_CONTEXT-01~06
- tech/designs/focus_context.md：问题列表读取与刷新、内脑设置页、旧压缩事件 3 节
- business/overview.md：领域清单 task_note 换为 focus_context
- tech/structure.md：域映射与节点标注按第 6 节
- tech/overview.md：不变
- 编号分配：FOCUS_CONTEXT-01~06

### 待澄清
- 无冲突。
