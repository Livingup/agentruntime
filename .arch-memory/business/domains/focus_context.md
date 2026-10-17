# 焦点上下文整理 focus_context

## 边界
- 负责：问题生命周期、problem_id 声明与引用校验、工具保留级别、单元切分与归属、快照、内脑、Patch 与写回、协议终检、故障对账、内脑模型选择、/focus 视图与 agent.focus.updated 事件
- 不负责：Agent 循环与调用时机（→ agent 执行引擎）、消息持久化与消息日志（→ conversation_message）、LLM 调用（→ llm_client）、问题驱动工作方式的提示词（→ AgentDefinition 挂载的提示词模板）

## 关键概念
- 问题：业务 Agent 声明的当前关注点，大小相当于待办清单中的一项，含 problem_id、title、parent_id、state、outcome、compaction；problem_id 为 focus 时分配的 UUID，旧会话中已有的 P 号照常识别
- 问题作用域工具：请求模型继承 ProblemScopedToolRequest、声明必填 problem_id 的工具，范围见 FOCUS_CONTEXT-03
- 单元：轮次单元 = 带工具调用的 assistant + 紧随其后的 tool 消息；文本单元 = 不带工具调用的 assistant；用户单元 = 一条 user 消息；单元 id 取首条消息的 message_id
- 用户单元：所有非 tool 的 user 消息，含本地 Agent 专线消息、LACP 消息、子 Agent 边界消息、旧 Task Note 快照消息
- 任务级内容：不归属任何可整理问题的单元，范围见 FOCUS_CONTEXT-04；子 Agent 继承段里的问题不在本会话问题表中
- 块：单元内可编辑的最小片段，调用记为 mN.k，文本记为 mN.tK
- 保留级别：工具调用的可整理程度，分 locked / call_locked / free，规则见 FOCUS_CONTEXT-07
- 快照：内脑整理时的输入，创建后不可变
- 内脑：后台 LLM Worker，基于快照编辑草稿，产出 Patch
- Patch：单元 id → 新单元或 drop 的映射，由业务循环在轮次边界写回

## 状态流转
问题：open →(resolve) closed；closed 是终态
compaction：none →(resolve) pending →(Job 开始) running →(写回成功) applied
compaction：pending / running →(内脑失败、复核失败或终检失败) failed
Job：queued →(子问题 Job 均到终态) running →(内脑提交) ready →(写回) applied
Job：running →(失败) failed / aborted；running →(重启) queued，重启超过 2 次 → failed

## 需求约束
- FOCUS_CONTEXT-01 问题仅限业务 Agent 用 focus 打开、用 resolve 关闭；系统不得自动打开或关闭问题。
- FOCUS_CONTEXT-02 focus/resolve 必须单独占一次 LLM 返回；违反时不得执行，返回 FOCUS_CALL_MUST_BE_ALONE，同一返回中的其他调用照常执行。
- FOCUS_CONTEXT-03 business 类工具、协作类 system 工具与 message_user 的请求模型必须声明必填的 problem_id；pause_task、end_task、fail_task、focus、resolve 与内脑工具不得声明；problem_id 不存在或问题已结束时，该调用按参数校验失败处理，不得执行工具。
- FOCUS_CONTEXT-04 以下内容一律按任务级处理，不得压缩：未填 problem_id 的调用、混合轮次、不在本会话问题表中的问题。
- FOCUS_CONTEXT-05 仅限已 closed 的问题可以整理；整理的唯一触发是 resolve。
- FOCUS_CONTEXT-06 内脑不得写业务会话；业务会话仅限业务循环在轮次边界写回。
- FOCUS_CONTEXT-07 locked 调用不得删除，其结果不得编辑；call_locked 调用不得删除；用户单元不得删除或编辑；未登记的工具一律为 call_locked。
- FOCUS_CONTEXT-08 内脑一次整理最多 30 次 LLM 请求。
- FOCUS_CONTEXT-09 复核失败、终检失败或内脑失败时，问题保持原文并置为 failed，不得部分写回。
- FOCUS_CONTEXT-10 父问题的 Job 必须等它已结束的子问题的 Job 全部到终态后才能开始。
- FOCUS_CONTEXT-11 含最后一条 assistant 消息的单元必须推迟写回；配置时间线锚点所在的单元不得整体删除。
- FOCUS_CONTEXT-12 消息日志只追加，同一 message_id 只记录首次原文；save 时日志追加必须在替换消息文件之前完成。
- FOCUS_CONTEXT-13 Task Note 的 PG 16 张表及数据、SQLite conversation_state 的 task_note_tracking 与 task_note_tracking_version 两列及数据不得删除、清空或改写（用户需要可回退到 Task Note 的 git 版本）。
- FOCUS_CONTEXT-14 内脑模型：/settings 中设置了策略组时取该策略首个候选，否则取业务实例执行策略的首个候选。
- FOCUS_CONTEXT-15 判断 Patch 是否已写回以 applied_patches 为准；applied_patches 缺失时，按 result_hashes 与 unit_hashes 判定未写回 / 已写回 / 失败三种状态；不得重复写回，也不得把已写回的 Patch 误判为失败。
- FOCUS_CONTEXT-16 子会话的问题生命周期只认继承边界之后的消息；继承段一律按任务级处理。
- FOCUS_CONTEXT-17 新代码只读取 context_compression.archive_data_dir，仅用于旧日志统计与清理、legacy 配置迁移；不得删除或改写 YAML 中的 context_compression section。
- FOCUS_CONTEXT-18 问题驱动工作方式的提示词不得硬编码进业务 Agent 系统提示词，仅限由用户在 AgentDefinition 上挂载提示词模板注入。
