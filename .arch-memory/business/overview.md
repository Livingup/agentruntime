# 业务总览

## 领域清单
| 域 | 类型 | 职责 | 文件 |
|---|---|---|---|
| auth | 支撑 | 访问本机 Runtime 的本地账号、登录会话与认证判定 | domains/auth.md |
| communication | 支撑 | 业务无关的逻辑通信流、消息持久化与 SSE 推送 | domains/communication.md |
| focus_context | 支撑 | 业务 Agent 用 focus/resolve 声明当前问题，问题结束后由后台内脑精简其过程消息并在轮次边界写回会话 | domains/focus_context.md |

## 域间关系
- communication → auth：同步，通信流 SSE 按 COMMUNICATION-01 复核登录会话
- focus_context → communication：事件，问题打开、关闭与整理状态变化时发布 agent.focus.updated
- focus_context → conversation_message（未登记为域的模块）：同步，focus_state 随会话 save 写入；快照与写回读写会话消息；消息日志由 conversation_message 维护
- focus_context → llm_client（未登记为域的模块）：同步，内脑发起 LLM 请求
- agent 执行引擎（未登记为域的模块）→ focus_context：同步，加载会话时 reconcile、轮次开始写回 Patch、拦截 focus/resolve、工具执行前校验 problem_id 引用、工具批次保存后创建整理 Job
- tool（未登记为域的模块）→ focus_context：声明，工具请求模型继承 ProblemScopedToolRequest 声明必填 problem_id
