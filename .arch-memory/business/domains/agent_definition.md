# Agent 定义 agent_definition

## 边界
- 不负责：定义的运行时解释与执行（→ agent_execution）、MCP 工具 schema 的发现与连接（→ mcp）

## 关键概念
- Agent 定义：描述一类 Agent 的静态能力边界，以 agent_id 为全局唯一标识。
- 系统提示词片段：text 与 template_id 二选一，运行时按数组顺序拼接。
- MCP 工具绑定：只记录 service_id 与允许的 tool_ids，不保存远程工具 schema。
- 子 Agent 授权：available_sub_agent_ids 限定该 Agent 可调度的子 Agent 定义。
- LLM 策略授权：default_llm_policy_group_id 必须属于 allowed_llm_policy_group_ids。
- 提示词片段（PromptSnippet）：按唯一 name 复用的文本资产，可归入 category。
- 内置后台 Agent：builtin_background_agent 标记运行时内部 Agent，区别于用户可选 Agent。
- 持久化后端：默认 YAML 文件；cloud_user_config 的 PostgreSQL 开启时切换到数据库仓储。

## 状态流转
Agent 定义：启用 ⇄(enable/disable) 禁用；禁用仅保留 disabled 标记，不删除定义。
提示词片段正文编辑：单次请求内全部 search_lines 校验通过后一次性写入，任一命中数不为 1 则整体失败。

## 需求约束
- AGENT_DEFINITION-01 agent_id 全局唯一，仅限字母、数字、下划线、中划线，长度不超过 64，且不得使用 Windows 保留文件名。
- AGENT_DEFINITION-02 系统提示词片段必须且仅限填写 text 或 template_id 之一。
- AGENT_DEFINITION-03 本地工具、MCP 工具、Skill、子 Agent 与允许策略组 ID 在同一 Agent 定义内不得重复；可用子 Agent 不得包含自身。
- AGENT_DEFINITION-04 默认 LLM 执行策略组必须包含在允许策略组列表中。
- AGENT_DEFINITION-05 禁用 Agent 定义必须保留且可恢复，不得被创建子 Agent 时选用。
- AGENT_DEFINITION-06 提示词片段 name 全局唯一；正文编辑必须按连续行唯一匹配，任一编辑失败时整批不得写入。
- AGENT_DEFINITION-07 提示词正文编辑提供 expected_text_sha256 时，版本不一致必须拒绝写入。
- AGENT_DEFINITION-08 Agent 定义文件名必须与 YAML 内 agent_id 一致。
- AGENT_DEFINITION-09 Agent 定义只保存 MCP 服务与工具 ID，不得保存远程工具 schema。
