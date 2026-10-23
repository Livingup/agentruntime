# Agent 定义 agent_definition · 技术设计

## 定义模型
- 方案：agent_id 同时作为业务主键与 YAML 文件名；默认 YAML 仓储，cloud_user_config 的 PostgreSQL 开启时切换数据库仓储。
- 不变量：YAML 内 agent_id 必须与文件名一致（依据 AGENT_DEFINITION-08）。
- 不变量：agent_id 必须满足跨平台安全文件名规则，且不得使用 Windows 保留文件名（依据 AGENT_DEFINITION-01）。
- 不变量：系统提示词片段 text 与 template_id 必须且仅限二选一（依据 AGENT_DEFINITION-02）。
- 不变量：工具、MCP 服务、Skill、子 Agent、允许策略组 ID 在同一 Agent 定义内不得重复；可用子 Agent 不得包含自身（依据 AGENT_DEFINITION-03）。
- 不变量：默认 LLM 策略组必须属于允许策略组列表（依据 AGENT_DEFINITION-04）。
- 不变量：Agent 定义只保存 MCP service_id 与 tool_ids，不得保存远程工具 schema（依据 AGENT_DEFINITION-09）。

## 生命周期
- 方案：启用/禁用只切换 disabled；删除为物理删除，不存在时幂等通过。
- 不变量：禁用定义必须保留并可恢复，创建子 Agent 时必须拒绝禁用定义（依据 AGENT_DEFINITION-05）。

## 提示词片段
- 方案：片段以唯一 name 标识并可归入 category；正文局部编辑按 search_lines 连续行唯一匹配后一次性写入。
- 不变量：name 与 category 不得包含路径分隔符或 '..'；编辑不得改变 name 与 category。
- 不变量：任一 search_lines 命中数不为 1 时整批编辑失败，不得部分写入（依据 AGENT_DEFINITION-06）。
- 不变量：提供 expected_text_sha256 时必须与当前正文一致，不一致按版本冲突拒绝（依据 AGENT_DEFINITION-07）。
