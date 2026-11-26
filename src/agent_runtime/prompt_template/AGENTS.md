# 提示词模板服务模块（prompt_template）

## 模块职责

负责提示词可复用片段的增删改查管理。Agent 定义中的系统提示词通过 `template_id` 引用片段唯一描述名，请求时解析当前正文。

## 存储

- 启用云端 PostgreSQL 时以云端仓储为权威；非云端模式使用 `prompt_template.snippets_dir` 指定的 YAML 目录，支持子目录分类组织
- 本地 YAML 模式使用 UUID 文件名，文件名不参与业务逻辑
- 片段通过 `name` 唯一标识；本地 YAML 模式扫描目录建立 name → 文件映射
- name 重复时校验报错

## 片段文件格式

```yaml
name: 业务架构设计规则
text: |
  遵守以下架构设计规则：
  1. ...
  2. ...
```

## 核心能力

- **查询**：根据唯一描述名获取片段内容；列出所有已注册片段
- **新增**：创建片段并写入所选仓储
- **修改**：更新片段内容或描述名
- **删除**：删除所选仓储中的片段

## Agentic-ready 接入设计

核心业务逻辑只写一份，通过不同接入适配层暴露给不同调用方：

- **程序内部**：直接调用 Python API（北向网关契约）
- **用户管理后台**：REST API
- **Agent / 外部 AI**：通过内置配置管理 Skill 调用 Runtime REST，不提供 OS/system CLI

## 被引用方式

Agent 定义中通过 `template_id` 引用片段描述名，本地 YAML 示例：

```yaml
system_prompt:
  - template_id: 业务架构设计规则
  - template_id: 中文输出规范
  - text: |
      你是一个代码审查助手。
```

请求时定义解析器按引用读取当前片段，结合当前业务 Agent 定义的两层系统提示词（`general_system_prompt` 与 `system_prompt`）及运行环境拼接提示词；会话只保存定义引用（若 `general_system_prompt` 为直接明文则仅持久化 `@agent_definition:<agent_id>` 引用），不保存正文快照。顶层通用提示词只渲染为顶层 `instructions`；第二层 `system_prompt` 中与当前顶层 `instructions` 同模板 ID 或同明文的重复片段会被跳过，其他自定义文本与业务模板片段正常保留。

内置运行时模板在缺失时安装；其中 `runtime.general`、`runtime.inner_brain` 与 `runtime.task_orchestrator` 在已有正文与内置正文不一致时会同步更新，其他内置模板保留已有同名正文。根会话与子会话创建时均通过 `resolve_conversation_general_prompt_ref(definition)` 按当前 `AgentDefinition.general_system_prompt` 解析顶层提示词引用（不在代码中硬编码 `agent_id` 判断，缺省回退 `runtime.general`），T0/T1/T2 旁路会话跟随来源会话引用以保持前缀缓存一致。请求时始终按引用读取当前正文。

## 提示词变量与占位符规范

- **统一占位符模块**：系统内置变量统一由 `prompt_variables.py` 维护定义（占位符、名称、说明、取值逻辑说明字符串），并由执行引擎按上下文动态渲染替换。
- **动态变量原则**：占位符纯粹代表运行时动态环境变量（如 `{{agent_instance_id}}`、`{{workspace}}`、`{{available_mcp_services}}`、`{{available_skills}}`、`{{available_subagents}}` 等），严禁设计常量占位符；常量必须直接作为普通自然语言写在模板文本中。
- **条件分支控制**：系统提示词中包含 `if/else` 条件分支的逻辑（例如特定工具是否存在的使用注意事项、子 Agent 边界指令、动态列表装配）由程序执行引擎硬编码按条件组装，严禁在提示词模板引擎中自定义复杂的条件脚本语言。
- **专属学习文件瘦身**：专属 Skill 文件（`SKILL.md`）和项目专属记忆文件（`memory.md`）不再将全文硬编码塞入系统提示词末尾，仅在模板中通过 `{{dedicated_skill_file}}` 与 `{{dedicated_memory_file}}` 注入绝对路径并声明阅读规范，由 Agent 自主通过 `file_read` 按需读取。
- **Agent 身份标识约束**：Agent 执行环境与系统提示词中仅暴露运行时唯一实例句柄 `{{agent_instance_id}}`，不向 Agent 暴露静态定义 ID `agent_id`。
