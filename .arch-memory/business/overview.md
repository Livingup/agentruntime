# 业务总览
定位：本机 AI Agent 运行时，为桌面前端提供 Agent 执行、会话消息、工具与模型调用的本地 HTTP/SSE 服务。

## 领域清单
| 域 | 类型 | 职责 | 文件 |
|---|---|---|---|
| agent_execution | 核心 | Agent 实例与任务的执行循环、工具派发、父子协作与生命周期决策工具 | domains/agent_execution.md |
| conversation_message | 核心 | 对话消息规范化存储、多协议编解码与气泡投影持久化 | domains/conversation_message.md |
| llm | 支撑 | 模型与供应商注册、API Key 与凭据、LLM 调用执行与请求留痕 | domains/llm.md |
| agent_definition | 支撑 | Agent 静态定义模板与提示词片段资产 | domains/agent_definition.md |
| tool | 支撑 | 工具注册、统一执行协议与多平台 JSON Schema 生成 | domains/tool.md |
| workspace | 支撑 | 工作区文件树、git 状态、项目 memory 与文件读写编辑搜索工具 | domains/workspace.md |
| web_tools | 支撑 | 网络搜索与 URL 内容读取工具及其供应商配置 | domains/web_tools.md |
| terminal | 支撑 | Agent 实例级 PTY 终端会话生命周期与输出流 | domains/terminal.md |
| mcp | 支撑 | MCP 外部服务配置、连接会话与 MCP 工具暴露 | domains/mcp.md |
| skill | 支撑 | Skill 资产目录的发现、分组、查看与内置安装 | domains/skill.md |
| scene | 支撑 | 工作区项目、场景聚合与 scene 会话注册表 | domains/scene.md |
| file_resource | 支撑 | 统一文件资源：上传、URL 导入、归档与对象存储 | domains/file_resource.md |
| image_generation | 支撑 | 图片生成工具、图片生成执行策略组与产物落盘 | domains/image_generation.md |
| cloud_user_config | 支撑 | 云端用户配置同步、PG 引导与系统设置只读视图 | domains/cloud_user_config.md |
| logs_management | 支撑 | 日志与数据库文件的统计盘点和清理任务 | domains/logs_management.md |
| lacp | 支撑 | LACP 远程 Agent 实例的接入、桥接与事件发布 | domains/lacp.md |
| auth | 支撑 | 访问本机 Runtime 的本地账号、登录会话与认证判定 | domains/auth.md |
| communication | 支撑 | 业务无关的逻辑通信流、消息持久化与 SSE 推送 | domains/communication.md |
| focus_context | 支撑 | 业务 Agent 用 focus/resolve 声明当前问题，问题结束后由后台内脑精简其过程消息并在轮次边界写回会话 | domains/focus_context.md |

## 域间关系
- communication → auth：同步，通信流 SSE 按 COMMUNICATION-01 复核登录会话
- focus_context → communication：事件，问题打开、关闭与整理状态变化时发布 agent.focus.updated
- focus_context → conversation_message：同步，focus_state 随会话 save 写入；快照与写回读写会话消息；消息日志由 conversation_message 维护
- focus_context → llm：同步，内脑发起 LLM 请求
- agent_execution → focus_context：同步，加载会话时 reconcile、轮次开始写回 Patch、拦截 focus/resolve、工具执行前校验 problem_id 引用、工具批次保存后创建整理 Job
- tool → focus_context：声明，工具请求模型继承 ProblemScopedToolRequest 声明必填 problem_id
- agent_execution → conversation_message、llm、agent_definition、tool、skill、mcp、terminal：同步，执行循环的消息读写、LLM 调用、定义装配与工具派发
- agent_execution → scene：同步，attach 读取场景绑定与工作目录，stop 按场景取消未终态任务
- llm → agent_definition、tool：同步，请求与重试时解析当前模板、Agent 定义和目标协议工具声明
- conversation_message → file_resource：同步，响应媒体归档与请求媒体资源解析
- llm → communication：事件，LLM 语义流经发布队列推入 SSE
- lacp → agent_execution：同步，远程实例注册与消息桥接
- lacp → file_resource：同步，入站附件经文件资源下载归档
- image_generation → llm：同步，解析图片生成执行策略组与模型接入项
- tool → communication：事件，前端调试元素选择经通信接口发布到绑定通信流
- mcp、image_generation → file_resource：同步，MCP 资源读取结果与生成产物落资源
- llm、web_tools、image_generation、lacp、skill、mcp、agent_definition、file_resource → cloud_user_config：同步，各域 settings 读写经其云同步
- logs_management → communication、conversation_message、llm、terminal、focus_context、agent_execution：只读，日志与库文件统计清理

## 主业务链路
- 对话执行：agent_execution(执行循环) → llm(调用) → tool(工具执行) → conversation_message(消息写回) → communication(SSE 推送)
