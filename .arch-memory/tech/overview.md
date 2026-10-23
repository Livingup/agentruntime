# 技术总览

## 架构基线
- 分层：按模块分包 agent_runtime/<模块>/，模块内为领域服务、models、infrastructure 仓储、north_gateway REST 适配器、factory 组合根，无独立 app 层
- 命名：*Service、Sqlite*Repository、create_*_router、*Factory，REST 入参 *Body、出参 *Response
- 逻辑承载：业务规则写在领域服务，REST 适配器只做 HTTP 映射与限流
- 跨模块与横切：server.create_app 为全局组合根，认证、bootstrap、网络监控以 HTTP middleware 写在 server.py
- 组合：中间件顺序固定为 CORS → 安全响应头 → 网络监控 → bootstrap 守卫 → 认证；后台 asyncio 任务经 infrastructure 的 RuntimeTaskRegistry 登记，由 lifespan 统一启停
- 事件：无全局事件总线；SSE 事件经 communication 的 InMemoryCommunicationEventHub（按流 ring 缓冲 + fan-out）；LLM 语义流经 llm_client 的发布队列
- 配置：ConfigRegistry 单例加载 YAML 与 ${ENV} 占位，watchdog 热更新，模块经 factory 注入 accessor 惰性取配置
- 持久化：核心大库（agent_runtime、conversations、communication、chat_bubbles、llm_http_traces、terminal、scene、focus_context、file_resource、llm_model_registry）为进程内长连接；settings 类小库按操作短连接并提交。表结构在连接时以 CREATE TABLE IF NOT EXISTS 建立，行转 frozen dataclass
- 持久化（focus_context）：Job、快照、编辑日志、Patch 使用独立的 SQLite 库 focus_context.db
- 横切（focus_context）：内脑由后台 asyncio 任务承载，经 RuntimeTaskRegistry 登记；单个后端进程部署；服务由 AgentExecutionFactory 注入引擎，不用模块级单例
- 错误：领域服务抛 ValueError，由 REST 适配器转为 HTTP 400；无全局 exception handler；认证与引导中间件产生 401/403/503

## 技术机制清单

| 机制 | 解决的问题 | 使用域 | 文件 |
|---|---|---|---|
| sqlite-safety-maintenance | 多域共享 SQLite 库的在线维护与离线压缩安全 | communication、conversation_message、llm、logs_management | mechanisms/sqlite-safety-maintenance.md |

## 全局技术约定
- TECH-01 认证中间件判定失败的 401 请求诊断日志（network-backend.jsonl 与 stderr）每个“方法 + 路径”每 60 秒仅限 1 条完整记录，其余只计入 network.snapshot 的 suppressed_auth_failure_records 累计数。
- TECH-02 系统错误日志必须独立分流至 backend-error.log，仅记录 ERROR 与 CRITICAL；单文件上限 10MB、保留 5 个切片；正式版路径由桌面壳经环境变量注入，dev 由数据根推导。
- TECH-03 正式版后端拉起的普通 Windows 子进程必须复用 subprocess_utils 的隐藏策略，不得出现控制台窗口闪烁；WINPTY_SHOW_CONSOLE=1 仅限显式本机诊断。
