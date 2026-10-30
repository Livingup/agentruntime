# LLM 调用 llm · 技术设计

## 注册与解析
- 方案：模型元数据、供应商定义、模型接入项、执行策略组分别持久化；请求快照按“接入项覆盖服务商、元数据补充能力”合并。
- 不变量：服务商引用的 model_id 必须已注册；被接入项引用的模型元数据不得删除（依据 LLM-07）。
- 不变量：执行策略组至少一个候选；保存时每个候选必须解析到已注册的 provider/binding（依据 LLM-01）。
- 不变量：禁用策略组与无启用候选的策略组不得发起请求（依据 LLM-01）。
- 不变量：不支持输入模态按策略组的 degrade 或 skip_candidate 处理；skip_candidate 不得向该候选发请求（依据 LLM-08）。
- 不变量：模型接入项声明 support_openai_responses_compact 时，api_format 必须为 openai_responses（依据 LLM-10）。
- 不变量：执行策略组 enable_openai_responses_compact 创建后不可变；开启该开关时所有候选模型必须支持云端压缩（依据 LLM-11、LLM-12）。

## 请求执行
- 方案：统一请求服务负责渲染、鉴权、重试、流式事件、留痕与响应归一化；各 api_format 使用独立协议客户端。
- 方案：南向协议客户端适配器默认基于 multi-protocol-llm-client（pythonsdk_bridge）实现，由环境变量 SPREAD_AI_USE_PYTHONSDK_CLIENTS（缺省 true）控制灰度回滚。
- 方案：模板、Agent 权限与工具 Schema 在请求及每次重试时重新按目标协议解析，和服务商接入配置分开管理（依据 CONVERSATION_MESSAGE-01）。
- 方案：响应归一化与会话采纳分离；调用方显式采纳后追加消息和协议状态，取消或归一化失败保持会话不变，响应媒体归档失败不转为模型重试。
- 不变量：可重试错误先同 Key 重试，再切换下一 Key；已产生部分输出后失败时不得重试或切换候选；底层 SDK 客户端严格保持单次请求（max_attempts=1）并不在部分流输出后触发重试，重试与 Key 轮换必须由外层 LlmRequestService 统揽（依据 LLM-02）。
- 不变量：只有 LlmProviderModelServiceUnavailable 允许执行引擎切换到下一策略候选（依据 LLM-03）。
- 不变量：用户中断必须取消当前上游请求并恢复会话快照，不得写入不完整 assistant 消息（依据 LLM-04）。
- 不变量：托管 Codex 只使用 Codex OAuth 凭据，不读取 API Key（依据 LLM-05）。

## 流式事件与留痕
- 方案：协议原始流与 SDK 直接语义流均经 _build_stream_event_handler 统一队列化分发；产生部分输出后严格置位 output_projected 并阻断重试。
- 方案：协议原始流由 LlmSemanticStreamParser 归一化为语义事件，经有界发布队列合并 content delta 后写入通信流。
- 方案：每次上游 attempt 以 llm_request_id 记录请求、响应与耗时，敏感 header、query、body 字段脱敏。
- 不变量：请求留痕中的 Authorization、API Key、Cookie 等敏感信息不得明文保存（依据 LLM-06）。
- 禁止：语义流事件不得改变会话消息真相源；最终 assistant 消息仍以完整响应归一化落库。

## Codex OAuth
- 方案：CodexOAuthService 持有进程级 AsyncCodexClient，SDK storage_dir 与 session header/namespace 由配置注入，凭据与账号状态由 SDK 存储独占（依据 LLM-05、LLM-09）。
- 方案：内置 openai_codex Provider 在完整模式同步模型元数据与接入项，api_keys 为空、重试策略由 SDK 自管；bootstrap 限制模式不写入本地 registry。
- 方案：浏览器 PKCE 与设备授权均经 SDK 发起，代理同时用于授权与账号默认代理；授权尝试支持查询、设备轮询、回调完成与取消。
- 方案：账号管理覆盖列表、详情、更新、排序、启用、停用、恢复、删除与操作查询/等待；额度支持缓存读取与刷新；路由策略可读写。
- 方案：会话绑定按 conversation_id 删除。
- 方案：SDK 异常统一投影为 CodexOAuthError，日志只记录短标识、稳定指纹与诊断字段。

## 桌面端 Sidecar 打包
- 方案：PyInstaller 构建脚本显式收集 pythonsdk 与 multi-protocol-llm-client 元数据，生成 Windows 单目录无控制台 spread-ai-runtime.exe。
