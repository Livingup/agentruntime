# LACP 接入 lacp · 技术设计

## 设置与注册
- 方案：LACP 设置保存 enabled、registry_url 与 api_key，保存后重载客户端（依据 LACP-01）。
- 方案：注册表以 JSON 持久化在 LACP 数据目录，50ms debounce 后写临时文件并原子替换；读取失败按空表处理（依据 LACP-08）。
- 方案：启用实例时从 AgentInstance 与 Definition 取 role_name、description 与 workspace，写入注册表并置为 registering（依据 LACP-02）。
- 方案：断线时把 registered 实例改回 registering；重连后对全部 enabled 实例重新注册（依据 LACP-05）。

## 连接
- 方案：连接地址先读 /.well-known/lacp 的 ws 路径，缺省使用 /ws；http 转 ws、https 转 wss。
- 方案：重连采用 1s 起、30s 上限的指数退避；请求默认 15s 超时，注册与注销均等待 ack（依据 LACP-05）。

## 入站桥接
- 方案：入站消息仅处理目标实例已注册且内容或附件非空的消息；附件经 file_resource 下载，实际类别必须等于声明类别（依据 LACP-02、LACP-03、LACP-04）。
- 方案：图片附件按图片总量限额、PDF 按单文件限额减 1 校验；消息以【来源】正文作为 user text，metadata 携带 source_type=remote_agent、transport=lacp、远程 Agent 与附件信息（依据 LACP-04、LACP-07）。
- 方案：入站消息经执行引擎提交到目标实例的执行队列（依据 LACP-07）。

## 执行观察
- 方案：仅发布固定白名单事件，且仅当实例已注册；同一 execution_id 的事件 sequence 递增（依据 LACP-06）。
- 方案：CompositePublisher 对每个下游 publisher 设 5s 超时并隔离异常，单个下游失败不影响其他下游。
