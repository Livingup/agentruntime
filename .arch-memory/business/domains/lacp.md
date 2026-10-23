# LACP 接入 lacp

## 边界
- 负责：LACP 远程 Agent 实例注册、状态查询、消息桥接与事件发布
- 不负责：本地 Agent 执行（→ agent_execution）

## 关键概念
- 实例注册：本地 Agent 实例向注册中心登记 role、description 与 workspace。
- 注册状态：disabled、registering、registered、unregistering、failed。
- 入站消息：远程 Agent 提交的文本与附件，转换为本地目标实例的用户消息。
- 执行观察：向注册中心推送本地执行事件的白名单子集。
- 注册中心设置：启用开关、服务地址与 API Key，可存本机或云端配置。

## 状态流转
连接：未连接 → 连接中 → 已连接；断线 → 指数退避 → 重新发现并注册。
实例：disabled → registering → registered；注册失败 → failed；断线时 registered → registering；注销时 registered → unregistering → disabled。

## 需求约束
- LACP-01 启用 LACP 必须同时配置注册中心地址与 API Key；缺失任一项不得启用。
- LACP-02 仅已注册的本地 Agent 实例可收发 LACP 消息与执行观察事件；未注册实例不得参与。
- LACP-03 入站消息的内容与附件不得同时为空。
- LACP-04 入站附件仅限图片与 PDF；实际文件类别必须与声明一致，大小必须受本机输入限额约束。
- LACP-05 连接断开必须把已注册实例置为 registering，并按指数退避重连；重连成功后必须重新注册。
- LACP-06 执行观察事件仅限白名单事件，且仅向已注册实例发送；同一执行的事件序列必须递增。
- LACP-07 入站消息必须提交至目标 Agent 实例的执行队列，并携带远程来源标识与附件元数据。
- LACP-08 注册表损坏时必须降级为空表并继续启动，不得阻止 Runtime 启动。
