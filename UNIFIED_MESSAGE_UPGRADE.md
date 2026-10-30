# 统一消息模型升级交付说明

## 已实现

- 八类不可变消息；类型化媒体、普通工具结果与平台托管工具记录；新格式 codec。
- Conversation 仅持有通用模板 ID、工具 ID；AgentDefinitionMessage 仅保存 Agent 定义引用。
- 请求及重试按目标协议重新解析当前模板、工具 Schema 和 Agent 权限；执行前再次校验授权。
- 六协议支持原生 raw 回放、跨协议公共语义投影、raw 缺失时重建。
- Responses 使用 instructions 和顶层 tools；删除 timeline、additional_tools、配置快照及旧格式兼容路径。
- 显式响应采纳；取消及归一化失败不追加消息，不将已获得响应的媒体入库失败变成模型重试。
- Fork、来源信封、Focus 编辑、新旧消息 ID 关联、压缩消费者和仓储适配。
- 音视频资源类别、PyAV 时长解析、异步媒体入库与资源引用；工具 Schema 更新失效。

## 验证结果

最终两组定向测试，均为离线后端测试：

| 范围 | 结果 | 耗时 |
| --- | --- | --- |
| 消息合同、六协议三路径、定义热更新/重试、实时权限、Responses raw、音视频资源 | 188 passed，退出码 0 | 7.29 秒 |
| Focus、请求取消、Responses 压缩消费者、Schema 缓存刷新失败 | 37 passed，退出码 0 | 9.65 秒 |

- 此前已验证本次涉及的来源、子会话、Note、图片工具等消费者；未继续执行无关全量测试。
- 82 个新增/修改 Python 文件语法解析通过；git diff --check 通过。
- 生产源码旧消息/配置 API 残留搜索无匹配。
- 旧 timeline/snapshot 测试已由当前定义与配置测试替代；旧文件中的四个独立 Web 来源用例迁至 test_web_sources_regression.py。
- 未修改前端，未运行前端回归；未调用真实模型、未部署、未执行用户数据清理。

## 边界

- 直接替换为新结构，不迁移或识别旧会话格式；旧数据由操作人自行处理，不自动删除。
- Audio/Video 后端能力不等于新增 UI 上传或播放；协作附件入口仍为 image/pdf。
- 非 Gemini assistant 媒体及不支持原生媒体的目标使用资源文本引用；不存在的资源仍报错。
- 跨协议 thinking 默认不发送，未知有语义块明确报错，不静默丢弃。
- Chat/Zhipu 的结构限制使文本和调用分别保持内部顺序，不能表达所有块的交错。
- 原生压缩密文绑定来源协议；含明文的摘要可按公共语义降级。
- 音视频 Token 成本为基于时长的显示估算，不是供应商实测计费。
- JSONL 与 SQLite 不是跨存储原子事务；未重设计既有压缩、生命周期或恢复算法。
- 没有真实模型兼容性/计费验收；未声称全量测试通过。

## 交付位置

代码与测试保留在 agentruntime 工作区，尚未提交 Git。
主要回归文件：test_unified_message_contract.py、test_conversation_definition_resolution.py、
test_tool_permission_hot_update.py、test_unified_media_ingestion.py。
