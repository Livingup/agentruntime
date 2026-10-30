# 项目结构地图

## 域映射
```text
src/agent_runtime/agent/**                              [agent_execution]
src/agent_runtime/agent_lifecycle/**                    [agent_execution]
src/agent_runtime/subagent/**                           [agent_execution]
src/agent_runtime/conversation_message/**               [conversation_message]
src/agent_runtime/chat_bubble/**                        [conversation_message]
src/agent_runtime/llm_client/**                         [llm]
src/agent_runtime/llm_model_registry/**                 [llm]
src/agent_runtime/llm_http_trace/**                     [llm]
src/agent_runtime/codex_oauth/**                        [llm]
src/agent_runtime/agent_definition/**                   [agent_definition]
src/agent_runtime/prompt_template/**                    [agent_definition]
src/agent_runtime/tool/**                               [tool]
src/agent_runtime/frontend_debug/**                     [tool]
src/agent_runtime/file_tools/**                         [workspace]
src/agent_runtime/web_tools/**                          [web_tools]
src/agent_runtime/terminal/**                           [terminal]
src/agent_runtime/mcp/**                                [mcp]
src/agent_runtime/skill/**                              [skill]
src/agent_runtime/scene/**                              [scene]
src/agent_runtime/file_resource/**                      [file_resource]
src/agent_runtime/image_generation/**                   [image_generation]
src/agent_runtime/cloud_user_config/**                  [cloud_user_config]
src/agent_runtime/system_settings/**                    [cloud_user_config]
src/agent_runtime/logs_management/**                    [logs_management]
src/agent_runtime/lacp/**                               [lacp]
src/agent_runtime/auth/**                               [auth]
src/agent_runtime/communication/**                      [communication]
src/agent_runtime/focus_context/**                      [focus_context]
src/agent_runtime/context_compression/**                [focus_context]
src/agent_runtime/server.py                             [公共]
src/agent_runtime/config.py                             [公共]
src/agent_runtime/runtime_network_monitor.py            [公共]
src/agent_runtime/desktop_server.py                     [公共]
src/agent_runtime/frontend_static.py                    [公共]
src/agent_runtime/logging_setup.py                      [公共]
src/agent_runtime/runtime_health.py                     [公共]
src/agent_runtime/input_modality.py                     [公共]
src/agent_runtime/llm_api_protocol.py                  [公共]
src/agent_runtime/subprocess_utils.py                  [公共]
src/agent_runtime/infrastructure/**                     [公共]
config/**                                              [公共]
scripts/upgrade_conversations_db.py                     [conversation_message、agent_execution]
scripts/**                                             [公共]
tests/test_runtime_auth_*.py                            [auth]
tests/test_communication_sse_contract.py                [communication]
tests/test_context_compression_*.py                     [focus_context]
tests/test_runtime_network_auth_failure_sampling.py     [公共]
```

## 节点标注
```text
src/agent_runtime/auth/auth_service.py                         AUTH-01 AUTH-02 AUTH-03
src/agent_runtime/server.py                                    AUTH-04 AUTH-05 AUTH-06 CLOUD_USER_CONFIG-08 FOCUS_CONTEXT-17 SCENE-07 [公共·认证、初始化与网络诊断组合根；cloud_user_config·引导守卫；focus_context·启动时恢复 Job；scene·空置释放门禁；logs_management·启动前待处理压缩与 presence 租约] → mechanisms/sqlite-safety-maintenance
src/agent_runtime/config.py                                    FOCUS_CONTEXT-17 [focus_context·legacy_context_archive_dir 只读属性]
src/agent_runtime/communication/north_gateway/communication_rest_adapter.py COMMUNICATION-01
src/agent_runtime/runtime_network_monitor.py                   [公共·认证失败诊断采样]
src/agent_runtime/logging_setup.py                             TECH-02
src/agent_runtime/subprocess_utils.py                          TECH-03
src/agent_runtime/agent/agent_execution_engine.py              FOCUS_CONTEXT-02 FOCUS_CONTEXT-06 AGENT_EXECUTION-13 AGENT_EXECUTION-14 AGENT_EXECUTION-15 [focus_context·reconcile、写回、focus/resolve 拦截与 problem_id 引用校验的调用时机；agent_execution·跳过内脑、触发云端压缩、全局压缩策略组解耦与统一下发 task_id prompt_cache_key]
src/agent_runtime/agent/openai_responses_compactor.py          AGENT_EXECUTION-13 AGENT_EXECUTION-14 AGENT_EXECUTION-15 [agent_execution·倒序寻界切分、多候选流内压缩重装、前端 TimeLine 事件广播与透传 task_id cache_key]
src/agent_runtime/agent/north_gateway/agent_runtime_rest_adapter.py AGENT_EXECUTION-12 [agent_execution·切换策略云端压缩前置安全校验]
src/agent_runtime/llm_model_registry/llm_model_registry_service.py LLM-10 LLM-11 LLM-12 [llm·策略组不可变性与云端压缩候选模型校验]
src/agent_runtime/agent/tool_dispatch/tool_dispatcher.py       [agent_execution·执行时当前定义授权校验；focus_context·业务侧过滤与拦截内脑工具]
src/agent_runtime/tool/tool_execution_models.py                FOCUS_CONTEXT-03 [focus_context·ProblemScopedToolRequest 声明必填 problem_id]
src/agent_runtime/agent/agent_execution_factory.py             [focus_context·组合根，注入 FocusContextService]
src/agent_runtime/conversation_message/infrastructure/sqlite_conversation_repository.py FOCUS_CONTEXT-12 [conversation_message·定义引用与活动消息持久化；focus_context·状态与追加日志]
src/agent_runtime/conversation_message/message/models.py        CONVERSATION_MESSAGE-01 [conversation_message·不可变消息事实与定义引用]
src/agent_runtime/conversation_message/message/projection.py    CONVERSATION_MESSAGE-01 [conversation_message·多协议请求投影装配]
src/agent_runtime/conversation_message/message/normalization.py [conversation_message·响应归一化与媒体归档边界]
src/agent_runtime/conversation_message/message/tool_pairing.py  [conversation_message·轮次配对与跨协议调用引用映射]
src/agent_runtime/conversation_message/south_gateway/resource_resolver/media_ingestion.py [conversation_message·外部媒体转资源引用]
src/agent_runtime/conversation_message/message/message_codec.py [公共·消息序列化]
src/agent_runtime/conversation_message/message/context_token_estimator.py [conversation_message·上下文 Token 估算与 tiktoken 分词]
src/agent_runtime/llm_client/request_definitions.py             CONVERSATION_MESSAGE-01 [llm·请求与重试的当前定义装配]
src/agent_runtime/llm_client/llm_request_service.py              [llm·上游调用与显式响应采纳]
src/agent_runtime/llm_client/pythonsdk_bridge/                 [llm·外部多协议 SDK 适配桥接与生命周期事件转换]
scripts/build_desktop_runtime.py                               [llm·桌面端 Sidecar 可执行文件 PyInstaller 打包]
src/agent_runtime/prompt_template/runtime_templates.py         [agent_definition·内置模板首装与用户模板保留]
src/agent_runtime/focus_context/focus_service.py               FOCUS_CONTEXT-01 FOCUS_CONTEXT-16 [focus_context·问题生命周期、problem_id 引用校验与写回入口]
src/agent_runtime/focus_context/focus_tools.py                 [focus_context·focus/resolve 声明与问题粒度描述]
src/agent_runtime/focus_context/retention_policy.py            FOCUS_CONTEXT-07
src/agent_runtime/focus_context/unit_slicer.py                 FOCUS_CONTEXT-04 FOCUS_CONTEXT-16 [focus_context·单元切分与归属；problem_units_until_resolve 唯一计算点]
src/agent_runtime/focus_context/job_scheduler.py               FOCUS_CONTEXT-05 FOCUS_CONTEXT-10
src/agent_runtime/focus_context/inner_brain_runner.py          FOCUS_CONTEXT-08 FOCUS_CONTEXT-14 AGENT_EXECUTION-15 [focus_context·编辑循环；agent_execution·透传 job.task_id 作为 prompt_cache_key]
src/agent_runtime/focus_context/draft_editor.py                [focus_context·内脑草稿校验与消息身份映射]
src/agent_runtime/focus_context/patch_applier.py               FOCUS_CONTEXT-09 FOCUS_CONTEXT-11 FOCUS_CONTEXT-15
src/agent_runtime/subagent/subagent_runtime.py                 FOCUS_CONTEXT-16 [focus_context·seed 时写 inherited_until_message_id]
src/agent_runtime/focus_context/protocol_check.py              [focus_context·写回协议终检]
src/agent_runtime/focus_context/inner_brain_tools.py           [focus_context·内脑专属工具]
src/agent_runtime/focus_context/focus_context_factory.py       [focus_context·模块组合根]
src/agent_runtime/context_compression/north_gateway/context_compression_rest_adapter.py AGENT_EXECUTION-14 [focus_context·/settings、/inner-brain-prompt；agent_execution·全局云端压缩策略组配置 REST 适配]
src/agent_runtime/context_compression/settings_repository.py   AGENT_EXECUTION-14 [focus_context·内脑模型设置存储；agent_execution·全局云端压缩策略组持久化存储与迁移]
src/agent_runtime/tool/local_tool_definition.py                TOOL-01 TOOL-02 TOOL-04
src/agent_runtime/tool/local_tool_service.py                   TOOL-03 TOOL-04
src/agent_runtime/tool/infrastructure/_pydantic_model_builder.py [tool·剔除 Runtime 注入参数]
src/agent_runtime/tool/infrastructure/llm_tool_schema_sanitizer.py [tool·移除 Schema title 注解]
src/agent_runtime/tool/tool_schema_cache.py                    [tool·定义修订感知的协议 Schema 缓存]
scripts/upgrade_conversations_db.py                           [conversation_message·独立格式升级与会话清理；agent_execution·清理实例会话绑定]
src/agent_runtime/frontend_debug/frontend_debug_service.py     TOOL-06 TOOL-07 [tool·调试会话校验与元素选择事件发布]
src/agent_runtime/file_tools/file_edit_tools.py                WORKSPACE-01 WORKSPACE-02 WORKSPACE-03 WORKSPACE-04 WORKSPACE-05
src/agent_runtime/file_tools/file_tools.py                     WORKSPACE-06
src/agent_runtime/file_tools/image_file_tools.py               WORKSPACE-07
src/agent_runtime/file_tools/workspace_rest_adapter.py         [workspace·项目记忆 REST 边界与保存并发校验]
src/agent_runtime/web_tools/service.py                         WEB_TOOLS-01 WEB_TOOLS-02 WEB_TOOLS-03 WEB_TOOLS-04 WEB_TOOLS-05
src/agent_runtime/web_tools/settings_repository.py             WEB_TOOLS-06 [web_tools·云端设置仓储装配]
src/agent_runtime/terminal/terminal_service.py                 TERMINAL-01 TERMINAL-02 TERMINAL-04 TERMINAL-05 TERMINAL-06 TERMINAL-07
src/agent_runtime/terminal/shell_policy.py                     TERMINAL-03
src/agent_runtime/mcp/mcp_client/mcp_service_definition.py     MCP-01
src/agent_runtime/mcp/mcp_client/mcp_transport_config.py       MCP-02
src/agent_runtime/mcp/mcp_client/mcp_client_service.py         MCP-03 MCP-09
src/agent_runtime/mcp/mcp_client/infrastructure/mcp_session_manager.py MCP-04 MCP-05
src/agent_runtime/mcp/mcp_client/mcp_metadata_refresh_manager.py MCP-06 MCP-07
src/agent_runtime/mcp/mcp_meta_tools/mcp_meta_tools.py         MCP-08
src/agent_runtime/skill/skill_definition.py                    SKILL-01 SKILL-02
src/agent_runtime/skill/infrastructure/filesystem_skill_repository.py SKILL-03 SKILL-04
src/agent_runtime/skill/builtin_skill_installer.py             SKILL-05 SKILL-06
src/agent_runtime/skill/settings_repository.py                 SKILL-07
src/agent_runtime/skill/north_gateway/skill_gateway_impl.py    [skill·内置安装后刷新、分组写入入口]
src/agent_runtime/skill/infrastructure/skill_group_store.py    SKILL-08
src/agent_runtime/scene/scene_service.py                       SCENE-02 SCENE-03 SCENE-04 SCENE-05
src/agent_runtime/scene/infrastructure/file_project_manifest_repository.py SCENE-01 [scene·项目清单原子读写]
src/agent_runtime/scene/infrastructure/sqlite_scene_repository.py [scene·全局场景库，按 project_id 归属]
src/agent_runtime/scene/infrastructure/file_recent_workspaces_index.py [scene·展示索引，损坏降级为空]
src/agent_runtime/scene/scene_session_registry.py               SCENE-06
src/agent_runtime/agent/north_gateway/agent_runtime_gateway_impl.py AGENT_EXECUTION-09 AGENT_EXECUTION-10 AGENT_EXECUTION-11 SCENE-08 [agent_execution·attach 与 stop 编排]
src/agent_runtime/agent/north_gateway/agent_runtime_rest_adapter.py [agent_execution·客户端 detach 与显式 stop 分流]
src/agent_runtime/file_resource/service.py                     FILE_RESOURCE-01 FILE_RESOURCE-02 FILE_RESOURCE-03 FILE_RESOURCE-04 FILE_RESOURCE-05 FILE_RESOURCE-06
src/agent_runtime/file_resource/upload_task_service.py         FILE_RESOURCE-07
src/agent_runtime/file_resource/north_gateway/file_resource_rest_adapter.py FILE_RESOURCE-08 [file_resource·对象存储设置与密钥掩码]
src/agent_runtime/image_generation/service.py                  IMAGE_GENERATION-01 IMAGE_GENERATION-02 IMAGE_GENERATION-03 IMAGE_GENERATION-04 IMAGE_GENERATION-05 IMAGE_GENERATION-06 IMAGE_GENERATION-07 IMAGE_GENERATION-08 IMAGE_GENERATION-09
src/agent_runtime/image_generation/settings_repository.py      [image_generation·独立策略组设置与云端仓储]
src/agent_runtime/cloud_user_config/north_gateway/bootstrap_rest_adapter.py CLOUD_USER_CONFIG-01 CLOUD_USER_CONFIG-02 CLOUD_USER_CONFIG-04 CLOUD_USER_CONFIG-05 CLOUD_USER_CONFIG-06
src/agent_runtime/cloud_user_config/bootstrap_settings.py      CLOUD_USER_CONFIG-01 CLOUD_USER_CONFIG-06 [cloud_user_config·本机凭据单行存储]
src/agent_runtime/cloud_user_config/local_state.py             CLOUD_USER_CONFIG-02 CLOUD_USER_CONFIG-04 [cloud_user_config·readiness 与原子提交]
src/agent_runtime/cloud_user_config/postgres_store.py          CLOUD_USER_CONFIG-03 [cloud_user_config·PG 权威与 revision]
src/agent_runtime/system_settings/system_settings_service.py   CLOUD_USER_CONFIG-07
src/agent_runtime/system_settings/north_gateway/system_settings_rest_adapter.py CLOUD_USER_CONFIG-07
src/agent_runtime/logs_management/service.py                   LOGS-01 LOGS-02 LOGS-03 LOGS-04 LOGS-05 LOGS-06 LOGS-07
src/agent_runtime/logs_management/north_gateway/logs_management_rest_adapter.py [logs_management·清理任务提交与查询]
src/agent_runtime/lacp/client.py                               LACP-05
src/agent_runtime/lacp/bridge.py                               LACP-02 LACP-03 LACP-04 LACP-07
src/agent_runtime/lacp/registration_registry.py                LACP-08
src/agent_runtime/lacp/runtime_event_publisher.py              LACP-06
src/agent_runtime/lacp/settings_repository.py                  [lacp·本机/云端注册中心设置]
src/agent_runtime/lacp/north_gateway/lacp_rest_adapter.py      LACP-01 [lacp·设置校验与注册 REST]
src/agent_runtime/codex_oauth/service.py                       LLM-05 LLM-09 [llm·SDK 独占凭据与账号管理]
src/agent_runtime/infrastructure/sqlite_maintenance.py         → mechanisms/sqlite-safety-maintenance
src/agent_runtime/infrastructure/sqlite_compaction.py          → mechanisms/sqlite-safety-maintenance
```
