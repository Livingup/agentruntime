# 项目结构地图

## 域映射
```text
src/agent_runtime/auth/**                                      [auth]
src/agent_runtime/communication/**                             [communication]
src/agent_runtime/focus_context/**                             [focus_context]
src/agent_runtime/context_compression/**                       [focus_context]
src/agent_runtime/server.py                                    [公共]
src/agent_runtime/runtime_network_monitor.py                   [公共]
tests/test_runtime_auth_session_lifecycle.py                   [auth]
tests/test_runtime_auth_token_transport.py                     [auth]
tests/test_communication_sse_contract.py                       [communication]
tests/test_focus_*.py                                          [focus_context]
tests/test_context_compression_*.py                            [focus_context]
tests/test_runtime_network_auth_failure_sampling.py            [公共]
```

## 节点标注
```text
src/agent_runtime/auth/auth_service.py                         AUTH-01 AUTH-02 AUTH-03
src/agent_runtime/server.py                                    AUTH-04 FOCUS_CONTEXT-17 [公共·认证、初始化与网络诊断组合根；focus_context·启动时恢复 Job]
src/agent_runtime/config.py                                    FOCUS_CONTEXT-17 [focus_context·legacy_context_archive_dir 只读属性]
src/agent_runtime/communication/north_gateway/communication_rest_adapter.py COMMUNICATION-01
src/agent_runtime/runtime_network_monitor.py                   [公共·认证失败诊断采样]
src/agent_runtime/agent/agent_execution_engine.py              FOCUS_CONTEXT-02 FOCUS_CONTEXT-06 [focus_context·reconcile、写回、focus/resolve 拦截与 problem_id 引用校验的调用时机]
src/agent_runtime/agent/tool_dispatch/tool_dispatcher.py       [focus_context·业务侧过滤与拦截内脑工具]
src/agent_runtime/tool/tool_execution_models.py                FOCUS_CONTEXT-03 [focus_context·ProblemScopedToolRequest 声明必填 problem_id]
src/agent_runtime/agent/agent_execution_factory.py             [focus_context·组合根，注入 FocusContextService]
src/agent_runtime/conversation_message/infrastructure/sqlite_conversation_repository.py FOCUS_CONTEXT-12 FOCUS_CONTEXT-13 [focus_context·focus_state 列与消息日志]
src/agent_runtime/conversation_message/message/message_codec.py [公共·消息序列化]
src/agent_runtime/conversation_message/message/context_token_estimator.py [公共·全量上下文估算]
src/agent_runtime/focus_context/focus_service.py               FOCUS_CONTEXT-01 FOCUS_CONTEXT-16 [focus_context·问题生命周期、problem_id 引用校验与写回入口]
src/agent_runtime/focus_context/focus_tools.py                 [focus_context·focus/resolve 声明与问题粒度描述]
src/agent_runtime/focus_context/retention_policy.py            FOCUS_CONTEXT-07
src/agent_runtime/focus_context/unit_slicer.py                 FOCUS_CONTEXT-04 FOCUS_CONTEXT-16 [focus_context·单元切分与归属；problem_units_until_resolve 唯一计算点]
src/agent_runtime/focus_context/job_scheduler.py               FOCUS_CONTEXT-05 FOCUS_CONTEXT-10
src/agent_runtime/focus_context/inner_brain_runner.py          FOCUS_CONTEXT-08 FOCUS_CONTEXT-14
src/agent_runtime/focus_context/draft_editor.py                [focus_context·内脑草稿操作校验]
src/agent_runtime/focus_context/patch_applier.py               FOCUS_CONTEXT-09 FOCUS_CONTEXT-11 FOCUS_CONTEXT-15
src/agent_runtime/subagent/subagent_runtime.py                 FOCUS_CONTEXT-16 [focus_context·seed 时写 inherited_until_message_id]
src/agent_runtime/focus_context/protocol_check.py              [focus_context·写回协议终检]
src/agent_runtime/focus_context/inner_brain_tools.py           [focus_context·内脑专属工具]
src/agent_runtime/focus_context/focus_context_factory.py       [focus_context·模块组合根]
src/agent_runtime/context_compression/north_gateway/context_compression_rest_adapter.py [focus_context·/settings、/inner-brain-prompt]
src/agent_runtime/context_compression/settings_repository.py   [focus_context·内脑模型设置存储]
```
