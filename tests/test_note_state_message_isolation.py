# -*- coding: utf-8 -*-
"""待处理消息消费与流转测试 (已移除旧 note_update 消息分流)。

验证：
1. AgentInstance.drain_pending_user_messages 能够全量、按 FIFO 顺序消费待处理消息；
2. 业务执行循环中，各类来源（人类用户、子 Agent、远程 Agent）的消息均正常消费进入业务会话，不进行任何阻断或分流。
"""
from __future__ import annotations
from agent_runtime.conversation_message.message.models import AssistantMessage, UserMessage, ToolMessage, TextPart, replace_message
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output

import asyncio
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent_runtime.agent.agent_execution_engine import (
    AgentExecutionEngine,
    AgentExecutionRequest,
    _AgentExecutionInterruptState,
)
from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_RUNNING,
    AgentInstance,
    PendingAgentUserMessage,
)
from agent_runtime.agent.agent_task import AgentTask
from agent_runtime.agent_definition.agent_definition import AgentDefinition
from agent_runtime.communication.runtime_event_publisher import NoopRuntimeEventPublisher
from agent_runtime.conversation_message.message.models import (
    Conversation,
    ROLE_ASSISTANT,
    ROLE_USER,
    TextPart,
    TextPartMeta,
    Message,
)
from agent_runtime.input_modality import INPUT_MODALITY_TEXT
from agent_runtime.llm_api_protocol import API_FORMAT_OPENAI_RESPONSES
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse


def test_pending_user_messages_drain_fifo_order() -> None:
    """测试 AgentInstance 待处理消息队列按 FIFO 顺序全量消费。"""
    now = datetime.now(timezone.utc)
    m1 = PendingAgentUserMessage(message_id="msg-1", user_text="人类指令: 开始分析", received_at=now)
    m2 = PendingAgentUserMessage(message_id="msg-2", user_text="子 Agent 汇报: 阶段一完成", received_at=now)
    m3 = PendingAgentUserMessage(message_id="msg-3", user_text="远程 Agent 消息: 资源就绪", received_at=now)

    instance = AgentInstance(
        instance_id="inst-001",
        task_id="task-001",
        thread_id="thread-001",
        current_working_directory="/test",
        agent_definition_id="def-001",
        llm_provider_id="prov-1",
        llm_model_binding_id="model-1",
        conversation_id="conv-001",
        trace_id="trace-001",
        status=AGENT_INSTANCE_STATUS_RUNNING,
        pending_user_messages=(m1, m2, m3),
        created_at=now,
        updated_at=now,
    )

    updated, drained = instance.drain_pending_user_messages()
    assert len(updated.pending_user_messages) == 0
    assert len(drained) == 3
    assert [m.message_id for m in drained] == ["msg-1", "msg-2", "msg-3"]


def test_engine_drains_all_pending_messages_into_conversation() -> None:
    """测试业务执行引擎将队列中所有消息消费追加进会话，不作任何隔离过滤。"""
    async def _run() -> None:
        now = datetime.now(timezone.utc)
        conv = Conversation(id='conv-001', general_system_prompt_template_id='runtime.general')
        conv.append_message(UserMessage(content=[TextPart('初始输入')]), [TextPartMeta()])

        m1 = PendingAgentUserMessage(message_id="msg-1", user_text="人类指令", received_at=now)
        m2 = PendingAgentUserMessage(message_id="msg-2", user_text="子任务汇报", received_at=now)
        m3 = PendingAgentUserMessage(message_id="msg-3", user_text="远程数据同步", received_at=now)

        instance = AgentInstance(
            instance_id="inst-001",
            task_id="task-001",
            thread_id="thread-001",
            current_working_directory="/test",
            agent_definition_id="def-001",
            llm_provider_id="prov-1",
            llm_model_binding_id="model-1",
            conversation_id=conv.id,
            trace_id="trace-001",
            status=AGENT_INSTANCE_STATUS_RUNNING,
            pending_user_messages=(m1, m2, m3),
            status_version=2, inventory_version=2,
            created_at=now,
            updated_at=now,
        )
        task = AgentTask(task_id="task-001", root_agent_instance_id="inst-001", agent_instance_ids=("inst-001",))

        class _MockGateway:
            def __init__(self):
                self.inst = instance

            def get_task(self, tid):
                assert tid == task.task_id
                return task

            async def aget_agent_instance(self, iid):
                assert iid == self.inst.instance_id
                return self.inst

            async def aclaim_instance_inbox(self, iid, *, claim):
                assert claim == (self.inst.task_id, self.inst.status_version)
                self.inst = replace(self.inst, pending_user_messages=tuple(
                    replace(m, in_delivery=True) for m in self.inst.pending_user_messages
                ))
                return self.inst

            async def adrain_agent_instance_user_messages(self, iid, *, predicate, claim):
                assert claim == (self.inst.task_id, self.inst.status_version)
                conv_repo.save.assert_awaited()
                self.inst, drained = self.inst.drain_pending_user_messages(predicate=predicate)
                return self.inst, drained

            async def acommit_execution_state(self, iid, *, task_id, version, status, request=None, failure_message=None):
                assert (iid, task_id, version) == (self.inst.instance_id, self.inst.task_id, self.inst.status_version)
                self.inst = replace(self.inst.transition_to(status, failure_message=failure_message),
                                    status_version=version + 1, inventory_version=version + 1)
                return self.inst

        gateway = _MockGateway()
        conv_repo = MagicMock()
        conv_repo.get = AsyncMock(return_value=conv)
        conv_repo.save = AsyncMock()

        model_info = SimpleNamespace(
            provider_id="prov-1",
            binding_id="model-1",
            model_id="model-1",
            model_alias="model-1",
            api_format=API_FORMAT_OPENAI_RESPONSES,
            supported_input_modalities=(INPUT_MODALITY_TEXT,),
        )
        llm_reg = SimpleNamespace(
            resolve_candidate_runtime_policy=lambda p, b: model_info,
            resolve_provider_model=lambda p, m: model_info,
        )

        class _MockLlmRequestService:
            async def send_prompt(self, request):
                msg = AssistantMessage(content=[TextPart('已处理全部消息。')], source_provider='openai_responses')
                return LlmPromptResponse(
                    raw_response={},
                    assistant_message=msg,
                    provider_id="prov-1",
                    binding_id="model-1",
                    model_id="model-1",
                    model_alias="model-1",
                )

        engine = AgentExecutionEngine(
            runtime_gateway=gateway,
            agent_definition_gateway=SimpleNamespace(
                get_agent_definition=lambda did: AgentDefinition(agent_id=did, name="Dev", tool_ids=())
            ),
            llm_registry_gateway=llm_reg,
            conversation_repository=conv_repo,
            prompt_snippet_gateway=SimpleNamespace(get_snippet=lambda n: SimpleNamespace(content="")),
            local_tool_gateway=SimpleNamespace(list_tools=lambda **kwargs: []),
            mcp_client_gateway=None,
            skill_gateway=None,
            llm_request_service=_MockLlmRequestService(),
            tool_dispatcher=SimpleNamespace(
                build_llm_tools=AsyncMock(return_value=[]),
                dispatch_tool_call=AsyncMock(),
            ),
            trace_recorder=SimpleNamespace(
                start_trace=MagicMock(return_value="trace.md"),
                record_llm_turn=AsyncMock(),
                record_llm_response=MagicMock(),
                record_failure=MagicMock(),
                record_event=MagicMock(),
                record_user_message=MagicMock(),
            ),
            event_publisher=NoopRuntimeEventPublisher(),
        )

        request = AgentExecutionRequest(
            thread_id="thread-001",
            current_working_directory="/test",
            agent_definition_id="def-001",
            llm_provider_id="prov-1",
            llm_model_binding_id="model-1",
            user_parts=(),
            user_parts_meta=(),
            task_id="task-001",
            conversation_id=conv.id,
        )

        result = await engine._run_agent_instance(
            task=task,
            instance=instance,
            request=request,
            interrupt_state=_AgentExecutionInterruptState(),
        )

        # 验证待处理消息全量被消费入会话
        assert len(gateway.inst.pending_user_messages) == 0
        conv_texts = [p.text for m in conv.messages for p in m.content if isinstance(p, TextPart)]
        assert any("人类指令" in t for t in conv_texts)
        assert any("子任务汇报" in t for t in conv_texts)
        assert any("远程数据同步" in t for t in conv_texts)
        assert result.assistant_message is not None

    asyncio.run(_run())


def test_drain_pending_user_messages_event_carries_stable_message_id() -> None:
    """测试消费待处理用户消息时，user.message.accepted 事件携带的 user_message_id 是稳定的 Message ID，而非数组下标，杜绝与截断前的历史消息碰撞。"""
    async def _run() -> None:
        now = datetime.now(timezone.utc)
        conv = Conversation(id='conv-stable-id', general_system_prompt_template_id='runtime.general')
        old_msg_0 = UserMessage(content=[TextPart('旧历史 0')], message_id='msg_old_0')
        old_msg_1 = AssistantMessage(content=[TextPart('旧回答 1')], message_id='msg_old_1', source_provider='openai_responses')
        conv.append_message(old_msg_0, [TextPartMeta()])
        conv.append_message(old_msg_1)

        # 模拟 Task Note 快照替换截断：会话被截断重置为只有 1 条手记快照消息
        snapshot_msg = UserMessage(content=[TextPart('手记快照')], message_id='msg_snapshot_1')
        conv.messages = [snapshot_msg]

        p_msg = PendingAgentUserMessage(message_id="pending-123", user_text="新用户消息", client_message_id="client-456", received_at=now)
        instance = AgentInstance(
            instance_id="inst-002",
            task_id="task-002",
            thread_id="thread-002",
            current_working_directory="/test",
            agent_definition_id="def-001",
            llm_provider_id="prov-1",
            llm_model_binding_id="model-1",
            conversation_id=conv.id,
            trace_id="trace-002",
            status=AGENT_INSTANCE_STATUS_RUNNING,
            pending_user_messages=(replace(p_msg, in_delivery=True),),
            status_version=2, inventory_version=2,
            created_at=now,
            updated_at=now,
        )
        task = AgentTask(task_id=instance.task_id, root_agent_instance_id=instance.instance_id,
                         agent_instance_ids=(instance.instance_id,))

        class _MockGateway:
            async def aget_agent_instance(self, iid):
                return instance

            async def adrain_agent_instance_user_messages(self, iid, *, predicate, claim):
                assert claim == (task.task_id, instance.status_version)
                conv_repo.save.assert_awaited_once_with(conv)
                return instance.drain_pending_user_messages(predicate=predicate)

        published_events: list[tuple[str, dict]] = []
        class _CapturingEventPublisher:
            async def publish(self, context, event_type, payload, **kwargs):
                published_events.append((event_type, payload))

        conv_repo = MagicMock()
        conv_repo.save = AsyncMock()

        engine = AgentExecutionEngine(
            runtime_gateway=_MockGateway(),
            agent_definition_gateway=MagicMock(),
            llm_registry_gateway=MagicMock(),
            conversation_repository=conv_repo,
            prompt_snippet_gateway=MagicMock(),
            local_tool_gateway=MagicMock(),
            mcp_client_gateway=None,
            skill_gateway=None,
            llm_request_service=MagicMock(),
            tool_dispatcher=MagicMock(),
            trace_recorder=MagicMock(),
            event_publisher=_CapturingEventPublisher(),
        )

        updated, drained_count = await engine._drain_pending_user_messages_to_conversation(
            task=task, instance=instance, conversation=conv, turn=1, recovering=set(),
            communication_context=MagicMock(), trace_path="trace.md",
        )
        assert not updated.pending_user_messages
        assert drained_count == 1
        assert len(published_events) == 1
        event_type, payload = published_events[0]
        assert event_type == "user.message.accepted"
        assert payload["pending_message_id"] == "pending-123"
        assert payload["client_message_id"] == "client-456"

        # 核心断言：user_message_id 必须是新增 Message 的真实稳定 message_id，
        # 绝不能是类似 'conv-stable-id:message:1' 这样基于截断后下标的伪 ID
        drained_uni_msg = conv.messages[-1]
        assert payload["user_message_id"] == drained_uni_msg.message_id
        assert payload["user_message_id"] == "pending-123"
        assert not payload["user_message_id"].endswith(":message:1")

    asyncio.run(_run())

