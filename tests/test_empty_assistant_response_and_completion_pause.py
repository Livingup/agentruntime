# -*- coding: utf-8 -*-
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent_runtime.agent.agent_execution_engine import (
    AgentExecutionEngine,
    AgentExecutionRequest,
    _extract_llm_finish_reason,
    _NORMAL_COMPLETION_FINISH_REASONS,
)
from agent_runtime.agent.agent_instance import AgentInstance, AGENT_INSTANCE_STATUS_RUNNING
from agent_runtime.agent.agent_task import AgentTask, AGENT_TASK_STATUS_UNFINISHED
from agent_runtime.conversation_message.message.models import (
    AssistantMessage,
    Conversation,
    TextPart,
    ToolUsePart,
    ThinkingPart,
    is_empty_assistant_message,
)
from agent_runtime.conversation_message.message.operations import render_messages
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
from agent_runtime.llm_client.llm_request_service import (
    LlmProviderResponseError,
    _ensure_complete_assistant_message,
)


def test_is_empty_assistant_message():
    assert is_empty_assistant_message(AssistantMessage(content=(), source_provider="openai_responses"))
    assert is_empty_assistant_message(AssistantMessage(content=(TextPart(""),), source_provider="openai_responses"))
    assert is_empty_assistant_message(AssistantMessage(content=(TextPart("   \n\t"),), source_provider="openai_responses"))
    assert is_empty_assistant_message(AssistantMessage(content=(ThinkingPart(""),), source_provider="openai_responses"))
    assert is_empty_assistant_message(None)
    assert is_empty_assistant_message("not_a_message")

    assert not is_empty_assistant_message(AssistantMessage(content=(TextPart("hello"),), source_provider="openai_responses"))
    assert not is_empty_assistant_message(AssistantMessage(content=(ToolUsePart(tool_use_id="call_1", name="test_tool", input={}),), source_provider="openai_responses"))
    assert not is_empty_assistant_message(AssistantMessage(content=(ThinkingPart("deep reasoning"),), source_provider="openai_responses"))


def test_ensure_complete_assistant_message_rejects_empty():
    valid_msg = AssistantMessage(content=(TextPart("valid text"),), source_provider="openai_responses")
    _ensure_complete_assistant_message(valid_msg)

    empty_msg = AssistantMessage(content=(TextPart(""),), source_provider="openai_responses")
    with pytest.raises(LlmProviderResponseError, match="内容为空"):
        _ensure_complete_assistant_message(empty_msg)

    whitespace_msg = AssistantMessage(content=(TextPart("   "),), source_provider="openai_responses")
    with pytest.raises(LlmProviderResponseError, match="内容为空"):
        _ensure_complete_assistant_message(whitespace_msg)


def test_extract_llm_finish_reason():
    assert _extract_llm_finish_reason({"choices": [{"finish_reason": "stop"}]}) == "stop"
    assert _extract_llm_finish_reason({"choices": [{"finish_reason": "TOOL_CALLS"}]}) == "tool_calls"
    assert _extract_llm_finish_reason({"stop_reason": "end_turn"}) == "end_turn"
    assert _extract_llm_finish_reason({"candidates": [{"finishReason": "STOP"}]}) == "stop"
    assert _extract_llm_finish_reason({"status": "completed"}) == "completed"
    assert _extract_llm_finish_reason({"output": [{"type": "message", "status": "completed"}]}) == "completed"
    assert _extract_llm_finish_reason({"output": [{"type": "message", "status": "incomplete"}]}) == "incomplete"
    assert _extract_llm_finish_reason({}) is None
    assert _extract_llm_finish_reason(None) is None


@pytest.mark.asyncio
async def test_projection_filters_empty_raw_assistant_message():
    empty_raw = [
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": ""}],
            "status": "completed",
            "id": "msg_empty",
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "valid content"}],
            "status": "completed",
            "id": "msg_valid",
        },
    ]
    msg = AssistantMessage(
        content=(TextPart("valid content"),),
        source_provider="openai_responses",
        raw=empty_raw,
    )
    conv = Conversation(id="conv_filter_test", general_system_prompt_template_id="general", messages=[msg])
    rendered = await render_messages(conv, "openai_responses", None)

    assert len(rendered.input) == 1
    assert rendered.input[0]["content"][0]["text"] == "valid content"


@pytest.mark.asyncio
async def test_execution_engine_plain_text_completion_pauses_without_fallback():
    now = datetime.now(timezone.utc)
    inst = AgentInstance(
        instance_id="inst_1",
        task_id="task_1",
        thread_id="th_1",
        current_working_directory="G:/project/agent",
        agent_definition_id="def_1",
        llm_provider_id="ark_Agent_Plan",
        llm_model_binding_id="kimi-k3.1-pro",
        conversation_id="conv_1",
        trace_id="tr_1",
        status=AGENT_INSTANCE_STATUS_RUNNING,
        pending_user_messages=(),
        created_at=now,
        updated_at=now,
    )
    task = AgentTask(
        task_id="task_1",
        root_agent_instance_id="inst_1",
        agent_instance_ids=("inst_1",),
        status=AGENT_TASK_STATUS_UNFINISHED,
        created_at=now,
        updated_at=now,
    )

    gateway = MagicMock()
    gateway.get_agent_instance.return_value = inst
    gateway.get_task.return_value = task
    gateway.drain_agent_instance_user_messages.return_value = (inst, ())

    conv_repo = MagicMock()
    conv = Conversation(id="conv_1", general_system_prompt_template_id="general")
    conv_repo.get = AsyncMock(return_value=conv)
    conv_repo.save = AsyncMock()

    class _MockLlmService:
        def __init__(self):
            self.call_count = 0

        async def send_prompt(self, request):
            self.call_count += 1
            msg = AssistantMessage(content=[TextPart("任务已完成总结。")], source_provider="openai_responses")
            return LlmPromptResponse(
                raw_response={"output": [{"type": "message", "status": "completed"}]},
                assistant_message=msg,
                provider_id="ark_Agent_Plan",
                binding_id="kimi-k3.1-pro",
                model_id="kimi-k3.1-pro",
                model_alias="kimi-k3.1-pro",
            )

    llm_service = _MockLlmService()
    model_info = SimpleNamespace(
        provider_id="ark_Agent_Plan",
        binding_id="kimi-k3.1-pro",
        model_id="kimi-k3.1-pro",
        model_alias="kimi-k3.1-pro",
        api_format="openai_responses",
        supported_input_modalities=("text",),
    )
    llm_reg = SimpleNamespace(
        resolve_candidate_runtime_policy=lambda p, b: model_info,
        resolve_provider_model=lambda p, m: model_info,
        resolve_agent_execution_policy=lambda d: ((model_info,), "degrade"),
    )

    event_publisher = MagicMock()
    event_publisher.publish = AsyncMock()

    engine = AgentExecutionEngine(
        runtime_gateway=gateway,
        agent_definition_gateway=SimpleNamespace(
            get_agent_definition=lambda did: SimpleNamespace(
                agent_id=did, name="Dev", tool_ids=(), disabled=False,
                system_prompt=(), mcp_tools=(), skill_ids=(), available_sub_agent_ids=(),
            )
        ),
        llm_registry_gateway=llm_reg,
        conversation_repository=conv_repo,
        prompt_snippet_gateway=SimpleNamespace(get_snippet=lambda n: SimpleNamespace(content="")),
        local_tool_gateway=SimpleNamespace(list_tools=lambda **kwargs: []),
        mcp_client_gateway=None,
        skill_gateway=None,
        llm_request_service=llm_service,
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
        event_publisher=event_publisher,
    )

    request = AgentExecutionRequest(
        thread_id="th_1",
        current_working_directory="G:/project/agent",
        agent_definition_id="def_1",
        llm_provider_id="ark_Agent_Plan",
        llm_model_binding_id="kimi-k3.1-pro",
        user_parts=(),
        user_parts_meta=(),
        task_id="task_1",
        conversation_id="conv_1",
        communication_stream_id="stream-test",
    )

    from agent_runtime.agent.agent_execution_engine import _AgentExecutionInterruptState

    result = await engine._run_agent_instance(
        task=task,
        instance=inst,
        request=request,
        interrupt_state=_AgentExecutionInterruptState(),
    )

    # 1. LLM should be called exactly ONCE (no fallback retry)
    assert llm_service.call_count == 1

    # 2. Gateway pause_task and pause_agent_instance should be invoked
    gateway.pause_task.assert_called_with("task_1")
    gateway.pause_agent_instance.assert_called_with("inst_1")

    # 3. Task paused event published with reason plain_text_completed
    event_calls = [c[0][1] for c in event_publisher.publish.call_args_list]
    assert "agent.task.paused" in event_calls

@pytest.mark.asyncio
async def test_execution_engine_empty_assistant_response_is_discarded_and_retried():
    now = datetime.now(timezone.utc)
    inst = AgentInstance(
        instance_id="inst_empty",
        task_id="task_empty",
        thread_id="th_empty",
        current_working_directory="G:/project/agent",
        agent_definition_id="def_1",
        llm_provider_id="ark_Agent_Plan",
        llm_model_binding_id="kimi-k3.1-pro",
        conversation_id="conv_empty",
        trace_id="tr_empty",
        status=AGENT_INSTANCE_STATUS_RUNNING,
        pending_user_messages=(),
        created_at=now,
        updated_at=now,
    )
    task = AgentTask(
        task_id="task_empty",
        root_agent_instance_id="inst_empty",
        agent_instance_ids=("inst_empty",),
        status=AGENT_TASK_STATUS_UNFINISHED,
        created_at=now,
        updated_at=now,
    )

    gateway = MagicMock()
    gateway.get_agent_instance.return_value = inst
    gateway.get_task.return_value = task
    gateway.drain_agent_instance_user_messages.return_value = (inst, ())

    conv_repo = MagicMock()
    conv = Conversation(id="conv_empty", general_system_prompt_template_id="general")
    conv_repo.get = AsyncMock(return_value=conv)
    conv_repo.save = AsyncMock()

    class _MockLlmService:
        def __init__(self):
            self.call_count = 0

        async def send_prompt(self, request):
            self.call_count += 1
            if self.call_count == 1:
                # First turn: returns invalid empty assistant message
                empty_msg = AssistantMessage(content=[TextPart("")], source_provider="openai_responses")
                return LlmPromptResponse(
                    raw_response={"output": [{"type": "message", "status": "completed"}]},
                    assistant_message=empty_msg,
                    provider_id="ark_Agent_Plan",
                    binding_id="kimi-k3.1-pro",
                    model_id="kimi-k3.1-pro",
                    model_alias="kimi-k3.1-pro",
                )
            else:
                # Second turn: returns valid plain text completion
                valid_msg = AssistantMessage(content=[TextPart("重试后成功输出内容。")], source_provider="openai_responses")
                return LlmPromptResponse(
                    raw_response={"output": [{"type": "message", "status": "completed"}]},
                    assistant_message=valid_msg,
                    provider_id="ark_Agent_Plan",
                    binding_id="kimi-k3.1-pro",
                    model_id="kimi-k3.1-pro",
                    model_alias="kimi-k3.1-pro",
                )

    llm_service = _MockLlmService()
    model_info = SimpleNamespace(
        provider_id="ark_Agent_Plan",
        binding_id="kimi-k3.1-pro",
        model_id="kimi-k3.1-pro",
        model_alias="kimi-k3.1-pro",
        api_format="openai_responses",
        supported_input_modalities=("text",),
    )
    llm_reg = SimpleNamespace(
        resolve_candidate_runtime_policy=lambda p, b: model_info,
        resolve_provider_model=lambda p, m: model_info,
        resolve_agent_execution_policy=lambda d: ((model_info,), "degrade"),
    )

    event_publisher = MagicMock()
    event_publisher.publish = AsyncMock()

    engine = AgentExecutionEngine(
        runtime_gateway=gateway,
        agent_definition_gateway=SimpleNamespace(
            get_agent_definition=lambda did: SimpleNamespace(
                agent_id=did, name="Dev", tool_ids=(), disabled=False,
                system_prompt=(), mcp_tools=(), skill_ids=(), available_sub_agent_ids=(),
            )
        ),
        llm_registry_gateway=llm_reg,
        conversation_repository=conv_repo,
        prompt_snippet_gateway=SimpleNamespace(get_snippet=lambda n: SimpleNamespace(content="")),
        local_tool_gateway=SimpleNamespace(list_tools=lambda **kwargs: []),
        mcp_client_gateway=None,
        skill_gateway=None,
        llm_request_service=llm_service,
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
        event_publisher=event_publisher,
    )

    request = AgentExecutionRequest(
        thread_id="th_empty",
        current_working_directory="G:/project/agent",
        agent_definition_id="def_1",
        llm_provider_id="ark_Agent_Plan",
        llm_model_binding_id="kimi-k3.1-pro",
        user_parts=(),
        user_parts_meta=(),
        task_id="task_empty",
        conversation_id="conv_empty",
        communication_stream_id="stream-empty",
    )

    from agent_runtime.agent.agent_execution_engine import _AgentExecutionInterruptState

    result = await engine._run_agent_instance(
        task=task,
        instance=inst,
        request=request,
        interrupt_state=_AgentExecutionInterruptState(),
    )

    # 1. LLM should be called TWICE (1st empty discarded, 2nd valid succeeded)
    assert llm_service.call_count == 2

    # 2. In conversation.messages, there should be ONLY 1 assistant message, and it's the valid one!
    # The empty message was never adopted into the conversation!
    asst_messages = [m for m in conv.messages if isinstance(m, AssistantMessage)]
    assert len(asst_messages) == 1
    assert asst_messages[0].content[0].text == "重试后成功输出内容。"
