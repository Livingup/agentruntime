from agent_runtime.conversation_message.message.models import AssistantMessage, UserMessage, ToolMessage, TextPart, replace_message
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output
from dataclasses import FrozenInstanceError
from unittest.mock import AsyncMock
import pytest
from agent_runtime.conversation_message.message.models import AgentDefinitionMessage, SystemMessage
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
import asyncio
from types import SimpleNamespace

from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine, _AgentExecutionInterruptState
from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.agent_task import AgentTask
from agent_runtime.agent_definition.agent_definition import AgentDefinition
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext
from agent_runtime.conversation_message.message.models import (
    Conversation,
    CompactionMessage,
    ROLE_ASSISTANT,
    ROLE_USER,
    TextPart,
    TextPartMeta,
    ToolUsePart,
    Message,
)
from agent_runtime.input_modality import INPUT_MODALITY_TEXT
from agent_runtime.llm_api_protocol import API_FORMAT_OPENAI_RESPONSES
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
from agent_runtime.subagent.subagent_runtime import SubagentRuntime


class _NoopToolDispatcher:
    async def build_llm_tools(self, **_kwargs):
        return ()


class _NoopLocalToolGateway:
    def list_tools(self, *, public_only: bool = False, group_by: bool = False):
        return []


class _AppendingLlmRequestService:
    def __init__(self) -> None:
        self.request_message_count: int | None = None
        self.request_metadata: dict[str, object] | None = None

    async def send_prompt(self, request):
        self.request_message_count = len(request.conversation.messages)
        self.request_metadata = dict(request.communication_context.metadata)
        assistant_message = AssistantMessage(content=[ToolUsePart(name='create_subagent', input={'agent_definition_id': 'assistant', 'initial_message': '处理子任务'}, tool_use_id='tool-call-create-subagent')], source_provider=request.resolved_model.api_format)
        return LlmPromptResponse(
            raw_response={},
            assistant_message=assistant_message,
            provider_id=request.resolved_model.provider_id,
            binding_id=request.resolved_model.binding_id,
            model_id=request.resolved_model.model_id,
            model_alias=request.resolved_model.model_alias,
        )


def test_llm_request_base_message_count_is_snapshot_before_assistant_tool_call() -> None:
    async def run_case() -> None:
        llm_request_service = _AppendingLlmRequestService()
        engine = AgentExecutionEngine(
            runtime_gateway=object(),
            agent_definition_gateway=SimpleNamespace(get_agent_definition=lambda aid: AgentDefinition(agent_id=aid)),
            llm_registry_gateway=object(),
            conversation_repository=object(),
            prompt_snippet_gateway=object(),
            local_tool_gateway=_NoopLocalToolGateway(),
            mcp_client_gateway=None,
            skill_gateway=None,
            llm_request_service=llm_request_service,
            tool_dispatcher=_NoopToolDispatcher(),
            trace_recorder=object(),
        )
        conversation = Conversation(id='parent-conversation', general_system_prompt_template_id='runtime.general')
        conversation.append_message(UserMessage(content=[TextPart('用户第一轮')]), [TextPartMeta()])
        conversation.append_message(
            AssistantMessage(content=[TextPart('父 Agent 第一轮回复')], source_provider=API_FORMAT_OPENAI_RESPONSES)
        )
        conversation.append_message(UserMessage(content=[TextPart('用户第二轮')]), [TextPartMeta()])
        base_message_count = len(conversation.messages)

        result = await engine._send_prompt_with_policy_failover(
            task=AgentTask(
                task_id="task-parent",
                root_agent_instance_id="agent-parent",
                agent_instance_ids=("agent-parent",),
            ),
            trace_path="trace.md",
            conversation=conversation,
            agent_definition=AgentDefinition(agent_id="parent-agent"),
            instance=AgentInstance(
                instance_id="agent-parent",
                task_id="task-parent",
                thread_id="thread-parent",
                current_working_directory="D:/project/agent",
                agent_definition_id="parent-agent",
                llm_provider_id="provider-a",
                llm_model_binding_id="binding-a",
                conversation_id=conversation.id,
                trace_id="trace-parent",
            ),
            resolved_candidates=(
                SimpleNamespace(
                    provider_id="provider-a",
                    binding_id="binding-a",
                    model_id="model-a",
                    model_alias="model-a",
                    api_format=API_FORMAT_OPENAI_RESPONSES,
                    supported_input_modalities=(INPUT_MODALITY_TEXT,),
                ),
            ),
            unsupported_modality_strategy="degrade",
            render_options={},
            request_overrides={},
            communication_context=RuntimeCommunicationContext(
                stream_id="stream-parent",
                actor_type="agent_instance",
                actor_id="agent-parent",
                metadata={
                    "task_id": "task-parent",
                    "agent_instance_id": "agent-parent",
                    "conversation_id": conversation.id,
                    "conversation_history_copy_message_count": 0,
                },
            ),
            interrupt_state=_AgentExecutionInterruptState(),
            execution_frame_id=None,
        )

        assert llm_request_service.request_message_count == base_message_count
        assert llm_request_service.request_metadata is not None
        assert llm_request_service.request_metadata["conversation_history_copy_message_count"] == base_message_count
        assert result.conversation_history_copy_message_count == base_message_count
        assert len(result.conversation.messages) == base_message_count
        accept_prompt_response(result.conversation, result.response)
        assert len(result.conversation.messages) == base_message_count + 1

    asyncio.run(run_case())


@pytest.mark.asyncio
@pytest.mark.parametrize(('history', 'target_api', 'enabled', 'supports', 'expected'), [
    ('native', 'openai_responses', False, False, 'extract'),
    ('native', 'openai_responses', False, True, 'extract'),
    ('native', 'openai_responses', True, False, 'extract'),
    ('native', 'openai_chat_completions', False, False, 'extract'),
    ('native', 'openai_responses', True, True, 'copy'),
    ('outside', 'openai_responses', False, False, 'copy'),
    ('local', 'openai_responses', False, False, 'copy'),
    ('long', 'openai_responses', False, False, 'extract'),
    ('exhausted', 'openai_responses', False, False, 'fail'),
])
async def test_seed_replays_or_extracts_actual_prefix(history, target_api, enabled, supports, expected):
    from agent_runtime.focus_context.inner_brain_binding import get_t0_handler

    native = CompactionMessage(content=(), source_provider=API_FORMAT_OPENAI_RESPONSES,
                               raw={'type': 'compaction', 'encrypted_content': 'opaque-test-state'})
    local = CompactionMessage(content=[TextPart('plain text summary')])
    messages = [native, UserMessage(content=[TextPart('short')])]
    if history == 'outside':
        messages = [messages[1], native]
    elif history == 'local':
        messages[0] = local
    elif history == 'long':
        messages = [UserMessage(content=[TextPart('长' * 30000)])]
    prefix = messages[:1] if history == 'outside' else messages
    conversation = Conversation(id='parent', messages=messages, general_system_prompt_template_id='runtime.general')
    repo = SimpleNamespace(get=AsyncMock(return_value=conversation), create=AsyncMock())
    parent_model = SimpleNamespace(api_format=API_FORMAT_OPENAI_RESPONSES, support_openai_responses_compact=True)
    child_model = SimpleNamespace(api_format=target_api, support_openai_responses_compact=supports)

    def resolve(group_id):
        is_parent = group_id == 'parent-policy'
        return SimpleNamespace(enable_openai_responses_compact=is_parent or enabled, candidates=(
            SimpleNamespace(resolved_model=parent_model if is_parent else child_model),
        ))

    async def send_prompt(request):
        assert request.resolved_model is parent_model
        assert request.conversation.messages[:len(prefix)] == prefix
        content = [TextPart('no submission')] if history == 'exhausted' else [ToolUsePart(
            name='submit_extracted_context', tool_use_id='extract',
            input={'background_markdown': 'child background', 'retained_resource_ids': []},
        )]
        return LlmPromptResponse(
            raw_response={}, assistant_message=AssistantMessage(content=content, source_provider=parent_model.api_format),
            provider_id='p', binding_id='b', model_id='m', model_alias='m',
        )

    async def execute_tool(request):
        assert request.tool_name == 'submit_extracted_context'
        output = get_t0_handler().submit_extracted_context(**request.params)
        return SimpleNamespace(success=True, output=output)

    send = AsyncMock(side_effect=send_prompt)
    engine = SimpleNamespace(
        _llm_request_service=SimpleNamespace(send_prompt=send),
        _tool_dispatcher=SimpleNamespace(_local_tool_gateway=SimpleNamespace(execute_tool=execute_tool)),
        refresh_conversation_statistics=AsyncMock(),
    )
    runtime = SubagentRuntime(
        runtime_gateway=None, agent_definition_gateway=None, event_publisher=None,
        llm_registry_gateway=SimpleNamespace(resolve_execution_policy=resolve),
        execution_engine=engine, conversation_repository=repo,
    )
    seed = runtime._seed_child_conversation_from_parent_prefix(
        parent=SimpleNamespace(instance_id='p', conversation_id='parent', task_id='t',
                               llm_policy_group_id='parent-policy', current_working_directory='.'),
        parent_agent_name='parent', child_instance_id='c', child_thread_id='thread',
        child_agent_definition_id='assistant', parent_conversation_id='parent',
        conversation_history_copy_message_count=len(prefix), child_llm_selection={'llm_policy_group_id': 'target'},
    )
    if expected == 'fail':
        with pytest.raises(ValueError, match='T0'):
            await seed
        assert send.await_count == 5
        repo.create.assert_not_awaited()
    else:
        await seed
        repo.create.assert_awaited_once()
        child = repo.create.await_args.args[0]
        assert isinstance(child.messages[-2], SystemMessage)
        assert isinstance(child.messages[-1], AgentDefinitionMessage)
        if expected == 'extract':
            send.assert_awaited_once()
            summary, = child.messages[:-2]
            assert isinstance(summary, CompactionMessage) and summary.raw is None
            assert 'child background' in summary.content[0].text
            assert child.get_bound_provider() is None
            assert child.state.focus_state['compaction_sources'][summary.message_id]['tier'] == 't0'
        else:
            send.assert_not_awaited()
            assert child.messages[:-2] == prefix
    assert conversation.messages == messages


def test_seed_child_conversation_copies_parent_prefix_into_independent_conversation() -> None:
    async def run_case() -> None:
        parent_conversation = Conversation(id='parent-conversation', general_system_prompt_template_id='runtime.general')
        for index in range(4):
            parent_conversation.append_message(
                UserMessage(content=[TextPart(f'父会话消息 {index}')]),
                [TextPartMeta()],
            )

        class _ConversationRepository:
            def __init__(self) -> None:
                self.created_conversation: Conversation | None = None
                self.create_kwargs: dict[str, object] | None = None

            async def get(self, conversation_id: str) -> Conversation:
                assert conversation_id == parent_conversation.id
                return parent_conversation

            async def create(self, conversation: Conversation, **kwargs):
                self.created_conversation = conversation
                self.create_kwargs = dict(kwargs)

        repository = _ConversationRepository()
        runtime = SubagentRuntime(
            runtime_gateway=object(),
            agent_definition_gateway=SimpleNamespace(get_agent_definition=lambda aid: AgentDefinition(agent_id=aid)),
            llm_registry_gateway=object(),
            execution_engine=SimpleNamespace(refresh_conversation_statistics=AsyncMock()),
            event_publisher=object(),
            conversation_repository=repository,
        )
        child_conversation_id = await runtime._seed_child_conversation_from_parent_prefix(
            parent=SimpleNamespace(
                instance_id="agent-parent",
                task_id="task-parent",
                conversation_id=parent_conversation.id,
                current_working_directory="G:/workspace",
            ),
            parent_agent_name="父Agent",
            child_instance_id="agent-child",
            child_thread_id="thread-child",
            child_agent_definition_id="assistant",
            parent_conversation_id=parent_conversation.id,
            conversation_history_copy_message_count=3,
        )

        assert repository.created_conversation is not None
        child_conversation = repository.created_conversation
        assert child_conversation_id == child_conversation.id
        assert child_conversation.id != parent_conversation.id
        assert len(child_conversation.messages) == 5
        assert isinstance(child_conversation.messages[-1], AgentDefinitionMessage)
        assert child_conversation.messages[-1].agent_definition_id == "assistant"
        assert child_conversation.tool_ids == parent_conversation.tool_ids
        assert repository.create_kwargs == {
            "task_id": "task-parent",
            "thread_id": "thread-child",
            "agent_id": "assistant",
            "agent_instance_id": "agent-child",
        }
        boundary_message = child_conversation.messages[-2]
        assert isinstance(boundary_message, SystemMessage)
        assert "agent-parent" in boundary_message.content[0].text
        assert "not you" in boundary_message.content[0].text
        assert child_conversation.messages[0] is not parent_conversation.messages[0]
        with pytest.raises(FrozenInstanceError):
            child_conversation.messages[0].content[0].text = "子会话独立修改"
        assert parent_conversation.messages[0].content[0].text == "父会话消息 0"

    asyncio.run(run_case())


def test_seed_child_conversation_boundary_message_closes_conversation_state() -> None:
    async def run_case() -> None:
        parent_conversation = Conversation(id='parent-conversation', general_system_prompt_template_id='runtime.general')

        class _ConversationRepository:
            def __init__(self) -> None:
                self.created_conversation: Conversation | None = None

            async def get(self, conversation_id: str) -> Conversation:
                assert conversation_id == parent_conversation.id
                return parent_conversation

            async def create(self, conversation: Conversation, **_kwargs):
                self.created_conversation = conversation

        repository = _ConversationRepository()
        runtime = SubagentRuntime(
            runtime_gateway=object(),
            agent_definition_gateway=SimpleNamespace(get_agent_definition=lambda aid: AgentDefinition(agent_id=aid)),
            llm_registry_gateway=object(),
            execution_engine=SimpleNamespace(refresh_conversation_statistics=AsyncMock()),
            event_publisher=object(),
            conversation_repository=repository,
        )
        await runtime._seed_child_conversation_from_parent_prefix(
            parent=SimpleNamespace(
                instance_id="agent-parent",
                task_id="task-parent",
                conversation_id=parent_conversation.id,
                current_working_directory="G:/workspace",
            ),
            parent_agent_name="父Agent",
            child_instance_id="agent-child",
            child_thread_id="thread-child",
            child_agent_definition_id="assistant",
            parent_conversation_id=parent_conversation.id,
            conversation_history_copy_message_count=0,
        )

        assert repository.created_conversation is not None
        child_conversation = repository.created_conversation
        assert len(child_conversation.messages) == 2
        assert isinstance(child_conversation.messages[0], SystemMessage)
        assert child_conversation.state.modalities == [INPUT_MODALITY_TEXT]

    asyncio.run(run_case())
