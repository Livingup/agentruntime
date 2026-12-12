from typing import Any
from unittest.mock import AsyncMock, MagicMock
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.north_gateway.agent_runtime_rest_adapter import create_agent_runtime_router
from agent_runtime.conversation_message.message.models import CompactionMessage, Conversation, UserMessage, TextPart


def _native_compaction(content=()):
    return CompactionMessage(
        content=content, source_provider="openai_responses",
        raw={"type": "compaction", "encrypted_content": "native-test-state"},
    )


def _make_candidate(api_format: str = "openai_responses"):
    cand = MagicMock()
    cand.provider_id = "test-provider"
    cand.model_binding_id = "test-binding"
    cand.resolved_model = MagicMock(api_format=api_format)
    return cand


def _make_client(
    instance: AgentInstance,
    current_policy: MagicMock,
    target_policy: MagicMock,
    conversation: Conversation | None = None,
    task: Any = None,
):
    gateway = MagicMock()
    gateway.get_agent_instance.return_value = instance
    gateway.switch_agent_instance_llm_policy.return_value = instance
    if task is not None:
        gateway.get_task.return_value = task
    else:
        default_task = MagicMock()
        default_task.is_terminal = False
        gateway.get_task.return_value = default_task

    def resolve_policy(group_id: str):
        if group_id == instance.llm_policy_group_id:
            return current_policy
        return target_policy

    llm_registry = MagicMock()
    llm_registry.resolve_execution_policy.side_effect = resolve_policy
    llm_registry.resolve_policy_group.return_value = MagicMock(
        llm_policy_group_id="target_group",
        llm_provider_id="target_provider",
        llm_model_binding_id="target_binding",
    )

    conv_repo = None
    if conversation is not None:
        conv_repo = MagicMock()
        conv_repo.get = AsyncMock(return_value=conversation)

    app = FastAPI()
    app.include_router(
        create_agent_runtime_router(
            gateway=gateway,
            llm_registry_gateway=llm_registry,
            conversation_repository=conv_repo,
        ),
        prefix="/api/agent-runtime",
    )
    app.state.switch = gateway.switch_agent_instance_llm_policy
    return TestClient(app)


def test_switch_from_non_cloud_to_cloud_compaction_succeeds():
    instance = AgentInstance(
        instance_id="inst-1",
        task_id="task-1",
        thread_id="thread-1",
        current_working_directory=".",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="bind-1",
        conversation_id="conv-1",
        trace_id="trace-1",
        llm_policy_group_id="non_cloud_group",
    )
    current_policy = MagicMock(
        enable_openai_responses_compact=False,
        candidates=(_make_candidate("openai_chat_completions"),),
    )
    target_policy = MagicMock(
        enable_openai_responses_compact=True,
        candidates=(_make_candidate("openai_responses"),),
    )
    conv = Conversation(
        id="conv-1",
        messages=[UserMessage(content=[TextPart(text="hello")])],
        general_system_prompt_template_id="tpl-1",
    )

    client = _make_client(instance, current_policy, target_policy, conv)
    resp = client.patch(
        "/api/agent-runtime/instances/inst-1/llm-policy",
        json={"llm_policy_group_id": "cloud_group"},
    )
    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize('current_enabled', [True, False])
@pytest.mark.parametrize(('message', 'target_enabled', 'api', 'supports', 'expected'), [
    (UserMessage(content=[TextPart('compaction')]), False, 'openai_chat_completions', False, 200),
    (CompactionMessage(content=[TextPart('local summary')]), False, 'openai_responses', False, 200),
    (_native_compaction(), False, 'openai_responses', False, 400),
    (_native_compaction(), False, 'openai_responses', True, 400),
    (_native_compaction(), False, 'openai_chat_completions', False, 400),
    (_native_compaction(), True, 'openai_responses', False, 400),
    (_native_compaction([TextPart('fallback')]), False, 'openai_responses', False, 400),
    (_native_compaction(), True, 'openai_responses', True, 200),
])
def test_switch_checks_actual_history_and_target(current_enabled, message, target_enabled, api, supports, expected):
    instance = AgentInstance(
        instance_id="inst-1",
        task_id="task-1",
        thread_id="thread-1",
        current_working_directory=".",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="bind-1",
        conversation_id="conv-1",
        trace_id="trace-1",
        llm_policy_group_id="cloud_group",
    )
    current_policy = MagicMock(enable_openai_responses_compact=current_enabled)
    candidate = _make_candidate(api)
    candidate.resolved_model.support_openai_responses_compact = supports
    target_policy = MagicMock(
        policy_group_id='target_group', enable_openai_responses_compact=target_enabled,
        candidates=(candidate,),
    )
    conv = Conversation(
        id='conv-1', messages=[message, UserMessage(content=[TextPart('later')])],
        general_system_prompt_template_id='tpl-1',
    )
    client = _make_client(instance, current_policy, target_policy, conv)
    resp = client.patch('/api/agent-runtime/instances/inst-1/llm-policy',
                        json={'llm_policy_group_id': 'target_group'})
    assert resp.status_code == expected, resp.text
    if expected == 400:
        assert resp.json()['code'] == 'openai_compaction_incompatible'
        assert '云端流内压缩消息' in resp.json()['detail']
        assert 'native-test-state' not in resp.text
        client.app.state.switch.assert_not_called()
    else:
        client.app.state.switch.assert_called_once()
        assert client.app.state.switch.call_args.kwargs['llm_policy_group_id'] == 'target_group'


def test_switch_from_cloud_to_non_cloud_without_messages_succeeds():
    instance = AgentInstance(
        instance_id="inst-1",
        task_id="task-1",
        thread_id="thread-1",
        current_working_directory=".",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="bind-1",
        conversation_id="conv-1",
        trace_id="trace-1",
        llm_policy_group_id="cloud_group",
    )
    current_policy = MagicMock(
        enable_openai_responses_compact=True,
        candidates=(_make_candidate("openai_responses"),),
    )
    target_policy = MagicMock(
        enable_openai_responses_compact=False,
        candidates=(_make_candidate("openai_chat_completions"),),
    )
    conv = Conversation(
        id="conv-1",
        messages=[],
        general_system_prompt_template_id="tpl-1",
    )

    client = _make_client(instance, current_policy, target_policy, conv)
    resp = client.patch(
        "/api/agent-runtime/instances/inst-1/llm-policy",
        json={"llm_policy_group_id": "non_cloud_group"},
    )
    assert resp.status_code == 200, resp.text


def test_switch_from_cloud_to_non_cloud_when_task_is_terminal_succeeds():
    instance = AgentInstance(
        instance_id="inst-1",
        task_id="task-1",
        thread_id="thread-1",
        current_working_directory=".",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="bind-1",
        conversation_id="conv-1",
        trace_id="trace-1",
        llm_policy_group_id="cloud_group",
    )
    current_policy = MagicMock(
        enable_openai_responses_compact=True,
        candidates=(_make_candidate("openai_responses"),),
    )
    target_policy = MagicMock(
        enable_openai_responses_compact=False,
        candidates=(_make_candidate("openai_chat_completions"),),
    )
    # 会话中虽然有历史消息，但关联任务已处于终态 (is_terminal = True)
    conv = Conversation(
        id="conv-1",
        messages=[_native_compaction()],
        general_system_prompt_template_id="tpl-1",
    )
    terminal_task = MagicMock(task_id="task-1", is_terminal=True)

    client = _make_client(instance, current_policy, target_policy, conv, task=terminal_task)
    resp = client.patch(
        "/api/agent-runtime/instances/inst-1/llm-policy",
        json={"llm_policy_group_id": "non_cloud_group"},
    )
    assert resp.status_code == 200, resp.text
