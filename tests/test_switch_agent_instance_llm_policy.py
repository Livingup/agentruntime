from typing import Any
from unittest.mock import AsyncMock, MagicMock
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.north_gateway.agent_runtime_rest_adapter import create_agent_runtime_router
from agent_runtime.conversation_message.message.models import Conversation, UserMessage, TextPart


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


def test_switch_from_cloud_to_non_cloud_with_messages_forbidden():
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
        messages=[UserMessage(content=[TextPart(text="hello")])],
        general_system_prompt_template_id="tpl-1",
    )

    client = _make_client(instance, current_policy, target_policy, conv)
    resp = client.patch(
        "/api/agent-runtime/instances/inst-1/llm-policy",
        json={"llm_policy_group_id": "non_cloud_group"},
    )
    assert resp.status_code == 400
    assert "当前会话已存在消息" in resp.text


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
        messages=[UserMessage(content=[TextPart(text="previous task message")])],
        general_system_prompt_template_id="tpl-1",
    )
    terminal_task = MagicMock(task_id="task-1", is_terminal=True)

    client = _make_client(instance, current_policy, target_policy, conv, task=terminal_task)
    resp = client.patch(
        "/api/agent-runtime/instances/inst-1/llm-policy",
        json={"llm_policy_group_id": "non_cloud_group"},
    )
    assert resp.status_code == 200, resp.text
