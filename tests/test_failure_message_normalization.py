# -*- coding: utf-8 -*-
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_READY,
    AGENT_INSTANCE_STATUS_RUNNING,
    AgentInstance,
)
from agent_runtime.agent.agent_task import (
    AGENT_TASK_STATUS_COMPLETED,
    AGENT_TASK_STATUS_FAILED,
    AGENT_TASK_STATUS_UNFINISHED,
    AgentTask,
)
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import (
    SqliteAgentRuntimeRepository,
)
from agent_runtime.llm_client.llm_request_service import (
    LlmProviderModelServiceUnavailable,
)


class DummyReadError(Exception):
    pass


def test_agent_instance_failure_message_whitespace_normalization() -> None:
    now = datetime.now(timezone.utc)
    # 1. 实例化时首尾空格被自动清洗
    instance = AgentInstance(
        instance_id="inst-001",
        task_id="task-001",
        thread_id="thread-001",
        current_working_directory="/test/workspace",
        agent_definition_id="def-001",
        llm_provider_id="provider-openai",
        llm_model_binding_id="gpt-4o",
        conversation_id="conv-001",
        trace_id="trace-001",
        status=AGENT_INSTANCE_STATUS_READY,
        failure_message="  some failure message with trailing spaces   \n",
        created_at=now,
        updated_at=now,
    )
    assert instance.failure_message == "some failure message with trailing spaces"

    # 2. 全空白字符串仍拒绝
    with pytest.raises(ValueError, match="failure_message 不能是空白字符串"):
        AgentInstance(
            instance_id="inst-002",
            task_id="task-001",
            thread_id="thread-001",
            current_working_directory="/test/workspace",
            agent_definition_id="def-001",
            llm_provider_id="provider-openai",
            llm_model_binding_id="gpt-4o",
            conversation_id="conv-001",
            trace_id="trace-001",
            status=AGENT_INSTANCE_STATUS_READY,
            failure_message="   \t\n  ",
            created_at=now,
            updated_at=now,
        )

    # 3. transition_to 状态流转时首尾空格被自动清洗，不抛 ValueError
    running_instance = instance.transition_to(AGENT_INSTANCE_STATUS_RUNNING)
    assert running_instance.status == AGENT_INSTANCE_STATUS_RUNNING

    interrupted_instance = running_instance.transition_to(
        AGENT_INSTANCE_STATUS_READY,
        failure_message="  LLM 异常: cause=ReadError:  \n",
    )
    assert interrupted_instance.status == AGENT_INSTANCE_STATUS_READY
    assert interrupted_instance.failure_message == "LLM 异常: cause=ReadError:"


def test_agent_task_failure_message_whitespace_normalization() -> None:
    now = datetime.now(timezone.utc)
    # 1. 任务实例化
    task = AgentTask(
        task_id="task-001",
        root_agent_instance_id="inst-001",
        agent_instance_ids=("inst-001",),
        status=AGENT_TASK_STATUS_UNFINISHED,
        created_at=now,
        updated_at=now,
    )

    # 2. transition_to FAILED 时首尾空格被自动清洗
    failed_task = task.transition_to(
        AGENT_TASK_STATUS_FAILED,
        failure_message="  任务执行失败: 网络超时   \t",
    )
    assert failed_task.status == AGENT_TASK_STATUS_FAILED
    assert failed_task.failure_message == "任务执行失败: 网络超时"

    # 3. transition_to FAILED 时全空白拒绝
    with pytest.raises(ValueError, match="failure_message 不能是空白字符串"):
        task.transition_to(
            AGENT_TASK_STATUS_FAILED,
            failure_message="   \n\t",
        )


def test_llm_provider_model_service_unavailable_cause_formatting() -> None:
    # cause 为空字符串的异常（如 ReadError()）
    exc_empty_cause = LlmProviderModelServiceUnavailable(
        provider_id="opencode",
        binding_id="deepseek-v4-flash",
        attempt_count=1,
        cause=DummyReadError(),
    )
    msg = str(exc_empty_cause)
    assert msg.endswith("cause=DummyReadError")
    assert not msg.endswith(" ")
    assert ": DummyReadError" not in msg

    # cause 具有文本详情的异常
    exc_with_cause = LlmProviderModelServiceUnavailable(
        provider_id="opencode",
        binding_id="deepseek-v4-flash",
        attempt_count=1,
        cause=Exception("connection reset by peer"),
    )
    msg_with_cause = str(exc_with_cause)
    assert "cause=Exception: connection reset by peer" in msg_with_cause
    assert not msg_with_cause.endswith(" ")


def test_agent_runtime_service_interrupt_strips_failure_message(tmp_path: Path) -> None:
    repo = SqliteAgentRuntimeRepository(tmp_path)
    service = AgentRuntimeService(repo)
    now = datetime.now(timezone.utc)

    task = AgentTask(
        task_id="task-srv-001",
        root_agent_instance_id="inst-srv-001",
        agent_instance_ids=("inst-srv-001",),
        status=AGENT_TASK_STATUS_UNFINISHED,
        created_at=now,
        updated_at=now,
    )
    repo.save_task(task)

    instance = AgentInstance(
        instance_id="inst-srv-001",
        task_id="task-srv-001",
        thread_id="thread-srv-001",
        current_working_directory="/test",
        agent_definition_id="def-001",
        llm_provider_id="provider-openai",
        llm_model_binding_id="gpt-4o",
        conversation_id="conv-srv-001",
        trace_id="trace-srv-001",
        status=AGENT_INSTANCE_STATUS_RUNNING,
        created_at=now,
        updated_at=now,
    )
    repo.save_agent_instance(instance)

    # 验证 interrupt_agent_instance 传入带末尾空格的消息能成功执行并持久化清洗后的文本
    interrupted = service.interrupt_agent_instance(
        "inst-srv-001",
        "LLM 服务商调用失败: cause=ReadError:  \n",
    )
    assert interrupted.status == AGENT_INSTANCE_STATUS_READY
    assert interrupted.failure_message == "LLM 服务商调用失败: cause=ReadError:"

    # 从仓储重新读取验证
    reloaded = repo.get_agent_instance("inst-srv-001")
    assert reloaded is not None
    assert reloaded.status == AGENT_INSTANCE_STATUS_READY
    assert reloaded.failure_message == "LLM 服务商调用失败: cause=ReadError:"
