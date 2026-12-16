# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_IDLE,
    AGENT_INSTANCE_STATUS_RUNNING,
    AGENT_INSTANCE_STATUS_WAITING,
)
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import (
    SqliteAgentRuntimeRepository,
)
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    AttachSceneRequest,
    CreateChildAgentInstanceRequest,
    DetachSceneRequest,
)
from agent_runtime.agent.north_gateway.agent_runtime_gateway_impl import (
    AgentRuntimeGatewayImpl,
)
from agent_runtime.communication.communication_service import CommunicationService
from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
from agent_runtime.communication.north_gateway.communication_gateway_impl import (
    CommunicationGatewayImpl,
)
from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import (
    SqliteConversationRepository,
)
from agent_runtime.conversation_message.message.models import (
    Conversation,
    TextPart,
    UserMessage,
)
from agent_runtime.file_io import FileIoFactory
from agent_runtime.scene.scene_session_registry import SceneSessionRegistry
from agent_runtime.server import (
    SCENE_VACANT_IDLE_EXPIRATION_SECONDS,
    can_scene_session_expire,
    unload_expired_scene_runtime_memory,
)
from agent_runtime.sqlite_engine import SqliteEngineFactory


class _MemoryOnlyCommunicationRepo:
    def create_stream(self, stream):  # noqa: ANN001
        raise AssertionError("memory mode must not touch sqlite repository")

    def save_stream(self, stream):  # noqa: ANN001
        raise AssertionError("memory mode must not touch sqlite repository")

    def get_stream(self, stream_id: str):
        raise AssertionError("memory mode must not touch sqlite repository")

    def append_message(self, message):  # noqa: ANN001
        raise AssertionError("memory mode must not touch sqlite repository")

    def list_messages(self, stream_id: str, *, after_seq: int = 0, limit: int = 500):
        raise AssertionError("memory mode must not touch sqlite repository")

    def list_latest_messages(self, stream_id: str, *, limit: int = 500):
        raise AssertionError("memory mode must not touch sqlite repository")


def _fake_scene_gateway() -> SimpleNamespace:
    return SimpleNamespace(
        get_scene=lambda workspace_path, scene_id: SimpleNamespace(
            scene_id=scene_id,
            workspace_path=workspace_path,
            bound_agent_definition_id="def-main",
            status="active",
        )
    )


def _build_communication_gateway() -> CommunicationGatewayImpl:
    hub = InMemoryCommunicationEventHub(
        enable_idle_reclaimer=False,
        stream_idle_shrink_events=64,
    )
    service = CommunicationService(_MemoryOnlyCommunicationRepo(), hub, storage_mode="memory")
    return CommunicationGatewayImpl(service)


@pytest.mark.asyncio
async def test_waiting_user_input_vacant_30min_unloads_memory_only_and_resumes_intact(tmp_path: Path) -> None:
    sql_engine = SqliteEngineFactory.create()
    file_io = FileIoFactory.create()
    try:
        rt_repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=sql_engine)
        rt_service = AgentRuntimeService(rt_repo)
        comm_gateway = _build_communication_gateway()
        rt_gateway = AgentRuntimeGatewayImpl(
            rt_service,
            scene_gateway=_fake_scene_gateway(),
            communication_gateway=comm_gateway,
        )
        conv_repo = SqliteConversationRepository(
            tmp_path / "conversations",
            sqlite_engine=sql_engine,
            file_io_service=file_io,
        )

        scene_id = "scene-mobile-1"
        attach_resp = await rt_gateway.aattach_scene(
            scene_id,
            AttachSceneRequest(
                workspace_path=str(tmp_path),
                fallback_llm_provider_id="prov-1",
                fallback_llm_model_binding_id="bind-1",
            ),
        )
        task_id = attach_resp.task.task_id
        root_id = attach_resp.instance.instance_id
        stream_id = attach_resp.communication_stream_id

        # 创建持久化会话与消息，并填充内存 LRU 缓存
        conv = Conversation(id="conv-mobile-1", general_system_prompt_template_id="runtime.general")
        conv.append_message(UserMessage(content=(TextPart("移动端布置的任务"),)))
        await conv_repo.create(
            conv,
            task_id=task_id,
            thread_id=attach_resp.instance.thread_id,
            agent_id="def-main",
            agent_instance_id=root_id,
        )
        await conv_repo.get(conv.id)
        cache_key = (task_id, conv.id)
        assert conv_repo._messages_file_lines.get(cache_key) is not None
        assert conv_repo._message_log_seen.get(cache_key) is not None

        # 绑定 conversation、派生未释放子 Agent、并让 root 进入 waiting(user_input)
        await rt_gateway.abind_agent_instance_conversation(root_id, conv.id)
        _task, child, _rel = await rt_gateway.acreate_child_agent_instance(
            CreateChildAgentInstanceRequest(
                task_id=task_id,
                parent_instance_id=root_id,
                child_instance_id="child-sub-1",
                thread_id="thread-child-1",
                current_working_directory=str(tmp_path),
                agent_definition_id="def-sub",
                llm_provider_id="prov-1",
                llm_model_binding_id="bind-1",
            )
        )
        await rt_gateway.astart_task(task_id)
        running_root = await rt_gateway.astart_agent_instance(root_id)
        waiting_root = await rt_gateway.acommit_execution_state(
            root_id,
            task_id=task_id,
            version=running_root.status_version,
            status=AGENT_INSTANCE_STATUS_WAITING,
            request={
                "interaction_id": "inter-decide-1",
                "question": {"text": "<p>请确认是否继续执行？</p>", "text_format": "html"},
                "options": [{"id": "opt-yes", "label": "继续"}],
                "allow_free_text": True,
            },
        )
        assert waiting_root.status == AGENT_INSTANCE_STATUS_WAITING
        assert waiting_root.waiting_reason == "user_input"
        assert waiting_root.active_interaction is not None

        # 向通信流发布超过 64 条事件
        for i in range(100):
            await comm_gateway.publish_message(
                _publish_req(stream_id, f"msg-{i}", root_id),
            )
        diag_before = comm_gateway.get_stream_diagnostics(stream_id)
        ring_before = int(diag_before["ring_event_count"])
        assert ring_before >= 100
        old_next_seq = diag_before["next_seq"]
        assert old_next_seq == ring_before + 1

        # 模拟移动端打开后断开，并推进超过 30 分钟
        expired_sessions = []
        t0 = datetime.now(timezone.utc).timestamp() + 10.0

        def can_expire(session):
            return can_scene_session_expire(
                session,
                rt_gateway,
                now=t0 + SCENE_VACANT_IDLE_EXPIRATION_SECONDS + 5.0,
            )

        registry = SceneSessionRegistry(
            on_expired=expired_sessions.append,
            can_expire=can_expire,
            stale_timeout=120.0,
            sweep_interval=5.0,
        )
        with patch("agent_runtime.scene.scene_session_registry.time.time", return_value=t0):
            cid = registry.open_session(
                scene_id,
                str(tmp_path),
                client_session_id="mobile-tab-1",
                client_kind="mobile-web",
            )
        with patch("agent_runtime.scene.scene_session_registry.time.time", return_value=t0 + 1.0):
            registry.close_session(scene_id, cid)

        # 未满 30 分钟不触发
        with patch(
            "agent_runtime.scene.scene_session_registry.time.time",
            return_value=t0 + SCENE_VACANT_IDLE_EXPIRATION_SECONDS - 10.0,
        ):
            assert can_scene_session_expire(
                registry.list_sessions()[0],
                rt_gateway,
                now=t0 + SCENE_VACANT_IDLE_EXPIRATION_SECONDS - 10.0,
            ) is False

        # 超过 30 分钟后 sweep 命中并触发纯内存卸载
        with patch(
            "agent_runtime.scene.scene_session_registry.time.time",
            return_value=t0 + SCENE_VACANT_IDLE_EXPIRATION_SECONDS + 5.0,
        ):
            registry._sweep_once()

        assert len(expired_sessions) == 1
        assert registry.list_sessions() == []

        unload_result = await unload_expired_scene_runtime_memory(
            expired_sessions[0],
            scene_session_registry=registry,
            agent_runtime_gateway=rt_gateway,
            conversation_repository=conv_repo,
            communication_gateway=comm_gateway,
        )
        assert unload_result["skipped"] is False
        assert unload_result["evicted_conversation_caches"] == 2
        assert unload_result["shrunk_stream_events"] == ring_before - 64

        # 关键断言：业务任务、实例、待决策交互、子 Agent 与持久化历史全部完好保留
        persisted_task = await rt_gateway.aget_task(task_id)
        assert persisted_task.status == "unfinished"
        assert persisted_task.is_terminal is False

        persisted_root = await rt_gateway.aget_agent_instance(root_id)
        assert persisted_root.status == AGENT_INSTANCE_STATUS_WAITING
        assert persisted_root.waiting_reason == "user_input"
        assert persisted_root.conversation_id == conv.id
        assert persisted_root.active_interaction is not None
        assert persisted_root.active_interaction["interaction_id"] == "inter-decide-1"

        persisted_child = await rt_gateway.aget_agent_instance(child.instance_id)
        assert persisted_child.instance_id == child.instance_id

        # 进程内 LRU 缓存已卸载，且通信流 ring 收缩至 <= 64 但不回退 next_seq
        assert conv_repo._messages_file_lines.get(cache_key) is None
        assert conv_repo._message_log_seen.get(cache_key) is None

        diag_after = comm_gateway.get_stream_diagnostics(stream_id)
        assert diag_after["ring_event_count"] <= 64
        assert diag_after["next_seq"] == old_next_seq

        # 磁盘会话可从持久化存储完整重载
        reloaded_conv = await conv_repo.get(conv.id)
        assert len(reloaded_conv.messages) == 1
        assert reloaded_conv.messages[0].content[0].text == "移动端布置的任务"

        # 用户重新打开场景，无缝恢复原任务、root、交互与 conversation_id
        reattach_resp = await rt_gateway.aattach_scene(
            scene_id,
            AttachSceneRequest(workspace_path=str(tmp_path)),
        )
        assert reattach_resp.mode == "resumed"
        assert reattach_resp.task.task_id == task_id
        assert reattach_resp.instance.instance_id == root_id
        assert reattach_resp.instance.conversation_id == conv.id
        assert reattach_resp.instance.waiting_reason == "user_input"
        assert reattach_resp.instance.active_interaction["interaction_id"] == "inter-decide-1"

        # 发布新消息 seq 严格延续不回退
        next_msg = await comm_gateway.publish_message(
            _publish_req(stream_id, "after-reattach", root_id),
        )
        assert next_msg.seq == old_next_seq
    finally:
        await file_io.aclose()
        await sql_engine.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["idle", "waiting_external_event"])
async def test_idle_and_waiting_external_event_vacant_unload_keeps_unfinished_task(
    tmp_path: Path,
    mode: str,
) -> None:
    sql_engine = SqliteEngineFactory.create()
    file_io = FileIoFactory.create()
    try:
        rt_repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=sql_engine)
        rt_service = AgentRuntimeService(rt_repo)
        comm_gateway = _build_communication_gateway()
        rt_gateway = AgentRuntimeGatewayImpl(
            rt_service,
            scene_gateway=_fake_scene_gateway(),
            communication_gateway=comm_gateway,
        )
        conv_repo = SqliteConversationRepository(
            tmp_path / "conversations",
            sqlite_engine=sql_engine,
            file_io_service=file_io,
        )

        scene_id = f"scene-{mode}"
        attach_resp = await rt_gateway.aattach_scene(
            scene_id,
            AttachSceneRequest(
                workspace_path=str(tmp_path),
                fallback_llm_provider_id="prov-1",
                fallback_llm_model_binding_id="bind-1",
            ),
        )
        task_id = attach_resp.task.task_id
        root_id = attach_resp.instance.instance_id

        conv = Conversation(id=f"conv-{mode}", general_system_prompt_template_id="runtime.general")
        conv.append_message(UserMessage(content=(TextPart(f"msg-{mode}"),)))
        await conv_repo.create(
            conv,
            task_id=task_id,
            thread_id=attach_resp.instance.thread_id,
            agent_id="def-main",
            agent_instance_id=root_id,
        )
        await rt_gateway.abind_agent_instance_conversation(root_id, conv.id)
        await rt_gateway.astart_task(task_id)
        running_root = await rt_gateway.astart_agent_instance(root_id)

        if mode == "idle":
            await rt_gateway.acommit_execution_state(
                root_id,
                task_id=task_id,
                version=running_root.status_version,
                status=AGENT_INSTANCE_STATUS_IDLE,
            )
        else:
            await rt_gateway.acommit_execution_state(
                root_id,
                task_id=task_id,
                version=running_root.status_version,
                status=AGENT_INSTANCE_STATUS_WAITING,
            )

        session = SimpleNamespace(
            scene_id=scene_id,
            workspace_path=str(tmp_path),
            vacant_since_at=100.0,
        )
        registry = SceneSessionRegistry(on_expired=lambda _s: None)
        result = await unload_expired_scene_runtime_memory(
            session,
            scene_session_registry=registry,
            agent_runtime_gateway=rt_gateway,
            conversation_repository=conv_repo,
            communication_gateway=comm_gateway,
        )
        assert result["skipped"] is False

        persisted_task = await rt_gateway.aget_task(task_id)
        persisted_root = await rt_gateway.aget_agent_instance(root_id)
        assert persisted_task.status == "unfinished"
        assert persisted_root.conversation_id == conv.id
        if mode == "idle":
            assert persisted_root.status == AGENT_INSTANCE_STATUS_IDLE
        else:
            assert persisted_root.status == AGENT_INSTANCE_STATUS_WAITING
            assert persisted_root.waiting_reason == "external_event"
        reloaded = await conv_repo.get(conv.id)
        assert len(reloaded.messages) == 1
    finally:
        await file_io.aclose()
        await sql_engine.aclose()


def test_can_scene_session_expire_guards() -> None:
    now = 5000.0
    old_time = datetime.fromtimestamp(1000.0, tz=timezone.utc)
    recent_time = datetime.fromtimestamp(now - 60.0, tz=timezone.utc)
    session = SimpleNamespace(scene_id="scene-guard", vacant_since_at=1000.0)

    def _task(*, updated_at=old_time):
        return SimpleNamespace(
            task_id="task-1",
            agent_instance_ids=("inst-1",),
            created_at=old_time,
            updated_at=updated_at,
            started_at=old_time,
            paused_at=old_time,
            finished_at=None,
            failed_at=None,
        )

    def _instance(*, status=AGENT_INSTANCE_STATUS_IDLE, updated_at=old_time):
        return SimpleNamespace(
            instance_id="inst-1",
            status=status,
            created_at=old_time,
            updated_at=updated_at,
            started_at=old_time,
            paused_at=old_time,
            finished_at=None,
            failed_at=None,
        )

    # 1. running 实例阻止卸载
    gw_running = SimpleNamespace(
        list_scene_tasks=lambda _sid: [_task()],
        get_agent_instance=lambda _iid: _instance(status=AGENT_INSTANCE_STATUS_RUNNING),
    )
    assert can_scene_session_expire(session, gw_running, now=now) is False

    # 2. 30 分钟内有 task/instance 活动阻止卸载
    gw_recent_task = SimpleNamespace(
        list_scene_tasks=lambda _sid: [_task(updated_at=recent_time)],
        get_agent_instance=lambda _iid: _instance(),
    )
    assert can_scene_session_expire(session, gw_recent_task, now=now) is False

    gw_recent_inst = SimpleNamespace(
        list_scene_tasks=lambda _sid: [_task()],
        get_agent_instance=lambda _iid: _instance(updated_at=recent_time),
    )
    assert can_scene_session_expire(session, gw_recent_inst, now=now) is False

    # 3. 异常保守跳过
    def _boom(_sid: str):
        raise RuntimeError("db busy")

    gw_error = SimpleNamespace(
        list_scene_tasks=_boom,
        get_agent_instance=lambda _iid: _instance(),
    )
    assert can_scene_session_expire(session, gw_error, now=now) is False

    # 4. 全部满足则允许卸载
    gw_ok = SimpleNamespace(
        list_scene_tasks=lambda _sid: [_task()],
        get_agent_instance=lambda _iid: _instance(),
    )
    assert can_scene_session_expire(session, gw_ok, now=now) is True


@pytest.mark.asyncio
async def test_unload_toctou_and_active_subscriber_protections(tmp_path: Path) -> None:
    sql_engine = SqliteEngineFactory.create()
    file_io = FileIoFactory.create()
    try:
        rt_repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=sql_engine)
        rt_service = AgentRuntimeService(rt_repo)
        comm_gateway = _build_communication_gateway()
        rt_gateway = AgentRuntimeGatewayImpl(
            rt_service,
            scene_gateway=_fake_scene_gateway(),
            communication_gateway=comm_gateway,
        )
        conv_repo = SqliteConversationRepository(
            tmp_path / "conversations",
            sqlite_engine=sql_engine,
            file_io_service=file_io,
        )

        scene_id = "scene-toctou"
        attach_resp = await rt_gateway.aattach_scene(
            scene_id,
            AttachSceneRequest(
                workspace_path=str(tmp_path),
                fallback_llm_provider_id="prov-1",
                fallback_llm_model_binding_id="bind-1",
            ),
        )
        task_id = attach_resp.task.task_id
        root_id = attach_resp.instance.instance_id
        stream_id = attach_resp.communication_stream_id

        conv = Conversation(id="conv-toctou", general_system_prompt_template_id="runtime.general")
        conv.append_message(UserMessage(content=(TextPart("toctou"),)))
        await conv_repo.create(
            conv,
            task_id=task_id,
            thread_id=attach_resp.instance.thread_id,
            agent_id="def-main",
            agent_instance_id=root_id,
        )
        await conv_repo.get(conv.id)
        cache_key = (task_id, conv.id)
        for i in range(80):
            await comm_gateway.publish_message(_publish_req(stream_id, f"ev-{i}", root_id))
        initial_ring_count = comm_gateway.get_stream_diagnostics(stream_id)["ring_event_count"]
        assert initial_ring_count >= 80

        session = SimpleNamespace(scene_id=scene_id, workspace_path=str(tmp_path), vacant_since_at=1.0)
        registry = SceneSessionRegistry(on_expired=lambda _s: None)

        # 1. 新客户端已重新 open_session -> 跳过卸载
        registry.open_session(scene_id, str(tmp_path), client_session_id="client-new")
        res_open = await unload_expired_scene_runtime_memory(
            session,
            scene_session_registry=registry,
            agent_runtime_gateway=rt_gateway,
            conversation_repository=conv_repo,
            communication_gateway=comm_gateway,
        )
        assert res_open["skipped"] is True
        assert conv_repo._messages_file_lines.get(cache_key) is not None
        assert comm_gateway.get_stream_diagnostics(stream_id)["ring_event_count"] == initial_ring_count

        # 2. 客户端离开但实例已转为 running -> 跳过卸载
        registry.close_session(scene_id, "client-new")
        await rt_gateway.astart_task(task_id)
        await rt_gateway.astart_agent_instance(root_id)
        ring_before_running_unload = comm_gateway.get_stream_diagnostics(stream_id)["ring_event_count"]
        res_running = await unload_expired_scene_runtime_memory(
            session,
            scene_session_registry=registry,
            agent_runtime_gateway=rt_gateway,
            conversation_repository=conv_repo,
            communication_gateway=comm_gateway,
        )
        assert res_running["skipped"] is True
        assert conv_repo._messages_file_lines.get(cache_key) is not None
        assert comm_gateway.get_stream_diagnostics(stream_id)["ring_event_count"] == ring_before_running_unload

        # 3. 通信流存在活跃订阅者时 reclaim_idle_stream 返回 0 不收缩
        sub = comm_gateway.subscribe_messages(stream_id, after_seq=0)
        first = await anext(sub)
        assert first.seq == 1
        assert comm_gateway.reclaim_idle_stream(stream_id) == 0
        assert comm_gateway.get_stream_diagnostics(stream_id)["ring_event_count"] == ring_before_running_unload
        await sub.aclose()
    finally:
        await file_io.aclose()
        await sql_engine.aclose()


@pytest.mark.asyncio
async def test_explicit_stop_still_cancels_unfinished_task(tmp_path: Path) -> None:
    sql_engine = SqliteEngineFactory.create()
    try:
        rt_repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=sql_engine)
        rt_service = AgentRuntimeService(rt_repo)
        rt_gateway = AgentRuntimeGatewayImpl(rt_service, scene_gateway=_fake_scene_gateway())

        scene_id = "scene-explicit-stop"
        attach_resp = await rt_gateway.aattach_scene(
            scene_id,
            AttachSceneRequest(
                workspace_path=str(tmp_path),
                fallback_llm_provider_id="prov-1",
                fallback_llm_model_binding_id="bind-1",
            ),
        )
        await rt_gateway.astart_task(attach_resp.task.task_id)

        detached = await rt_gateway.adetach_scene(
            scene_id,
            DetachSceneRequest(workspace_path=str(tmp_path)),
        )
        assert detached.cancelled_task_count == 1
        assert (await rt_gateway.aget_task(attach_resp.task.task_id)).status == "failed"
    finally:
        await sql_engine.aclose()


def _publish_req(stream_id: str, text: str, instance_id: str):
    from agent_runtime.communication.north_gateway.communication_contracts import (
        PublishCommunicationMessageRequest,
    )

    return PublishCommunicationMessageRequest(
        stream_id=stream_id,
        message_type="agent.lifecycle.message",
        payload={"text": text},
        metadata={"agent_instance_id": instance_id},
    )
