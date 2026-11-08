# -*- coding: utf-8 -*-
"""LACP 两点模型（创建钩子注册 / 释放钩子注销）的行为测试。"""
from __future__ import annotations

import asyncio
import sqlite3
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.agent_runtime_service import (
    AgentInstanceLifecycleObserver,
    AgentRuntimeService,
)
from agent_runtime.agent.infrastructure.in_memory_agent_runtime_repository import (
    InMemoryAgentRuntimeRepository,
)
from agent_runtime.lacp.bridge import AgentRuntimeLacpBridge, LacpAgentInstanceLifecycleObserver
from agent_runtime.lacp.client import LacpClient
from agent_runtime.lacp.config import LacpConfig
from agent_runtime.lacp.models import LacpInstanceRegistration
from agent_runtime.lacp.registration_registry import LacpRegistrationRegistry
from agent_runtime.lacp.settings_repository import (
    LacpRuntimeSettings,
    LacpSettingsRepository,
)


# ---------------------------------------------------------------------------
# AgentRuntimeService 生命周期钩子
# ---------------------------------------------------------------------------


class _RecordingObserver:
    def __init__(self) -> None:
        self.created: list[tuple[str, str]] = []
        self.released: list[str] = []

    def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
        self.created.append((instance_id, agent_definition_id))

    def on_agent_instance_released(self, instance_ids) -> None:
        self.released.extend(instance_ids)


def _make_service(observer: _RecordingObserver | None = None) -> AgentRuntimeService:
    return AgentRuntimeService(InMemoryAgentRuntimeRepository(), lifecycle_observer=observer)


def _create_scene_task_with_child(service: AgentRuntimeService, *, definition_id: str = "def-main"):
    task, root = service.create_task_with_root_agent_instance(
        thread_id="thread-1",
        current_working_directory="/tmp/ws",
        agent_definition_id=definition_id,
        llm_provider_id="provider-1",
        llm_model_binding_id="binding-1",
        scene_id="scene-1",
    )
    _, child, _relation = service.create_child_agent_instance(
        task_id=task.task_id,
        parent_instance_id=root.instance_id,
        thread_id="thread-2",
        current_working_directory="/tmp/ws",
        agent_definition_id=definition_id,
        llm_provider_id="provider-1",
        llm_model_binding_id="binding-1",
    )
    return task, root, child


def test_observer_protocol_satisfied_by_lacp_observer() -> None:
    assert isinstance(LacpAgentInstanceLifecycleObserver(
        lacp_client=AsyncMock(),
        runtime_gateway=SimpleNamespace(),
        agent_definition_gateway=SimpleNamespace(),
        settings_repository=SimpleNamespace(),
    ), AgentInstanceLifecycleObserver)


def test_create_hooks_notify_observer_with_definition_id() -> None:
    observer = _RecordingObserver()
    service = _make_service(observer)
    task, root, child = _create_scene_task_with_child(service)

    assert observer.created == [
        (root.instance_id, "def-main"),
        (child.instance_id, "def-main"),
    ]


def test_release_child_hook_notifies_released_ids() -> None:
    observer = _RecordingObserver()
    service = _make_service(observer)
    task, root, child = _create_scene_task_with_child(service)

    service.release_child_agent_instance(root.instance_id, child.instance_id, reason="test")

    assert observer.released == [child.instance_id]
    # root 实体保留，不触发释放
    assert service.get_agent_instance(root.instance_id) is not None


def test_scene_task_completion_releases_children_but_not_root() -> None:
    observer = _RecordingObserver()
    service = _make_service(observer)
    task, root, child = _create_scene_task_with_child(service)

    updated_task, _root = service.complete_scene_task_and_reset_root_agent_instance(
        task.task_id, root.instance_id
    )

    assert observer.released == [child.instance_id]
    assert updated_task.status == "completed"


def test_observer_exception_does_not_break_release() -> None:
    class _BrokenObserver:
        def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
            raise RuntimeError("boom")

        def on_agent_instance_released(self, instance_ids) -> None:
            raise RuntimeError("boom")

    service = _make_service(_BrokenObserver())
    task, root, child = _create_scene_task_with_child(service)

    # 钩子异常被吞掉，释放/创建仍完成
    service.release_child_agent_instance(root.instance_id, child.instance_id, reason="test")
    with pytest.raises(KeyError):
        service.get_agent_instance(child.instance_id)


# ---------------------------------------------------------------------------
# LacpClient：断线注销记账 + 连接后 pending drain
# ---------------------------------------------------------------------------


def _make_client(tmp_path) -> tuple[LacpClient, LacpRegistrationRegistry, LacpConfig]:
    config = LacpConfig(enabled=True, registry_url="wss://relay.test/ws", api_key="key")
    registry = LacpRegistrationRegistry(lambda: str(tmp_path / "lacp_drain"))
    client = LacpClient(config_accessor=lambda: config, registration_registry=registry)
    return client, registry, config


@pytest.mark.asyncio
async def test_unregister_offline_marks_unregistering(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-a"))
    registry.mark_registered("inst-a")

    # WS 未连接：本地注销意图落账，等待连接后补发
    await client.unregister_instance("inst-a")

    item = registry.get_registration("inst-a")
    assert item is not None
    assert item.enabled is False
    assert item.status == "unregistering"


@pytest.mark.asyncio
async def test_unregister_online_ack_marks_disabled(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-a"))
    registry.mark_registered("inst-a")
    client._ws = object()  # 模拟在线
    client._send_request = AsyncMock(return_value={"type": "unregister_ack"})

    await client.unregister_instance("inst-a")

    item = registry.get_registration("inst-a")
    assert item is not None
    assert item.status == "disabled"
    frame = client._send_request.await_args.args[0]
    assert frame["type"] == "unregister"
    assert frame["instance_id"] == "inst-a"


@pytest.mark.asyncio
async def test_unregister_send_failure_keeps_unregistering(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-a"))
    registry.mark_registered("inst-a")
    client._ws = object()
    client._send_request = AsyncMock(side_effect=TimeoutError())

    with pytest.raises(TimeoutError):
        await client.unregister_instance("inst-a")

    item = registry.get_registration("inst-a")
    assert item is not None
    assert item.status == "unregistering"


@pytest.mark.asyncio
async def test_reconcile_replays_all_desired_registrations_and_counts_current_connection(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    # inst-a：未完成注册；inst-b：历史已注册；inst-d：历史失败，三者都仍是期望注册。
    registry.upsert_enabled(_registration("inst-a"))
    registry.upsert_enabled(_registration("inst-b"))
    registry.mark_registered("inst-b")
    registry.upsert_enabled(_registration("inst-d"))
    registry.mark_failed("inst-d", error_message="timeout")
    # 历史 registered 不会在未连接时贡献实时计数。
    assert client.registered_count == 0
    # inst-c：待注销；inst-e：已禁用，均不得进入注册重放。
    registry.upsert_enabled(_registration("inst-c"))
    registry.mark_registered("inst-c")
    registry.mark_unregistering("inst-c")
    registry.upsert_enabled(_registration("inst-e"))
    registry.mark_unregistered("inst-e")
    client._ws = object()
    sent_register_ids: list[str] = []

    async def fake_send_request(frame, *, expected_type):
        assert expected_type in {"register_ack", "unregister_ack"}
        if expected_type == "register_ack":
            sent_register_ids.append(frame["instance_id"])
            return {"type": "register_ack", "success": True}
        return {"type": "unregister_ack"}

    client._send_request = fake_send_request

    await client._process_pending_registrations()

    assert sent_register_ids == ["inst-a", "inst-b", "inst-d"]
    assert client.registered_count == 3
    assert client.is_instance_registered("inst-b") is True
    assert registry.get_registration("inst-c").status == "disabled"
    assert registry.get_registration("inst-e").status == "disabled"


@pytest.mark.asyncio
async def test_shutdown_clears_current_connection_registrations_without_erasing_desired_state(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-a"))
    client._ws = SimpleNamespace(close=AsyncMock())
    client._send_request = AsyncMock(return_value={"type": "register_ack", "success": True})
    await client._register_one(registry.get_registration("inst-a"))
    assert client.registered_count == 1

    await client.shutdown()

    assert client.registered_count == 0
    assert client.is_instance_registered("inst-a") is False
    # 持久化状态仅用于恢复和诊断，不再代表当前在线。
    assert registry.get_registration("inst-a").status == "registered"
    assert registry.get_registration("inst-a").enabled is True


@pytest.mark.asyncio
async def test_late_register_ack_from_superseded_connection_does_not_restore_count(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-a"))
    client._ws = object()
    request_started = asyncio.Event()
    release_ack = asyncio.Event()

    async def fake_send_request(frame, *, expected_type):
        request_started.set()
        await release_ack.wait()
        return {"type": "register_ack", "success": True}

    client._send_request = fake_send_request
    pending = asyncio.create_task(client._register_one(registry.get_registration("inst-a")))
    await request_started.wait()
    client._connection_generation += 1
    client._active_registered_ids.clear()
    release_ack.set()

    with pytest.raises(RuntimeError, match="superseded"):
        await pending
    assert client.registered_count == 0
    assert registry.get_registration("inst-a").status == "registering"


@pytest.mark.asyncio
async def test_bridge_counts_only_existing_desired_instances_and_disables_orphan_on_reconcile(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-existing"))
    registry.mark_registered("inst-existing")
    registry.upsert_enabled(_registration("inst-orphan"))
    registry.upsert_enabled(_registration("inst-disabled"))
    registry.mark_unregistered("inst-disabled")

    def get_agent_instance(instance_id: str):
        if instance_id in {"inst-existing", "inst-disabled"}:
            return SimpleNamespace(instance_id=instance_id)
        raise KeyError(instance_id)

    bridge = AgentRuntimeLacpBridge(
        lacp_client=client,
        registration_registry=registry,
        runtime_gateway=SimpleNamespace(get_agent_instance=get_agent_instance),
        agent_definition_gateway=SimpleNamespace(),
    )
    client._ws = object()
    client._send_request = AsyncMock(return_value={"type": "register_ack", "success": True})
    await client._process_pending_registrations()

    assert bridge.registration_counts() == (1, 1)
    assert registry.get_registration("inst-orphan").enabled is False
    assert registry.get_registration("inst-orphan").status == "disabled"
    assert client._send_request.await_count == 1
    assert client._send_request.await_args.args[0]["instance_id"] == "inst-existing"


@pytest.mark.asyncio
async def test_drain_unregister_failure_keeps_pending(tmp_path) -> None:
    client, registry, _ = _make_client(tmp_path)
    registry.upsert_enabled(_registration("inst-c"))
    registry.mark_registered("inst-c")
    registry.mark_unregistering("inst-c")

    async def fake_send_request(frame, *, expected_type):
        raise TimeoutError()

    client._send_request = fake_send_request

    await client._process_pending_registrations()

    assert registry.get_registration("inst-c").status == "unregistering"


def _registration(instance_id: str) -> LacpInstanceRegistration:
    return LacpInstanceRegistration(
        instance_id=instance_id,
        role_name="role",
        description="desc",
        workspace="/tmp/ws",
    )


# ---------------------------------------------------------------------------
# LacpAgentInstanceLifecycleObserver：创建判定 + 注册/注销投递
# ---------------------------------------------------------------------------


class _StubSettingsRepository:
    def __init__(self, settings: LacpRuntimeSettings) -> None:
        self._settings = settings

    def get_settings(self) -> LacpRuntimeSettings:
        return self._settings


def _settings(enabled: bool = True, definitions=("def-main",)) -> LacpRuntimeSettings:
    return LacpRuntimeSettings(
        enabled=enabled,
        registry_url="https://relay.test",
        api_key="key",
        updated_at=None,
        auto_register_definition_ids=tuple(definitions),
    )


def _instance(instance_id: str, definition_id: str) -> AgentInstance:
    return AgentInstance(
        instance_id=instance_id,
        task_id="task-1",
        thread_id="thread-1",
        current_working_directory="/tmp/ws",
        agent_definition_id=definition_id,
        llm_provider_id="provider-1",
        llm_model_binding_id="binding-1",
        conversation_id=None,
        trace_id="trace-1",
    )


def _make_observer(settings: LacpRuntimeSettings) -> tuple[LacpAgentInstanceLifecycleObserver, AsyncMock]:
    client = AsyncMock()
    runtime_gateway = SimpleNamespace(
        get_agent_instance=lambda instance_id: _instance(instance_id, "def-main")
    )
    definition_gateway = SimpleNamespace(
        get_agent_definition=lambda agent_id: SimpleNamespace(
            name="Main", description="main agent", agent_id=agent_id
        )
    )
    observer = LacpAgentInstanceLifecycleObserver(
        lacp_client=client,
        runtime_gateway=runtime_gateway,
        agent_definition_gateway=definition_gateway,
        settings_repository=_StubSettingsRepository(settings),
    )
    return observer, client


@pytest.mark.asyncio
async def test_observer_registers_created_instance_when_definition_in_list() -> None:
    observer, client = _make_observer(_settings(enabled=True, definitions=("def-main",)))

    observer.on_agent_instance_created("inst-1", "def-main")
    await _wait_for(lambda: client.register_instance.called)

    registration = client.register_instance.await_args.args[0]
    assert registration.instance_id == "inst-1"
    assert registration.enabled is True
    assert registration.role_name == "Main"


@pytest.mark.asyncio
async def test_observer_skips_registration_when_definition_not_in_list() -> None:
    observer, client = _make_observer(_settings(enabled=True, definitions=("other",)))

    observer.on_agent_instance_created("inst-1", "def-main")
    await asyncio.sleep(0.05)

    client.register_instance.assert_not_called()


@pytest.mark.asyncio
async def test_observer_skips_registration_when_lacp_disabled() -> None:
    observer, client = _make_observer(_settings(enabled=False))

    observer.on_agent_instance_created("inst-1", "def-main")
    await asyncio.sleep(0.05)

    client.register_instance.assert_not_called()


@pytest.mark.asyncio
async def test_observer_unregisters_released_instances() -> None:
    observer, client = _make_observer(_settings())

    observer.on_agent_instance_released(["inst-1", "inst-2"])
    await _wait_for(lambda: client.unregister_instance.call_count >= 2)

    assert client.unregister_instance.await_args_list[0].args == ("inst-1",)
    assert client.unregister_instance.await_args_list[1].args == ("inst-2",)


async def _wait_for(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(0.01)


# ---------------------------------------------------------------------------
# 设置存储：自动注册清单
# ---------------------------------------------------------------------------


def test_settings_repository_persists_auto_register_definition_ids(tmp_path) -> None:
    repository = LacpSettingsRepository(lambda: str(tmp_path / "lacp_settings"))

    repository.save_settings(
        enabled=True,
        registry_url="https://relay.test",
        api_key="key",
        auto_register_definition_ids=["coder", "coder", " reviewer ", ""],
    )

    settings = repository.get_settings()
    assert settings.auto_register_definition_ids == ("coder", "reviewer")


def test_settings_repository_migrates_legacy_schema(tmp_path) -> None:
    db_path = tmp_path / "lacp_settings" / "lacp_settings.db"
    db_path.parent.mkdir(parents=True)
    # 先按旧 schema 建库写入一行（无 auto_register_definition_ids 列）
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE lacp_settings ("
        " id INTEGER PRIMARY KEY CHECK (id = 1),"
        " enabled INTEGER NOT NULL,"
        " registry_url TEXT NOT NULL,"
        " api_key TEXT,"
        " updated_at TEXT NOT NULL)"
    )
    conn.execute(
        "INSERT INTO lacp_settings (id, enabled, registry_url, api_key, updated_at) "
        "VALUES (1, 1, 'https://legacy.test', 'legacy-key', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    repository = LacpSettingsRepository(lambda: str(tmp_path / "lacp_settings"))
    settings = repository.get_settings()
    assert settings.enabled is True
    assert settings.registry_url == "https://legacy.test"
    assert settings.auto_register_definition_ids == ()

    repository.save_settings(
        enabled=True,
        registry_url="https://legacy.test",
        api_key="legacy-key",
        auto_register_definition_ids=["coder"],
    )
    assert repository.get_settings().auto_register_definition_ids == ("coder",)


def test_settings_repository_caches_repeated_reads_without_reconnecting_sqlite(tmp_path, monkeypatch) -> None:
    repository = LacpSettingsRepository(lambda: str(tmp_path / "lacp_settings"))
    connect_calls = 0
    original_connect = sqlite3.connect

    def counting_connect(*args, **kwargs):
        nonlocal connect_calls
        connect_calls += 1
        return original_connect(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", counting_connect)
    assert repository.get_settings().enabled is False
    assert repository.get_settings().enabled is False
    assert connect_calls == 0

    repository.save_settings(
        enabled=True,
        registry_url="https://cached.test",
        api_key="cached-key",
        auto_register_definition_ids=["builder"],
    )
    assert connect_calls == 1
    assert repository.get_settings().registry_url == "https://cached.test"
    assert repository.get_settings().registry_url == "https://cached.test"
    assert connect_calls == 1
