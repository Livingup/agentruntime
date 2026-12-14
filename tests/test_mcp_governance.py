"""MCP 服务治理回归测试：单服务并发护栏与监控、按需唤醒与空闲回收、Push 通知与 Ping 探活。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import math
import time
from types import SimpleNamespace
import sys

import httpx

from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp import types
from mcp.server import Server
from mcp.shared.exceptions import McpError
from mcp.shared.memory import create_client_server_memory_streams
import pytest

from agent_runtime.infrastructure.runtime_resource_stages import (
    ResourceStage,
    ResourceStageSubscription,
)
from agent_runtime.mcp.mcp_client.infrastructure import mcp_session_manager as session_module
from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import (
    McpSessionManager,
    _ManagedConnection,
)
from agent_runtime.mcp.mcp_client.infrastructure.yaml_mcp_service_repository import (
    YamlMcpServiceRepository,
)
from agent_runtime.mcp.mcp_client.mcp_client_service import McpClientService
from agent_runtime.mcp.mcp_client.mcp_metadata_cache import (
    JsonMcpMetadataSnapshotRepository,
    McpMetadataRegistry,
)
from agent_runtime.mcp.mcp_client.mcp_metadata_refresh_manager import McpMetadataRefreshManager
from agent_runtime.mcp.mcp_client.mcp_service_definition import (
    MCP_DEFAULT_IDLE_TIMEOUT_SECONDS,
    MCP_LIFECYCLE_MODE_ON_DEMAND,
    MCP_LIFECYCLE_MODE_PERSISTENT,
    McpServiceDefinition,
)
from agent_runtime.mcp.mcp_client.mcp_transport_config import (
    StdioTransportConfig,
    StreamableHttpTransportConfig,
)
from agent_runtime.mcp.mcp_client.mcp_value_objects import (
    MCP_CONNECTION_STATUS_CONNECTED,
    MCP_CONNECTION_STATUS_FAILED,
    MCP_CONNECTION_STATUS_IDLE,
    McpCallConcurrencyError,
    McpServiceCapabilities,
)
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_gateway_impl import McpClientGatewayImpl
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_rest_adapter import (
    create_mcp_config_router,
    create_mcp_router,
)
from agent_runtime.mcp.mcp_client.standalone import open_mcp_session
from agent_runtime.mcp.mcp_meta_tools import mcp_meta_tools


def _stdio_def(
    service_id: str = "gov-stdio",
    *,
    enabled: bool = True,
    lifecycle_mode: str = MCP_LIFECYCLE_MODE_PERSISTENT,
    idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS,
    max_concurrent_calls: int | None = None,
    call_queue_timeout_seconds: float | None = None,
    command: str = "fixture-cmd",
) -> McpServiceDefinition:
    return McpServiceDefinition(
        service_id=service_id,
        name=f"MCP {service_id}",
        transport=StdioTransportConfig(command=command),
        enabled=enabled,
        lifecycle_mode=lifecycle_mode,
        idle_timeout_seconds=idle_timeout_seconds,
        max_concurrent_calls=max_concurrent_calls,
        call_queue_timeout_seconds=call_queue_timeout_seconds,
    )


def test_service_definition_governance_defaults_validation_and_roundtrip(tmp_path):
    stdio = _stdio_def("svc-stdio")
    http = McpServiceDefinition(
        service_id="svc-http",
        name="HTTP",
        transport=StreamableHttpTransportConfig(url="https://example.com/mcp"),
    )
    assert stdio.effective_max_concurrent_calls == 4
    assert http.effective_max_concurrent_calls == 16
    assert stdio.effective_call_queue_timeout_seconds == 30.0
    assert stdio.lifecycle_mode == MCP_LIFECYCLE_MODE_PERSISTENT
    assert stdio.idle_timeout_seconds == http.idle_timeout_seconds == 1800
    assert McpServiceDefinition.from_dict(stdio.service_id, stdio.to_dict()).idle_timeout_seconds == 1800
    saved = _stdio_def(idle_timeout_seconds=300)
    assert McpServiceDefinition.from_dict(saved.service_id, saved.to_dict()).idle_timeout_seconds == 300

    # 默认字段精简序列化
    raw_default = stdio.to_dict()
    assert "lifecycle_mode" not in raw_default
    assert "max_concurrent_calls" not in raw_default
    assert "call_queue_timeout_seconds" not in raw_default

    # 显式策略完整往返 YAML 仓储
    repo = YamlMcpServiceRepository(lambda: str(tmp_path))
    custom = _stdio_def(
        "svc-custom",
        lifecycle_mode=MCP_LIFECYCLE_MODE_ON_DEMAND,
        idle_timeout_seconds=120,
        max_concurrent_calls=2,
        call_queue_timeout_seconds=0.0,
    )
    custom.validate()
    repo.save(custom)
    loaded = repo.find_by_id("svc-custom")
    assert loaded is not None
    assert loaded.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND
    assert loaded.idle_timeout_seconds == 120
    assert loaded.max_concurrent_calls == 2
    assert loaded.call_queue_timeout_seconds == 0.0

    # 参数边界校验
    for bad in (
        _stdio_def("bad-mode", lifecycle_mode="ephemeral"),
        _stdio_def("bad-idle-low", idle_timeout_seconds=29),
        _stdio_def("bad-idle-bool", idle_timeout_seconds=True),  # type: ignore[arg-type]
        _stdio_def("bad-conc-zero", max_concurrent_calls=0),
        _stdio_def("bad-conc-high", max_concurrent_calls=129),
        _stdio_def("bad-conc-bool", max_concurrent_calls=True),  # type: ignore[arg-type]
        _stdio_def("bad-wait-neg", call_queue_timeout_seconds=-0.1),
        _stdio_def("bad-wait-nan", call_queue_timeout_seconds=math.nan),
        _stdio_def("bad-wait-bool", call_queue_timeout_seconds=False),  # type: ignore[arg-type]
    ):
        with pytest.raises(ValueError):
            bad.validate()


def test_per_service_concurrency_gate_queue_timeout_cancel_and_no_eviction(tmp_path):
    async def scenario():
        sub = ResourceStageSubscription()
        repo = YamlMcpServiceRepository(lambda: str(tmp_path))
        manager = McpSessionManager(observe_host_metrics=True)
        service = McpClientService(repo, manager)
        defn = _stdio_def(
            "secret-svc-id",
            max_concurrent_calls=2,
            call_queue_timeout_seconds=1.5,
        )
        repo.save(defn)
        manager.configure_service_policy(defn)

        in_exec = 0
        max_exec = 0
        started_order: list[int] = []
        two_running = asyncio.Event()
        release = asyncio.Event()

        async def fake_call_tool(tool_name, arguments):
            nonlocal in_exec, max_exec
            tag = arguments["tag"]
            started_order.append(tag)
            in_exec += 1
            max_exec = max(max_exec, in_exec)
            if in_exec == 2:
                two_running.set()
            try:
                await release.wait()
                return SimpleNamespace(content=[], structuredContent={"tag": tag}, isError=False)
            finally:
                in_exec -= 1

        close = asyncio.Event()
        manager._connections["secret-svc-id"] = _ManagedConnection(
            session=SimpleNamespace(call_tool=fake_call_tool),
            capabilities=McpServiceCapabilities(server_name="s", server_version="1", supports_tools=True),
            close_event=close,
            owner_task=asyncio.create_task(close.wait()),
            definition=defn,
        )
        manager._state("secret-svc-id").status = MCP_CONNECTION_STATUS_CONNECTED

        try:
            async with asyncio.timeout(5):
                # 1. 占满 2 个并发槽位
                active_tasks = [
                    asyncio.create_task(service.call_tool("secret-svc-id", "work", {"tag": i}))
                    for i in (1, 2)
                ]
                await two_running.wait()

                # 2. limit=2 => queue_limit=4；再发 4 个进入排队
                queued_tasks = [
                    asyncio.create_task(service.call_tool("secret-svc-id", "work", {"tag": i}))
                    for i in (3, 4, 5, 6)
                ]
                for _ in range(100):
                    snap_busy = manager.capacity_snapshot()
                    if snap_busy["queued_calls"] == 4:
                        break
                    await asyncio.sleep(0.01)
                snap_busy = manager.capacity_snapshot()
                assert snap_busy["active_calls"] == 2
                assert snap_busy["queued_calls"] == 4

                # 3. 第 7 个立即因队列满快速拒绝，绝不拆健康连接
                with pytest.raises(McpCallConcurrencyError) as overflow_exc:
                    await service.call_tool("secret-svc-id", "work", {"tag": 7})
                assert overflow_exc.value.reason == "queue_full"
                assert manager.is_connected("secret-svc-id")
                assert manager.get_connection_status("secret-svc-id").retry_attempt == 0

                # 4. 取消其中一个排队中的调用，绝不泄漏槽位
                queued_tasks[1].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await queued_tasks[1]

                # 5. 放行在途调用，剩余排队完成
                release.set()
                done_active = await asyncio.gather(*active_tasks)
                done_queued = await asyncio.gather(queued_tasks[0], queued_tasks[2], queued_tasks[3])
                assert [r.structured_content["tag"] for r in done_active] == [1, 2]
                assert [r.structured_content["tag"] for r in done_queued] == [3, 5, 6]
                assert max_exec == 2
                assert set(started_order[:2]) == {1, 2}
                assert set(started_order[2:]) == {3, 5, 6}

                # 6. 测试排队超时不拆连接 + 动态调大并发即时唤醒
                release.clear()
                two_running.clear()
                short_wait_defn = _stdio_def(
                    "secret-svc-id",
                    max_concurrent_calls=2,
                    call_queue_timeout_seconds=0.05,
                )
                repo.save(short_wait_defn)
                holders = [
                    asyncio.create_task(service.call_tool("secret-svc-id", "work", {"tag": i}))
                    for i in (10, 11)
                ]
                await two_running.wait()
                with pytest.raises(McpCallConcurrencyError) as timeout_exc:
                    await service.call_tool("secret-svc-id", "work", {"tag": 12})
                assert timeout_exc.value.reason == "queue_timeout"
                assert manager.is_connected("secret-svc-id")
                assert manager.get_connection_status("secret-svc-id").retry_attempt == 0

                # 动态把并发调到 3，唤醒排队者
                grow_defn = _stdio_def(
                    "secret-svc-id",
                    max_concurrent_calls=3,
                    call_queue_timeout_seconds=1.0,
                )
                repo.save(grow_defn)
                waiter = asyncio.create_task(service.call_tool("secret-svc-id", "work", {"tag": 13}))
                for _ in range(100):
                    if manager.capacity_snapshot()["queued_calls"] >= 1:
                        break
                    await asyncio.sleep(0.01)
                manager.configure_service_policy(grow_defn)
                await asyncio.sleep(0.02)
                release.set()
                await asyncio.gather(*holders, waiter)

                snap_end = manager.capacity_snapshot()
                assert snap_end["active_calls"] == 0
                assert snap_end["queued_calls"] == 0
                assert snap_end["rejected_queue_full"] == 1
                assert snap_end["rejected_queue_timeout"] == 1
                assert snap_end["peak_active_calls"] == 3

                stage_raw = sub.snapshot()
                dumped = json.dumps(stage_raw, ensure_ascii=False)
                assert "secret-svc-id" not in dumped
                assert stage_raw["stages"][ResourceStage.MCP_CALL_EXEC.value]["finished"] >= 8
                assert stage_raw["stages"][ResourceStage.MCP_CALL_QUEUE_WAIT.value]["timed_out"] == 1
                assert stage_raw["stages"][ResourceStage.MCP_CALL_QUEUE_WAIT.value]["cancelled"] == 1
        finally:
            release.set()
            await manager.disconnect_all()
            sub.detach()

    asyncio.run(scenario())


def test_disconnect_wakes_queued_waiters_and_zero_queue_timeout_rejects_fast(tmp_path):
    async def scenario():
        repo = YamlMcpServiceRepository(lambda: str(tmp_path))
        manager = McpSessionManager(observe_host_metrics=False)
        service = McpClientService(repo, manager)
        defn = _stdio_def("fast-fail", max_concurrent_calls=1, call_queue_timeout_seconds=10.0)
        repo.save(defn)
        manager.configure_service_policy(defn)

        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_call(name, args):
            entered.set()
            await release.wait()
            return SimpleNamespace(content=[], structuredContent={"ok": True}, isError=False)

        close = asyncio.Event()
        manager._connections["fast-fail"] = _ManagedConnection(
            session=SimpleNamespace(call_tool=slow_call),
            capabilities=McpServiceCapabilities(supports_tools=True),
            close_event=close,
            owner_task=asyncio.create_task(close.wait()),
            definition=defn,
        )
        manager._state("fast-fail").status = MCP_CONNECTION_STATUS_CONNECTED

        holder = asyncio.create_task(service.call_tool("fast-fail", "slow", {}))
        await entered.wait()
        queued = asyncio.create_task(service.call_tool("fast-fail", "slow", {}))
        await asyncio.sleep(0.02)

        # 断连时排队者应立刻失败返回，而不是等待 10s
        started = time.perf_counter()
        await manager.disconnect("fast-fail")
        with pytest.raises(ConnectionError):
            await queued
        assert time.perf_counter() - started < 0.5
        release.set()
        await asyncio.gather(holder, return_exceptions=True)

        # queue_timeout=0.0 时满载即刻报 queue_full
        zero_wait = _stdio_def("fast-fail", max_concurrent_calls=1, call_queue_timeout_seconds=0.0)
        repo.save(zero_wait)
        manager.configure_service_policy(zero_wait)
        release.clear()
        entered.clear()
        close2 = asyncio.Event()
        manager._connections["fast-fail"] = _ManagedConnection(
            session=SimpleNamespace(call_tool=slow_call),
            capabilities=McpServiceCapabilities(supports_tools=True),
            close_event=close2,
            owner_task=asyncio.create_task(close2.wait()),
            definition=zero_wait,
        )
        manager._state("fast-fail").status = MCP_CONNECTION_STATUS_CONNECTED
        h2 = asyncio.create_task(service.call_tool("fast-fail", "slow", {}))
        await entered.wait()
        with pytest.raises(McpCallConcurrencyError) as exc:
            await service.call_tool("fast-fail", "slow", {})
        assert exc.value.reason == "queue_full"
        release.set()
        await h2
        await manager.disconnect_all()

    asyncio.run(scenario())


def test_rest_429_and_meta_tool_error_on_mcp_concurrency_exceeded(tmp_path):
    async def busy_call(service_id: str, tool_name: str, arguments: dict):
        raise McpCallConcurrencyError(
            service_id=service_id,
            limit=4,
            in_flight=4,
            queued=8,
            queue_limit=8,
            reason="queue_full",
        )

    fake_gateway = SimpleNamespace(call_tool=busy_call)
    app = FastAPI()
    app.include_router(create_mcp_router(fake_gateway), prefix="/api/mcp")
    client = TestClient(app)

    response = client.post("/api/mcp/demo-mcp/call-tool", json={"tool_name": "ping", "arguments": {}})
    assert response.status_code == 429

    # 验证 mcp_call_tool 元工具映射 McpConcurrencyExceeded
    previous_gateway = mcp_meta_tools._gateway
    mcp_meta_tools.configure(fake_gateway)
    try:
        req = mcp_meta_tools.McpCallToolRequest(
            problem_id="p1",
            type="read",
            service_id="demo-mcp",
            tool_name="ping",
            arguments="{}",
        )
        res = asyncio.run(mcp_meta_tools.mcp_call_tool(req))
        assert res.success is False
        assert res.error_code == "McpConcurrencyExceeded"
    finally:
        mcp_meta_tools._gateway = previous_gateway


@pytest.mark.asyncio
async def test_card_patch_and_real_stdio_wake(tmp_path):
    repo = YamlMcpServiceRepository(lambda: str(tmp_path / 'services'))
    manager = McpSessionManager(observe_host_metrics=False)
    service = McpClientService(repo, manager)
    registry = McpMetadataRegistry()
    snapshots = JsonMcpMetadataSnapshotRepository(lambda: str(tmp_path / 'metadata'))
    refresh = McpMetadataRefreshManager(service=service, registry=registry, snapshot_repository=snapshots)
    gateway = McpClientGatewayImpl(service, manager, metadata_registry=registry,
                                   snapshot_repository=snapshots, metadata_refresh_manager=refresh)
    app = FastAPI()
    app.include_router(create_mcp_config_router(gateway), prefix='/api/mcp-config')
    app.include_router(create_mcp_router(gateway), prefix='/api/mcp')
    # 在子进程入口计数，而不是只验证最终连接数。
    launches = tmp_path / 'launches.txt'
    program = '''
import os, sys
with open(sys.argv[1], 'a') as marker:
    print(os.getpid(), file=marker)
from mcp.server.fastmcp import FastMCP
server = FastMCP('isolated')
@server.tool()
def echo(value: int) -> int:
    return value
server.run(transport='stdio')
'''
    sid = 'isolated-stdio'
    cfg = f'/api/mcp-config/{sid}'
    tool = f'/api/mcp/{sid}/call-tool'
    payload = {'service_id': sid, 'name': 'Isolated', 'enabled': False,
               'transport': {'type': 'stdio', 'command': sys.executable,
                             'args': ['-u', '-c', program, str(launches)]}}
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            (await client.post('/api/mcp-config/', json=payload)).raise_for_status()
            before = (await client.get(cfg)).json()
            assert before['lifecycle_mode'] == 'persistent' and before['idle_timeout_seconds'] == 1800
            (await client.patch(cfg, json={'lifecycle_mode': 'on_demand'})).raise_for_status()
            after = (await client.get(cfg)).json()
            assert not after['enabled'] and after['transport'] == before['transport']
            (await client.post(cfg + '/enable')).raise_for_status()
            await gateway.connect_all_enabled()
            await refresh.refresh_once()
            assert not launches.exists() and (await client.get(cfg)).json()['connection_status'] == 'idle'

            async def invoke(value):
                response = await client.post(tool, json={'tool_name': 'echo', 'arguments': {'value': value}})
                result = response.raise_for_status().json()
                assert not result['is_error'] and result['structured_content']['result'] == value

            await asyncio.gather(*(invoke(i) for i in range(8)))
            assert len(launches.read_text().splitlines()) == 1
            await refresh.refresh_service(sid)
            assert [t.name for t in await gateway.list_tools(sid)] == ['echo']
            (await client.patch(cfg, json={'lifecycle_mode': 'persistent'})).raise_for_status()
            conn = manager._connections[sid]
            conn.last_activity_at -= 1801
            assert await manager.reap_idle_connections_once() == []
            (await client.patch(cfg, json={'lifecycle_mode': 'on_demand'})).raise_for_status()
            assert await manager.reap_idle_connections_once() == [sid]
            assert [t.name for t in await gateway.list_tools(sid)] == ['echo']
            assert len(launches.read_text().splitlines()) == 1
            await asyncio.gather(invoke(8), invoke(9))
            assert len(launches.read_text().splitlines()) == 2
            (await client.patch(cfg, json={'idle_timeout_seconds': 300})).raise_for_status()
            for mode in ('persistent', 'on_demand'):
                (await client.patch(cfg, json={'lifecycle_mode': mode})).raise_for_status()
                assert (await client.get(cfg)).json()['idle_timeout_seconds'] == 300
    finally:
        await gateway.shutdown()
    assert not manager.is_connected(sid)


@pytest.mark.asyncio
async def test_shared_wake_owner_and_cancellation(monkeypatch):
    manager = McpSessionManager(observe_host_metrics=False)
    definition = _stdio_def(lifecycle_mode=MCP_LIFECYCLE_MODE_ON_DEMAND)
    sid = definition.service_id
    started, release = asyncio.Event(), asyncio.Event()
    launches = 0
    fail = False

    async def owner(definition, close_event, ready_future, **kwargs):
        nonlocal launches
        launches += 1
        started.set()
        await release.wait()
        if fail:
            ready_future.set_exception(ConnectionError("handshake failed"))
            return
        caps = McpServiceCapabilities(supports_tools=True, server_name=sid, server_version="1")
        ready_future.set_result((SimpleNamespace(), caps))
        await close_event.wait()

    monkeypatch.setattr(manager, "_connection_owner", owner)
    try:
        first = asyncio.create_task(manager.connect(definition))
        await asyncio.wait_for(started.wait(), 2)
        peers = [asyncio.create_task(manager.connect(definition)) for _ in range(15)]
        await asyncio.sleep(0)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        release.set()
        results = await asyncio.wait_for(asyncio.gather(*peers), 3)
        assert launches == 1 and all(result is results[0] for result in results)
        conn = manager._connections[sid]
        conn.last_activity_at = time.monotonic() - 1790
        assert await manager.reap_idle_connections_once() == []
        conn.last_activity_at -= 20
        assert await manager.reap_idle_connections_once() == [sid]

        fail = True
        errors = await asyncio.gather(*(manager.connect(definition) for _ in range(16)), return_exceptions=True)
        assert all(isinstance(error, ConnectionError) and 'handshake failed' in str(error) for error in errors)
        assert launches == 2 and manager.get_connection_status(sid).retry_attempt == 1
        await manager.mark_idle(sid)
        with pytest.raises(ConnectionError):
            await manager.connect(definition)
        assert launches == 2

        manager._state(sid).next_retry_at = time.time() - 1
        fail = False
        started.clear()
        release.clear()
        waiting = asyncio.create_task(manager.connect(definition))
        await asyncio.wait_for(started.wait(), 2)
        release.set()
        await manager.mark_disabled(sid)
        with pytest.raises(ConnectionError):
            await waiting
        assert launches == 3 and not manager.is_connected(sid)
        assert manager._state(sid).wake_task is None
    finally:
        release.set()
        await manager.disconnect_all()


def test_on_demand_lifecycle_singleflight_idle_reap_cache_preserve_and_cooldown(tmp_path, monkeypatch):
    async def scenario():
        repo = YamlMcpServiceRepository(lambda: str(tmp_path))
        manager = McpSessionManager(observe_host_metrics=False)
        service = McpClientService(repo, manager)
        registry = McpMetadataRegistry()
        snapshots = JsonMcpMetadataSnapshotRepository(lambda: str(tmp_path / "metadata"))
        poller = McpMetadataRefreshManager(service=service, registry=registry, snapshot_repository=snapshots)

        ondemand_def = _stdio_def(
            "heavy-browser",
            lifecycle_mode=MCP_LIFECYCLE_MODE_ON_DEMAND,
            idle_timeout_seconds=30,
        )
        persistent_def = _stdio_def("always-on", lifecycle_mode=MCP_LIFECYCLE_MODE_PERSISTENT)
        repo.save(ondemand_def)
        repo.save(persistent_def)

        connect_calls: list[str] = []
        scheduled_reconnects: list[str] = []
        call_entered = asyncio.Event()
        call_release = asyncio.Event()
        should_fail_connect = False

        async def fake_connect_impl(definition: McpServiceDefinition, *, status: str) -> McpServiceCapabilities:
            sid = definition.service_id
            connect_calls.append(sid)
            if should_fail_connect:
                manager._record_failure(manager._state(sid), "simulated wake failure")
                raise ConnectionError("simulated wake failure")
            await asyncio.sleep(0.02)

            async def call_tool(tool_name, arguments):
                if tool_name == "hold":
                    call_entered.set()
                    await call_release.wait()
                return SimpleNamespace(content=[], structuredContent={"ok": tool_name}, isError=False)

            async def list_tools(cursor=None):
                return SimpleNamespace(
                    tools=[SimpleNamespace(name="browse", description="browse", inputSchema={"type": "object"})],
                    nextCursor=None,
                )

            async def list_resources(cursor=None):
                return SimpleNamespace(resources=[], nextCursor=None)

            close_event = asyncio.Event()
            caps = McpServiceCapabilities(supports_tools=True, server_name=sid, server_version="1.0")
            manager._connections[sid] = _ManagedConnection(
                session=SimpleNamespace(call_tool=call_tool, list_tools=list_tools, list_resources=list_resources),
                capabilities=caps,
                close_event=close_event,
                owner_task=asyncio.create_task(close_event.wait()),
                definition=definition,
                lifecycle_mode=definition.lifecycle_mode,
                idle_timeout_seconds=definition.idle_timeout_seconds,
            )
            manager._state(sid).status = MCP_CONNECTION_STATUS_CONNECTED
            return caps

        orig_schedule = manager.schedule_reconnect

        def spy_schedule(definition: McpServiceDefinition) -> None:
            scheduled_reconnects.append(definition.service_id)
            if definition.service_id == "always-on":
                return  # 测试中只验证 persistent 走 schedule_reconnect
            orig_schedule(definition)

        monkeypatch.setattr(manager, "_connect", fake_connect_impl)
        monkeypatch.setattr(manager, "schedule_reconnect", spy_schedule)

        try:
            # 1. 启动建连：persistent 调度后台重连，on_demand 进入 idle 且绝不启动连接
            await service.connect_all_enabled()
            assert scheduled_reconnects == ["always-on"]
            assert connect_calls == []
            assert manager.get_connection_status("heavy-browser").status == MCP_CONNECTION_STATUS_IDLE
            assert manager.capacity_snapshot()["idle_services"] == 1

            # 2. 休眠中的 on_demand 服务跳过 30s 元数据轮询，且不写失败快照
            await poller.refresh_once()
            assert "heavy-browser" not in connect_calls
            assert registry.get_snapshot("heavy-browser") is None

            # 3. 并发首次调用只向 _connect 提交一次唤醒。
            r1, r2 = await asyncio.gather(
                service.call_tool("heavy-browser", "ping1", {}),
                service.call_tool("heavy-browser", "ping2", {}),
            )
            assert r1.structured_content == {"ok": "ping1"}
            assert r2.structured_content == {"ok": "ping2"}
            assert connect_calls.count("heavy-browser") == 1
            assert manager.is_connected("heavy-browser")

            # 刷新元数据并落盘，随后检验空闲回收保留缓存
            await poller.refresh_service("heavy-browser")
            assert registry.get_snapshot("heavy-browser") is not None
            await asyncio.sleep(0.02)
            assert snapshots.load_all()

            # 4. 在途调用期间（即使 last_activity_at 已过期）绝不空闲回收
            held = asyncio.create_task(service.call_tool("heavy-browser", "hold", {}))
            await call_entered.wait()
            conn = manager._connections["heavy-browser"]
            conn.last_activity_at -= 999.0
            assert await manager.reap_idle_connections_once() == []
            assert manager.is_connected("heavy-browser")
            call_release.set()
            await held

            # 5. 无在途且超过 idle_timeout_seconds 时优雅回收至 idle，元数据缓存完整保留
            manager._connections["heavy-browser"].last_activity_at -= 999.0
            reaped = await manager.reap_idle_connections_once()
            assert reaped == ["heavy-browser"]
            assert not manager.is_connected("heavy-browser")
            assert manager.get_connection_status("heavy-browser").status == MCP_CONNECTION_STATUS_IDLE
            assert manager.capacity_snapshot()["idle_reaped_total"] == 1
            assert registry.get_snapshot("heavy-browser") is not None
            assert snapshots.load_all()[0].tools[0].name == "browse"

            # 6. 唤醒失败进入冷却期且绝不触发后台重连循环
            should_fail_connect = True
            scheduled_reconnects.clear()
            with pytest.raises(ConnectionError, match="simulated wake failure"):
                await service.call_tool("heavy-browser", "ping3", {})
            assert "heavy-browser" not in scheduled_reconnects
            failed_status = manager.get_connection_status("heavy-browser")
            assert failed_status.status == MCP_CONNECTION_STATUS_FAILED
            assert failed_status.next_retry_at is not None

            # 冷却期内直接快速失败（不调用 _connect）
            before_count = len(connect_calls)
            with pytest.raises(ConnectionError, match="快速失败"):
                await service.call_tool("heavy-browser", "ping4", {})
            assert len(connect_calls) == before_count

            # 冷却期结束后允许再次按需唤醒成功
            manager._state("heavy-browser").next_retry_at = time.time() - 1.0
            should_fail_connect = False
            ok = await service.call_tool("heavy-browser", "ping5", {})
            assert ok.structured_content == {"ok": "ping5"}
            assert manager.is_connected("heavy-browser")
        finally:
            call_release.set()
            await poller.stop()
            await manager.disconnect_all()

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_real_mcp_sdk_push_notifications_adaptive_poll_and_ping_probe(tmp_path, monkeypatch):
    repo = YamlMcpServiceRepository(lambda: str(tmp_path))
    manager = McpSessionManager(
        observe_host_metrics=False,
        ping_timeout_seconds=0.1,
        ping_failure_threshold=2,
    )
    service = McpClientService(repo, manager)
    registry = McpMetadataRegistry()
    snapshots = JsonMcpMetadataSnapshotRepository(lambda: str(tmp_path / "metadata"))
    poller = McpMetadataRefreshManager(
        service=service,
        registry=registry,
        snapshot_repository=snapshots,
        poll_interval_seconds=0.1,
        push_fallback_poll_interval_seconds=300.0,
        notification_debounce_seconds=0.03,
    )
    manager.add_metadata_change_listener(poller.notify_metadata_changed)
    manager.add_connected_listener(poller.notify_service_connected)

    push_peer = Server("push-peer")
    tools_version = [1]
    captured_server_sessions: list[object] = []

    @push_peer.list_tools()
    async def list_tools():
        ctx = push_peer.request_context
        if ctx is not None and ctx.session not in captured_server_sessions:
            captured_server_sessions.append(ctx.session)
        tools = [types.Tool(name="base_tool", inputSchema={"type": "object"})]
        if tools_version[0] >= 2:
            tools.append(types.Tool(name="dynamic_tool_v2", inputSchema={"type": "object"}))
        return tools

    @push_peer.call_tool()
    async def call_tool(name, arguments):
        return [types.TextContent(type="text", text=f"ran:{name}")]

    @asynccontextmanager
    async def memory_transport(params):
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            # Explicitly advertise listChanged=True on ServerCapabilities
            from mcp.server.lowlevel.server import NotificationOptions
            init_opts = push_peer.create_initialization_options(
                notification_options=NotificationOptions(
                    tools_changed=True,
                    resources_changed=True,
                )
            )
            run_task = asyncio.create_task(push_peer.run(*server_streams, init_opts))
            try:
                yield client_streams
            finally:
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    monkeypatch.setattr(session_module, "stdio_client", memory_transport)
    defn = _stdio_def("push-svc", lifecycle_mode=MCP_LIFECYCLE_MODE_PERSISTENT)
    repo.save(defn)

    try:
        async with asyncio.timeout(8):
            caps = await manager.connect(defn)
            assert caps.supports_tools_list_changed is True
            poller.start()

            # 等待首次刷新抓取到 base_tool 和 server_session
            for _ in range(40):
                snap = registry.get_snapshot("push-svc")
                if snap is not None and [t.name for t in snap.tools] == ["base_tool"] and captured_server_sessions:
                    break
                await asyncio.sleep(0.03)
            snap = registry.get_snapshot("push-svc")
            assert snap is not None
            assert [t.name for t in snap.tools] == ["base_tool"]
            assert captured_server_sessions

            # 验证支持 listChanged 的服务在定时轮询中按 300s 兜底跳过冗余全量拉取
            prev_list_count = len(captured_server_sessions)
            tools_version[0] = 2
            await poller.refresh_once(respect_push_interval=True)
            assert [t.name for t in registry.get_snapshot("push-svc").tools] == ["base_tool"]
            assert len(captured_server_sessions) == prev_list_count

            # 真实 MCP Server 发送 ToolListChangedNotification（验证不死锁且立即防抖刷新）
            server_session = captured_server_sessions[0]
            await server_session.send_tool_list_changed()
            for _ in range(50):
                cur = registry.get_snapshot("push-svc")
                if cur is not None and "dynamic_tool_v2" in [t.name for t in cur.tools]:
                    break
                await asyncio.sleep(0.03)
            cur = registry.get_snapshot("push-svc")
            assert cur is not None
            assert [t.name for t in cur.tools] == ["base_tool", "dynamic_tool_v2"]
            assert manager.capacity_snapshot()["list_changed_notifications_total"] >= 1

            # 真实 send_ping 健康探活，且绝不重置 last_activity_at
            conn = manager._connections["push-svc"]
            old_activity = conn.last_activity_at - 10.0
            conn.last_activity_at = old_activity
            probe_res = await manager.probe_health_once()
            assert probe_res["push-svc"] == "ok"
            assert conn.last_activity_at == old_activity
            assert manager.capacity_snapshot()["ping_ok_total"] >= 1

            # 验证 -32601 Method not found 降级跳过，不驱逐连接
            async def raise_not_found():
                raise McpError(types.ErrorData(code=-32601, message="Method not found"))

            monkeypatch.setattr(conn.session, "send_ping", raise_not_found)
            downgrade_res = await manager.probe_health_once()
            assert downgrade_res["push-svc"] == "unsupported_downgraded"
            assert manager.is_connected("push-svc")
            assert (await manager.probe_health_once())["push-svc"] == "skipped_unsupported"

            # 恢复 ping 为超时故障：第 1 次 failed，第 2 次达到阈值驱逐 persistent 连接并调度重连
            async def hang_ping():
                await asyncio.sleep(5)

            conn.supports_ping = True
            monkeypatch.setattr(conn.session, "send_ping", hang_ping)
            r_fail1 = await manager.probe_health_once()
            assert r_fail1["push-svc"] == "failed"
            assert manager.is_connected("push-svc")
            r_fail2 = await manager.probe_health_once()
            assert r_fail2["push-svc"] == "evicted"
            assert not manager.is_connected("push-svc")
            assert manager.get_connection_status("push-svc").status in ("reconnecting", MCP_CONNECTION_STATUS_FAILED)
    finally:
        await poller.stop()
        await manager.disconnect_all()


@pytest.mark.asyncio
async def test_standalone_session_does_not_pollute_host_resource_stages(monkeypatch):
    peer = Server("standalone-peer")

    @peer.list_tools()
    async def list_tools():
        return [types.Tool(name="echo", inputSchema={"type": "object"})]

    @peer.call_tool()
    async def call_tool(name, arguments):
        return [types.TextContent(type="text", text="ok")]

    @asynccontextmanager
    async def memory_transport(params):
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            run_task = asyncio.create_task(peer.run(*server_streams, peer.create_initialization_options()))
            try:
                yield client_streams
            finally:
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    monkeypatch.setattr(session_module, "stdio_client", memory_transport)
    sub = ResourceStageSubscription()
    try:
        defn = _stdio_def("private-standalone")
        async with open_mcp_session(defn) as sess:
            res = await sess.call_tool("echo", {})
            assert res.content == "ok"
        raw = sub.snapshot()
        assert raw["stages"][ResourceStage.MCP_CONNECT.value]["finished"] == 0
        assert raw["stages"][ResourceStage.MCP_CALL_EXEC.value]["finished"] == 0
    finally:
        sub.detach()


@pytest.mark.asyncio
async def test_probe_health_skips_busy_evicts_dead_ondemand_and_reconciles_transport(tmp_path, monkeypatch):
    repo = YamlMcpServiceRepository(lambda: str(tmp_path))
    manager = McpSessionManager(observe_host_metrics=False)
    service = McpClientService(repo, manager)
    registry = McpMetadataRegistry()
    snapshots = JsonMcpMetadataSnapshotRepository(lambda: str(tmp_path / "metadata"))
    poller = McpMetadataRefreshManager(
        service=service,
        registry=registry,
        snapshot_repository=snapshots,
        poll_interval_seconds=10.0,
        notification_debounce_seconds=0.02,
    )
    manager.add_metadata_change_listener(poller.notify_metadata_changed)

    resources_version = [1]
    peer = Server("health-extra-peer")
    captured_sessions: list[object] = []

    @peer.list_tools()
    async def list_tools():
        ctx = peer.request_context
        if ctx is not None and ctx.session not in captured_sessions:
            captured_sessions.append(ctx.session)
        return [types.Tool(name="ping_tool", inputSchema={"type": "object"})]

    @peer.list_resources()
    async def list_resources():
        uris = ["res://v1"]
        if resources_version[0] >= 2:
            uris.append("res://v2")
        return [types.Resource(uri=u, name=u) for u in uris]

    busy_entered = asyncio.Event()
    busy_release = asyncio.Event()

    @peer.call_tool()
    async def call_tool(name, arguments):
        busy_entered.set()
        await busy_release.wait()
        return [types.TextContent(type="text", text="done")]

    @asynccontextmanager
    async def memory_transport(params):
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            from mcp.server.lowlevel.server import NotificationOptions
            init_opts = peer.create_initialization_options(
                notification_options=NotificationOptions(tools_changed=True, resources_changed=True)
            )
            run_task = asyncio.create_task(peer.run(*server_streams, init_opts))
            try:
                yield client_streams
            finally:
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    monkeypatch.setattr(session_module, "stdio_client", memory_transport)
    defn = _stdio_def("busy-svc", lifecycle_mode=MCP_LIFECYCLE_MODE_ON_DEMAND, command="cmd-v1")
    repo.save(defn)

    try:
        async with asyncio.timeout(8):
            await manager.connect(defn)
            poller.start()
            for _ in range(40):
                cur0 = registry.get_snapshot("busy-svc")
                if cur0 is not None and captured_sessions:
                    break
                await asyncio.sleep(0.02)
            assert captured_sessions

            # 1. ResourceListChangedNotification 触发防抖即时刷新，绝不死锁
            resources_version[0] = 2
            await captured_sessions[0].send_resource_list_changed()
            for _ in range(40):
                cur = registry.get_snapshot("busy-svc")
                if cur is not None and "res://v2" in [r.uri for r in cur.resources]:
                    break
                await asyncio.sleep(0.02)
            assert "res://v2" in [r.uri for r in registry.get_snapshot("busy-svc").resources]

            # 2. in_flight > 0 期间 probe_health_once 跳过该服务（skipped_busy）
            inflight_task = asyncio.create_task(service.call_tool("busy-svc", "wait", {}))
            await busy_entered.wait()
            assert (await manager.probe_health_once())["busy-svc"] == "skipped_busy"
            busy_release.set()
            await inflight_task

            # 3. 传输配置变更后 reconcile_connections 检测到指纹变更并断开重构，按需服务回到 idle
            updated = _stdio_def("busy-svc", lifecycle_mode=MCP_LIFECYCLE_MODE_ON_DEMAND, command="cmd-v2")
            repo.save(updated)
            await service.reconcile_connections()
            assert not manager.is_connected("busy-svc")
            assert manager.get_connection_status("busy-svc").status == MCP_CONNECTION_STATUS_IDLE

            # 4. on_demand 服务 owner_task 已结束且尚未清理表项时，probe_health_once 立即驱逐并回到 idle（不启动重连）
            await manager.connect(updated)
            assert manager.is_connected("busy-svc")
            conn = manager._connections["busy-svc"]
            dead_owner = asyncio.create_task(asyncio.sleep(0))
            await dead_owner
            real_owner = conn.owner_task
            real_close = conn.close_event
            conn.owner_task = dead_owner
            res = await manager.probe_health_once()
            assert res["busy-svc"] == "evicted_owner_done"
            assert not manager.is_connected("busy-svc")
            status = manager.get_connection_status("busy-svc")
            assert status.status == MCP_CONNECTION_STATUS_IDLE
            assert manager._state("busy-svc").reconnect_task is None
            real_close.set()
            await asyncio.gather(real_owner, return_exceptions=True)
    finally:
        busy_release.set()
        await poller.stop()
        await manager.disconnect_all()
