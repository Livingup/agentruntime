"""Real host gateway + YAML catalog; only the two connected protocol peers are fixtures."""
import asyncio
import threading
from types import SimpleNamespace

import pytest

from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import McpSessionManager, _ManagedConnection
from agent_runtime.mcp.mcp_client.infrastructure.yaml_mcp_service_repository import YamlMcpServiceRepository
from agent_runtime.mcp.mcp_client.mcp_client_service import McpClientService
from agent_runtime.mcp.mcp_client.mcp_metadata_cache import JsonMcpMetadataSnapshotRepository, McpMetadataRegistry
from agent_runtime.mcp.mcp_client.mcp_metadata_refresh_manager import McpMetadataRefreshManager
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition
from agent_runtime.mcp.mcp_client.mcp_transport_config import StdioTransportConfig
from agent_runtime.mcp.mcp_client.mcp_value_objects import McpServiceCapabilities
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_gateway_impl import McpClientGatewayImpl


@pytest.mark.parametrize('operation', [
    'call', 'service_detail', 'tool_detail', 'list_resources', 'list_tools', 'poll',
    'call_failure', 'fail_then_replaced', 'disabled_before_read',
])
def test_held_definition_does_not_stop_unrelated_protocol(tmp_path, monkeypatch, operation):
    async def scenario():
        repo = YamlMcpServiceRepository(lambda: str(tmp_path))
        manager = McpSessionManager()
        service = McpClientService(repo, manager)
        registry = McpMetadataRegistry()
        snapshots = JsonMcpMetadataSnapshotRepository(lambda: str(tmp_path / 'metadata'))
        poller = McpMetadataRefreshManager(service=service, registry=registry, snapshot_repository=snapshots)
        gateway = McpClientGatewayImpl(service, manager, metadata_registry=registry,
                                       snapshot_repository=snapshots, metadata_refresh_manager=poller)
        chats, threads = [], []
        loop = asyncio.get_running_loop()
        loop_thread = threading.get_ident()
        entered, release = asyncio.Event(), threading.Event()
        original = repo._load_file
        a_reads = 0
        held = None
        failure = operation in ('call_failure', 'fail_then_replaced')

        async def reply(tool, arguments):
            assert asyncio.get_running_loop() is loop
            chats.append(tool)
            if tool == 'fail':
                raise ValueError('fixture peer failure')
            return SimpleNamespace(content=[], structuredContent={'echo': tool}, isError=False)

        async def no_probe(service_id):
            pass  # Only the real catalog scan, not remote discovery, is exercised here.

        def read(service_id, path):
            nonlocal a_reads
            if service_id == 'svc-a':
                a_reads += 1
                if a_reads == (2 if failure else 1):
                    threads.append(threading.get_ident())
                    loop.call_soon_threadsafe(entered.set)
                    assert release.wait(3), 'synchronous MCP config lookup prevented B from running'
            return original(service_id, path)

        async def exercise_a():
            if operation == 'call':
                return await gateway.call_tool('svc-a', 'a', {})
            if operation == 'disabled_before_read':
                with pytest.raises(ValueError, match='已禁用'):
                    await gateway.call_tool('svc-a', 'must-not-run', {})
                return
            if failure:
                with pytest.raises(ConnectionError, match='fixture peer failure'):
                    await gateway.call_tool('svc-a', 'fail', {})
                return
            if operation == 'service_detail':
                return await gateway.get_service_detail('svc-a')
            if operation == 'tool_detail':
                return await gateway.get_tool_detail('svc-a', ['fixture'])
            if operation == 'poll':
                return await gateway.refresh_metadata_once()
            if operation == 'list_tools':
                return await gateway.list_tools('svc-a')
            return await gateway.list_resources('svc-a')

        def connect_peer(sid):
            close = asyncio.Event()
            manager._connections[sid] = _ManagedConnection(
                session=SimpleNamespace(call_tool=reply), capabilities=McpServiceCapabilities(server_name=sid, server_version='1'),
                close_event=close, owner_task=asyncio.create_task(close.wait()),
            )
            manager._state(sid).status = 'connected'

        try:
            for sid in ('svc-a', 'svc-b'):
                repo.save(McpServiceDefinition(service_id=sid, name=sid, transport=StdioTransportConfig(command='unused')))
                connect_peer(sid)
            monkeypatch.setattr(repo, '_load_file', read)
            monkeypatch.setattr(poller, 'refresh_service', no_probe)
            reconnects = []
            monkeypatch.setattr(manager, 'schedule_reconnect', lambda definition: reconnects.append(definition.service_id))
            async with asyncio.timeout(10):
                held = asyncio.create_task(exercise_a())
                await entered.wait()
                receipt = await gateway.call_tool('svc-b', 'b', {})
                assert receipt.structured_content == {'echo': 'b'}
                if held.done():
                    held.result()
                assert not held.done() and chats == (['fail', 'b'] if failure else ['b'])
                if operation == 'call_failure':
                    repo.delete('svc-a')
                elif operation == 'disabled_before_read':
                    repo.save(McpServiceDefinition(service_id='svc-a', name='disabled', enabled=False,
                                                   transport=StdioTransportConfig(command='unused')))
                elif operation == 'fail_then_replaced':
                    await manager.disconnect('svc-a')
                    connect_peer('svc-a')
                release.set()
                await held
            assert threads and loop_thread not in threads
            assert reconnects == []
            if operation == 'call':
                assert chats == ['b', 'a']
            if operation == 'disabled_before_read':
                assert chats == ['b']
            if operation == 'fail_then_replaced':
                assert (await gateway.call_tool('svc-a', 'new-peer', {})).structured_content == {'echo': 'new-peer'}
        finally:
            release.set()
            if held is not None:
                await asyncio.gather(held, return_exceptions=True)
            await gateway.shutdown()

    asyncio.run(scenario())


def test_shared_httpx_ssl_context_offloads_to_network_pool_and_caches(monkeypatch):
    import httpx
    from agent_runtime.infrastructure import http_ssl

    async def scenario():
        http_ssl.clear_shared_httpx_ssl_context_cache()
        monkeypatch.delenv("SSL_CERT_FILE", raising=False)
        monkeypatch.delenv("SSL_CERT_DIR", raising=False)
        loop_thread = threading.get_ident()
        build_threads = []
        built_tokens = []

        def fake_create_ssl_context(*, verify=True, cert=None, trust_env=True):
            build_threads.append(threading.get_ident())
            token = SimpleNamespace(verify=verify, trust_env=trust_env, seq=len(built_tokens) + 1)
            built_tokens.append(token)
            return token

        monkeypatch.setattr(httpx, "create_ssl_context", fake_create_ssl_context)
        try:
            results = await asyncio.gather(
                http_ssl.get_shared_httpx_ssl_context(caller="test.1"),
                http_ssl.get_shared_httpx_ssl_context(caller="test.2"),
                http_ssl.get_shared_httpx_ssl_context(caller="test.3"),
            )
            assert len(built_tokens) == 1
            assert loop_thread not in build_threads
            assert results[0] is built_tokens[0]
            assert results[1] is results[0]
            assert results[2] is results[0]

            again = await http_ssl.get_shared_httpx_ssl_context(caller="test.cached")
            assert again is results[0]
            assert len(built_tokens) == 1

            monkeypatch.setenv("SSL_CERT_FILE", "/tmp/custom-cert.pem")
            rotated = await http_ssl.get_shared_httpx_ssl_context(caller="test.env-change")
            assert rotated is built_tokens[1]
            assert len(built_tokens) == 2
        finally:
            http_ssl.clear_shared_httpx_ssl_context_cache()

    asyncio.run(scenario())


def test_background_reconnect_bounds_concurrency_and_defers_metadata_refresh(monkeypatch):
    async def scenario():
        manager = McpSessionManager(max_concurrent_background_connects=2)
        in_flight = 0
        max_in_flight = 0
        started_bg = []
        two_active = asyncio.Event()
        release_bg = asyncio.Event()

        async def fake_connect(definition: McpServiceDefinition, *, status: str) -> McpServiceCapabilities:
            nonlocal in_flight, max_in_flight
            if definition.service_id == "manual":
                manager._connections[definition.service_id] = _ManagedConnection(
                    session=SimpleNamespace(),
                    capabilities=McpServiceCapabilities(server_name="manual", server_version="1.0"),
                    close_event=asyncio.Event(),
                    owner_task=asyncio.create_task(asyncio.sleep(0)),
                )
                manager._state(definition.service_id).status = "connected"
                return McpServiceCapabilities(server_name="manual", server_version="1.0")

            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            started_bg.append(definition.service_id)
            if len(started_bg) >= 2:
                two_active.set()
            try:
                await release_bg.wait()
                close_event = asyncio.Event()
                manager._connections[definition.service_id] = _ManagedConnection(
                    session=SimpleNamespace(),
                    capabilities=McpServiceCapabilities(server_name=definition.service_id, server_version="1.0"),
                    close_event=close_event,
                    owner_task=asyncio.create_task(close_event.wait()),
                )
                manager._state(definition.service_id).status = "connected"
                return McpServiceCapabilities(server_name=definition.service_id, server_version="1.0")
            finally:
                in_flight -= 1

        monkeypatch.setattr(manager, "_connect", fake_connect)
        try:
            async with asyncio.timeout(5):
                definitions = [
                    McpServiceDefinition(
                        service_id=f"svc-{idx}",
                        name=f"svc-{idx}",
                        transport=StdioTransportConfig(command="unused"),
                        enabled=True,
                    )
                    for idx in range(1, 6)
                ]
                for defn in definitions:
                    manager.schedule_reconnect(defn)

                await two_active.wait()
                await asyncio.sleep(0.02)
                assert max_in_flight <= 2
                assert in_flight == 2

                # 排队与建连中的服务均必须被 get_reconnect_backoff_reason() 识别并延迟元数据轮询。
                for defn in definitions:
                    assert manager.get_reconnect_backoff_reason(defn.service_id) is not None

                # 前台显式 connect 不受后台信号量阻塞。
                manual_caps = await manager.connect(
                    McpServiceDefinition(
                        service_id="manual",
                        name="manual",
                        transport=StdioTransportConfig(command="unused"),
                        enabled=True,
                    )
                )
                assert manual_caps.server_name == "manual"

                release_bg.set()
                tasks = [
                    manager._state(defn.service_id).reconnect_task
                    for defn in definitions
                    if manager._state(defn.service_id).reconnect_task is not None
                ]
                await asyncio.gather(*tasks)
                assert max_in_flight <= 2
                for defn in definitions:
                    assert manager.is_connected(defn.service_id)
        finally:
            release_bg.set()
            await manager.disconnect_all()

    asyncio.run(scenario())


def test_connect_adopts_ready_future_result_on_timeout_boundary_race(monkeypatch):
    from agent_runtime.mcp.mcp_client.infrastructure import mcp_session_manager as session_module

    async def scenario():
        manager = McpSessionManager()
        defn = McpServiceDefinition(
            service_id="race-svc",
            name="race-svc",
            transport=StdioTransportConfig(command="unused"),
            enabled=True,
        )

        class FakeSession:
            async def initialize(self):
                return SimpleNamespace(
                    capabilities=SimpleNamespace(tools=object(), resources=None),
                    serverInfo=SimpleNamespace(name="race-peer", version="2.0"),
                    instructions="ready-on-boundary",
                )

        async def fake_create_session(_definition, _exit_stack):
            return FakeSession()

        real_wait_for = asyncio.wait_for

        async def boundary_wait_for(awaitable, *, timeout=None):
            await real_wait_for(awaitable, timeout=timeout)
            raise TimeoutError("simulated timeout right after ready_future resolved")

        monkeypatch.setattr(manager, "_create_session", fake_create_session)
        monkeypatch.setattr(session_module.asyncio, "wait_for", boundary_wait_for)
        try:
            async with asyncio.timeout(5):
                caps = await manager.connect(defn)
                assert caps.server_name == "race-peer"
                assert manager.is_connected("race-svc")
                status = manager.get_connection_status("race-svc")
                assert status.connected is True
                assert status.status == "connected"
                owner_task = manager._connections["race-svc"].owner_task
                assert not owner_task.cancelled()
                assert not owner_task.done()
        finally:
            monkeypatch.undo()
            await manager.disconnect_all()

    asyncio.run(scenario())


def test_streamable_http_create_session_uses_cached_ssl_context(monkeypatch):
    from contextlib import AsyncExitStack, asynccontextmanager
    import httpx
    from agent_runtime.mcp.mcp_client.infrastructure import mcp_session_manager as session_module
    from agent_runtime.mcp.mcp_client.mcp_transport_config import StreamableHttpTransportConfig

    async def scenario():
        manager = McpSessionManager()
        defn = McpServiceDefinition(
            service_id="http-svc",
            name="http-svc",
            transport=StreamableHttpTransportConfig(
                url="http://127.0.0.1:18080/mcp",
                headers={"X-Test": "1"},
            ),
            enabled=True,
        )
        sentinel_ctx = object()
        captured_client_kwargs = []

        async def fake_get_ssl_context(*, caller: str = "http_ssl"):
            assert caller == "mcp.session_manager"
            return sentinel_ctx

        class FakeHttpClient:
            def __init__(self, **kwargs):
                captured_client_kwargs.append(kwargs)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        @asynccontextmanager
        async def fake_streamable_http_client(url, *, http_client=None):
            assert url == "http://127.0.0.1:18080/mcp"
            assert http_client is not None
            yield ("read-stream", "write-stream", lambda: None)

        class FakeClientSession:
            def __init__(self, read_stream, write_stream):
                assert (read_stream, write_stream) == ("read-stream", "write-stream")

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        monkeypatch.setattr(session_module, "get_shared_httpx_ssl_context", fake_get_ssl_context)
        monkeypatch.setattr(httpx, "AsyncClient", FakeHttpClient)
        monkeypatch.setattr(session_module, "streamable_http_client", fake_streamable_http_client)
        monkeypatch.setattr(session_module, "ClientSession", FakeClientSession)

        async with AsyncExitStack() as exit_stack:
            session = await manager._create_session(defn, exit_stack)
            assert isinstance(session, FakeClientSession)

        assert len(captured_client_kwargs) == 1
        kwargs = captured_client_kwargs[0]
        assert kwargs["verify"] is sentinel_ctx
        assert kwargs["follow_redirects"] is True
        assert kwargs["headers"] == {"X-Test": "1"}

    asyncio.run(scenario())
