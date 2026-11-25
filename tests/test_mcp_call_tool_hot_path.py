import asyncio
import time
from types import SimpleNamespace

import pytest

from agent_runtime.mcp.mcp_client.infrastructure import mcp_session_manager as session_module
from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import McpSessionManager
from agent_runtime.mcp.mcp_client.mcp_client_service import McpClientService
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition
from agent_runtime.mcp.mcp_client.mcp_transport_config import StdioTransportConfig
from agent_runtime.mcp.mcp_client.mcp_value_objects import (
    MCP_CONNECTION_STATUS_FAILED,
    MCP_CONNECTION_STATUS_RECONNECTING,
    McpServiceCapabilities,
)


class _Repository:
    def __init__(self, definition: McpServiceDefinition) -> None:
        self.definition = definition

    def find_all(self):
        return [self.definition]

    def find_by_id(self, service_id: str):
        if service_id == self.definition.service_id:
            return self.definition
        return None

    def save(self, definition: McpServiceDefinition) -> None:
        self.definition = definition

    def delete(self, service_id: str) -> bool:
        return service_id == self.definition.service_id

    def contains(self, service_id: str) -> bool:
        return service_id == self.definition.service_id

    def config_dir_mtime(self) -> float:
        return 0.0


def _definition(service_id: str = "hot-path") -> McpServiceDefinition:
    return McpServiceDefinition(
        service_id=service_id,
        name="Hot Path MCP",
        transport=StdioTransportConfig(command="never-called"),
        enabled=True,
    )


def _service(manager: McpSessionManager, definition: McpServiceDefinition | None = None) -> McpClientService:
    return McpClientService(_Repository(definition or _definition()), manager)


async def _assert_fast(awaitable, *, max_seconds: float = 0.05):
    started = time.perf_counter()
    with pytest.raises(ConnectionError) as exc_info:
        await awaitable
    assert time.perf_counter() - started < max_seconds
    return str(exc_info.value)


def test_call_tool_fail_fast_when_service_is_disconnected():
    async def scenario() -> None:
        manager = McpSessionManager()
        service = _service(manager)

        message = await _assert_fast(service.call_tool("hot-path", "do_work", {}))

        assert "当前不可用" in message
        assert "disconnected" in message
        assert "快速失败" in message
        assert manager.get_connection_status("hot-path").connected is False

        await manager.disconnect_all()

    asyncio.run(scenario())


def test_call_tool_fail_fast_when_service_failed_or_reconnecting():
    async def scenario() -> None:
        manager = McpSessionManager()
        service = _service(manager)

        failed_state = manager._state("hot-path")
        failed_state.status = MCP_CONNECTION_STATUS_FAILED
        failed_state.last_error = "connection refused"
        failed_state.retry_attempt = 2
        failed_state.next_retry_at = time.time() + 30

        failed_message = await _assert_fast(service.call_tool("hot-path", "do_work", {}))
        assert "failed" in failed_message
        assert "connection refused" in failed_message
        assert "重连尝试次数: 2" in failed_message

        reconnecting_state = manager._state("hot-path")
        reconnecting_state.status = MCP_CONNECTION_STATUS_RECONNECTING
        reconnecting_message = await _assert_fast(service.call_tool("hot-path", "do_work", {}))
        assert "reconnecting" in reconnecting_message

        await manager.disconnect_all()

    asyncio.run(scenario())


def test_call_tool_does_not_wait_for_reconnect_lock_when_not_connected():
    async def scenario() -> None:
        manager = McpSessionManager()
        service = _service(manager)
        state = manager._state("hot-path")
        state.status = MCP_CONNECTION_STATUS_RECONNECTING
        await state.lock.acquire()
        try:
            message = await _assert_fast(service.call_tool("hot-path", "do_work", {}))
            assert "reconnecting" in message
        finally:
            state.lock.release()
            await manager.disconnect_all()

    asyncio.run(scenario())


def test_call_tool_business_timeout_marks_connection_lost_and_returns_failure(monkeypatch):
    async def scenario() -> None:
        monkeypatch.setattr(session_module, "_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS", 0.01)
        manager = McpSessionManager()
        service = _service(manager)
        close_event = asyncio.Event()
        owner_task = asyncio.create_task(close_event.wait())
        owner_task.set_name("fake-mcp-owner-hot-path")
        manager._connections["hot-path"] = session_module._ManagedConnection(
            session=SimpleNamespace(call_tool=lambda tool_name, arguments: asyncio.sleep(3600)),
            capabilities=McpServiceCapabilities(server_name="fake", server_version="1.0.0", supports_tools=True),
            close_event=close_event,
            owner_task=owner_task,
        )
        manager._state("hot-path").status = "connected"

        started = time.perf_counter()
        with pytest.raises(ConnectionError) as exc_info:
            await service.call_tool("hot-path", "slow_tool", {})
        elapsed = time.perf_counter() - started

        assert elapsed < 0.2
        message = str(exc_info.value)
        assert "执行超时" in message
        assert "slow_tool" in message
        status = manager.get_connection_status("hot-path")
        assert status.connected is False
        assert status.status == MCP_CONNECTION_STATUS_FAILED
        assert status.last_error is not None and "执行超时" in status.last_error

        await asyncio.wait_for(close_event.wait(), timeout=0.2)
        await owner_task

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_host_cancels_one_request_without_closing_shared_mcp_session(monkeypatch):
    from contextlib import asynccontextmanager
    from uuid import uuid4

    from mcp import types
    from mcp.server import Server
    from mcp.shared.memory import create_client_server_memory_streams

    entered = {name: asyncio.Event() for name in ('A', 'B')}
    release = {name: asyncio.Event() for name in entered}
    receipts = {name: uuid4().hex for name in ('A', 'B', 'after')}
    peer = Server('same-session')
    opens = []

    @peer.list_tools()
    async def list_tools():
        return [types.Tool(name='receipt', inputSchema={'type': 'object', 'properties': {'tag': {'type': 'string'}}})]

    @peer.call_tool()
    async def receipt(name, arguments):
        assert name == 'receipt'
        tag = arguments['tag']
        if tag in entered:
            entered[tag].set()
            await release[tag].wait()
        return [types.TextContent(type='text', text=receipts[tag])]

    @asynccontextmanager
    async def memory_transport(params):
        opens.append(params.command)
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            run = asyncio.create_task(peer.run(*server_streams, peer.create_initialization_options()))
            try:
                yield client_streams
            finally:
                run.cancel()
                await asyncio.gather(run, return_exceptions=True)

    # Only replace the byte transport. Host connection ownership, SDK session, request
    # IDs, protocol results, and the service's failure handling all remain real.
    monkeypatch.setattr(session_module, 'stdio_client', memory_transport)
    manager = McpSessionManager()
    service = _service(manager)
    tasks = []
    try:
        async with asyncio.timeout(10):
            await service.connect_service('hot-path')
            original = manager.get_connection_status('hot-path')
            for tag in ('A', 'B'):
                tasks.append(asyncio.create_task(service.call_tool('hot-path', 'receipt', {'tag': tag})))
                await entered[tag].wait()
            first, second = tasks
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert not second.done() and not release['A'].is_set()
            release['B'].set()
            response = await second
            assert not response.is_error and response.content == receipts['B']
            followup = await service.call_tool('hot-path', 'receipt', {'tag': 'after'})
            assert followup.content == receipts['after'] and len(opens) == 1
            assert manager.get_connection_status('hot-path') == original
    finally:
        for gate in release.values():
            gate.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await manager.disconnect_all()


@pytest.mark.asyncio
@pytest.mark.parametrize('fault', ['protocol-cancel', 'connection-reset', 'business-timeout'])
async def test_host_protocol_failure_only_evicts_its_service(tmp_path, monkeypatch, fault):
    from uuid import uuid4
    from agent_runtime.mcp.mcp_client.infrastructure.yaml_mcp_service_repository import YamlMcpServiceRepository

    repository = YamlMcpServiceRepository(lambda: str(tmp_path))
    manager = McpSessionManager()
    service = McpClientService(repository, manager)
    peer_entered, peer_release = asyncio.Event(), asyncio.Event()
    token = uuid4().hex

    async def broken_tool(name, arguments):
        if fault == 'protocol-cancel':
            raise asyncio.CancelledError('SDK task stopped without a result')
        if fault == 'connection-reset':
            raise ConnectionResetError('fixture connection reset')
        await asyncio.Event().wait()  # cancelled by the real business timeout

    async def healthy_tool(name, arguments):
        peer_entered.set()
        await peer_release.wait()
        return SimpleNamespace(content=[], structuredContent={'receipt': token}, isError=False)

    def attach(sid, call):
        repository.save(_definition(sid))
        close = asyncio.Event()
        manager._connections[sid] = session_module._ManagedConnection(
            session=SimpleNamespace(call_tool=call), capabilities=McpServiceCapabilities(server_name=sid, server_version='1'),
            close_event=close, owner_task=asyncio.create_task(close.wait()),
        )
        manager._state(sid).status = 'connected'
        return close

    unhealthy_close = attach('unhealthy', broken_tool)
    healthy_close = attach('healthy', healthy_tool)
    original = manager.get_connection_status('healthy')
    peer = asyncio.create_task(service.call_tool('healthy', 'receipt', {}))
    try:
        async with asyncio.timeout(5):
            await peer_entered.wait()
            # The healthy call is already in asyncio.wait with its normal budget.
            if fault == 'business-timeout':
                monkeypatch.setattr(session_module, '_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS', 0.02)
            with pytest.raises(ConnectionError) as error:
                await service.call_tool('unhealthy', 'work', {})
            if fault == 'business-timeout':
                assert isinstance(error.value.__cause__, TimeoutError)
            elif fault == 'connection-reset':
                assert isinstance(error.value.__cause__, ConnectionResetError)
            else:
                assert isinstance(error.value.__cause__.__cause__, asyncio.CancelledError)
            await unhealthy_close.wait()
            state = manager.get_connection_status('unhealthy')
            assert not state.connected and state.retry_attempt == 1
            assert not peer.done() and not healthy_close.is_set()
            peer_release.set()
            assert (await peer).structured_content == {'receipt': token}
            assert manager.get_connection_status('healthy') == original
    finally:
        peer_release.set()
        await asyncio.gather(peer, return_exceptions=True)
        await manager.disconnect_all()


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['replace', 'disable'])
@pytest.mark.parametrize('fault', ['late-error', 'business-timeout'])
async def test_old_tool_failure_does_not_disturb_new_mcp_generation(monkeypatch, change, fault):
    from dataclasses import replace
    from uuid import uuid4

    sid = 'hot-path'
    manager = McpSessionManager()
    repository = _Repository(_definition(sid))
    service = McpClientService(repository, manager)
    on_old, finish_old = asyncio.Event(), asyncio.Event()
    token = uuid4().hex
    attempts = []

    async def old_wire(name, arguments):
        attempts.append('old')
        on_old.set()
        await finish_old.wait()
        raise ConnectionResetError('old connection closed')

    async def new_wire(name, arguments):
        attempts.append(name)
        return SimpleNamespace(content=[], structuredContent={'receipt': token}, isError=False)

    def attach(wire):
        close = asyncio.Event()
        manager._connections[sid] = session_module._ManagedConnection(
            session=SimpleNamespace(call_tool=wire), capabilities=McpServiceCapabilities(server_name=sid, server_version='1'),
            close_event=close, owner_task=asyncio.create_task(close.wait()),
        )
        manager._state(sid).status = 'connected'
        return close

    old_close = attach(old_wire)
    if fault == 'business-timeout':
        monkeypatch.setattr(session_module, '_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS', 0.5)
    old = asyncio.create_task(service.call_tool(sid, 'old', {}))
    try:
        async with asyncio.timeout(5):
            await on_old.wait()
            if change == 'replace':
                await manager.disconnect(sid)
                new_close = attach(new_wire)
                assert (await service.call_tool(sid, 'before', {})).structured_content == {'receipt': token}
            else:
                repository.save(replace(repository.definition, enabled=False))
                await manager.mark_disabled(sid)
            expected = manager.get_connection_status(sid)
            assert old_close.is_set() and not old.done()
            if fault == 'late-error':
                finish_old.set()
            with pytest.raises(ConnectionError) as failed:
                await old
            assert isinstance(failed.value.__cause__, TimeoutError if fault == 'business-timeout' else ConnectionResetError)
            assert manager.get_connection_status(sid) == expected
            assert manager._state(sid).reconnect_task is None
            if change == 'replace':
                assert not new_close.is_set()
                assert (await service.call_tool(sid, 'after', {})).structured_content == {'receipt': token}
                assert attempts == ['old', 'before', 'after']
            else:
                with pytest.raises(ValueError, match='已禁用'):
                    await service.call_tool(sid, 'after', {})
                assert attempts == ['old']
    finally:
        finish_old.set()
        await asyncio.gather(old, return_exceptions=True)
        await manager.disconnect_all()
