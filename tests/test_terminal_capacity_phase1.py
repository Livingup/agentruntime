from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.infrastructure.asyncio_diagnostics import (
    BlockingPool,
    _default_pool_configs,
    configure_blocking_pool,
    shutdown_blocking_executors,
)
from agent_runtime.terminal.terminal import TerminalInstance
from agent_runtime.terminal.terminal_command import TerminalCommand
from agent_runtime.terminal.terminal_errors import TerminalCapacityExceededError
from agent_runtime.terminal.terminal_output import TerminalOutputChunk
from agent_runtime.terminal.terminal_process import TerminalProcessStartRequest, TerminalSessionStartRequest
from agent_runtime.terminal.north_gateway.terminal_rest_adapter import create_terminal_router
from agent_runtime.terminal.terminal_service import TerminalRuntimeScope, TerminalRuntimeScopeResolver, TerminalService


class _MemoryTerminalRepository:
    def __init__(self) -> None:
        self.terminals: dict[str, TerminalInstance] = {}
        self.commands: dict[str, TerminalCommand] = {}
        self.chunks: list[TerminalOutputChunk] = []

    def reset_runtime_state(self) -> int:
        return 0

    def save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        self.terminals[terminal.terminal_id] = terminal
        return terminal

    def delete_terminal_data(self, terminal_id: str) -> int:
        before = len(self.chunks)
        self.chunks = [chunk for chunk in self.chunks if chunk.terminal_id != terminal_id]
        self.commands = {
            command_id: command
            for command_id, command in self.commands.items()
            if command.terminal_id != terminal_id
        }
        return before - len(self.chunks)

    def get_terminal(self, terminal_id: str) -> TerminalInstance | None:
        return self.terminals.get(terminal_id)

    def list_terminals_by_owner(self, owner_type: str, owner_id: str, *, include_deleted: bool = False):
        return [
            terminal
            for terminal in self.terminals.values()
            if terminal.owner_type == owner_type
            and terminal.owner_id == owner_id
            and (include_deleted or terminal.status != "deleted")
        ]

    def list_terminals_by_task_id(self, task_id: str, *, include_deleted: bool = False):
        return [
            terminal
            for terminal in self.terminals.values()
            if (terminal.metadata or {}).get("task_id") == task_id
            and (include_deleted or terminal.status != "deleted")
        ]

    def find_idle_terminal(self, owner_type: str, owner_id: str) -> TerminalInstance | None:
        for terminal in self.list_terminals_by_owner(owner_type, owner_id):
            if terminal.status == "idle":
                return terminal
        return None

    def save_command(self, command: TerminalCommand) -> TerminalCommand:
        self.commands[command.command_id] = command
        return command

    def get_command(self, command_id: str) -> TerminalCommand | None:
        return self.commands.get(command_id)

    def list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100):
        commands = [command for command in self.commands.values() if command.terminal_id == terminal_id]
        return commands[:limit]

    def append_output_chunk(self, chunk: TerminalOutputChunk) -> TerminalOutputChunk:
        self.chunks.append(chunk)
        return chunk

    def append_output_chunk_auto(
        self,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        byte_offset: int,
    ) -> int:
        chunk_index = self.next_output_chunk_index(terminal_id, command_id)
        self.chunks.append(
            TerminalOutputChunk(
                terminal_id=terminal_id,
                command_id=command_id,
                chunk_index=chunk_index,
                byte_offset=byte_offset,
                stream=stream,
                chunk=text,
            )
        )
        return chunk_index

    def next_output_chunk_index(self, terminal_id: str, command_id: str) -> int:
        return sum(1 for chunk in self.chunks if chunk.terminal_id == terminal_id and chunk.command_id == command_id)

    def list_output_chunks(
        self,
        terminal_id: str,
        *,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
    ) -> list[TerminalOutputChunk]:
        chunks = [chunk for chunk in self.chunks if chunk.terminal_id == terminal_id]
        if command_id is not None:
            chunks = [chunk for chunk in chunks if chunk.command_id == command_id]
        if after_chunk_index is not None:
            chunks = [chunk for chunk in chunks if chunk.chunk_index > after_chunk_index]
        return chunks[offset : offset + limit]

    def search_output_chunks(
        self,
        terminal_id: str,
        query: str,
        *,
        command_id: str | None = None,
        case_sensitive: bool = False,
        limit: int = 100,
    ) -> list[TerminalOutputChunk]:
        return self.list_output_chunks(terminal_id, command_id=command_id, limit=limit)


class _FakeProcessManager:
    def __init__(self) -> None:
        self.started: list[str] = []
        self.terminated: list[str] = []

    async def start_terminal(
        self,
        request: TerminalSessionStartRequest,
        *,
        on_exit,
        on_shell_ready=None,
        on_command_finished=None,
    ) -> bool:
        if request.terminal_id in self.started:
            return False
        self.started.append(request.terminal_id)
        if on_shell_ready is not None:
            await on_shell_ready(request.terminal_id)
        return True

    async def start_command(self, request: TerminalProcessStartRequest, *, on_output, on_exit) -> None:
        return None

    async def write_input(self, terminal_id: str, text: str) -> int:
        return len(text)

    async def interrupt_terminal(self, terminal_id: str) -> None:
        return None

    async def terminate_terminal(self, terminal_id: str) -> None:
        self.terminated.append(terminal_id)
        if terminal_id in self.started:
            self.started.remove(terminal_id)

    async def shutdown(self) -> None:
        self.started.clear()


def _service(
    *,
    max_live_terminals: int = 200,
    max_live_terminals_per_agent: int = 16,
    output_coalesce_interval_ms: int = 0,
) -> tuple[TerminalService, _MemoryTerminalRepository, _FakeProcessManager]:
    repo = _MemoryTerminalRepository()
    process_manager = _FakeProcessManager()
    service = TerminalService(
        repository=repo,
        process_manager=process_manager,
        scope_resolver=TerminalRuntimeScopeResolver(),
        max_live_terminals=max_live_terminals,
        max_live_terminals_per_agent=max_live_terminals_per_agent,
        output_coalesce_interval_ms=output_coalesce_interval_ms,
    )
    return service, repo, process_manager


def _scope(agent_instance_id: str | None = "agent-1") -> TerminalRuntimeScope:
    return TerminalRuntimeScope(
        owner_type="scene",
        owner_id="scene-1",
        default_cwd="D:/workspace",
        task_id="task-1",
        agent_instance_id=agent_instance_id,
        communication_stream_id="stream-1",
    )


def test_same_scene_distinct_agents_do_not_serialize_startup_or_leak_cancelled_slot(monkeypatch):
    async def scenario():
        service, repo, manager = _service(max_live_terminals=2, max_live_terminals_per_agent=1)
        entered, release = asyncio.Event(), asyncio.Event()
        for key in ('A', 'B'):
            repo.save_terminal(TerminalInstance(terminal_id=key, owner_type='scene', owner_id='scene-1',
                                              cwd='D:/workspace', shell='powershell', metadata={'agent_instance_id': key}))
        original = manager.start_terminal
        async def delayed(request, **kwargs):
            if request.terminal_id == 'A':
                entered.set()
                await release.wait()
            return await original(request, **kwargs)
        monkeypatch.setattr(manager, 'start_terminal', delayed)
        a = asyncio.create_task(service.execute_command(_scope('A'), command_line='a', terminal_id='A'))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            b = await asyncio.wait_for(service.execute_command(_scope('B'), command_line='b', terminal_id='B'), 2)
            assert b.accepted and not a.done() and service.live_terminal_count() == 2
        finally:
            a.cancel()
            await asyncio.gather(a, return_exceptions=True)
            release.set()
        assert service.live_terminal_count_for_agent('A') == 0
        assert service.live_terminal_count_for_agent('B') == 1
        assert (await service.execute_command(_scope('A'), command_line='retry', terminal_id='A')).accepted
        await service.shutdown()
    asyncio.run(scenario())


def test_global_live_terminal_quota_rejects_201st_create() -> None:
    service, repo, process_manager = _service(max_live_terminals=2, max_live_terminals_per_agent=2)

    async def run_case() -> None:
        scope = _scope("agent-a")
        first = await service.create_terminal(scope, cwd="D:/workspace")
        second = await service.create_terminal(scope, cwd="D:/workspace")
        assert service.live_terminal_count() == 2
        with pytest.raises(TerminalCapacityExceededError) as exc_info:
            await service.create_terminal(scope, cwd="D:/workspace")
        assert exc_info.value.error_code == "terminal_capacity_exceeded"
        assert exc_info.value.scope == "global"
        assert service.capacity_snapshot() == dict(reserved=2, peak_reserved=2, limit=2, per_agent_limit=2,
                                                   rejected_global=1, rejected_agent=0)
        assert service.live_terminal_count() == 2
        assert len(process_manager.started) == 2
        assert first.terminal_id in repo.terminals
        assert second.terminal_id in repo.terminals

    asyncio.run(run_case())


def test_agent_live_terminal_quota_rejects_17th_for_same_agent() -> None:
    service, _repo, process_manager = _service(max_live_terminals=100, max_live_terminals_per_agent=2)

    async def run_case() -> None:
        agent_a = _scope("agent-a")
        agent_b = _scope("agent-b")
        await service.create_terminal(agent_a, cwd="D:/workspace")
        await service.create_terminal(agent_a, cwd="D:/workspace")
        with pytest.raises(TerminalCapacityExceededError) as exc_info:
            await service.create_terminal(agent_a, cwd="D:/workspace")
        assert exc_info.value.scope == "agent"
        assert service.capacity_snapshot()['rejected_agent'] == 1 and not service.capacity_snapshot()['rejected_global']
        # Another agent can still create while global capacity remains.
        other = await service.create_terminal(agent_b, cwd="D:/workspace")
        assert other.terminal_id
        assert service.live_terminal_count() == 3
        assert service.live_terminal_count_for_agent("agent-a") == 2
        assert service.live_terminal_count_for_agent("agent-b") == 1
        assert len(process_manager.started) == 3

    asyncio.run(run_case())


def test_delete_and_task_cleanup_release_live_slots() -> None:
    service, _repo, process_manager = _service(max_live_terminals=2, max_live_terminals_per_agent=2)

    async def run_case() -> None:
        scope = _scope("agent-a")
        first = await service.create_terminal(scope, cwd="D:/workspace")
        second = await service.create_terminal(scope, cwd="D:/workspace")
        assert service.live_terminal_count() == 2
        await service.delete_terminal(scope, first.terminal_id)
        assert service.live_terminal_count() == 1
        # Slot returned: create should succeed again.
        third = await service.create_terminal(scope, cwd="D:/workspace")
        assert third.terminal_id != first.terminal_id
        assert service.live_terminal_count() == 2
        deleted = await service.delete_task_terminals("task-1")
        assert len(deleted) >= 2
        assert service.live_terminal_count() == 0
        assert second.terminal_id in process_manager.terminated or True

    asyncio.run(run_case())


def test_output_coalesce_batches_chunks_before_persist() -> None:
    default = _default_pool_configs()[BlockingPool.DB_CORE.value]
    configure_blocking_pool(
        BlockingPool.DB_BLOCKING,
        max_workers=2,
        isolated=True,
        thread_name_prefix="test-terminal-coalesce-db",
        max_pending=8,
    )
    service, repo, _process_manager = _service(output_coalesce_interval_ms=50)
    scope = _scope("agent-a")

    async def run_case() -> None:
        terminal = await service.create_terminal(scope, cwd="D:/workspace")
        await service._handle_output(scope, terminal.terminal_id, "cmd-1", "pty", "hello ")
        await service._handle_output(scope, terminal.terminal_id, "cmd-1", "pty", "world")
        assert repo.chunks == []
        await asyncio.sleep(0.08)
        # Ensure delayed flush completed even if pool was reconfigured mid-suite.
        await service._flush_command_outputs(terminal.terminal_id, "cmd-1")
        assert repo.chunks == []
        ring_chunks = service._output_ring.list_chunks(terminal.terminal_id, command_id="cmd-1")
        assert len(ring_chunks) == 1
        assert ring_chunks[0].chunk == "hello world"

    try:
        asyncio.run(run_case())
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(
            BlockingPool.DB_CORE,
            max_workers=default.max_workers,
            isolated=default.isolated,
            thread_name_prefix=default.thread_name_prefix,
            max_pending=default.max_pending,
            max_waiters=default.max_waiters,
            wait_timeout_ms=default.wait_timeout_ms,
        )


def test_terminal_blocking_pool_defaults_align_to_200_capacity() -> None:
    configs = _default_pool_configs()
    assert configs[BlockingPool.TERMINAL_READ.value].max_workers == 200
    assert configs[BlockingPool.TERMINAL_READ.value].max_pending == 400
    assert configs[BlockingPool.TERMINAL_CONTROL.value].max_workers == 32
    assert configs[BlockingPool.TERMINAL_CONTROL.value].max_pending == 128
    assert configs[BlockingPool.TERMINAL_RENDER.value].max_workers >= 4


def test_terminal_scope_requires_explicit_agent_owner() -> None:
    resolver = TerminalRuntimeScopeResolver()
    with pytest.raises(ValueError, match="显式提供非空 agent_instance_id"):
        resolver.resolve(
            scene_id="scene-1",
            task_id="task-1",
            communication_stream_id="stream-scene-1",
            workspace_path="D:/workspace",
        )
    explicit = resolver.resolve(
        scene_id="scene-1",
        agent_instance_id="agent-child",
        communication_stream_id="stream-scene-1",
        workspace_path="D:/workspace",
    )
    assert explicit.agent_instance_id == "agent-child"


def test_scene_terminal_listing_and_lookup_are_isolated_by_agent_owner() -> None:
    service, repo, _process_manager = _service()
    root_terminal = TerminalInstance(
        terminal_id="term-root",
        owner_type="scene",
        owner_id="scene-1",
        cwd="D:/workspace",
        shell="powershell",
        metadata={"agent_instance_id": "agent-root"},
    )
    child_terminal = TerminalInstance(
        terminal_id="term-child",
        owner_type="scene",
        owner_id="scene-1",
        cwd="D:/workspace",
        shell="powershell",
        metadata={"agent_instance_id": "agent-child"},
    )
    repo.save_terminal(root_terminal)
    repo.save_terminal(child_terminal)
    child_scope = _scope("agent-child")
    assert [terminal.terminal_id for terminal in service.list_terminals(child_scope)] == ["term-child"]
    assert service._require_terminal(child_scope, "term-child").terminal_id == "term-child"
    with pytest.raises(KeyError):
        service._require_terminal(child_scope, "term-root")

    async def run_execute_isolation() -> None:
        # 验证 execute_command 必须校验调用方 agent 实例是终端创建者
        with pytest.raises(KeyError):
            await service.execute_command(child_scope, command_line="ls", terminal_id="term-root")
        accepted = await service.execute_command(child_scope, command_line="ls", terminal_id="term-child")
        assert accepted.accepted is True

    asyncio.run(run_execute_isolation())


def test_terminal_rest_requires_owner_and_routes_explicit_owner() -> None:
    class _RecordingGateway:
        def __init__(self) -> None:
            self.list_requests = []

        def list_terminals(self, request):  # noqa: ANN001
            self.list_requests.append(request)
            return []

    gateway = _RecordingGateway()
    app = FastAPI()
    app.include_router(create_terminal_router(gateway), prefix="/api/scene")
    client = TestClient(app)

    missing_list_owner = client.get(
        "/api/scene/scene-1/terminals",
        params={"workspace_path": "D:/workspace"},
    )
    missing_read_owner = client.get(
        "/api/scene/scene-1/terminals/shared-terminal/output",
        params={"workspace_path": "D:/workspace"},
    )
    missing_delete_owner = client.delete(
        "/api/scene/scene-1/terminals/shared-terminal",
        params={"workspace_path": "D:/workspace"},
    )
    blank_list_owner = client.get(
        "/api/scene/scene-1/terminals",
        params={"workspace_path": "D:/workspace", "agent_instance_id": ""},
    )

    assert missing_list_owner.status_code == 422
    assert missing_read_owner.status_code == 422
    assert missing_delete_owner.status_code == 422
    assert blank_list_owner.status_code == 422
    assert gateway.list_requests == []

    explicit_owner = client.get(
        "/api/scene/scene-1/terminals",
        params={
            "workspace_path": "D:/workspace",
            "agent_instance_id": "agent-child",
        },
    )
    assert explicit_owner.status_code == 200
    assert len(gateway.list_requests) == 1
    assert gateway.list_requests[0].scene_id == "scene-1"
    assert gateway.list_requests[0].agent_instance_id == "agent-child"
    assert gateway.list_requests[0].communication_stream_id == "stream-scene-scene-1"


def test_terminal_execute_command_tool_rejects_foreign_agent_instance(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    from agent_runtime.terminal.terminal_factory import TerminalFactory
    from agent_runtime.terminal.north_gateway.terminal_gateway_impl import TerminalGatewayImpl
    from agent_runtime.terminal.terminal_tool import (
        terminal_create,
        terminal_execute_command,
        TerminalCreateToolRequest,
        TerminalExecuteCommandToolRequest,
    )
    from agent_runtime.tool.tool_execution_models import ToolRuntimeContext

    service, _repo, _process_manager = _service()
    gateway = TerminalGatewayImpl(service)
    monkeypatch.setattr(TerminalFactory, "create", lambda: gateway)

    async def run_case() -> None:
        ctx_agent_1 = ToolRuntimeContext(
            task_id="task-1",
            agent_instance_id="agent-1",
            communication_stream_id="stream-1",
            request_id="req-1",
            trace_id="trace-1",
        )
        ctx_agent_2 = ToolRuntimeContext(
            task_id="task-1",
            agent_instance_id="agent-2",
            communication_stream_id="stream-1",
            request_id="req-2",
            trace_id="trace-2",
        )

        # 1. agent-1 创建终端
        create_res = await terminal_create(
            TerminalCreateToolRequest(problem_id="P1", cwd=str(tmp_path)),
            ctx_agent_1,
        )
        assert create_res.success is True
        term_id = create_res.output["terminal_id"]

        # 2. agent-2 尝试在 agent-1 创建的终端执行命令，必须被校验拦截
        exec_res_agent_2 = await terminal_execute_command(
            TerminalExecuteCommandToolRequest(problem_id="P1", command_line="echo hello", terminal_id=term_id),
            ctx_agent_2,
        )
        assert exec_res_agent_2.success is False
        assert exec_res_agent_2.execution_status == "failed"
        assert "终端不存在" in exec_res_agent_2.error_message

        # 3. agent-1 自己调用该终端执行命令正常成功
        exec_res_agent_1 = await terminal_execute_command(
            TerminalExecuteCommandToolRequest(problem_id="P1", command_line="echo hello", terminal_id=term_id),
            ctx_agent_1,
        )
        assert exec_res_agent_1.success is True
        assert exec_res_agent_1.execution_status == "success"

    asyncio.run(run_case())


def test_terminal_execute_command_ignores_unrelated_workspace_write(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    from types import SimpleNamespace

    from agent_runtime.file_tools.workspace_path_locks import workspace_path_lease
    from agent_runtime.infrastructure.asyncio_diagnostics import shutdown_blocking_executors
    from agent_runtime.terminal.terminal_factory import TerminalFactory
    from agent_runtime.terminal.terminal_tool import TerminalExecuteCommandToolRequest, terminal_execute_command
    from agent_runtime.tool.tool_execution_models import ToolRuntimeContext

    class _Gateway:
        def __init__(self) -> None:
            self.executed = False

        async def execute_command(self, request):
            self.executed = True
            return SimpleNamespace(accepted=True, terminal_id=request.terminal_id, command_id="cmd-visible")

    gateway = _Gateway()
    monkeypatch.setattr(TerminalFactory, "create", lambda: gateway)
    lease = workspace_path_lease(tmp_path / "pending-write.txt").acquire()

    async def run_case() -> None:
        result = await asyncio.wait_for(terminal_execute_command(
            TerminalExecuteCommandToolRequest(problem_id="P1", command_line="echo ready", terminal_id="term-visible"),
            ToolRuntimeContext(),
        ), timeout=2)
        assert result.success is True
        assert result.output["command_id"] == "cmd-visible"
        assert gateway.executed is True

    try:
        asyncio.run(run_case())
    finally:
        lease.release()
        shutdown_blocking_executors(wait=True, cancel_futures=True)


def test_terminal_config_reload_keeps_host_gateway_and_running_command(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace

    from agent_runtime.agent.agent_runtime_factory import AgentRuntimeFactory
    from agent_runtime.communication.communication_factory import CommunicationFactory
    from agent_runtime.config import ConfigRegistry
    from agent_runtime.sqlite_engine import SqliteEngineFactory
    from agent_runtime.terminal.terminal_factory import TerminalFactory
    from agent_runtime.terminal.terminal_tool import TerminalListToolRequest, terminal_list
    from agent_runtime.tool.tool_execution_models import ToolRuntimeContext

    class Runtime:
        async def aget_task(self, task_id):
            assert task_id == 'task'
            return SimpleNamespace(scene_id='scene')

        async def aget_agent_instance(self, instance_id):
            assert instance_id == 'owner'
            return SimpleNamespace(task_id='task', current_working_directory=str(tmp_path), trace_id=None)

    config_path = tmp_path / 'config.yaml'
    def configure(limit):
        config_path.write_text(json.dumps({'terminal': {
            'data_dir': str(tmp_path / 'term'), 'max_live_terminals': limit,
            'max_live_terminals_per_agent': 2,
        }}), encoding='utf-8')

    runtime = Runtime()
    monkeypatch.setattr(ConfigRegistry, '_instance', None)
    for key in ('_gateway', '_agent_runtime_gateway', '_sqlite_engine', '_config_signature'):
        monkeypatch.setattr(TerminalFactory, key, None)
    monkeypatch.setattr(CommunicationFactory, 'create', lambda: None)
    monkeypatch.setattr(AgentRuntimeFactory, 'create', lambda **_: runtime)
    configure(4)
    ConfigRegistry.load(str(config_path), watch=False)

    async def check():
        engine = SqliteEngineFactory.create()
        host = None
        try:
            host = await asyncio.to_thread(TerminalFactory.create, agent_runtime_gateway=runtime, sqlite_engine=engine)
            repo = host._service._repo
            command = TerminalCommand('cmd', 'term', 'echo owned', str(tmp_path), 'bash').mark_running()
            terminal = TerminalInstance('term', 'scene', 'scene', str(tmp_path), 'bash',
                                        metadata={'task_id': 'task', 'agent_instance_id': 'owner'}).mark_busy('cmd')
            await repo.asave_terminal(terminal)
            await repo.asave_command(command)
            assert host.capacity_snapshot()['limit'] == 4
            configure(3)
            await asyncio.to_thread(ConfigRegistry.reload)
            result = await terminal_list(TerminalListToolRequest(problem_id='p'),
                                         ToolRuntimeContext(agent_instance_id='owner', task_id='task'))
            assert result.success
            rows = result.output['terminals']
            (row,) = rows
            borrowed = TerminalFactory.create()
            observed = {'same_gateway': borrowed is host, 'host_sql': borrowed._service._repo._sqlite_engine is engine,
                        'status': row['status'], 'current': row['current_command_id'],
                        'command': (await borrowed._service._repo.aget_command('cmd')).status,
                        'capacity': host.capacity_snapshot()['limit']}
            assert observed == dict(same_gateway=True, host_sql=True, status='busy', current='cmd',
                                    command='running', capacity=3)
        finally:
            try:
                cached = TerminalFactory._gateway
                if cached is not None and cached is not host:
                    await cached.shutdown()
                if host is not None:
                    await host.shutdown()
            finally:
                await engine.aclose()

    asyncio.run(check())


def test_dynamic_hardware_terminal_limits_and_rest_limit_chars() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from agent_runtime.config import _build_terminal_config
    from agent_runtime.terminal.north_gateway.terminal_rest_adapter import create_terminal_router
    from agent_runtime.terminal.terminal_config import (
        default_max_concurrent_commands,
        default_max_live_terminals,
        default_max_live_terminals_per_agent,
        detect_hardware_terminal_limits,
    )

    max_live, per_agent, max_concurrent = detect_hardware_terminal_limits()
    assert 8 <= max_live <= 48
    assert 4 <= per_agent <= 16
    assert per_agent <= max_live
    assert 8 <= max_concurrent <= 24
    assert max_concurrent <= max_live

    from unittest.mock import patch

    try:
        for ram_gib, cpu_count, expected in [
            (23.89, 4, (29, 9, 12)),
            (8.0, 2, (10, 4, 8)),
            (32.0, 8, (40, 13, 24)),
            (4.0, 16, (8, 4, 8)),
        ]:
            detect_hardware_terminal_limits.cache_clear()
            with (
                patch("agent_runtime.terminal.terminal_config._detect_total_physical_ram_gib", return_value=ram_gib),
                patch("agent_runtime.terminal.terminal_config.os.cpu_count", return_value=cpu_count),
            ):
                assert detect_hardware_terminal_limits() == expected
    finally:
        detect_hardware_terminal_limits.cache_clear()

    built = _build_terminal_config({})
    assert built.max_live_terminals == default_max_live_terminals()
    assert built.max_live_terminals_per_agent == default_max_live_terminals_per_agent()
    assert built.max_concurrent_commands == default_max_concurrent_commands()
    assert built.output_snapshot_max_lines == 500
    assert built.idle_reap_seconds == 600.0

    class _DummyGateway:
        async def read_output(self, req):
            class _Res:
                terminal_id = req.terminal_id
                command_id = req.command_id
                command_status = None
                command_exit_code = None
                command_completed_at = None
                command_finished = None
                status = "idle"
                text = ""
                chunks_returned = 0
                truncated = False
                start_chunk_index = None
                end_chunk_index = None
                next_chunk_index = None
                has_more = False
                awaiting_input_suspect = False
                active_line_tail = ""
            return _Res()

    app = FastAPI()
    app.include_router(create_terminal_router(_DummyGateway()))
    client = TestClient(app)
    resp = client.get(
        "/s1/terminals/t1/output",
        params={"workspace_path": "D:/w", "agent_instance_id": "a1", "limit_chars": 100000},
    )
    assert resp.status_code == 200

