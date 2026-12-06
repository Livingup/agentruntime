import asyncio
import logging
import threading

import pytest

from agent_runtime.infrastructure.asyncio_diagnostics import (
    BlockingPool,
    _default_pool_configs,
    configure_blocking_pool,
    shutdown_blocking_executors,
)
from agent_runtime.terminal.terminal import TerminalInstance
from agent_runtime.terminal.terminal_command import TerminalCommand
from agent_runtime.terminal.terminal_output import TerminalOutputChunk
from agent_runtime.terminal.terminal_errors import TerminalOutputPersistenceError
from agent_runtime.terminal.infrastructure.sqlite_terminal_repository import SqliteTerminalRepository
from agent_runtime.terminal.terminal_process import TerminalProcessStartRequest, TerminalSessionStartRequest
from agent_runtime.terminal.terminal_service import (
    TerminalRuntimeScope,
    TerminalRuntimeScopeResolver,
    TerminalService,
)


class _FakeTerminalRepository:
    def __init__(self) -> None:
        self.terminal = TerminalInstance(
            terminal_id="term-1",
            owner_type="task",
            owner_id="task-1",
            cwd="D:/workspace",
            shell="powershell",
        )
        self.command = TerminalCommand(
            command_id="cmd-1",
            terminal_id="term-1",
            command_line="python app.py",
            actual_cwd="D:/workspace",
            shell="powershell",
        )
        self.chunks = [
            TerminalOutputChunk(
                terminal_id="term-1",
                command_id="cmd-1",
                chunk_index=0,
                byte_offset=0,
                stream="stdout",
                chunk="first line\n",
            ),
            TerminalOutputChunk(
                terminal_id="term-1",
                command_id="cmd-1",
                chunk_index=1,
                byte_offset=11,
                stream="stdout",
                chunk="match line\n",
            ),
            TerminalOutputChunk(
                terminal_id="term-1",
                command_id="cmd-1",
                chunk_index=2,
                byte_offset=22,
                stream="stdout",
                chunk="last line\n",
            ),
        ]
        self.list_threads: list[str] = []
        self.search_threads: list[str] = []
        self.persistence_snapshot = {
            "pending_count": 0,
            "pending_bytes": 0,
            "pending_count_limit": 8192,
            "consecutive_failures": 0,
        }

    def reset_runtime_state(self) -> int:
        return 0

    def save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        self.terminal = terminal
        return terminal

    def delete_terminal_data(self, terminal_id: str) -> int:
        return 0

    def get_terminal(self, terminal_id: str) -> TerminalInstance | None:
        return self.terminal if terminal_id == self.terminal.terminal_id else None

    def list_terminals_by_owner(self, owner_type: str, owner_id: str, *, include_deleted: bool = False):
        return [self.terminal] if owner_type == self.terminal.owner_type and owner_id == self.terminal.owner_id else []

    def list_terminals_by_task_id(self, task_id: str, *, include_deleted: bool = False):
        return [self.terminal] if task_id == self.terminal.owner_id else []

    def find_idle_terminal(self, owner_type: str, owner_id: str) -> TerminalInstance | None:
        return self.terminal

    def save_command(self, command: TerminalCommand) -> TerminalCommand:
        self.command = command
        return command

    def get_command(self, command_id: str) -> TerminalCommand | None:
        return self.command if command_id == self.command.command_id else None

    def list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100):
        return [self.command]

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

    def output_persistence_snapshot(self) -> dict[str, object]:
        return dict(self.persistence_snapshot)

    def next_output_chunk_index(self, terminal_id: str, command_id: str) -> int:
        return len(self.chunks)

    def list_output_chunks(
        self,
        terminal_id: str,
        *,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
    ) -> list[TerminalOutputChunk]:
        self.list_threads.append(threading.current_thread().name)
        chunks = [chunk for chunk in self.chunks if chunk.terminal_id == terminal_id]
        if command_id is not None:
            chunks = [chunk for chunk in chunks if chunk.command_id == command_id]
        if after_chunk_index is not None:
            chunks = [chunk for chunk in chunks if chunk.chunk_index > after_chunk_index]
        return chunks[offset: offset + limit]

    def search_output_chunks(
        self,
        terminal_id: str,
        query: str,
        *,
        command_id: str | None = None,
        case_sensitive: bool = False,
        limit: int = 100,
    ) -> list[TerminalOutputChunk]:
        self.search_threads.append(threading.current_thread().name)
        chunks = [chunk for chunk in self.chunks if chunk.terminal_id == terminal_id]
        if command_id is not None:
            chunks = [chunk for chunk in chunks if chunk.command_id == command_id]
        return chunks[:limit]


class _UnusedProcessManager:
    async def start_terminal(
        self,
        request: TerminalSessionStartRequest,
        *,
        on_exit,
        on_shell_ready=None,
        on_command_finished=None,
    ):
        return True

    async def start_command(self, request: TerminalProcessStartRequest, *, on_output, on_exit) -> None:
        return None

    async def write_input(self, terminal_id: str, text: str) -> int:
        return len(text)

    async def interrupt_terminal(self, terminal_id: str) -> None:
        return None

    async def terminate_terminal(self, terminal_id: str) -> None:
        return None

    async def shutdown(self) -> None:
        return None


def _service(repo: _FakeTerminalRepository) -> TerminalService:
    return TerminalService(
        repository=repo,
        process_manager=_UnusedProcessManager(),
        scope_resolver=TerminalRuntimeScopeResolver(),
        max_output_chars_per_read=50000,
    )


def _scope() -> TerminalRuntimeScope:
    return TerminalRuntimeScope(owner_type="task", owner_id="task-1", default_cwd="D:/workspace")


def test_read_output_offloads_since_page_and_tail_repo_queries_to_db_pool() -> None:
    default = _default_pool_configs()[BlockingPool.DB_TRACE_LOG.value]
    configure_blocking_pool(
        BlockingPool.DB_TRACE_LOG,
        max_workers=2,
        isolated=True,
        thread_name_prefix="test-terminal-db",
        max_pending=8,
    )
    repo = _FakeTerminalRepository()
    service = _service(repo)

    async def run_case() -> None:
        since = await service.read_output(
            _scope(),
            terminal_id="term-1",
            command_id="cmd-1",
            mode="since",
            after_chunk_index=0,
            limit_lines=10,
        )
        page = await service.read_output(
            _scope(),
            terminal_id="term-1",
            command_id="cmd-1",
            mode="page",
            offset=1,
            limit_lines=1,
        )
        tail = await service.read_output(
            _scope(),
            terminal_id="term-1",
            command_id="cmd-1",
            mode="tail",
            tail_lines=1,
            limit_lines=10,
        )

        assert since.start_chunk_index == 1
        assert since.next_chunk_index == 3
        assert page.start_chunk_index == 1
        assert page.chunks_returned == 1
        assert tail.text.strip().endswith("last line")

    try:
        asyncio.run(run_case())
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(
            BlockingPool.DB_TRACE_LOG,
            max_workers=default.max_workers,
            isolated=default.isolated,
            thread_name_prefix=default.thread_name_prefix,
            max_pending=default.max_pending,
            max_waiters=default.max_waiters,
            wait_timeout_ms=default.wait_timeout_ms,
        )

    assert repo.list_threads
    assert all(thread_name.startswith("test-terminal-db") for thread_name in repo.list_threads)


def test_read_output_search_offload_diagnostics_do_not_log_query(caplog: pytest.LogCaptureFixture) -> None:
    default = _default_pool_configs()[BlockingPool.DB_TRACE_LOG.value]
    configure_blocking_pool(
        BlockingPool.DB_TRACE_LOG,
        max_workers=1,
        isolated=True,
        thread_name_prefix="test-terminal-search",
        max_pending=4,
    )
    repo = _FakeTerminalRepository()
    service = _service(repo)

    async def run_case():
        with caplog.at_level(logging.DEBUG, logger="agent_runtime.terminal.terminal_service"):
            with caplog.at_level(logging.DEBUG, logger="agent_runtime.infrastructure.asyncio_diagnostics"):
                return await service.read_output(
                    _scope(),
                    terminal_id="term-1",
                    command_id="cmd-1",
                    mode="search",
                    query="super-secret-query",
                    case_sensitive=True,
                    limit_lines=2,
                )

    try:
        result = asyncio.run(run_case())
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(
            BlockingPool.DB_TRACE_LOG,
            max_workers=default.max_workers,
            isolated=default.isolated,
            thread_name_prefix=default.thread_name_prefix,
            max_pending=default.max_pending,
            max_waiters=default.max_waiters,
            wait_timeout_ms=default.wait_timeout_ms,
        )

    assert result.chunks_returned == 2
    assert repo.search_threads
    assert all(thread_name.startswith("test-terminal-search") for thread_name in repo.search_threads)
    assert "query_length=18" in caplog.text
    assert "super-secret-query" not in caplog.text


def test_live_output_stays_in_ring_until_command_exit_saves_500_line_snapshot() -> None:
    class _SnapshotPM:
        def __init__(self) -> None:
            self.on_output = None
            self.on_exit = None
            self.on_ready = None

        async def start_terminal(self, request, *, on_exit=None, on_shell_ready=None, on_command_finished=None) -> bool:
            self.on_ready = on_shell_ready
            return True

        async def start_command(self, request, *, on_output, on_exit) -> None:
            self.on_output = on_output
            self.on_exit = on_exit

        async def terminate_terminal(self, terminal_id: str) -> None:
            return None

        async def shutdown(self) -> None:
            return None

    repo = _FakeTerminalRepository()
    repo.chunks = []
    mutated_paths: list[str] = []
    pm = _SnapshotPM()
    service = TerminalService(
        repository=repo,
        process_manager=pm,
        scope_resolver=TerminalRuntimeScopeResolver(),
        output_coalesce_interval_ms=0,
        output_snapshot_max_lines=500,
        on_workspace_mutated=lambda path: mutated_paths.append(str(path)),
    )

    async def run_case() -> None:
        scope = _scope()
        terminal = await service.create_terminal(scope, cwd="D:/workspace")
        accepted = await service.execute_command(scope, command_line="seq 700", terminal_id=terminal.terminal_id)
        command_id = accepted.command.command_id

        payload = "".join(f"L-{i}\n" for i in range(700))
        await service._handle_output(scope, terminal.terminal_id, command_id, "stdout", payload)
        await service._flush_command_outputs(terminal.terminal_id, command_id)

        # Streaming must NOT write live chunks to SQLite.
        assert repo.chunks == []
        live_read = await service.read_output(
            scope, terminal_id=terminal.terminal_id, command_id=command_id, mode="tail", tail_lines=100,
        )
        assert "L-699" in live_read.text
        assert repo.list_threads == []

        # Command completion persists <=500 trailing lines and invokes workspace mutation hook.
        await pm.on_exit(0, None)
        assert repo.get_command(command_id).status == "completed"
        assert mutated_paths == ["D:\\workspace"] or mutated_paths == ["D:/workspace"]
        persisted_text = "".join(c.chunk for c in repo.chunks if c.command_id == command_id)
        assert "L-699\n" in persisted_text
        assert "L-200\n" in persisted_text
        assert "L-199\n" not in persisted_text

    asyncio.run(run_case())


def test_wait_for_read_does_not_poll_sqlite_while_command_running() -> None:
    class _RunningPM:
        async def start_terminal(self, request, *, on_exit=None, on_shell_ready=None, on_command_finished=None) -> bool:
            return True

        async def start_command(self, request, *, on_output, on_exit) -> None:
            return None

        async def terminate_terminal(self, terminal_id: str) -> None:
            return None

        async def shutdown(self) -> None:
            return None

    class _CountingRepo(_FakeTerminalRepository):
        def __init__(self) -> None:
            super().__init__()
            self.chunks = []
            self.get_command_calls = 0

        def get_command(self, command_id: str):
            self.get_command_calls += 1
            return super().get_command(command_id)

    repo = _CountingRepo()
    service = TerminalService(
        repository=repo,
        process_manager=_RunningPM(),
        scope_resolver=TerminalRuntimeScopeResolver(),
        output_coalesce_interval_ms=0,
    )

    async def run_case() -> None:
        scope = _scope()
        terminal = await service.create_terminal(scope, cwd="D:/workspace")
        accepted = await service.execute_command(scope, command_line="sleep 5", terminal_id=terminal.terminal_id)
        command_id = accepted.command.command_id
        calls_before_wait = repo.get_command_calls
        list_before_wait = len(repo.list_threads)
        rounds = await service._wait_for_read(
            terminal_id=terminal.terminal_id,
            command_id=command_id,
            mode="tail",
            after_chunk_index=None,
            wait_timeout_ms=650,
        )
        assert rounds >= 1
        assert repo.get_command_calls == calls_before_wait
        assert len(repo.list_threads) == list_before_wait

    asyncio.run(run_case())


def test_command_concurrency_and_idle_reaper_preserve_logical_terminal() -> None:
    from agent_runtime.terminal.north_gateway.terminal_contracts import ExecuteTerminalCommandRequest
    from agent_runtime.terminal.north_gateway.terminal_gateway_impl import TerminalGatewayImpl
    from agent_runtime.terminal.terminal_errors import TerminalCapacityExceededError

    class _ReapPM:
        def __init__(self) -> None:
            self.started_terminals: list[str] = []
            self.live_terminals: set[str] = set()
            self.terminated_terminals: list[str] = []
            self.callbacks: dict[str, tuple] = {}

        async def start_terminal(self, request, *, on_exit=None, on_shell_ready=None, on_command_finished=None) -> bool:
            self.callbacks[request.terminal_id] = (on_exit, on_shell_ready, on_command_finished)
            if request.terminal_id in self.live_terminals:
                return False
            self.live_terminals.add(request.terminal_id)
            self.started_terminals.append(request.terminal_id)
            return True

        async def start_command(self, request, *, on_output, on_exit) -> None:
            self.callbacks[request.terminal_id] = (*self.callbacks[request.terminal_id][:1], self.callbacks[request.terminal_id][1], on_exit)
            await on_output("stdout", f"ran:{request.command_line}\n")

        async def interrupt_terminal(self, terminal_id: str) -> None:
            raise KeyError(terminal_id)

        async def terminate_terminal(self, terminal_id: str) -> None:
            self.live_terminals.discard(terminal_id)
            self.terminated_terminals.append(terminal_id)

        async def shutdown(self) -> None:
            return None

    class _MultiRepo(_FakeTerminalRepository):
        def __init__(self) -> None:
            super().__init__()
            self.terminals: dict[str, TerminalInstance] = {}
            self.commands: dict[str, TerminalCommand] = {}
            self.chunks = []

        def save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
            self.terminals[terminal.terminal_id] = terminal
            return terminal

        def get_terminal(self, terminal_id: str):
            return self.terminals.get(terminal_id)

        def list_terminals_by_owner(self, owner_type: str, owner_id: str, *, include_deleted: bool = False):
            return [t for t in self.terminals.values() if t.owner_type == owner_type and t.owner_id == owner_id]

        def save_command(self, command: TerminalCommand) -> TerminalCommand:
            self.commands[command.command_id] = command
            return command

        def get_command(self, command_id: str):
            return self.commands.get(command_id)

        def list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100):
            return [c for c in self.commands.values() if c.terminal_id == terminal_id][:limit]

    repo = _MultiRepo()
    pm = _ReapPM()
    service = TerminalService(
        repository=repo,
        process_manager=pm,
        scope_resolver=TerminalRuntimeScopeResolver(),
        max_live_terminals=6,
        max_live_terminals_per_agent=6,
        max_concurrent_commands=2,
        command_concurrency_wait_seconds=0.05,
        idle_reap_seconds=30.0,
        output_coalesce_interval_ms=0,
    )
    gateway = TerminalGatewayImpl(service)

    async def run_case() -> None:
        scope_a = TerminalRuntimeScope(owner_type="task", owner_id="task-1", default_cwd="D:/workspace", agent_instance_id="a1")
        scope_b = TerminalRuntimeScope(owner_type="task", owner_id="task-1", default_cwd="D:/workspace", agent_instance_id="a2")
        t1 = await service.create_terminal(scope_a, cwd="D:/workspace")
        t2 = await service.create_terminal(scope_b, cwd="D:/workspace")
        c1 = await service.execute_command(scope_a, command_line="first", terminal_id=t1.terminal_id)
        await service.execute_command(scope_b, command_line="second", terminal_id=t2.terminal_id)
        with pytest.raises(TerminalCapacityExceededError) as exc_info:
            await service.execute_command(
                TerminalRuntimeScope(owner_type="task", owner_id="task-1", default_cwd="D:/workspace", agent_instance_id="a3"),
                command_line="third",
            )
        assert exc_info.value.scope == "command_concurrency"

        # Finish command 1 -> idle reap after threshold keeps logical terminal & ring output.
        await pm.callbacks[t1.terminal_id][2](0, None)
        await pm.callbacks[t1.terminal_id][1](t1.terminal_id)
        service._last_activity_monotonic[t1.terminal_id] -= 31.0
        reaped = await service.reap_idle_terminals_once()
        assert t1.terminal_id in reaped
        assert repo.get_terminal(t1.terminal_id).status == "idle"
        assert "ran:first" in (await service.read_output(scope_a, terminal_id=t1.terminal_id, mode="tail")).text
        # Idempotent ctrl_c on reaped terminal returns 0 cleanly.
        assert await service.write_input(scope_a, terminal_id=t1.terminal_id, control="ctrl_c") == 0

        # Next execute_command on logical terminal_id transparently respawns PTY with zero extra tool fields.
        res = await gateway.execute_command(
            ExecuteTerminalCommandRequest(
                workspace_path="D:/workspace",
                task_id="task-1",
                agent_instance_id="a1",
                terminal_id=t1.terminal_id,
                command_line="after-reap",
            )
        )
        assert res.terminal_id == t1.terminal_id
        assert pm.started_terminals.count(t1.terminal_id) == 2
        assert not hasattr(res, "pty_restarted")

    asyncio.run(run_case())


def test_repository_write_failures_preserve_pending_and_command_truth(tmp_path, monkeypatch) -> None:
    repo = SqliteTerminalRepository(lambda: str(tmp_path / "terminal-data"))
    terminal = TerminalInstance(
        terminal_id="term-1",
        owner_type="task",
        owner_id="task-1",
        cwd="D:/workspace",
        shell="powershell",
    )
    command = TerminalCommand(
        command_id="cmd-1",
        terminal_id="term-1",
        command_line="echo hello",
        actual_cwd="D:/workspace",
        shell="powershell",
    )
    repo.save_terminal(terminal)
    repo.save_command(command)
    monkeypatch.setattr(repo, "_ensure_writer_locked", lambda: None)
    repo.append_output_chunk_auto(
        terminal_id="term-1",
        command_id="cmd-1",
        stream="stdout",
        text="hello",
        byte_offset=0,
    )
    real_connection = repo._connection()

    class _AlwaysFailingConnection:
        def __getattr__(self, name):
            return getattr(real_connection, name)

        def executemany(self, _sql, _rows):
            raise RuntimeError("injected output disk failure")

    repo._conn = _AlwaysFailingConnection()
    for _ in range(3):
        assert repo._flush_pending_batch() == 0
    snapshot = repo.output_persistence_snapshot()
    assert snapshot["pending_count"] == 1
    assert snapshot["pending_bytes"] == 5
    assert snapshot["consecutive_failures"] == 3
    with pytest.raises(TerminalOutputPersistenceError):
        repo.list_output_chunks("term-1", command_id="cmd-1")

    completed = command.complete(exit_code=0, stdout_bytes=5, stderr_bytes=0)
    repo.save_command(completed)
    assert repo.get_command("cmd-1").status == "completed"
    assert repo.output_persistence_snapshot()["pending_count"] == 1

    repo._conn = real_connection
    chunks = repo.list_output_chunks("term-1", command_id="cmd-1")
    assert [chunk.chunk for chunk in chunks] == ["hello"]
    assert repo.output_persistence_snapshot()["pending_count"] == 0
    repo.close()
