from __future__ import annotations

import asyncio
import re
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool
from agent_runtime.sqlite_engine import SqliteEngineFactory
from agent_runtime.terminal.infrastructure import pty_terminal_process as pty
from agent_runtime.terminal.infrastructure.sqlite_terminal_repository import SqliteTerminalRepository
from agent_runtime.terminal.north_gateway.terminal_gateway_impl import TerminalGatewayImpl
from agent_runtime.terminal.north_gateway.terminal_rest_adapter import create_terminal_router
from agent_runtime.terminal.terminal_process import (
    TerminalProcessStartRequest,
    TerminalSessionStartRequest,
)
from agent_runtime.terminal.terminal_service import (
    TerminalRuntimeScope,
    TerminalRuntimeScopeResolver,
    TerminalService,
)


class _RecordingWinPty:
    def __init__(self) -> None:
        self.resize_calls: list[tuple[int, int]] = []
        self.close_calls: list[object] = []

    def isalive(self) -> bool:
        return True

    def setwinsize(self, rows: int, cols: int) -> None:
        self.resize_calls.append((rows, cols))

    def close(self, *args: object) -> None:
        self.close_calls.append(args)


class _RecordingProcessManager:
    def __init__(self) -> None:
        self.start_requests: list[TerminalSessionStartRequest] = []
        self.resize_calls: list[tuple[str, int, int]] = []
        self.started_gate: asyncio.Event | None = None
        self.started_entered: asyncio.Event | None = None

    async def start_terminal(
        self,
        request: TerminalSessionStartRequest,
        *,
        on_exit,
        on_shell_ready=None,
        on_command_finished=None,
    ) -> bool:
        self.start_requests.append(request)
        if self.started_entered is not None:
            self.started_entered.set()
        if self.started_gate is not None:
            await self.started_gate.wait()
        return True

    async def start_command(self, request: TerminalProcessStartRequest, *, on_output, on_exit) -> None:
        return None

    async def write_input(self, terminal_id: str, text: str) -> int:
        return len(text.encode("utf-8"))

    async def resize_terminal(self, terminal_id: str, *, rows: int, cols: int) -> bool:
        self.resize_calls.append((terminal_id, rows, cols))
        return True

    async def interrupt_terminal(self, terminal_id: str) -> None:
        return None

    async def terminate_terminal(self, terminal_id: str) -> None:
        return None

    async def shutdown(self) -> None:
        return None


def _make_service(tmp_path: Path, process_manager) -> tuple[SqliteEngineFactory, TerminalService]:
    sqlite_engine = SqliteEngineFactory.create()
    repo = SqliteTerminalRepository(lambda: str(tmp_path), sqlite_engine=sqlite_engine)
    service = TerminalService(
        repository=repo,
        process_manager=process_manager,
        scope_resolver=TerminalRuntimeScopeResolver(),
        default_shell="powershell" if sys.platform.startswith("win") else "bash",
    )
    return sqlite_engine, service


def test_pty_process_manager_resize_uses_control_pool_and_dedups(monkeypatch: pytest.MonkeyPatch) -> None:
    pool_calls: list[dict[str, object]] = []

    async def fake_monitored_to_thread(func, /, *args, **kwargs):
        pool_calls.append({"func": func, "args": args, **kwargs})
        return func(*args)

    monkeypatch.setattr(pty, "monitored_to_thread", fake_monitored_to_thread)
    manager = pty.PtyTerminalProcessManager()
    winpty = _RecordingWinPty()
    session = pty._TerminalSession(
        terminal_id="term-resize",
        shell="powershell",
        on_exit=lambda _c, _e: None,
        runtime_token="rt-1",
        rows=30,
        cols=120,
        winpty=winpty,
    )
    manager._sessions["term-resize"] = session

    async def run() -> None:
        assert await manager.resize_terminal("missing", rows=43, cols=85) is False
        assert await manager.resize_terminal("term-resize", rows=30, cols=120) is False
        assert await manager.resize_terminal("term-resize", rows=43, cols=85) is True
        assert await manager.resize_terminal("term-resize", rows=43, cols=85) is False

        session.closing = True
        assert await manager.resize_terminal("term-resize", rows=50, cols=100) is False

    asyncio.run(run())

    assert winpty.resize_calls == [(43, 85)]
    assert len(pool_calls) == 1
    assert pool_calls[0]["pool"] == BlockingPool.TERMINAL_CONTROL
    assert pool_calls[0]["operation"] == "terminal.windows_pty.resize"
    assert pool_calls[0]["args"] == (43, 85)


def test_service_and_rest_resize_sync_lifecycle_and_render_dimensions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process_manager = _RecordingProcessManager()
    sqlite_engine, service = _make_service(tmp_path, process_manager)
    gateway = TerminalGatewayImpl(service)
    app = FastAPI()
    app.include_router(create_terminal_router(gateway), prefix="/api/scene")

    render_calls: list[tuple[int, int]] = []

    def fake_render(chunks: list[str], *, columns: int = 120, rows: int = 30, scrollback: int = 10000):
        from agent_runtime.terminal.terminal_rendering import TerminalRenderedText

        render_calls.append((rows, columns))
        text = "".join(chunks)
        return TerminalRenderedText(text=text, line_count=len(text.splitlines()), renderer="fake")

    monkeypatch.setattr("agent_runtime.terminal.terminal_service.render_terminal_chunks", fake_render)

    scope = TerminalRuntimeScope(
        owner_type="scene",
        owner_id="scene-resize",
        default_cwd=str(tmp_path),
        agent_instance_id="agent-a",
    )

    try:
        async def setup_data():
            terminal = await service.create_terminal(scope)
            await service._handle_output(scope, terminal.terminal_id, "cmd-1", "pty", "LINE-1\r\n")
            return terminal.terminal_id

        terminal_id = asyncio.run(setup_data())
        assert process_manager.start_requests[-1].rows == 30
        assert process_manager.start_requests[-1].cols == 120

        with TestClient(app) as client:
            ok = client.post(
                f"/api/scene/scene-resize/terminals/{terminal_id}/resize",
                json={
                    "workspace_path": str(tmp_path),
                    "agent_instance_id": "agent-a",
                    "rows": 43,
                    "cols": 85,
                },
            )
            assert ok.status_code == 200
            assert ok.json() == {
                "terminal_id": terminal_id,
                "rows": 43,
                "cols": 85,
                "applied": True,
            }
            assert process_manager.resize_calls == [(terminal_id, 43, 85)]

            bad_rows = client.post(
                f"/api/scene/scene-resize/terminals/{terminal_id}/resize",
                json={
                    "workspace_path": str(tmp_path),
                    "agent_instance_id": "agent-a",
                    "rows": 2,
                    "cols": 85,
                },
            )
            assert bad_rows.status_code == 422

            wrong_agent = client.post(
                f"/api/scene/scene-resize/terminals/{terminal_id}/resize",
                json={
                    "workspace_path": str(tmp_path),
                    "agent_instance_id": "agent-other",
                    "rows": 43,
                    "cols": 85,
                },
            )
            assert wrong_agent.status_code == 404

        async def verify_render_and_respawn():
            await service.read_output(scope, terminal_id=terminal_id, mode="tail", tail_lines=80)
            assert render_calls[-1] == (43, 85)

            # Close/reap runtime then respawn; synced viewport dimensions should be preserved.
            await service.close_terminal(scope, terminal_id)
            await service.execute_command(scope, terminal_id=terminal_id, command_line="echo ok")
            assert process_manager.start_requests[-1].rows == 43
            assert process_manager.start_requests[-1].cols == 85

            # New terminal under the same scene inherits owner's latest synced viewport size.
            second = await service.create_terminal(scope)
            assert process_manager.start_requests[-1].terminal_id == second.terminal_id
            assert process_manager.start_requests[-1].rows == 43
            assert process_manager.start_requests[-1].cols == 85

            # Delete clears terminal-level dimensions.
            await service.delete_terminal(scope, terminal_id)
            assert terminal_id not in service._terminal_dimensions

        asyncio.run(verify_render_and_respawn())
    finally:
        async def _cleanup():
            try:
                await service.shutdown()
            finally:
                await sqlite_engine.aclose()

        asyncio.run(_cleanup())


def test_resize_arriving_mid_startup_is_applied_after_start_completes(tmp_path: Path) -> None:
    process_manager = _RecordingProcessManager()
    sqlite_engine, service = _make_service(tmp_path, process_manager)
    scope = TerminalRuntimeScope(
        owner_type="scene",
        owner_id="scene-race",
        default_cwd=str(tmp_path),
        agent_instance_id="agent-a",
    )

    try:
        async def run() -> None:
            terminal = await service.create_terminal(scope)
            await service.close_terminal(scope, terminal.terminal_id)
            process_manager.started_gate = asyncio.Event()
            process_manager.started_entered = asyncio.Event()
            exec_task = asyncio.create_task(
                service.execute_command(scope, terminal_id=terminal.terminal_id, command_line="echo hi")
            )
            await asyncio.wait_for(process_manager.started_entered.wait(), timeout=2.0)
            await service.resize_terminal(scope, terminal_id=terminal.terminal_id, rows=44, cols=96)
            process_manager.started_gate.set()
            await exec_task
            assert (terminal.terminal_id, 44, 96) in process_manager.resize_calls

        asyncio.run(run())
    finally:
        async def _cleanup():
            try:
                await service.shutdown()
            finally:
                await sqlite_engine.aclose()

        asyncio.run(_cleanup())


@pytest.mark.skipif(not sys.platform.startswith("win"), reason="Windows ConPTY only")
def test_windows_conpty_resize_keeps_screen_and_prompt_aligned(tmp_path: Path) -> None:
    manager = pty.PtyTerminalProcessManager()
    chunks_cmd1: list[str] = []
    chunks_cmd2: list[str] = []
    done_cmd1 = asyncio.Event()
    done_cmd2 = asyncio.Event()
    finished: list[tuple[str, int | None, str | None, str]] = []
    cmd1_ready = asyncio.Event()
    ready_count = 0

    async def on_exit(_code, _err) -> None:
        return None

    async def on_shell_ready(_terminal_id: str) -> None:
        nonlocal ready_count
        ready_count += 1
        if ready_count >= 2:
            cmd1_ready.set()

    async def on_cmd_finished(command_id: str, exit_code: int | None, error_message: str | None, final_status: str) -> None:
        finished.append((command_id, exit_code, error_message, final_status))
        if command_id == "cmd-1":
            done_cmd1.set()
        elif command_id == "cmd-2":
            done_cmd2.set()

    async def run() -> None:
        try:
            started = await manager.start_terminal(
                TerminalSessionStartRequest(
                    terminal_id="term-win-resize",
                    cwd=str(tmp_path),
                    shell="powershell",
                    cols=120,
                    rows=30,
                ),
                on_exit=on_exit,
                on_shell_ready=on_shell_ready,
                on_command_finished=on_cmd_finished,
            )
            assert started is True

            assert await manager.resize_terminal("term-win-resize", rows=43, cols=85) is True

            async def on_out_1(_stream: str, text: str) -> None:
                chunks_cmd1.append(text)

            await manager.start_command(
                TerminalProcessStartRequest(
                    terminal_id="term-win-resize",
                    command_id="cmd-1",
                    command_line='1..80 | ForEach-Object { "LINE-$_" }',
                    cwd=str(tmp_path),
                    shell="powershell",
                    timeout_ms=15000,
                ),
                on_output=on_out_1,
                on_exit=lambda _c, _e: None,
            )
            await asyncio.wait_for(done_cmd1.wait(), timeout=15.0)
            await asyncio.wait_for(cmd1_ready.wait(), timeout=10.0)

            async def on_out_2(_stream: str, text: str) -> None:
                chunks_cmd2.append(text)

            await manager.start_command(
                TerminalProcessStartRequest(
                    terminal_id="term-win-resize",
                    command_id="cmd-2",
                    command_line='Start-Sleep -Milliseconds 150; Write-Output "WAKE_OK"',
                    cwd=str(tmp_path),
                    shell="powershell",
                    timeout_ms=15000,
                ),
                on_output=on_out_2,
                on_exit=lambda _c, _e: None,
            )
            await asyncio.wait_for(done_cmd2.wait(), timeout=15.0)
            await asyncio.sleep(0.25)
        finally:
            await manager.shutdown()

    asyncio.run(run())

    assert [item[:2] for item in finished] == [("cmd-1", 0), ("cmd-2", 0)]
    from agent_runtime.terminal.terminal_rendering import render_terminal_chunks

    rendered = render_terminal_chunks(chunks_cmd1 + chunks_cmd2, columns=85, rows=43, scrollback=1000)
    lines = rendered.text.splitlines()
    line_nums = [
        int(line.split("-", 1)[1].strip())
        for line in lines
        if line.startswith("LINE-") and line.split("-", 1)[1].strip().isdigit()
    ]
    assert len(line_nums) >= 78
    assert line_nums[-40:] == list(range(41, 81))
    assert any(num in line_nums for num in range(1, 10))
    # Verify ConPTY switched to 43-row repaints (previously capped at 30 rows)
    cmd2_joined = "".join(chunks_cmd2)
    assert "LINE-41" in cmd2_joined and "LINE-51" in cmd2_joined
    wake_idx = max(idx for idx, line in enumerate(lines) if "WAKE_OK" in line)
    tail_after_wake = lines[wake_idx + 1 :]
    assert not any(line.startswith("LINE-") for line in tail_after_wake)


def test_resize_propagates_to_same_owner_live_siblings_only(tmp_path: Path) -> None:
    process_manager = _RecordingProcessManager()
    sqlite_engine, service = _make_service(tmp_path, process_manager)
    scope_a = TerminalRuntimeScope(
        owner_type="scene",
        owner_id="scene-siblings",
        default_cwd=str(tmp_path),
        agent_instance_id="agent-a",
    )
    scope_b = TerminalRuntimeScope(
        owner_type="scene",
        owner_id="scene-siblings",
        default_cwd=str(tmp_path),
        agent_instance_id="agent-b",
    )

    try:
        async def run() -> None:
            t1 = await service.create_terminal(scope_a)
            t2 = await service.create_terminal(scope_a)
            tb = await service.create_terminal(scope_b)
            process_manager.resize_calls.clear()

            await service.resize_terminal(scope_a, terminal_id=t1.terminal_id, rows=38, cols=92)
            assert (t1.terminal_id, 38, 92) in process_manager.resize_calls
            assert (t2.terminal_id, 38, 92) in process_manager.resize_calls
            assert all(tid != tb.terminal_id for tid, _, _ in process_manager.resize_calls)
            assert service._terminal_dimensions[t2.terminal_id] == (38, 92)
            assert service._terminal_dimensions[tb.terminal_id] == (30, 120)

        asyncio.run(run())
    finally:
        async def _cleanup():
            try:
                await service.shutdown()
            finally:
                await sqlite_engine.aclose()

        asyncio.run(_cleanup())


@pytest.mark.skipif(not sys.platform.startswith("win"), reason="Windows ConPTY only")
def test_windows_conpty_first_command_keeps_prompt_before_echo(tmp_path: Path) -> None:
    manager = pty.PtyTerminalProcessManager()
    chunks_cmd1: list[str] = []
    done_cmd1 = asyncio.Event()

    async def on_exit(_code, _err) -> None:
        return None

    async def on_cmd_finished(command_id: str, exit_code: int | None, error_message: str | None, final_status: str) -> None:
        if command_id == "cmd-1":
            done_cmd1.set()

    async def run() -> None:
        try:
            await manager.start_terminal(
                TerminalSessionStartRequest(
                    terminal_id="term-win-prompt",
                    cwd=str(tmp_path),
                    shell="powershell",
                    cols=160,
                    rows=30,
                ),
                on_exit=on_exit,
                on_command_finished=on_cmd_finished,
            )

            async def on_out(_stream: str, text: str) -> None:
                chunks_cmd1.append(text)

            await manager.start_command(
                TerminalProcessStartRequest(
                    terminal_id="term-win-prompt",
                    command_id="cmd-1",
                    command_line='Write-Output "HELLO_ONE" 2>&1; Write-Output "HELLO_TWO"',
                    cwd=str(tmp_path),
                    shell="powershell",
                    timeout_ms=15000,
                ),
                on_output=on_out,
                on_exit=lambda _c, _e: None,
            )
            await asyncio.wait_for(done_cmd1.wait(), timeout=15.0)
        finally:
            await manager.shutdown()

    asyncio.run(run())

    from agent_runtime.terminal.terminal_rendering import render_terminal_chunks

    rendered = render_terminal_chunks(chunks_cmd1, columns=160, rows=30, scrollback=1000)
    lines = rendered.text.splitlines()
    assert lines[0].startswith("PS[")
    assert "PS>" not in lines[0]
    assert re.match(r"^PS\[[^\]]+\] .+> \S", lines[0])
    assert lines[0].count("HELLO_ONE") == 1
    assert "HELLO_ONE" in lines[1:]
    assert "HELLO_TWO" in lines[1:]
