"""In-repository PTY API for trusted local scripts, without an Agent or a history database."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from uuid import uuid4

from agent_runtime.infrastructure.asyncio_diagnostics import (
    BlockingPool, BlockingPoolConfig, BlockingScheduler, ExecutorRegistry,
)
from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry
from agent_runtime.terminal.infrastructure.pty_terminal_process import PtyTerminalProcessManager
from agent_runtime.terminal.shell_policy import resolve_supported_shell
from agent_runtime.terminal.terminal_process import (
    TerminalCommandFinishedHandler, TerminalExitHandler, TerminalOutputHandler,
    TerminalProcessStartRequest, TerminalSessionStartRequest, TerminalShellReadyHandler,
)

__all__ = ["TerminalSession", "open_terminal"]


async def _ignore_exit(exit_code: int | None, error: str | None) -> None:
    pass


@dataclass(frozen=True, slots=True)
class TerminalSession:
    """One persistent integrated shell. Output is streamed, never stored by this API."""

    terminal_id: str
    cwd: str
    shell: str
    _manager: PtyTerminalProcessManager = field(repr=False)

    async def start_command(
        self, command_id: str, command_line: str, *, on_output: TerminalOutputHandler,
        timeout_ms: int | None = None,
    ) -> None:
        """Send only. The scope's finished callback receives the command ID and real status."""
        await self._manager.start_command(
            TerminalProcessStartRequest(self.terminal_id, command_id, command_line, self.cwd, self.shell, timeout_ms),
            on_output=on_output, on_exit=_ignore_exit,
        )

    async def write_input(self, text: str) -> int:
        return await self._manager.write_input(self.terminal_id, text)

    async def interrupt(self) -> None:
        await self._manager.interrupt_terminal(self.terminal_id)


@asynccontextmanager
async def open_terminal(
    *, cwd: str, on_command_finished: TerminalCommandFinishedHandler,
    shell: str | None = None, on_shell_ready: TerminalShellReadyHandler | None = None,
    on_exit: TerminalExitHandler = _ignore_exit,
) -> AsyncIterator[TerminalSession]:
    """Start one platform shell, wait for its integration handshake, and own its teardown.

    Await start_command to send, not to wait for completion. Supply async callbacks;
    consume output incrementally and keep them short. The API has no history store.
    Agent callers must use the host gateway for authorization, limits and events.
    """
    selected_shell = resolve_supported_shell(shell)
    terminal_id = uuid4().hex
    registry = RuntimeTaskRegistry()
    # A single standalone shell needs one reader and a separate control lane to close
    # or interrupt it even while the blocking native read is pending. Pools are lazy.
    pools = {pool.value: BlockingPoolConfig(pool.value, 1, f"pty-local-{pool.value}", max_pending=4)
             for pool in (BlockingPool.TERMINAL_READ, BlockingPool.TERMINAL_CONTROL)}
    scheduler = BlockingScheduler(ExecutorRegistry(pools))
    # No commands can use this single shell before READY; its private control lane
    # can also create it without adding a worker or borrowing a host pool.
    manager = PtyTerminalProcessManager(
        task_registry=registry, blocking_scheduler=scheduler, startup_pool=BlockingPool.TERMINAL_CONTROL,
        observe_host_stages=False,
    )
    try:
        await manager.start_terminal(
            TerminalSessionStartRequest(terminal_id=terminal_id, cwd=cwd, shell=selected_shell),
            on_exit=on_exit, on_shell_ready=on_shell_ready, on_command_finished=on_command_finished,
        )
        yield TerminalSession(terminal_id, cwd, selected_shell, manager)
    finally:
        try:
            await manager.shutdown()
        finally:
            try:
                stopped = await registry.shutdown(timeout=5)
                if stopped["pending"]:
                    raise RuntimeError("terminal tasks did not stop before the close deadline")
            finally:
                # Never join native workers on the event loop or shut a shared host pool.
                await asyncio.to_thread(scheduler.shutdown, wait=True, cancel_futures=True)
