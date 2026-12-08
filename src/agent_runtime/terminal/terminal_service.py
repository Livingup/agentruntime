from __future__ import annotations

import asyncio
import inspect
import logging
import os
import re
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from weakref import WeakValueDictionary

from agent_runtime.agent.north_gateway.agent_runtime_contracts import AgentRuntimeGateway
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
    PublishCommunicationMessageRequest,
)
from agent_runtime.infrastructure.asyncio_diagnostics import (
    BlockingPool,
    BlockingPoolOverloadedError,
    monitored_to_thread,
)
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.terminal.terminal import (
    TERMINAL_STATUS_BUSY,
    TERMINAL_STATUS_DELETED,
    TERMINAL_STATUS_ERROR,
    TERMINAL_STATUS_IDLE,
    TerminalInstance,
)
from agent_runtime.terminal.terminal_command import (
    TERMINAL_COMMAND_STATUS_CANCELLED,
    TERMINAL_COMMAND_STATUS_COMPLETED,
    TERMINAL_COMMAND_STATUS_FAILED,
    TERMINAL_COMMAND_STATUS_TIMEOUT,
    TerminalCommand,
)
from agent_runtime.terminal.shell_policy import platform_supported_shell, resolve_supported_shell
from agent_runtime.terminal.terminal_config import (
    TerminalConfig,
    default_max_concurrent_commands,
    default_max_live_terminals,
    default_max_live_terminals_per_agent,
)
from agent_runtime.terminal.terminal_errors import TerminalCapacityExceededError
from agent_runtime.terminal.terminal_output import TERMINAL_OUTPUT_STREAMS, TerminalOutputChunk
from agent_runtime.terminal.terminal_output_ring import TerminalOutputRing
from agent_runtime.terminal.terminal_process import TerminalProcessManager, TerminalProcessStartRequest, TerminalSessionStartRequest
from agent_runtime.terminal.terminal_repository import TerminalRepository
from agent_runtime.terminal.terminal_rendering import render_terminal_chunks

ReadMode = Literal["tail", "page", "since", "search"]
MAX_TERMINAL_READ_WAIT_TIMEOUT_MS = 600_000
_DEFAULT_TERMINAL_ROWS = 30
_DEFAULT_TERMINAL_COLS = 120
_MIN_TERMINAL_ROWS = 5
_MAX_TERMINAL_ROWS = 500
_MIN_TERMINAL_COLS = 20
_MAX_TERMINAL_COLS = 500
TERMINAL_COMMAND_FINISHED_STATUSES = frozenset({
    TERMINAL_COMMAND_STATUS_COMPLETED,
    TERMINAL_COMMAND_STATUS_FAILED,
    TERMINAL_COMMAND_STATUS_CANCELLED,
    TERMINAL_COMMAND_STATUS_TIMEOUT,
})
logger = logging.getLogger(__name__)


@asynccontextmanager
async def _selection_guard(lock: asyncio.Lock) -> AsyncIterator[None]:
    with observe_stage(ResourceStage.TERMINAL_SELECT):
        await lock.acquire()
    try:
        yield
    finally:
        lock.release()


@dataclass(frozen=True, slots=True)
class TerminalRuntimeScope:
    owner_type: str
    owner_id: str
    default_cwd: str
    communication_stream_id: str | None = None
    tool_call_id: str | None = None
    task_id: str | None = None
    agent_instance_id: str | None = None
    trace_id: str | None = None


@dataclass(slots=True)
class _PendingTerminalOutput:
    scope: TerminalRuntimeScope
    terminal_id: str
    command_id: str
    stream: str
    parts: list[str]
    byte_offset: int
    chunk_count: int = 0
    pending_bytes: int = 0
    flush_task: asyncio.Task[None] | None = None


@dataclass(frozen=True, slots=True)
class ExecuteCommandAccepted:
    accepted: bool
    terminal: TerminalInstance
    command: TerminalCommand


@dataclass(frozen=True, slots=True)
class TerminalOutputReadResult:
    terminal_id: str
    command_id: str | None
    command_status: str | None
    command_exit_code: int | None
    command_completed_at: str | None
    command_finished: bool | None
    status: str
    text: str
    chunks_returned: int
    truncated: bool
    start_chunk_index: int | None
    end_chunk_index: int | None
    next_chunk_index: int | None
    has_more: bool
    awaiting_input_suspect: bool = False
    active_line_tail: str = ""


@dataclass(frozen=True, slots=True)
class TerminalResizeResult:
    terminal_id: str
    rows: int
    cols: int
    applied: bool


@dataclass(slots=True, kw_only=True)
class _ScopeInputs:
    """Request-local facts; the sync and async readers apply the same precedence rules."""
    agent_instance_id: str | None = None
    scene_id: str | None = None
    task_id: str | None = None
    communication_stream_id: str | None = None
    request_id: str | None = None
    trace_id: str | None = None
    workspace_path: str | None = None

    def __post_init__(self) -> None:
        if _string_or_none(self.agent_instance_id) is None:
            raise ValueError("终端操作必须显式提供非空 agent_instance_id，禁止从 task、scene 或 stream 猜测归属。")

    def apply_task(self, task: Any) -> None:
        self.scene_id = self.scene_id or task.scene_id

    def apply_instance(self, instance: Any) -> str | None:
        self.workspace_path = self.workspace_path or instance.current_working_directory
        self.trace_id = self.trace_id or instance.trace_id
        self.task_id = self.task_id or instance.task_id
        return instance.task_id if self.scene_id is None else None

    def finish(self, metadata: dict[str, Any]) -> TerminalRuntimeScope:
        scene = self.scene_id or _string_or_none(metadata.get('scene_id'))
        cwd = self.workspace_path or _string_or_none(metadata.get('workspace_path')) or os.getcwd()
        if scene:
            owner_type, owner_id = 'scene', scene
        elif self.task_id:
            owner_type, owner_id = 'task', self.task_id
        elif self.communication_stream_id:
            owner_type, owner_id = 'communication_stream', self.communication_stream_id
        else:
            raise ValueError("终端工具需要可解析的 task_id、agent_instance_id 或 communication_stream_id。")
        return TerminalRuntimeScope(
            owner_type=owner_type, owner_id=owner_id, default_cwd=str(Path(cwd).expanduser()),
            communication_stream_id=self.communication_stream_id, tool_call_id=self.request_id,
            task_id=self.task_id, agent_instance_id=self.agent_instance_id, trace_id=self.trace_id,
        )


class TerminalRuntimeScopeResolver:
    def __init__(
        self,
        *,
        agent_runtime_gateway: AgentRuntimeGateway | None = None,
        communication_gateway: CommunicationGateway | None = None,
    ) -> None:
        self._agent_runtime_gateway = agent_runtime_gateway
        self._communication_gateway = communication_gateway

    def resolve(self, **fields: str | None) -> TerminalRuntimeScope:
        """Compatibility for synchronous callers, not for an asyncio request."""
        hints = _ScopeInputs(**fields)
        runtime, comm = self._agent_runtime_gateway, self._communication_gateway
        if runtime is not None:
            if hints.task_id:
                hints.apply_task(runtime.get_task(hints.task_id))
            fallback = hints.apply_instance(runtime.get_agent_instance(hints.agent_instance_id))
            if fallback is not None:
                with suppress(KeyError):
                    hints.apply_task(runtime.get_task(fallback))
        metadata = {}
        if comm is not None and hints.communication_stream_id:
            with suppress(KeyError):
                metadata = comm.get_stream(hints.communication_stream_id).metadata
        return hints.finish(metadata)

    async def aresolve(self, **fields: str | None) -> TerminalRuntimeScope:
        hints = _ScopeInputs(**fields)
        runtime, comm = self._agent_runtime_gateway, self._communication_gateway
        if runtime is not None:
            if hints.task_id:
                hints.apply_task(await self._read(runtime, 'get_task', hints.task_id))
            instance = await self._read(runtime, 'get_agent_instance', hints.agent_instance_id)
            fallback = hints.apply_instance(instance)
            if fallback is not None:
                with suppress(KeyError):
                    hints.apply_task(await self._read(runtime, 'get_task', fallback))
        metadata = {}
        if comm is not None and hints.communication_stream_id:
            with suppress(KeyError):
                stream = await self._read(comm, 'get_stream', hints.communication_stream_id)
                metadata = stream.metadata
        return hints.finish(metadata)

    @staticmethod
    async def _read(gateway: Any, method: str, key: str) -> Any:
        native = getattr(gateway, 'a' + method, None)
        if inspect.iscoroutinefunction(native):
            return await native(key)
        # Only legacy sync-only gateways take this branch. Do not wrap a native SQL read.
        return await monitored_to_thread(
            getattr(gateway, method), key, operation=f'terminal.scope.{method}',
            caller='terminal.scope', pool=BlockingPool.DB_CORE,
        )


class TerminalService:
    def __init__(
        self,
        *,
        repository: TerminalRepository,
        process_manager: TerminalProcessManager,
        scope_resolver: TerminalRuntimeScopeResolver,
        communication_gateway: CommunicationGateway | None = None,
        default_shell: str | None = None,
        max_output_chars_per_read: int = 100_000,
        max_live_terminals: int | None = None,
        max_live_terminals_per_agent: int | None = None,
        max_concurrent_commands: int | None = None,
        command_concurrency_wait_seconds: float = 3.0,
        idle_reap_seconds: float = 600.0,
        idle_reap_interval_seconds: float = 60.0,
        output_snapshot_max_lines: int = 500,
        output_coalesce_interval_ms: int = 50,
        output_coalesce_max_chars: int | None = None,
        output_coalesce_max_chunks: int = 32,
        output_coalesce_max_bytes: int | None = None,
        output_ring_max_chunks: int = 1000,
        output_ring_max_chars: int = 100_000,
        output_pending_high_water_bytes: int | None = None,
        output_pending_low_water_bytes: int | None = None,
        config_accessor: Callable[[], TerminalConfig] | None = None,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
        on_terminal_deleted: Callable[[str], None] | None = None,
    ) -> None:
        self._repo = repository
        self._process_manager = process_manager
        self._scope_resolver = scope_resolver
        self._communication_gateway = communication_gateway
        self._on_workspace_mutated = on_workspace_mutated
        self._on_terminal_deleted = on_terminal_deleted
        if config_accessor is None:
            coalesce_chars = output_coalesce_max_chars if output_coalesce_max_chars is not None else output_coalesce_max_bytes
            resolved_max_live = max(
                1,
                max_live_terminals if max_live_terminals is not None else default_max_live_terminals(),
            )
            default_per_agent = default_max_live_terminals_per_agent()
            resolved_per_agent = (
                max(1, min(max_live_terminals_per_agent, resolved_max_live))
                if max_live_terminals_per_agent is not None
                else max(1, min(default_per_agent, resolved_max_live))
            )
            resolved_max_concurrent = max(
                1,
                max_concurrent_commands if max_concurrent_commands is not None else default_max_concurrent_commands(),
            )
            config = TerminalConfig(
                default_shell=default_shell or None,
                max_output_chars_per_read=max_output_chars_per_read,
                max_live_terminals=resolved_max_live,
                max_live_terminals_per_agent=resolved_per_agent,
                max_concurrent_commands=resolved_max_concurrent,
                command_concurrency_wait_seconds=max(0.0, float(command_concurrency_wait_seconds)),
                idle_reap_seconds=max(1.0, float(idle_reap_seconds)),
                idle_reap_interval_seconds=max(0.1, float(idle_reap_interval_seconds)),
                output_snapshot_max_lines=max(1, int(output_snapshot_max_lines)),
                output_coalesce_interval_ms=max(0, output_coalesce_interval_ms),
                output_coalesce_max_chars=max(1, 16_384 if coalesce_chars is None else coalesce_chars),
                output_coalesce_max_chunks=max(1, output_coalesce_max_chunks),
                output_ring_max_chunks=max(1, output_ring_max_chunks),
                output_ring_max_chars=max(1000, output_ring_max_chars),
                output_pending_high_water_bytes=output_pending_high_water_bytes,
                output_pending_low_water_bytes=output_pending_low_water_bytes,
            )
            config_accessor = lambda: config
        self._config = config_accessor
        self._output_ring = TerminalOutputRing(limits_accessor=self._ring_limits)
        self._output_backpressure_active = False
        self._output_backpressure_waiters = 0
        self._output_backpressure_wait_count = 0
        self._output_backpressure_total_wait_ms = 0
        self._locks: dict[str, asyncio.Lock] = {}
        self._selection_locks: WeakValueDictionary[tuple[str, str, str | None], asyncio.Lock] = WeakValueDictionary()
        self._byte_offsets: dict[tuple[str, str], int] = {}
        self._next_chunk_indices: dict[tuple[str, str], int] = {}
        self._stream_bytes: dict[tuple[str, str, str], int] = {}
        self._runtime_tokens: dict[str, str] = {}
        # terminal_id -> agent_instance_id for currently mounted live runtimes
        self._live_slots: dict[str, str | None] = {}
        self._terminal_scopes: dict[str, TerminalRuntimeScope] = {}
        self._last_activity_monotonic: dict[str, float] = {}
        self._capacity_lock = asyncio.Lock()
        self._global_rejections = self._agent_rejections = self._peak_slots = 0
        self._command_concurrency_lock = asyncio.Lock()
        self._command_concurrency_cond = asyncio.Condition(self._command_concurrency_lock)
        self._active_command_slots: dict[str, str] = {}
        self._peak_concurrent_commands = 0
        self._concurrency_rejections = 0
        self._ring_commands: set[str] = set()
        self._terminal_ring_commands: dict[str, set[str]] = {}
        self._snapshot_saved_commands: set[str] = set()
        self._pending_outputs: dict[tuple[str, str, str], _PendingTerminalOutput] = {}
        self._command_finish_events: dict[str, asyncio.Event] = {}
        self._command_output_events: dict[str, asyncio.Event] = {}
        self._command_output_versions: dict[str, int] = {}
        # terminal_id -> active/awaiting wait-state command ids (at most one in normal flow)
        self._terminal_wait_commands: dict[str, set[str]] = {}
        # (terminal_id, command_id) -> in-flight flush futures used as completion barriers
        self._inflight_output_flushes: dict[tuple[str, str], set[asyncio.Future[None]]] = {}
        self._terminal_dimensions: dict[str, tuple[int, int]] = {}
        self._owner_default_dimensions: dict[tuple[str, str], tuple[int, int]] = {}
        self._idle_reaper_task: asyncio.Task[None] | None = None

    def resolve_scope(
        self,
        *,
        scene_id: str | None = None,
        task_id: str | None = None,
        agent_instance_id: str | None = None,
        communication_stream_id: str | None = None,
        request_id: str | None = None,
        trace_id: str | None = None,
        workspace_path: str | None = None,
    ) -> TerminalRuntimeScope:
        return self._scope_resolver.resolve(
            scene_id=scene_id,
            task_id=task_id,
            agent_instance_id=agent_instance_id,
            communication_stream_id=communication_stream_id,
            request_id=request_id,
            trace_id=trace_id,
            workspace_path=workspace_path,
        )

    async def aresolve_scope(self, **fields: str | None) -> TerminalRuntimeScope:
        return await self._scope_resolver.aresolve(**fields)

    async def create_terminal(
        self,
        scope: TerminalRuntimeScope,
        *,
        cwd: str | None = None,
        shell: str | None = None,
        terminal_id: str | None = None,
    ) -> TerminalInstance:
        started_at = time.perf_counter()
        logger.info(
            "Terminal create requested: owner_type=%s owner_id=%s requested_terminal_id=%s requested_cwd=%s requested_shell=%s task_id=%s agent_instance_id=%s trace_id=%s",
            scope.owner_type,
            scope.owner_id,
            terminal_id,
            cwd,
            shell,
            scope.task_id,
            scope.agent_instance_id,
            scope.trace_id,
        )
        if terminal_id:
            existing = await self._repo_get_terminal(terminal_id)
            if existing is not None and existing.status == TERMINAL_STATUS_DELETED:
                raise KeyError(f"终端已删除，不能复用: {terminal_id}")
        actual_cwd = self._resolve_cwd(cwd, scope.default_cwd)
        actual_shell = self._resolve_shell(shell)
        terminal = TerminalInstance(
            terminal_id=terminal_id or _new_id("term"),
            owner_type=scope.owner_type,
            owner_id=scope.owner_id,
            cwd=actual_cwd,
            shell=actual_shell,
            metadata={
                "task_id": scope.task_id,
                "agent_instance_id": scope.agent_instance_id,
                "communication_stream_id": scope.communication_stream_id,
                "trace_id": scope.trace_id,
            },
        )
        await self._ensure_terminal_runtime(scope, terminal, cwd=terminal.cwd or actual_cwd, shell=terminal.shell)
        terminal = (await self._repo_get_terminal(terminal.terminal_id)) or (await self._repo_save_terminal(terminal))
        self._touch_terminal_activity(terminal.terminal_id, scope=scope)
        await self._publish(
            scope,
            "terminal.created",
            {
                "terminal_id": terminal.terminal_id,
                "cwd": terminal.cwd,
                "shell": terminal.shell,
                "status": terminal.status,
                "created_at": terminal.created_at.isoformat() if terminal.created_at else None,
            },
            correlation_id=scope.tool_call_id,
        )
        logger.info(
            "Terminal create completed: terminal_id=%s cwd=%s shell=%s status=%s task_id=%s agent_instance_id=%s duration_ms=%s",
            terminal.terminal_id,
            terminal.cwd,
            terminal.shell,
            terminal.status,
            scope.task_id,
            scope.agent_instance_id,
            int((time.perf_counter() - started_at) * 1000),
        )
        return terminal

    def list_terminals(self, scope: TerminalRuntimeScope) -> list[TerminalInstance]:
        return [
            terminal
            for terminal in self._repo.list_terminals_by_owner(scope.owner_type, scope.owner_id)
            if _string_or_none((terminal.metadata or {}).get("agent_instance_id")) == scope.agent_instance_id
        ]

    async def alist_terminals(self, scope: TerminalRuntimeScope) -> list[TerminalInstance]:
        terminals = await self._repo_list_terminals_by_owner(scope.owner_type, scope.owner_id)
        return [
            terminal
            for terminal in terminals
            if _string_or_none((terminal.metadata or {}).get("agent_instance_id")) == scope.agent_instance_id
        ]

    def get_latest_command(self, terminal_id: str) -> TerminalCommand | None:
        commands = self._repo.list_commands_by_terminal(terminal_id, limit=1)
        return commands[0] if commands else None

    async def aget_latest_command(self, terminal_id: str) -> TerminalCommand | None:
        commands = await self._repo_list_commands_by_terminal(terminal_id, limit=1)
        return commands[0] if commands else None

    async def execute_command(
        self,
        scope: TerminalRuntimeScope,
        *,
        command_line: str,
        terminal_id: str | None = None,
        cwd: str | None = None,
        shell: str | None = None,
        timeout_ms: int | None = None,
    ) -> ExecuteCommandAccepted:
        started_at = time.perf_counter()
        logger.info(
            "Terminal execute requested: owner_type=%s owner_id=%s requested_terminal_id=%s requested_cwd=%s requested_shell=%s timeout_ms=%s command_chars=%s task_id=%s agent_instance_id=%s trace_id=%s",
            scope.owner_type,
            scope.owner_id,
            terminal_id,
            cwd,
            shell,
            timeout_ms,
            len(command_line),
            scope.task_id,
            scope.agent_instance_id,
            scope.trace_id,
        )
        slot_token = _new_id("cmdslot")
        await self._acquire_command_concurrency_slot(slot_token)
        slot_key = slot_token
        terminal: TerminalInstance | None = None
        command: TerminalCommand | None = None
        dispatch_started = False
        try:
            # Implicit selection only considers this instance's terminals. Sibling agents
            # share a storage/routing bucket but can never claim the same candidate.
            lock_key = (scope.owner_type, scope.owner_id, scope.agent_instance_id)
            lock = self._selection_locks.get(lock_key)
            if lock is None:
                self._selection_locks[lock_key] = lock = asyncio.Lock()
            async with _selection_guard(lock):
                terminal = await self._select_terminal(scope, terminal_id=terminal_id, cwd=cwd, shell=shell)
                if not terminal.is_available:
                    raise ValueError(
                        f"终端当前不可执行新命令: terminal_id={terminal.terminal_id} status={terminal.status} "
                        f"current_command_id={terminal.current_command_id}"
                    )
                actual_cwd = self._resolve_cwd(terminal.cwd, scope.default_cwd)
                actual_shell = self._resolve_shell(terminal.shell)
                await self._ensure_terminal_runtime(scope, terminal, cwd=actual_cwd, shell=actual_shell)
                terminal = (await self._repo_get_terminal(terminal.terminal_id)) or terminal
                if not terminal.is_available:
                    raise ValueError(
                        f"终端在挂载 runtime 后仍不可执行新命令: terminal_id={terminal.terminal_id} status={terminal.status}"
                    )
                command = TerminalCommand(
                    command_id=_new_id("cmd"),
                    terminal_id=terminal.terminal_id,
                    command_line=command_line,
                    requested_cwd=cwd,
                    actual_cwd=actual_cwd,
                    shell=actual_shell,
                    tool_call_id=scope.tool_call_id,
                    agent_instance_id=scope.agent_instance_id,
                    trace_id=scope.trace_id,
                ).mark_running()
                terminal = terminal.mark_busy(command.command_id, cwd=actual_cwd)
                await self._repo_save_terminal(terminal)
                await self._repo_save_command(command)
                await self._transfer_command_concurrency_slot(slot_token, command.command_id, terminal.terminal_id)
                slot_key = command.command_id
                self._register_command_wait_state(terminal.terminal_id, command.command_id)
                self._register_ring_command(terminal.terminal_id, command.command_id)
                self._byte_offsets[(terminal.terminal_id, command.command_id)] = 0
                self._next_chunk_indices[(terminal.terminal_id, command.command_id)] = 0
                self._stream_bytes[(terminal.terminal_id, command.command_id, "stdout")] = 0
                self._stream_bytes[(terminal.terminal_id, command.command_id, "stderr")] = 0
                self._touch_terminal_activity(terminal.terminal_id, scope=scope)
        except BaseException:
            await self._release_command_concurrency_slot(slot_key)
            raise

        try:
            await self._publish(
                scope,
                "terminal.session.started",
                {
                    "terminal_session_id": command.command_id,
                    "terminal_id": terminal.terminal_id,
                    "command_id": command.command_id,
                    "tool_call_id": scope.tool_call_id or command.command_id,
                    "command_line": command.command_line,
                    "actual_cwd": command.actual_cwd,
                    "cwd": command.actual_cwd,
                    "shell": command.shell,
                    "started_at": command.started_at.isoformat() if command.started_at else None,
                },
                correlation_id=scope.tool_call_id,
            )
            dispatch_started = True
            await self._process_manager.start_command(
                TerminalProcessStartRequest(
                    terminal_id=terminal.terminal_id,
                    command_id=command.command_id,
                    command_line=command.command_line,
                    cwd=command.actual_cwd,
                    shell=command.shell,
                    timeout_ms=timeout_ms,
                ),
                on_output=lambda stream, text: self._handle_output(scope, terminal.terminal_id, command.command_id, stream, text),
                on_exit=lambda exit_code, error_message: self._handle_exit(scope, terminal.terminal_id, command.command_id, exit_code, error_message),
            )
            # Keep terminal busy until shell integration reports command finished.
            logger.info(
                "Terminal execute accepted: terminal_id=%s command_id=%s actual_cwd=%s shell=%s timeout_ms=%s task_id=%s agent_instance_id=%s duration_ms=%s",
                terminal.terminal_id,
                command.command_id,
                command.actual_cwd,
                command.shell,
                timeout_ms,
                scope.task_id,
                scope.agent_instance_id,
                int((time.perf_counter() - started_at) * 1000),
            )
        except asyncio.CancelledError:
            await self._finalize_failed_execute(
                scope,
                terminal,
                command,
                error_message="command start cancelled" if dispatch_started else "command cancelled before dispatch",
                finalizer="cancel",
                definite_no_write=not dispatch_started,
                started_at=started_at,
            )
            raise
        except Exception as exc:
            await self._finalize_failed_execute(
                scope,
                terminal,
                command,
                error_message=str(exc),
                finalizer="fail",
                definite_no_write=not dispatch_started or _is_definite_unwritten_command_error(exc),
                started_at=started_at,
                error_type=exc.__class__.__name__,
            )
            raise
        return ExecuteCommandAccepted(accepted=True, terminal=terminal, command=command)

    async def read_output(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str,
        command_id: str | None = None,
        mode: ReadMode = "tail",
        tail_lines: int = 80,
        offset: int = 0,
        limit_lines: int = 200,
        limit_chars: int = 12000,
        after_chunk_index: int | None = None,
        wait_timeout_ms: int = 0,
        query: str | None = None,
        case_sensitive: bool = False,
    ) -> TerminalOutputReadResult:
        started_at = time.perf_counter()
        effective_wait_timeout_ms = min(max(wait_timeout_ms, 0), MAX_TERMINAL_READ_WAIT_TIMEOUT_MS)
        logger.info(
            "读取终端输出开始: terminal_id=%s, command_id=%s, mode=%s, wait_timeout_ms=%s, effective_wait_timeout_ms=%s, limit_lines=%s, limit_chars=%s",
            terminal_id,
            command_id,
            mode,
            wait_timeout_ms,
            effective_wait_timeout_ms,
            limit_lines,
            limit_chars,
        )
        terminal = await self._arequire_terminal(scope, terminal_id)
        read_command = await self._aget_read_command(terminal_id, command_id)
        effective_limit_chars = min(max(limit_chars, 1000), self._config().max_output_chars_per_read)
        if mode == "search" and not query:
            raise ValueError("search 模式必须提供 query。")
        read_wait_rounds = 0
        if (
            effective_wait_timeout_ms > 0
            and command_id is not None
            and read_command is not None
            and read_command.status not in TERMINAL_COMMAND_FINISHED_STATUSES
        ):
            read_wait_rounds = await self._wait_for_read(
                terminal_id=terminal_id,
                command_id=command_id,
                mode=mode,
                after_chunk_index=after_chunk_index,
                wait_timeout_ms=effective_wait_timeout_ms,
            )
            terminal = await self._arequire_terminal(scope, terminal_id)
            read_command = await self._aget_read_command(terminal_id, command_id)
        elif effective_wait_timeout_ms > 0 and command_id is None:
            # No command association: never blind-sleep; return immediate snapshot.
            pass
        result: TerminalOutputReadResult
        use_ring = self._should_read_from_ring(terminal_id, command_id)
        if mode == "search":
            if use_ring:
                chunks = self._output_ring.search_chunks(
                    terminal_id,
                    query or "",
                    command_id=command_id,
                    case_sensitive=case_sensitive,
                    limit=limit_lines,
                )
            else:
                chunks = await self._read_output_repo_search(
                    terminal_id=terminal_id,
                    command_id=command_id,
                    query=query,
                    case_sensitive=case_sensitive,
                    limit=limit_lines,
                    mode=mode,
                )
        elif mode == "since":
            if use_ring:
                chunks = self._output_ring.list_chunks(
                    terminal_id,
                    command_id=command_id,
                    after_chunk_index=after_chunk_index,
                    limit=limit_lines,
                )
            else:
                chunks = await self._read_output_repo_list(
                    terminal_id=terminal_id,
                    command_id=command_id,
                    after_chunk_index=after_chunk_index,
                    limit=limit_lines,
                    mode=mode,
                    operation="terminal.read_output.repo_list",
                )
        elif mode == "page":
            if use_ring:
                chunks = self._output_ring.list_chunks(
                    terminal_id,
                    command_id=command_id,
                    offset=offset,
                    limit=limit_lines,
                )
            else:
                chunks = await self._read_output_repo_list(
                    terminal_id=terminal_id,
                    command_id=command_id,
                    offset=offset,
                    limit=limit_lines,
                    mode=mode,
                    operation="terminal.read_output.repo_list",
                )
        else:
            if use_ring:
                chunks = self._output_ring.list_chunks(
                    terminal_id,
                    command_id=command_id,
                    limit=5000,
                )
            else:
                chunks = await self._read_output_repo_list(
                    terminal_id=terminal_id,
                    command_id=command_id,
                    limit=5000,
                    mode=mode,
                    tail_lines=tail_lines,
                    operation=(
                        "terminal.read_output.repo_tail_command_chunks" if command_id is not None
                        else "terminal.read_output.repo_tail_terminal_chunks"
                    ),
                )
            render_rows, render_cols = self._resolve_terminal_dimensions(terminal_id, scope)
            rendered = await monitored_to_thread(
                render_terminal_chunks,
                [chunk.chunk for chunk in chunks],
                columns=render_cols,
                rows=render_rows,
                operation="terminal.read_output.render_tail",
                caller="TerminalService.read_output",
                pool=BlockingPool.TERMINAL_RENDER,
                log=logger,
                diagnostic_context={
                    "terminal_id": terminal_id,
                    "command_id": command_id,
                    "mode": mode,
                    "chunk_count": len(chunks),
                    "tail_lines": tail_lines,
                },
            )
            lines = rendered.text.splitlines(keepends=True)
            tail_text = "".join(lines[-max(1, tail_lines):])
            result = _build_read_result(
                terminal_id=terminal_id,
                command_id=command_id,
                command=read_command,
                status=terminal.status,
                chunks=chunks,
                text=tail_text,
                limit_chars=effective_limit_chars,
                has_more=rendered.line_count > tail_lines,
                active_line_tail="".join(chunk.chunk for chunk in chunks[-3:]),
                read_wait_rounds=read_wait_rounds,
            )
            logger.info(
                "读取终端输出完成: terminal_id=%s, command_id=%s, mode=%s, chunks_returned=%s, text_chars=%s, truncated=%s, has_more=%s, status=%s, 耗时=%sms",
                terminal_id,
                command_id,
                mode,
                result.chunks_returned,
                len(result.text),
                result.truncated,
                result.has_more,
                result.status,
                int((time.perf_counter() - started_at) * 1000),
            )
            return result
        render_rows, render_cols = self._resolve_terminal_dimensions(terminal_id, scope)
        rendered = await monitored_to_thread(
            render_terminal_chunks,
            [chunk.chunk for chunk in chunks],
            columns=render_cols,
            rows=render_rows,
            operation="terminal.read_output.render",
            caller="TerminalService.read_output",
            pool=BlockingPool.TERMINAL_RENDER,
            log=logger,
            diagnostic_context={
                "terminal_id": terminal_id,
                "command_id": command_id,
                "mode": mode,
                "chunk_count": len(chunks),
                "limit_lines": limit_lines,
            },
        )
        result = _build_read_result(
            terminal_id=terminal_id,
            command_id=command_id,
            command=read_command,
            status=terminal.status,
            chunks=chunks,
            text=rendered.text,
            limit_chars=effective_limit_chars,
            has_more=len(chunks) >= limit_lines,
        )
        logger.info(
            "读取终端输出完成: terminal_id=%s, command_id=%s, mode=%s, chunks_returned=%s, text_chars=%s, truncated=%s, has_more=%s, status=%s, 耗时=%sms",
            terminal_id,
            command_id,
            mode,
            result.chunks_returned,
            len(result.text),
            result.truncated,
            result.has_more,
            result.status,
            int((time.perf_counter() - started_at) * 1000),
        )
        return result

    async def _read_output_repo_list(
        self,
        *,
        terminal_id: str,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
        mode: ReadMode,
        operation: str,
        tail_lines: int | None = None,
    ) -> list[TerminalOutputChunk]:
        alist = getattr(self._repo, "alist_output_chunks", None)
        if inspect.iscoroutinefunction(alist):
            return await alist(
                terminal_id,
                command_id=command_id,
                after_chunk_index=after_chunk_index,
                offset=offset,
                limit=limit,
            )
        return await monitored_to_thread(
            self._repo.list_output_chunks,
            terminal_id,
            command_id=command_id,
            after_chunk_index=after_chunk_index,
            offset=offset,
            limit=limit,
            operation=operation,
            caller="TerminalService.read_output",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={
                "terminal_id": terminal_id,
                "command_id": command_id,
                "mode": mode,
                "limit_lines": limit,
                "tail_lines": tail_lines,
                "after_chunk_index": after_chunk_index,
                "offset": offset,
            },
        )

    async def _read_output_repo_search(
        self,
        *,
        terminal_id: str,
        command_id: str | None,
        query: str,
        case_sensitive: bool,
        limit: int,
        mode: ReadMode,
    ) -> list[TerminalOutputChunk]:
        asearch = getattr(self._repo, "asearch_output_chunks", None)
        if inspect.iscoroutinefunction(asearch):
            return await asearch(
                terminal_id,
                query,
                command_id=command_id,
                case_sensitive=case_sensitive,
                limit=limit,
            )
        return await monitored_to_thread(
            self._repo.search_output_chunks,
            terminal_id,
            query,
            command_id=command_id,
            case_sensitive=case_sensitive,
            limit=limit,
            operation="terminal.read_output.repo_search",
            caller="TerminalService.read_output",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={
                "terminal_id": terminal_id,
                "command_id": command_id,
                "mode": mode,
                "limit_lines": limit,
                "case_sensitive": case_sensitive,
                "has_query": True,
                "query_length": len(query),
            },
        )

    async def write_input(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str,
        text: str | None = None,
        append_newline: bool = False,
        control: str | None = None,
    ) -> int:
        terminal = await self._arequire_usable_terminal(scope, terminal_id)
        self._touch_terminal_activity(terminal_id, scope=scope)
        if control == "ctrl_c" and terminal_id not in self._live_slots:
            return 0
        try:
            if control == "ctrl_c":
                await self._process_manager.interrupt_terminal(terminal_id)
                bytes_written = 0
            else:
                payload = _control_text(control) if control else (text or "")
                if append_newline:
                    payload += "\n"
                if not payload:
                    raise ValueError("写入终端的输入不能为空。")
                bytes_written = await self._process_manager.write_input(terminal_id, payload)
        except KeyError as exc:
            if control == "ctrl_c":
                return 0
            raise ValueError(f"终端运行进程不可写，可能命令已结束或运行时已重启: {terminal_id}") from exc
        await self._publish(
            scope,
            "terminal.input.sent",
            {
                "terminal_id": terminal_id,
                "bytes_written": bytes_written,
                "control": control,
            },
            correlation_id=scope.tool_call_id,
        )
        return bytes_written

    async def resize_terminal(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str,
        rows: int,
        cols: int,
    ) -> TerminalResizeResult:
        if isinstance(rows, bool) or not isinstance(rows, int) or rows < _MIN_TERMINAL_ROWS or rows > _MAX_TERMINAL_ROWS:
            raise ValueError(f"终端行数 rows 必须在 [{_MIN_TERMINAL_ROWS}, {_MAX_TERMINAL_ROWS}] 之间。")
        if isinstance(cols, bool) or not isinstance(cols, int) or cols < _MIN_TERMINAL_COLS or cols > _MAX_TERMINAL_COLS:
            raise ValueError(f"终端列数 cols 必须在 [{_MIN_TERMINAL_COLS}, {_MAX_TERMINAL_COLS}] 之间。")
        await self._arequire_usable_terminal(scope, terminal_id)
        self._terminal_dimensions[terminal_id] = (rows, cols)
        self._owner_default_dimensions[(scope.owner_type, scope.owner_id)] = (rows, cols)
        applied = await self._apply_process_resize(terminal_id, rows=rows, cols=cols)
        for sibling_id, sibling_scope in list(self._terminal_scopes.items()):
            if (
                sibling_id != terminal_id
                and sibling_id in self._live_slots
                and sibling_scope.owner_type == scope.owner_type
                and sibling_scope.owner_id == scope.owner_id
                and sibling_scope.agent_instance_id == scope.agent_instance_id
            ):
                self._terminal_dimensions[sibling_id] = (rows, cols)
                try:
                    await self._apply_process_resize(sibling_id, rows=rows, cols=cols)
                except Exception:
                    logger.debug("Sibling terminal resize skipped: terminal_id=%s", sibling_id, exc_info=True)
        return TerminalResizeResult(
            terminal_id=terminal_id,
            rows=rows,
            cols=cols,
            applied=applied,
        )

    async def close_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = await self._arequire_usable_terminal(scope, terminal_id)
        active_command_ids = list(self._terminal_wait_commands.get(terminal_id, ()))
        if terminal.current_command_id and terminal.current_command_id not in active_command_ids:
            active_command_ids.append(terminal.current_command_id)
        await self._flush_terminal_outputs(terminal_id)
        for cmd_id in active_command_ids:
            await self._persist_command_output_snapshot(terminal_id, cmd_id)
        # Keep runtime_token until terminate so watcher on_exit is not treated as stale.
        runtime_token_before_close = self._runtime_tokens.get(terminal_id)
        watcher_handled_detach = False
        try:
            await self._process_manager.terminate_terminal(terminal_id)
        finally:
            watcher_handled_detach = (
                runtime_token_before_close is not None
                and self._runtime_tokens.get(terminal_id) != runtime_token_before_close
            )
            self._runtime_tokens.pop(terminal_id, None)
            await self._release_live_slot(terminal_id)
            await self._release_terminal_command_concurrency_slots(terminal_id)
            self._wake_and_cleanup_terminal_wait_states(terminal_id)
            self._discard_terminal_runtime_state(terminal_id, clear_ring=False)
        detached = terminal.mark_idle()
        await self._repo_save_terminal(detached)
        if not watcher_handled_detach:
            await self._publish(
                scope,
                "terminal.runtime.detached",
                {
                    "terminal_id": terminal_id,
                    "status": detached.status,
                },
                correlation_id=scope.tool_call_id,
            )
        return detached

    async def delete_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = await self._arequire_terminal(scope, terminal_id)
        await self._flush_terminal_outputs(terminal_id)
        await self._process_manager.terminate_terminal(terminal_id)
        self._runtime_tokens.pop(terminal_id, None)
        await self._release_live_slot(terminal_id)
        await self._release_terminal_command_concurrency_slots(terminal_id)
        self._discard_terminal_runtime_state(terminal_id, clear_ring=True)
        deleted = terminal.delete()
        await self._repo_save_terminal(deleted)
        await self._repo_delete_terminal_data(terminal_id)
        self._notify_terminal_deleted(terminal_id)
        await self._publish(
            scope,
            "terminal.deleted",
            {
                "terminal_id": terminal_id,
                "status": deleted.status,
            },
            correlation_id=scope.tool_call_id,
        )
        return deleted

    async def delete_task_terminals(self, task_id: str) -> list[TerminalInstance]:
        terminals = await self._repo_list_terminals_by_task_id(task_id)
        deleted_terminals: list[TerminalInstance] = []
        for terminal in terminals:
            try:
                await self._flush_terminal_outputs(terminal.terminal_id)
                await self._process_manager.terminate_terminal(terminal.terminal_id)
            except Exception:
                logger.exception("关闭任务终端运行时失败: task_id=%s terminal_id=%s", task_id, terminal.terminal_id)
            self._runtime_tokens.pop(terminal.terminal_id, None)
            await self._release_live_slot(terminal.terminal_id)
            await self._release_terminal_command_concurrency_slots(terminal.terminal_id)
            self._discard_terminal_runtime_state(terminal.terminal_id, clear_ring=True)
            deleted = terminal.delete()
            await self._repo_save_terminal(deleted)
            await self._repo_delete_terminal_data(terminal.terminal_id)
            self._notify_terminal_deleted(terminal.terminal_id)
            deleted_terminals.append(deleted)
            scope = self._scope_for_existing_terminal(deleted)
            await self._publish(
                scope,
                "terminal.deleted",
                {
                    "terminal_id": deleted.terminal_id,
                    "status": deleted.status,
                },
                correlation_id=scope.tool_call_id,
            )
        return deleted_terminals

    def _notify_terminal_deleted(self, terminal_id: str) -> None:
        callback = self._on_terminal_deleted
        if callback is None:
            return
        try:
            callback(terminal_id)
        except Exception:
            logger.exception("终端删除回调处理失败: terminal_id=%s", terminal_id)

    async def shutdown(self) -> None:
        if self._idle_reaper_task is not None and not self._idle_reaper_task.done():
            self._idle_reaper_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._idle_reaper_task
        self._idle_reaper_task = None
        async with self._command_concurrency_cond:
            self._active_command_slots.clear()
            self._command_concurrency_cond.notify_all()
        try:
            await self._process_manager.shutdown()
        finally:
            self._output_ring.clear()
            self._ring_commands.clear()
            self._terminal_ring_commands.clear()
            self._snapshot_saved_commands.clear()
            self._next_chunk_indices.clear()
            self._terminal_scopes.clear()
            self._last_activity_monotonic.clear()
            self._terminal_dimensions.clear()
            self._owner_default_dimensions.clear()
            aclose = getattr(self._repo, "aclose", None)
            if inspect.iscoroutinefunction(aclose):
                await aclose()
            else:
                close_fn = getattr(self._repo, "close", None)
                if callable(close_fn):
                    await monitored_to_thread(close_fn, operation='terminal.repo.close',
                                              caller='TerminalService.shutdown', pool=BlockingPool.DB_TRACE_LOG)

    async def _select_terminal(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str | None,
        cwd: str | None,
        shell: str | None,
    ) -> TerminalInstance:
        if terminal_id:
            terminal = await self._arequire_usable_terminal(scope, terminal_id)
            terminal = await self._arecover_terminal_slot_if_needed(terminal)
            if cwd is not None:
                requested_cwd = self._resolve_cwd(cwd, scope.default_cwd)
                current_cwd = self._resolve_cwd(terminal.cwd, scope.default_cwd)
                if requested_cwd != current_cwd:
                    raise ValueError(f"终端 {terminal.terminal_id} 的 cwd 固定为 {current_cwd}，不能在执行命令时改为 {requested_cwd}。")
            if shell is not None:
                requested_shell = self._resolve_shell(shell)
                current_shell = self._resolve_shell(terminal.shell)
                if requested_shell != current_shell:
                    raise ValueError(f"终端 {terminal.terminal_id} 的 shell 固定为 {current_shell}，不能在执行命令时改为 {requested_shell}。")
            return terminal
        requested_cwd = self._resolve_cwd(cwd, scope.default_cwd) if cwd is not None else None
        requested_shell = self._resolve_shell(shell) if shell is not None else None
        for terminal in await self._repo_list_terminals_by_owner(scope.owner_type, scope.owner_id):
            if _string_or_none((terminal.metadata or {}).get("agent_instance_id")) != scope.agent_instance_id:
                continue
            if terminal.status not in {TERMINAL_STATUS_IDLE, TERMINAL_STATUS_ERROR}:
                continue
            if requested_cwd is not None and self._resolve_cwd(terminal.cwd, scope.default_cwd) != requested_cwd:
                continue
            if requested_shell is not None and self._resolve_shell(terminal.shell) != requested_shell:
                continue
            return await self._arecover_terminal_slot_if_needed(terminal)
        return await self.create_terminal(scope, cwd=cwd, shell=shell)

    async def _arequire_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = await self._repo_get_terminal(terminal_id)
        terminal_agent_instance_id = (
            _string_or_none((terminal.metadata or {}).get("agent_instance_id"))
            if terminal is not None
            else None
        )
        if (
            terminal is None
            or terminal.owner_type != scope.owner_type
            or terminal.owner_id != scope.owner_id
            or terminal_agent_instance_id != scope.agent_instance_id
        ):
            raise KeyError(f"终端不存在: {terminal_id}")
        return terminal

    async def _arequire_usable_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = await self._arequire_terminal(scope, terminal_id)
        if terminal.status == TERMINAL_STATUS_DELETED:
            raise KeyError(f"终端已删除: {terminal_id}")
        return terminal

    async def _arecover_terminal_slot_if_needed(self, terminal: TerminalInstance) -> TerminalInstance:
        if terminal.status != TERMINAL_STATUS_ERROR:
            return terminal
        recovered = terminal.mark_idle()
        await self._repo_save_terminal(recovered)
        return recovered

    def _require_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = self._repo.get_terminal(terminal_id)
        terminal_agent_instance_id = (
            _string_or_none((terminal.metadata or {}).get("agent_instance_id"))
            if terminal is not None
            else None
        )
        if (
            terminal is None
            or terminal.owner_type != scope.owner_type
            or terminal.owner_id != scope.owner_id
            or terminal_agent_instance_id != scope.agent_instance_id
        ):
            raise KeyError(f"终端不存在: {terminal_id}")
        return terminal

    def _require_usable_terminal(self, scope: TerminalRuntimeScope, terminal_id: str) -> TerminalInstance:
        terminal = self._require_terminal(scope, terminal_id)
        if terminal.status == TERMINAL_STATUS_DELETED:
            raise KeyError(f"终端已删除: {terminal_id}")
        return terminal

    def _scope_for_existing_terminal(self, terminal: TerminalInstance) -> TerminalRuntimeScope:
        metadata = terminal.metadata or {}
        return TerminalRuntimeScope(
            owner_type=terminal.owner_type,
            owner_id=terminal.owner_id,
            default_cwd=terminal.cwd or os.getcwd(),
            communication_stream_id=_string_or_none(metadata.get("communication_stream_id")),
            task_id=_string_or_none(metadata.get("task_id")),
            agent_instance_id=_string_or_none(metadata.get("agent_instance_id")),
            trace_id=_string_or_none(metadata.get("trace_id")),
        )

    def _recover_terminal_slot_if_needed(self, terminal: TerminalInstance) -> TerminalInstance:
        if terminal.status != TERMINAL_STATUS_ERROR:
            return terminal
        recovered = terminal.mark_idle()
        self._repo.save_terminal(recovered)
        return recovered

    def _resolve_terminal_dimensions(
        self,
        terminal_id: str,
        scope: TerminalRuntimeScope | None = None,
    ) -> tuple[int, int]:
        if terminal_id in self._terminal_dimensions:
            return self._terminal_dimensions[terminal_id]
        if scope is not None:
            owner_dims = self._owner_default_dimensions.get((scope.owner_type, scope.owner_id))
            if owner_dims is not None:
                return owner_dims
        return (_DEFAULT_TERMINAL_ROWS, _DEFAULT_TERMINAL_COLS)

    async def _apply_process_resize(self, terminal_id: str, *, rows: int, cols: int) -> bool:
        resize_fn = getattr(self._process_manager, "resize_terminal", None)
        if inspect.iscoroutinefunction(resize_fn):
            return bool(await resize_fn(terminal_id, rows=rows, cols=cols))
        return False

    async def _ensure_terminal_runtime(
        self,
        scope: TerminalRuntimeScope,
        terminal: TerminalInstance,
        *,
        cwd: str,
        shell: str,
    ) -> None:
        runtime_token = _new_id("runtime")
        initial_rows, initial_cols = self._resolve_terminal_dimensions(terminal.terminal_id, scope)
        self._terminal_dimensions.setdefault(terminal.terminal_id, (initial_rows, initial_cols))
        # Phase 1: reserve capacity quickly without waiting on shell bootstrap.
        async with self._capacity_lock:
            already_live = terminal.terminal_id in self._live_slots
            if not already_live:
                self._assert_can_admit_live(scope.agent_instance_id)
                self._live_slots[terminal.terminal_id] = scope.agent_instance_id
                self._peak_slots = max(self._peak_slots, len(self._live_slots))
        # Phase 2: spawn/wait READY outside capacity lock.
        try:
            started = await self._process_manager.start_terminal(
                TerminalSessionStartRequest(
                    terminal_id=terminal.terminal_id,
                    cwd=cwd,
                    shell=shell,
                    runtime_token=runtime_token,
                    cols=initial_cols,
                    rows=initial_rows,
                ),
                on_exit=lambda exit_code, error_message: self._handle_terminal_exit(
                    scope,
                    terminal.terminal_id,
                    runtime_token,
                    exit_code,
                    error_message,
                ),
                on_shell_ready=lambda terminal_id: self._handle_shell_ready(scope, terminal_id),
                on_command_finished=lambda command_id, exit_code, error_message, final_status: self._handle_exit(
                    scope, terminal.terminal_id, command_id, exit_code, error_message, final_status
                ),
            )
        except (Exception, asyncio.CancelledError):
            if not already_live:
                await self._release_live_slot(terminal.terminal_id)
            raise
        async with self._capacity_lock:
            if already_live and started:
                self._live_slots[terminal.terminal_id] = scope.agent_instance_id
            if started:
                self._runtime_tokens[terminal.terminal_id] = runtime_token
        latest_dims = self._terminal_dimensions.get(terminal.terminal_id)
        if latest_dims is not None and latest_dims != (initial_rows, initial_cols):
            await self._apply_process_resize(terminal.terminal_id, rows=latest_dims[0], cols=latest_dims[1])
        self._touch_terminal_activity(terminal.terminal_id, scope=scope)

    async def _handle_output(
        self,
        scope: TerminalRuntimeScope,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
    ) -> None:
        if not text:
            return
        self._touch_terminal_activity(terminal_id, scope=scope)
        config = self._config()
        # An interval change must not let a new immediate chunk overtake an older batch.
        if config.output_coalesce_interval_ms <= 0:
            if (terminal_id, command_id) in self._inflight_output_flushes or any(
                (terminal_id, command_id, kind) in self._pending_outputs for kind in TERMINAL_OUTPUT_STREAMS
            ):
                await self._flush_command_outputs(terminal_id, command_id)
            await self._persist_and_publish_output(
                scope,
                terminal_id=terminal_id,
                command_id=command_id,
                stream=stream,
                text=text,
                coalesced=False,
                source_chunk_count=1,
            )
            return

        pending_key = (terminal_id, command_id, stream)
        should_flush_now = False
        async with self._lock_for(f"output:{terminal_id}:{command_id}"):
            pending = self._pending_outputs.get(pending_key)
            encoded_len = len(text.encode("utf-8", errors="replace"))
            if pending is None:
                key = (terminal_id, command_id)
                pending = _PendingTerminalOutput(
                    scope=scope,
                    terminal_id=terminal_id,
                    command_id=command_id,
                    stream=stream,
                    parts=[],
                    byte_offset=self._byte_offsets.get(key, 0),
                )
                self._pending_outputs[pending_key] = pending
            pending.parts.append(text)
            pending.chunk_count += 1
            pending.pending_bytes += encoded_len
            pending_chars = sum(len(part) for part in pending.parts)
            should_flush_now = (
                pending_chars >= config.output_coalesce_max_chars
                or pending.chunk_count >= config.output_coalesce_max_chunks
            )
            if should_flush_now:
                if pending.flush_task is not None and not pending.flush_task.done():
                    pending.flush_task.cancel()
                pending.flush_task = None
            elif pending.flush_task is None or pending.flush_task.done():
                pending.flush_task = asyncio.create_task(
                    self._delayed_flush_pending_output(pending_key, config.output_coalesce_interval_ms),
                    name=f"terminal-output-coalesce-{terminal_id}-{command_id}",
                )
        if should_flush_now:
            await self._flush_pending_output(pending_key)

    async def _handle_exit(
        self,
        scope: TerminalRuntimeScope,
        terminal_id: str,
        command_id: str,
        exit_code: int | None,
        error_message: str | None,
        final_status: str | None = None,
    ) -> None:
        # Command finished (DONE). Terminal stays busy until shell READY(B).
        terminal: TerminalInstance | None = None
        try:
            await self._flush_command_outputs(terminal_id, command_id)
            await self._persist_command_output_snapshot(terminal_id, command_id)
            command = await self._repo_get_command(command_id)
            terminal = await self._repo_get_terminal(terminal_id)
            if command is None or terminal is None:
                return
            if command.status in TERMINAL_COMMAND_FINISHED_STATUSES:
                return
            stdout_bytes = self._stream_bytes.get((terminal_id, command_id, "stdout"), 0)
            stdout_bytes += self._stream_bytes.get((terminal_id, command_id, "pty"), 0)
            stderr_bytes = self._stream_bytes.get((terminal_id, command_id, "stderr"), 0)
            status = final_status
            if status is None:
                if error_message and "interrupted by ctrl_c" in error_message:
                    status = "cancelled"
                elif error_message:
                    status = "failed"
                elif exit_code == 0:
                    status = "completed"
                else:
                    status = "failed"
            if status == "cancelled":
                completed = command.cancel(
                    error_message or "command interrupted by ctrl_c",
                    exit_code=exit_code,
                    stdout_bytes=stdout_bytes,
                    stderr_bytes=stderr_bytes,
                )
            elif status == "timeout":
                completed = command.timeout(
                    error_message or "command timed out",
                    exit_code=exit_code,
                    stdout_bytes=stdout_bytes,
                    stderr_bytes=stderr_bytes,
                )
            elif status == "failed" or (status != "completed" and error_message):
                if exit_code is not None and not error_message:
                    # DONE;N with N!=0: keep real exit code via complete() failed branch.
                    completed = command.complete(
                        exit_code=exit_code,
                        stdout_bytes=stdout_bytes,
                        stderr_bytes=stderr_bytes,
                    )
                else:
                    completed = command.fail(
                        error_message or f"command failed with exit_code={exit_code}",
                        exit_code=exit_code,
                        stdout_bytes=stdout_bytes,
                        stderr_bytes=stderr_bytes,
                    )
            else:
                completed = command.complete(
                    exit_code=0 if status == "completed" else (exit_code if exit_code is not None else 1),
                    stdout_bytes=stdout_bytes,
                    stderr_bytes=stderr_bytes,
                )
            await self._repo_save_command(completed)
            # NOTE: do not mark terminal idle here; READY(B) does that.
            await self._publish(
                scope,
                "terminal.session.completed",
                {
                    "terminal_session_id": command_id,
                    "terminal_id": terminal_id,
                    "command_id": command_id,
                    "tool_call_id": scope.tool_call_id or command_id,
                    "exit_code": completed.exit_code,
                    "duration_ms": completed.duration_ms,
                    "stdout_bytes": completed.stdout_bytes,
                    "stderr_bytes": completed.stderr_bytes,
                    "error_message": completed.error_message,
                    "completed_at": completed.completed_at.isoformat() if completed.completed_at else None,
                },
                correlation_id=scope.tool_call_id,
            )
            self._touch_terminal_activity(terminal_id, scope=scope)
        finally:
            await self._release_command_concurrency_slot(command_id)
            self._signal_command_finished(command_id)
        if self._on_workspace_mutated is not None and terminal is not None:
            workspace_hint = terminal.cwd or scope.default_cwd
            if workspace_hint:
                with suppress(Exception):
                    self._on_workspace_mutated(workspace_hint)

    async def _handle_shell_ready(self, scope: TerminalRuntimeScope, terminal_id: str) -> None:
        terminal = await self._repo_get_terminal(terminal_id)
        if terminal is None or terminal.status == TERMINAL_STATUS_DELETED:
            self._wake_and_cleanup_terminal_wait_states(terminal_id)
            return
        command_id = terminal.current_command_id
        try:
            # Flush D..B prompt text still bound to the command before idle/registry cleanup.
            if command_id:
                await self._flush_command_outputs(terminal_id, command_id)
            if terminal.status == TERMINAL_STATUS_BUSY:
                try:
                    await self._repo_save_terminal(terminal.mark_idle())
                except ValueError:
                    await self._repo_save_terminal(terminal.mark_error())
            self._touch_terminal_activity(terminal_id, scope=scope)
        finally:
            if command_id:
                self._cleanup_command_wait_state(terminal_id, command_id)

    async def _handle_terminal_exit(
        self,
        scope: TerminalRuntimeScope,
        terminal_id: str,
        runtime_token: str | None,
        exit_code: int | None,
        error_message: str | None,
    ) -> None:
        def owns_slot() -> bool:
            return self._runtime_tokens.get(terminal_id) == runtime_token

        if not owns_slot():
            return
        terminal: TerminalInstance | None = None
        owned = False
        try:
            terminal = await self._repo_get_terminal(terminal_id)
            if terminal is None or terminal.status == TERMINAL_STATUS_DELETED or not owns_slot():
                return
            active_command_ids = list(self._terminal_wait_commands.get(terminal_id, ()))
            if terminal.current_command_id and terminal.current_command_id not in active_command_ids:
                active_command_ids.append(terminal.current_command_id)
            await self._flush_terminal_outputs(terminal_id)
            for cmd_id in active_command_ids:
                await self._persist_command_output_snapshot(terminal_id, cmd_id)
        finally:
            clear_ring = terminal is not None and terminal.status == TERMINAL_STATUS_DELETED
            async with self._capacity_lock:
                owned = owns_slot()
                if owned:
                    if clear_ring:
                        self._output_ring.clear_terminal(terminal_id)
                    self._wake_and_cleanup_terminal_wait_states(terminal_id)
                    self._runtime_tokens.pop(terminal_id, None)
                    self._live_slots.pop(terminal_id, None)
            await self._release_terminal_command_concurrency_slots(terminal_id)
        if not owned:
            return
        updated = terminal.mark_error() if error_message else terminal.mark_idle()
        await self._repo_save_terminal(updated)
        await self._publish(
            scope,
            "terminal.runtime.detached",
            {
                "terminal_id": terminal_id,
                "status": updated.status,
                "exit_code": exit_code,
                "error_message": error_message,
            },
            correlation_id=scope.tool_call_id,
        )

    async def _publish(
        self,
        scope: TerminalRuntimeScope,
        event_type: str,
        payload: dict[str, Any],
        *,
        correlation_id: str | None = None,
    ) -> None:
        if self._communication_gateway is None or scope.communication_stream_id is None:
            return
        if _string_or_none(scope.agent_instance_id) is None:
            logger.error(
                "Terminal Agent-scoped event rejected before publish: event_type=%s terminal_id=%s task_id=%s owner_type=%s owner_id=%s",
                event_type,
                payload.get("terminal_id"),
                scope.task_id,
                scope.owner_type,
                scope.owner_id,
            )
            return
        try:
            await self._communication_gateway.publish_message(
                PublishCommunicationMessageRequest(
                    stream_id=scope.communication_stream_id,
                    message_type=event_type,
                    payload=payload,
                    source="terminal_service",
                    actor_id=scope.agent_instance_id,
                    correlation_id=correlation_id,
                    metadata={
                        "task_id": scope.task_id,
                        "agent_instance_id": scope.agent_instance_id,
                        "trace_id": scope.trace_id,
                        "owner_type": scope.owner_type,
                        "owner_id": scope.owner_id,
                    },
                )
            )
        except Exception:
            logger.exception(
                "Terminal communication event publish failed: event_type=%s terminal_id=%s task_id=%s agent_instance_id=%s",
                event_type,
                payload.get("terminal_id"),
                scope.task_id,
                scope.agent_instance_id,
            )

    def _get_read_command(self, terminal_id: str, command_id: str | None) -> TerminalCommand | None:
        if command_id is None:
            return None
        command = self._repo.get_command(command_id)
        if command is None or command.terminal_id != terminal_id:
            return None
        return command

    async def _aget_read_command(self, terminal_id: str, command_id: str | None) -> TerminalCommand | None:
        if command_id is None:
            return None
        command = await self._repo_get_command(command_id)
        if command is None or command.terminal_id != terminal_id:
            return None
        return command

    def _lock_for(self, key: str) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def _discard_terminal_runtime_state(self, terminal_id: str, *, clear_ring: bool = True) -> None:
        self._wake_and_cleanup_terminal_wait_states(terminal_id)
        for key in [key for key in list(self._inflight_output_flushes) if key[0] == terminal_id]:
            futures = self._inflight_output_flushes.pop(key, set())
            for fut in futures:
                if not fut.done():
                    fut.set_result(None)
        for key in [key for key in self._byte_offsets if key[0] == terminal_id]:
            self._byte_offsets.pop(key, None)
        for key in [key for key in self._stream_bytes if key[0] == terminal_id]:
            self._stream_bytes.pop(key, None)
        for key in [key for key in self._pending_outputs if key[0] == terminal_id]:
            pending = self._pending_outputs.pop(key, None)
            if pending is not None and pending.flush_task is not None and not pending.flush_task.done():
                pending.flush_task.cancel()
        lock_prefix = f"output:{terminal_id}:"
        for key in [key for key in self._locks if key.startswith(lock_prefix)]:
            self._locks.pop(key, None)
        self._last_activity_monotonic.pop(terminal_id, None)
        if clear_ring:
            self._output_ring.clear_terminal(terminal_id)
            for key in [key for key in self._next_chunk_indices if key[0] == terminal_id]:
                self._next_chunk_indices.pop(key, None)
            cmd_ids = self._terminal_ring_commands.pop(terminal_id, set())
            for cmd_id in cmd_ids:
                self._ring_commands.discard(cmd_id)
                self._snapshot_saved_commands.discard(cmd_id)
            self._terminal_scopes.pop(terminal_id, None)
            self._terminal_dimensions.pop(terminal_id, None)

    def _ring_limits(self) -> tuple[int, int]:
        config = self._config()
        return config.output_ring_max_chunks, config.output_ring_max_chars

    def _watermarks(self) -> tuple[int | None, int | None]:
        config = self._config()
        high, low = config.output_pending_high_water_bytes, config.output_pending_low_water_bytes
        return high, high // 2 if low is None and high is not None else low

    def output_persistence_snapshot(self) -> dict[str, Any]:
        high, low = self._watermarks()
        snapshot_reader = getattr(self._repo, "output_persistence_snapshot", None)
        repository_snapshot = dict(snapshot_reader()) if callable(snapshot_reader) else {}
        return {
            **repository_snapshot,
            "high_water_bytes": high,
            "low_water_bytes": low,
            "backpressure_active": self._output_backpressure_active,
            "backpressure_waiters": self._output_backpressure_waiters,
            "backpressure_wait_count": self._output_backpressure_wait_count,
            "backpressure_total_wait_ms": self._output_backpressure_total_wait_ms,
        }

    async def _await_output_persistence_capacity(self) -> None:
        snapshot_reader = getattr(self._repo, "output_persistence_snapshot", None)
        if not callable(snapshot_reader):
            return
        started_at: float | None = None
        registered = False
        try:
            while True:
                snapshot = snapshot_reader()
                pending_count = int(snapshot.get("pending_count", 0))
                pending_bytes = int(snapshot.get("pending_bytes", 0))
                count_limit = int(snapshot.get("pending_count_limit", 8192))
                over_count = pending_count >= count_limit
                high, low = self._watermarks()
                over_bytes = high is not None and pending_bytes >= high
                if self._output_backpressure_active:
                    count_resumed = pending_count < count_limit
                    bytes_resumed = low is None or pending_bytes <= low
                    if count_resumed and bytes_resumed:
                        self._output_backpressure_active = False
                        return
                elif not over_count and not over_bytes:
                    return
                if started_at is None:
                    started_at = time.perf_counter()
                    self._output_backpressure_wait_count += 1
                self._output_backpressure_active = True
                if not registered:
                    self._output_backpressure_waiters += 1
                    registered = True
                await asyncio.sleep(0.05)
        finally:
            if registered:
                self._output_backpressure_waiters = max(0, self._output_backpressure_waiters - 1)
            if started_at is not None:
                self._output_backpressure_total_wait_ms += int((time.perf_counter() - started_at) * 1000)
            if self._output_backpressure_waiters == 0:
                self._output_backpressure_active = False

    def capacity_snapshot(self) -> dict[str, int]:
        config = self._config()
        return dict(reserved=len(self._live_slots), peak_reserved=self._peak_slots,
                    limit=config.max_live_terminals, per_agent_limit=config.max_live_terminals_per_agent,
                    rejected_global=self._global_rejections, rejected_agent=self._agent_rejections)

    def command_concurrency_snapshot(self) -> dict[str, int]:
        config = self._config()
        return {
            "active": len(self._active_command_slots),
            "peak": self._peak_concurrent_commands,
            "limit": config.max_concurrent_commands,
            "rejected": self._concurrency_rejections,
        }

    def _touch_terminal_activity(
        self,
        terminal_id: str,
        *,
        scope: TerminalRuntimeScope | None = None,
    ) -> None:
        self._last_activity_monotonic[terminal_id] = time.monotonic()
        if scope is not None:
            self._terminal_scopes[terminal_id] = scope

    def _register_ring_command(self, terminal_id: str, command_id: str) -> None:
        self._ring_commands.add(command_id)
        self._terminal_ring_commands.setdefault(terminal_id, set()).add(command_id)

    def _should_read_from_ring(self, terminal_id: str, command_id: str | None) -> bool:
        if command_id is not None:
            return (
                command_id in self._ring_commands
                or command_id in self._command_finish_events
                or self._output_ring.has_entries(terminal_id, command_id=command_id)
            )
        return self._output_ring.has_entries(terminal_id) or terminal_id in self._live_slots

    async def _acquire_command_concurrency_slot(self, slot_key: str) -> None:
        config = self._config()
        wait_seconds = max(0.0, float(config.command_concurrency_wait_seconds))
        deadline = time.monotonic() + wait_seconds
        async with self._command_concurrency_cond:
            while True:
                limit = max(1, int(self._config().max_concurrent_commands))
                if len(self._active_command_slots) < limit or slot_key in self._active_command_slots:
                    self._active_command_slots[slot_key] = ""
                    self._peak_concurrent_commands = max(
                        self._peak_concurrent_commands,
                        len(self._active_command_slots),
                    )
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._concurrency_rejections += 1
                    current = len(self._active_command_slots)
                    raise TerminalCapacityExceededError(
                        f"终端命令执行并发已满：全局最多允许 {limit} 条命令同时执行，当前已有 {current} 条。",
                        scope="command_concurrency",
                        limit=limit,
                        current=current,
                    )
                try:
                    await asyncio.wait_for(self._command_concurrency_cond.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    limit = max(1, int(self._config().max_concurrent_commands))
                    if len(self._active_command_slots) < limit:
                        continue
                    self._concurrency_rejections += 1
                    current = len(self._active_command_slots)
                    raise TerminalCapacityExceededError(
                        f"终端命令执行并发已满：全局最多允许 {limit} 条命令同时执行，当前已有 {current} 条。",
                        scope="command_concurrency",
                        limit=limit,
                        current=current,
                    )

    async def _transfer_command_concurrency_slot(self, old_key: str, new_key: str, terminal_id: str) -> None:
        async with self._command_concurrency_cond:
            self._active_command_slots.pop(old_key, None)
            self._active_command_slots[new_key] = terminal_id
            self._peak_concurrent_commands = max(
                self._peak_concurrent_commands,
                len(self._active_command_slots),
            )

    async def _release_command_concurrency_slot(self, slot_key: str) -> None:
        async with self._command_concurrency_cond:
            removed = self._active_command_slots.pop(slot_key, None)
            if removed is not None:
                self._command_concurrency_cond.notify_all()

    async def _release_terminal_command_concurrency_slots(self, terminal_id: str) -> None:
        async with self._command_concurrency_cond:
            to_remove = [key for key, tid in self._active_command_slots.items() if tid == terminal_id]
            for key in to_remove:
                self._active_command_slots.pop(key, None)
            if to_remove:
                self._command_concurrency_cond.notify_all()

    async def _persist_command_output_snapshot(self, terminal_id: str, command_id: str) -> None:
        if not command_id or command_id in self._snapshot_saved_commands:
            return
        max_lines = max(1, int(self._config().output_snapshot_max_lines))
        chunks = self._output_ring.command_tail_snapshot_chunks(
            terminal_id,
            command_id,
            max_lines=max_lines,
        )
        self._snapshot_saved_commands.add(command_id)
        if not chunks:
            return
        try:
            asave_snap = getattr(self._repo, "asave_command_output_snapshot", None)
            if inspect.iscoroutinefunction(asave_snap):
                await asave_snap(terminal_id, command_id, chunks, retention_lines=max_lines)
                return
            save_snap = getattr(self._repo, "save_command_output_snapshot", None)
            if callable(save_snap):
                await monitored_to_thread(
                    save_snap,
                    terminal_id,
                    command_id,
                    chunks,
                    retention_lines=max_lines,
                    operation="terminal.repo.save_command_output_snapshot",
                    caller="TerminalService._persist_command_output_snapshot",
                    pool=BlockingPool.DB_TRACE_LOG,
                    log=logger,
                )
                return
            # Test fakes implementing only append_output_chunk / append_output_chunk_auto.
            aappend = getattr(self._repo, "aappend_output_chunk", None)
            if inspect.iscoroutinefunction(aappend):
                for chunk in chunks:
                    await aappend(chunk)
                return
            append = getattr(self._repo, "append_output_chunk", None)
            if callable(append):
                for chunk in chunks:
                    append(chunk)
        except Exception:
            logger.exception(
                "命令结束快照持久化失败（已忽略，不影响命令状态）: terminal_id=%s command_id=%s",
                terminal_id,
                command_id,
            )

    async def reap_idle_terminals_once(self) -> list[str]:
        """回收空闲超时的物理 PTY 进程，保留逻辑 terminal 记录与内存输出环。"""
        config = self._config()
        idle_after = float(config.idle_reap_seconds)
        now = time.monotonic()
        async with self._capacity_lock:
            candidates = list(self._live_slots)
        reaped: list[str] = []
        for terminal_id in candidates:
            last_active = self._last_activity_monotonic.get(terminal_id)
            if last_active is None or (now - last_active) < idle_after:
                continue
            if self._terminal_wait_commands.get(terminal_id):
                continue
            if any(tid == terminal_id for tid in self._active_command_slots.values()):
                continue
            terminal = await self._repo_get_terminal(terminal_id)
            if terminal is None or terminal.status != TERMINAL_STATUS_IDLE or terminal.current_command_id is not None:
                continue
            agent_instance_id = _string_or_none((terminal.metadata or {}).get("agent_instance_id"))
            lock_key = (terminal.owner_type, terminal.owner_id, agent_instance_id)
            lock = self._selection_locks.get(lock_key)
            if lock is None:
                self._selection_locks[lock_key] = lock = asyncio.Lock()
            async with _selection_guard(lock):
                if (now - self._last_activity_monotonic.get(terminal_id, now)) < idle_after:
                    continue
                if self._terminal_wait_commands.get(terminal_id):
                    continue
                if any(tid == terminal_id for tid in self._active_command_slots.values()):
                    continue
                fresh = await self._repo_get_terminal(terminal_id)
                if fresh is None or fresh.status != TERMINAL_STATUS_IDLE or fresh.current_command_id is not None:
                    continue
                if terminal_id not in self._live_slots:
                    continue
                # Clear runtime_token first so late EOF watcher exit is treated as stale.
                self._runtime_tokens.pop(terminal_id, None)
                try:
                    await self._process_manager.terminate_terminal(terminal_id)
                except Exception:
                    logger.warning("空闲终端物理 PTY 回收失败: terminal_id=%s", terminal_id, exc_info=True)
                await self._release_live_slot(terminal_id)
                self._last_activity_monotonic.pop(terminal_id, None)
                reaped.append(terminal_id)
                logger.info("已回收空闲终端物理 PTY（保留逻辑 terminal_id）: terminal_id=%s", terminal_id)
        return reaped

    def start_idle_reaper(self) -> asyncio.Task[None]:
        if self._idle_reaper_task is not None and not self._idle_reaper_task.done():
            return self._idle_reaper_task
        self._idle_reaper_task = get_runtime_task_registry().create_task(
            self._idle_reaper_loop(),
            task_name="terminal-idle-pty-reaper",
            owner_type="terminal",
            owner_id="runtime",
            task_class="terminal_idle_reaper",
        )
        return self._idle_reaper_task

    async def _idle_reaper_loop(self) -> None:
        current_task = asyncio.current_task()
        registry = get_runtime_task_registry()
        while True:
            interval = max(1.0, float(self._config().idle_reap_interval_seconds))
            await asyncio.sleep(interval)
            if current_task is not None:
                registry.mark_progress(current_task)
            with suppress(Exception):
                await self.reap_idle_terminals_once()

    def live_terminal_count(self) -> int:
        return len(self._live_slots)

    def live_terminal_count_for_agent(self, agent_instance_id: str | None) -> int:
        if not agent_instance_id:
            return 0
        return sum(1 for owner in self._live_slots.values() if owner == agent_instance_id)

    def _assert_can_admit_live(self, agent_instance_id: str | None) -> None:
        config = self._config()
        global_current = len(self._live_slots)
        if global_current >= config.max_live_terminals:
            self._global_rejections += 1
            raise TerminalCapacityExceededError(
                (
                    f"终端容量已满：Runtime 最多允许 {config.max_live_terminals} 个 live 终端，"
                    f"当前已有 {global_current} 个。"
                ),
                scope="global",
                limit=config.max_live_terminals,
                current=global_current,
                agent_instance_id=agent_instance_id,
            )
        if agent_instance_id:
            agent_current = self.live_terminal_count_for_agent(agent_instance_id)
            if agent_current >= config.max_live_terminals_per_agent:
                self._agent_rejections += 1
                raise TerminalCapacityExceededError(
                    (
                        f"终端容量已满：Agent {agent_instance_id} 最多允许 "
                        f"{config.max_live_terminals_per_agent} 个 live 终端，当前已有 {agent_current} 个。"
                    ),
                    scope="agent",
                    limit=config.max_live_terminals_per_agent,
                    current=agent_current,
                    agent_instance_id=agent_instance_id,
                )

    async def _release_live_slot(self, terminal_id: str) -> None:
        async with self._capacity_lock:
            self._live_slots.pop(terminal_id, None)

    async def _delayed_flush_pending_output(self, pending_key: tuple[str, str, str], interval_ms: int) -> None:
        try:
            await asyncio.sleep(interval_ms / 1000)
            await self._flush_pending_output(pending_key)
        except asyncio.CancelledError:
            # Best-effort flush if cancel interrupted sleep/append after parts were staged.
            try:
                await self._flush_pending_output(pending_key)
            except Exception:
                logger.exception(
                    "Failed best-effort flush after coalesce cancel: terminal_id=%s command_id=%s stream=%s",
                    pending_key[0],
                    pending_key[1],
                    pending_key[2],
                )
            raise

    async def _flush_terminal_outputs(self, terminal_id: str) -> None:
        command_ids = {
            key[1]
            for key in list(self._pending_outputs)
            if key[0] == terminal_id
        } | {
            key[1]
            for key in list(self._inflight_output_flushes)
            if key[0] == terminal_id
        }
        for command_id in command_ids:
            await self._flush_command_outputs(terminal_id, command_id)

    async def _flush_command_outputs(self, terminal_id: str, command_id: str) -> None:
        # Drain pending buckets and wait for any in-flight DB persist barrier.
        while True:
            keys = [
                key
                for key in list(self._pending_outputs)
                if key[0] == terminal_id and key[1] == command_id
            ]
            for key in keys:
                await self._flush_pending_output(key)
            inflight = list(self._inflight_output_flushes.get((terminal_id, command_id), ()))
            if not inflight:
                # Re-check pending in case a cancelled flush reinserted parts.
                if any(
                    key[0] == terminal_id and key[1] == command_id
                    for key in self._pending_outputs
                ):
                    continue
                return
            await asyncio.wait(inflight)

    async def _flush_pending_output(self, pending_key: tuple[str, str, str]) -> None:
        command_key = (pending_key[0], pending_key[1])
        loop = asyncio.get_running_loop()
        barrier = loop.create_future()
        async with self._lock_for(f"output:{pending_key[0]}:{pending_key[1]}"):
            self._inflight_output_flushes.setdefault(command_key, set()).add(barrier)
            pending = self._pending_outputs.pop(pending_key, None)
            if pending is None or not pending.parts:
                self._complete_inflight_flush_barrier(command_key, barrier)
                return
            if pending.flush_task is not None and not pending.flush_task.done():
                if pending.flush_task is not asyncio.current_task():
                    pending.flush_task.cancel()
            text = "".join(pending.parts)
            source_chunk_count = pending.chunk_count
            stream = pending.stream
            scope = pending.scope
            terminal_id = pending.terminal_id
            command_id = pending.command_id
            byte_offset_hint = pending.byte_offset
            persist_task = asyncio.create_task(
                self._append_output_chunk(
                    terminal_id=terminal_id,
                    command_id=command_id,
                    stream=stream,
                    text=text,
                )
            )
            cancelled_during_persist = False
            persisted = False
            chunk_index = 0
            byte_offset = 0

            def restore_pending() -> None:
                pending.parts = [text]
                pending.byte_offset = byte_offset_hint
                pending.chunk_count = source_chunk_count
                pending.pending_bytes = len(text.encode("utf-8", errors="replace"))
                pending.flush_task = None
                self._pending_outputs[pending_key] = pending

            try:
                # Shield the DB task: cancelling this flush must not cancel an already-running commit.
                chunk_index, byte_offset = await asyncio.shield(persist_task)
                persisted = True
            except asyncio.CancelledError:
                cancelled_during_persist = True
                # Defer cancellation until the DB task has a definite committed/failed result.
                persisted, chunk_index, byte_offset = await self._await_persist_task_result(persist_task)
                if not persisted:
                    restore_pending()
            except BaseException:
                if not persist_task.done():
                    persist_task.cancel()
                    try:
                        await persist_task
                    except (Exception, asyncio.CancelledError):
                        pass
                restore_pending()
                raise
            finally:
                self._complete_inflight_flush_barrier(command_key, barrier)
            if cancelled_during_persist and not persisted:
                raise asyncio.CancelledError()
        await self._publish_output_delta(
            scope,
            terminal_id=terminal_id,
            command_id=command_id,
            stream=stream,
            text=text,
            chunk_index=chunk_index,
            byte_offset=byte_offset,
            coalesced=source_chunk_count > 1,
            source_chunk_count=source_chunk_count,
        )
        if cancelled_during_persist:
            raise asyncio.CancelledError()

    def _complete_inflight_flush_barrier(
        self,
        command_key: tuple[str, str],
        barrier: asyncio.Future[None],
    ) -> None:
        if not barrier.done():
            barrier.set_result(None)
        inflight = self._inflight_output_flushes.get(command_key)
        if inflight is None:
            return
        inflight.discard(barrier)
        if not inflight:
            self._inflight_output_flushes.pop(command_key, None)

    async def _await_persist_task_result(
        self,
        persist_task: asyncio.Task[tuple[int, int]],
    ) -> tuple[bool, int, int]:
        while True:
            if persist_task.cancelled():
                return False, 0, 0
            if persist_task.done():
                try:
                    chunk_index, byte_offset = persist_task.result()
                except (Exception, asyncio.CancelledError):
                    return False, 0, 0
                return True, chunk_index, byte_offset
            try:
                chunk_index, byte_offset = await asyncio.shield(persist_task)
                return True, chunk_index, byte_offset
            except asyncio.CancelledError:
                # A repeated cancellation request must not make the DB outcome ambiguous.
                continue
            except Exception:
                return False, 0, 0

    async def _finalize_failed_execute(
        self,
        scope: TerminalRuntimeScope,
        terminal: TerminalInstance,
        command: TerminalCommand,
        *,
        error_message: str,
        finalizer: str,
        definite_no_write: bool,
        started_at: float,
        error_type: str | None = None,
    ) -> None:
        if finalizer == "cancel":
            completed = command.cancel(error_message)
        else:
            completed = command.fail(error_message)
        interrupted = False
        if definite_no_write:
            # A second cancellation must not abandon an accepted DB write. Join just
            # this transaction, not the publisher, the shell, or another command.
            mutation = asyncio.create_task(
                self._repo_finish_unwritten_command(completed), name=f"terminal-rollback-{command.command_id}",
            )
            while not mutation.done():
                try:
                    await asyncio.shield(mutation)
                except asyncio.CancelledError:
                    interrupted = True
            changed = mutation.result()
            key = (terminal.terminal_id, command.command_id)
            self._byte_offsets.pop(key, None)
            for stream in ("stdout", "stderr"):
                self._stream_bytes.pop((*key, stream), None)
            if not changed:
                self._finish_registered_wait(*key)
                if interrupted:
                    raise asyncio.CancelledError
                return
        else:
            await self._flush_command_outputs(terminal.terminal_id, command.command_id)
            await self._persist_command_output_snapshot(terminal.terminal_id, command.command_id)
            await self._repo_save_command(completed)
            try:
                await self._process_manager.terminate_terminal(terminal.terminal_id)
            except Exception:
                logger.exception(
                    "Failed to terminate terminal after indeterminate command write: terminal_id=%s command_id=%s",
                    terminal.terminal_id,
                    command.command_id,
                )
            try:
                await self._repo_save_terminal(terminal.mark_error())
            except ValueError:
                await self._repo_save_terminal(terminal.mark_idle())
            await self._release_live_slot(terminal.terminal_id)
            self._runtime_tokens.pop(terminal.terminal_id, None)
        await self._release_command_concurrency_slot(command.command_id)
        # On successful delivery: persist → publish → wake. A cancelled delivery
        # does not undo the durable outcome or leave a registered waiter behind.
        try:
            await self._publish(
                scope,
                "terminal.session.completed",
                {
                    "terminal_session_id": command.command_id,
                    "terminal_id": terminal.terminal_id,
                    "command_id": command.command_id,
                    "tool_call_id": scope.tool_call_id or command.command_id,
                    "exit_code": completed.exit_code,
                    "duration_ms": completed.duration_ms,
                    "stdout_bytes": completed.stdout_bytes,
                    "stderr_bytes": completed.stderr_bytes,
                    "error_message": completed.error_message,
                    "completed_at": completed.completed_at.isoformat() if completed.completed_at else None,
                },
                correlation_id=scope.tool_call_id,
            )
        finally:
            self._finish_registered_wait(terminal.terminal_id, command.command_id)
        if interrupted:
            raise asyncio.CancelledError
        logger.warning(
            "Terminal execute failed: terminal_id=%s command_id=%s error_type=%s error=%s task_id=%s agent_instance_id=%s duration_ms=%s",
            terminal.terminal_id,
            command.command_id,
            error_type or finalizer,
            error_message,
            scope.task_id,
            scope.agent_instance_id,
            int((time.perf_counter() - started_at) * 1000),
        )

    async def _persist_and_publish_output(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        coalesced: bool,
        source_chunk_count: int,
    ) -> None:
        async with self._lock_for(f"output:{terminal_id}:{command_id}"):
            chunk_index, byte_offset = await self._append_output_chunk(
                terminal_id=terminal_id,
                command_id=command_id,
                stream=stream,
                text=text,
            )
        await self._publish_output_delta(
            scope,
            terminal_id=terminal_id,
            command_id=command_id,
            stream=stream,
            text=text,
            chunk_index=chunk_index,
            byte_offset=byte_offset,
            coalesced=coalesced,
            source_chunk_count=source_chunk_count,
        )

    async def _append_output_chunk(
        self,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
    ) -> tuple[int, int]:
        """仅在内存 Ring 中记录实时输出 chunk，不再于执行期实时写入 SQLite。"""
        encoded = text.encode("utf-8", errors="replace")
        key = (terminal_id, command_id)
        byte_offset = self._byte_offsets.get(key, 0)
        chunk_index = self._next_chunk_indices.get(key, 0)
        self._next_chunk_indices[key] = chunk_index + 1
        self._byte_offsets[key] = byte_offset + len(encoded)
        stream_key = (terminal_id, command_id, stream)
        self._stream_bytes[stream_key] = self._stream_bytes.get(stream_key, 0) + len(encoded)
        self._output_ring.append(
            terminal_id=terminal_id,
            command_id=command_id,
            chunk_index=chunk_index,
            stream=stream,
            chunk=text,
            byte_offset=byte_offset,
        )
        return chunk_index, byte_offset

    async def _publish_output_delta(
        self,
        scope: TerminalRuntimeScope,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        chunk_index: int,
        byte_offset: int,
        coalesced: bool,
        source_chunk_count: int,
    ) -> None:
        payload: dict[str, Any] = {
            "terminal_session_id": command_id,
            "terminal_id": terminal_id,
            "command_id": command_id,
            "tool_call_id": scope.tool_call_id or command_id,
            "stream": stream,
            "chunk": text,
            "chunk_index": chunk_index,
            "byte_offset": byte_offset,
            "encoding": "utf-8",
        }
        if coalesced:
            payload["coalesced"] = True
            payload["chunk_count"] = source_chunk_count
        # Ensure ring entry exists even if a custom test stub bypassed _append_output_chunk.
        if not self._output_ring.has_entries(terminal_id, command_id=command_id):
            self._output_ring.append(
                terminal_id=terminal_id,
                command_id=command_id,
                chunk_index=chunk_index,
                stream=stream,
                chunk=text,
                byte_offset=byte_offset,
            )
        # The since contract is ring-output OR finished; do not wait for a slow event gateway.
        self._signal_command_output(command_id)
        await self._publish(
            scope,
            "terminal.output.delta",
            payload,
            correlation_id=scope.tool_call_id,
        )

    def _resolve_shell(self, shell: str | None) -> str:
        return resolve_supported_shell(shell or self._config().default_shell or _default_shell_name())

    async def _wait_for_read(
        self,
        *,
        terminal_id: str,
        command_id: str,
        mode: ReadMode,
        after_chunk_index: int | None,
        wait_timeout_ms: int,
    ) -> int:
        deadline = time.perf_counter() + (wait_timeout_ms / 1000)
        seen_output_version = self._command_output_versions.get(command_id, 0)
        wait_rounds = 0
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return wait_rounds
            # 等待注册表（finish/output 事件）只在命令执行期存在：READY 或终端关闭后被清理。
            # 注册表缺失即命令已结束（或为历史/重启遗留命令），再也没有任何信号会唤醒本次等待，
            # 必须立即返回由调用方读取最新快照，绝不能重建事件后空等满预算。
            finish_event = self._command_finish_events.get(command_id)
            if finish_event is None or finish_event.is_set():
                return wait_rounds
            if mode == "since" and after_chunk_index is not None:
                chunks = self._output_ring.list_chunks(
                    terminal_id,
                    command_id=command_id,
                    after_chunk_index=after_chunk_index,
                    limit=1,
                )
                if not chunks and command_id not in self._command_finish_events and command_id not in self._ring_commands:
                    chunks = await self._read_output_repo_list(
                        terminal_id=terminal_id,
                        command_id=command_id,
                        after_chunk_index=after_chunk_index,
                        limit=1,
                        mode=mode,
                        operation="terminal.read_output.wait_since_probe",
                    )
                if chunks:
                    return wait_rounds
                current_version = self._command_output_versions.get(command_id, 0)
                if current_version > seen_output_version:
                    # Output was signaled between snapshot and version check; re-probe ring.
                    seen_output_version = current_version
                    continue
                output_event = self._command_output_events.get(command_id)
                finish_event = self._command_finish_events.get(command_id)
                if output_event is None or finish_event is None:
                    return wait_rounds
                # Re-check after grabbing events to close the register race without shared clear().
                if finish_event.is_set() or self._command_output_versions.get(command_id, 0) > seen_output_version:
                    continue
                wait_finish = asyncio.create_task(finish_event.wait())
                wait_output = asyncio.create_task(output_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {wait_finish, wait_output},
                        timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for task in (wait_finish, wait_output):
                        if not task.done():
                            task.cancel()
                    for task in (wait_finish, wait_output):
                        with suppress(asyncio.CancelledError, Exception):
                            await task
                if not done:
                    return wait_rounds
                if wait_output in done:
                    seen_output_version = self._command_output_versions.get(command_id, seen_output_version)
                continue

            output_event = self._command_output_events.get(command_id)
            if output_event is None:
                return wait_rounds
            idle_probe_seconds = min(remaining, 0.5) if mode in ("tail", "page", "search") else remaining
            wait_finish = asyncio.create_task(finish_event.wait())
            wait_output = asyncio.create_task(output_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {wait_finish, wait_output},
                    timeout=idle_probe_seconds,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for task in (wait_finish, wait_output):
                    if not task.done():
                        task.cancel()
                for task in (wait_finish, wait_output):
                    with suppress(asyncio.CancelledError, Exception):
                        await task
            if finish_event.is_set():
                return wait_rounds
            if wait_output in done:
                seen_output_version = self._command_output_versions.get(command_id, seen_output_version)
                continue
            if mode in ("tail", "page", "search"):
                recent_chunks = self._output_ring.list_chunks(
                    terminal_id,
                    command_id=command_id,
                    limit=1000,
                )[-3:]
                recent_text = "".join(chunk.chunk for chunk in recent_chunks)
                if _detect_awaiting_input_suspect(recent_text, read_wait_rounds=wait_rounds):
                    return wait_rounds
                wait_rounds += 1
            else:
                return wait_rounds

    def _register_command_wait_state(self, terminal_id: str, command_id: str) -> None:
        self._command_finish_events[command_id] = asyncio.Event()
        self._command_output_events[command_id] = asyncio.Event()
        self._command_output_versions[command_id] = 0
        self._terminal_wait_commands.setdefault(terminal_id, set()).add(command_id)

    def _finish_registered_wait(self, terminal_id: str, command_id: str) -> None:
        if command_id in self._command_finish_events:
            self._signal_command_finished(command_id)
        self._cleanup_command_wait_state(terminal_id, command_id)

    def _cleanup_command_wait_state(self, terminal_id: str, command_id: str) -> None:
        self._command_finish_events.pop(command_id, None)
        self._command_output_events.pop(command_id, None)
        self._command_output_versions.pop(command_id, None)
        command_ids = self._terminal_wait_commands.get(terminal_id)
        if command_ids is not None:
            command_ids.discard(command_id)
            if not command_ids:
                self._terminal_wait_commands.pop(terminal_id, None)

    def _wake_and_cleanup_terminal_wait_states(self, terminal_id: str) -> None:
        command_ids = list(self._terminal_wait_commands.get(terminal_id, ()))
        for command_id in command_ids:
            self._signal_command_finished(command_id)
            self._cleanup_command_wait_state(terminal_id, command_id)
        self._terminal_wait_commands.pop(terminal_id, None)

    def _signal_command_finished(self, command_id: str) -> None:
        event = self._command_finish_events.get(command_id)
        if event is None:
            # Keep a one-shot finished event so late readers can observe completion.
            event = asyncio.Event()
            self._command_finish_events[command_id] = event
        event.set()
        # Replace output event after set so multi-waiters observe generation without shared clear().
        old_output = self._command_output_events.get(command_id)
        if old_output is not None:
            self._command_output_events[command_id] = asyncio.Event()
            old_output.set()

    def _signal_command_output(self, command_id: str) -> None:
        # Do not recreate wait registry after READY/close cleanup.
        if command_id not in self._command_output_versions and command_id not in self._command_finish_events:
            return
        self._command_output_versions[command_id] = self._command_output_versions.get(command_id, 0) + 1
        old_event = self._command_output_events.get(command_id)
        self._command_output_events[command_id] = asyncio.Event()
        if old_event is not None:
            old_event.set()

    async def _repo_get_command(self, command_id: str) -> TerminalCommand | None:
        aget = getattr(self._repo, "aget_command", None)
        if inspect.iscoroutinefunction(aget):
            return await aget(command_id)
        return await monitored_to_thread(
            self._repo.get_command,
            command_id,
            operation="terminal.repo.get_command",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"command_id": command_id},
        )

    async def _repo_get_terminal(self, terminal_id: str) -> TerminalInstance | None:
        aget = getattr(self._repo, "aget_terminal", None)
        if inspect.iscoroutinefunction(aget):
            return await aget(terminal_id)
        return await monitored_to_thread(
            self._repo.get_terminal,
            terminal_id,
            operation="terminal.repo.get_terminal",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"terminal_id": terminal_id},
        )

    async def _repo_finish_unwritten_command(self, completed: TerminalCommand) -> bool:
        finish = getattr(self._repo, "afinish_unwritten_command", None)
        if inspect.iscoroutinefunction(finish):
            return await finish(completed)
        return await monitored_to_thread(
            self._repo.finish_unwritten_command, completed, operation="terminal.repo.finish_unwritten",
            caller="TerminalService", pool=BlockingPool.DB_TRACE_LOG, log=logger,
        )

    async def _repo_save_command(self, command: TerminalCommand) -> TerminalCommand:
        asave = getattr(self._repo, "asave_command", None)
        if inspect.iscoroutinefunction(asave):
            return await asave(command)
        return await monitored_to_thread(
            self._repo.save_command,
            command,
            operation="terminal.repo.save_command",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"command_id": command.command_id, "terminal_id": command.terminal_id},
        )

    async def _repo_save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        asave = getattr(self._repo, "asave_terminal", None)
        if inspect.iscoroutinefunction(asave):
            return await asave(terminal)
        return await monitored_to_thread(
            self._repo.save_terminal,
            terminal,
            operation="terminal.repo.save_terminal",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"terminal_id": terminal.terminal_id, "status": terminal.status},
        )

    async def _repo_delete_terminal_data(self, terminal_id: str) -> int:
        adelete = getattr(self._repo, "adelete_terminal_data", None)
        if inspect.iscoroutinefunction(adelete):
            return await adelete(terminal_id)
        return await monitored_to_thread(
            self._repo.delete_terminal_data,
            terminal_id,
            operation="terminal.repo.delete_terminal_data",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"terminal_id": terminal_id},
        )

    async def _repo_list_terminals_by_owner(self, owner_type: str, owner_id: str) -> list[TerminalInstance]:
        alist = getattr(self._repo, "alist_terminals_by_owner", None)
        if inspect.iscoroutinefunction(alist):
            return await alist(owner_type, owner_id)
        return await monitored_to_thread(
            self._repo.list_terminals_by_owner,
            owner_type,
            owner_id,
            operation="terminal.repo.list_terminals_by_owner",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"owner_type": owner_type, "owner_id": owner_id},
        )

    async def _repo_list_terminals_by_task_id(self, task_id: str) -> list[TerminalInstance]:
        alist = getattr(self._repo, "alist_terminals_by_task_id", None)
        if inspect.iscoroutinefunction(alist):
            return await alist(task_id)
        return await monitored_to_thread(
            self._repo.list_terminals_by_task_id,
            task_id,
            operation="terminal.repo.list_terminals_by_task_id",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"task_id": task_id},
        )

    async def _repo_list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100) -> list[TerminalCommand]:
        alist = getattr(self._repo, "alist_commands_by_terminal", None)
        if inspect.iscoroutinefunction(alist):
            return await alist(terminal_id, limit=limit)
        return await monitored_to_thread(
            self._repo.list_commands_by_terminal,
            terminal_id,
            limit=limit,
            operation="terminal.repo.list_commands_by_terminal",
            caller="TerminalService",
            pool=BlockingPool.DB_TRACE_LOG,
            log=logger,
            diagnostic_context={"terminal_id": terminal_id},
        )

    @staticmethod
    def _resolve_cwd(cwd: str | None, default_cwd: str) -> str:
        actual = cwd or default_cwd
        path = Path(actual).expanduser()
        if not path.is_absolute():
            path = Path(default_cwd).expanduser() / path
        return str(path)


def _active_line_tail(text: str, *, max_chars: int = 300) -> str:
    """取最近一次换行/回车后的当前行尾部（有界长度），仅用于观察疑似交互提示。"""
    if not text:
        return ""
    newline_pos = max(text.rfind("\n"), text.rfind("\r"))
    tail = text[newline_pos + 1:] if newline_pos >= 0 else text
    tail = tail.replace("\r", "").replace("\n", "").strip()
    return tail[-max_chars:]


def _detect_awaiting_input_suspect(text: str, *, read_wait_rounds: int = 1) -> bool:
    """基于活动行尾部与短暂静默阈值识别疑似交互提示；仅为只读辅助观察，绝不修改命令状态。"""
    if read_wait_rounds <= 0:
        return False
    tail = _active_line_tail(text)
    if not tail:
        return False
    lowered = tail.lower()
    if re.search(r"(?:\[|\()?\s*(?:y/n|n/y|yes/no)(?:\s*[\]\)])?\s*[:?]?\s*$", lowered):
        return True
    if re.search(r"(?:password|passphrase|continue|press enter|overwrite|confirm|are you sure|输入密码|是否继续|请确认|确认覆盖)[^\n\r]{0,80}[:：?？]\s*$", lowered):
        return True
    if re.search(r"[:?？：]\s*$", tail) and len(tail) <= 200:
        return True
    return False


def _is_definite_unwritten_command_error(exc: BaseException) -> bool:
    """True only when command text is known not to have reached the PTY."""
    return isinstance(exc, BlockingPoolOverloadedError)


def _build_read_result(
    *,
    terminal_id: str,
    command_id: str | None,
    command: TerminalCommand | None,
    status: str,
    chunks: list[TerminalOutputChunk],
    text: str,
    limit_chars: int,
    has_more: bool,
    active_line_tail: str | None = None,
    read_wait_rounds: int = 0,
) -> TerminalOutputReadResult:
    truncated = len(text) > limit_chars
    actual_text = text[-limit_chars:] if truncated else text
    start_index = chunks[0].chunk_index if chunks else None
    end_index = chunks[-1].chunk_index if chunks else None
    active_tail = _active_line_tail(active_line_tail) if active_line_tail is not None else _active_line_tail(actual_text)
    is_running = command is None or command.status not in TERMINAL_COMMAND_FINISHED_STATUSES
    awaiting_suspect = is_running and _detect_awaiting_input_suspect(active_tail, read_wait_rounds=read_wait_rounds)
    return TerminalOutputReadResult(
        terminal_id=terminal_id,
        command_id=command_id,
        command_status=command.status if command is not None else None,
        command_exit_code=command.exit_code if command is not None else None,
        command_completed_at=command.completed_at.isoformat() if command is not None and command.completed_at is not None else None,
        command_finished=command.status in TERMINAL_COMMAND_FINISHED_STATUSES if command is not None else None,
        status=status,
        text=actual_text,
        chunks_returned=len(chunks),
        truncated=truncated,
        start_chunk_index=start_index,
        end_chunk_index=end_index,
        next_chunk_index=(end_index + 1) if end_index is not None else None,
        has_more=has_more or truncated,
        awaiting_input_suspect=awaiting_suspect,
        active_line_tail=active_tail,
    )


def _string_or_none(value: object) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:24]}"


def _default_shell_name() -> str:
    return platform_supported_shell()


def _control_text(control: str | None) -> str:
    if control == "enter":
        return "\n"
    if control == "ctrl_d":
        return "\x04"
    if control == "escape":
        return "\x1b"
    raise ValueError(f"未知终端控制输入: {control}")



