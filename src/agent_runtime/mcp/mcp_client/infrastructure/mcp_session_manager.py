# -*- coding: utf-8 -*-
"""MCP 会话连接池管理器。

管理与多个 MCP 服务的 ClientSession 连接，支持按需建立、复用和优雅关闭。
内部使用 MCP Python SDK 的 stdio_client 和 streamable_http_client 传输层。
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, field
import hashlib
import inspect
import json
import logging
import math
import time
from typing import Any

import anyio
from mcp import ClientSession, types
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.exceptions import McpError

from agent_runtime.infrastructure.http_ssl import get_shared_httpx_ssl_context
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage
from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry, get_runtime_task_registry
from agent_runtime.mcp.mcp_client.mcp_service_definition import (
    MCP_DEFAULT_CALL_QUEUE_TIMEOUT_SECONDS,
    MCP_DEFAULT_HTTP_MAX_CONCURRENT_CALLS,
    MCP_DEFAULT_IDLE_TIMEOUT_SECONDS,
    MCP_LIFECYCLE_MODE_ON_DEMAND,
    MCP_LIFECYCLE_MODE_PERSISTENT,
    McpServiceDefinition,
)
from agent_runtime.mcp.mcp_client.mcp_value_objects import (
    MCP_CONNECTION_STATUS_CONNECTED,
    MCP_CONNECTION_STATUS_CONNECTING,
    MCP_CONNECTION_STATUS_DISABLED,
    MCP_CONNECTION_STATUS_DISCONNECTED,
    MCP_CONNECTION_STATUS_FAILED,
    MCP_CONNECTION_STATUS_IDLE,
    MCP_CONNECTION_STATUS_RECONNECTING,
    McpCallConcurrencyError,
    McpConnectionStatus,
    McpResourceContent,
    McpResourceInfo,
    McpServiceCapabilities,
    McpToolInfo,
    McpToolResult,
    McpToolSummary,
)

logger = logging.getLogger(__name__)

_MCP_CONNECT_TIMEOUT_SECONDS = 10.0
_MCP_RECONNECT_BASE_DELAY_SECONDS = 2.0
_MCP_RECONNECT_MAX_DELAY_SECONDS = 60.0
_MCP_DIAGNOSTIC_SLOW_PHASE_SECONDS = 1.0
_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS = 5.0
_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS = 30 * 60.0
_MCP_MAX_CONCURRENT_BACKGROUND_CONNECTS = 2
_MCP_IDLE_REAP_INTERVAL_SECONDS = 15.0
_MCP_HEALTH_PROBE_INTERVAL_SECONDS = 30.0
_MCP_PING_TIMEOUT_SECONDS = 5.0
_MCP_PING_FAILURE_THRESHOLD = 2
_JSONRPC_METHOD_NOT_FOUND = -32601


def _transport_fingerprint(transport: Any) -> str:
    try:
        payload = transport.to_dict() if hasattr(transport, "to_dict") else {"raw": repr(transport)}
        raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    except Exception:
        raw = repr(transport)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _duration_ms_since(started_at: float) -> int:
    return int((time.perf_counter() - started_at) * 1000)


def _current_task_name() -> str | None:
    task = asyncio.current_task()
    return task.get_name() if task is not None else None


def _slow_or_debug(duration_ms: int) -> int:
    return logging.WARNING if duration_ms >= int(_MCP_DIAGNOSTIC_SLOW_PHASE_SECONDS * 1000) else logging.DEBUG


def _transport_type_name(definition: McpServiceDefinition) -> str:
    return type(definition.transport).__name__


def _log_mcp_phase(
    level: int,
    message: str,
    *,
    service_id: str,
    operation: str,
    phase: str,
    task_name: str | None,
    duration_ms: int | None = None,
    timeout_seconds: float | None = None,
    status: str | None = None,
    transport_type: str | None = None,
    owner_task_name: str | None = None,
    error_type: str | None = None,
    error: str | None = None,
) -> None:
    if not logger.isEnabledFor(level):
        return
    error_present = error is not None
    logger.log(
        level,
        "%s: trace_id=%s stream_id=%s event_type=%s service_id=%s operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s "
        "status=%s transport_type=%s owner_task_name=%s error_type=%s error_present=%s",
        message,
        None,
        None,
        None,
        service_id,
        operation,
        phase,
        task_name,
        duration_ms,
        timeout_seconds,
        status,
        transport_type,
        owner_task_name,
        error_type,
        error_present,
    )


def _dump_mcp_content_block(content: Any) -> dict[str, Any]:
    if hasattr(content, "model_dump"):
        return content.model_dump(mode="json", by_alias=True)
    if isinstance(content, dict):
        return content
    return {"type": "text", "text": str(content)}


class _ManagedConnection:
    """一个受管理的 MCP 服务连接。

    封装 AsyncExitStack + ClientSession + 缓存的能力信息与生命周期状态。
    """

    def __init__(
        self,
        session: ClientSession,
        capabilities: McpServiceCapabilities,
        close_event: asyncio.Event,
        owner_task: asyncio.Task,
        *,
        definition: McpServiceDefinition | None = None,
        transport_fingerprint: str = "",
        lifecycle_mode: str = MCP_LIFECYCLE_MODE_PERSISTENT,
        idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS,
        last_activity_at: float | None = None,
    ) -> None:
        self.session = session
        self.capabilities = capabilities
        self.close_event = close_event
        self.owner_task = owner_task
        self.definition = definition
        self.transport_fingerprint = transport_fingerprint
        self.lifecycle_mode = lifecycle_mode
        self.idle_timeout_seconds = idle_timeout_seconds
        self.last_activity_at = time.monotonic() if last_activity_at is None else last_activity_at
        self.supports_ping = True
        self.consecutive_ping_failures = 0
        self.active_resource_reads = 0


@dataclass
class _ServiceCallGate:
    """单服务维度的 MCP 工具并发闸门与 FIFO 有界排队器。"""

    service_id: str
    limit: int = MCP_DEFAULT_HTTP_MAX_CONCURRENT_CALLS
    queue_timeout_seconds: float = MCP_DEFAULT_CALL_QUEUE_TIMEOUT_SECONDS
    in_flight: int = 0
    waiters: deque[asyncio.Future[None]] = field(default_factory=deque)

    @property
    def queue_limit(self) -> int:
        return max(4, self.limit * 2)

    def _prune_dead_waiters(self) -> None:
        while self.waiters and self.waiters[0].done():
            self.waiters.popleft()

    def _wake_waiters_for_capacity(self, *, on_active_changed: Callable[[], None]) -> None:
        while self.in_flight < self.limit and self.waiters:
            fut = self.waiters.popleft()
            if fut.done():
                continue
            self.in_flight += 1
            on_active_changed()
            fut.set_result(None)

    def update_policy(
        self,
        *,
        limit: int,
        queue_timeout_seconds: float,
        on_active_changed: Callable[[], None],
        on_queue_changed: Callable[[], None],
    ) -> None:
        self.limit = max(1, int(limit))
        self.queue_timeout_seconds = max(0.0, float(queue_timeout_seconds))
        self._wake_waiters_for_capacity(on_active_changed=on_active_changed)
        on_queue_changed()

    async def acquire(
        self,
        *,
        observe_metrics: bool,
        on_active_changed: Callable[[], None],
        on_queue_changed: Callable[[], None],
        on_rejected_full: Callable[[], None],
        on_rejected_timeout: Callable[[], None],
    ) -> None:
        self._prune_dead_waiters()
        if self.in_flight < self.limit and not self.waiters:
            self.in_flight += 1
            on_active_changed()
            return
        if self.queue_timeout_seconds <= 0.0 or len(self.waiters) >= self.queue_limit:
            on_rejected_full()
            raise McpCallConcurrencyError(
                service_id=self.service_id,
                limit=self.limit,
                in_flight=self.in_flight,
                queued=len(self.waiters),
                queue_limit=self.queue_limit,
                reason="queue_full",
            )
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self.waiters.append(fut)
        on_queue_changed()
        try:
            with observe_stage(ResourceStage.MCP_CALL_QUEUE_WAIT, enabled=observe_metrics):
                await asyncio.wait_for(asyncio.shield(fut), timeout=self.queue_timeout_seconds)
        except TimeoutError:
            try:
                self.waiters.remove(fut)
            except ValueError:
                pass
            if fut.done() and not fut.cancelled():
                exc = fut.exception()
                if exc is None:
                    self.release(on_active_changed=on_active_changed)
                else:
                    raise exc
            else:
                fut.cancel()
            on_rejected_timeout()
            raise McpCallConcurrencyError(
                service_id=self.service_id,
                limit=self.limit,
                in_flight=self.in_flight,
                queued=len(self.waiters),
                queue_limit=self.queue_limit,
                reason="queue_timeout",
                wait_timeout_seconds=self.queue_timeout_seconds,
            ) from None
        except asyncio.CancelledError:
            try:
                self.waiters.remove(fut)
            except ValueError:
                pass
            if fut.done() and not fut.cancelled():
                if fut.exception() is None:
                    self.release(on_active_changed=on_active_changed)
            else:
                fut.cancel()
            raise

    def release(self, *, on_active_changed: Callable[[], None]) -> None:
        while self.waiters and self.in_flight <= self.limit:
            fut = self.waiters.popleft()
            if fut.done():
                continue
            fut.set_result(None)
            on_active_changed()
            return
        if self.in_flight > 0:
            self.in_flight -= 1
        self._wake_waiters_for_capacity(on_active_changed=on_active_changed)

    def fail_waiters(self, exc: BaseException) -> None:
        while self.waiters:
            fut = self.waiters.popleft()
            if not fut.done():
                fut.set_exception(exc)


@dataclass
class _ConnectionRuntimeState:
    generation: int = 0
    status: str = MCP_CONNECTION_STATUS_DISCONNECTED
    last_error: str | None = None
    retry_attempt: int = 0
    next_retry_at: float | None = None
    last_connected_at: float | None = None
    last_disconnected_at: float | None = None
    reconnect_task: asyncio.Task | None = None
    wake_task: asyncio.Task[McpServiceCapabilities] | None = None
    pending_policy: McpServiceDefinition | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class McpSessionManager:
    """MCP 会话连接池管理器。

    维护 service_id → _ManagedConnection 的映射，
    提供连接建立、协议操作、并发护栏、按需空闲回收、主动探活和优雅关闭的统一入口。
    """

    def __init__(
        self,
        *,
        task_registry: RuntimeTaskRegistry | None = None,
        max_concurrent_background_connects: int = _MCP_MAX_CONCURRENT_BACKGROUND_CONNECTS,
        observe_host_metrics: bool = True,
        idle_reap_interval_seconds: float = _MCP_IDLE_REAP_INTERVAL_SECONDS,
        health_probe_interval_seconds: float = _MCP_HEALTH_PROBE_INTERVAL_SECONDS,
        ping_timeout_seconds: float = _MCP_PING_TIMEOUT_SECONDS,
        ping_failure_threshold: int = _MCP_PING_FAILURE_THRESHOLD,
    ) -> None:
        self._tasks = task_registry if task_registry is not None else get_runtime_task_registry()
        self._max_concurrent_background_connects = max(1, int(max_concurrent_background_connects))
        self._observe_host_metrics = bool(observe_host_metrics)
        self._idle_reap_interval_seconds = max(0.05, float(idle_reap_interval_seconds))
        self._health_probe_interval_seconds = max(0.05, float(health_probe_interval_seconds))
        self._ping_timeout_seconds = max(0.05, float(ping_timeout_seconds))
        self._ping_failure_threshold = max(1, int(ping_failure_threshold))
        self._background_connect_semaphore: asyncio.Semaphore | None = None
        self._background_connect_semaphore_loop: asyncio.AbstractEventLoop | None = None
        self._connections: dict[str, _ManagedConnection] = {}
        self._runtime_states: dict[str, _ConnectionRuntimeState] = {}
        self._call_gates: dict[str, _ServiceCallGate] = {}
        self._metadata_change_listeners: list[Callable[[str, str], None]] = []
        self._connected_listeners: list[Callable[[str], None]] = []
        self._maintenance_stop_event: asyncio.Event | None = None
        self._idle_reaper_task: asyncio.Task[None] | None = None
        self._health_prober_task: asyncio.Task[None] | None = None
        # 宿主只读聚合遥测计数（低基数，无业务标识）
        self._peak_active_calls: int = 0
        self._peak_queued_calls: int = 0
        self._rejected_queue_full: int = 0
        self._rejected_queue_timeout: int = 0
        self._idle_reaped_total: int = 0
        self._ping_ok_total: int = 0
        self._ping_failed_total: int = 0
        self._list_changed_notifications_total: int = 0

    def _get_background_connect_semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if (
            self._background_connect_semaphore is None
            or self._background_connect_semaphore_loop is not loop
        ):
            self._background_connect_semaphore = asyncio.Semaphore(self._max_concurrent_background_connects)
            self._background_connect_semaphore_loop = loop
        return self._background_connect_semaphore

    # ── 监听器与并发/生命周期治理策略 ──

    def add_metadata_change_listener(self, listener: Callable[[str, str], None]) -> None:
        """注册元数据变更推送监听（由 ClientSession message_handler 同步无阻塞触发）。"""
        if listener not in self._metadata_change_listeners:
            self._metadata_change_listeners.append(listener)

    def add_connected_listener(self, listener: Callable[[str], None]) -> None:
        """注册建连成功监听（用于在按需唤醒或重连后尽快刷新元数据）。"""
        if listener not in self._connected_listeners:
            self._connected_listeners.append(listener)

    def _notify_connected_listeners(self, service_id: str) -> None:
        for listener in tuple(self._connected_listeners):
            try:
                listener(service_id)
            except Exception:
                logger.exception("MCP 建连成功监听回调失败: service_id=%s", service_id)

    def _refresh_call_peaks(self) -> None:
        total_active = sum(gate.in_flight for gate in self._call_gates.values())
        if total_active > self._peak_active_calls:
            self._peak_active_calls = total_active

    def _refresh_queue_peaks(self) -> None:
        total_queued = sum(len(gate.waiters) for gate in self._call_gates.values())
        if total_queued > self._peak_queued_calls:
            self._peak_queued_calls = total_queued

    def _get_call_gate(self, service_id: str) -> _ServiceCallGate:
        gate = self._call_gates.get(service_id)
        if gate is None:
            conn = self._connections.get(service_id)
            defn = getattr(conn, "definition", None) if conn is not None else None
            limit = defn.effective_max_concurrent_calls if defn is not None else MCP_DEFAULT_HTTP_MAX_CONCURRENT_CALLS
            queue_timeout = (
                defn.effective_call_queue_timeout_seconds
                if defn is not None
                else MCP_DEFAULT_CALL_QUEUE_TIMEOUT_SECONDS
            )
            gate = _ServiceCallGate(
                service_id=service_id,
                limit=limit,
                queue_timeout_seconds=queue_timeout,
            )
            self._call_gates[service_id] = gate
        return gate

    def _fail_service_waiters(self, service_id: str, exc: BaseException) -> None:
        gate = self._call_gates.get(service_id)
        if gate is not None:
            gate.fail_waiters(exc)

    def configure_service_policy(self, definition: McpServiceDefinition) -> None:
        """同步更新单服务的并发配额与生命周期策略。"""
        gate = self._call_gates.get(definition.service_id)
        if gate is None:
            self._call_gates[definition.service_id] = _ServiceCallGate(
                service_id=definition.service_id,
                limit=definition.effective_max_concurrent_calls,
                queue_timeout_seconds=definition.effective_call_queue_timeout_seconds,
            )
        else:
            gate.update_policy(
                limit=definition.effective_max_concurrent_calls,
                queue_timeout_seconds=definition.effective_call_queue_timeout_seconds,
                on_active_changed=self._refresh_call_peaks,
                on_queue_changed=self._refresh_queue_peaks,
            )
        conn = self._connections.get(definition.service_id)
        if conn is not None:
            conn.definition = definition
            conn.lifecycle_mode = definition.lifecycle_mode
            conn.idle_timeout_seconds = definition.idle_timeout_seconds
        else:
            state = self._runtime_states.get(definition.service_id)
            if state is not None and state.wake_task is not None and not state.wake_task.done():
                state.pending_policy = definition

    def needs_transport_reconnect(self, definition: McpServiceDefinition) -> bool:
        """判断当前已连接会话的传输配置指纹是否已过期（如修改了 command/url/env/headers）。"""
        conn = self._connections.get(definition.service_id)
        if conn is None or not conn.transport_fingerprint:
            return False
        return conn.transport_fingerprint != _transport_fingerprint(definition.transport)

    async def mark_idle(self, service_id: str) -> None:
        """标记服务进入按需休眠态（取消后台重连，但不破坏既有连接）。"""
        state = self._state(service_id)
        if (state.status == MCP_CONNECTION_STATUS_FAILED and state.reconnect_task is None
                and (state.next_retry_at or 0) > time.time()):
            return
        await self.cancel_reconnect(service_id)
        if self.is_connected(service_id) or state.lock.locked():
            return
        state.status = MCP_CONNECTION_STATUS_IDLE
        state.last_error = None
        state.retry_attempt = 0
        state.next_retry_at = None

    def capacity_snapshot(self) -> dict[str, int]:
        """返回纯低基数 MCP 并发与生命周期计数快照（零 service_id / 业务正文）。"""
        active_calls = sum(gate.in_flight for gate in self._call_gates.values())
        queued_calls = sum(len(gate.waiters) for gate in self._call_gates.values())
        idle_services = sum(
            1
            for sid, state in self._runtime_states.items()
            if state.status == MCP_CONNECTION_STATUS_IDLE and sid not in self._connections
        )
        return {
            "connected_services": len(self._connections),
            "idle_services": idle_services,
            "active_calls": active_calls,
            "peak_active_calls": self._peak_active_calls,
            "queued_calls": queued_calls,
            "peak_queued_calls": self._peak_queued_calls,
            "rejected_queue_full": self._rejected_queue_full,
            "rejected_queue_timeout": self._rejected_queue_timeout,
            "idle_reaped_total": self._idle_reaped_total,
            "ping_ok_total": self._ping_ok_total,
            "ping_failed_total": self._ping_failed_total,
            "list_changed_notifications_total": self._list_changed_notifications_total,
        }

    # ── 连接管理 ──

    async def connect(self, definition: McpServiceDefinition) -> McpServiceCapabilities:
        """按配置建立连接并完成 initialize 握手。

        如果已有连接则直接返回缓存的能力信息。

        Args:
            definition: MCP 服务配置定义。

        Returns:
            协商后的服务能力信息。

        Raises:
            ConnectionError: 连接或初始化失败。
        """
        self.configure_service_policy(definition)
        sid = definition.service_id
        if definition.lifecycle_mode != MCP_LIFECYCLE_MODE_ON_DEMAND or self.is_connected(sid):
            return await self._connect(definition, status=MCP_CONNECTION_STATUS_CONNECTING)

        # 在同一事件循环内先发布任务再让出控制权。仅共享握手，业务调用仍独立排队。
        state = self._state(sid)
        task = state.wake_task
        if task is None or task.done():
            if state.status == MCP_CONNECTION_STATUS_FAILED and (state.next_retry_at or 0) > time.time():
                raise ConnectionError(state.last_error or f"MCP 服务 '{sid}' 处于冷却期")
            state.pending_policy = definition
            task = self._tasks.create_task(
                self._connect(definition, status=MCP_CONNECTION_STATUS_CONNECTING),
                task_name=f"mcp-wake-{sid}", owner_type="mcp_session_manager",
                owner_id=sid, task_class="on_demand_wake",
                diagnostic_context={"service_id": sid},
            )
            state.wake_task = task

            def clear_wake(done: asyncio.Task[McpServiceCapabilities]) -> None:
                if state.wake_task is done:
                    state.wake_task = None
                    state.pending_policy = None
                if not done.cancelled():
                    done.exception()  # 所有等待者已取消时，也要收取异常。

            task.add_done_callback(clear_wake)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if caller is not None and caller.cancelling():
                raise
            raise ConnectionError(f"MCP 服务 '{sid}' 的唤醒已停止") from None

    async def _stop_wake(self, service_id: str) -> None:
        task = self._state(service_id).wake_task
        if task is None or task.done():
            return
        self._tasks.cancel(task, message="mcp wake stopped", diagnostic_context={"service_id": service_id})
        await asyncio.gather(task, return_exceptions=True)

    async def disconnect(self, service_id: str) -> None:
        """断开指定服务的连接。"""
        await self.cancel_reconnect(service_id)
        await self._stop_wake(service_id)
        self._fail_service_waiters(service_id, ConnectionError(f"MCP 服务 '{service_id}' 已断开连接"))
        state = self._state(service_id)
        async with state.lock:
            await self._close_connection(service_id)
            state.status = MCP_CONNECTION_STATUS_DISCONNECTED
            state.last_error = None
            state.next_retry_at = None
            state.last_disconnected_at = time.time()

    async def disconnect_all(self) -> None:
        """断开所有连接并停止维护循环（应用关闭时调用）。"""
        await self.stop_maintenance_loops()
        service_ids = sorted(self._connections.keys() | self._runtime_states.keys())
        results = await asyncio.gather(
            *(self.disconnect(service_id) for service_id in service_ids), return_exceptions=True,
        )
        cancelled: asyncio.CancelledError | None = None
        for service_id, result in zip(service_ids, results):
            if isinstance(result, asyncio.CancelledError):
                cancelled = result
            elif isinstance(result, BaseException):
                logger.warning("MCP disconnect failed: service_id=%s error_type=%s", service_id, type(result).__name__)
        if cancelled is not None:
            raise cancelled

    async def mark_disabled(self, service_id: str) -> None:
        """标记服务禁用并停止重连。"""
        await self.cancel_reconnect(service_id)
        await self._stop_wake(service_id)
        self._fail_service_waiters(service_id, ValueError(f"MCP 服务 '{service_id}' 已禁用"))
        state = self._state(service_id)
        async with state.lock:
            await self._close_connection(service_id)
            state.status = MCP_CONNECTION_STATUS_DISABLED
            state.last_error = None
            state.next_retry_at = None
            state.last_disconnected_at = time.time()

    async def mark_connection_lost(self, service_id: str, error: str) -> None:
        """标记已连接服务异常断连。"""
        self._fail_service_waiters(service_id, ConnectionError(error))
        state = self._state(service_id)
        async with state.lock:
            await self._close_connection(service_id)
            self._record_failure(state, error)

    def mark_connection_lost_nowait(self, service_id: str, error: str) -> None:
        """在热路径中标记连接异常，不等待 owner task 清理完成。"""
        self._fail_service_waiters(service_id, ConnectionError(error))
        state = self._state(service_id)
        conn = self._connections.pop(service_id, None)
        if conn is None and state.status == MCP_CONNECTION_STATUS_FAILED:
            return  # Already evicted and counted; preserve the original backoff.
        self._record_failure(state, error)
        if conn is None:
            return
        self._tasks.create_task(
            self._stop_owner_task(
                conn.owner_task,
                conn.close_event,
                service_id=service_id,
                operation="mcp.protocol_failure.background_cleanup",
            ),
            task_name=f"mcp-connection-cleanup-{service_id}",
            owner_type="mcp_session_manager",
            owner_id=service_id,
            task_class="connection_cleanup",
            diagnostic_context={
                "service_id": service_id,
                "phase": "protocol_failure.cleanup_scheduled",
                "reason": "connection_lost",
                "error": error,
            },
        )

    def schedule_reconnect(self, definition: McpServiceDefinition) -> None:
        """为服务调度后台指数退避重连。"""
        state = self._state(definition.service_id)
        if not definition.enabled:
            state.status = MCP_CONNECTION_STATUS_DISABLED
            return
        if definition.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND or self.is_connected(definition.service_id):
            return
        if state.reconnect_task is not None and not state.reconnect_task.done():
            return
        state.reconnect_task = self._tasks.create_task(
            self._reconnect_loop(definition),
            task_name=f"mcp-reconnect-loop-{definition.service_id}",
            owner_type="mcp_session_manager",
            owner_id=definition.service_id,
            task_class="reconnect_loop",
            diagnostic_context={
                "service_id": definition.service_id,
                "transport_type": _transport_type_name(definition),
                "retry_attempt": state.retry_attempt,
            },
        )

    def get_reconnect_backoff_reason(self, service_id: str) -> str | None:
        """若服务当前未连接且正处于建立连接中、排队等待或指数退避冷却期，返回延后主动刷新的原因。"""
        if self.is_connected(service_id):
            return None
        state = self._runtime_states.get(service_id)
        if state is None:
            return None
        if state.lock.locked():
            return state.last_error or f"MCP 服务 '{service_id}' 正在建立连接中"
        now = time.time()
        if state.retry_attempt > 0 and state.next_retry_at is not None and now < state.next_retry_at:
            remaining = max(state.next_retry_at - now, 0.0)
            return state.last_error or f"MCP 服务 '{service_id}' 处于重连退避冷却期（剩余 {remaining:.1f}s）"
        if state.reconnect_task is not None and not state.reconnect_task.done():
            return state.last_error or f"MCP 服务 '{service_id}' 后台连接已排队或正在建立中"
        return None

    async def reconnect_now(self, definition: McpServiceDefinition) -> McpServiceCapabilities:
        """立即执行一次手动重连。"""
        await self.disconnect(definition.service_id)
        state = self._state(definition.service_id)
        state.retry_attempt = 0
        state.next_retry_at = None
        return await self._connect(definition, status=MCP_CONNECTION_STATUS_CONNECTING)

    async def cancel_reconnect(self, service_id: str) -> None:
        """取消服务后台重连任务。"""
        state = self._state(service_id)
        task = state.reconnect_task
        if task is not None and not task.done():
            self._tasks.cancel(
                task,
                message="mcp reconnect cancelled",
                diagnostic_context={"service_id": service_id, "phase": "cancel_reconnect"},
            )
            with suppress(Exception, asyncio.CancelledError):
                await task
        state.reconnect_task = None
        state.next_retry_at = None

    def is_connected(self, service_id: str) -> bool:
        """是否已连接。"""
        return service_id in self._connections

    def connected_service_ids(self) -> list[str]:
        """返回当前所有已连接的 service_id 列表。"""
        return list(self._connections.keys())

    def known_service_ids(self) -> list[str]:
        return list(set(self._connections.keys()) | set(self._runtime_states.keys()))

    def get_capabilities(self, service_id: str) -> McpServiceCapabilities | None:
        """获取已连接服务的缓存能力信息。"""
        conn = self._connections.get(service_id)
        return conn.capabilities if conn else None

    def connection_generation(self, service_id: str) -> int:
        """Return the local lifecycle generation for correlating tool failures."""
        return self._state(service_id).generation

    def get_connection_status(self, service_id: str) -> McpConnectionStatus:
        """获取 MCP 服务连接运行态。"""
        state = self._state(service_id)
        return McpConnectionStatus(
            service_id=service_id,
            status=state.status,
            connected=self.is_connected(service_id),
            last_error=state.last_error,
            retry_attempt=state.retry_attempt,
            next_retry_at=state.next_retry_at,
            last_connected_at=state.last_connected_at,
            last_disconnected_at=state.last_disconnected_at,
        )

    # ── 协议操作 ──

    async def list_tools(self, service_id: str) -> list[McpToolSummary]:
        """列出指定服务的所有工具（名称 + 描述）。

        自动处理分页（nextCursor）。
        """
        return [
            McpToolSummary(name=item.name, description=item.description)
            for item in await self.list_tool_infos(service_id)
        ]

    async def get_tool_detail(
        self, service_id: str, tool_names: list[str]
    ) -> list[McpToolInfo]:
        """批量获取指定工具的完整信息（含 inputSchema）。

        从 list_tools 结果中筛选匹配的工具。
        """
        name_set = set(tool_names)
        return [item for item in await self.list_tool_infos(service_id) if item.name in name_set]

    async def list_tool_infos(self, service_id: str) -> list[McpToolInfo]:
        """Fetch names, descriptions and input schemas from the same pages."""
        session = self._get_session(service_id)
        tools: list[McpToolInfo] = []
        cursor: str | None = None
        while True:
            page = await session.list_tools(cursor=cursor)
            tools.extend(
                McpToolInfo(name=tool.name, description=tool.description, input_schema=tool.inputSchema)
                for tool in page.tools
            )
            cursor = page.nextCursor
            if not cursor:
                return tools

    async def call_tool(
        self,
        service_id: str,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        definition: McpServiceDefinition | None = None,
    ) -> McpToolResult:
        """执行 MCP 工具（受单服务并发闸门保护并记录活跃时间）。

        解析 CallToolResult，提取文本内容和结构化内容。
        """
        if definition is not None:
            self.configure_service_policy(definition)
        # 校验当前存在连接，避免未连接服务占队列；拿到槽位后还会再取一次连接
        self._get_session(service_id)
        gate = self._get_call_gate(service_id)

        def _inc_queue_full() -> None:
            self._rejected_queue_full += 1

        def _inc_queue_timeout() -> None:
            self._rejected_queue_timeout += 1

        await gate.acquire(
            observe_metrics=self._observe_host_metrics,
            on_active_changed=self._refresh_call_peaks,
            on_queue_changed=self._refresh_queue_peaks,
            on_rejected_full=_inc_queue_full,
            on_rejected_timeout=_inc_queue_timeout,
        )
        try:
            conn = self._connections.get(service_id)
            if conn is None:
                raise ConnectionError(f"MCP 服务 '{service_id}' 未连接")
            conn.last_activity_at = time.monotonic()
            session = conn.session
            generation = self.connection_generation(service_id)
            with observe_stage(ResourceStage.MCP_CALL_EXEC, enabled=self._observe_host_metrics):
                call_task = self._tasks.create_task(
                    session.call_tool(tool_name, arguments),
                    task_name=f"mcp-call-tool-{service_id}-{tool_name}",
                    owner_type="mcp_session_manager",
                    owner_id=service_id,
                    task_class="protocol_call",
                    diagnostic_context={
                        "service_id": service_id,
                        "tool_name": tool_name,
                        "phase": "protocol_call.started",
                        "timeout_seconds": _MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS,
                    },
                )
                try:
                    done, _pending = await asyncio.wait(
                        {call_task}, timeout=_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS
                    )
                except asyncio.CancelledError:
                    # asyncio.wait does not cancel its children when the caller leaves.
                    self._tasks.cancel(call_task, message="mcp tool caller cancelled")
                    raise
                if call_task not in done:
                    self._tasks.cancel(
                        call_task,
                        message="mcp tool call timeout",
                        diagnostic_context={
                            "service_id": service_id,
                            "tool_name": tool_name,
                            "phase": "protocol_call.timeout",
                            "timeout_seconds": _MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS,
                        },
                    )
                    detail = f"MCP 服务 '{service_id}' 工具 '{tool_name}' 执行超时：超过 {_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS}s 未返回"
                    if self.connection_generation(service_id) == generation:
                        self.mark_connection_lost_nowait(service_id, detail)
                    raise TimeoutError(detail)
                try:
                    result = call_task.result()
                except asyncio.CancelledError as exc:
                    # The caller's cancellation is handled at asyncio.wait above. Here
                    # the SDK task itself ended without yielding a protocol result.
                    raise ConnectionError(f"MCP 服务 '{service_id}' 工具 '{tool_name}' 的协议调用被中断") from exc

            # 拼接所有 TextContent
            text_parts: list[str] = []
            content_blocks: list[dict[str, Any]] = []
            for content in result.content:
                content_blocks.append(_dump_mcp_content_block(content))
                if isinstance(content, types.TextContent):
                    text_parts.append(content.text)

            return McpToolResult(
                content="\n".join(text_parts),
                content_blocks=tuple(content_blocks),
                structured_content=result.structuredContent,
                is_error=result.isError,
            )
        finally:
            active_conn = self._connections.get(service_id)
            if active_conn is not None and hasattr(active_conn, "last_activity_at"):
                active_conn.last_activity_at = time.monotonic()
            gate.release(on_active_changed=self._refresh_call_peaks)

    async def list_resources(self, service_id: str) -> list[McpResourceInfo]:
        """列出指定服务的所有资源。

        自动处理分页（nextCursor）。
        """
        session = self._get_session(service_id)
        all_resources: list[McpResourceInfo] = []
        cursor: str | None = None

        while True:
            result = await session.list_resources(cursor=cursor)
            for res in result.resources:
                all_resources.append(
                    McpResourceInfo(
                        uri=str(res.uri),
                        name=res.name,
                        description=res.description,
                        mime_type=res.mimeType,
                    )
                )
            if result.nextCursor:
                cursor = result.nextCursor
            else:
                break

        return all_resources

    async def read_resource(self, service_id: str, uri: str) -> McpResourceContent:
        """读取指定资源内容。"""
        from pydantic import AnyUrl

        session = self._get_session(service_id)
        conn = self._connections.get(service_id)
        if conn is not None:
            conn.active_resource_reads += 1
            conn.last_activity_at = time.monotonic()
        try:
            result = await session.read_resource(AnyUrl(uri))
        finally:
            if conn is not None:
                conn.active_resource_reads = max(0, conn.active_resource_reads - 1)
                conn.last_activity_at = time.monotonic()

        # 取第一个内容项
        if not result.contents:
            return McpResourceContent(uri=uri)

        first = result.contents[0]

        # TextResourceContents 有 text 属性，BlobResourceContents 有 blob 属性
        text = getattr(first, "text", None)
        blob = getattr(first, "blob", None)

        return McpResourceContent(
            uri=str(first.uri),
            mime_type=first.mimeType,
            text=text,
            blob=blob,
        )

    # ── 内部方法 ──

    def _get_session(self, service_id: str) -> ClientSession:
        """获取已连接的 ClientSession。

        Raises:
            ConnectionError: 服务未连接。
        """
        conn = self._connections.get(service_id)
        if conn is None:
            raise ConnectionError(f"MCP 服务 '{service_id}' 未连接")
        return conn.session

    def _state(self, service_id: str) -> _ConnectionRuntimeState:
        return self._runtime_states.setdefault(service_id, _ConnectionRuntimeState())

    async def _connect(
        self,
        definition: McpServiceDefinition,
        *,
        status: str,
    ) -> McpServiceCapabilities:
        service_id = definition.service_id
        operation = "mcp.connect"
        task_name = _current_task_name()
        transport_type = _transport_type_name(definition)
        connect_started_at = time.perf_counter()
        state = self._state(service_id)
        lock_wait_started_at = time.perf_counter()
        try:
            await state.lock.acquire()
        except asyncio.CancelledError:
            _log_mcp_phase(
                logging.WARNING,
                "MCP connect state lock wait cancelled",
                service_id=service_id,
                operation=operation,
                phase="state.lock.cancelled",
                task_name=task_name,
                duration_ms=_duration_ms_since(lock_wait_started_at),
                status=status,
                transport_type=transport_type,
                error_type="CancelledError",
            )
            raise
        lock_wait_ms = _duration_ms_since(lock_wait_started_at)
        _log_mcp_phase(
            _slow_or_debug(lock_wait_ms),
            "MCP connect state lock acquired",
            service_id=service_id,
            operation=operation,
            phase="state.lock.acquired",
            task_name=task_name,
            duration_ms=lock_wait_ms,
            status=status,
            transport_type=transport_type,
        )
        try:
            if service_id in self._connections:
                state.status = MCP_CONNECTION_STATUS_CONNECTED
                state.last_error = None
                state.next_retry_at = None
                _log_mcp_phase(
                    logging.DEBUG,
                    "MCP connect reused existing connection",
                    service_id=service_id,
                    operation=operation,
                    phase="connection.reused",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(connect_started_at),
                    status=state.status,
                    transport_type=transport_type,
                )
                return self._connections[service_id].capabilities

            state.generation += 1
            state.status = status
            state.last_error = None
            state.next_retry_at = None
            close_event = asyncio.Event()
            ready_future: asyncio.Future[tuple[ClientSession, McpServiceCapabilities]] = (
                asyncio.get_running_loop().create_future()
            )
            owner_task_created_at = time.perf_counter()
            owner_task = self._tasks.create_task(
                self._connection_owner(
                    definition,
                    close_event,
                    ready_future,
                    owner_task_created_at=owner_task_created_at,
                ),
                task_name=f"mcp-connection-owner-{service_id}",
                owner_type="mcp_session_manager",
                owner_id=service_id,
                task_class="connection_owner",
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "status": state.status,
                    "phase": "owner_task.created",
                },
            )
            owner_task_id = self._tasks.task_id_for(owner_task)
            self._tasks.mark_progress(
                owner_task,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "status": state.status,
                    "phase": "owner_task.created",
                    "task_id": owner_task_id,
                    "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                },
            )
            _log_mcp_phase(
                logging.DEBUG,
                "MCP connect owner task created",
                service_id=service_id,
                operation=operation,
                phase="owner_task.created",
                task_name=task_name,
                duration_ms=0,
                timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                status=state.status,
                transport_type=transport_type,
                owner_task_name=owner_task.get_name(),
            )

            try:
                ready_wait_started_at = time.perf_counter()
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "ready_future.waiting",
                        "task_id": owner_task_id,
                        "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                    },
                )
                with observe_stage(ResourceStage.MCP_CONNECT, enabled=self._observe_host_metrics):
                    try:
                        session, capabilities = await asyncio.wait_for(
                            asyncio.shield(ready_future),
                            timeout=_MCP_CONNECT_TIMEOUT_SECONDS,
                        )
                    except TimeoutError:
                        if ready_future.done() and not ready_future.cancelled() and ready_future.exception() is None:
                            session, capabilities = ready_future.result()
                        else:
                            raise
                ready_wait_ms = _duration_ms_since(ready_wait_started_at)
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "ready_future.completed",
                        "task_id": owner_task_id,
                        "duration_ms": ready_wait_ms,
                        "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                    },
                )
                _log_mcp_phase(
                    _slow_or_debug(ready_wait_ms),
                    "MCP connect ready future completed",
                    service_id=service_id,
                    operation=operation,
                    phase="ready_future.completed",
                    task_name=task_name,
                    duration_ms=ready_wait_ms,
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                )
                self._connections[service_id] = _ManagedConnection(
                    session=session,
                    capabilities=capabilities,
                    close_event=close_event,
                    owner_task=owner_task,
                    definition=definition,
                    transport_fingerprint=_transport_fingerprint(definition.transport),
                    lifecycle_mode=definition.lifecycle_mode,
                    idle_timeout_seconds=definition.idle_timeout_seconds,
                    last_activity_at=time.monotonic(),
                )
                self.configure_service_policy(state.pending_policy or definition)
                state.status = MCP_CONNECTION_STATUS_CONNECTED
                state.last_error = None
                state.retry_attempt = 0
                state.next_retry_at = None
                state.last_connected_at = time.time()
                self._notify_connected_listeners(service_id)
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "connection.connected",
                        "task_id": owner_task_id,
                        "duration_ms": _duration_ms_since(connect_started_at),
                    },
                )
                _log_mcp_phase(
                    logging.INFO,
                    "MCP service connected",
                    service_id=service_id,
                    operation=operation,
                    phase="connection.connected",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(connect_started_at),
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                )
                logger.info(
                    "已连接 MCP 服务: %s (%s v%s)",
                    service_id,
                    capabilities.server_name,
                    capabilities.server_version,
                )
                return capabilities
            except TimeoutError as e:
                ready_wait_ms = _duration_ms_since(ready_wait_started_at)
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "ready_future.timeout",
                        "reason": "ready_future_timeout",
                        "task_id": owner_task_id,
                        "duration_ms": ready_wait_ms,
                        "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                        "error_type": "TimeoutError",
                    },
                )
                _log_mcp_phase(
                    logging.ERROR,
                    "MCP connect ready future timed out",
                    service_id=service_id,
                    operation=operation,
                    phase="ready_future.timeout",
                    task_name=task_name,
                    duration_ms=ready_wait_ms,
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                    error_type="TimeoutError",
                    error=f"ready_future did not complete within {_MCP_CONNECT_TIMEOUT_SECONDS}s",
                )
                ready_future.cancel()
                cleanup_started_at = time.perf_counter()
                await self._stop_owner_task(
                    owner_task,
                    close_event,
                    service_id=service_id,
                    operation="mcp.connect.timeout_cleanup",
                )
                cleanup_ms = _duration_ms_since(cleanup_started_at)
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "timeout_cleanup.completed",
                        "reason": "ready_future_timeout",
                        "task_id": owner_task_id,
                        "duration_ms": cleanup_ms,
                    },
                )
                _log_mcp_phase(
                    _slow_or_debug(cleanup_ms),
                    "MCP connect timeout cleanup completed",
                    service_id=service_id,
                    operation=operation,
                    phase="timeout_cleanup.completed",
                    task_name=task_name,
                    duration_ms=cleanup_ms,
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                )
                error = f"连接 MCP 服务 '{service_id}' 超时"
                self._record_failure(state, error)
                raise ConnectionError(error) from e
            except asyncio.CancelledError as e:
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "ready_future.cancelled",
                        "reason": "connect_cancelled",
                        "task_id": owner_task_id,
                        "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                        "error_type": "CancelledError",
                    },
                )
                _log_mcp_phase(
                    logging.WARNING,
                    "MCP connect cancelled while waiting for readiness",
                    service_id=service_id,
                    operation=operation,
                    phase="ready_future.cancelled",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(connect_started_at),
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                    error_type="CancelledError",
                )
                ready_future.cancel()
                await self._stop_owner_task(
                    owner_task,
                    close_event,
                    service_id=service_id,
                    operation="mcp.connect.cancel_cleanup",
                )
                current_task = asyncio.current_task()
                if current_task is not None and current_task.cancelling():
                    raise
                error = f"连接 MCP 服务 '{service_id}' 失败: {e}"
                self._record_failure(state, error)
                raise ConnectionError(error) from e
            except Exception as e:
                self._tasks.mark_progress(
                    owner_task,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "status": state.status,
                        "phase": "ready_future.exception",
                        "reason": "connect_exception",
                        "task_id": owner_task_id,
                        "timeout_seconds": _MCP_CONNECT_TIMEOUT_SECONDS,
                        "error_type": e.__class__.__name__,
                    },
                )
                _log_mcp_phase(
                    logging.ERROR,
                    "MCP connect failed before readiness",
                    service_id=service_id,
                    operation=operation,
                    phase="ready_future.exception",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(connect_started_at),
                    timeout_seconds=_MCP_CONNECT_TIMEOUT_SECONDS,
                    status=state.status,
                    transport_type=transport_type,
                    owner_task_name=owner_task.get_name(),
                    error_type=e.__class__.__name__,
                    error=str(e),
                )
                await self._stop_owner_task(
                    owner_task,
                    close_event,
                    service_id=service_id,
                    operation="mcp.connect.exception_cleanup",
                )
                error = f"连接 MCP 服务 '{service_id}' 失败: {e}"
                self._record_failure(state, error)
                raise ConnectionError(error) from e
        finally:
            state.lock.release()

    async def _close_connection(self, service_id: str) -> None:
        self._state(service_id).generation += 1
        conn = self._connections.pop(service_id, None)
        if conn is None:
            return
        await self._stop_owner_task(
            conn.owner_task,
            conn.close_event,
            service_id=service_id,
            operation="mcp.disconnect",
        )
        logger.info("已断开 MCP 服务: %s", service_id)

    async def _connection_owner(
        self,
        definition: McpServiceDefinition,
        close_event: asyncio.Event,
        ready_future: asyncio.Future[tuple[ClientSession, McpServiceCapabilities]],
        *,
        owner_task_created_at: float,
    ) -> None:
        service_id = definition.service_id
        operation = "mcp.connection_owner"
        task_name = _current_task_name()
        transport_type = _transport_type_name(definition)
        owner_started_at = time.perf_counter()
        start_delay_ms = int((owner_started_at - owner_task_created_at) * 1000)
        owner_task = asyncio.current_task()
        owner_task_id = self._tasks.task_id_for(owner_task) if owner_task is not None else None
        owner_task_or_id = owner_task or f"mcp-connection-owner-{service_id}"
        self._tasks.mark_progress(
            owner_task_or_id,
            diagnostic_context={
                "service_id": service_id,
                "transport_type": transport_type,
                "phase": "owner_task.started",
                "task_id": owner_task_id,
                "duration_ms": start_delay_ms,
            },
        )
        _log_mcp_phase(
            _slow_or_debug(start_delay_ms),
            "MCP connection owner task started",
            service_id=service_id,
            operation=operation,
            phase="owner_task.started",
            task_name=task_name,
            duration_ms=start_delay_ms,
            transport_type=transport_type,
            owner_task_name=task_name,
        )
        exit_stack = AsyncExitStack()
        try:
            exit_stack_entered_at = time.perf_counter()
            await exit_stack.__aenter__()
            _log_mcp_phase(
                _slow_or_debug(_duration_ms_since(exit_stack_entered_at)),
                "MCP connection owner exit stack entered",
                service_id=service_id,
                operation=operation,
                phase="exit_stack.entered",
                task_name=task_name,
                duration_ms=_duration_ms_since(exit_stack_entered_at),
                transport_type=transport_type,
                owner_task_name=task_name,
            )
            create_session_started_at = time.perf_counter()
            session = await self._create_session(definition, exit_stack)
            create_session_ms = _duration_ms_since(create_session_started_at)
            _log_mcp_phase(
                _slow_or_debug(create_session_ms),
                "MCP connection owner create session completed",
                service_id=service_id,
                operation=operation,
                phase="create_session.completed",
                task_name=task_name,
                duration_ms=create_session_ms,
                transport_type=transport_type,
                owner_task_name=task_name,
            )
            initialize_started_at = time.perf_counter()
            _log_mcp_phase(
                logging.DEBUG,
                "MCP session initialize started",
                service_id=service_id,
                operation=operation,
                phase="session.initialize.started",
                task_name=task_name,
                duration_ms=0,
                transport_type=transport_type,
                owner_task_name=task_name,
            )
            init_result = await session.initialize()
            initialize_ms = _duration_ms_since(initialize_started_at)
            _log_mcp_phase(
                _slow_or_debug(initialize_ms),
                "MCP session initialize completed",
                service_id=service_id,
                operation=operation,
                phase="session.initialize.completed",
                task_name=task_name,
                duration_ms=initialize_ms,
                transport_type=transport_type,
                owner_task_name=task_name,
            )
            capabilities = self._extract_capabilities(init_result)
            if not ready_future.done():
                ready_future.set_result((session, capabilities))
                self._tasks.mark_progress(
                    owner_task_or_id,
                    diagnostic_context={
                        "service_id": service_id,
                        "transport_type": transport_type,
                        "phase": "ready_future.set_result",
                        "task_id": owner_task_id,
                    },
                )
                _log_mcp_phase(
                    logging.DEBUG,
                    "MCP ready future set result",
                    service_id=service_id,
                    operation=operation,
                    phase="ready_future.set_result",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(owner_started_at),
                    transport_type=transport_type,
                    owner_task_name=task_name,
                )
            close_wait_started_at = time.perf_counter()
            self._tasks.mark_progress(
                owner_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "close_event.waiting",
                    "task_id": owner_task_id,
                },
            )
            await close_event.wait()
            self._tasks.mark_progress(
                owner_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "close_event.received",
                    "reason": "close_event_received",
                    "task_id": owner_task_id,
                    "duration_ms": _duration_ms_since(close_wait_started_at),
                },
            )
            _log_mcp_phase(
                _slow_or_debug(_duration_ms_since(close_wait_started_at)),
                "MCP connection owner close event received",
                service_id=service_id,
                operation=operation,
                phase="close_event.received",
                task_name=task_name,
                duration_ms=_duration_ms_since(close_wait_started_at),
                transport_type=transport_type,
                owner_task_name=task_name,
            )
        except asyncio.CancelledError as e:
            self._tasks.mark_progress(
                owner_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "owner_task.cancelled",
                    "reason": "owner_cancelled",
                    "task_id": owner_task_id,
                    "duration_ms": _duration_ms_since(owner_started_at),
                    "error_type": "CancelledError",
                },
            )
            _log_mcp_phase(
                logging.WARNING,
                "MCP connection owner cancelled",
                service_id=service_id,
                operation=operation,
                phase="owner_task.cancelled",
                task_name=task_name,
                duration_ms=_duration_ms_since(owner_started_at),
                transport_type=transport_type,
                owner_task_name=task_name,
                error_type="CancelledError",
            )
            if not ready_future.done():
                ready_future.set_exception(ConnectionError(f"连接 MCP 服务 '{service_id}' 初始化被取消"))
            raise
        except Exception as e:
            self._tasks.mark_progress(
                owner_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "owner_task.exception",
                    "reason": "owner_exception",
                    "task_id": owner_task_id,
                    "duration_ms": _duration_ms_since(owner_started_at),
                    "error_type": e.__class__.__name__,
                },
            )
            _log_mcp_phase(
                logging.WARNING,
                "MCP connection owner failed",
                service_id=service_id,
                operation=operation,
                phase="owner_task.exception",
                task_name=task_name,
                duration_ms=_duration_ms_since(owner_started_at),
                transport_type=transport_type,
                owner_task_name=task_name,
                error_type=e.__class__.__name__,
                error=str(e),
            )
            if not ready_future.done():
                ready_future.set_exception(e)
            else:
                logger.warning(
                    "MCP 服务连接 owner 异常退出: service_id=%s error_type=%s",
                    service_id,
                    e.__class__.__name__,
                )
        finally:
            cleanup_started_at = time.perf_counter()
            await self._close_exit_stack(exit_stack, service_id=service_id, operation=operation)
            self._tasks.mark_progress(
                owner_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "owner_task.cleanup.completed",
                    "reason": "exit_stack_closed",
                    "task_id": owner_task_id,
                    "duration_ms": _duration_ms_since(cleanup_started_at),
                },
            )
            current_task = asyncio.current_task()
            conn = self._connections.get(service_id)
            if conn is not None and conn.owner_task is current_task:
                self._connections.pop(service_id, None)

    async def _stop_owner_task(
        self,
        owner_task: asyncio.Task,
        close_event: asyncio.Event,
        *,
        service_id: str | None = None,
        operation: str = "mcp.stop_owner_task",
    ) -> None:
        actual_service_id = service_id or "unknown"
        task_name = _current_task_name()
        owner_task_id = self._tasks.task_id_for(owner_task)
        stop_started_at = time.perf_counter()
        close_event.set()
        _log_mcp_phase(
            logging.DEBUG,
            "MCP owner task stop requested",
            service_id=actual_service_id,
            operation=operation,
            phase="owner_task.close_event_set",
            task_name=task_name,
            duration_ms=0,
            timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
            owner_task_name=owner_task.get_name(),
        )
        if owner_task is asyncio.current_task():
            _log_mcp_phase(
                logging.DEBUG,
                "MCP owner task stop skipped for current task",
                service_id=actual_service_id,
                operation=operation,
                phase="owner_task.current_task_skip",
                task_name=task_name,
                duration_ms=_duration_ms_since(stop_started_at),
                timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                owner_task_name=owner_task.get_name(),
            )
            return
        first_wait_started_at = time.perf_counter()
        try:
            await asyncio.wait_for(
                asyncio.shield(owner_task),
                timeout=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
            )
            first_wait_ms = _duration_ms_since(first_wait_started_at)
            _log_mcp_phase(
                _slow_or_debug(first_wait_ms),
                "MCP owner task stopped after close event",
                service_id=actual_service_id,
                operation=operation,
                phase="owner_task.first_wait.completed",
                task_name=task_name,
                duration_ms=first_wait_ms,
                timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                owner_task_name=owner_task.get_name(),
            )
        except TimeoutError:
            first_wait_ms = _duration_ms_since(first_wait_started_at)
            _log_mcp_phase(
                logging.WARNING,
                "MCP owner task did not stop after close event, cancelling",
                service_id=actual_service_id,
                operation=operation,
                phase="owner_task.first_wait.timeout",
                task_name=task_name,
                duration_ms=first_wait_ms,
                timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                owner_task_name=owner_task.get_name(),
                error_type="TimeoutError",
            )
            self._tasks.cancel(
                owner_task,
                message="mcp owner task stop timeout",
                diagnostic_context={
                    "service_id": actual_service_id,
                    "phase": "owner_task.first_wait.timeout",
                    "reason": "owner_stop_timeout",
                    "task_id": owner_task_id,
                    "timeout_seconds": _MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                },
            )
            cancel_wait_started_at = time.perf_counter()
            try:
                await asyncio.wait_for(
                    asyncio.shield(owner_task),
                    timeout=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                )
                cancel_wait_ms = _duration_ms_since(cancel_wait_started_at)
                _log_mcp_phase(
                    _slow_or_debug(cancel_wait_ms),
                    "MCP owner task cancel wait completed",
                    service_id=actual_service_id,
                    operation=operation,
                    phase="owner_task.cancel_wait.completed",
                    task_name=task_name,
                    duration_ms=cancel_wait_ms,
                    timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                    owner_task_name=owner_task.get_name(),
                )
            except TimeoutError:
                _log_mcp_phase(
                    logging.ERROR,
                    "MCP owner task cancel wait timed out",
                    service_id=actual_service_id,
                    operation=operation,
                    phase="owner_task.cancel_wait.timeout",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(cancel_wait_started_at),
                    timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                    owner_task_name=owner_task.get_name(),
                    error_type="TimeoutError",
                )
            except (Exception, asyncio.CancelledError) as exc:
                _log_mcp_phase(
                    logging.DEBUG,
                    "MCP owner task cancel wait ended with exception",
                    service_id=actual_service_id,
                    operation=operation,
                    phase="owner_task.cancel_wait.exception",
                    task_name=task_name,
                    duration_ms=_duration_ms_since(cancel_wait_started_at),
                    timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                    owner_task_name=owner_task.get_name(),
                    error_type=exc.__class__.__name__,
                    error=str(exc),
                )
        except (Exception, asyncio.CancelledError) as exc:
            _log_mcp_phase(
                logging.DEBUG,
                "MCP owner task first wait ended with exception",
                service_id=actual_service_id,
                operation=operation,
                phase="owner_task.first_wait.exception",
                task_name=task_name,
                duration_ms=_duration_ms_since(first_wait_started_at),
                timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                owner_task_name=owner_task.get_name(),
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
        finally:
            total_ms = _duration_ms_since(stop_started_at)
            _log_mcp_phase(
                _slow_or_debug(total_ms),
                "MCP owner task stop sequence completed",
                service_id=actual_service_id,
                operation=operation,
                phase="owner_task.stop_sequence.completed",
                task_name=task_name,
                duration_ms=total_ms,
                timeout_seconds=_MCP_STOP_OWNER_TASK_TIMEOUT_SECONDS,
                owner_task_name=owner_task.get_name(),
            )

    async def _close_exit_stack(
        self,
        exit_stack: AsyncExitStack,
        *,
        service_id: str | None = None,
        operation: str = "mcp.connection_owner",
    ) -> None:
        actual_service_id = service_id or "unknown"
        task_name = _current_task_name()
        close_started_at = time.perf_counter()
        try:
            await exit_stack.__aexit__(None, None, None)
            close_ms = _duration_ms_since(close_started_at)
            _log_mcp_phase(
                _slow_or_debug(close_ms),
                "MCP exit stack close completed",
                service_id=actual_service_id,
                operation=operation,
                phase="exit_stack.close.completed",
                task_name=task_name,
                duration_ms=close_ms,
            )
        except (Exception, asyncio.CancelledError) as e:
            _log_mcp_phase(
                logging.WARNING,
                "MCP exit stack close failed",
                service_id=actual_service_id,
                operation=operation,
                phase="exit_stack.close.exception",
                task_name=task_name,
                duration_ms=_duration_ms_since(close_started_at),
                error_type=e.__class__.__name__,
                error=str(e),
            )

    def _record_failure(self, state: _ConnectionRuntimeState, error: str) -> None:
        state.status = MCP_CONNECTION_STATUS_FAILED
        state.last_error = error
        state.retry_attempt += 1
        state.last_disconnected_at = time.time()
        state.next_retry_at = state.last_disconnected_at + self._retry_delay(state.retry_attempt)

    def _retry_delay(self, retry_attempt: int) -> float:
        max_exponent = max(0, math.ceil(math.log2(_MCP_RECONNECT_MAX_DELAY_SECONDS / _MCP_RECONNECT_BASE_DELAY_SECONDS)))
        exponent = min(max(retry_attempt - 1, 0), max_exponent)
        return min(
            _MCP_RECONNECT_BASE_DELAY_SECONDS * (2 ** exponent),
            _MCP_RECONNECT_MAX_DELAY_SECONDS,
        )

    async def _reconnect_loop(self, definition: McpServiceDefinition) -> None:
        service_id = definition.service_id
        state = self._state(service_id)
        transport_type = _transport_type_name(definition)
        reconnect_task = asyncio.current_task()
        reconnect_task_id = self._tasks.task_id_for(reconnect_task) if reconnect_task is not None else None
        reconnect_task_or_id = reconnect_task or f"mcp-reconnect-loop-{service_id}"
        try:
            self._tasks.mark_progress(
                reconnect_task_or_id,
                diagnostic_context={
                    "service_id": service_id,
                    "transport_type": transport_type,
                    "phase": "reconnect_loop.started",
                    "task_id": reconnect_task_id,
                    "retry_attempt": state.retry_attempt,
                },
            )
            while definition.enabled and not self.is_connected(service_id):
                if state.retry_attempt > 0:
                    delay = self._retry_delay(state.retry_attempt)
                    state.next_retry_at = time.time() + delay
                    self._tasks.mark_progress(
                        reconnect_task_or_id,
                        diagnostic_context={
                            "service_id": service_id,
                            "transport_type": transport_type,
                            "phase": "reconnect_loop.sleeping",
                            "task_id": reconnect_task_id,
                            "retry_attempt": state.retry_attempt,
                            "reconnect_attempt": state.retry_attempt,
                            "delay_seconds": delay,
                        },
                    )
                    await asyncio.sleep(delay)
                try:
                    self._tasks.mark_progress(
                        reconnect_task_or_id,
                        diagnostic_context={
                            "service_id": service_id,
                            "transport_type": transport_type,
                            "phase": "reconnect_loop.waiting_slot",
                            "task_id": reconnect_task_id,
                            "retry_attempt": state.retry_attempt,
                            "reconnect_attempt": state.retry_attempt,
                        },
                    )
                    enabled_before_wait = definition.enabled
                    async with self._get_background_connect_semaphore():
                        if self.is_connected(service_id) or (enabled_before_wait and not definition.enabled):
                            return
                        self._tasks.mark_progress(
                            reconnect_task_or_id,
                            diagnostic_context={
                                "service_id": service_id,
                                "transport_type": transport_type,
                                "phase": "reconnect_loop.connecting",
                                "task_id": reconnect_task_id,
                                "retry_attempt": state.retry_attempt,
                                "reconnect_attempt": state.retry_attempt,
                            },
                        )
                        await self._connect(
                            definition,
                            status=MCP_CONNECTION_STATUS_RECONNECTING,
                        )
                    self._tasks.mark_progress(
                        reconnect_task_or_id,
                        diagnostic_context={
                            "service_id": service_id,
                            "transport_type": transport_type,
                            "phase": "reconnect_loop.connected",
                            "task_id": reconnect_task_id,
                            "retry_attempt": state.retry_attempt,
                        },
                    )
                    return
                except Exception as e:
                    self._tasks.mark_progress(
                        reconnect_task_or_id,
                        diagnostic_context={
                            "service_id": service_id,
                            "transport_type": transport_type,
                            "phase": "reconnect_loop.connect_failed",
                            "reason": "connect_exception",
                            "task_id": reconnect_task_id,
                            "retry_attempt": state.retry_attempt,
                            "reconnect_attempt": state.retry_attempt,
                            "error_type": e.__class__.__name__,
                        },
                    )
                    logger.warning(
                        "后台重连 MCP 服务失败: service_id=%s error_type=%s",
                        service_id,
                        e.__class__.__name__,
                    )
        finally:
            if state.reconnect_task is asyncio.current_task():
                state.reconnect_task = None

    async def _create_session(
        self, definition: McpServiceDefinition, exit_stack: AsyncExitStack
    ) -> ClientSession:
        """根据传输方式创建 ClientSession。

        使用 exit_stack 管理传输层和 session 的生命周期。
        """
        from agent_runtime.mcp.mcp_client.mcp_transport_config import (
            StdioTransportConfig,
            StreamableHttpTransportConfig,
        )

        service_id = definition.service_id
        operation = "mcp.create_session"
        task_name = _current_task_name()
        transport_type = _transport_type_name(definition)
        create_started_at = time.perf_counter()
        tc = definition.transport

        _log_mcp_phase(
            logging.DEBUG,
            "MCP create session started",
            service_id=service_id,
            operation=operation,
            phase="create_session.started",
            task_name=task_name,
            duration_ms=0,
            transport_type=transport_type,
        )
        try:
            transport_started_at = time.perf_counter()
            _log_mcp_phase(
                logging.DEBUG,
                "MCP transport context enter started",
                service_id=service_id,
                operation=operation,
                phase="transport.enter.started",
                task_name=task_name,
                duration_ms=0,
                transport_type=transport_type,
            )
            if isinstance(tc, StdioTransportConfig):
                params = StdioServerParameters(
                    command=tc.command,
                    args=tc.args,
                    env=tc.env if tc.env else None,
                )
                read_stream, write_stream = await exit_stack.enter_async_context(
                    stdio_client(params)
                )
            elif isinstance(tc, StreamableHttpTransportConfig):
                import httpx

                ssl_context = await get_shared_httpx_ssl_context(caller="mcp.session_manager")
                http_client = await exit_stack.enter_async_context(
                    httpx.AsyncClient(
                        follow_redirects=True,
                        headers=tc.headers if tc.headers else None,
                        timeout=httpx.Timeout(
                            connect=15.0,
                            read=_MCP_TOOL_CALL_BUSINESS_TIMEOUT_SECONDS,
                            write=30.0,
                            pool=30.0,
                        ),
                        verify=ssl_context,
                    )
                )
                read_stream, write_stream, _ = await exit_stack.enter_async_context(
                    streamable_http_client(
                        tc.url,
                        http_client=http_client,
                    )
                )
            else:
                raise ValueError(f"不支持的传输配置类型: {type(tc).__name__}")
            transport_ms = _duration_ms_since(transport_started_at)
            _log_mcp_phase(
                _slow_or_debug(transport_ms),
                "MCP transport context entered",
                service_id=service_id,
                operation=operation,
                phase="transport.enter.completed",
                task_name=task_name,
                duration_ms=transport_ms,
                transport_type=transport_type,
            )

            try:
                accepts_handler = "message_handler" in inspect.signature(ClientSession).parameters
            except (TypeError, ValueError):
                accepts_handler = True

            session_ctx = (
                ClientSession(
                    read_stream,
                    write_stream,
                    message_handler=self._make_message_handler(service_id),
                )
                if accepts_handler
                else ClientSession(read_stream, write_stream)
            )
            session_started_at = time.perf_counter()
            session = await exit_stack.enter_async_context(session_ctx)
            session_ms = _duration_ms_since(session_started_at)
            _log_mcp_phase(
                _slow_or_debug(session_ms),
                "MCP client session context entered",
                service_id=service_id,
                operation=operation,
                phase="client_session.enter.completed",
                task_name=task_name,
                duration_ms=session_ms,
                transport_type=transport_type,
            )
            _log_mcp_phase(
                _slow_or_debug(_duration_ms_since(create_started_at)),
                "MCP create session completed",
                service_id=service_id,
                operation=operation,
                phase="create_session.completed",
                task_name=task_name,
                duration_ms=_duration_ms_since(create_started_at),
                transport_type=transport_type,
            )
            return session
        except Exception as exc:
            _log_mcp_phase(
                logging.ERROR,
                "MCP create session failed",
                service_id=service_id,
                operation=operation,
                phase="create_session.exception",
                task_name=task_name,
                duration_ms=_duration_ms_since(create_started_at),
                transport_type=transport_type,
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
            raise

    @staticmethod
    def _extract_capabilities(init_result: types.InitializeResult) -> McpServiceCapabilities:
        """从 InitializeResult 提取能力信息。"""
        caps = init_result.capabilities
        info = init_result.serverInfo

        return McpServiceCapabilities(
            supports_tools=caps.tools is not None,
            supports_resources=caps.resources is not None,
            server_name=info.name if info else "",
            server_version=info.version if info else "",
            instructions=init_result.instructions,
            supports_tools_list_changed=bool(caps.tools is not None and getattr(caps.tools, "listChanged", False)),
            supports_resources_list_changed=bool(caps.resources is not None and getattr(caps.resources, "listChanged", False)),
        )

    # ── Push 通知、空闲回收与主动健康探活 ──

    def _make_message_handler(self, service_id: str):
        """构造非阻塞 MCP Server 推送消息处理器（严禁在回调内发起同步/网络 await）。"""
        async def _on_message(message: Any) -> None:
            try:
                if not isinstance(message, types.ServerNotification):
                    return
                root = getattr(message, "root", None)
                kind: str | None = None
                if isinstance(root, types.ToolListChangedNotification):
                    kind = "tools"
                elif isinstance(root, types.ResourceListChangedNotification):
                    kind = "resources"
                if kind is None:
                    return
                self._list_changed_notifications_total += 1
                for listener in tuple(self._metadata_change_listeners):
                    try:
                        listener(service_id, kind)
                    except Exception:
                        logger.exception(
                            "MCP 元数据变更监听回调失败: service_id=%s kind=%s",
                            service_id,
                            kind,
                        )
            except Exception:
                logger.exception("MCP message_handler 处理异常: service_id=%s", service_id)

        return _on_message

    def start_maintenance_loops(self) -> None:
        """幂等启动空闲连接回收器与主动健康探活器。"""
        if self._maintenance_stop_event is None or self._maintenance_stop_event.is_set():
            self._maintenance_stop_event = asyncio.Event()
        if self._idle_reaper_task is None or self._idle_reaper_task.done():
            self._idle_reaper_task = self._tasks.create_task(
                self._idle_reaper_loop(),
                task_name="mcp-idle-reaper",
                owner_type="mcp_session_manager",
                owner_id="global",
                task_class="idle_reaper",
                diagnostic_context={"interval_seconds": self._idle_reap_interval_seconds},
            )
        if self._health_prober_task is None or self._health_prober_task.done():
            self._health_prober_task = self._tasks.create_task(
                self._health_prober_loop(),
                task_name="mcp-health-prober",
                owner_type="mcp_session_manager",
                owner_id="global",
                task_class="health_prober",
                diagnostic_context={
                    "interval_seconds": self._health_probe_interval_seconds,
                    "ping_timeout_seconds": self._ping_timeout_seconds,
                    "failure_threshold": self._ping_failure_threshold,
                },
            )

    async def stop_maintenance_loops(self) -> None:
        """优雅停止后台空闲回收与健康探活循环。"""
        stop_event = self._maintenance_stop_event
        if stop_event is not None:
            stop_event.set()
        for attr in ("_idle_reaper_task", "_health_prober_task"):
            task = getattr(self, attr)
            if task is not None and not task.done():
                self._tasks.cancel(
                    task,
                    message="mcp maintenance loop stop",
                    diagnostic_context={"task_attr": attr},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await task
            setattr(self, attr, None)
        self._maintenance_stop_event = None

    async def _idle_reaper_loop(self) -> None:
        stop_event = self._maintenance_stop_event
        if stop_event is None:
            return
        try:
            while not stop_event.is_set():
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=self._idle_reap_interval_seconds,
                    )
                if stop_event.is_set():
                    break
                await self.reap_idle_connections_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("MCP 空闲回收循环异常退出。")

    async def reap_idle_connections_once(self) -> list[str]:
        """扫描并优雅关闭所有达到空闲阈值的 on_demand 连接。"""
        reaped: list[str] = []
        now_mono = time.monotonic()
        for service_id, conn in list(self._connections.items()):
            lifecycle_mode = getattr(conn, "lifecycle_mode", MCP_LIFECYCLE_MODE_PERSISTENT)
            idle_timeout = getattr(conn, "idle_timeout_seconds", MCP_DEFAULT_IDLE_TIMEOUT_SECONDS)
            if lifecycle_mode != MCP_LIFECYCLE_MODE_ON_DEMAND or idle_timeout <= 0:
                continue
            gate = self._call_gates.get(service_id)
            active_reads = getattr(conn, "active_resource_reads", 0)
            if (gate is not None and (gate.in_flight > 0 or len(gate.waiters) > 0)) or active_reads > 0:
                continue
            state = self._state(service_id)
            if state.lock.locked():
                continue
            last_activity = getattr(conn, "last_activity_at", now_mono)
            if (now_mono - last_activity) < idle_timeout:
                continue
            async with state.lock:
                current = self._connections.get(service_id)
                if current is not conn:
                    continue
                cur_mode = getattr(current, "lifecycle_mode", MCP_LIFECYCLE_MODE_PERSISTENT)
                cur_timeout = getattr(current, "idle_timeout_seconds", MCP_DEFAULT_IDLE_TIMEOUT_SECONDS)
                if cur_mode != MCP_LIFECYCLE_MODE_ON_DEMAND or cur_timeout <= 0:
                    continue
                current_gate = self._call_gates.get(service_id)
                if (
                    (current_gate is not None and (current_gate.in_flight > 0 or len(current_gate.waiters) > 0))
                    or getattr(current, "active_resource_reads", 0) > 0
                ):
                    continue
                if (time.monotonic() - getattr(current, "last_activity_at", now_mono)) < cur_timeout:
                    continue
                await self._close_connection(service_id)
                state.status = MCP_CONNECTION_STATUS_IDLE
                state.last_error = None
                state.retry_attempt = 0
                state.next_retry_at = None
                state.last_disconnected_at = time.time()
                self._idle_reaped_total += 1
                reaped.append(service_id)
                logger.info(
                    "MCP 按需服务空闲回收: service_id=%s idle_timeout_seconds=%s",
                    service_id,
                    current.idle_timeout_seconds,
                )
        return reaped

    async def _health_prober_loop(self) -> None:
        stop_event = self._maintenance_stop_event
        if stop_event is None:
            return
        try:
            while not stop_event.is_set():
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=self._health_probe_interval_seconds,
                    )
                if stop_event.is_set():
                    break
                await self.probe_health_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("MCP 健康探活循环异常退出。")

    async def probe_health_once(self) -> dict[str, str]:
        """对当前空闲且支持的已连接 MCP 服务执行轻量 ping 健康探活。"""
        outcomes: dict[str, str] = {}
        for service_id, conn in list(self._connections.items()):
            state = self._state(service_id)
            generation = state.generation
            owner_task = getattr(conn, "owner_task", None)
            if owner_task is not None and owner_task.done():
                self._evict_unhealthy_connection(
                    service_id,
                    conn,
                    generation=generation,
                    reason=f"MCP 服务 '{service_id}' 连接 owner 任务已意外退出",
                )
                outcomes[service_id] = "evicted_owner_done"
                continue
            if not getattr(conn, "supports_ping", True):
                outcomes[service_id] = "skipped_unsupported"
                continue
            gate = self._call_gates.get(service_id)
            if (gate is not None and gate.in_flight > 0) or getattr(conn, "active_resource_reads", 0) > 0 or state.lock.locked():
                outcomes[service_id] = "skipped_busy"
                continue
            send_ping = getattr(conn.session, "send_ping", None)
            if not callable(send_ping):
                conn.supports_ping = False
                outcomes[service_id] = "skipped_unsupported"
                continue
            try:
                with observe_stage(ResourceStage.MCP_PING, enabled=self._observe_host_metrics):
                    await asyncio.wait_for(send_ping(), timeout=self._ping_timeout_seconds)
                if self._connections.get(service_id) is conn and state.generation == generation:
                    conn.consecutive_ping_failures = 0
                    self._ping_ok_total += 1
                    outcomes[service_id] = "ok"
            except McpError as exc:
                error_code = getattr(getattr(exc, "error", None), "code", None)
                if error_code == _JSONRPC_METHOD_NOT_FOUND:
                    conn.supports_ping = False
                    conn.consecutive_ping_failures = 0
                    logger.info("MCP 服务不支持 ping 探活，已自动降级跳过: service_id=%s", service_id)
                    outcomes[service_id] = "unsupported_downgraded"
                    continue
                self._ping_failed_total += 1
                if self._connections.get(service_id) is conn and state.generation == generation:
                    conn.consecutive_ping_failures += 1
                    if conn.owner_task.done() or conn.consecutive_ping_failures >= self._ping_failure_threshold:
                        self._evict_unhealthy_connection(
                            service_id,
                            conn,
                            generation=generation,
                            reason=f"MCP 服务 '{service_id}' ping 探活失败: {exc}",
                        )
                        outcomes[service_id] = "evicted"
                    else:
                        outcomes[service_id] = "failed"
            except (anyio.ClosedResourceError, BrokenPipeError, ConnectionResetError, EOFError) as exc:
                self._ping_failed_total += 1
                self._evict_unhealthy_connection(
                    service_id,
                    conn,
                    generation=generation,
                    reason=f"MCP 服务 '{service_id}' 连接已关闭: {exc}",
                )
                outcomes[service_id] = "evicted"
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise
                self._ping_failed_total += 1
                self._evict_unhealthy_connection(
                    service_id,
                    conn,
                    generation=generation,
                    reason=f"MCP 服务 '{service_id}' ping 探活被传输取消",
                )
                outcomes[service_id] = "evicted"
            except Exception as exc:
                self._ping_failed_total += 1
                if self._connections.get(service_id) is conn and state.generation == generation:
                    conn.consecutive_ping_failures += 1
                    if conn.owner_task.done() or conn.consecutive_ping_failures >= self._ping_failure_threshold:
                        self._evict_unhealthy_connection(
                            service_id,
                            conn,
                            generation=generation,
                            reason=f"MCP 服务 '{service_id}' ping 探活连续失败: {exc}",
                        )
                        outcomes[service_id] = "evicted"
                    else:
                        outcomes[service_id] = "failed"
        return outcomes

    def _evict_unhealthy_connection(
        self,
        service_id: str,
        conn: _ManagedConnection,
        *,
        generation: int,
        reason: str,
    ) -> None:
        state = self._state(service_id)
        if self._connections.get(service_id) is not conn or state.generation != generation:
            return
        if conn.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
            popped = self._connections.pop(service_id, None)
            if popped is not conn:
                return
            state.generation += 1
            state.status = MCP_CONNECTION_STATUS_IDLE
            state.last_error = None
            state.retry_attempt = 0
            state.next_retry_at = None
            state.last_disconnected_at = time.time()
            self._fail_service_waiters(service_id, ConnectionError(reason))
            self._tasks.create_task(
                self._stop_owner_task(
                    conn.owner_task,
                    conn.close_event,
                    service_id=service_id,
                    operation="mcp.health_probe.idle_cleanup",
                ),
                task_name=f"mcp-connection-cleanup-{service_id}",
                owner_type="mcp_session_manager",
                owner_id=service_id,
                task_class="connection_cleanup",
                diagnostic_context={"service_id": service_id, "reason": "health_probe_on_demand_evict"},
            )
            logger.warning("MCP 按需服务探活异常已重置为空闲待唤醒态: service_id=%s", service_id)
            return
        self.mark_connection_lost_nowait(service_id, reason)
        if conn.definition is not None and conn.definition.enabled:
            self.schedule_reconnect(conn.definition)
        logger.warning("MCP 常驻服务探活异常已驱逐并调度重连: service_id=%s", service_id)
