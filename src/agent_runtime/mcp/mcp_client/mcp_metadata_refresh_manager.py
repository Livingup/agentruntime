# -*- coding: utf-8 -*-
"""MCP 元数据后台刷新管理器。

该管理器是 MCP 元数据通信模型中唯一负责实时网络刷新的一侧。Agent 执行、REST/CLI 元数据查询
和 MCP 元工具读取元数据时只访问内存缓存，不直接等待远端 MCP 服务。
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import TYPE_CHECKING, Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.mcp.mcp_client.mcp_metadata_cache import (
    JsonMcpMetadataSnapshotRepository,
    McpCachedResource,
    McpCachedTool,
    McpMetadataRegistry,
    McpServiceMetadataSnapshot,
)

if TYPE_CHECKING:
    from agent_runtime.mcp.mcp_client.mcp_client_service import McpClientService

logger = logging.getLogger(__name__)

_DEFAULT_METADATA_POLL_INTERVAL_SECONDS = 30.0
_DEFAULT_PUSH_FALLBACK_POLL_INTERVAL_SECONDS = 300.0
_DEFAULT_NOTIFICATION_DEBOUNCE_SECONDS = 0.2
_DEFAULT_METADATA_OPERATION_TIMEOUT_SECONDS = 15.0
_METADATA_CHECKPOINT_SECONDS = 600.0
_METADATA_DIAGNOSTIC_SLOW_PHASE_SECONDS = 1.0


def _duration_ms_since(started_at: float) -> int:
    return int((time.perf_counter() - started_at) * 1000)


def _current_task_name() -> str | None:
    task = asyncio.current_task()
    return task.get_name() if task is not None else None


def _slow_or_debug(duration_ms: int) -> int:
    return logging.WARNING if duration_ms >= int(_METADATA_DIAGNOSTIC_SLOW_PHASE_SECONDS * 1000) else logging.DEBUG


def _log_metadata_diagnostic(
    level: int,
    message: str,
    *,
    service_id: str,
    operation: str,
    phase: str,
    task_name: str | None,
    duration_ms: int | None = None,
    timeout_seconds: float | None = None,
    error_type: str | None = None,
    error: str | None = None,
) -> None:
    if not logger.isEnabledFor(level):
        return
    logger.log(
        level,
        "%s: trace_id=%s stream_id=%s event_type=%s service_id=%s operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s error_type=%s error=%s",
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
        error_type,
        error,
    )


class McpMetadataRefreshManager:
    """后台刷新 MCP 服务能力、说明、工具和资源等元数据。

    刷新失败时保持旧内存快照，仅记录失败状态；刷新成功且快照变化时，先更新内存，
    再用后台写任务异步落盘。
    """

    def __init__(
        self,
        *,
        service: McpClientService,
        registry: McpMetadataRegistry,
        snapshot_repository: JsonMcpMetadataSnapshotRepository,
        poll_interval_seconds: float = _DEFAULT_METADATA_POLL_INTERVAL_SECONDS,
        operation_timeout_seconds: float = _DEFAULT_METADATA_OPERATION_TIMEOUT_SECONDS,
        push_fallback_poll_interval_seconds: float = _DEFAULT_PUSH_FALLBACK_POLL_INTERVAL_SECONDS,
        notification_debounce_seconds: float = _DEFAULT_NOTIFICATION_DEBOUNCE_SECONDS,
    ) -> None:
        self._service = service
        self._registry = registry
        self._snapshot_repository = snapshot_repository
        self._poll_interval_seconds = poll_interval_seconds
        self._operation_timeout_seconds = operation_timeout_seconds
        self._push_fallback_poll_interval_seconds = max(poll_interval_seconds, float(push_fallback_poll_interval_seconds))
        self._notification_debounce_seconds = max(0.0, float(notification_debounce_seconds))
        self._poll_task: asyncio.Task[None] | None = None
        self._stop_event: asyncio.Event | None = None
        self._wakeup_event: asyncio.Event | None = None
        self._dirty_services: set[str] = set()
        self._last_success_monotonic: dict[str, float] = {}
        self._persist_tasks: set[asyncio.Task[None]] = set()
        self._next_checkpoint: dict[str, float] = {}

    def notify_metadata_changed(self, service_id: str, kind: str = "tools") -> None:
        """非阻塞标记某服务元数据需即时刷新（来自 Push 通知），并唤醒后台刷新环。"""
        self._dirty_services.add(service_id)
        wakeup = self._wakeup_event
        if wakeup is not None:
            wakeup.set()

    def notify_service_connected(self, service_id: str) -> None:
        """非阻塞通知某服务刚建立连接，安排尽快补刷其元数据。"""
        self._dirty_services.add(service_id)
        wakeup = self._wakeup_event
        if wakeup is not None:
            wakeup.set()

    @property
    def running(self) -> bool:
        task = self._poll_task
        return task is not None and not task.done()

    async def load_persisted_metadata(self) -> None:
        """从本机持久化缓存加载元数据到进程内存。

        该方法必须在 start() 之前执行，保证后台刷新开始前所有消费者已有非网络基线。
        """
        aload_all = getattr(self._snapshot_repository, "aload_all", None)
        if callable(aload_all):
            snapshots = await aload_all()
        else:
            snapshots = await monitored_to_thread(
                self._snapshot_repository.load_all,
                operation="mcp.metadata_cache.load_all",
                caller="McpMetadataRefreshManager.load_persisted_metadata",
                pool=BlockingPool.DIAGNOSTIC,
                log=logger,
                diagnostic_context={"cache_operation": "load_all"},
            )
        self._registry.hydrate(snapshots)
        logger.info("已加载 MCP 元数据本地缓存：%d 个服务快照", len(snapshots))

    def start(self) -> None:
        """启动后台轮询刷新。重复调用是幂等的。"""
        if self.running:
            return
        self._stop_event = asyncio.Event()
        self._wakeup_event = asyncio.Event()
        if self._dirty_services:
            self._wakeup_event.set()
        self._poll_task = get_runtime_task_registry().create_task(
            self._poll_loop(),
            task_name="mcp-metadata-refresh-poller",
            owner_type="mcp_metadata_refresh_manager",
            owner_id="global",
            task_class="poller",
            diagnostic_context={
                "poll_interval_seconds": self._poll_interval_seconds,
                "push_fallback_poll_interval_seconds": self._push_fallback_poll_interval_seconds,
                "operation_timeout_seconds": self._operation_timeout_seconds,
            },
        )

    async def stop(self) -> None:
        """停止后台轮询并等待已排队的持久化任务尽量收敛。"""
        stop_event = self._stop_event
        if stop_event is not None:
            stop_event.set()
        wakeup_event = self._wakeup_event
        if wakeup_event is not None:
            wakeup_event.set()
        task = self._poll_task
        if task is not None and not task.done():
            get_runtime_task_registry().cancel(
                task,
                message="mcp metadata refresh manager stop",
                diagnostic_context={"component": "mcp_metadata_refresh_manager"},
            )
            with suppress(Exception, asyncio.CancelledError):
                await task
        self._poll_task = None
        self._stop_event = None
        self._wakeup_event = None
        self._dirty_services.clear()

        persist_tasks = tuple(self._persist_tasks)
        if persist_tasks:
            with suppress(Exception, asyncio.CancelledError):
                await asyncio.wait(persist_tasks, timeout=5.0)
        self._persist_tasks.clear()

    def _supports_full_push(self, service_id: str) -> bool:
        get_caps = getattr(self._service, "get_capabilities", None)
        if not callable(get_caps):
            return False
        caps = get_caps(service_id)
        if caps is None:
            return False
        if not (caps.supports_tools or caps.supports_resources):
            return False
        if caps.supports_tools and not getattr(caps, "supports_tools_list_changed", False):
            return False
        if caps.supports_resources and not getattr(caps, "supports_resources_list_changed", False):
            return False
        return True

    async def refresh_once(self, *, respect_push_interval: bool = False) -> None:
        """执行一轮完整元数据刷新。单个服务失败不影响其他服务。"""
        definitions = {definition.service_id: definition for definition in await self._service.alist_services()}
        current_service_ids = set(definitions)
        for service_id in tuple(self._next_checkpoint):
            if service_id not in definitions or not definitions[service_id].enabled:
                del self._next_checkpoint[service_id]
        for service_id in tuple(self._last_success_monotonic):
            if service_id not in definitions or not definitions[service_id].enabled:
                del self._last_success_monotonic[service_id]
        for service_id in tuple(self._dirty_services):
            if service_id not in definitions or not definitions[service_id].enabled:
                self._dirty_services.discard(service_id)

        for service_id in self._registry.service_ids():
            definition = definitions.get(service_id)
            if service_id not in current_service_ids or definition is None or not definition.enabled:
                if self._registry.remove(service_id):
                    self._schedule_delete(service_id)

        for definition in definitions.values():
            if not definition.enabled:
                continue
            sid = definition.service_id
            is_dirty = sid in self._dirty_services
            self._dirty_services.discard(sid)
            if respect_push_interval and not is_dirty:
                snapshot = self._registry.get_snapshot(sid)
                last_ok = self._last_success_monotonic.get(sid)
                if (
                    snapshot is not None
                    and snapshot.last_refresh_succeeded
                    and last_ok is not None
                    and self._supports_full_push(sid)
                    and (time.monotonic() - last_ok) < self._push_fallback_poll_interval_seconds
                ):
                    continue
            await self.refresh_service(sid)

    async def refresh_service(self, service_id: str) -> None:
        """刷新单个 MCP 服务的元数据。"""
        self._dirty_services.discard(service_id)
        defer_checker = getattr(self._service, "get_metadata_refresh_defer_reason", None)
        if callable(defer_checker):
            try:
                defer_reason = await defer_checker(service_id)
            except Exception:
                defer_reason = None
            if defer_reason:
                if str(defer_reason).startswith("on_demand_idle"):
                    logger.debug(
                        "MCP 按需服务处于休眠态，跳过后台元数据刷新并保留快照: service_id=%s",
                        service_id,
                    )
                    return
                logger.debug(
                    "MCP 服务处于重连退避或连接中，跳过本轮主动元数据刷新: service_id=%s, reason=%s",
                    service_id,
                    defer_reason,
                )
                previous = self._registry.get_snapshot(service_id)
                if previous is None:
                    snapshot = McpServiceMetadataSnapshot.failed(
                        service_id=service_id,
                        error=defer_reason,
                        failed_at=time.time(),
                        previous=None,
                    )
                    self._record_snapshot(snapshot)
                return

        try:
            snapshot = await self._build_success_snapshot(service_id)
            self._last_success_monotonic[service_id] = time.monotonic()
        except Exception as exc:  # noqa: BLE001 - 刷新异常只影响该服务本轮新鲜度
            logger.warning(
                "MCP 元数据刷新失败，保留旧缓存: service_id=%s, error_type=%s, error=%s",
                service_id,
                exc.__class__.__name__,
                exc,
            )
            previous = self._registry.get_snapshot(service_id)
            snapshot = McpServiceMetadataSnapshot.failed(
                service_id=service_id,
                error=str(exc),
                failed_at=time.time(),
                previous=previous,
            )

        self._record_snapshot(snapshot)

    def _record_snapshot(self, snapshot: McpServiceMetadataSnapshot) -> None:
        changed = self._registry.upsert(snapshot)
        now = time.monotonic()
        deadline = self._next_checkpoint.setdefault(snapshot.service_id, now + _METADATA_CHECKPOINT_SECONDS)
        if changed or now >= deadline:
            self._next_checkpoint[snapshot.service_id] = now + _METADATA_CHECKPOINT_SECONDS
            self._schedule_save(snapshot)

    async def _build_success_snapshot(self, service_id: str) -> McpServiceMetadataSnapshot:
        detail = await self._with_operation_timeout(
            lambda: self._service.get_service_detail(service_id),
            service_id=service_id,
            operation="get_service_detail",
        )

        tool_items: list[McpCachedTool] = []
        if bool(detail.get("supports_tools")):
            list_infos = getattr(self._service, "list_tool_infos", None)
            if callable(list_infos):
                infos = await self._with_operation_timeout(
                    lambda: list_infos(service_id), service_id=service_id, operation="list_tools",
                )
                tool_items = [McpCachedTool.from_tool_info(item) for item in infos]
            else:
                # Compatibility with injected services exposing only summary/detail methods.
                summaries = await self._with_operation_timeout(
                    lambda: self._service.list_tools(service_id), service_id=service_id, operation="list_tools",
                )
                names = [item.name for item in summaries]
                if names:
                    infos = await self._with_operation_timeout(
                        lambda: self._service.get_tool_detail(service_id, names),
                        service_id=service_id, operation="get_tool_detail",
                    )
                    by_name = {item.name: McpCachedTool.from_tool_info(item) for item in infos}
                    tool_items = [by_name.get(item.name) or McpCachedTool.from_tool_summary(item) for item in summaries]

        resource_items: list[McpCachedResource] = []
        if bool(detail.get("supports_resources")):
            resources = await self._with_operation_timeout(
                lambda: self._service.list_resources(service_id),
                service_id=service_id,
                operation="list_resources",
            )
            resource_items = [McpCachedResource.from_resource_info(item) for item in resources]

        return McpServiceMetadataSnapshot.successful(
            service_id=service_id,
            supports_tools=bool(detail.get("supports_tools", False)),
            supports_resources=bool(detail.get("supports_resources", False)),
            server_name=str(detail.get("server_name") or ""),
            server_version=str(detail.get("server_version") or ""),
            instructions=detail.get("instructions"),
            tools=tool_items,
            resources=resource_items,
            refreshed_at=time.time(),
        )

    async def _with_operation_timeout(
        self,
        call: Callable[[], Awaitable[Any]],
        *,
        service_id: str,
        operation: str,
    ) -> Any:
        task_name = f"mcp-metadata-refresh-{service_id}-{operation}"
        create_started_at = time.perf_counter()

        async def _run_operation() -> Any:
            operation_task_name = _current_task_name()
            start_delay_ms = int((time.perf_counter() - create_started_at) * 1000)
            _log_metadata_diagnostic(
                _slow_or_debug(start_delay_ms),
                "MCP metadata operation task started",
                service_id=service_id,
                operation=operation,
                phase="operation_task.started",
                task_name=operation_task_name,
                duration_ms=start_delay_ms,
                timeout_seconds=self._operation_timeout_seconds,
            )
            operation_started_at = time.perf_counter()
            try:
                result = await call()
            except asyncio.CancelledError:
                _log_metadata_diagnostic(
                    logging.WARNING,
                    "MCP metadata operation task cancelled",
                    service_id=service_id,
                    operation=operation,
                    phase="operation_task.cancelled",
                    task_name=operation_task_name,
                    duration_ms=_duration_ms_since(operation_started_at),
                    timeout_seconds=self._operation_timeout_seconds,
                    error_type="CancelledError",
                )
                raise
            except Exception as exc:
                _log_metadata_diagnostic(
                    logging.WARNING,
                    "MCP metadata operation task failed",
                    service_id=service_id,
                    operation=operation,
                    phase="operation_task.exception",
                    task_name=operation_task_name,
                    duration_ms=_duration_ms_since(operation_started_at),
                    timeout_seconds=self._operation_timeout_seconds,
                    error_type=exc.__class__.__name__,
                    error=str(exc),
                )
                raise
            _log_metadata_diagnostic(
                _slow_or_debug(_duration_ms_since(operation_started_at)),
                "MCP metadata operation task completed",
                service_id=service_id,
                operation=operation,
                phase="operation_task.completed",
                task_name=operation_task_name,
                duration_ms=_duration_ms_since(operation_started_at),
                timeout_seconds=self._operation_timeout_seconds,
            )
            return result

        task = get_runtime_task_registry().create_task(
            _run_operation(),
            task_name=task_name,
            owner_type="mcp_metadata_refresh_manager",
            owner_id=service_id,
            task_class="operation",
            diagnostic_context={
                "service_id": service_id,
                "operation": operation,
                "timeout_seconds": self._operation_timeout_seconds,
            },
        )
        _log_metadata_diagnostic(
            logging.DEBUG,
            "MCP metadata operation task created",
            service_id=service_id,
            operation=operation,
            phase="operation_task.created",
            task_name=_current_task_name(),
            duration_ms=_duration_ms_since(create_started_at),
            timeout_seconds=self._operation_timeout_seconds,
        )
        wait_started_at = time.perf_counter()
        try:
            done, _pending = await asyncio.wait({task}, timeout=self._operation_timeout_seconds)
        except asyncio.CancelledError:
            get_runtime_task_registry().cancel(task, message="mcp metadata refresh cancelled")
            raise
        if task in done:
            wait_ms = _duration_ms_since(wait_started_at)
            try:
                result = task.result()
            except Exception as exc:
                _log_metadata_diagnostic(
                    logging.WARNING,
                    "MCP metadata operation wait completed with exception",
                    service_id=service_id,
                    operation=operation,
                    phase="operation_wait.exception",
                    task_name=_current_task_name(),
                    duration_ms=wait_ms,
                    timeout_seconds=self._operation_timeout_seconds,
                    error_type=exc.__class__.__name__,
                    error=str(exc),
                )
                raise
            _log_metadata_diagnostic(
                _slow_or_debug(wait_ms),
                "MCP metadata operation wait completed",
                service_id=service_id,
                operation=operation,
                phase="operation_wait.completed",
                task_name=_current_task_name(),
                duration_ms=wait_ms,
                timeout_seconds=self._operation_timeout_seconds,
            )
            return result

        wait_ms = _duration_ms_since(wait_started_at)
        timeout_started_at = time.perf_counter()
        _log_metadata_diagnostic(
            logging.WARNING,
            "MCP metadata operation wait timed out",
            service_id=service_id,
            operation=operation,
            phase="operation_wait.timeout",
            task_name=_current_task_name(),
            duration_ms=wait_ms,
            timeout_seconds=self._operation_timeout_seconds,
            error_type="TimeoutError",
            error=f"operation did not complete within {self._operation_timeout_seconds}s",
        )
        get_runtime_task_registry().cancel(
            task,
            message="mcp metadata operation timeout",
            diagnostic_context={
                "service_id": service_id,
                "operation": operation,
                "timeout_seconds": self._operation_timeout_seconds,
            },
        )
        _log_metadata_diagnostic(
            logging.DEBUG,
            "MCP metadata operation cancel requested after timeout",
            service_id=service_id,
            operation=operation,
            phase="operation_task.cancel_requested",
            task_name=_current_task_name(),
            duration_ms=0,
            timeout_seconds=self._operation_timeout_seconds,
        )
        task.add_done_callback(
            lambda done_task: self._consume_timed_out_operation(
                done_task,
                service_id=service_id,
                operation=operation,
                timeout_started_at=timeout_started_at,
                timeout_seconds=self._operation_timeout_seconds,
            )
        )
        raise TimeoutError(
            f"MCP 服务 '{service_id}' 元数据刷新操作超时: {operation}"
        )

    @staticmethod
    def _consume_timed_out_operation(
        task: asyncio.Task[Any],
        *,
        service_id: str,
        operation: str,
        timeout_started_at: float,
        timeout_seconds: float,
    ) -> None:
        recovery_ms = _duration_ms_since(timeout_started_at)
        try:
            task.result()
        except asyncio.CancelledError:
            _log_metadata_diagnostic(
                _slow_or_debug(recovery_ms),
                "MCP metadata timed-out operation cancellation recovered",
                service_id=service_id,
                operation=operation,
                phase="operation_task.cancel_recovered",
                task_name=None,
                duration_ms=recovery_ms,
                timeout_seconds=timeout_seconds,
                error_type="CancelledError",
            )
        except Exception as exc:
            _log_metadata_diagnostic(
                logging.WARNING,
                "MCP metadata timed-out operation completed with exception after timeout",
                service_id=service_id,
                operation=operation,
                phase="operation_task.exception_after_timeout",
                task_name=None,
                duration_ms=recovery_ms,
                timeout_seconds=timeout_seconds,
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
        else:
            _log_metadata_diagnostic(
                logging.WARNING,
                "MCP metadata timed-out operation completed after timeout",
                service_id=service_id,
                operation=operation,
                phase="operation_task.completed_after_timeout",
                task_name=None,
                duration_ms=recovery_ms,
                timeout_seconds=timeout_seconds,
            )

    async def _refresh_dirty_services(self) -> None:
        dirty_ids = sorted(self._dirty_services)
        self._dirty_services.clear()
        if not dirty_ids:
            return
        definitions = {definition.service_id: definition for definition in await self._service.alist_services()}
        for sid in dirty_ids:
            definition = definitions.get(sid)
            if definition is None or not definition.enabled:
                continue
            await self.refresh_service(sid)

    async def _poll_loop(self) -> None:
        stop_event = self._stop_event
        if stop_event is None:
            return
        if self._wakeup_event is None:
            self._wakeup_event = asyncio.Event()
        wakeup_event = self._wakeup_event
        try:
            next_poll_at = time.monotonic()
            while not stop_event.is_set():
                now = time.monotonic()
                if now >= next_poll_at:
                    get_runtime_task_registry().mark_progress(
                        asyncio.current_task() or "mcp-metadata-refresh-poller",
                        diagnostic_context={"phase": "refresh_once_started"},
                    )
                    await self.refresh_once(respect_push_interval=True)
                    get_runtime_task_registry().mark_progress(
                        asyncio.current_task() or "mcp-metadata-refresh-poller",
                        diagnostic_context={"phase": "refresh_once_completed"},
                    )
                    next_poll_at = time.monotonic() + self._poll_interval_seconds
                    continue

                if wakeup_event.is_set() or self._dirty_services:
                    wakeup_event.clear()
                    if self._notification_debounce_seconds > 0:
                        with suppress(TimeoutError):
                            await asyncio.wait_for(
                                stop_event.wait(),
                                timeout=self._notification_debounce_seconds,
                            )
                    if stop_event.is_set():
                        break
                    wakeup_event.clear()
                    await self._refresh_dirty_services()
                    continue

                wait_timeout = max(0.0, next_poll_at - time.monotonic())
                stop_wait = asyncio.create_task(stop_event.wait())
                wake_wait = asyncio.create_task(wakeup_event.wait())
                try:
                    _done, pending = await asyncio.wait(
                        {stop_wait, wake_wait},
                        timeout=wait_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                except asyncio.CancelledError:
                    for task in (stop_wait, wake_wait):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(stop_wait, wake_wait, return_exceptions=True)
                    raise
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("MCP 元数据后台刷新循环异常退出。")

    def _schedule_save(self, snapshot: McpServiceMetadataSnapshot) -> None:
        asave = getattr(self._snapshot_repository, "asave", None)
        coro = (
            asave(snapshot)
            if callable(asave)
            else monitored_to_thread(
                self._snapshot_repository.save,
                snapshot,
                operation="mcp.metadata_cache.save",
                caller="McpMetadataRefreshManager._schedule_save",
                pool=BlockingPool.DIAGNOSTIC,
                log=logger,
                diagnostic_context={"service_id": snapshot.service_id, "cache_operation": "save"},
            )
        )
        task = get_runtime_task_registry().create_task(
            coro,
            task_name=f"mcp-metadata-cache-save-{snapshot.service_id}",
            owner_type="mcp_metadata_refresh_manager",
            owner_id=snapshot.service_id,
            task_class="persist_save",
            diagnostic_context={"service_id": snapshot.service_id, "cache_operation": "save"},
        )
        self._persist_tasks.add(task)

        def save_done(done: asyncio.Task[None]) -> None:
            if (done.cancelled() or done.exception() is not None) and snapshot.service_id in self._next_checkpoint:
                self._next_checkpoint[snapshot.service_id] = 0.0
            self._on_persist_task_done(done)

        task.add_done_callback(save_done)

    def _schedule_delete(self, service_id: str) -> None:
        adelete = getattr(self._snapshot_repository, "adelete", None)
        coro = (
            adelete(service_id)
            if callable(adelete)
            else monitored_to_thread(
                self._snapshot_repository.delete,
                service_id,
                operation="mcp.metadata_cache.delete",
                caller="McpMetadataRefreshManager._schedule_delete",
                pool=BlockingPool.DIAGNOSTIC,
                log=logger,
                diagnostic_context={"service_id": service_id, "cache_operation": "delete"},
            )
        )
        task = get_runtime_task_registry().create_task(
            coro,
            task_name=f"mcp-metadata-cache-delete-{service_id}",
            owner_type="mcp_metadata_refresh_manager",
            owner_id=service_id,
            task_class="persist_delete",
            diagnostic_context={"service_id": service_id, "cache_operation": "delete"},
        )
        self._persist_tasks.add(task)
        task.add_done_callback(self._on_persist_task_done)

    def _on_persist_task_done(self, task: asyncio.Task[None]) -> None:
        self._persist_tasks.discard(task)
        with suppress(asyncio.CancelledError):
            try:
                task.result()
            except Exception:
                logger.exception("MCP 元数据缓存持久化任务失败。")
