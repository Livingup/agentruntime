"""Application-owned optional performance instrumentation; never a startup dependency."""
from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from agent_runtime.infrastructure.runtime_resource_stages import ResourceStageSubscription
    from agent_runtime.perf_monitor import PerfHub
    from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry


class _Attachment(Protocol):
    def detach(self) -> None: ...


class _HeadSource(Protocol):
    def head_observation_status(self) -> tuple[object | None, bool]: ...
    async def refresh_unacked_head(self, still_current: Callable[[], bool]) -> bool: ...


class _HeadReads:
    """Monitor-owned dynamic subscription. One in-flight slot, no task on a business call."""

    def __init__(self, source: Callable[[], _HeadSource | None], registry: RuntimeTaskRegistry) -> None:
        self.source, self.registry = source, registry
        self.task: asyncio.Task | None = None

    def _spawn(self, coro, task_class: str) -> asyncio.Task:
        try:
            return self.registry.create_task(coro, task_name=task_class, owner_type='runtime_perf',
                                             owner_id='lasp', task_class=task_class)
        except BaseException:
            coro.close()
            raise

    def start(self) -> None:
        if self.task is None:
            self.task = self._spawn(self._run(), 'lasp_perf_head_subscription')

    def _current(self) -> tuple[_HeadSource | None, object | None, bool]:
        try:
            source = self.source()
            if source is not None:
                lifetime, pending = source.head_observation_status()
                return source, lifetime, pending
        except Exception:
            pass
        return None, None, False

    async def _batch(self, source: _HeadSource, lifetime: object) -> None:
        def still_current() -> bool:
            live, generation, _ = self._current()
            return self.task is not None and live is source and generation is lifetime

        for _ in range(16):  # at most 16 slots per tick, never concurrent
            if not still_current() or not await source.refresh_unacked_head(still_current):
                return

    async def _run(self) -> None:
        active = generation = reader = None
        try:
            while True:
                source, lifetime, pending = self._current()
                if reader is not None and (reader.done() or source is not active or lifetime is not generation):
                    reader.cancel()
                    await asyncio.gather(reader, return_exceptions=True)
                    active = generation = reader = None
                if reader is None and source is not None and lifetime is not None and pending:
                    active, generation = source, lifetime
                    reader = self._spawn(self._batch(source, lifetime), 'lasp_perf_head_reader')
                await asyncio.sleep(.1)  # poll the holder even while the one slot read is stalled
        finally:
            if reader is not None:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)

    async def stop(self) -> None:
        task, self.task = self.task, None  # prevent publication even if cancellation is delayed
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class RuntimePerfMonitor:
    """Owns only diagnostic attachments and their hub, not the services being observed."""

    def __init__(self) -> None:
        self.hub: PerfHub | None = None
        self.failures: dict[str, str] = {}  # Fixed stage keys; never log exceptions recursively.
        self._attachments: list[tuple[str, _Attachment]] = []
        self._resource_sub: ResourceStageSubscription | None = None
        self._capacity_source: Callable[[], Mapping[str, int]] | None = None
        self._mcp_capacity_source: Callable[[], Mapping[str, int]] | None = None
        self._resource_probe_mounted = False
        self._head_reads: _HeadReads | None = None

    def health_snapshot(self) -> dict[str, Any]:
        """Report cached health; a failed reader cannot hide the other readers' data."""
        hub = self.hub
        failures = dict(self.failures)
        if hub is None:
            return {"mounted": False, "running": False, "failures": failures}

        summary: dict[str, Any] = {
            "mounted": True, "running": False, "health_state": "unknown",
            "primary_bottleneck": None, "health_reasons": [],
            "probe_count": 0, "probes": [], "writer": None, "failures": failures,
        }
        read_errors: dict[str, str] = {}
        try:
            summary["running"] = bool(hub.is_running)
        except Exception as exc:
            read_errors["is_running"] = type(exc).__name__
        try:
            state, bottleneck, reasons = hub.cached_health_summary()
            summary.update(
                health_state=state.value,
                primary_bottleneck=bottleneck[:160] if bottleneck is not None else None,
                health_reasons=[reason[:160] for reason in reasons[:10]],
            )
        except Exception as exc:
            read_errors["cached_health"] = type(exc).__name__
        try:
            names = hub.list_probes()
            summary.update(probe_count=len(names), probes=[name[:160] for name in names[:20]])
        except Exception as exc:
            read_errors["list_probes"] = type(exc).__name__
        try:
            writer = hub.writer_health_snapshot()
            if writer is None:
                read_errors["writer_health"] = "unavailable"
            else:
                summary["writer"] = {
                    "enabled": writer.enabled,
                    "queue_depth": writer.queue_depth,
                    "max_queue_size": writer.max_queue_size,
                    "written_records_total": writer.written_records_total,
                    "dropped_records_total": writer.dropped_records_total,
                    "write_failures_total": writer.write_failures_total,
                    "closed": writer.closed,
                }
        except Exception as exc:
            read_errors["writer_health"] = type(exc).__name__
        if read_errors:
            summary["available"] = False
            failures.update(read_errors)  # Request-local only; no logging or alert writes.
        return summary

    def resource_snapshot(self) -> dict[str, Any]:
        try:
            data = self._resource_sub.snapshot() if self._resource_sub is not None else {'available': False}
        except Exception:
            data = {'available': False}
        try:
            source = self._capacity_source
            if source is not None:
                raw = source()
                fields = ('reserved', 'peak_reserved', 'limit', 'per_agent_limit', 'rejected_global', 'rejected_agent')
                data['terminal_capacity'] = {k: int(raw[k]) for k in fields}
        except Exception:
            data['terminal_capacity'] = None  # unavailable, never pretend zero
        try:
            mcp_source = self._mcp_capacity_source
            if mcp_source is not None:
                raw_mcp = mcp_source()
                mcp_fields = (
                    'connected_services', 'idle_services', 'active_calls', 'peak_active_calls',
                    'queued_calls', 'peak_queued_calls', 'rejected_queue_full', 'rejected_queue_timeout',
                    'idle_reaped_total', 'ping_ok_total', 'ping_failed_total', 'list_changed_notifications_total',
                )
                data['mcp_capacity'] = {k: int(raw_mcp[k]) for k in mcp_fields}
        except Exception:
            data['mcp_capacity'] = None  # unavailable, never pretend zero
        return data

    @classmethod
    def mount(cls, *, file_io: Any, sqlite_engine: Any, event_hub_snapshot: Callable[[], Mapping[str, Any]],
              runtime_config: Callable[[], Any], task_registry: RuntimeTaskRegistry,
              terminal_capacity: Callable[[], Mapping[str, int]] | None = None,
              mcp_capacity: Callable[[], Mapping[str, int]] | None = None,
              lasp_client_snapshot: Callable[[], Mapping[str, Any]] | None = None,
              lasp_head_source: Callable[[], _HeadSource | None] | None = None,
              lasp_hub_snapshot: Callable[[], Mapping[str, Any]] | None = None,
              http_network_snapshot: Callable[[], Mapping[str, Any]] | None = None) -> RuntimePerfMonitor:
        binding = cls()
        binding._capacity_source = terminal_capacity
        binding._mcp_capacity_source = mcp_capacity
        try:
            from agent_runtime.perf_monitor import PerfMonitorFactory, PerfMonitorConfig, PerfWriterConfig, resolve_perf_log_path

            cfg = runtime_config()
            release = cfg.agent_runtime_service.service_environment
            explicit = os.getenv('SPREAD_AI_BACKEND_PERF_LOG', '').strip()
            if explicit:
                path = Path(explicit).expanduser().resolve()
            elif release == 'test':
                path = Path(cfg.agent_runtime.data_dir).expanduser().resolve().parent / 'logs' / 'backend-performance.jsonl'
            else:
                path = resolve_perf_log_path()
            hub = PerfMonitorFactory.create(
                PerfMonitorConfig(release=release, mode='runtime', enable_event_loop_probe=True,
                                  writer=PerfWriterConfig(log_path=path)),
                auto_start=False, task_registry=task_registry,
            )
        except Exception as exc:
            binding.failures['create'] = type(exc).__name__
            return binding
        binding.hub = hub

        try:
            from agent_runtime.infrastructure.runtime_perf_probes import (
                BlockingPoolPerfProbe, EventHubPerfProbe, HttpNetworkPerfProbe,
                LaspClientPerfProbe, LaspHubPerfProbe,
            )
        except Exception as exc:
            binding.failures['runtime_probes'] = type(exc).__name__
        else:
            for stage, build in (('blocking_pool', BlockingPoolPerfProbe),
                                 ('event_hub', lambda: EventHubPerfProbe(snapshot_provider=event_hub_snapshot))):
                try:
                    hub.register_probe(build())
                except Exception as exc:
                    binding.failures[stage] = type(exc).__name__
            if lasp_client_snapshot is not None:
                try:
                    hub.register_probe(LaspClientPerfProbe(snapshot_provider=lasp_client_snapshot))
                    if lasp_head_source is not None:
                        binding._head_reads = _HeadReads(lasp_head_source, task_registry)
                except Exception as exc:
                    binding.failures['lasp_client'] = type(exc).__name__
            if lasp_hub_snapshot is not None:
                try:
                    hub.register_probe(LaspHubPerfProbe(snapshot_provider=lasp_hub_snapshot))
                except Exception as exc:
                    binding.failures['lasp_hub'] = type(exc).__name__
            if http_network_snapshot is not None:
                try:
                    hub.register_probe(HttpNetworkPerfProbe(snapshot_provider=http_network_snapshot))
                except Exception as exc:
                    binding.failures['http_network'] = type(exc).__name__
        try:
            from agent_runtime.infrastructure.runtime_perf_probes import ResourceStagesPerfProbe
            hub.register_probe(ResourceStagesPerfProbe(binding.resource_snapshot))
            binding._resource_probe_mounted = True
        except Exception as exc:
            binding.failures['resource_stages'] = type(exc).__name__
        for stage, attach, service in (('file_io', PerfMonitorFactory.attach_file_io, file_io),
                                       ('sqlite', PerfMonitorFactory.attach_sqlite, sqlite_engine)):
            try:
                binding._attachments.append((stage, attach(hub, service)))
            except Exception as exc:
                binding.failures[stage] = type(exc).__name__
        return binding

    async def start(self) -> None:
        if self._head_reads is not None:
            try:
                self._head_reads.start()
            except Exception as exc:
                self.failures['lasp_head_reader'] = type(exc).__name__
        if self._resource_probe_mounted and self._resource_sub is None:
            try:
                from agent_runtime.infrastructure.runtime_resource_stages import ResourceStageSubscription
                self._resource_sub = ResourceStageSubscription()
                self._attachments.append(('resource_stages', self._resource_sub))
            except Exception as exc:
                self.failures['resource_stage_start'] = type(exc).__name__
        if self.hub is not None:
            try:
                await self.hub.start_async()
            except Exception as exc:
                self.failures['start'] = type(exc).__name__

    async def aclose(self) -> None:
        reads, self._head_reads = self._head_reads, None
        if reads is not None:
            await reads.stop()
        attachments, self._attachments = self._attachments, []
        self._resource_sub = self._capacity_source = None
        self._resource_probe_mounted = False
        for stage, adapter in attachments:
            try:
                adapter.detach()
            except Exception as exc:
                self.failures['detach_' + stage] = type(exc).__name__
        if self.hub is not None:
            try:
                await self.hub.aclose()
            except Exception as exc:
                self.failures['close'] = type(exc).__name__
