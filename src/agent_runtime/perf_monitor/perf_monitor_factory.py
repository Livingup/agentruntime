"""Module composition root lazily assembling PerfHub, gateways, and FileIO adapter."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from typing import Any

from agent_runtime.perf_monitor.infrastructure.event_loop_probe import EventLoopPerfProbe, ProbeTaskRegistry
from agent_runtime.perf_monitor.infrastructure.file_io_probe import FileIoPerfAdapter
from agent_runtime.perf_monitor.infrastructure.sqlite_probe import SqlitePerfAdapter
from agent_runtime.perf_monitor.infrastructure.health_evaluator import PerfHealthEvaluator
from agent_runtime.perf_monitor.infrastructure.jsonl_writer import AsyncJsonlPerfWriter
from agent_runtime.perf_monitor.infrastructure.process_sampler import (
    GcPauseTracker,
    ProcessResourceSampler,
)
from agent_runtime.perf_monitor.infrastructure.sharded_metrics import ShardedPerfMetrics
from agent_runtime.perf_monitor.north_gateway.perf_monitor_contracts import PerfMonitorGateway
from agent_runtime.perf_monitor.north_gateway.perf_monitor_gateway_impl import PerfMonitorGatewayImpl
from agent_runtime.perf_monitor.perf_monitor_config import PerfMonitorConfig
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfCategory,
    PerfSeverity,
    PerfSink,
)
from agent_runtime.perf_monitor.perf_monitor_service import PerfHub


def _current_loop_task_count() -> int | None:
    try:
        loop = asyncio.get_running_loop()
        return len(asyncio.all_tasks(loop))
    except RuntimeError:
        return None


class PerfMonitorFactory:
    """Lazy assembly factory for backend pure performance monitoring."""

    @staticmethod
    def create(
        config: PerfMonitorConfig | None = None,
        *,
        sinks: Sequence[PerfSink] = (),
        auto_start: bool = True,
        task_registry: ProbeTaskRegistry | None = None,
    ) -> PerfHub:
        effective_cfg = config or PerfMonitorConfig()
        metrics = ShardedPerfMetrics(recent_window_seconds=effective_cfg.recent_window_seconds)
        writer = AsyncJsonlPerfWriter(effective_cfg.writer)
        health_evaluator = PerfHealthEvaluator(effective_cfg.thresholds)

        hub_holder: list[PerfHub] = []

        def _forward_anomaly(record: PerfAnomalyRecord) -> None:
            if hub_holder:
                hub_holder[0].record_anomaly(record)

        def _on_slow_gc(elapsed_ms: float, generation: int) -> None:
            _forward_anomaly(
                PerfAnomalyRecord(
                    category=PerfCategory.PROCESS,
                    name="process.gc_slow",
                    severity=PerfSeverity.WARNING,
                    duration_ms=round(elapsed_ms, 3),
                    message=f"GC gen{generation} pause took {elapsed_ms:.2f}ms",
                    context={"generation": generation},
                    timestamp=time.time(),
                    dedup_key=f"process.gc_slow.gen{generation}",
                )
            )

        gc_tracker = GcPauseTracker(
            slow_pause_ms=effective_cfg.thresholds.gc_pause_slow_ms,
            on_slow_gc=_on_slow_gc,
        )
        process_sampler = ProcessResourceSampler(gc_tracker=gc_tracker)

        event_loop_probe: EventLoopPerfProbe | None = None
        if effective_cfg.enable_event_loop_probe:
            event_loop_probe = EventLoopPerfProbe(
                sample_interval_seconds=effective_cfg.event_loop_sample_interval_seconds,
                recent_window_seconds=effective_cfg.recent_window_seconds,
                thresholds=effective_cfg.thresholds,
                on_anomaly=_forward_anomaly,
                task_registry=task_registry,
            )

            def _loop_tasks_or_cached() -> int | None:
                cached = event_loop_probe.cached_task_count()
                return cached if cached is not None else _current_loop_task_count()

            process_sampler.set_asyncio_task_count_provider(_loop_tasks_or_cached)
        else:
            process_sampler.set_asyncio_task_count_provider(_current_loop_task_count)

        hub = PerfHub(
            config=effective_cfg,
            metrics=metrics,
            gc_tracker=gc_tracker,
            process_sampler=process_sampler,
            writer=writer,
            health_evaluator=health_evaluator,
            event_loop_probe=event_loop_probe,
            sinks=tuple(sinks),
        )
        hub_holder.append(hub)
        if event_loop_probe is not None:
            hub.register_probe(event_loop_probe)

        if auto_start:
            hub.start()

        return hub

    @staticmethod
    def create_gateway(
        config: PerfMonitorConfig | None = None,
        *,
        sinks: Sequence[PerfSink] = (),
        auto_start: bool = True,
        task_registry: ProbeTaskRegistry | None = None,
    ) -> PerfMonitorGateway:
        hub = PerfMonitorFactory.create(config, sinks=sinks, auto_start=auto_start, task_registry=task_registry)
        return PerfMonitorGatewayImpl(hub)

    @staticmethod
    def attach_file_io(
        hub: PerfHub,
        file_io: Any,
        *,
        probe_name: str = "file_io",
        stuck_min_elapsed_ms: float | None = None,
        slow_op_throttle_window_seconds: float = 1.0,
    ) -> FileIoPerfAdapter:
        """Unidirectionally attach LocalFileIO public telemetry into an existing PerfHub."""
        return FileIoPerfAdapter.attach(
            hub,
            file_io,
            probe_name=probe_name,
            stuck_min_elapsed_ms=stuck_min_elapsed_ms,
            slow_op_throttle_window_seconds=slow_op_throttle_window_seconds,
        )

    @staticmethod
    def attach_sqlite(
        hub: PerfHub,
        sqlite_engine: Any,
        *,
        probe_name: str = "sqlite",
        stuck_min_elapsed_ms: float | None = None,
        slow_op_throttle_window_seconds: float = 1.0,
    ) -> SqlitePerfAdapter:
        """Unidirectionally attach LocalSqliteEngine public telemetry into an existing PerfHub."""
        return SqlitePerfAdapter.attach(
            hub,
            sqlite_engine,
            probe_name=probe_name,
            stuck_min_elapsed_ms=stuck_min_elapsed_ms,
            slow_op_throttle_window_seconds=slow_op_throttle_window_seconds,
        )
