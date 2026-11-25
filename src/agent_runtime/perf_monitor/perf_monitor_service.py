"""Domain orchestrator hub for pure backend performance monitoring (zero file_io / logging coupling)."""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import partial
from itertools import islice
import threading
import time
from types import MappingProxyType
from typing import Any, Protocol
from uuid import uuid4

from agent_runtime.perf_monitor.perf_sink_mailbox import PerfSinkMailbox
from agent_runtime.perf_monitor.perf_monitor_config import PerfMonitorConfig
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfCategory,
    PerfHealthState,
    PerfLatencySummary,
    PerfProbe,
    PerfProbeSnapshot,
    PerfRecord,
    PerfSeverity,
    PerfSink,
    PerfStuckOperation,
    PerfSystemSnapshot,
    PerfWriterHealthSnapshot,
    ProcessResourceSnapshot,
    sanitize_perf_context,
    utc_iso_from_epoch,
)


class _MetricsPort(Protocol):
    def observe_latency(self, name: str, value_ms: float) -> None: ...

    def incr(self, name: str, delta: int = 1) -> None: ...


class _GcTrackerPort(Protocol):
    def install(self) -> None: ...

    def uninstall(self) -> None: ...


class _ProcessSamplerPort(Protocol):
    def sample(self) -> ProcessResourceSnapshot: ...


class _JsonlWriterPort(Protocol):
    def start(self) -> None: ...

    def enqueue(self, record: PerfRecord) -> bool: ...

    def flush(self, *, timeout_seconds: float = 2.0) -> bool: ...

    def close(self, *, timeout_seconds: float = 2.0) -> None: ...

    def health_snapshot(self) -> PerfWriterHealthSnapshot: ...


class _HealthEvaluatorPort(Protocol):
    def allow_alert(self, dedup_key: str | None, *, now_mono: float | None = None) -> bool: ...

    def evaluate(
        self,
        *,
        process: ProcessResourceSnapshot | None,
        probes: dict[str, PerfProbeSnapshot],
    ) -> tuple[PerfHealthState, str | None, tuple[str, ...]]: ...


class _EventLoopProbePort(PerfProbe, Protocol):
    def start(self) -> None: ...

    def request_stop(self) -> None: ...

    async def astop(self) -> None: ...


@dataclass(frozen=True, slots=True)
class CachedPerfProbeSnapshot:
    """Last sample for passive readers. Detail collections are reduced to counts."""

    health_state: PerfHealthState
    health_reasons: tuple[str, ...]
    timestamp: float
    gauges: Mapping[str, float | int]
    stage_latencies: Mapping[str, PerfLatencySummary]
    detail_counts: Mapping[str, int]
    error_type: str | None

    @classmethod
    def from_sample(cls, sample: PerfProbeSnapshot, error_type: str | None = None) -> CachedPerfProbeSnapshot:
        return cls(
            health_state=sample.health_state,
            health_reasons=tuple(reason[:160] for reason in sample.health_reasons[:10]),
            timestamp=sample.timestamp,
            gauges=MappingProxyType(dict(islice(sample.gauges.items(), 64))),
            stage_latencies=MappingProxyType(dict(islice(sample.stage_latencies.items(), 16))),
            detail_counts=MappingProxyType({
                key: len(value) for key, value in islice(sample.details.items(), 16)
                if isinstance(value, (dict, list, tuple))
            }),
            error_type=error_type,
        )


class PerfHub:
    """Unified pure-performance monitoring hub aggregating process watermarks and subsystem probes."""

    def __init__(
        self,
        *,
        config: PerfMonitorConfig,
        metrics: _MetricsPort,
        gc_tracker: _GcTrackerPort | None,
        process_sampler: _ProcessSamplerPort,
        writer: _JsonlWriterPort,
        health_evaluator: _HealthEvaluatorPort,
        event_loop_probe: _EventLoopProbePort | None = None,
        sinks: tuple[PerfSink, ...] = (),
    ) -> None:
        self._config = config
        self._session_id = config.session_id or f"perf_{uuid4().hex[:12]}"
        self._metrics = metrics
        self._gc_tracker = gc_tracker
        self._process_sampler = process_sampler
        self._writer = writer
        self._evaluator = health_evaluator
        self._event_loop_probe = event_loop_probe

        self._probes_lock = threading.Lock()
        self._probes: dict[str, PerfProbe] = {}
        self._probe_names: tuple[str, ...] = ()  # Sorted on registry changes, never on health reads.

        self._mailbox = PerfSinkMailbox(sinks, capacity=config.writer.max_queue_size)
        self._errors_lock = threading.Lock()
        self._component_errors = 0

        self._anomaly_lock = threading.Lock()
        self._anomalies: deque[PerfAnomalyRecord] = deque(maxlen=config.thresholds.anomaly_ring_capacity)
        self._anomaly_dropped_total = 0

        self._health_lock = threading.Lock()
        self._health_state = PerfHealthState.HEALTHY
        self._primary_bottleneck: str | None = None
        self._health_reasons: tuple[str, ...] = ()
        self._cached_probes: dict[str, CachedPerfProbeSnapshot] = {}

        self._lifecycle_lock = threading.Lock()
        self._started = False
        self._closing = False
        self._closed = False
        self._stop_event = threading.Event()
        self._sampler_thread: threading.Thread | None = None

    @property
    def config(self) -> PerfMonitorConfig:
        return self._config

    @property
    def session_id(self) -> str:
        return self._session_id

    @property
    def metrics(self) -> _MetricsPort:
        return self._metrics

    @property
    def is_running(self) -> bool:
        with self._lifecycle_lock:
            return bool(self._started and not self._closed)

    def writer_health_snapshot(self) -> PerfWriterHealthSnapshot | None:
        try:
            return self._writer.health_snapshot()
        except Exception:
            return None

    def cached_health_summary(self) -> tuple[PerfHealthState, str | None, tuple[str, ...]]:
        """Read the last evaluation without sampling the process, probes, or emitting alerts."""
        with self._health_lock:
            return self._health_state, self._primary_bottleneck, self._health_reasons

    def cached_probe_snapshot(self, probe_name: str) -> CachedPerfProbeSnapshot | None:
        with self._health_lock:
            return self._cached_probes.get(probe_name)

    def start(self) -> None:
        """Start independent diagnostic components; a failed component costs only its data."""
        with self._lifecycle_lock:
            if self._closing or self._closed:
                return
            if not self._started:
                self._started = True
                if self._gc_tracker is not None and self._config.sampler.track_gc_pauses:
                    self._try_component(self._gc_tracker.install)
                self._try_component(self._writer.start)
                if self._config.sampler.enabled:
                    self._try_component(self._start_sampler)
            if self._event_loop_probe is not None:
                # No-op off-loop; repeated start inside a loop is supported.
                self._try_component(self._event_loop_probe.start)

    def _start_sampler(self) -> None:
        thread = threading.Thread(target=self._sampler_loop, name="perf-monitor-sampler", daemon=True)
        thread.start()
        self._sampler_thread = thread

    async def start_async(self) -> None:
        """Start synchronous components plus optional cooperative event-loop lag probe."""
        self.start()

    def __enter__(self) -> PerfHub:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()

    async def __aenter__(self) -> PerfHub:
        await self.start_async()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def register_probe(self, probe: PerfProbe) -> None:
        name = probe.probe_name
        with self._probes_lock:
            if self._probes.get(name) is probe:
                return
            self._probes[name] = probe
            self._probe_names = tuple(sorted(self._probes))
            with self._health_lock:
                self._cached_probes.pop(name, None)

    def unregister_probe(self, probe_name: str, *, expected: PerfProbe | None = None) -> None:
        with self._probes_lock:
            if expected is None or self._probes.get(probe_name) is expected:
                if self._probes.pop(probe_name, None) is not None:
                    self._probe_names = tuple(sorted(self._probes))
                    with self._health_lock:
                        self._cached_probes.pop(probe_name, None)

    def list_probes(self) -> tuple[str, ...]:
        with self._probes_lock:
            return self._probe_names

    def register_sink(self, sink: PerfSink) -> None:
        self._mailbox.register(sink)

    def unregister_sink(self, sink: PerfSink) -> None:
        self._mailbox.unregister(sink)

    def record_anomaly(self, record: PerfAnomalyRecord) -> bool:
        """Malformed diagnostics can be dropped, never raised into an observed operation."""
        try:
            return self._record_anomaly(record)
        except Exception:
            self._count_error()
            return False

    def _record_anomaly(self, record: PerfAnomalyRecord) -> bool:
        if self._closed:
            return False
        if not self._evaluator.allow_alert(record.dedup_key):
            return False

        sanitized_context = sanitize_perf_context(
            record.context,
            max_string_length=self._config.writer.max_string_length,
        )
        sanitized_msg = record.message[: self._config.writer.max_string_length]
        ts = record.timestamp or time.time()
        clean_record = PerfAnomalyRecord(
            category=record.category,
            name=record.name,
            severity=record.severity,
            duration_ms=record.duration_ms,
            message=sanitized_msg,
            context=sanitized_context,
            timestamp=ts,
            dedup_key=record.dedup_key,
        )

        with self._anomaly_lock:
            if len(self._anomalies) >= self._config.thresholds.anomaly_ring_capacity:
                self._anomaly_dropped_total += 1
            self._anomalies.append(clean_record)

        perf_rec = self._build_perf_record(
            category=clean_record.category.value,
            name=clean_record.name,
            severity=clean_record.severity.value,
            duration_ms=clean_record.duration_ms,
            context={"message": clean_record.message, **clean_record.context},
            epoch_ts=ts,
        )
        self._emit_record(perf_rec)
        return True

    def recent_anomalies(self, limit: int = 50) -> list[PerfAnomalyRecord]:
        cap = max(1, int(limit))
        with self._anomaly_lock:
            items = list(self._anomalies)
        return list(reversed(items[-cap:]))

    def list_stuck_operations(self, min_elapsed_ms: float | None = None) -> list[PerfStuckOperation]:
        threshold = (
            float(min_elapsed_ms)
            if min_elapsed_ms is not None
            else self._config.thresholds.stuck_op_min_elapsed_ms
        )
        with self._probes_lock:
            probes = list(self._probes.items())
        out: list[PerfStuckOperation] = []
        for name, probe in probes:
            try:
                snap = probe.collect_snapshot()
                for op in snap.stuck_operations:
                    if op.elapsed_ms >= threshold:
                        out.append(op)
            except Exception:
                self._count_error()
        out.sort(key=lambda op: op.elapsed_ms, reverse=True)
        return out

    def snapshot(self) -> PerfSystemSnapshot:
        """Sample the process and probes, refresh cached health, and emit health transitions."""
        missing: list[str] = []
        try:
            process_snap = self._process_sampler.sample()
        except Exception as exc:
            self._count_error()
            process_snap = None
            missing.append(f"process_sample_error:{type(exc).__name__}")
        try:
            writer_snap = self._writer.health_snapshot()
        except Exception as exc:
            self._count_error()
            writer_snap = None
            missing.append(f"writer_health_error:{type(exc).__name__}")
        with self._probes_lock:
            probes = list(self._probes.items())

        probe_snaps: dict[str, PerfProbeSnapshot] = {}
        cached: dict[str, CachedPerfProbeSnapshot] = {}
        for name, probe in probes:
            try:
                sample = probe.collect_snapshot()
                cached[name] = CachedPerfProbeSnapshot.from_sample(sample)
            except Exception as exc:
                self._count_error()
                error_type = type(exc).__name__
                sample = PerfProbeSnapshot(
                    name=name,
                    health_state=PerfHealthState.DEGRADED,
                    health_reasons=(f"probe_collect_error:{error_type}",),
                    timestamp=time.time(),
                )
                cached[name] = CachedPerfProbeSnapshot.from_sample(sample, error_type=error_type)
            probe_snaps[name] = sample

        try:
            next_state, primary_bottleneck, reasons = self._evaluator.evaluate(
                process=process_snap, probes=probe_snaps,
            )
        except Exception as exc:
            self._count_error()
            next_state, primary_bottleneck, reasons = PerfHealthState.DEGRADED, "perf_monitor_unavailable", ()
            missing.append(f"evaluation_error:{type(exc).__name__}")
        if missing:
            if next_state == PerfHealthState.HEALTHY:
                next_state, primary_bottleneck = PerfHealthState.DEGRADED, "perf_monitor_unavailable"
            reasons += tuple(missing)
        health_changed_from: PerfHealthState | None = None
        with self._probes_lock, self._health_lock:
            # A slow collection must not resurrect a probe detached or replaced while it ran.
            self._cached_probes = {name: cached[name] for name, probe in probes if self._probes.get(name) is probe}
            prev_state = self._health_state
            self._health_state = next_state
            self._primary_bottleneck = primary_bottleneck
            self._health_reasons = reasons
            if next_state != prev_state:
                health_changed_from = prev_state

        if health_changed_from is not None:
            severity = (
                PerfSeverity.ERROR
                if next_state == PerfHealthState.OVERLOADED
                else (PerfSeverity.WARNING if next_state == PerfHealthState.DEGRADED else PerfSeverity.INFO)
            )
            self._emit_record(
                self._build_perf_record(
                    category=PerfCategory.ALERT.value,
                    name="perf_monitor.health_changed",
                    severity=severity.value,
                    context={
                        "prev_state": health_changed_from.value,
                        "curr_state": next_state.value,
                        "primary_bottleneck": primary_bottleneck,
                        "reasons": list(reasons),
                    },
                )
            )
            self._mailbox.post(
                lambda sink: sink.on_health_changed(
                    health_changed_from,
                    next_state,
                    primary_bottleneck,
                    list(reasons),
                )
            )

        with self._anomaly_lock:
            anomaly_dropped = self._anomaly_dropped_total
        sink_errors, sink_drops = self._mailbox.counts()
        with self._errors_lock:
            sink_errors += self._component_errors

        return PerfSystemSnapshot(
            session_id=self._session_id,
            health_state=next_state,
            primary_bottleneck=primary_bottleneck,
            health_reasons=reasons,
            process=process_snap,
            probes=probe_snaps,
            writer_health=writer_snap,
            anomaly_dropped_total=anomaly_dropped,
            sink_error_total=sink_errors,
            sink_dropped_total=sink_drops,
            timestamp=time.time(),
        )

    def emit_periodic_sample(self) -> PerfSystemSnapshot:
        """Collect system snapshot once, persist periodic Schema v1 records, and notify sinks."""
        snap = self.snapshot()
        if snap.process is not None:
            self._emit_process(snap.process, snap)
        for probe_name, probe in sorted(snap.probes.items()):
            self._try_component(self._emit_probe, probe_name, probe, snap.timestamp)
        if snap.writer_health is not None:
            self._emit_writer_health(snap.writer_health, snap)
        self._mailbox.post(lambda sink: sink.on_snapshot(snap))
        return snap

    def _emit_process(self, proc: ProcessResourceSnapshot, snap: PerfSystemSnapshot) -> None:
        proc_rec = self._build_perf_record(
            category=PerfCategory.PROCESS.value,
            name="process.resources",
            severity=(
                PerfSeverity.WARNING.value
                if snap.primary_bottleneck and snap.primary_bottleneck.startswith("process_")
                else PerfSeverity.INFO.value
            ),
            stats={
                "pid": proc.pid,
                "rss_bytes": proc.rss_bytes,
                "private_bytes": proc.private_bytes,
                "cpu_percent": proc.cpu_percent,
                "thread_count": proc.thread_count,
                "open_handles_or_fds": proc.open_handles_or_fds,
                "asyncio_task_count": proc.asyncio_task_count,
                "gc": {
                    "gen0": proc.gc.gen0_count,
                    "gen1": proc.gc.gen1_count,
                    "gen2": proc.gc.gen2_count,
                    "pause_count": proc.gc.pause_count,
                    "pause_total_ms": proc.gc.pause_total_ms,
                    "pause_max_ms": proc.gc.pause_max_ms,
                    "last_pause_ms": proc.gc.last_pause_ms,
                },
            },
            epoch_ts=snap.timestamp,
        )
        self._emit_record(proc_rec)

    def _emit_probe(self, name: str, probe: PerfProbeSnapshot, timestamp: float) -> None:
        category = name if name in ("file_io", "event_loop", "sqlite") else PerfCategory.PROBE.value
        severity = {PerfHealthState.OVERLOADED: PerfSeverity.ERROR,
                    PerfHealthState.DEGRADED: PerfSeverity.WARNING}.get(probe.health_state, PerfSeverity.INFO)
        self._emit_record(self._build_perf_record(
            category=category, name=f"{name}.summary", severity=severity.value,
            stats={
                "health_state": probe.health_state.value, "health_reasons": list(probe.health_reasons),
                "stage_latencies": {k: v.to_dict() for k, v in probe.stage_latencies.items()},
                "gauges": dict(probe.gauges), "stuck_count": len(probe.stuck_operations),
            },
            context=sanitize_perf_context(probe.details, max_string_length=self._config.writer.max_string_length),
            epoch_ts=timestamp,
        ))

    def _emit_writer_health(self, wh: PerfWriterHealthSnapshot, snap: PerfSystemSnapshot) -> None:
        writer_rec = self._build_perf_record(
            category=PerfCategory.MONITOR.value,
            name="perf_monitor.writer_health",
            severity=(
                PerfSeverity.WARNING.value
                if (wh.consecutive_failures > 0 or wh.dropped_records_total > 0)
                else PerfSeverity.INFO.value
            ),
            stats={
                "queue_depth": wh.queue_depth,
                "max_queue_size": wh.max_queue_size,
                "written_records_total": wh.written_records_total,
                "written_batches_total": wh.written_batches_total,
                "dropped_records_total": wh.dropped_records_total,
                "write_failures_total": wh.write_failures_total,
                "consecutive_failures": wh.consecutive_failures,
                "rotation_count_total": wh.rotation_count_total,
                "last_flush_ms": wh.last_flush_ms,
                "anomaly_dropped_total": snap.anomaly_dropped_total,
                "sink_error_total": snap.sink_error_total,
                "sink_dropped_total": snap.sink_dropped_total,
            },
            epoch_ts=snap.timestamp,
        )
        self._emit_record(writer_rec)

    def flush(self, *, timeout_seconds: float = 2.0) -> bool:
        try:
            return self._writer.flush(timeout_seconds=timeout_seconds)
        except Exception:
            self._count_error()
            return False

    async def aflush(self, *, timeout_seconds: float = 2.0) -> bool:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, partial(self.flush, timeout_seconds=timeout_seconds))

    def close(self, *, timeout_seconds: float = 2.0) -> None:
        thread: threading.Thread | None
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            thread = self._sampler_thread
            self._sampler_thread = None

        deadline = time.monotonic() + max(0.0, timeout_seconds)
        if self._event_loop_probe is not None:
            self._try_component(self._event_loop_probe.request_stop)
        if self._gc_tracker is not None:
            self._try_component(self._gc_tracker.uninstall)
        if thread is not None and thread is not threading.current_thread():
            self._try_component(thread.join, timeout=max(0.0, deadline - time.monotonic()))
        self._try_component(self._writer.close, timeout_seconds=max(0.0, deadline - time.monotonic()))
        self._mailbox.close(timeout_seconds=max(0.0, deadline - time.monotonic()))

    async def aclose(self, *, timeout_seconds: float = 2.0) -> None:
        with self._lifecycle_lock:
            self._closing = True
        try:
            if self._event_loop_probe is not None:
                await self._event_loop_probe.astop()
        except Exception:
            self._count_error()
        finally:
            # Even a broken probe or caller cancellation must not skip the owned writer/GC cleanup.
            await asyncio.to_thread(self.close, timeout_seconds=timeout_seconds)

    def _sampler_loop(self) -> None:
        interval = self._config.sampler.sample_interval_seconds
        while not self._stop_event.is_set():
            try:
                self.emit_periodic_sample()
            except Exception:
                self._count_error()
            if self._stop_event.wait(timeout=interval):
                break

    def _build_perf_record(
        self,
        *,
        category: str,
        name: str,
        severity: str,
        value: float | int | None = None,
        unit: str | None = None,
        duration_ms: float | None = None,
        stats: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        epoch_ts: float | None = None,
    ) -> PerfRecord:
        return PerfRecord(
            schema_version=1,
            timestamp=utc_iso_from_epoch(epoch_ts),
            monotonic_ms=time.perf_counter() * 1000.0,
            session_id=self._session_id,
            source="backend",
            release=self._config.release,
            mode=self._config.mode,
            category=category,
            name=name,
            severity=severity,
            value=value,
            unit=unit,
            duration_ms=duration_ms,
            stats=stats,
            context=context,
        )

    def _emit_record(self, record: PerfRecord) -> None:
        self._try_component(self._writer.enqueue, record)
        self._mailbox.post(lambda sink: sink.on_record(record))

    def _try_component(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
        try:
            fn(*args, **kwargs)
        except Exception:
            self._count_error()

    def _count_error(self) -> None:
        with self._errors_lock:
            self._component_errors += 1
