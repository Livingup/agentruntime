"""Unidirectional telemetry adapter bridging LocalFileIO public contracts into PerfHub."""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import threading
import time
from typing import Any

from agent_runtime.file_io import (
    BaseTelemetryObserver,
    FileIoMetricsSnapshot,
    HealthState,
    SlowIoRecord,
)
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfCategory,
    PerfHealthState,
    PerfLatencySummary,
    PerfProbeSnapshot,
    PerfSeverity,
    PerfStuckOperation,
)
from agent_runtime.perf_monitor.perf_monitor_service import PerfHub


def _map_health_state(state: HealthState) -> PerfHealthState:
    if state == HealthState.OVERLOADED:
        return PerfHealthState.OVERLOADED
    if state == HealthState.DEGRADED:
        return PerfHealthState.DEGRADED
    return PerfHealthState.HEALTHY


@dataclass(slots=True)
class _SlowOpBucket:
    last_emit_mono: float
    suppressed: int = 0


_DEFAULT_SLOW_STAGE_THRESHOLDS: tuple[tuple[str, str, float], ...] = (
    ("fair_queue_wait_ms", "fair_queue_wait_ms", 100.0),
    ("pool_queue_wait_ms", "pool_queue_wait_ms", 200.0),
    ("path_lock_wait_ms", "path_lock_wait_ms", 100.0),
    ("os_syscall_exec_ms", "os_syscall_exec_ms", 500.0),
    ("append_fsync_ms", "append_fsync_ms", 100.0),
)


def _dominant_slow_stage(record: SlowIoRecord) -> str:
    candidates = (
        ("fair_queue_wait_ms", float(record.fair_queue_wait_ms)),
        ("pool_queue_wait_ms", float(record.pool_queue_wait_ms)),
        ("path_lock_wait_ms", float(record.path_lock_wait_ms)),
        ("os_syscall_exec_ms", float(record.os_syscall_exec_ms)),
        ("append_fsync_ms", float(record.append_fsync_ms)),
    )
    if record.win_retry_count > 0:
        any_stage_crossed = any(
            getattr(record, attr) >= threshold for attr, _, threshold in _DEFAULT_SLOW_STAGE_THRESHOLDS
        )
        if not any_stage_crossed:
            return "win_retry"
    best_name, best_val = max(candidates, key=lambda item: item[1])
    if best_val <= 0.0 and record.win_retry_count > 0:
        return "win_retry"
    return best_name


class FileIoPerfAdapter(BaseTelemetryObserver):
    """Bridges FileIoService / FileIoGateway telemetry into PerfHub without reverse dependencies."""

    _MAX_THROTTLE_KEYS = 256

    def __init__(
        self,
        *,
        hub: PerfHub,
        telemetry_port: Any,
        probe_name: str = "file_io",
        stuck_min_elapsed_ms: float = 1000.0,
        slow_op_throttle_window_seconds: float = 1.0,
    ) -> None:
        self._hub = hub
        self._telemetry_port = telemetry_port
        self._probe_name = probe_name
        self._stuck_min_elapsed_ms = float(stuck_min_elapsed_ms)
        self._slow_op_throttle_window_s = max(0.0, float(slow_op_throttle_window_seconds))
        self._lock = threading.Lock()
        self._detached = False
        self._slow_op_buckets: OrderedDict[tuple[str, str, str], _SlowOpBucket] = OrderedDict()
        self._slow_op_suppressed_total = 0

    @property
    def probe_name(self) -> str:
        return self._probe_name

    @classmethod
    def attach(
        cls,
        hub: PerfHub,
        file_io: Any,
        *,
        probe_name: str = "file_io",
        stuck_min_elapsed_ms: float | None = None,
        slow_op_throttle_window_seconds: float = 1.0,
    ) -> FileIoPerfAdapter:
        """Attach an existing FileIoService / FileIoGateway / TelemetryFacade to PerfHub."""
        telemetry_port = getattr(file_io, "telemetry", file_io)
        hub_cfg = getattr(hub, "config", None)
        effective_stuck_ms = (
            stuck_min_elapsed_ms
            if stuck_min_elapsed_ms is not None
            else (hub_cfg.thresholds.stuck_op_min_elapsed_ms if hub_cfg is not None else 1000.0)
        )
        adapter = cls(
            hub=hub,
            telemetry_port=telemetry_port,
            probe_name=probe_name,
            stuck_min_elapsed_ms=effective_stuck_ms,
            slow_op_throttle_window_seconds=slow_op_throttle_window_seconds,
        )
        try:
            telemetry_port.register_observer(adapter)
            hub.register_probe(adapter)
        except Exception:
            # Registration may throw after taking effect on either side.
            adapter.detach()
            raise
        return adapter

    def detach(self) -> None:
        with self._lock:
            if self._detached:
                return
            self._detached = True
        try:
            self._telemetry_port.unregister_observer(self)
        except Exception:
            pass
        self._hub.unregister_probe(self._probe_name, expected=self)

    def on_slow_operation(self, record: SlowIoRecord) -> None:
        dominant_stage = _dominant_slow_stage(record)
        throttle_key = (record.operation, dominant_stage, record.status)
        suppressed_since_last = 0
        now_mono = time.perf_counter()
        with self._lock:
            if self._detached:
                return
            if self._slow_op_throttle_window_s > 0.0:
                bucket = self._slow_op_buckets.get(throttle_key)
                if bucket is not None and (now_mono - bucket.last_emit_mono) < self._slow_op_throttle_window_s:
                    bucket.suppressed += 1
                    self._slow_op_suppressed_total += 1
                    self._slow_op_buckets.move_to_end(throttle_key)
                    return
                if bucket is not None:
                    suppressed_since_last = bucket.suppressed
                    bucket.last_emit_mono = now_mono
                    bucket.suppressed = 0
                    self._slow_op_buckets.move_to_end(throttle_key)
                else:
                    self._slow_op_buckets[throttle_key] = _SlowOpBucket(last_emit_mono=now_mono)
                    while len(self._slow_op_buckets) > self._MAX_THROTTLE_KEYS:
                        self._slow_op_buckets.popitem(last=False)

        anomaly_context: dict[str, Any] = {
            "op_id": record.op_id,
            "track": record.track,
            "operation": record.operation,
            "dominant_stage": dominant_stage,
            "suppressed_since_last": suppressed_since_last,
            "caller_id": record.caller_id,
            "path_hint": record.path_hint,
            "size_bytes": record.size_bytes,
            "fair_queue_wait_ms": record.fair_queue_wait_ms,
            "pool_queue_wait_ms": record.pool_queue_wait_ms,
            "path_lock_wait_ms": record.path_lock_wait_ms,
            "os_syscall_exec_ms": record.os_syscall_exec_ms,
            "append_fsync_ms": record.append_fsync_ms,
            "win_retry_count": record.win_retry_count,
            "status": record.status,
            "error_code": record.error_code,
            "pool_snapshot": record.pool_snapshot,
        }
        if record.trace_id:
            anomaly_context["trace_id"] = record.trace_id

        self._hub.record_anomaly(
            PerfAnomalyRecord(
                category=PerfCategory.FILE_IO,
                name="file_io.slow_op",
                severity=PerfSeverity.WARNING,
                duration_ms=record.total_ms,
                message=f"Slow file_io {record.operation} ({record.total_ms:.2f}ms)",
                context=anomaly_context,
                timestamp=record.timestamp,
                dedup_key=None,
            )
        )

    def on_health_state_changed(
        self,
        prev: HealthState,
        curr: HealthState,
        reasons: list[str],
    ) -> None:
        with self._lock:
            if self._detached:
                return
        severity = (
            PerfSeverity.ERROR
            if curr == HealthState.OVERLOADED
            else (PerfSeverity.WARNING if curr == HealthState.DEGRADED else PerfSeverity.INFO)
        )
        self._hub.record_anomaly(
            PerfAnomalyRecord(
                category=PerfCategory.ALERT,
                name="file_io.health_changed",
                severity=severity,
                duration_ms=None,
                message=f"file_io health changed {prev.value} -> {curr.value}",
                context={
                    "prev_state": prev.value,
                    "curr_state": curr.value,
                    "reasons": list(reasons),
                },
                timestamp=time.time(),
                dedup_key=None,
            )
        )

    def collect_snapshot(self) -> PerfProbeSnapshot:
        snap: FileIoMetricsSnapshot = self._telemetry_port.snapshot()
        stuck_raw = self._telemetry_port.list_stuck_operations(self._stuck_min_elapsed_ms)

        stage_latencies: dict[str, PerfLatencySummary] = {
            stage: PerfLatencySummary(
                count=summary.count,
                p50_ms=summary.p50_ms,
                p95_ms=summary.p95_ms,
                p99_ms=summary.p99_ms,
                max_ms=summary.max_ms,
            )
            for stage, summary in snap.stage_latencies.items()
        }
        stage_latencies["append_fsync_ms"] = PerfLatencySummary(
            count=snap.append_fsync_latency_ms.count,
            p50_ms=snap.append_fsync_latency_ms.p50_ms,
            p95_ms=snap.append_fsync_latency_ms.p95_ms,
            p99_ms=snap.append_fsync_latency_ms.p99_ms,
            max_ms=snap.append_fsync_latency_ms.max_ms,
        )

        with self._lock:
            slow_suppressed_total = self._slow_op_suppressed_total

        gauges: dict[str, float | int] = {
            "inflight_count": snap.inflight_count,
            "active_path_locks": snap.point_active_path_locks,
            "cache_bytes": snap.point_read_cache_bytes,
            "cache_entries": snap.point_read_cache_entries,
            "cache_hit_ratio": snap.point_read_cache_hit_ratio,
            "singleflight_saved_total": snap.point_read_singleflight_saved_total,
            "cas_conflict_total": snap.point_write_cas_conflict_total,
            "win_retry_total": snap.point_write_win_retry_total,
            "append_group_commit_ratio": snap.append_group_commit_ratio,
            "append_dropped_total": sum(snap.append_dropped_total.values()),
            "file_io_telemetry_dropped_total": snap.telemetry_dropped_total,
            "slow_op_suppressed_total": slow_suppressed_total,
        }
        for pool_name, pool in snap.pools.items():
            gauges[f"pool.{pool_name}.active_workers"] = pool.active_workers
            gauges[f"pool.{pool_name}.max_workers"] = pool.max_workers
            gauges[f"pool.{pool_name}.pending_count"] = pool.pending_count
            gauges[f"pool.{pool_name}.waiting_count"] = pool.waiting_count
            gauges[f"pool.{pool_name}.rejected_total"] = pool.rejected_total
            gauges[f"pool.{pool_name}.timeout_total"] = pool.timeout_total
            gauges[f"pool.{pool_name}.utilization_ratio"] = pool.utilization_ratio

        stuck_ops = tuple(
            PerfStuckOperation(
                op_id=op.op_id,
                probe_name=self._probe_name,
                operation=op.operation,
                phase=op.phase,
                elapsed_ms=op.elapsed_ms,
                worker_thread=op.worker_thread,
                target_hint=op.path_hint,
                caller_id=op.caller_id,
            )
            for op in stuck_raw
        )

        details = {
            "append_channels": {
                cid: {
                    "ready_queue_depth": ch.ready_queue_depth,
                    "max_pending_buffers": ch.max_pending_buffers,
                    "ready_queue_ratio": ch.ready_queue_ratio,
                    "bytes_written_total": ch.bytes_written_total,
                    "records_written_total": ch.records_written_total,
                    "fsync_count_total": ch.fsync_count_total,
                    "dropped_total": ch.dropped_total,
                    "rotation_count_total": ch.rotation_count_total,
                }
                for cid, ch in snap.append_channels.items()
            },
            "top_callers_by_inflight": [
                {
                    "caller_id": c.caller_id,
                    "inflight": c.inflight,
                    "total_ops": c.total_ops,
                    "total_bytes": c.total_bytes,
                }
                for c in snap.top_callers_by_inflight
            ],
            "top_callers_by_bytes": [
                {
                    "caller_id": c.caller_id,
                    "inflight": c.inflight,
                    "total_ops": c.total_ops,
                    "total_bytes": c.total_bytes,
                }
                for c in snap.top_callers_by_bytes
            ],
            "zerocopy_bytes_total": dict(snap.zerocopy_bytes_total),
        }

        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=_map_health_state(snap.health_state),
            health_reasons=snap.health_reasons,
            stage_latencies=stage_latencies,
            gauges=gauges,
            stuck_operations=stuck_ops,
            details=details,
            timestamp=snap.timestamp,
        )
