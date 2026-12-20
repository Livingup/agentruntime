"""Unidirectional telemetry adapter bridging LocalSqliteEngine public contracts into PerfHub."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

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
from agent_runtime.sqlite_engine import (
    BaseSqliteTelemetryObserver,
    SlowSqlRecord,
    SqliteEngineMetricsSnapshot,
    SqliteHealthState,
    WalAlertRecord,
)


def _map_health_state(state: SqliteHealthState) -> PerfHealthState:
    if state == SqliteHealthState.OVERLOADED:
        return PerfHealthState.OVERLOADED
    if state == SqliteHealthState.DEGRADED:
        return PerfHealthState.DEGRADED
    return PerfHealthState.HEALTHY


@dataclass(slots=True)
class _SlowOpBucket:
    last_emit_mono: float
    suppressed: int = 0


def _dominant_slow_stage(record: SlowSqlRecord) -> str:
    candidates = (
        ("fair_queue_wait_ms", float(record.fair_queue_wait_ms)),
        ("db_queue_wait_ms", float(record.db_queue_wait_ms)),
        ("lease_or_busy_wait_ms", float(record.lease_or_busy_wait_ms)),
        ("sqlite_exec_ms", float(record.sqlite_exec_ms)),
    )
    best_name, _ = max(candidates, key=lambda item: item[1])
    return best_name


class SqlitePerfAdapter(BaseSqliteTelemetryObserver):
    """Bridges SqliteEngineService / SqliteEngineGateway telemetry into PerfHub without reverse dependencies."""

    _MAX_THROTTLE_KEYS = 256

    def __init__(
        self,
        *,
        hub: PerfHub,
        telemetry_port: Any,
        probe_name: str = "sqlite",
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
        self._slow_op_buckets: OrderedDict[tuple[str, str, str, str], _SlowOpBucket] = OrderedDict()
        self._slow_op_suppressed_total = 0

    @property
    def probe_name(self) -> str:
        return self._probe_name

    @classmethod
    def attach(
        cls,
        hub: PerfHub,
        sqlite_engine: Any,
        *,
        probe_name: str = "sqlite",
        stuck_min_elapsed_ms: float | None = None,
        slow_op_throttle_window_seconds: float = 1.0,
    ) -> SqlitePerfAdapter:
        """Attach an existing SqliteEngineService / SqliteEngineGateway / SqliteTelemetryFacade to PerfHub."""
        telemetry_port = getattr(sqlite_engine, "telemetry", sqlite_engine)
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

    def on_slow_operation(self, record: SlowSqlRecord) -> None:
        dominant_stage = _dominant_slow_stage(record)
        throttle_key = (record.db_id, record.sql_fingerprint, dominant_stage, record.status)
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
            "db_id": record.db_id,
            "lane": record.lane,
            "operation": record.operation,
            "sql_fingerprint": record.sql_fingerprint,
            "dominant_stage": dominant_stage,
            "suppressed_since_last": suppressed_since_last,
            "has_full_table_scan": record.has_full_table_scan,
            "batch_size": record.batch_size,
            "caller_id": record.caller_id,
            "fair_queue_wait_ms": record.fair_queue_wait_ms,
            "db_queue_wait_ms": record.db_queue_wait_ms,
            "lease_or_busy_wait_ms": record.lease_or_busy_wait_ms,
            "sqlite_exec_ms": record.sqlite_exec_ms,
            "status": record.status,
            "error_code": record.error_code,
        }
        if record.trace_id:
            anomaly_context["trace_id"] = record.trace_id

        self._hub.record_anomaly(
            PerfAnomalyRecord(
                category=PerfCategory.SQLITE,
                name="sqlite.slow_op",
                severity=PerfSeverity.WARNING,
                duration_ms=record.total_ms,
                message=f"Slow sqlite {record.db_id}.{record.operation} ({record.total_ms:.2f}ms)",
                context=anomaly_context,
                timestamp=record.timestamp,
                dedup_key=None,
            )
        )

    def on_wal_alert(self, record: WalAlertRecord) -> None:
        with self._lock:
            if self._detached:
                return
        severity = (
            PerfSeverity.ERROR
            if record.wal_size_bytes >= record.wal_hard_limit_bytes
            else PerfSeverity.WARNING
        )
        self._hub.record_anomaly(
            PerfAnomalyRecord(
                category=PerfCategory.SQLITE,
                name="sqlite.wal_alert",
                severity=severity,
                duration_ms=record.longest_open_read_tx_ms,
                message=f"SQLite WAL alert on {record.db_id}: {record.reason}",
                context={
                    "db_id": record.db_id,
                    "wal_size_bytes": record.wal_size_bytes,
                    "wal_hard_limit_bytes": record.wal_hard_limit_bytes,
                    "checkpoint_busy": record.checkpoint_busy,
                    "longest_open_read_tx_ms": record.longest_open_read_tx_ms,
                    "reason": record.reason,
                },
                timestamp=record.timestamp,
                dedup_key=f"sqlite.wal_alert.{record.db_id}",
            )
        )

    def on_health_state_changed(
        self,
        prev_state: SqliteHealthState,
        new_state: SqliteHealthState,
        reasons: list[str],
    ) -> None:
        with self._lock:
            if self._detached:
                return
        severity = (
            PerfSeverity.ERROR
            if new_state == SqliteHealthState.OVERLOADED
            else (PerfSeverity.WARNING if new_state == SqliteHealthState.DEGRADED else PerfSeverity.INFO)
        )
        self._hub.record_anomaly(
            PerfAnomalyRecord(
                category=PerfCategory.ALERT,
                name="sqlite.health_changed",
                severity=severity,
                duration_ms=None,
                message=f"sqlite health changed {prev_state.value} -> {new_state.value}",
                context={
                    "prev_state": prev_state.value,
                    "curr_state": new_state.value,
                    "reasons": list(reasons),
                },
                timestamp=time.time(),
                dedup_key=None,
            )
        )

    def collect_snapshot(self) -> PerfProbeSnapshot:
        snap: SqliteEngineMetricsSnapshot = self._telemetry_port.snapshot()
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
        stage_latencies["wal_checkpoint_ms"] = PerfLatencySummary(
            count=snap.wal_checkpoint_latency_ms.count,
            p50_ms=snap.wal_checkpoint_latency_ms.p50_ms,
            p95_ms=snap.wal_checkpoint_latency_ms.p95_ms,
            p99_ms=snap.wal_checkpoint_latency_ms.p99_ms,
            max_ms=snap.wal_checkpoint_latency_ms.max_ms,
        )

        with self._lock:
            slow_suppressed_total = self._slow_op_suppressed_total

        total_wal_size_bytes = sum(db.wal_size_bytes for db in snap.databases.values())
        total_writes = sum(db.writes_total for db in snap.databases.values())
        total_reads = sum(db.reads_total for db in snap.databases.values())
        total_write_dropped = sum(db.write_dropped_total for db in snap.databases.values())
        total_busy_errors = sum(db.busy_error_total for db in snap.databases.values())

        gauges: dict[str, float | int] = {
            "inflight_count": snap.inflight_count,
            "active_cold_db_locks": snap.active_cold_db_locks,
            "longest_open_read_tx_ms": snap.longest_open_read_tx_ms,
            "singleflight_saved_total": snap.singleflight_saved_total,
            "read_interrupted_total": snap.read_interrupted_total,
            "sqlite_telemetry_dropped_total": snap.telemetry_dropped_total,
            "slow_op_suppressed_total": slow_suppressed_total,
            "total_wal_size_bytes": total_wal_size_bytes,
            "total_writes": total_writes,
            "total_reads": total_reads,
            "total_write_dropped": total_write_dropped,
            "total_busy_errors": total_busy_errors,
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
                target_hint=f"{op.db_id}:{op.sql_fingerprint}",
                caller_id=op.caller_id,
            )
            for op in stuck_raw
        )

        details = {
            "databases": {
                db_id: {
                    "tier": d.tier,
                    "write_queue_depth": d.write_queue_depth,
                    "max_pending_writes": d.max_pending_writes,
                    "write_queue_ratio": d.write_queue_ratio,
                    "writes_total": d.writes_total,
                    "commits_total": d.commits_total,
                    "avg_batch_tx_size": d.avg_batch_tx_size,
                    "write_dropped_total": d.write_dropped_total,
                    "busy_error_total": d.busy_error_total,
                    "reads_total": d.reads_total,
                    "read_interrupted_total": d.read_interrupted_total,
                    "wal_size_bytes": d.wal_size_bytes,
                    "wal_checkpoint_total": d.wal_checkpoint_total,
                    "wal_checkpoint_blocked_total": d.wal_checkpoint_blocked_total,
                    "current_write_epoch": d.current_write_epoch,
                }
                for db_id, d in snap.databases.items()
            },
            "top_callers_by_inflight": [
                {"caller_id": c.caller_id, "inflight": c.inflight, "total_ops": c.total_ops}
                for c in snap.top_callers_by_inflight
            ],
            "top_callers_by_ops": [
                {"caller_id": c.caller_id, "inflight": c.inflight, "total_ops": c.total_ops}
                for c in snap.top_callers_by_ops
            ],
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
