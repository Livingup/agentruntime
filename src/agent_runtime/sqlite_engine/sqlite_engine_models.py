"""Domain value objects, enums, maintenance SPI, and telemetry contracts for LocalSqliteEngine SDK."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable


class DatabaseTier(str, Enum):
    """Storage tier governing writer concurrency and WAL maintenance strategy."""

    HOT = "hot"
    COLD = "cold"


class SynchronousMode(str, Enum):
    """SQLite synchronous pragma level."""

    NORMAL = "NORMAL"
    FULL = "FULL"


class WriteBackpressurePolicy(str, Enum):
    """Overflow handling strategies for bounded SQLite write queues."""

    REJECT_NEWEST = "reject_newest"
    WAIT_WITH_TIMEOUT = "wait_with_timeout"
    BLOCK_ASYNC = "block_async"


class ReadLane(str, Enum):
    """Physical read bulkhead lane selection."""

    FAST = "fast"
    HEAVY = "heavy"


class SqliteHealthState(str, Enum):
    """Health grade reported by LocalSqliteEngine self-monitoring."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    OVERLOADED = "overloaded"


@dataclass(frozen=True, slots=True)
class CallContext:
    """Caller identity and tracing context propagated across async/thread boundaries."""

    caller_id: str = "default"
    operation_name: str = ""
    trace_id: str | None = None
    deadline_ms: int | None = None

    def __post_init__(self) -> None:
        if not self.caller_id or not self.caller_id.strip():
            raise ValueError("CallContext.caller_id must not be blank.")
        if self.deadline_ms is not None and self.deadline_ms <= 0:
            raise ValueError("CallContext.deadline_ms must be > 0 when specified.")


@dataclass(frozen=True, slots=True)
class LatencySummary:
    """Quantile summary computed from bounded log-bucket histograms."""

    count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True, slots=True)
class WriteReceipt:
    """Receipt returned once a write statement or transaction is committed to SQLite WAL."""

    db_id: str
    write_epoch: int
    rowcount: int
    lastrowid: int | None
    batch_size: int
    total_ms: float
    fair_queue_wait_ms: float = 0.0
    db_queue_wait_ms: float = 0.0
    lease_or_busy_wait_ms: float = 0.0
    sqlite_exec_ms: float = 0.0


@dataclass(frozen=True, slots=True)
class WriteEnqueueAck:
    """Non-blocking acknowledgement returned by buffered async enqueue_write."""

    accepted: bool
    dropped: bool
    db_id: str
    write_epoch: int | None
    dropped_reason: str | None = None


@dataclass(frozen=True, slots=True)
class QueryResult:
    """Immutable result snapshot returned by concurrent read queries."""

    db_id: str
    lane: Literal["fast", "heavy"]
    rows: tuple[tuple[Any, ...], ...]
    columns: tuple[str, ...]
    row_count: int
    write_epoch_observed: int
    singleflight_shared: bool
    total_ms: float


@dataclass(frozen=True, slots=True)
class WalStatusSnapshot:
    """Result and size measurement after inspecting or checkpointing a database WAL."""

    db_id: str
    wal_size_bytes: int
    shm_size_bytes: int
    db_size_bytes: int
    busy: int
    log_frames: int
    checkpointed_frames: int
    duration_ms: float
    timestamp: float


@dataclass(frozen=True, slots=True)
class WalAlertRecord:
    """Alert emitted when WAL size crosses hard limits or checkpoints are repeatedly blocked."""

    db_id: str
    wal_size_bytes: int
    wal_hard_limit_bytes: int
    checkpoint_busy: int
    longest_open_read_tx_ms: float
    reason: str
    timestamp: float


@dataclass(frozen=True, slots=True)
class PoolMetricsSnapshot:
    """Runtime utilization snapshot of a thread pool / writer queue."""

    pool_name: str
    active_workers: int
    max_workers: int
    pending_count: int
    max_pending: int
    waiting_count: int
    rejected_total: int
    timeout_total: int
    utilization_ratio: float


@dataclass(frozen=True, slots=True)
class DatabaseMetricsSnapshot:
    """Per-database runtime metrics snapshot."""

    db_id: str
    tier: str
    write_queue_depth: int
    max_pending_writes: int
    write_queue_ratio: float
    writes_total: int
    commits_total: int
    avg_batch_tx_size: float
    write_dropped_total: int
    busy_error_total: int
    reads_total: int
    read_interrupted_total: int
    wal_size_bytes: int
    wal_checkpoint_total: int
    wal_checkpoint_blocked_total: int
    current_write_epoch: int
    closed: bool


@dataclass(frozen=True, slots=True)
class CallerStatsSnapshot:
    """Per-caller aggregate usage snapshot for noisy-neighbor attribution."""

    caller_id: str
    inflight: int
    total_ops: int


@dataclass(frozen=True, slots=True)
class InFlightSqlSnapshot:
    """Point-in-time snapshot of an active SQL operation."""

    op_id: str
    db_id: str
    operation: str
    lane: str
    sql_fingerprint: str
    phase: str
    elapsed_ms: float
    worker_thread: str | None
    caller_id: str


@dataclass(frozen=True, slots=True)
class SlowSqlRecord:
    """Sanitized record of an operation exceeding slow thresholds."""

    op_id: str
    db_id: str
    operation: str
    lane: str
    sql_fingerprint: str
    caller_id: str
    fair_queue_wait_ms: float
    db_queue_wait_ms: float
    lease_or_busy_wait_ms: float
    sqlite_exec_ms: float
    total_ms: float
    batch_size: int
    has_full_table_scan: bool | None
    status: str
    error_code: str | None
    timestamp: float
    trace_id: str | None = None


@dataclass(frozen=True, slots=True)
class SqlSpanRecord:
    """Completed SQL operation span emitted to telemetry observers."""

    op_id: str
    db_id: str
    operation: str
    lane: str
    sql_fingerprint: str
    caller_id: str
    fair_queue_wait_ms: float
    db_queue_wait_ms: float
    lease_or_busy_wait_ms: float
    sqlite_exec_ms: float
    total_ms: float
    batch_size: int
    has_full_table_scan: bool | None
    status: str
    error_code: str | None
    timestamp: float
    trace_id: str | None = None


@dataclass(frozen=True, slots=True)
class SqliteEngineMetricsSnapshot:
    """Complete O(1) snapshot of LocalSqliteEngine self-monitoring metrics."""

    health_state: SqliteHealthState
    health_reasons: tuple[str, ...]
    stage_latencies: dict[str, LatencySummary]
    wal_checkpoint_latency_ms: LatencySummary
    pools: dict[str, PoolMetricsSnapshot]
    databases: dict[str, DatabaseMetricsSnapshot]
    inflight_count: int
    active_cold_db_locks: int
    longest_open_read_tx_ms: float
    singleflight_saved_total: int
    read_interrupted_total: int
    telemetry_dropped_total: int
    observer_error_total: int
    top_callers_by_inflight: tuple[CallerStatsSnapshot, ...]
    top_callers_by_ops: tuple[CallerStatsSnapshot, ...]
    timestamp: float


@runtime_checkable
class MaintenanceLeasePort(Protocol):
    """Optional external lease coordinator port (e.g. SqliteMaintenanceCoordinator)."""

    def operation_lease(self, db_path: Path) -> AbstractContextManager[None]: ...


class NoopMaintenanceLease:
    """Default no-op maintenance lease used when standalone sqlite_engine runs uncoupled."""

    def operation_lease(self, db_path: Path) -> AbstractContextManager[None]:
        del db_path
        return nullcontext()


@runtime_checkable
class SqliteTelemetryObserver(Protocol):
    """Non-blocking external telemetry bridge SPI."""

    def on_metrics_snapshot(self, snapshot: SqliteEngineMetricsSnapshot) -> None: ...

    def on_slow_operation(self, record: SlowSqlRecord) -> None: ...

    def on_wal_alert(self, record: WalAlertRecord) -> None: ...

    def on_health_state_changed(
        self,
        prev_state: SqliteHealthState,
        new_state: SqliteHealthState,
        reasons: list[str],
    ) -> None: ...

    def on_span_finished(self, span: SqlSpanRecord) -> None: ...


class BaseSqliteTelemetryObserver:
    """Convenience base class with no-op default hook implementations."""

    def on_metrics_snapshot(self, snapshot: SqliteEngineMetricsSnapshot) -> None:
        del snapshot

    def on_slow_operation(self, record: SlowSqlRecord) -> None:
        del record

    def on_wal_alert(self, record: WalAlertRecord) -> None:
        del record

    def on_health_state_changed(
        self,
        prev_state: SqliteHealthState,
        new_state: SqliteHealthState,
        reasons: list[str],
    ) -> None:
        del prev_state, new_state, reasons

    def on_span_finished(self, span: SqlSpanRecord) -> None:
        del span


def _prom_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def render_sqlite_prometheus_metrics(snapshot: SqliteEngineMetricsSnapshot) -> str:
    """Render SqliteEngineMetricsSnapshot in Prometheus text exposition format."""
    health_num = 0
    if snapshot.health_state == SqliteHealthState.DEGRADED:
        health_num = 1
    elif snapshot.health_state == SqliteHealthState.OVERLOADED:
        health_num = 2

    lines: list[str] = [
        "# HELP sqlite_engine_health_state Health state (0=healthy,1=degraded,2=overloaded)",
        "# TYPE sqlite_engine_health_state gauge",
        f"sqlite_engine_health_state {health_num}",
    ]

    lines.extend(
        [
            "# HELP sqlite_engine_inflight_ops Current active SQL operations",
            "# TYPE sqlite_engine_inflight_ops gauge",
            f"sqlite_engine_inflight_ops {snapshot.inflight_count}",
            "# HELP sqlite_engine_longest_open_read_tx_ms Longest currently open read transaction in ms",
            "# TYPE sqlite_engine_longest_open_read_tx_ms gauge",
            f"sqlite_engine_longest_open_read_tx_ms {snapshot.longest_open_read_tx_ms:.4f}",
            "# HELP sqlite_engine_read_interrupted_total Total read queries interrupted on timeout/cancel",
            "# TYPE sqlite_engine_read_interrupted_total counter",
            f"sqlite_engine_read_interrupted_total {snapshot.read_interrupted_total}",
            "# HELP sqlite_engine_singleflight_saved_total Total duplicate reads collapsed by Singleflight",
            "# TYPE sqlite_engine_singleflight_saved_total counter",
            f"sqlite_engine_singleflight_saved_total {snapshot.singleflight_saved_total}",
            "# HELP sqlite_engine_active_cold_db_locks Current held cold DB coroutine locks",
            "# TYPE sqlite_engine_active_cold_db_locks gauge",
            f"sqlite_engine_active_cold_db_locks {snapshot.active_cold_db_locks}",
        ]
    )

    lines.append("# HELP sqlite_engine_stage_latency_ms Stage latency quantiles in ms")
    lines.append("# TYPE sqlite_engine_stage_latency_ms summary")
    for stage, summary in sorted(snapshot.stage_latencies.items()):
        s_esc = _prom_escape(stage)
        lines.append(f'sqlite_engine_stage_latency_ms{{stage="{s_esc}",quantile="0.5"}} {summary.p50_ms:.4f}')
        lines.append(f'sqlite_engine_stage_latency_ms{{stage="{s_esc}",quantile="0.95"}} {summary.p95_ms:.4f}')
        lines.append(f'sqlite_engine_stage_latency_ms{{stage="{s_esc}",quantile="0.99"}} {summary.p99_ms:.4f}')
        lines.append(f'sqlite_engine_stage_latency_ms_count{{stage="{s_esc}"}} {summary.count}')

    lines.append("# HELP sqlite_engine_pool_utilization Worker utilization ratio per pool")
    lines.append("# TYPE sqlite_engine_pool_utilization gauge")
    for pool_name, pool in sorted(snapshot.pools.items()):
        p_esc = _prom_escape(pool_name)
        lines.append(f'sqlite_engine_pool_utilization{{pool="{p_esc}"}} {pool.utilization_ratio:.4f}')
        lines.append(f'sqlite_engine_pool_pending{{pool="{p_esc}"}} {pool.pending_count}')

    lines.append("# HELP sqlite_engine_db_wal_bytes WAL file size per database")
    lines.append("# TYPE sqlite_engine_db_wal_bytes gauge")
    for db_id, db_snap in sorted(snapshot.databases.items()):
        d_esc = _prom_escape(db_id)
        lines.append(f'sqlite_engine_db_wal_bytes{{db="{d_esc}"}} {db_snap.wal_size_bytes}')
        lines.append(f'sqlite_engine_db_write_queue_depth{{db="{d_esc}"}} {db_snap.write_queue_depth}')
        lines.append(f'sqlite_engine_db_avg_batch_tx_size{{db="{d_esc}"}} {db_snap.avg_batch_tx_size:.4f}')

    return "\n".join(lines) + "\n"
