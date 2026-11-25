"""Domain value objects, enums, and telemetry snapshots for LocalFileIO SDK."""
from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Generic, Literal, Protocol, TypeVar, runtime_checkable


_T = TypeVar('_T')


class Durability(str, Enum):
    """Persistence guarantees for append and point write operations."""

    BUFFERED = "buffered"
    GROUP_SYNC = "group_sync"
    STRICT_ATOMIC = "strict_atomic"


class BackpressurePolicy(str, Enum):
    """Overflow handling strategies for bounded append queues."""

    DROP_NEWEST = "drop_newest"
    DROP_OLDEST = "drop_oldest"
    WAIT_WITH_TIMEOUT = "wait_with_timeout"
    BLOCK_ASYNC = "block_async"


class HealthState(str, Enum):
    """Health grade reported by LocalFileIO SDK self-monitoring."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    OVERLOADED = "overloaded"


@dataclass(frozen=True, slots=True)
class CallContext:
    """Caller identity and tracing context propagated across async/thread boundaries."""

    caller_id: str = "default"
    trace_id: str | None = None
    span_id: str | None = None
    deadline_ms: int | None = None

    def __post_init__(self) -> None:
        if not self.caller_id or not self.caller_id.strip():
            raise ValueError("CallContext.caller_id must not be blank.")
        if self.deadline_ms is not None and self.deadline_ms <= 0:
            raise ValueError("CallContext.deadline_ms must be > 0 when specified.")


@dataclass(frozen=True, slots=True)
class AtomicWriteOptions:
    """Optional local policy for one point write, not a replacement for SDK path policy.

    worker_scope receives the resolved target on the physical worker before mutation.
    Its enter may reject the commit; its exit must release any caller-owned reservation.
    It must not wait for another worker or re-enter the SDK. mode is subject to umask.
    require_absent publishes a new file only; an existing destination raises FileExistsError.
    It cannot be combined with an expected hash or modification time.
    """

    mode: int = 0o644
    worker_scope: Callable[[Path], AbstractContextManager[None]] | None = None
    require_absent: bool = False
    # Opt-in for opaque payloads: keep long staging, fsync and receipt hashing off the fast lane.
    route_by_payload: bool = False
    validate_before_publish: Callable[[Path], None] | None = None

    def __post_init__(self) -> None:
        if not 0 <= self.mode <= 0o777:
            raise ValueError('atomic write mode must be a permission mask between 0 and 0o777')


@dataclass(frozen=True, slots=True)
class FileStat:
    """Normalized immutable file metadata snapshot."""

    path: str
    size: int
    mtime_ns: int
    ctime_ns: int
    dev: int
    ino: int
    is_file: bool
    is_dir: bool
    is_symlink: bool


@dataclass(frozen=True, slots=True)
class ReadResult:
    """Result returned by PointStore point/range reads."""

    data: bytes
    stat: FileStat
    sha256: str
    cache_hit: bool
    coalesced: bool
    offset: int
    length: int


@dataclass(frozen=True, slots=True)
class WriteResult:
    """Result returned by atomic write/move operations."""

    path: str
    stat: FileStat
    sha256: str
    bytes_written: int
    write_epoch: int
    retries: int = 0
    created_parent_directory_count: int = 0


@dataclass(frozen=True, slots=True)
class FileUpdatePlan(Generic[_T]):
    """Transform one immutable version. None skips publication; b'' truncates.

    on_committed may record a successful publication but must not re-enter the SDK.
    It runs on the owning worker, never for previews, no-ops or failed writes.
    """

    result: _T
    replacement: bytes | None = None
    on_committed: Callable[[], None] | None = None


@dataclass(frozen=True, slots=True)
class VersionedDeleteOptions:
    """Require an existing regular file and a SHA-256 receipt, even for previews.

    validate_target is a repeatable, bounded workspace check before reads and unlink.
    worker_scope is entered once, on the physical worker that owns the final operation.
    Neither callback may wait for a worker or bypass the SDK's delete policy.
    """

    preview: bool = False
    validate_target: Callable[[Path], None] | None = None
    worker_scope: Callable[[Path], AbstractContextManager[None]] | None = None


@dataclass(frozen=True, slots=True)
class VersionedMoveOptions:
    """A missing destination digest means the destination MUST remain absent.

    A supplied digest requires an existing regular destination. Validate both names
    before hashing and again before publication. worker_scope claims physical work
    once; callbacks cannot mutate paths, submit work or wait on another worker.
    """

    expected_source_sha256: str | None = None
    expected_target_sha256: str | None = None
    preview: bool = False
    create_parents: bool = True
    validate_targets: Callable[[Path, Path], None] | None = None
    worker_scope: Callable[[], AbstractContextManager[None]] | None = None


@dataclass(frozen=True, slots=True)
class VersionedMoveResult:
    source_sha256: str
    target_old_sha256: str | None
    parent_directory_count: int
    moved: bool
    write_epoch: int


@dataclass(frozen=True, slots=True)
class DeleteResult:
    """A versioned preview has deleted=False, write_epoch=0 and the old digest."""

    path: str
    deleted: bool
    write_epoch: int
    old_sha256: str | None = None


@dataclass(frozen=True, slots=True)
class AppendAck:
    """Non-blocking acknowledgement returned by AppendChannel.try_append."""

    accepted: bool
    dropped: bool
    channel_id: str
    sequence: int | None
    dropped_reason: str | None = None


@dataclass(frozen=True, slots=True)
class AppendReceipt:
    """Durable/buffered receipt returned by async AppendChannel.append."""

    channel_id: str
    sequence: int
    bytes_written: int
    synced: bool
    group_commit_batch_size: int


@dataclass(frozen=True, slots=True)
class DirEntryInfo:
    """Directory entry emitted in batches by BulkScanner.iter_dir."""

    path: str
    name: str
    is_file: bool
    is_dir: bool
    is_symlink: bool
    size: int | None = None
    mtime_ns: int | None = None


@dataclass(frozen=True, slots=True)
class CopyResult:
    """Result returned by ZeroCopyOps.fast_copy."""

    src: str
    dst: str
    bytes_copied: int
    mode: Literal["reflink", "copy_file_range", "buffered"]


@dataclass(frozen=True, slots=True)
class LatencySummary:
    """Quantile summary computed from bounded log-bucket histograms."""

    count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True, slots=True)
class SlowIoRecord:
    """Diagnostic record captured only when an operation crosses slow thresholds."""

    op_id: str
    track: str
    operation: str
    caller_id: str
    trace_id: str | None
    path_hint: str
    size_bytes: int
    fair_queue_wait_ms: float
    pool_queue_wait_ms: float
    path_lock_wait_ms: float
    os_syscall_exec_ms: float
    append_fsync_ms: float
    win_retry_count: int
    total_ms: float
    status: str
    error_code: str | None
    pool_snapshot: dict[str, Any]
    timestamp: float


@dataclass(frozen=True, slots=True)
class InFlightOperationSnapshot:
    """Live snapshot of an active operation for stuck-I/O inspection."""

    op_id: str
    track: str
    operation: str
    caller_id: str
    path_hint: str
    phase: str
    elapsed_ms: float
    worker_thread: str | None
    trace_id: str | None


@dataclass(frozen=True, slots=True)
class IoSpanRecord:
    """Lightweight finished operation span bridged to external APM/tracing systems."""

    op_id: str
    track: str
    operation: str
    caller_id: str
    trace_id: str | None
    parent_span_id: str | None
    path_hint: str
    start_time: float
    duration_ms: float
    status: str
    error_code: str | None
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PoolMetricsSnapshot:
    """Utilization snapshot of a physical pool and its front-end FairScheduler."""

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
class AppendChannelMetricsSnapshot:
    """Runtime metrics snapshot for a single AppendChannel."""

    channel_id: str
    durability: str
    backpressure: str
    ready_queue_depth: int
    max_pending_buffers: int
    ready_queue_ratio: float
    active_buffer_bytes: int
    buffer_size_bytes: int
    records_written_total: int
    bytes_written_total: int
    batches_written_total: int
    avg_batch_records: float
    avg_batch_bytes: float
    fsync_count_total: int
    group_commit_waiters_total: int
    group_commit_ratio: float
    dropped_total: int
    rotation_count_total: int
    closed: bool


@dataclass(frozen=True, slots=True)
class CallerStatsSnapshot:
    """Heavy-hitter caller metrics for noisy-neighbor attribution."""

    caller_id: str
    inflight: int
    total_ops: int
    total_bytes: int


@dataclass(frozen=True, slots=True)
class FileIoMetricsSnapshot:
    """Complete O(1) read-only telemetry snapshot for LocalFileIO SDK."""

    health_state: HealthState
    health_reasons: tuple[str, ...]
    stage_latencies: dict[str, LatencySummary]
    append_enqueue_latency_us: LatencySummary
    append_fsync_latency_ms: LatencySummary
    append_rotation_duration_ms: LatencySummary
    append_channels: dict[str, AppendChannelMetricsSnapshot]
    append_dropped_total: dict[str, int]
    append_group_commit_ratio: float
    append_batch_records_avg: float
    append_batch_bytes_avg: float
    point_read_cache_hits_total: int
    point_read_cache_misses_total: int
    point_read_cache_hit_ratio: float
    point_read_cache_bytes: int
    point_read_cache_entries: int
    point_read_singleflight_saved_total: int
    point_write_cas_conflict_total: int
    point_write_win_retry_total: int
    point_active_path_locks: int
    zerocopy_bytes_total: dict[str, int]
    pools: dict[str, PoolMetricsSnapshot]
    top_callers_by_inflight: tuple[CallerStatsSnapshot, ...]
    top_callers_by_bytes: tuple[CallerStatsSnapshot, ...]
    inflight_count: int
    telemetry_dropped_total: int
    observer_error_total: int
    timestamp: float


@runtime_checkable
class TelemetryObserver(Protocol):
    """Pluggable SPI for exporting LocalFileIO telemetry without coupling external libraries."""

    def on_metrics_snapshot(self, snapshot: FileIoMetricsSnapshot) -> None: ...

    def on_slow_operation(self, record: SlowIoRecord) -> None: ...

    def on_health_state_changed(
        self,
        prev: HealthState,
        curr: HealthState,
        reasons: list[str],
    ) -> None: ...

    def on_span_finished(self, span: IoSpanRecord) -> None: ...


class BaseTelemetryObserver:
    """Convenience no-op base observer so callers may override only interested hooks."""

    def on_metrics_snapshot(self, snapshot: FileIoMetricsSnapshot) -> None:
        del snapshot

    def on_slow_operation(self, record: SlowIoRecord) -> None:
        del record

    def on_health_state_changed(
        self,
        prev: HealthState,
        curr: HealthState,
        reasons: list[str],
    ) -> None:
        del prev, curr, reasons

    def on_span_finished(self, span: IoSpanRecord) -> None:
        del span


def render_prometheus_metrics(snapshot: FileIoMetricsSnapshot) -> str:
    """Export FileIoMetricsSnapshot as standard Prometheus text exposition format."""
    lines: list[str] = []
    health_num = {
        HealthState.HEALTHY: 0,
        HealthState.DEGRADED: 1,
        HealthState.OVERLOADED: 2,
    }[snapshot.health_state]
    lines.append("# HELP file_io_health_state Health state (0=healthy, 1=degraded, 2=overloaded)")
    lines.append("# TYPE file_io_health_state gauge")
    lines.append(f"file_io_health_state {health_num}")

    lines.append("# HELP file_io_stage_latency_ms Operation stage latency quantiles in milliseconds")
    lines.append("# TYPE file_io_stage_latency_ms summary")
    for stage, summary in sorted(snapshot.stage_latencies.items()):
        lines.append(f'file_io_stage_latency_ms{{stage="{stage}",quantile="0.5"}} {summary.p50_ms}')
        lines.append(f'file_io_stage_latency_ms{{stage="{stage}",quantile="0.95"}} {summary.p95_ms}')
        lines.append(f'file_io_stage_latency_ms{{stage="{stage}",quantile="0.99"}} {summary.p99_ms}')
        lines.append(f'file_io_stage_latency_ms_max{{stage="{stage}"}} {summary.max_ms}')
        lines.append(f'file_io_stage_latency_ms_count{{stage="{stage}"}} {summary.count}')

    for pool_name, pool in sorted(snapshot.pools.items()):
        lines.append(f'file_io_pool_active_workers{{pool="{pool_name}"}} {pool.active_workers}')
        lines.append(f'file_io_pool_max_workers{{pool="{pool_name}"}} {pool.max_workers}')
        lines.append(f'file_io_pool_pending_count{{pool="{pool_name}"}} {pool.pending_count}')
        lines.append(f'file_io_pool_waiting_count{{pool="{pool_name}"}} {pool.waiting_count}')
        lines.append(f'file_io_pool_rejected_total{{pool="{pool_name}"}} {pool.rejected_total}')
        lines.append(f'file_io_pool_timeout_total{{pool="{pool_name}"}} {pool.timeout_total}')

    lines.append(f"file_io_point_read_cache_hits_total {snapshot.point_read_cache_hits_total}")
    lines.append(f"file_io_point_read_cache_misses_total {snapshot.point_read_cache_misses_total}")
    lines.append(f"file_io_point_read_cache_hit_ratio {snapshot.point_read_cache_hit_ratio}")
    lines.append(f"file_io_point_read_cache_bytes {snapshot.point_read_cache_bytes}")
    lines.append(f"file_io_point_read_singleflight_saved_total {snapshot.point_read_singleflight_saved_total}")
    lines.append(f"file_io_point_write_cas_conflict_total {snapshot.point_write_cas_conflict_total}")
    lines.append(f"file_io_point_write_win_retry_total {snapshot.point_write_win_retry_total}")
    lines.append(f"file_io_point_active_path_locks {snapshot.point_active_path_locks}")
    lines.append(f"file_io_inflight_count {snapshot.inflight_count}")
    lines.append(f"file_io_append_group_commit_ratio {snapshot.append_group_commit_ratio}")
    lines.append(f"file_io_telemetry_dropped_total {snapshot.telemetry_dropped_total}")
    lines.append(f"file_io_observer_error_total {snapshot.observer_error_total}")

    for key, val in sorted(snapshot.append_dropped_total.items()):
        channel_id, _, policy = key.partition(":")
        lines.append(f'file_io_append_dropped_total{{channel="{channel_id}",policy="{policy}"}} {val}')

    for mode, val in sorted(snapshot.zerocopy_bytes_total.items()):
        lines.append(f'file_io_zerocopy_bytes_total{{mode="{mode}"}} {val}')

    for cid, ch in sorted(snapshot.append_channels.items()):
        lines.append(f'file_io_append_ready_queue_depth{{channel="{cid}"}} {ch.ready_queue_depth}')
        lines.append(f'file_io_append_bytes_written_total{{channel="{cid}"}} {ch.bytes_written_total}')
        lines.append(f'file_io_append_fsync_count_total{{channel="{cid}"}} {ch.fsync_count_total}')

    return "\n".join(lines) + "\n"
