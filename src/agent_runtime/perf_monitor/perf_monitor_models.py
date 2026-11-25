"""Domain enums, frozen snapshots, Schema v1 JSONL records, and probe/sink SPIs."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Protocol, runtime_checkable

_SENSITIVE_KEY_FRAGMENTS: tuple[str, ...] = (
    "authorization",
    "credential",
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "refresh_key",
    "cookie",
    "header",
    "payload",
    "body",
    "content",
    "base64",
    "command",
    "prompt",
)


def utc_iso_from_epoch(ts: float | None = None) -> str:
    """Format an epoch timestamp as UTC ISO-8601 string ending in Z."""
    dt = datetime.fromtimestamp(ts, tz=timezone.utc) if ts is not None else datetime.now(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def sanitize_perf_value(key: str, value: Any, *, max_string_length: int = 500) -> Any:
    """Sanitize a context value by redacting sensitive keys and bounding string length."""
    lowered = key.lower()
    if any(frag in lowered for frag in _SENSITIVE_KEY_FRAGMENTS):
        return "[redacted]"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        if len(value) > max_string_length:
            return f"{value[:max_string_length]}...(truncated,len={len(value)})"
        return value
    if isinstance(value, Mapping):
        return {
            str(k): sanitize_perf_value(str(k), v, max_string_length=max_string_length)
            for k, v in list(value.items())[:32]
        }
    if isinstance(value, (list, tuple)):
        items = [sanitize_perf_value(key, item, max_string_length=max_string_length) for item in value[:16]]
        if len(value) > 16:
            items.append(f"...(len={len(value)})")
        return items
    text = str(value)
    if len(text) > max_string_length:
        return f"{text[:max_string_length]}...(truncated,len={len(text)})"
    return text


def sanitize_perf_context(
    context: Mapping[str, Any] | None,
    *,
    max_string_length: int = 500,
) -> dict[str, Any]:
    """Return a bounded, redacted shallow/nested dict safe for JSONL persistence."""
    if not context:
        return {}
    return {
        str(k): sanitize_perf_value(str(k), v, max_string_length=max_string_length)
        for k, v in list(context.items())[:32]
    }


class PerfHealthState(str, Enum):
    """Unified root-cause health grade emitted by PerfHub."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    OVERLOADED = "overloaded"


class PerfSeverity(str, Enum):
    """Severity level for backend-performance.jsonl records and anomaly ring items."""

    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class PerfCategory(str, Enum):
    """Performance record categories aligned with pure system observability."""

    PROCESS = "process"
    EVENT_LOOP = "event_loop"
    FILE_IO = "file_io"
    SQLITE = "sqlite"
    PROBE = "probe"
    ANOMALY = "anomaly"
    ALERT = "alert"
    MONITOR = "monitor"


@dataclass(frozen=True, slots=True)
class GcPauseStats:
    """Garbage collector cycle counts and pause timings."""

    gen0_count: int
    gen1_count: int
    gen2_count: int
    pause_count: int
    pause_total_ms: float
    pause_max_ms: float
    last_pause_ms: float


@dataclass(frozen=True, slots=True)
class ProcessResourceSnapshot:
    """OS/process watermark metrics collected without business state."""

    pid: int
    rss_bytes: int | None
    private_bytes: int | None
    cpu_percent: float | None
    thread_count: int
    open_handles_or_fds: int | None
    gc: GcPauseStats
    asyncio_task_count: int | None
    timestamp: float


@dataclass(frozen=True, slots=True)
class PerfLatencySummary:
    """Latency quantile summary from log-bucketed histograms."""

    count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "p50_ms": self.p50_ms,
            "p95_ms": self.p95_ms,
            "p99_ms": self.p99_ms,
            "max_ms": self.max_ms,
        }


@dataclass(frozen=True, slots=True)
class PerfStuckOperation:
    """Normalized active operation stuck beyond the threshold."""

    op_id: str
    probe_name: str
    operation: str
    phase: str
    elapsed_ms: float
    worker_thread: str | None
    target_hint: str
    caller_id: str


@dataclass(frozen=True, slots=True)
class PerfProbeSnapshot:
    """Unified O(1) snapshot produced by each subsystem probe."""

    name: str
    health_state: PerfHealthState
    health_reasons: tuple[str, ...] = ()
    stage_latencies: dict[str, PerfLatencySummary] = field(default_factory=dict)
    gauges: dict[str, float | int] = field(default_factory=dict)
    stuck_operations: tuple[PerfStuckOperation, ...] = ()
    details: dict[str, Any] = field(default_factory=dict)
    timestamp: float = 0.0


@dataclass(frozen=True, slots=True)
class PerfAnomalyRecord:
    """Sanitized slow, stalled, overloaded, or health-change performance anomaly."""

    category: PerfCategory
    name: str
    severity: PerfSeverity
    duration_ms: float | None
    message: str
    context: dict[str, Any] = field(default_factory=dict)
    timestamp: float = 0.0
    dedup_key: str | None = None


@dataclass(frozen=True, slots=True)
class PerfWriterHealthSnapshot:
    """Self-monitoring health snapshot of AsyncJsonlPerfWriter."""

    enabled: bool
    log_path: str | None
    queue_depth: int
    max_queue_size: int
    written_records_total: int
    written_batches_total: int
    dropped_records_total: int
    write_failures_total: int
    consecutive_failures: int
    rotation_count_total: int
    last_flush_ms: float
    last_error: str | None
    closed: bool


@dataclass(frozen=True, slots=True)
class PerfSystemSnapshot:
    """Unified backend performance snapshot exposed by PerfHub."""

    session_id: str
    health_state: PerfHealthState
    primary_bottleneck: str | None
    health_reasons: tuple[str, ...]
    process: ProcessResourceSnapshot | None
    probes: dict[str, PerfProbeSnapshot]
    writer_health: PerfWriterHealthSnapshot | None
    anomaly_dropped_total: int
    sink_error_total: int
    timestamp: float
    sink_dropped_total: int = 0


@dataclass(frozen=True, slots=True)
class PerfRecord:
    """Schema v1 record persisted to backend-performance.jsonl (symmetric with frontend)."""

    schema_version: int
    timestamp: str
    monotonic_ms: float
    session_id: str
    source: str
    release: str
    mode: str
    category: str
    name: str
    severity: str = PerfSeverity.INFO.value
    value: float | int | None = None
    unit: str | None = None
    duration_ms: float | None = None
    stats: dict[str, Any] | None = None
    context: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "timestamp": self.timestamp,
            "monotonic_ms": round(self.monotonic_ms, 3),
            "session_id": self.session_id,
            "source": self.source,
            "release": self.release,
            "mode": self.mode,
            "category": self.category,
            "name": self.name,
            "severity": self.severity,
        }
        if self.value is not None:
            payload["value"] = self.value
        if self.unit is not None:
            payload["unit"] = self.unit
        if self.duration_ms is not None:
            payload["duration_ms"] = round(self.duration_ms, 3)
        if self.stats is not None:
            payload["stats"] = self.stats
        if self.context:
            payload["context"] = self.context
        return payload


@runtime_checkable
class PerfProbe(Protocol):
    """Protocol implemented by subsystem probes attached to PerfHub."""

    @property
    def probe_name(self) -> str: ...

    def collect_snapshot(self) -> PerfProbeSnapshot: ...


@runtime_checkable
class PerfSink(Protocol):
    """External observer SPI for forwarding backend performance snapshots/alerts."""

    def on_record(self, record: PerfRecord) -> None: ...

    def on_snapshot(self, snapshot: PerfSystemSnapshot) -> None: ...

    def on_health_changed(
        self,
        prev: PerfHealthState,
        curr: PerfHealthState,
        primary_bottleneck: str | None,
        reasons: list[str],
    ) -> None: ...


class BasePerfSink:
    """No-op base sink allowing callers to override only hooks of interest."""

    def on_record(self, record: PerfRecord) -> None:
        del record

    def on_snapshot(self, snapshot: PerfSystemSnapshot) -> None:
        del snapshot

    def on_health_changed(
        self,
        prev: PerfHealthState,
        curr: PerfHealthState,
        primary_bottleneck: str | None,
        reasons: list[str],
    ) -> None:
        del prev, curr, primary_bottleneck, reasons
