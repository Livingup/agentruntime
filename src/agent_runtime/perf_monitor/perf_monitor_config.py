"""Configuration dataclasses and path resolver for pure backend performance monitor."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

_BACKEND_PERF_LOG_ENV = "SPREAD_AI_BACKEND_PERF_LOG"
_DESKTOP_BACKEND_STDERR_LOG_ENV = "SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG"
_DATA_ROOT_ENV = "SPREAD_AI_DATA_ROOT"


def resolve_perf_log_path() -> Path:
    """Resolve the default backend-performance.jsonl log file path.

    Priority:
    1. Explicit ``SPREAD_AI_BACKEND_PERF_LOG`` environment variable;
    2. Sibling ``backend-performance.jsonl`` beside ``SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG``;
    3. Fallback ``${SPREAD_AI_DATA_ROOT:-~/.spread-ai}/logs/backend-performance.jsonl``.
    """
    explicit = os.getenv(_BACKEND_PERF_LOG_ENV)
    if explicit and explicit.strip():
        return Path(explicit.strip()).expanduser().resolve()

    stderr_env = os.getenv(_DESKTOP_BACKEND_STDERR_LOG_ENV)
    if stderr_env and stderr_env.strip():
        return (Path(stderr_env.strip()).expanduser().resolve().parent / "backend-performance.jsonl").resolve()

    data_root = os.getenv(_DATA_ROOT_ENV) or "~/.spread-ai"
    return (Path(data_root).expanduser().resolve() / "logs" / "backend-performance.jsonl").resolve()


@dataclass(frozen=True, slots=True)
class PerfWriterConfig:
    """Configuration for the standalone AsyncJsonlPerfWriter."""

    log_path: str | Path | None = None
    enabled: bool = True
    max_bytes: int = 10 * 1024 * 1024
    backup_count: int = 5
    max_queue_size: int = 2000
    batch_size: int = 100
    flush_interval_ms: int = 1000
    failure_backoff_seconds: float = 5.0
    max_string_length: int = 500

    def __post_init__(self) -> None:
        if self.max_bytes <= 0:
            raise ValueError("PerfWriterConfig.max_bytes must be > 0.")
        if self.backup_count < 0:
            raise ValueError("PerfWriterConfig.backup_count must be >= 0.")
        if self.max_queue_size <= 0:
            raise ValueError("PerfWriterConfig.max_queue_size must be > 0.")
        if self.batch_size <= 0:
            raise ValueError("PerfWriterConfig.batch_size must be > 0.")
        if self.flush_interval_ms <= 0:
            raise ValueError("PerfWriterConfig.flush_interval_ms must be > 0.")
        if self.failure_backoff_seconds <= 0:
            raise ValueError("PerfWriterConfig.failure_backoff_seconds must be > 0.")
        if self.max_string_length <= 0:
            raise ValueError("PerfWriterConfig.max_string_length must be > 0.")


@dataclass(frozen=True, slots=True)
class ResourceSamplerConfig:
    """Configuration for OS/process resource watermark and GC pause sampling."""

    enabled: bool = True
    sample_interval_seconds: float = 15.0
    track_gc_pauses: bool = True

    def __post_init__(self) -> None:
        if self.sample_interval_seconds <= 0:
            raise ValueError("ResourceSamplerConfig.sample_interval_seconds must be > 0.")


@dataclass(frozen=True, slots=True)
class PerfThresholdsConfig:
    """Thresholds for pure performance health evaluation and bounded anomaly capture."""

    rss_degraded_bytes: int = 1536 * 1024 * 1024
    rss_overloaded_bytes: int = 3072 * 1024 * 1024
    handles_degraded_count: int = 4000
    handles_overloaded_count: int = 8000
    threads_degraded_count: int = 250
    threads_overloaded_count: int = 500
    gc_pause_slow_ms: float = 100.0
    event_loop_slow_ms: float = 200.0
    event_loop_blocked_ms: float = 2000.0
    stuck_op_min_elapsed_ms: float = 1000.0
    anomaly_ring_capacity: int = 200
    alert_dedup_window_seconds: float = 5.0

    def __post_init__(self) -> None:
        if self.rss_degraded_bytes <= 0:
            raise ValueError("PerfThresholdsConfig.rss_degraded_bytes must be > 0.")
        if self.rss_overloaded_bytes < self.rss_degraded_bytes:
            raise ValueError("PerfThresholdsConfig.rss_overloaded_bytes must be >= rss_degraded_bytes.")
        if self.handles_degraded_count <= 0:
            raise ValueError("PerfThresholdsConfig.handles_degraded_count must be > 0.")
        if self.handles_overloaded_count < self.handles_degraded_count:
            raise ValueError("PerfThresholdsConfig.handles_overloaded_count must be >= handles_degraded_count.")
        if self.threads_degraded_count <= 0:
            raise ValueError("PerfThresholdsConfig.threads_degraded_count must be > 0.")
        if self.threads_overloaded_count < self.threads_degraded_count:
            raise ValueError("PerfThresholdsConfig.threads_overloaded_count must be >= threads_degraded_count.")
        if self.gc_pause_slow_ms <= 0:
            raise ValueError("PerfThresholdsConfig.gc_pause_slow_ms must be > 0.")
        if self.event_loop_slow_ms <= 0:
            raise ValueError("PerfThresholdsConfig.event_loop_slow_ms must be > 0.")
        if self.event_loop_blocked_ms < self.event_loop_slow_ms:
            raise ValueError("PerfThresholdsConfig.event_loop_blocked_ms must be >= event_loop_slow_ms.")
        if self.stuck_op_min_elapsed_ms <= 0:
            raise ValueError("PerfThresholdsConfig.stuck_op_min_elapsed_ms must be > 0.")
        if self.anomaly_ring_capacity <= 0:
            raise ValueError("PerfThresholdsConfig.anomaly_ring_capacity must be > 0.")
        if self.alert_dedup_window_seconds < 0:
            raise ValueError("PerfThresholdsConfig.alert_dedup_window_seconds must be >= 0.")


@dataclass(frozen=True, slots=True)
class PerfMonitorConfig:
    """Top-level configuration object for backend pure performance monitoring."""

    writer: PerfWriterConfig = field(default_factory=PerfWriterConfig)
    sampler: ResourceSamplerConfig = field(default_factory=ResourceSamplerConfig)
    thresholds: PerfThresholdsConfig = field(default_factory=PerfThresholdsConfig)
    enable_event_loop_probe: bool = False
    event_loop_sample_interval_seconds: float = 1.0
    recent_window_seconds: int = 60
    session_id: str | None = None
    release: str = "dev"
    mode: str = "runtime"

    def __post_init__(self) -> None:
        if self.event_loop_sample_interval_seconds <= 0:
            raise ValueError("PerfMonitorConfig.event_loop_sample_interval_seconds must be > 0.")
        if self.recent_window_seconds <= 0:
            raise ValueError("PerfMonitorConfig.recent_window_seconds must be > 0.")
        if not self.release or not self.release.strip():
            raise ValueError("PerfMonitorConfig.release must not be blank.")
        if not self.mode or not self.mode.strip():
            raise ValueError("PerfMonitorConfig.mode must not be blank.")
