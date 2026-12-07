"""Configuration dataclasses for the LocalFileIO SDK."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

from agent_runtime.file_io.file_io_models import BackpressurePolicy, Durability


@runtime_checkable
class RotationPolicy(Protocol):
    """Protocol deciding when an AppendChannel rotates its target file."""

    @property
    def backup_count(self) -> int: ...

    def should_rotate(self, *, current_bytes: int, opened_at_monotonic: float, now_monotonic: float) -> bool: ...


@dataclass(frozen=True, slots=True)
class SizeRotationPolicy:
    """Rotate append file once size reaches or exceeds max_bytes."""

    max_bytes: int
    backup_count: int = 5

    def __post_init__(self) -> None:
        if self.max_bytes <= 0:
            raise ValueError("SizeRotationPolicy.max_bytes must be > 0.")
        if self.backup_count < 0:
            raise ValueError("SizeRotationPolicy.backup_count must be >= 0.")

    def should_rotate(self, *, current_bytes: int, opened_at_monotonic: float, now_monotonic: float) -> bool:
        del opened_at_monotonic, now_monotonic
        return current_bytes >= self.max_bytes


@dataclass(frozen=True, slots=True)
class TimeRotationPolicy:
    """Rotate append file after interval_seconds have elapsed since open/last rotation."""

    interval_seconds: int
    backup_count: int = 5

    def __post_init__(self) -> None:
        if self.interval_seconds <= 0:
            raise ValueError("TimeRotationPolicy.interval_seconds must be > 0.")
        if self.backup_count < 0:
            raise ValueError("TimeRotationPolicy.backup_count must be >= 0.")

    def should_rotate(self, *, current_bytes: int, opened_at_monotonic: float, now_monotonic: float) -> bool:
        return current_bytes > 0 and (now_monotonic - opened_at_monotonic) >= self.interval_seconds


@dataclass(frozen=True, slots=True)
class AppendChannelConfig:
    """Configuration for a sequential append channel."""

    channel_id: str | None = None
    durability: Durability = Durability.BUFFERED
    backpressure: BackpressurePolicy = BackpressurePolicy.DROP_NEWEST
    buffer_size_bytes: int = 256 * 1024
    max_pending_buffers: int = 8
    flush_interval_ms: int = 20
    group_commit_window_ms: int = 3
    wait_timeout_ms: int = 5_000
    rotation: RotationPolicy | None = None
    create_parents: bool = True

    def __post_init__(self) -> None:
        if self.buffer_size_bytes <= 0:
            raise ValueError("AppendChannelConfig.buffer_size_bytes must be > 0.")
        if self.max_pending_buffers <= 0:
            raise ValueError("AppendChannelConfig.max_pending_buffers must be > 0.")
        if self.flush_interval_ms <= 0:
            raise ValueError("AppendChannelConfig.flush_interval_ms must be > 0.")
        if self.group_commit_window_ms < 0:
            raise ValueError("AppendChannelConfig.group_commit_window_ms must be >= 0.")
        if self.wait_timeout_ms <= 0:
            raise ValueError("AppendChannelConfig.wait_timeout_ms must be > 0.")


@dataclass(frozen=True, slots=True)
class ReadCacheConfig:
    """Configuration for the fingerprint-verified immutable LRU read cache."""

    enabled: bool = True
    max_total_bytes: int = 128 * 1024 * 1024
    max_entry_bytes: int = 1024 * 1024
    hot_mtime_bypass_seconds: float = 2.0

    def __post_init__(self) -> None:
        if self.max_total_bytes <= 0:
            raise ValueError("ReadCacheConfig.max_total_bytes must be > 0.")
        if self.max_entry_bytes <= 0:
            raise ValueError("ReadCacheConfig.max_entry_bytes must be > 0.")
        if self.hot_mtime_bypass_seconds < 0:
            raise ValueError("ReadCacheConfig.hot_mtime_bypass_seconds must be >= 0.")


def default_fast_max_workers() -> int:
    return max(8, min(32, (os.cpu_count() or 1) * 2))


def default_scan_max_workers() -> int:
    return max(2, min(8, os.cpu_count() or 1))


@dataclass(frozen=True, slots=True)
class PoolConfig:
    """Bulkhead pool sizing and per-caller fair-scheduler limits."""

    fast_max_workers: int = field(default_factory=default_fast_max_workers)
    fast_max_pending: int = 1024
    scan_max_workers: int = field(default_factory=default_scan_max_workers)
    scan_max_pending: int = 256
    per_caller_fast_soft_cap: int | None = None
    per_caller_scan_soft_cap: int | None = None

    def __post_init__(self) -> None:
        if self.fast_max_workers <= 0:
            raise ValueError("PoolConfig.fast_max_workers must be > 0.")
        if self.fast_max_pending <= 0:
            raise ValueError("PoolConfig.fast_max_pending must be > 0.")
        if self.scan_max_workers <= 0:
            raise ValueError("PoolConfig.scan_max_workers must be > 0.")
        if self.scan_max_pending <= 0:
            raise ValueError("PoolConfig.scan_max_pending must be > 0.")
        if self.per_caller_fast_soft_cap is not None and self.per_caller_fast_soft_cap <= 0:
            raise ValueError("PoolConfig.per_caller_fast_soft_cap must be > 0.")
        if self.per_caller_scan_soft_cap is not None and self.per_caller_scan_soft_cap <= 0:
            raise ValueError("PoolConfig.per_caller_scan_soft_cap must be > 0.")

    @property
    def effective_per_caller_fast_soft_cap(self) -> int:
        if self.per_caller_fast_soft_cap is not None:
            return min(self.per_caller_fast_soft_cap, self.fast_max_workers)
        return max(2, int(self.fast_max_workers * 0.35))

    @property
    def effective_per_caller_scan_soft_cap(self) -> int:
        if self.per_caller_scan_soft_cap is not None:
            return min(self.per_caller_scan_soft_cap, self.scan_max_workers)
        return max(1, min(self.scan_max_workers, max(1, int(self.scan_max_workers * 0.5))))


@dataclass(frozen=True, slots=True)
class TelemetryConfig:
    """Thresholds and ring capacities for zero-backpressure self-monitoring."""

    slow_fair_queue_wait_ms: float = 100.0
    slow_pool_queue_wait_ms: float = 200.0
    slow_path_lock_wait_ms: float = 100.0
    slow_os_syscall_exec_ms: float = 500.0
    slow_append_fsync_ms: float = 100.0
    slow_ring_capacity: int = 200
    degraded_pool_ratio: float = 0.7
    overloaded_stuck_seconds: float = 10.0
    degraded_stuck_seconds: float = 5.0
    push_interval_seconds: float | None = None
    top_k_callers: int = 5

    def __post_init__(self) -> None:
        if self.slow_ring_capacity <= 0:
            raise ValueError("TelemetryConfig.slow_ring_capacity must be > 0.")
        if not (0.0 < self.degraded_pool_ratio <= 1.0):
            raise ValueError("TelemetryConfig.degraded_pool_ratio must be in (0.0, 1.0].")
        if self.overloaded_stuck_seconds <= 0 or self.degraded_stuck_seconds <= 0:
            raise ValueError("Stuck operation thresholds must be > 0.")
        if self.push_interval_seconds is not None and self.push_interval_seconds <= 0:
            raise ValueError("TelemetryConfig.push_interval_seconds must be > 0.")
        if self.top_k_callers <= 0:
            raise ValueError("TelemetryConfig.top_k_callers must be > 0.")


@dataclass(frozen=True, slots=True)
class FileIoConfig:
    """Top-level configuration object for LocalFileIO SDK."""

    pools: PoolConfig = field(default_factory=PoolConfig)
    read_cache: ReadCacheConfig = field(default_factory=ReadCacheConfig)
    telemetry: TelemetryConfig = field(default_factory=TelemetryConfig)
    min_free_disk_bytes: int = 0
    windows_replace_retry_delays_ms: tuple[int, ...] = (5, 15, 40, 80, 150)
    fsync_parent_dir: bool = False
    path_lock_timeout_ms: int | None = 30_000
    buffer_pool_max_per_tier: int = 32
    large_write_route_threshold_bytes: int = 256 * 1024

    def __post_init__(self) -> None:
        if self.min_free_disk_bytes < 0:
            raise ValueError("FileIoConfig.min_free_disk_bytes must be >= 0.")
        if self.path_lock_timeout_ms is not None and self.path_lock_timeout_ms <= 0:
            raise ValueError("FileIoConfig.path_lock_timeout_ms must be > 0.")
        if self.buffer_pool_max_per_tier <= 0:
            raise ValueError("FileIoConfig.buffer_pool_max_per_tier must be > 0.")
        if self.large_write_route_threshold_bytes <= 0:
            raise ValueError("FileIoConfig.large_write_route_threshold_bytes must be > 0.")
