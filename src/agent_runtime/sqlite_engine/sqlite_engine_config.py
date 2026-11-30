"""Configuration dataclasses for the LocalSqliteEngine SDK."""
from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from agent_runtime.sqlite_engine.sqlite_engine_models import (
    DatabaseTier,
    SynchronousMode,
    WriteBackpressurePolicy,
)


def default_read_fast_max_workers() -> int:
    return max(4, min(8, os.cpu_count() or 1))


def default_read_heavy_max_workers() -> int:
    return max(2, min(4, max(1, (os.cpu_count() or 1) // 2)))


@dataclass(frozen=True, slots=True)
class DatabaseProfile:
    """Registration profile for one managed SQLite database file."""

    db_id: str
    path: Path | str
    tier: DatabaseTier = DatabaseTier.HOT
    synchronous: SynchronousMode = SynchronousMode.NORMAL
    writer_cache_kb: int = 16_000
    reader_cache_kb: int = 4_096
    mmap_size_bytes: int = 64 * 1024 * 1024
    foreign_keys: bool = False
    busy_timeout_ms: int = 30_000
    schema_initializer: Callable[[sqlite3.Connection], None] | None = None
    create_parents: bool = True
    _resolved_path_cache: Path = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not self.db_id or not self.db_id.strip():
            raise ValueError("DatabaseProfile.db_id must not be blank.")
        if self.writer_cache_kb <= 0 or self.reader_cache_kb <= 0:
            raise ValueError("DatabaseProfile cache_kb settings must be > 0.")
        if self.mmap_size_bytes < 0:
            raise ValueError("DatabaseProfile.mmap_size_bytes must be >= 0.")
        if self.busy_timeout_ms <= 0:
            raise ValueError("DatabaseProfile.busy_timeout_ms must be > 0.")
        object.__setattr__(self, "_resolved_path_cache", Path(self.path).expanduser().resolve())

    @property
    def resolved_path(self) -> Path:
        return self._resolved_path_cache


@dataclass(frozen=True, slots=True, eq=False)
class SealedReaderProfile:
    """One registration generation; deliberately not a writable DatabaseProfile."""

    db_id: str
    resolved_path: Path
    file_identity: tuple[int, int, int, int]  # device, inode, size, mtime_ns


@dataclass(frozen=True, slots=True)
class WriterConfig:
    """Write path batching, group commit, and bounded queue configuration."""

    group_commit_window_ms: int = 0
    max_batch_ops: int = 64
    buffered_flush_interval_ms: int = 50
    max_pending_writes: int = 2048
    wait_timeout_ms: int = 5_000
    backpressure: WriteBackpressurePolicy = WriteBackpressurePolicy.REJECT_NEWEST
    idle_shutdown_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.group_commit_window_ms < 0:
            raise ValueError("WriterConfig.group_commit_window_ms must be >= 0.")
        if self.max_batch_ops <= 0:
            raise ValueError("WriterConfig.max_batch_ops must be > 0.")
        if self.buffered_flush_interval_ms <= 0:
            raise ValueError("WriterConfig.buffered_flush_interval_ms must be > 0.")
        if self.max_pending_writes <= 0:
            raise ValueError("WriterConfig.max_pending_writes must be > 0.")
        if self.wait_timeout_ms <= 0:
            raise ValueError("WriterConfig.wait_timeout_ms must be > 0.")
        if self.idle_shutdown_seconds is not None and self.idle_shutdown_seconds <= 0:
            raise ValueError("WriterConfig.idle_shutdown_seconds must be > 0 when set.")


@dataclass(frozen=True, slots=True)
class ReadPoolConfig:
    """Bulkhead pool sizing and per-caller fair-scheduler quotas for reads and cold writes."""

    fast_max_workers: int = field(default_factory=default_read_fast_max_workers)
    fast_max_pending: int = 256
    heavy_max_workers: int = field(default_factory=default_read_heavy_max_workers)
    heavy_max_pending: int = 64
    cold_write_max_workers: int = 4
    cold_write_max_pending: int = 128
    per_caller_fast_soft_cap: int | None = None
    per_caller_heavy_soft_cap: int | None = None
    per_caller_cold_soft_cap: int | None = None

    def __post_init__(self) -> None:
        if self.fast_max_workers <= 0 or self.fast_max_pending <= 0:
            raise ValueError("ReadPoolConfig fast pool values must be > 0.")
        if self.heavy_max_workers <= 0 or self.heavy_max_pending <= 0:
            raise ValueError("ReadPoolConfig heavy pool values must be > 0.")
        if self.cold_write_max_workers <= 0 or self.cold_write_max_pending <= 0:
            raise ValueError("ReadPoolConfig cold write pool values must be > 0.")
        if self.per_caller_fast_soft_cap is not None and self.per_caller_fast_soft_cap <= 0:
            raise ValueError("ReadPoolConfig.per_caller_fast_soft_cap must be > 0.")
        if self.per_caller_heavy_soft_cap is not None and self.per_caller_heavy_soft_cap <= 0:
            raise ValueError("ReadPoolConfig.per_caller_heavy_soft_cap must be > 0.")
        if self.per_caller_cold_soft_cap is not None and self.per_caller_cold_soft_cap <= 0:
            raise ValueError("ReadPoolConfig.per_caller_cold_soft_cap must be > 0.")

    @property
    def effective_per_caller_fast_soft_cap(self) -> int:
        if self.per_caller_fast_soft_cap is not None:
            return min(self.per_caller_fast_soft_cap, self.fast_max_workers)
        return max(2, int(self.fast_max_workers * 0.35))

    @property
    def effective_per_caller_heavy_soft_cap(self) -> int:
        if self.per_caller_heavy_soft_cap is not None:
            return min(self.per_caller_heavy_soft_cap, self.heavy_max_workers)
        return max(1, min(self.heavy_max_workers, max(1, int(self.heavy_max_workers * 0.5))))

    @property
    def effective_per_caller_cold_soft_cap(self) -> int:
        if self.per_caller_cold_soft_cap is not None:
            return min(self.per_caller_cold_soft_cap, self.cold_write_max_workers)
        return max(1, min(self.cold_write_max_workers, max(1, int(self.cold_write_max_workers * 0.5))))


@dataclass(frozen=True, slots=True)
class WalCheckpointConfig:
    """Background adaptive WAL checkpointing and PRAGMA optimize configuration."""

    enabled: bool = True
    checkpoint_interval_seconds: float = 15.0
    wal_soft_limit_bytes: int = 16 * 1024 * 1024
    wal_hard_limit_bytes: int = 64 * 1024 * 1024
    idle_checkpoint_seconds: float = 30.0
    idle_wal_min_bytes: int = 4 * 1024 * 1024
    optimize_interval_seconds: float = 1800.0
    maintenance_busy_timeout_ms: int = 2_000

    def __post_init__(self) -> None:
        if self.checkpoint_interval_seconds <= 0:
            raise ValueError("WalCheckpointConfig.checkpoint_interval_seconds must be > 0.")
        if self.wal_soft_limit_bytes <= 0 or self.wal_hard_limit_bytes < self.wal_soft_limit_bytes:
            raise ValueError("WalCheckpointConfig WAL limits must satisfy 0 < soft <= hard.")
        if self.idle_checkpoint_seconds <= 0 or self.idle_wal_min_bytes < 0:
            raise ValueError("WalCheckpointConfig idle settings are invalid.")
        if self.optimize_interval_seconds <= 0 or self.maintenance_busy_timeout_ms <= 0:
            raise ValueError("WalCheckpointConfig optimize/busy_timeout settings must be > 0.")


@dataclass(frozen=True, slots=True)
class SqliteTelemetryConfig:
    """Thresholds and capacities for zero-backpressure SQLite self-monitoring."""

    slow_fair_queue_wait_ms: float = 100.0
    slow_db_queue_wait_ms: float = 150.0
    slow_lease_or_busy_wait_ms: float = 100.0
    slow_sqlite_exec_ms: float = 200.0
    slow_checkpoint_ms: float = 200.0
    slow_ring_capacity: int = 200
    degraded_pool_ratio: float = 0.7
    degraded_stuck_seconds: float = 5.0
    overloaded_stuck_seconds: float = 10.0
    top_k_callers: int = 5
    explain_slow_select_cooldown_seconds: float = 60.0
    push_interval_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.slow_ring_capacity <= 0:
            raise ValueError("SqliteTelemetryConfig.slow_ring_capacity must be > 0.")
        if not (0.0 < self.degraded_pool_ratio <= 1.0):
            raise ValueError("SqliteTelemetryConfig.degraded_pool_ratio must be in (0.0, 1.0].")
        if self.overloaded_stuck_seconds <= 0 or self.degraded_stuck_seconds <= 0:
            raise ValueError("SqliteTelemetryConfig stuck thresholds must be > 0.")
        if self.push_interval_seconds is not None and self.push_interval_seconds <= 0:
            raise ValueError("SqliteTelemetryConfig.push_interval_seconds must be > 0.")
        if self.top_k_callers <= 0:
            raise ValueError("SqliteTelemetryConfig.top_k_callers must be > 0.")


@dataclass(frozen=True, slots=True)
class SqliteEngineConfig:
    """Top-level configuration object for LocalSqliteEngine SDK."""

    writer: WriterConfig = field(default_factory=WriterConfig)
    read_pool: ReadPoolConfig = field(default_factory=ReadPoolConfig)
    wal: WalCheckpointConfig = field(default_factory=WalCheckpointConfig)
    telemetry: SqliteTelemetryConfig = field(default_factory=SqliteTelemetryConfig)
    cold_lock_timeout_ms: int | None = 30_000
    writer_fair_max_pending: int = 2048
    per_caller_writer_inflight_cap: int = 32

    def __post_init__(self) -> None:
        if self.cold_lock_timeout_ms is not None and self.cold_lock_timeout_ms <= 0:
            raise ValueError("SqliteEngineConfig.cold_lock_timeout_ms must be > 0.")
        if self.writer_fair_max_pending <= 0 or self.per_caller_writer_inflight_cap <= 0:
            raise ValueError("SqliteEngineConfig writer fair settings must be > 0.")
