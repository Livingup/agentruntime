"""Module composition root lazily assembling LocalFileIO SDK dependencies."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path

from agent_runtime.file_io.file_io_config import AppendChannelConfig, FileIoConfig, TelemetryConfig
from agent_runtime.file_io.file_io_models import PoolMetricsSnapshot, TelemetryObserver
from agent_runtime.file_io.file_io_service import AppendChannelPort, FileIoService
from agent_runtime.file_io.infrastructure.append_engine import AsyncAppendChannel
from agent_runtime.file_io.infrastructure.bulk_and_zerocopy import BulkScanner, ZeroCopyOps
from agent_runtime.file_io.infrastructure.driver import (
    FileIoDriver,
    IsolatedThreadPoolDriver,
    PoolKind,
)
from agent_runtime.file_io.infrastructure.fair_scheduler import FairScheduler
from agent_runtime.file_io.infrastructure.path_locks import (
    CanonicalPathLockRegistry,
    VisibilityBarrier,
)
from agent_runtime.file_io.infrastructure.point_store import PointStore
from agent_runtime.file_io.infrastructure.read_accelerator import (
    BufferPool,
    FingerprintLruCache,
    SingleflightGroup,
)
from agent_runtime.file_io.infrastructure.telemetry import PushTaskRegistry, TelemetryRegistry
from agent_runtime.file_io.north_gateway.file_io_contracts import FileIoGateway
from agent_runtime.file_io.north_gateway.file_io_gateway_impl import FileIoGatewayImpl
from agent_runtime.file_io.path_policy import AllowAllPathPolicy, PathPolicy, resolve_path


class FileIoFactory:
    """Lazy assembly factory for LocalFileIO SDK services and gateways."""

    @staticmethod
    def create_standalone_append_channel(
        path: str | Path, config: AppendChannelConfig,
    ) -> AppendChannelPort:
        """Create just one caller-owned channel for a trusted local path. Close it with close_sync().

        The writer opens the file lazily. Hosts with a FileIoService should open registered
        channels on that service instead, to retain its path policy and shared telemetry.
        """
        return AsyncAppendChannel(
            resolved_path=resolve_path(path), config=config, telemetry=TelemetryRegistry(TelemetryConfig()),
        )

    @staticmethod
    def create(
        config: FileIoConfig | None = None,
        *,
        path_policy: PathPolicy | None = None,
        observers: Sequence[TelemetryObserver] = (),
        driver: FileIoDriver | None = None,
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> FileIoService:
        effective_config = config or FileIoConfig()
        effective_policy = path_policy or AllowAllPathPolicy()
        effective_driver = driver or IsolatedThreadPoolDriver(effective_config.pools)

        telemetry = TelemetryRegistry(
            effective_config.telemetry,
            observers=observers,
            push_task_registry=push_task_registry,
            trace_id_provider=trace_id_provider,
        )

        fast_scheduler = FairScheduler(
            pool_name="file-fast",
            global_cap=effective_config.pools.fast_max_workers,
            per_caller_soft_cap=effective_config.pools.effective_per_caller_fast_soft_cap,
            max_pending=effective_config.pools.fast_max_pending,
        )
        scan_scheduler = FairScheduler(
            pool_name="file-scan",
            global_cap=effective_config.pools.scan_max_workers,
            per_caller_soft_cap=effective_config.pools.effective_per_caller_scan_soft_cap,
            max_pending=effective_config.pools.scan_max_pending,
        )

        def _make_pool_provider(pool_kind: PoolKind, scheduler: FairScheduler, logical_name: str):
            def _provider() -> PoolMetricsSnapshot:
                active, max_workers, queued_exec = effective_driver.pool_runtime_stats(pool_kind)
                fstats = scheduler.stats()
                pending_total = fstats.waiting_count + queued_exec
                return PoolMetricsSnapshot(
                    pool_name=logical_name,
                    active_workers=active,
                    max_workers=max_workers,
                    pending_count=pending_total,
                    max_pending=fstats.max_pending,
                    waiting_count=fstats.waiting_count,
                    rejected_total=fstats.rejected_total,
                    timeout_total=fstats.timeout_total,
                    utilization_ratio=round(active / max_workers, 4) if max_workers > 0 else 0.0,
                )

            return _provider

        telemetry.register_pool_provider("file-fast", _make_pool_provider("fast", fast_scheduler, "file-fast"))
        telemetry.register_pool_provider("file-scan", _make_pool_provider("scan", scan_scheduler, "file-scan"))

        path_locks = CanonicalPathLockRegistry()
        visibility_barrier = VisibilityBarrier()
        read_cache = FingerprintLruCache(effective_config.read_cache)
        singleflight = SingleflightGroup()
        buffer_pool = BufferPool(max_per_tier=effective_config.buffer_pool_max_per_tier)

        telemetry.register_cache_stats_provider(read_cache.stats)
        telemetry.register_active_lock_count_provider(path_locks.active_lock_count)

        point_store = PointStore(
            config=effective_config,
            path_policy=effective_policy,
            driver=effective_driver,
            scheduler=fast_scheduler,
            scan_scheduler=scan_scheduler,
            path_locks=path_locks,
            visibility_barrier=visibility_barrier,
            read_cache=read_cache,
            singleflight=singleflight,
            buffer_pool=buffer_pool,
            telemetry=telemetry,
        )
        bulk_scanner = BulkScanner(
            path_policy=effective_policy,
            driver=effective_driver,
            scheduler=scan_scheduler,
            buffer_pool=buffer_pool,
            telemetry=telemetry,
        )
        zerocopy_ops = ZeroCopyOps(
            config=effective_config,
            path_policy=effective_policy,
            driver=effective_driver,
            scheduler=scan_scheduler,
            path_locks=path_locks,
            visibility_barrier=visibility_barrier,
            read_cache=read_cache,
            buffer_pool=buffer_pool,
            telemetry=telemetry,
        )

        def _append_channel_factory(resolved_path: Path, ch_cfg: AppendChannelConfig) -> AsyncAppendChannel:
            return AsyncAppendChannel(
                resolved_path=resolved_path,
                config=ch_cfg,
                telemetry=telemetry,
            )

        service = FileIoService(
            config=effective_config,
            path_policy=effective_policy,
            driver=effective_driver,
            point_store=point_store,
            bulk_scanner=bulk_scanner,
            zerocopy_ops=zerocopy_ops,
            visibility_barrier=visibility_barrier,
            singleflight=singleflight,
            telemetry=telemetry,
            append_channel_factory=_append_channel_factory,
        )
        service.start()
        return service

    @staticmethod
    def create_gateway(
        config: FileIoConfig | None = None,
        *,
        path_policy: PathPolicy | None = None,
        observers: Sequence[TelemetryObserver] = (),
        driver: FileIoDriver | None = None,
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> FileIoGateway:
        service = FileIoFactory.create(
            config,
            path_policy=path_policy,
            observers=observers,
            driver=driver,
            push_task_registry=push_task_registry,
            trace_id_provider=trace_id_provider,
        )
        return FileIoGatewayImpl(service)
