"""Module composition root lazily assembling LocalSqliteEngine SDK dependencies."""
from __future__ import annotations

from collections.abc import Callable, Sequence

from agent_runtime.sqlite_engine.infrastructure.cold_writer import ColdWritePool
from agent_runtime.sqlite_engine.infrastructure.read_pool import DualReadPool
from agent_runtime.sqlite_engine.infrastructure.telemetry import PushTaskRegistry, SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.infrastructure.wal_maintainer import WalMaintenanceWorker
from agent_runtime.sqlite_engine.north_gateway.sqlite_engine_contracts import SqliteEngineGateway
from agent_runtime.sqlite_engine.north_gateway.sqlite_engine_gateway_impl import SqliteEngineGatewayImpl
from agent_runtime.sqlite_engine.sqlite_engine_config import SqliteEngineConfig
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    MaintenanceLeasePort,
    NoopMaintenanceLease,
    SqliteTelemetryObserver,
)
from agent_runtime.sqlite_engine.sqlite_engine_service import SqliteEngineService


class SqliteEngineFactory:
    """Lazy assembly factory for LocalSqliteEngine SDK services and gateways."""

    @staticmethod
    def create(
        config: SqliteEngineConfig | None = None,
        *,
        observers: Sequence[SqliteTelemetryObserver] = (),
        maintenance_lease: MaintenanceLeasePort | None = None,
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> SqliteEngineService:
        effective_cfg = config or SqliteEngineConfig()
        effective_lease = maintenance_lease or NoopMaintenanceLease()
        telemetry = SqliteTelemetryRegistry(
            effective_cfg.telemetry,
            observers=observers,
            wal_hard_limit_bytes=effective_cfg.wal.wal_hard_limit_bytes,
            push_task_registry=push_task_registry,
            trace_id_provider=trace_id_provider,
        )
        read_pool = DualReadPool(
            config=effective_cfg.read_pool,
            telemetry=telemetry,
            maintenance_lease=effective_lease,
        )
        cold_pool = ColdWritePool(
            config=effective_cfg.read_pool,
            telemetry=telemetry,
            maintenance_lease=effective_lease,
            cold_lock_timeout_ms=effective_cfg.cold_lock_timeout_ms,
            read_counts_provider=read_pool.db_read_counts,
        )
        wal_maintainer = WalMaintenanceWorker(
            config=effective_cfg.wal,
            telemetry=telemetry,
            maintenance_lease=effective_lease,
        )
        service = SqliteEngineService(
            config=effective_cfg,
            telemetry=telemetry,
            read_pool=read_pool,
            cold_pool=cold_pool,
            wal_maintainer=wal_maintainer,
            maintenance_lease=effective_lease,
        )
        service.start()
        return service

    @staticmethod
    def create_gateway(
        config: SqliteEngineConfig | None = None,
        *,
        observers: Sequence[SqliteTelemetryObserver] = (),
        maintenance_lease: MaintenanceLeasePort | None = None,
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> SqliteEngineGateway:
        service = SqliteEngineFactory.create(
            config,
            observers=observers,
            maintenance_lease=maintenance_lease,
            push_task_registry=push_task_registry,
            trace_id_provider=trace_id_provider,
        )
        return SqliteEngineGatewayImpl(service)
