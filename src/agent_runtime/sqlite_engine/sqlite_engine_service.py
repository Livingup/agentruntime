"""Domain facade orchestrating registered HOT/COLD SQLite databases, dual read pools, and WAL maintenance."""
from __future__ import annotations

import asyncio
import sqlite3
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal, TypeVar

from agent_runtime.sqlite_engine.infrastructure.cold_writer import ColdWritePool
from agent_runtime.sqlite_engine.infrastructure.connection_factory import (
    inspect_sealed_file,
    prepare_sealed_file,
    require_same_sealed_file,
)
from agent_runtime.sqlite_engine.infrastructure.hot_writer import HotDatabaseWriter
from agent_runtime.sqlite_engine.infrastructure.read_pool import DualReadPool
from agent_runtime.sqlite_engine.infrastructure.telemetry import SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.infrastructure.wal_maintainer import WalMaintenanceWorker
from agent_runtime.sqlite_engine.sqlite_engine_config import (
    DatabaseProfile,
    SealedReaderProfile,
    SqliteEngineConfig,
)
from agent_runtime.sqlite_engine.sqlite_engine_errors import (
    DatabaseAlreadyRegisteredError,
    DatabaseNotRegisteredError,
    SqliteEngineClosedError,
    SqliteSealedFileError,
)
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    CallContext,
    DatabaseMetricsSnapshot,
    DatabaseTier,
    InFlightSqlSnapshot,
    MaintenanceLeasePort,
    QueryResult,
    ReadLane,
    SlowSqlRecord,
    SqliteEngineMetricsSnapshot,
    SqliteTelemetryObserver,
    WalAlertRecord,
    WalStatusSnapshot,
    WriteEnqueueAck,
    WriteReceipt,
)

_T = TypeVar("_T")


class SqliteTelemetryFacade:
    """Read-only and observer registration facade exposed by SqliteEngineService."""

    def __init__(self, registry: SqliteTelemetryRegistry) -> None:
        self._registry = registry

    def snapshot(self) -> SqliteEngineMetricsSnapshot:
        return self._registry.snapshot()

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightSqlSnapshot]:
        return self._registry.list_stuck_operations(min_elapsed_ms)

    def recent_slow_operations(self, limit: int = 50) -> list[SlowSqlRecord]:
        return self._registry.recent_slow_operations(limit)

    def recent_wal_alerts(self, limit: int = 20) -> list[WalAlertRecord]:
        return self._registry.recent_wal_alerts(limit)

    def register_observer(self, observer: SqliteTelemetryObserver) -> None:
        self._registry.register_observer(observer)

    def unregister_observer(self, observer: SqliteTelemetryObserver) -> None:
        self._registry.unregister_observer(observer)

    def prometheus_metrics(self) -> str:
        return self._registry.prometheus_metrics()


class DatabaseHandle:
    """Ergonomic async handle bound to one registered HOT or COLD database."""

    def __init__(self, *, db_id: str, engine: SqliteEngineService) -> None:
        self._db_id = db_id
        self._engine = engine

    @property
    def db_id(self) -> str:
        return self._db_id

    @property
    def profile(self) -> DatabaseProfile:
        return self._engine.get_profile(self._db_id)

    async def ensure_initialized(self) -> None:
        await self._engine.ensure_initialized(self._db_id)

    async def execute_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> WriteReceipt:
        return await self._engine.execute_write(
            self._db_id,
            sql,
            params,
            ctx=ctx,
            deadline_ms=deadline_ms,
        )

    async def write_transaction(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        return await self._engine.write_transaction(
            self._db_id,
            fn,
            ctx=ctx,
            deadline_ms=deadline_ms,
        )

    async def enqueue_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
    ) -> WriteEnqueueAck:
        return await self._engine.enqueue_write(self._db_id, sql, params, ctx=ctx)

    def enqueue_write_nowait(
        self,
        sql: str | None = None,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        tx_fn: Callable[[sqlite3.Connection], Any] | None = None,
        ctx: CallContext | None = None,
        on_complete: Callable[[bool, BaseException | None], None] | None = None,
    ) -> WriteEnqueueAck:
        return self._engine.enqueue_write_nowait(
            self._db_id,
            sql,
            params,
            tx_fn=tx_fn,
            ctx=ctx,
            on_complete=on_complete,
        )

    def write_transaction_sync(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        timeout_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        return self._engine.write_transaction_sync(
            self._db_id,
            fn,
            ctx=ctx,
            timeout_ms=timeout_ms,
        )

    def flush_sync(self, *, timeout_ms: int | None = None) -> int:
        return self._engine.flush_sync(self._db_id, timeout_ms=timeout_ms)

    @property
    def writer_running(self) -> bool:
        return self._engine.is_writer_running(self._db_id)

    async def flush(self, *, timeout_ms: int | None = None) -> int:
        return await self._engine.flush(self._db_id, timeout_ms=timeout_ms)

    async def wait_visible(self, target_epoch: int, *, timeout_ms: int | None = None) -> None:
        await self._engine.wait_visible(self._db_id, target_epoch, timeout_ms=timeout_ms)

    async def query_all(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult:
        return await self._engine.query_all(
            self._db_id,
            sql,
            params,
            lane=lane,
            min_write_epoch=min_write_epoch,
            singleflight_key=singleflight_key,
            deadline_ms=deadline_ms,
            ctx=ctx,
        )

    async def query_one(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult:
        return await self._engine.query_one(
            self._db_id,
            sql,
            params,
            lane=lane,
            min_write_epoch=min_write_epoch,
            singleflight_key=singleflight_key,
            deadline_ms=deadline_ms,
            ctx=ctx,
        )

    async def checkpoint_now(self, *, mode: str = "PASSIVE") -> WalStatusSnapshot:
        return await self._engine.checkpoint_now(self._db_id, mode=mode)

    def metrics_snapshot(self) -> DatabaseMetricsSnapshot:
        return self._engine.database_metrics_snapshot(self._db_id)


class SealedReaderHandle:
    """Read and retire this exact sealed generation, never a successor using the same id."""

    def __init__(self, engine: SqliteEngineService, profile: SealedReaderProfile) -> None:
        self._engine = engine
        self._profile = profile

    @property
    def db_id(self) -> str:
        return self._profile.db_id

    async def query_one(
        self, sql: str, params: tuple[Any, ...] | list[Any] | dict[str, Any] = (), *,
        lane: ReadLane = ReadLane.FAST, deadline_ms: int | None = None, ctx: CallContext | None = None,
    ) -> QueryResult:
        return await self._engine._query_sealed(self._profile, 'one', sql, params, lane, deadline_ms, ctx)

    async def query_all(
        self, sql: str, params: tuple[Any, ...] | list[Any] | dict[str, Any] = (), *,
        lane: ReadLane = ReadLane.FAST, deadline_ms: int | None = None, ctx: CallContext | None = None,
    ) -> QueryResult:
        return await self._engine._query_sealed(self._profile, 'all', sql, params, lane, deadline_ms, ctx)

    async def aclose(self) -> bool:
        """True on actual physical release by this call, False if this generation is already gone."""
        return await asyncio.to_thread(self.close_sync)

    def close_sync(self) -> bool:
        """Blocking physical-release fence; use only from a worker, outside maintenance leases."""
        return self._engine._retire_sealed(self._profile)


class SqliteEngineService:
    """Domain orchestrator coordinating HOT/COLD database writers, read pools, and WAL maintenance."""

    def __init__(
        self,
        *,
        config: SqliteEngineConfig,
        telemetry: SqliteTelemetryRegistry,
        read_pool: DualReadPool,
        cold_pool: ColdWritePool,
        wal_maintainer: WalMaintenanceWorker,
        maintenance_lease: MaintenanceLeasePort,
    ) -> None:
        self._config = config
        self._telemetry = telemetry
        self._telemetry_facade = SqliteTelemetryFacade(telemetry)
        self._read_pool = read_pool
        self._cold_pool = cold_pool
        self._wal_maintainer = wal_maintainer
        self._maintenance_lease = maintenance_lease

        self._registry = threading.Condition()
        self._retiring: set[str] = set()
        self._shutdown_complete = False
        self._shutdown_task: asyncio.Task[None] | None = None
        self._profiles: dict[str, DatabaseProfile] = {}
        self._sealed: dict[str, SealedReaderProfile] = {}
        self._inspecting_sealed = 0
        self._hot_writers: dict[str, HotDatabaseWriter] = {}
        self._cold_barriers: dict[str, Any] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._closed = False

    @property
    def config(self) -> SqliteEngineConfig:
        return self._config

    @property
    def telemetry(self) -> SqliteTelemetryFacade:
        return self._telemetry_facade

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def has_running_loop(self) -> bool:
        loop = self._loop
        return not self._closed and loop is not None and not loop.is_closed() and loop.is_running()

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Bind the owning asyncio event loop used by synchronous worker bridges."""
        if not self._closed and not loop.is_closed():
            self._loop = loop

    def _capture_running_loop(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if not loop.is_closed():
            self._loop = loop

    def run_on_loop_sync(
        self,
        coro_factory: Callable[[], Awaitable[_T]],
        *,
        timeout_seconds: float | None = 30.0,
    ) -> _T:
        """Execute an engine coroutine from a worker thread via the owning event loop."""
        self._ensure_open()
        loop = self._loop
        if loop is None or loop.is_closed() or not loop.is_running():
            raise RuntimeError("SqliteEngineService event loop is not running.")
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            raise RuntimeError(
                "Cannot call run_on_loop_sync from the SqliteEngineService event loop thread; "
                "await async methods instead."
            )
        future = asyncio.run_coroutine_threadsafe(coro_factory(), loop)
        return future.result(timeout=timeout_seconds)

    def start(self) -> None:
        if self._closed:
            return
        self._capture_running_loop()
        self._started = True
        self._telemetry.start_push_loop()
        if self._hot_writers:
            self._wal_maintainer.start()

    def register_database(self, profile: DatabaseProfile) -> DatabaseHandle:
        with self._registry:
            return self._register_database(profile)

    def _register_database(self, profile: DatabaseProfile) -> DatabaseHandle:
        self._ensure_open()
        if profile.db_id in self._profiles or profile.db_id in self._sealed:
            raise DatabaseAlreadyRegisteredError(profile.db_id)
        if any(sealed.resolved_path == profile.resolved_path for sealed in self._sealed.values()):
            raise SqliteSealedFileError(profile.db_id, 'managed_path', 'this path is registered as sealed')
        if profile.tier == DatabaseTier.HOT:
            writer = HotDatabaseWriter(
                profile=profile,
                config=self._config.writer,
                telemetry=self._telemetry,
                maintenance_lease=self._maintenance_lease,
                fair_max_pending=self._config.writer_fair_max_pending,
                per_caller_inflight_cap=self._config.per_caller_writer_inflight_cap,
                read_counts_provider=self._read_pool.db_read_counts,
            )
            self._hot_writers[profile.db_id] = writer
            self._wal_maintainer.register_hot_database(
                profile,
                get_last_write_mono=lambda w=writer: w.last_write_mono,
                get_write_epoch=lambda w=writer: w.visibility_barrier.current_epoch,
                on_wal_update=writer.update_wal_metrics,
            )
            if self._started:
                self._wal_maintainer.start()
        else:
            barrier = self._cold_pool.register_database(profile)
            self._cold_barriers[profile.db_id] = barrier
        self._read_pool.register_database(profile)
        self._profiles[profile.db_id] = profile
        return DatabaseHandle(db_id=profile.db_id, engine=self)

    async def register_sealed_reader(self, db_id: str, path: Path | str) -> SealedReaderHandle:
        """Register a closed, checkpointed shard; cancellation cannot publish an orphan handle."""
        self._capture_running_loop()
        profile = await asyncio.to_thread(self._prepare_sealed, db_id, path)
        # Cancellation may discard a prepared profile, never a published generation.
        return self._publish_sealed(profile)

    def register_sealed_reader_sync(self, db_id: str, path: Path | str) -> SealedReaderHandle:
        """Worker-thread equivalent; validation includes filesystem I/O under the host lease."""
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is not None:
            raise RuntimeError('register_sealed_reader_sync cannot block an event loop; use await register_sealed_reader().')
        return self._publish_sealed(self._prepare_sealed(db_id, path))

    def _check_sealed_slot(self, db_id: str, path: Path) -> None:
        self._ensure_open()
        if not db_id or not db_id.strip():
            raise ValueError('db_id must not be blank')
        if db_id in self._profiles or db_id in self._sealed:
            raise DatabaseAlreadyRegisteredError(db_id)
        if any(sealed.resolved_path == path for sealed in self._sealed.values()):
            raise SqliteSealedFileError(db_id, 'managed_path', 'another live registration owns this path')
        if any(p.resolved_path == path for p in self._profiles.values()):
            raise SqliteSealedFileError(db_id, 'managed_path', 'another live registration owns this path')

    def _prepare_sealed(self, db_id: str, source: Path | str) -> SealedReaderProfile:
        path = Path(source).expanduser()
        with self._registry:
            self._check_sealed_slot(db_id, path)
            self._inspecting_sealed += 1
        try:
            # Some host leases create an advisory lock file beside the database. Never invoke
            # one for a missing or linked path. Repeat all checks once physically leased.
            inspect_sealed_file(db_id, path)
            with self._maintenance_lease.operation_lease(path):
                profile = prepare_sealed_file(db_id, path)
                require_same_sealed_file(profile)
                return profile
        finally:
            with self._registry:
                self._inspecting_sealed -= 1
                self._registry.notify_all()

    def _publish_sealed(self, profile: SealedReaderProfile) -> SealedReaderHandle:
        """Publish in memory only, rechecking admission after the worker released its lease."""
        with self._registry:
            self._check_sealed_slot(profile.db_id, profile.resolved_path)
            self._read_pool.register_database(profile)
            self._telemetry.register_db_provider(profile.db_id, lambda: self._sealed_metrics(profile))
            self._sealed[profile.db_id] = profile
            return SealedReaderHandle(self, profile)

    def _sealed_metrics(self, profile: SealedReaderProfile) -> DatabaseMetricsSnapshot:
        reads, interrupted = self._read_pool.db_read_counts(profile.db_id)
        return DatabaseMetricsSnapshot(
            db_id=profile.db_id, tier='sealed', reads_total=reads, read_interrupted_total=interrupted,
            write_queue_depth=0, max_pending_writes=0, write_queue_ratio=0, writes_total=0, commits_total=0,
            avg_batch_tx_size=0, write_dropped_total=0, busy_error_total=0, wal_size_bytes=0,
            wal_checkpoint_total=0, wal_checkpoint_blocked_total=0, current_write_epoch=0, closed=self._closed,
        )

    async def _query_sealed(
        self, profile: SealedReaderProfile, fetch: Literal['all', 'one'], sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any], lane: ReadLane, deadline_ms: int | None,
        ctx: CallContext | None,
    ) -> QueryResult:
        with self._registry:
            self._ensure_open()
            if self._sealed.get(profile.db_id) is not profile or profile.db_id in self._retiring:
                raise DatabaseNotRegisteredError(profile.db_id)
        return await self._read_pool.query(profile, sql, params, lane=lane, fetch_mode=fetch,
                                           visibility_barrier=None, deadline_ms=deadline_ms, ctx=ctx)

    def _retire_sealed(self, profile: SealedReaderProfile) -> bool:
        db_id = profile.db_id
        with self._registry:
            self._registry.wait_for(lambda: db_id not in self._retiring or self._sealed.get(db_id) is not profile)
            if self._sealed.get(db_id) is not profile:
                return False  # Generation is gone; never close a replacement or authorize its deletion.
            if self._closed:
                raise SqliteEngineClosedError('Engine shutdown in progress; wait for physical release.')
            self._retiring.add(db_id)
        try:
            self._read_pool.close_database_readers(db_id)
            self._telemetry.unregister_db_provider(db_id)
            with self._registry:
                del self._sealed[db_id]
            return True
        finally:
            with self._registry:
                self._retiring.discard(db_id)
                self._registry.notify_all()

    async def unregister_database(self, db_id: str) -> bool:
        """Retire a writable registration. A sealed reader can only be released through its handle."""
        return await asyncio.to_thread(self.unregister_database_sync, db_id)

    def unregister_database_sync(self, db_id: str) -> bool:
        """Blocking worker bridge. True is a file-handle release fence."""
        with self._registry:
            self._registry.wait_for(lambda: db_id not in self._retiring)
            if db_id in self._sealed:
                raise ValueError('Release a sealed registration using its generation-bound handle.')
            profile = self._profiles.get(db_id)
            if profile is None or (self._closed and not self._shutdown_complete):
                return False
            self._retiring.add(db_id)
        try:
            writer = self._hot_writers.get(db_id)
            if writer is not None:
                writer.flush_sync()
            else:
                self._cold_pool.unregister_database(db_id)
            self._read_pool.close_database_readers(db_id)
            if writer is not None:
                if writer.writer_running:
                    self._wal_maintainer.checkpoint_now(db_id, mode="PASSIVE")
                writer.close_sync()
                if writer.writer_running:
                    raise RuntimeError(f"Writer for '{db_id}' did not stop; refuse to release the file.")
                self._wal_maintainer.unregister_hot_database(db_id)
            self._telemetry.unregister_db_provider(db_id)
            with self._registry:
                self._hot_writers.pop(db_id, None)
                self._cold_barriers.pop(db_id, None)
                self._profiles.pop(db_id, None)
            return True
        finally:
            with self._registry:
                self._retiring.discard(db_id)
                self._registry.notify_all()

    def get_database(self, db_id: str) -> DatabaseHandle:
        self._ensure_open()
        self.get_profile(db_id)
        return DatabaseHandle(db_id=db_id, engine=self)

    def find_database_by_path(self, path: str | Path) -> DatabaseHandle | None:
        """Return a writable DatabaseHandle whose resolved path matches ``path``, if registered."""
        self._ensure_open()
        target = Path(path).expanduser().resolve(strict=False)
        with self._registry:
            for db_id, profile in self._profiles.items():
                if db_id in self._retiring:
                    continue
                if profile.resolved_path == target:
                    return DatabaseHandle(db_id=db_id, engine=self)
        return None

    def get_profile(self, db_id: str) -> DatabaseProfile:
        profile = self._profiles.get(db_id)
        if profile is None or db_id in self._retiring:
            raise DatabaseNotRegisteredError(db_id)
        return profile

    def list_databases(self) -> tuple[str, ...]:
        with self._registry:
            return tuple(db_id for db_id in self._profiles if db_id not in self._retiring)

    async def ensure_initialized(self, db_id: str) -> None:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            await self._hot_writers[db_id].ensure_initialized()
        else:
            await self._cold_pool.ensure_initialized(db_id)

    async def execute_write(
        self,
        db_id: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> WriteReceipt:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return await self._hot_writers[db_id].execute_write(
                sql,
                params,
                ctx=ctx,
                deadline_ms=deadline_ms,
            )
        return await self._cold_pool.execute_write(
            db_id,
            sql,
            params,
            ctx=ctx,
            deadline_ms=deadline_ms,
        )

    async def write_transaction(
        self,
        db_id: str,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return await self._hot_writers[db_id].write_transaction(
                fn,
                ctx=ctx,
                deadline_ms=deadline_ms,
            )
        return await self._cold_pool.write_transaction(
            db_id,
            fn,
            ctx=ctx,
            deadline_ms=deadline_ms,
        )

    async def enqueue_write(
        self,
        db_id: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
    ) -> WriteEnqueueAck:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return await self._hot_writers[db_id].enqueue_write(sql, params, ctx=ctx)
        receipt = await self._cold_pool.execute_write(db_id, sql, params, ctx=ctx)
        return WriteEnqueueAck(
            accepted=True,
            dropped=False,
            db_id=db_id,
            write_epoch=receipt.write_epoch,
        )

    def enqueue_write_nowait(
        self,
        db_id: str,
        sql: str | None = None,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        tx_fn: Callable[[sqlite3.Connection], Any] | None = None,
        ctx: CallContext | None = None,
        on_complete: Callable[[bool, BaseException | None], None] | None = None,
    ) -> WriteEnqueueAck:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier != DatabaseTier.HOT:
            raise ValueError(f"Database '{db_id}' is tier '{profile.tier.value}', enqueue_write_nowait requires HOT tier.")
        return self._hot_writers[db_id].enqueue_write_nowait(
            sql,
            params,
            tx_fn=tx_fn,
            ctx=ctx,
            on_complete=on_complete,
        )

    def write_transaction_sync(
        self,
        db_id: str,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        timeout_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier != DatabaseTier.HOT:
            raise ValueError(f"Database '{db_id}' is tier '{profile.tier.value}', write_transaction_sync requires HOT tier.")
        return self._hot_writers[db_id].write_transaction_sync(
            fn,
            ctx=ctx,
            timeout_ms=timeout_ms,
        )

    def flush_sync(self, db_id: str, *, timeout_ms: int | None = None) -> int:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return self._hot_writers[db_id].flush_sync(timeout_ms=timeout_ms)
        return self._cold_barriers[db_id].current_epoch

    def is_writer_running(self, db_id: str) -> bool:
        if self._closed:
            return False
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return self._hot_writers[db_id].writer_running
        return False

    async def flush(self, db_id: str, *, timeout_ms: int | None = None) -> int:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return await self._hot_writers[db_id].flush(timeout_ms=timeout_ms)
        return self._cold_barriers[db_id].current_epoch

    async def wait_visible(self, db_id: str, target_epoch: int, *, timeout_ms: int | None = None) -> None:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            await self._hot_writers[db_id].wait_visible(target_epoch, timeout_ms=timeout_ms)
        else:
            await self._cold_barriers[db_id].wait_visible(target_epoch, timeout_ms=timeout_ms)

    async def query_all(
        self,
        db_id: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        await self.ensure_initialized(db_id)
        if self.get_profile(db_id) is not profile:
            raise DatabaseNotRegisteredError(db_id)
        barrier = (
            self._hot_writers[db_id].visibility_barrier
            if profile.tier == DatabaseTier.HOT
            else self._cold_barriers[db_id]
        )
        return await self._read_pool.query(
            profile,
            sql,
            params,
            lane=lane,
            fetch_mode="all",
            min_write_epoch=min_write_epoch,
            visibility_barrier=barrier,
            singleflight_key=singleflight_key,
            deadline_ms=deadline_ms,
            ctx=ctx,
        )

    async def query_one(
        self,
        db_id: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult:
        self._ensure_open()
        self._capture_running_loop()
        profile = self.get_profile(db_id)
        await self.ensure_initialized(db_id)
        if self.get_profile(db_id) is not profile:
            raise DatabaseNotRegisteredError(db_id)
        barrier = (
            self._hot_writers[db_id].visibility_barrier
            if profile.tier == DatabaseTier.HOT
            else self._cold_barriers[db_id]
        )
        return await self._read_pool.query(
            profile,
            sql,
            params,
            lane=lane,
            fetch_mode="one",
            min_write_epoch=min_write_epoch,
            visibility_barrier=barrier,
            singleflight_key=singleflight_key,
            deadline_ms=deadline_ms,
            ctx=ctx,
        )

    async def checkpoint_now(self, db_id: str, *, mode: str = "PASSIVE") -> WalStatusSnapshot:
        self._ensure_open()
        profile = self.get_profile(db_id)
        if profile.tier != DatabaseTier.HOT:
            raise ValueError(f"Database '{db_id}' is tier '{profile.tier.value}', checkpoint_now requires HOT tier.")
        await self.ensure_initialized(db_id)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, lambda: self._wal_maintainer.checkpoint_now(db_id, mode=mode, expected_profile=profile),
        )

    def database_metrics_snapshot(self, db_id: str) -> DatabaseMetricsSnapshot:
        with self._registry:
            sealed = self._sealed.get(db_id)
            if sealed is not None and db_id not in self._retiring:
                return self._sealed_metrics(sealed)
        profile = self.get_profile(db_id)
        if profile.tier == DatabaseTier.HOT:
            return self._hot_writers[db_id].metrics_snapshot()
        return self._cold_pool.db_snapshot(db_id)

    async def aclose(self) -> None:
        with self._registry:
            if self._shutdown_complete:
                return
            if self._shutdown_task is None:
                self._closed = True
                self._shutdown_task = asyncio.create_task(self._close_resources())
            task = self._shutdown_task
        # Multiple waiters observe the same outcome, including if another waiter is cancelled.
        await asyncio.shield(task)

    async def _close_resources(self) -> None:
        with self._registry:
            draining = bool(self._retiring or self._inspecting_sealed)
        if draining:
            def wait_for_retirement() -> None:
                with self._registry:
                    self._registry.wait_for(lambda: not self._retiring and not self._inspecting_sealed)
            await asyncio.to_thread(wait_for_retirement)
        await self._telemetry.stop_push_loop()
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._wal_maintainer.close)
        for writer in list(self._hot_writers.values()):
            await writer.aclose()
        await self._cold_pool.aclose()
        await self._read_pool.aclose()
        self._loop = None
        with self._registry:
            for db_id in self._sealed:
                self._read_pool.close_database_readers(db_id)
                self._telemetry.unregister_db_provider(db_id)
            self._sealed.clear()
            self._shutdown_complete = True
            self._registry.notify_all()

    async def __aenter__(self) -> SqliteEngineService:
        self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def _ensure_open(self) -> None:
        if self._closed:
            raise SqliteEngineClosedError("SqliteEngineService is closed.")
