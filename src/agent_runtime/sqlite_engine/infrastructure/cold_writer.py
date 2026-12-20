"""Shared write pool for COLD databases guarded by coroutine per-DB async_lease."""
from __future__ import annotations

import asyncio
import contextvars
import sqlite3
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future as ConcurrentFuture
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, TypeVar

from agent_runtime.sqlite_engine.infrastructure.connection_factory import (
    is_sqlite_busy_or_locked,
    measure_db_files,
    open_writer_connection,
    sanitize_sql_fingerprint,
)
from agent_runtime.sqlite_engine.infrastructure.fair_scheduler import (
    AsyncDbLockRegistry,
    FairScheduler,
    VisibilityBarrier,
)
from agent_runtime.sqlite_engine.infrastructure.telemetry import SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile, ReadPoolConfig
from agent_runtime.sqlite_engine.sqlite_engine_errors import (
    SqliteBusyTimeoutError,
    SqliteEngineClosedError,
    SqliteSchemaInitError,
)
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    CallContext,
    DatabaseMetricsSnapshot,
    MaintenanceLeasePort,
    PoolMetricsSnapshot,
    WriteReceipt,
)

_T = TypeVar("_T")


@dataclass(slots=True)
class _ColdDbState:
    profile: DatabaseProfile
    barrier: VisibilityBarrier = field(default_factory=VisibilityBarrier)
    io_lock: threading.Lock = field(default_factory=threading.Lock)
    retired: bool = False
    init_lock: asyncio.Lock | None = None
    initialized: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock)
    assigned_epoch: int = 0
    writes_total: int = 0
    commits_total: int = 0
    busy_error_total: int = 0
    wal_size_bytes: int = 0


class ColdWritePool:
    """Shared small ThreadPoolExecutor with per-DB async_lease preventing head-of-line blocking."""

    def __init__(
        self,
        *,
        config: ReadPoolConfig,
        telemetry: SqliteTelemetryRegistry,
        maintenance_lease: MaintenanceLeasePort,
        cold_lock_timeout_ms: int | None = 30_000,
        read_counts_provider: Callable[[str], tuple[int, int]] | None = None,
    ) -> None:
        self._config = config
        self._telemetry = telemetry
        self._maintenance_lease = maintenance_lease
        self._cold_lock_timeout_ms = cold_lock_timeout_ms
        self._read_counts_provider = read_counts_provider or (lambda _db: (0, 0))
        self._locks = AsyncDbLockRegistry()
        self._scheduler = FairScheduler(
            pool_name="sqlite-cold-write",
            global_cap=config.cold_write_max_workers,
            per_caller_soft_cap=config.effective_per_caller_cold_soft_cap,
            max_pending=config.cold_write_max_pending,
        )

        self._guard = threading.Lock()
        self._closed = False
        self._executor: ThreadPoolExecutor | None = None
        self._active_workers = 0
        self._queued_in_executor = 0
        self._dbs: dict[str, _ColdDbState] = {}

        telemetry.register_pool_provider("sqlite-cold-write", self.pool_stats)
        telemetry.register_cold_lock_count_provider(self._locks.active_lock_count)

    def register_database(self, profile: DatabaseProfile) -> VisibilityBarrier:
        state = _ColdDbState(profile=profile)
        with self._guard:
            self._dbs[profile.db_id] = state
        self._telemetry.register_db_provider(profile.db_id, lambda db_id=profile.db_id: self.db_snapshot(db_id))
        return state.barrier

    def unregister_database(self, db_id: str) -> None:
        with self._guard:
            state = self._dbs.pop(db_id, None)
        if state is not None:
            with state.io_lock:
                state.retired = True

    @contextmanager
    def _operation(self, state: _ColdDbState):
        with state.io_lock:
            if state.retired:
                raise SqliteEngineClosedError(f"Cold database '{state.profile.db_id}' was retired.")
            with self._maintenance_lease.operation_lease(state.profile.resolved_path):
                yield

    def db_snapshot(self, db_id: str) -> DatabaseMetricsSnapshot:
        reads_total, read_interrupted_total = self._read_counts_provider(db_id)
        state = self._dbs[db_id]
        with state.lock:
            return DatabaseMetricsSnapshot(
                db_id=db_id,
                tier=state.profile.tier.value,
                write_queue_depth=0,
                max_pending_writes=self._config.cold_write_max_pending,
                write_queue_ratio=0.0,
                writes_total=state.writes_total,
                commits_total=state.commits_total,
                avg_batch_tx_size=1.0 if state.commits_total > 0 else 0.0,
                write_dropped_total=0,
                busy_error_total=state.busy_error_total,
                reads_total=reads_total,
                read_interrupted_total=read_interrupted_total,
                wal_size_bytes=state.wal_size_bytes,
                wal_checkpoint_total=0,
                wal_checkpoint_blocked_total=0,
                current_write_epoch=state.barrier.current_epoch,
                closed=self._closed,
            )

    def pool_stats(self) -> PoolMetricsSnapshot:
        with self._guard:
            active = self._active_workers
            queued_exec = self._queued_in_executor
        fstats = self._scheduler.stats()
        pending_total = fstats.waiting_count + queued_exec
        max_w = self._config.cold_write_max_workers
        return PoolMetricsSnapshot(
            pool_name="sqlite-cold-write",
            active_workers=active,
            max_workers=max_w,
            pending_count=pending_total,
            max_pending=fstats.max_pending,
            waiting_count=fstats.waiting_count,
            rejected_total=fstats.rejected_total,
            timeout_total=fstats.timeout_total,
            utilization_ratio=round(active / max_w, 4) if max_w > 0 else 0.0,
        )

    def _get_or_create_executor(self) -> ThreadPoolExecutor:
        with self._guard:
            if self._closed:
                raise SqliteEngineClosedError("ColdWritePool is closed.")
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self._config.cold_write_max_workers,
                    thread_name_prefix="sqlite-cold-write",
                )
            self._queued_in_executor += 1
            return self._executor

    async def ensure_initialized(self, db_id: str) -> None:
        state = self._dbs[db_id]
        if state.initialized:
            return
        if state.init_lock is None:
            state.init_lock = asyncio.Lock()
        async with state.init_lock:
            if state.initialized:
                return
            async with self._locks.async_lease(db_id, timeout_ms=self._cold_lock_timeout_ms):
                if state.initialized:
                    return
                async with self._scheduler.acquire("system"):
                    await self._submit_to_executor(lambda: self._init_schema_sync(state))
                    state.initialized = True

    async def execute_write(
        self,
        db_id: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> WriteReceipt:
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = ctx.operation_name if ctx and ctx.operation_name else "cold_execute_write"
        eff_deadline = deadline_ms if deadline_ms is not None else (ctx.deadline_ms if ctx else None)
        explicit_trace_id = ctx.trace_id if ctx is not None else None
        state = self._dbs[db_id]
        sql_fp = sanitize_sql_fingerprint(sql)
        await self.ensure_initialized(db_id)

        def _work(conn: sqlite3.Connection) -> tuple[Any, int, int | None]:
            cur = conn.execute(sql, params)
            try:
                return None, int(cur.rowcount), cur.lastrowid
            finally:
                cur.close()

        _, receipt = await self._run_write(
            state=state,
            caller_id=caller_id,
            operation=operation,
            sql_fp=sql_fp,
            deadline_ms=eff_deadline,
            work=_work,
            trace_id=explicit_trace_id,
        )
        return receipt

    async def write_transaction(
        self,
        db_id: str,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = ctx.operation_name if ctx and ctx.operation_name else "cold_write_transaction"
        eff_deadline = deadline_ms if deadline_ms is not None else (ctx.deadline_ms if ctx else None)
        state = self._dbs[db_id]
        await self.ensure_initialized(db_id)

        def _work(conn: sqlite3.Connection) -> tuple[_T, int, int | None]:
            res = fn(conn)
            return res, 0, None

        return await self._run_write(
            state=state,
            caller_id=caller_id,
            operation=operation,
            sql_fp="TX CALLBACK",
            deadline_ms=eff_deadline,
            work=_work,
            trace_id=ctx.trace_id if ctx is not None else None,
        )

    async def _run_write(
        self,
        *,
        state: _ColdDbState,
        caller_id: str,
        operation: str,
        sql_fp: str,
        deadline_ms: int | None,
        work: Callable[[sqlite3.Connection], tuple[Any, int, int | None]],
        trace_id: str | None = None,
    ) -> tuple[Any, WriteReceipt]:
        op_id = self._telemetry.inflight.start(
            db_id=state.profile.db_id,
            operation=operation,
            lane="cold_write",
            sql_fingerprint=sql_fp,
            caller_id=caller_id,
            phase="cold_db_lock_wait",
            is_read_tx=False,
        )
        lock_timeout = deadline_ms if deadline_ms is not None else self._cold_lock_timeout_ms
        try:
            # Acquire coroutine per-DB lock BEFORE entering FairScheduler/worker pool
            # so a contending cold DB never exhausts workers shared with other cold DBs.
            async with self._locks.async_lease(state.profile.db_id, timeout_ms=lock_timeout) as lock_wait_ms:
                self._telemetry.inflight.update_phase(op_id, phase="fair_wait")
                async with self._scheduler.acquire(caller_id, deadline_ms=deadline_ms) as fair_wait_ms:
                    self._telemetry.inflight.update_phase(op_id, phase="pool_queue_wait")

                    def _sync_exec() -> tuple[Any, int, int | None, int, float, float]:
                        thread_name = threading.current_thread().name
                        self._telemetry.inflight.update_phase(
                            op_id, phase="executing", worker_thread=thread_name
                        )
                        lease_start = time.perf_counter()
                        with self._operation(state):
                            lease_wait = max(0.0, (time.perf_counter() - lease_start) * 1000.0)
                            t_exec0 = time.perf_counter()
                            conn = open_writer_connection(state.profile, check_same_thread=True)
                            try:
                                conn.execute("BEGIN IMMEDIATE")
                                value, rc, lid = work(conn)
                                conn.execute("COMMIT")
                                exec_ms = max(0.0, (time.perf_counter() - t_exec0) * 1000.0)
                            except BaseException as exc:
                                if conn.in_transaction:
                                    try:
                                        conn.execute("ROLLBACK")
                                    except Exception:
                                        pass
                                if is_sqlite_busy_or_locked(exc):
                                    with state.lock:
                                        state.busy_error_total += 1
                                    raise SqliteBusyTimeoutError(state.profile.db_id, str(exc)) from exc
                                raise
                            finally:
                                conn.close()
                        _, wal_b, _ = measure_db_files(state.profile.resolved_path)
                        with state.lock:
                            state.assigned_epoch += 1
                            epoch = state.assigned_epoch
                            state.writes_total += 1
                            state.commits_total += 1
                            state.wal_size_bytes = wal_b
                        state.barrier.advance(epoch)
                        return value, rc, lid, epoch, lease_wait, exec_ms

                    pool_queue_ms, (val, rc, lid, epoch, lease_wait_ms, exec_ms) = await self._submit_to_executor(
                        _sync_exec
                    )

            db_wait_ms = lock_wait_ms + pool_queue_ms
            total_ms = fair_wait_ms + db_wait_ms + lease_wait_ms + exec_ms
            self._telemetry.record_span(
                op_id=op_id,
                db_id=state.profile.db_id,
                operation=operation,
                lane="cold_write",
                sql_fingerprint=sql_fp,
                caller_id=caller_id,
                fair_queue_wait_ms=fair_wait_ms,
                db_queue_wait_ms=db_wait_ms,
                lease_or_busy_wait_ms=lease_wait_ms,
                sqlite_exec_ms=exec_ms,
                total_ms=total_ms,
                batch_size=1,
                status="ok",
                error_code=None,
                trace_id=trace_id,
            )
            receipt = WriteReceipt(
                db_id=state.profile.db_id,
                write_epoch=epoch,
                rowcount=rc,
                lastrowid=lid,
                batch_size=1,
                total_ms=round(total_ms, 3),
                fair_queue_wait_ms=round(fair_wait_ms, 3),
                db_queue_wait_ms=round(db_wait_ms, 3),
                lease_or_busy_wait_ms=round(lease_wait_ms, 3),
                sqlite_exec_ms=round(exec_ms, 3),
            )
            return val, receipt
        except BaseException as exc:
            self._telemetry.record_span(
                op_id=op_id,
                db_id=state.profile.db_id,
                operation=operation,
                lane="cold_write",
                sql_fingerprint=sql_fp,
                caller_id=caller_id,
                fair_queue_wait_ms=0.0,
                db_queue_wait_ms=0.0,
                lease_or_busy_wait_ms=0.0,
                sqlite_exec_ms=0.0,
                total_ms=0.0,
                batch_size=1,
                status="error",
                error_code=getattr(exc, "code", type(exc).__name__),
                trace_id=trace_id,
            )
            raise
        finally:
            self._telemetry.inflight.finish(op_id)

    def _init_schema_sync(self, state: _ColdDbState) -> None:
        with self._operation(state):
            conn = open_writer_connection(state.profile, check_same_thread=True)
            try:
                if state.profile.schema_initializer is not None:
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        state.profile.schema_initializer(conn)
                        if conn.in_transaction:
                            conn.execute("COMMIT")
                    except BaseException as exc:
                        if conn.in_transaction:
                            try:
                                conn.execute("ROLLBACK")
                            except Exception:
                                pass
                        raise SqliteSchemaInitError(state.profile.db_id, exc) from exc
            finally:
                conn.close()

    async def _submit_to_executor(self, fn: Callable[[], _T]) -> tuple[float, _T]:
        loop = asyncio.get_running_loop()
        executor = self._get_or_create_executor()
        ctx = contextvars.copy_context()
        submitted_mono = time.perf_counter()
        started = False

        def _entry() -> tuple[float, _T]:
            nonlocal started
            started_mono = time.perf_counter()
            with self._guard:
                started = True
                self._queued_in_executor = max(0, self._queued_in_executor - 1)
                self._active_workers += 1
            try:
                queue_ms = max(0.0, (started_mono - submitted_mono) * 1000.0)
                return queue_ms, fn()
            finally:
                with self._guard:
                    self._active_workers = max(0, self._active_workers - 1)

        try:
            cf_future: ConcurrentFuture[tuple[float, _T]] = executor.submit(ctx.run, _entry)
        except BaseException:
            with self._guard:
                if not started:
                    started = True
                    self._queued_in_executor = max(0, self._queued_in_executor - 1)
            raise

        def _cleanup(fut: ConcurrentFuture[tuple[float, _T]]) -> None:
            if fut.cancelled():
                with self._guard:
                    if not started:
                        self._queued_in_executor = max(0, self._queued_in_executor - 1)

        cf_future.add_done_callback(_cleanup)
        return await asyncio.wrap_future(cf_future, loop=loop)

    async def aclose(self) -> None:
        with self._guard:
            if self._closed:
                return
            self._closed = True
            executor = self._executor
            self._executor = None
        if executor is not None:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, executor.shutdown, True)
