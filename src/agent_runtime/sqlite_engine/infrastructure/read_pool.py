"""Bulkhead-isolated dual read pools (fast/heavy) with thread-local read-only connections and conn.interrupt()."""
from __future__ import annotations

import asyncio
import contextvars
import sqlite3
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from concurrent.futures import Future as ConcurrentFuture
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Literal

from agent_runtime.sqlite_engine.infrastructure.connection_factory import (
    detect_full_table_scan,
    is_sqlite_busy_or_locked,
    is_sqlite_interrupted_error,
    is_sqlite_readonly_error,
    open_reader_connection,
    require_same_sealed_file,
    sanitize_sql_fingerprint,
)
from agent_runtime.sqlite_engine.infrastructure.fair_scheduler import (
    FairScheduler,
    SingleflightGroup,
    VisibilityBarrier,
)
from agent_runtime.sqlite_engine.infrastructure.telemetry import SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile, ReadPoolConfig, SealedReaderProfile
from agent_runtime.sqlite_engine.sqlite_engine_errors import (
    DatabaseNotRegisteredError,
    SqliteBusyTimeoutError,
    SqliteEngineClosedError,
    SqliteQueryInterruptedError,
    SqliteReadOnlyViolationError,
)
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    CallContext,
    MaintenanceLeasePort,
    PoolMetricsSnapshot,
    QueryResult,
    ReadLane,
)


@dataclass(slots=True, weakref_slot=True)
class _ReaderConnHolder:
    db_id: str
    conn: sqlite3.Connection
    state_lock: threading.Lock = field(default_factory=threading.Lock)
    generation: int = 0
    closed: bool = False


@dataclass(slots=True)
class _ActiveQueryRef:
    lock: threading.Lock = field(default_factory=threading.Lock)
    holder: _ReaderConnHolder | None = None
    generation: int = 0
    finished: bool = False
    interrupted: bool = False


@dataclass(slots=True)
class _ReadPoolBucket:
    name: str
    max_workers: int
    thread_prefix: str
    scheduler: FairScheduler
    executor: ThreadPoolExecutor | None = None
    active_workers: int = 0
    queued_in_executor: int = 0


class DualReadPool:
    """Manages physically isolated fast/heavy read ThreadPoolExecutors and thread-local RO connections."""

    def __init__(
        self,
        *,
        config: ReadPoolConfig,
        telemetry: SqliteTelemetryRegistry,
        maintenance_lease: MaintenanceLeasePort,
    ) -> None:
        self._config = config
        self._telemetry = telemetry
        self._maintenance_lease = maintenance_lease
        self._singleflight = SingleflightGroup()

        self._guard = threading.Lock()
        self._closed = False
        self._buckets: dict[ReadLane, _ReadPoolBucket] = {
            ReadLane.FAST: _ReadPoolBucket(
                name="sqlite-read-fast",
                max_workers=config.fast_max_workers,
                thread_prefix="sqlite-read-fast",
                scheduler=FairScheduler(
                    pool_name="sqlite-read-fast",
                    global_cap=config.fast_max_workers,
                    per_caller_soft_cap=config.effective_per_caller_fast_soft_cap,
                    max_pending=config.fast_max_pending,
                ),
            ),
            ReadLane.HEAVY: _ReadPoolBucket(
                name="sqlite-read-heavy",
                max_workers=config.heavy_max_workers,
                thread_prefix="sqlite-read-heavy",
                scheduler=FairScheduler(
                    pool_name="sqlite-read-heavy",
                    global_cap=config.heavy_max_workers,
                    per_caller_soft_cap=config.effective_per_caller_heavy_soft_cap,
                    max_pending=config.heavy_max_pending,
                ),
            ),
        }

        self._tls = threading.local()
        self._holders_lock = threading.Condition()
        self._profiles: dict[str, DatabaseProfile | SealedReaderProfile] = {}
        self._reading: dict[str, int] = {}
        self._all_holders: list[_ReaderConnHolder] = []

        self._explain_lock = threading.Lock()
        self._last_explain_mono: dict[tuple[str, str], float] = {}

        self._read_stats_lock = threading.Lock()
        self._interrupted_by_db: dict[str, int] = {}

        telemetry.register_pool_provider("sqlite-read-fast", lambda: self.pool_stats(ReadLane.FAST))
        telemetry.register_pool_provider("sqlite-read-heavy", lambda: self.pool_stats(ReadLane.HEAVY))

    def db_read_counts(self, db_id: str) -> tuple[int, int]:
        reads = self._telemetry.db_read_count(db_id)
        with self._read_stats_lock:
            interrupted = self._interrupted_by_db.get(db_id, 0)
        return reads, interrupted

    def pool_stats(self, lane: ReadLane) -> PoolMetricsSnapshot:
        with self._guard:
            bucket = self._buckets[lane]
            active = bucket.active_workers
            queued_exec = bucket.queued_in_executor
        fstats = bucket.scheduler.stats()
        pending_total = fstats.waiting_count + queued_exec
        return PoolMetricsSnapshot(
            pool_name=bucket.name,
            active_workers=active,
            max_workers=bucket.max_workers,
            pending_count=pending_total,
            max_pending=fstats.max_pending,
            waiting_count=fstats.waiting_count,
            rejected_total=fstats.rejected_total,
            timeout_total=fstats.timeout_total,
            utilization_ratio=round(active / bucket.max_workers, 4) if bucket.max_workers > 0 else 0.0,
        )

    def _get_or_create_executor(self, lane: ReadLane) -> tuple[ThreadPoolExecutor, _ReadPoolBucket]:
        with self._guard:
            if self._closed:
                raise SqliteEngineClosedError("DualReadPool is closed.")
            bucket = self._buckets[lane]
            if bucket.executor is None:
                bucket.executor = ThreadPoolExecutor(
                    max_workers=bucket.max_workers,
                    thread_name_prefix=bucket.thread_prefix,
                )
            bucket.queued_in_executor += 1
            return bucket.executor, bucket

    def register_database(self, profile: DatabaseProfile | SealedReaderProfile) -> None:
        with self._holders_lock:
            self._profiles[profile.db_id] = profile
        with self._read_stats_lock:
            self._interrupted_by_db.setdefault(profile.db_id, 0)

    def close_database_readers(self, db_id: str) -> None:
        with self._holders_lock:
            self._profiles.pop(db_id, None)
            self._holders_lock.wait_for(lambda: db_id not in self._reading)
            holders = [h for h in self._all_holders if h.db_id == db_id]
            self._all_holders = [h for h in self._all_holders if h.db_id != db_id]
        for holder in holders:
            with holder.state_lock:
                holder.closed = True
                holder.conn.close()
        with self._read_stats_lock:
            self._interrupted_by_db.pop(db_id, None)
        with self._explain_lock:
            for key in [key for key in self._last_explain_mono if key[0] == db_id]:
                del self._last_explain_mono[key]

    @contextmanager
    def _leased_holder(self, profile: DatabaseProfile | SealedReaderProfile) -> Iterator[tuple[_ReaderConnHolder, float]]:
        if isinstance(profile, SealedReaderProfile):
            require_same_sealed_file(profile)
            started = time.perf_counter()
            with self._maintenance_lease.operation_lease(profile.resolved_path):
                wait_ms = (time.perf_counter() - started) * 1000
                require_same_sealed_file(profile)
                yield self._get_or_open_holder(profile), wait_ms
        else:
            holder = self._get_or_open_holder(profile)
            started = time.perf_counter()
            with self._maintenance_lease.operation_lease(profile.resolved_path):
                yield holder, (time.perf_counter() - started) * 1000

    def _get_or_open_holder(self, profile: DatabaseProfile | SealedReaderProfile) -> _ReaderConnHolder:
        cache = getattr(self._tls, "conns", None)
        if cache is None:
            cache = weakref.WeakValueDictionary()
            self._tls.conns = cache
        holder = cache.get(profile.db_id)
        if holder is not None and not holder.closed:
            return holder
        conn = open_reader_connection(profile)
        holder = _ReaderConnHolder(db_id=profile.db_id, conn=conn)
        cache[profile.db_id] = holder
        with self._holders_lock:
            if self._closed:
                holder.closed = True
                conn.close()
                raise SqliteEngineClosedError("DualReadPool is closed.")
            self._all_holders.append(holder)
        return holder

    async def query(
        self,
        profile: DatabaseProfile | SealedReaderProfile,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        fetch_mode: Literal["all", "one"] = "all",
        min_write_epoch: int | None = None,
        visibility_barrier: VisibilityBarrier | None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult:
        if self._closed:
            raise SqliteEngineClosedError("DualReadPool is closed.")
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else ("query_one" if fetch_mode == "one" else "query_all"))
        eff_deadline = deadline_ms if deadline_ms is not None else (ctx.deadline_ms if ctx else None)
        explicit_trace_id = ctx.trace_id if ctx is not None else None

        if min_write_epoch is not None and min_write_epoch > 0:
            if visibility_barrier is None:
                raise ValueError('A sealed reader has no write epoch.')
            await visibility_barrier.wait_visible(min_write_epoch, timeout_ms=eff_deadline)

        async def _execute_once() -> QueryResult:
            return await self._run_single_query(
                profile=profile,
                sql=sql,
                params=params,
                lane=lane,
                fetch_mode=fetch_mode,
                visibility_barrier=visibility_barrier,
                caller_id=caller_id,
                operation=operation,
                deadline_ms=eff_deadline,
                trace_id=explicit_trace_id,
            )

        if singleflight_key is None:
            return await _execute_once()

        sf_key = (profile.db_id, lane.value, fetch_mode, singleflight_key)
        res, shared = await self._singleflight.execute(sf_key, _execute_once)
        if shared:
            self._telemetry.incr_singleflight_saved()
            return QueryResult(
                db_id=res.db_id,
                lane=res.lane,
                rows=res.rows,
                columns=res.columns,
                row_count=res.row_count,
                write_epoch_observed=res.write_epoch_observed,
                singleflight_shared=True,
                total_ms=res.total_ms,
            )
        return res

    async def _run_single_query(
        self,
        *,
        profile: DatabaseProfile | SealedReaderProfile,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any],
        lane: ReadLane,
        fetch_mode: Literal["all", "one"],
        visibility_barrier: VisibilityBarrier | None,
        caller_id: str,
        operation: str,
        deadline_ms: int | None,
        trace_id: str | None = None,
    ) -> QueryResult:
        bucket = self._buckets[lane]
        sql_fp = sanitize_sql_fingerprint(sql)
        op_id = self._telemetry.inflight.start(
            db_id=profile.db_id,
            operation=operation,
            lane=f"read_{lane.value}",
            sql_fingerprint=sql_fp,
            caller_id=caller_id,
            phase="fair_wait",
            is_read_tx=True,
        )
        fair_wait_ms = 0.0
        pool_queue_ms = 0.0
        lease_wait_ms = 0.0
        exec_ms = 0.0
        has_scan: bool | None = None
        status = "ok"
        error_code: str | None = None

        try:
            async with bucket.scheduler.acquire(caller_id, deadline_ms=deadline_ms) as fair_ms:
                fair_wait_ms = fair_ms

                active_ref = _ActiveQueryRef()
                loop = asyncio.get_running_loop()
                executor, _ = self._get_or_create_executor(lane)
                ctx_copy = contextvars.copy_context()
                submitted_mono = time.perf_counter()
                started_flag = False

                def _worker() -> tuple[float, float, float, tuple[tuple[Any, ...], ...], tuple[str, ...], int, bool | None]:
                    nonlocal started_flag
                    started_mono = time.perf_counter()
                    thread_name = threading.current_thread().name
                    with self._guard:
                        started_flag = True
                        bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)
                        bucket.active_workers += 1
                    pinned = False
                    try:
                        with self._holders_lock:
                            if self._profiles.get(profile.db_id) is not profile:
                                if isinstance(profile, SealedReaderProfile):
                                    raise DatabaseNotRegisteredError(profile.db_id)
                                raise SqliteEngineClosedError(f"Reader for '{profile.db_id}' was retired.")
                            self._reading[profile.db_id] = self._reading.get(profile.db_id, 0) + 1
                            pinned = True
                        q_ms = max(0.0, (started_mono - submitted_mono) * 1000.0)
                        self._telemetry.inflight.update_phase(op_id, phase="lease_wait", worker_thread=thread_name)
                        with self._leased_holder(profile) as (holder, l_ms):
                            with active_ref.lock:
                                if active_ref.interrupted:
                                    raise SqliteQueryInterruptedError(profile.db_id, "cancelled before execution")
                                with holder.state_lock:
                                    if holder.closed:
                                        raise SqliteEngineClosedError("Reader connection is closed.")
                                    holder.generation += 1
                                    active_ref.holder = holder
                                    active_ref.generation = holder.generation
                            self._telemetry.inflight.update_phase(
                                op_id, phase="executing", worker_thread=thread_name, mark_read_tx_open=True,
                            )
                            t0 = time.perf_counter()
                            cur: sqlite3.Cursor | None = None
                            try:
                                cur = holder.conn.execute(sql, params)
                                cols = tuple(desc[0] for desc in (cur.description or ()))
                                if fetch_mode == "one":
                                    one = cur.fetchone()
                                    if one is None:
                                        rows_tuple = ()
                                    else:
                                        rows_tuple = (one if isinstance(one, tuple) else tuple(one),)
                                else:
                                    rows_tuple = tuple(cur.fetchall())
                                e_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                                observed_epoch = visibility_barrier.current_epoch if visibility_barrier is not None else 0
                                scan_flag: bool | None = None
                                if e_ms >= self._telemetry.config.slow_sqlite_exec_ms:
                                    scan_flag = self._maybe_explain_scan(holder.conn, profile.db_id, sql_fp, sql, params)
                                if isinstance(profile, SealedReaderProfile):
                                    require_same_sealed_file(profile)
                                return q_ms, l_ms, e_ms, rows_tuple, cols, observed_epoch, scan_flag
                            except BaseException as exc:
                                if is_sqlite_interrupted_error(exc):
                                    raise SqliteQueryInterruptedError(profile.db_id, str(exc)) from exc
                                if is_sqlite_readonly_error(exc) or (isinstance(profile, SealedReaderProfile)
                                        and getattr(exc, 'sqlite_errorcode', None) == sqlite3.SQLITE_AUTH):
                                    raise SqliteReadOnlyViolationError(profile.db_id, str(exc)) from exc
                                if is_sqlite_busy_or_locked(exc):
                                    raise SqliteBusyTimeoutError(profile.db_id, str(exc)) from exc
                                raise
                            finally:
                                if cur is not None:
                                    try:
                                        cur.close()
                                    except Exception:
                                        pass
                                try:
                                    if holder.conn.in_transaction:
                                        holder.conn.rollback()
                                except Exception:
                                    pass
                    finally:
                        with active_ref.lock:
                            active_ref.finished = True
                        if pinned:
                            with self._holders_lock:
                                self._reading[profile.db_id] -= 1
                                if not self._reading[profile.db_id]:
                                    del self._reading[profile.db_id]
                                    self._holders_lock.notify_all()
                        with self._guard:
                            bucket.active_workers = max(0, bucket.active_workers - 1)

                try:
                    cf_future: ConcurrentFuture[Any] = executor.submit(ctx_copy.run, _worker)
                except BaseException:
                    with self._guard:
                        if not started_flag:
                            started_flag = True
                            bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)
                    raise

                def _cleanup_on_cancel(fut: ConcurrentFuture[Any]) -> None:
                    if fut.cancelled():
                        with self._guard:
                            if not started_flag:
                                bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)

                cf_future.add_done_callback(_cleanup_on_cancel)
                aio_future = asyncio.wrap_future(cf_future, loop=loop)
                # Prevent "Future exception was never retrieved" warnings if interrupted on timeout
                aio_future.add_done_callback(lambda f: f.exception() if (f.done() and not f.cancelled()) else None)

                try:
                    if deadline_ms is not None:
                        pool_queue_ms, lease_wait_ms, exec_ms, rows_tuple, cols, obs_epoch, has_scan = await asyncio.wait_for(
                            asyncio.shield(aio_future),
                            timeout=deadline_ms / 1000.0,
                        )
                    else:
                        pool_queue_ms, lease_wait_ms, exec_ms, rows_tuple, cols, obs_epoch, has_scan = await aio_future
                except asyncio.TimeoutError as exc:
                    self._trigger_interrupt(profile.db_id, active_ref)
                    status = "timeout"
                    error_code = "sqlite_query_interrupted"
                    raise SqliteQueryInterruptedError(
                        profile.db_id,
                        f"query exceeded deadline {deadline_ms}ms and was interrupted",
                    ) from exc
                except asyncio.CancelledError:
                    self._trigger_interrupt(profile.db_id, active_ref)
                    status = "cancelled"
                    error_code = "cancelled"
                    raise

            total_ms = fair_wait_ms + pool_queue_ms + lease_wait_ms + exec_ms
            return QueryResult(
                db_id=profile.db_id,
                lane=lane.value,
                rows=rows_tuple,
                columns=cols,
                row_count=len(rows_tuple),
                write_epoch_observed=obs_epoch,
                singleflight_shared=False,
                total_ms=round(total_ms, 3),
            )
        except BaseException as exc:
            if status == "ok":
                status = "error"
                error_code = getattr(exc, "code", type(exc).__name__)
            raise
        finally:
            total_ms = fair_wait_ms + pool_queue_ms + lease_wait_ms + exec_ms
            self._telemetry.record_span(
                op_id=op_id,
                db_id=profile.db_id,
                operation=operation,
                lane=f"read_{lane.value}",
                sql_fingerprint=sql_fp,
                caller_id=caller_id,
                fair_queue_wait_ms=fair_wait_ms,
                db_queue_wait_ms=pool_queue_ms,
                lease_or_busy_wait_ms=lease_wait_ms,
                sqlite_exec_ms=exec_ms,
                total_ms=total_ms,
                batch_size=1,
                has_full_table_scan=has_scan,
                status=status,
                error_code=error_code,
                db_id_for_read=profile.db_id if status == "ok" else None,
                trace_id=trace_id,
            )
            self._telemetry.inflight.finish(op_id)

    def _trigger_interrupt(self, db_id: str, active_ref: _ActiveQueryRef) -> None:
        with active_ref.lock:
            active_ref.interrupted = True
            holder = active_ref.holder
            expected_gen = active_ref.generation
            finished = active_ref.finished
        if holder is None or finished:
            return
        with holder.state_lock:
            if holder.closed or holder.generation != expected_gen:
                return
            try:
                holder.conn.interrupt()
            except Exception:
                return
        self._telemetry.incr_read_interrupted()
        with self._read_stats_lock:
            if db_id in self._interrupted_by_db:
                self._interrupted_by_db[db_id] += 1

    def _maybe_explain_scan(
        self,
        conn: sqlite3.Connection,
        db_id: str,
        sql_fp: str,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any],
    ) -> bool | None:
        cooldown = self._telemetry.config.explain_slow_select_cooldown_seconds
        now = time.perf_counter()
        key = (db_id, sql_fp)
        with self._explain_lock:
            last = self._last_explain_mono.get(key)
            if last is not None and (now - last) < cooldown:
                return None
            if len(self._last_explain_mono) >= 512:
                self._last_explain_mono.clear()
            self._last_explain_mono[key] = now
        return detect_full_table_scan(conn, sql, params)

    async def aclose(self) -> None:
        with self._guard:
            if self._closed:
                return
            self._closed = True
            executors = [b.executor for b in self._buckets.values() if b.executor is not None]
            for bucket in self._buckets.values():
                bucket.executor = None

        await self._singleflight.aclose()

        if executors:
            loop = asyncio.get_running_loop()
            for executor in executors:
                await loop.run_in_executor(None, executor.shutdown, True)

        # After all worker threads have finished cleanly, deterministically close
        # every tracked reader connection so Windows releases all DB/WAL/SHM handles.
        with self._holders_lock:
            holders = list(self._all_holders)
            self._all_holders.clear()

        for holder in holders:
            with holder.state_lock:
                holder.closed = True
                try:
                    holder.conn.close()
                except Exception:
                    pass
