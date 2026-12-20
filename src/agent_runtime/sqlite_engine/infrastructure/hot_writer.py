"""Hot database exclusive single-writer engine with Group Commit, SAVEPOINT fault isolation, and backpressure."""
from __future__ import annotations

import asyncio
import atexit
import sqlite3
import sys
import threading
import time
import weakref
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from agent_runtime.sqlite_engine.infrastructure.connection_factory import (
    is_sqlite_busy_or_locked,
    open_writer_connection,
    sanitize_sql_fingerprint,
)
from agent_runtime.sqlite_engine.infrastructure.fair_scheduler import (
    FairScheduler,
    VisibilityBarrier,
)
from agent_runtime.sqlite_engine.infrastructure.telemetry import SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile, WriterConfig
from agent_runtime.sqlite_engine.sqlite_engine_errors import (
    SqliteBackpressureRejectedError,
    SqliteBackpressureTimeoutError,
    SqliteBusyTimeoutError,
    SqliteEngineClosedError,
    SqliteSchemaInitError,
)
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    CallContext,
    DatabaseMetricsSnapshot,
    MaintenanceLeasePort,
    WriteBackpressurePolicy,
    WriteEnqueueAck,
    WriteReceipt,
)

_T = TypeVar("_T")
_IDLE_POLL_SECONDS = 0.2
_COOPERATIVE_YIELD_RECORDS = 4


@dataclass(slots=True)
class _WriteFutureWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[Any]


@dataclass(slots=True)
class _WriteSyncWaiter:
    event: threading.Event
    result: Any = None
    exc: BaseException | None = None


@dataclass(slots=True)
class _WriteItem:
    op_id: str
    epoch: int
    caller_id: str
    operation: str
    sql_fingerprint: str
    enqueued_mono: float
    fair_queue_wait_ms: float
    is_sync: bool = True
    is_barrier: bool = False
    is_init: bool = False
    sql: str | None = None
    params: tuple[Any, ...] | list[Any] | dict[str, Any] = ()
    tx_fn: Callable[[sqlite3.Connection], Any] | None = None
    waiter: _WriteFutureWaiter | _WriteSyncWaiter | None = None
    on_complete: Callable[[bool, BaseException | None], None] | None = None
    trace_id: str | None = None


@dataclass(slots=True)
class _SpaceWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    abandoned: bool = False


def _cleanup_writer_at_exit(ref: weakref.ref[HotDatabaseWriter]) -> None:
    writer = ref()
    if writer is not None:
        try:
            writer.close_sync()
        except Exception:
            pass


def _split_batches_by_barriers(items: list[_WriteItem]) -> list[list[_WriteItem]]:
    """Split drained items along init/barrier boundaries so shutdown respects FIFO visibility."""
    batches: list[list[_WriteItem]] = []
    current: list[_WriteItem] = []
    for item in items:
        if item.is_barrier or item.is_init:
            if current:
                batches.append(current)
                current = []
            batches.append([item])
        else:
            current.append(item)
    if current:
        batches.append(current)
    return batches


class HotDatabaseWriter:
    """Per-HOT-database exclusive writer thread performing MPSC Group Commit."""

    def __init__(
        self,
        *,
        profile: DatabaseProfile,
        config: WriterConfig,
        telemetry: SqliteTelemetryRegistry,
        maintenance_lease: MaintenanceLeasePort,
        fair_max_pending: int = 2048,
        per_caller_inflight_cap: int = 32,
        read_counts_provider: Callable[[str], tuple[int, int]] | None = None,
    ) -> None:
        self._profile = profile
        self._config = config
        self._telemetry = telemetry
        self._maintenance_lease = maintenance_lease
        self._read_counts_provider = read_counts_provider or (lambda _db: (0, 0))
        self._barrier = VisibilityBarrier()
        self._scheduler = FairScheduler(
            pool_name=f"sqlite-hot-write:{profile.db_id}",
            global_cap=max(2, config.max_pending_writes + 1),
            per_caller_soft_cap=max(1, min(per_caller_inflight_cap, config.max_pending_writes + 1)),
            max_pending=max(1, fair_max_pending),
        )

        self._lock = threading.Lock()
        self._wake_event = threading.Event()
        self._is_finalizing = sys.is_finalizing

        self._queue: deque[_WriteItem] = deque()
        self._space_waiters: deque[_SpaceWaiter] = deque()
        self._queued_sync_count = 0
        self._first_sync_mono: float | None = None
        self._first_buffered_mono: float | None = None

        self._assigned_epoch = 0
        self._buffered_seq = 0
        self._closed = False
        self._stop_requested = False

        self._conn: sqlite3.Connection | None = None
        self._schema_initialized = False
        self._init_async_lock: asyncio.Lock | None = None

        # Per-DB metrics (protected by self._lock for O(1) snapshot)
        self._writes_total = 0
        self._commits_total = 0
        self._committed_ops_in_batches = 0
        self._write_dropped_total = 0
        self._busy_error_total = 0
        self._last_write_mono = 0.0
        self._wal_size_bytes = 0
        self._wal_checkpoint_total = 0
        self._wal_checkpoint_blocked_total = 0

        self._writer_thread: threading.Thread | None = None
        self._telemetry.register_db_provider(profile.db_id, self.metrics_snapshot)
        atexit.register(_cleanup_writer_at_exit, weakref.ref(self))

    @property
    def profile(self) -> DatabaseProfile:
        return self._profile

    @property
    def visibility_barrier(self) -> VisibilityBarrier:
        return self._barrier

    @property
    def last_write_mono(self) -> float:
        with self._lock:
            return self._last_write_mono

    @property
    def writer_running(self) -> bool:
        with self._lock:
            return self._writer_thread is not None and self._writer_thread.is_alive()

    def update_wal_metrics(
        self,
        *,
        wal_size_bytes: int,
        checkpoint_increment: int = 0,
        blocked_increment: int = 0,
    ) -> None:
        with self._lock:
            self._wal_size_bytes = wal_size_bytes
            self._wal_checkpoint_total += checkpoint_increment
            self._wal_checkpoint_blocked_total += blocked_increment

    def metrics_snapshot(self) -> DatabaseMetricsSnapshot:
        reads_total, read_interrupted_total = self._read_counts_provider(self._profile.db_id)
        with self._lock:
            q_depth = len(self._queue)
            max_p = self._config.max_pending_writes
            commits = self._commits_total
            avg_batch = round(self._committed_ops_in_batches / commits, 4) if commits > 0 else 0.0
            return DatabaseMetricsSnapshot(
                db_id=self._profile.db_id,
                tier=self._profile.tier.value,
                write_queue_depth=q_depth,
                max_pending_writes=max_p,
                write_queue_ratio=round(q_depth / max_p, 4) if max_p > 0 else 0.0,
                writes_total=self._writes_total,
                commits_total=commits,
                avg_batch_tx_size=avg_batch,
                write_dropped_total=self._write_dropped_total,
                busy_error_total=self._busy_error_total,
                reads_total=reads_total,
                read_interrupted_total=read_interrupted_total,
                wal_size_bytes=self._wal_size_bytes,
                wal_checkpoint_total=self._wal_checkpoint_total,
                wal_checkpoint_blocked_total=self._wal_checkpoint_blocked_total,
                current_write_epoch=self._barrier.current_epoch,
                closed=self._closed,
            )

    def _ensure_writer_locked(self) -> None:
        if self._writer_thread is not None and self._writer_thread.is_alive():
            return
        safe_id = self._profile.db_id[:20]
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name=f"sqlite-writer-{safe_id}",
            daemon=True,
        )
        self._writer_thread.start()

    async def ensure_initialized(self) -> None:
        if self._schema_initialized:
            return
        if self._init_async_lock is None:
            self._init_async_lock = asyncio.Lock()
        async with self._init_async_lock:
            if self._schema_initialized:
                return
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[None] = loop.create_future()
            with self._lock:
                if self._closed:
                    raise SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
                self._ensure_writer_locked()
                self._assigned_epoch += 1
                epoch = self._assigned_epoch
                now = time.perf_counter()
                item = _WriteItem(
                    op_id="init",
                    epoch=epoch,
                    caller_id="system",
                    operation="init_schema",
                    sql_fingerprint="INIT SCHEMA",
                    enqueued_mono=now,
                    fair_queue_wait_ms=0.0,
                    is_sync=True,
                    is_init=True,
                    waiter=_WriteFutureWaiter(loop=loop, future=fut),
                )
                self._append_item_locked(item, now)
            self._wake_event.set()
            await fut
            self._schema_initialized = True

    async def execute_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> WriteReceipt:
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else "execute_write")
        eff_deadline = deadline_ms if deadline_ms is not None else (ctx.deadline_ms if ctx else None)
        sql_fp = sanitize_sql_fingerprint(sql)
        item_trace_id = self._telemetry.resolve_trace_id(ctx.trace_id if ctx is not None else None)
        await self.ensure_initialized()
        return await self._submit_sync_item(
            caller_id=caller_id,
            operation=operation,
            sql_fp=sql_fp,
            deadline_ms=eff_deadline,
            sql=sql,
            params=params,
            tx_fn=None,
            trace_id=item_trace_id,
        )

    async def write_transaction(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else "write_transaction")
        eff_deadline = deadline_ms if deadline_ms is not None else (ctx.deadline_ms if ctx else None)
        item_trace_id = self._telemetry.resolve_trace_id(ctx.trace_id if ctx is not None else None)
        await self.ensure_initialized()
        res, receipt = await self._submit_sync_item(
            caller_id=caller_id,
            operation=operation,
            sql_fp="TX CALLBACK",
            deadline_ms=eff_deadline,
            sql=None,
            params=(),
            tx_fn=fn,
            return_tx_result=True,
            trace_id=item_trace_id,
        )
        return res, receipt

    async def enqueue_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
    ) -> WriteEnqueueAck:
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else "enqueue_write")
        sql_fp = sanitize_sql_fingerprint(sql)
        item_trace_id = self._telemetry.resolve_trace_id(ctx.trace_id if ctx is not None else None)
        await self.ensure_initialized()

        policy = self._config.backpressure
        waited_space = False
        while True:
            space_waiter: _SpaceWaiter | None = None
            with self._lock:
                if self._closed:
                    raise SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
                self._ensure_writer_locked()
                if len(self._queue) < self._config.max_pending_writes:
                    now = time.perf_counter()
                    self._assigned_epoch += 1
                    epoch = self._assigned_epoch
                    self._buffered_seq += 1
                    seq = self._buffered_seq
                    self._writes_total += 1
                    op_id = self._telemetry.inflight.start(
                        db_id=self._profile.db_id,
                        operation=operation,
                        lane="hot_write_async",
                        sql_fingerprint=sql_fp,
                        caller_id=caller_id,
                        phase="queued",
                        is_read_tx=False,
                    )
                    item = _WriteItem(
                        op_id=op_id,
                        epoch=epoch,
                        caller_id=caller_id,
                        operation=operation,
                        sql_fingerprint=sql_fp,
                        enqueued_mono=now,
                        fair_queue_wait_ms=0.0,
                        is_sync=False,
                        sql=sql,
                        params=params,
                        trace_id=item_trace_id,
                    )
                    self._append_item_locked(item, now)
                    self._wake_event.set()
                    break

                if policy == WriteBackpressurePolicy.REJECT_NEWEST:
                    self._write_dropped_total += 1
                    return WriteEnqueueAck(
                        accepted=False,
                        dropped=True,
                        db_id=self._profile.db_id,
                        write_epoch=None,
                        dropped_reason="write_queue_full",
                    )

                loop = asyncio.get_running_loop()
                space_waiter = _SpaceWaiter(loop=loop, future=loop.create_future())
                self._space_waiters.append(space_waiter)
                waited_space = True

            self._wake_event.set()
            try:
                if policy == WriteBackpressurePolicy.WAIT_WITH_TIMEOUT:
                    await asyncio.wait_for(
                        asyncio.shield(space_waiter.future),
                        timeout=self._config.wait_timeout_ms / 1000.0,
                    )
                else:
                    await space_waiter.future
            except asyncio.TimeoutError as exc:
                self._abandon_space_waiter(space_waiter)
                raise SqliteBackpressureTimeoutError(
                    f"hot_write:{self._profile.db_id}",
                    self._config.wait_timeout_ms,
                ) from exc
            except asyncio.CancelledError:
                self._abandon_space_waiter(space_waiter)
                raise

        # Cooperatively yield the event loop on tight buffered-write loops so
        # health/perf monitoring and sibling agent coroutines remain responsive.
        if waited_space or (seq % _COOPERATIVE_YIELD_RECORDS == 0):
            await asyncio.sleep(0)

        return WriteEnqueueAck(
            accepted=True,
            dropped=False,
            db_id=self._profile.db_id,
            write_epoch=epoch,
        )

    def enqueue_write_nowait(
        self,
        sql: str | None = None,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        tx_fn: Callable[[sqlite3.Connection], Any] | None = None,
        ctx: CallContext | None = None,
        on_complete: Callable[[bool, BaseException | None], None] | None = None,
    ) -> WriteEnqueueAck:
        if (sql is None) == (tx_fn is None):
            raise ValueError("Exactly one of sql or tx_fn must be provided.")
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else "enqueue_write_nowait")
        sql_fp = sanitize_sql_fingerprint(sql) if sql is not None else "TX CALLBACK"
        item_trace_id = self._telemetry.resolve_trace_id(ctx.trace_id if ctx is not None else None)
        with self._lock:
            if self._closed:
                raise SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
            if len(self._queue) >= self._config.max_pending_writes:
                self._write_dropped_total += 1
                self._wake_event.set()
                return WriteEnqueueAck(
                    accepted=False,
                    dropped=True,
                    db_id=self._profile.db_id,
                    write_epoch=None,
                    dropped_reason="write_queue_full",
                )
            self._ensure_writer_locked()
            now = time.perf_counter()
            self._assigned_epoch += 1
            epoch = self._assigned_epoch
            self._buffered_seq += 1
            self._writes_total += 1
            op_id = self._telemetry.inflight.start(
                db_id=self._profile.db_id,
                operation=operation,
                lane="hot_write_async",
                sql_fingerprint=sql_fp,
                caller_id=caller_id,
                phase="queued",
                is_read_tx=False,
            )
            item = _WriteItem(
                op_id=op_id,
                epoch=epoch,
                caller_id=caller_id,
                operation=operation,
                sql_fingerprint=sql_fp,
                enqueued_mono=now,
                fair_queue_wait_ms=0.0,
                is_sync=False,
                sql=sql,
                params=params,
                tx_fn=tx_fn,
                on_complete=on_complete,
                trace_id=item_trace_id,
            )
            self._append_item_locked(item, now)
        self._wake_event.set()
        return WriteEnqueueAck(
            accepted=True,
            dropped=False,
            db_id=self._profile.db_id,
            write_epoch=epoch,
        )

    def write_transaction_sync(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        timeout_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]:
        if self._writer_thread is threading.current_thread():
            raise RuntimeError("Cannot call write_transaction_sync from inside HotDatabaseWriter thread.")
        caller_id = ctx.caller_id if ctx is not None else "default"
        operation = (ctx.operation_name if ctx and ctx.operation_name else "write_transaction_sync")
        eff_deadline = timeout_ms if timeout_ms is not None else (ctx.deadline_ms if ctx else None)
        item_trace_id = self._telemetry.resolve_trace_id(ctx.trace_id if ctx is not None else None)
        waiter = _WriteSyncWaiter(event=threading.Event())
        op_id = self._telemetry.inflight.start(
            db_id=self._profile.db_id,
            operation=operation,
            lane="hot_write_sync",
            sql_fingerprint="TX CALLBACK",
            caller_id=caller_id,
            phase="db_queue_wait",
            is_read_tx=False,
        )
        enqueued = False
        try:
            with self._lock:
                if self._closed:
                    raise SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
                if self._writer_thread is threading.current_thread():
                    raise RuntimeError("Cannot call write_transaction_sync from inside HotDatabaseWriter thread.")
                self._ensure_writer_locked()
                now = time.perf_counter()
                self._assigned_epoch += 1
                epoch = self._assigned_epoch
                self._writes_total += 1
                item = _WriteItem(
                    op_id=op_id,
                    epoch=epoch,
                    caller_id=caller_id,
                    operation=operation,
                    sql_fingerprint="TX CALLBACK",
                    enqueued_mono=now,
                    fair_queue_wait_ms=0.0,
                    is_sync=True,
                    tx_fn=fn,
                    waiter=waiter,
                    trace_id=item_trace_id,
                )
                self._append_item_locked(item, now)
                enqueued = True
            self._wake_event.set()
            wait_timeout = (eff_deadline / 1000.0) if eff_deadline is not None else None
            signaled = waiter.event.wait(timeout=wait_timeout)
            if not signaled:
                raise SqliteBackpressureTimeoutError(
                    f"hot_write:{self._profile.db_id}",
                    eff_deadline or 0,
                )
            if waiter.exc is not None:
                raise waiter.exc
            return waiter.result
        except BaseException as exc:
            if not enqueued:
                self._telemetry.record_span(
                    op_id=op_id,
                    db_id=self._profile.db_id,
                    operation=operation,
                    lane="hot_write_sync",
                    sql_fingerprint="TX CALLBACK",
                    caller_id=caller_id,
                    fair_queue_wait_ms=0.0,
                    db_queue_wait_ms=0.0,
                    lease_or_busy_wait_ms=0.0,
                    sqlite_exec_ms=0.0,
                    total_ms=0.0,
                    batch_size=1,
                    status="error",
                    error_code=getattr(exc, "code", type(exc).__name__),
                    trace_id=item_trace_id,
                )
            raise
        finally:
            self._telemetry.inflight.finish(op_id)

    def flush_sync(self, *, timeout_ms: int | None = None) -> int:
        if self._writer_thread is threading.current_thread():
            raise RuntimeError("Cannot call flush_sync from inside HotDatabaseWriter thread.")
        waiter = _WriteSyncWaiter(event=threading.Event())
        with self._lock:
            if self._writer_thread is threading.current_thread():
                raise RuntimeError("Cannot call flush_sync from inside HotDatabaseWriter thread.")
            if self._closed or (self._writer_thread is None and not self._queue):
                return self._barrier.current_epoch
            self._ensure_writer_locked()
            now = time.perf_counter()
            self._assigned_epoch += 1
            epoch = self._assigned_epoch
            item = _WriteItem(
                op_id="barrier",
                epoch=epoch,
                caller_id="system",
                operation="flush_barrier",
                sql_fingerprint="FLUSH BARRIER",
                enqueued_mono=now,
                fair_queue_wait_ms=0.0,
                is_sync=True,
                is_barrier=True,
                waiter=waiter,
            )
            self._append_item_locked(item, now)
        self._wake_event.set()
        wait_timeout = (timeout_ms / 1000.0) if timeout_ms is not None else None
        signaled = waiter.event.wait(timeout=wait_timeout)
        if not signaled:
            raise SqliteBackpressureTimeoutError(f"flush:{self._profile.db_id}", timeout_ms or 0)
        if waiter.exc is not None:
            raise waiter.exc
        return int(waiter.result)

    async def flush(self, *, timeout_ms: int | None = None) -> int:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[int] = loop.create_future()
        with self._lock:
            if self._closed or (self._writer_thread is None and not self._queue):
                return self._barrier.current_epoch
            self._ensure_writer_locked()
            now = time.perf_counter()
            self._assigned_epoch += 1
            epoch = self._assigned_epoch
            item = _WriteItem(
                op_id="barrier",
                epoch=epoch,
                caller_id="system",
                operation="flush_barrier",
                sql_fingerprint="FLUSH BARRIER",
                enqueued_mono=now,
                fair_queue_wait_ms=0.0,
                is_sync=True,
                is_barrier=True,
                waiter=_WriteFutureWaiter(loop=loop, future=fut),
            )
            self._append_item_locked(item, now)
        self._wake_event.set()
        if timeout_ms is not None:
            try:
                return await asyncio.wait_for(fut, timeout=timeout_ms / 1000.0)
            except asyncio.TimeoutError as exc:
                raise SqliteBackpressureTimeoutError(f"flush:{self._profile.db_id}", timeout_ms) from exc
        return await fut

    async def wait_visible(self, target_epoch: int, *, timeout_ms: int | None = None) -> None:
        await self._barrier.wait_visible(target_epoch, timeout_ms=timeout_ms)

    async def aclose(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_requested = True
            thread = self._writer_thread
            space_waiters = list(self._space_waiters)
            self._space_waiters.clear()
        self._wake_event.set()
        for sw in space_waiters:
            self._fail_space_waiter(sw, SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed."))
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, thread.join, 5.0)

    def close_sync(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_requested = True
            thread = self._writer_thread
        if self._is_finalizing():
            return
        self._wake_event.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    async def _submit_sync_item(
        self,
        *,
        caller_id: str,
        operation: str,
        sql_fp: str,
        deadline_ms: int | None,
        sql: str | None,
        params: tuple[Any, ...] | list[Any] | dict[str, Any],
        tx_fn: Callable[[sqlite3.Connection], Any] | None,
        return_tx_result: bool = False,
        trace_id: str | None = None,
    ) -> Any:
        op_id = self._telemetry.inflight.start(
            db_id=self._profile.db_id,
            operation=operation,
            lane="hot_write_sync",
            sql_fingerprint=sql_fp,
            caller_id=caller_id,
            phase="fair_wait",
            is_read_tx=False,
        )
        enqueued = False
        policy = self._config.backpressure
        fair_deadline_ms = (
            deadline_ms
            if deadline_ms is not None
            else (self._config.wait_timeout_ms if policy == WriteBackpressurePolicy.WAIT_WITH_TIMEOUT else None)
        )
        try:
            async with self._scheduler.acquire(caller_id, deadline_ms=fair_deadline_ms) as fair_wait_ms:
                loop = asyncio.get_running_loop()
                while True:
                    space_waiter: _SpaceWaiter | None = None
                    with self._lock:
                        if self._closed:
                            raise SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
                        self._ensure_writer_locked()
                        if len(self._queue) < self._config.max_pending_writes:
                            now = time.perf_counter()
                            self._assigned_epoch += 1
                            epoch = self._assigned_epoch
                            self._writes_total += 1
                            fut: asyncio.Future[Any] = loop.create_future()
                            item = _WriteItem(
                                op_id=op_id,
                                epoch=epoch,
                                caller_id=caller_id,
                                operation=operation,
                                sql_fingerprint=sql_fp,
                                enqueued_mono=now,
                                fair_queue_wait_ms=fair_wait_ms,
                                is_sync=True,
                                sql=sql,
                                params=params,
                                tx_fn=tx_fn,
                                waiter=_WriteFutureWaiter(loop=loop, future=fut),
                                trace_id=trace_id,
                            )
                            self._telemetry.inflight.update_phase(op_id, phase="db_queue_wait")
                            self._append_item_locked(item, now)
                            enqueued = True
                            self._wake_event.set()
                            break

                        if policy == WriteBackpressurePolicy.REJECT_NEWEST:
                            self._write_dropped_total += 1
                            raise SqliteBackpressureRejectedError(
                                f"hot_write:{self._profile.db_id}",
                                policy=policy.value,
                                pending=len(self._queue),
                                max_pending=self._config.max_pending_writes,
                            )

                        space_waiter = _SpaceWaiter(loop=loop, future=loop.create_future())
                        self._space_waiters.append(space_waiter)

                    self._wake_event.set()
                    try:
                        timeout_s = (
                            (deadline_ms if deadline_ms is not None else self._config.wait_timeout_ms) / 1000.0
                            if policy == WriteBackpressurePolicy.WAIT_WITH_TIMEOUT or deadline_ms is not None
                            else None
                        )
                        if timeout_s is not None:
                            await asyncio.wait_for(asyncio.shield(space_waiter.future), timeout=timeout_s)
                        else:
                            await space_waiter.future
                    except asyncio.TimeoutError as exc:
                        self._abandon_space_waiter(space_waiter)
                        raise SqliteBackpressureTimeoutError(
                            f"hot_write:{self._profile.db_id}",
                            deadline_ms or self._config.wait_timeout_ms,
                        ) from exc
                    except asyncio.CancelledError:
                        self._abandon_space_waiter(space_waiter)
                        raise

                if deadline_ms is not None:
                    try:
                        outcome = await asyncio.wait_for(asyncio.shield(fut), timeout=deadline_ms / 1000.0)
                    except asyncio.TimeoutError as exc:
                        raise SqliteBackpressureTimeoutError(f"hot_write:{self._profile.db_id}", deadline_ms) from exc
                else:
                    outcome = await fut

                if return_tx_result:
                    return outcome
                return outcome[1]
        except BaseException as exc:
            if not enqueued:
                self._telemetry.record_span(
                    op_id=op_id,
                    db_id=self._profile.db_id,
                    operation=operation,
                    lane="hot_write_sync",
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

    def _append_item_locked(self, item: _WriteItem, now: float) -> None:
        self._queue.append(item)
        if self._first_buffered_mono is None:
            self._first_buffered_mono = now
        if item.is_sync:
            self._queued_sync_count += 1
            if self._first_sync_mono is None:
                self._first_sync_mono = now

    def _abandon_space_waiter(self, waiter: _SpaceWaiter) -> None:
        waiter.abandoned = True
        with self._lock:
            try:
                self._space_waiters.remove(waiter)
            except ValueError:
                pass

    def _fail_space_waiter(self, waiter: _SpaceWaiter, exc: BaseException) -> None:
        waiter.abandoned = True
        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(
                    lambda fut=waiter.future, e=exc: fut.set_exception(e) if not fut.done() else None
                )
        except RuntimeError:
            pass

    def _wake_space_waiter(self, waiter: _SpaceWaiter) -> None:
        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(
                    lambda fut=waiter.future: fut.set_result(None) if not fut.done() else None
                )
        except RuntimeError:
            pass

    def _writer_loop(self) -> None:
        try:
            while not self._is_finalizing():
                batch, wait_timeout = self._pop_batch_or_timeout()
                if not batch:
                    if self._should_exit():
                        break
                    self._wake_event.wait(timeout=wait_timeout)
                    self._wake_event.clear()
                    continue
                self._execute_batch(batch)
                if self._should_exit():
                    break
        finally:
            remaining = self._drain_all_remaining()
            if remaining:
                if not self._is_finalizing():
                    for sub_batch in _split_batches_by_barriers(remaining):
                        self._execute_batch(sub_batch)
                else:
                    closed_exc = SqliteEngineClosedError(f"HotDatabaseWriter '{self._profile.db_id}' is closed.")
                    for item in remaining:
                        if item.waiter is not None:
                            self._resolve_err(item.waiter, closed_exc)
                        if item.on_complete is not None:
                            try:
                                item.on_complete(False, closed_exc)
                            except Exception:
                                pass
            self._close_connection()

    def _should_exit(self) -> bool:
        with self._lock:
            return self._stop_requested and not self._queue

    def _drain_all_remaining(self) -> list[_WriteItem]:
        with self._lock:
            items = list(self._queue)
            self._queue.clear()
            self._queued_sync_count = 0
            self._first_sync_mono = None
            self._first_buffered_mono = None
            return items

    def _pop_batch_or_timeout(self) -> tuple[list[_WriteItem], float]:
        space_to_wake: list[_SpaceWaiter] = []
        with self._lock:
            if not self._queue:
                if self._stop_requested:
                    return [], 0.0
                return [], _IDLE_POLL_SECONDS

            now = time.perf_counter()
            should_flush = False
            timeout = _IDLE_POLL_SECONDS

            has_barrier_or_init = any(item.is_barrier or item.is_init for item in self._queue)
            batch_trigger = min(self._config.max_batch_ops, self._config.max_pending_writes)
            if (
                self._stop_requested
                or has_barrier_or_init
                or bool(self._space_waiters)
                or len(self._queue) >= batch_trigger
            ):
                should_flush = True
            elif self._queued_sync_count > 0:
                window_s = self._config.group_commit_window_ms / 1000.0
                first_sync = self._first_sync_mono if self._first_sync_mono is not None else now
                elapsed = now - first_sync
                if elapsed >= window_s or window_s <= 0.0:
                    should_flush = True
                else:
                    timeout = max(0.0002, window_s - elapsed)
            else:
                interval_s = self._config.buffered_flush_interval_ms / 1000.0
                first_buf = self._first_buffered_mono if self._first_buffered_mono is not None else now
                elapsed = now - first_buf
                if elapsed >= interval_s:
                    should_flush = True
                else:
                    timeout = max(0.001, interval_s - elapsed)

            if not should_flush:
                return [], timeout

            batch: list[_WriteItem] = []
            max_ops = self._config.max_batch_ops if self._queued_sync_count > 0 else max(self._config.max_batch_ops, 256)
            while self._queue and len(batch) < max_ops:
                head = self._queue[0]
                if batch and (head.is_barrier or head.is_init):
                    break
                item = self._queue.popleft()
                batch.append(item)
                if item.is_barrier or item.is_init:
                    break

            self._recompute_queue_head_state_locked()
            while self._space_waiters and len(self._queue) < self._config.max_pending_writes:
                sw = self._space_waiters.popleft()
                if not sw.abandoned:
                    space_to_wake.append(sw)

        for sw in space_to_wake:
            self._wake_space_waiter(sw)
        return batch, 0.0

    def _recompute_queue_head_state_locked(self) -> None:
        if not self._queue:
            self._queued_sync_count = 0
            self._first_sync_mono = None
            self._first_buffered_mono = None
            return
        self._first_buffered_mono = self._queue[0].enqueued_mono
        sync_count = 0
        first_sync: float | None = None
        for item in self._queue:
            if item.is_sync:
                sync_count += 1
                if first_sync is None:
                    first_sync = item.enqueued_mono
        self._queued_sync_count = sync_count
        self._first_sync_mono = first_sync

    def _ensure_conn_open(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = open_writer_connection(self._profile, check_same_thread=True)
            if self._profile.schema_initializer is not None:
                try:
                    self._conn.execute("BEGIN IMMEDIATE")
                    self._profile.schema_initializer(self._conn)
                    if self._conn.in_transaction:
                        self._conn.execute("COMMIT")
                except BaseException as exc:
                    if self._conn.in_transaction:
                        try:
                            self._conn.execute("ROLLBACK")
                        except Exception:
                            pass
                    raise SqliteSchemaInitError(self._profile.db_id, exc) from exc
            self._schema_initialized = True
        return self._conn

    def _close_connection(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _execute_batch(self, batch: list[_WriteItem]) -> None:
        thread_name = threading.current_thread().name
        for item in batch:
            if item.is_init or item.is_barrier:
                if item.is_init:
                    try:
                        self._ensure_conn_open()
                        self._barrier.advance(item.epoch)
                        if item.waiter is not None:
                            self._resolve_ok(item.waiter, None)
                    except BaseException as exc:
                        self._barrier.advance(item.epoch)
                        if item.waiter is not None:
                            self._resolve_err(item.waiter, exc)
                elif item.is_barrier:
                    self._barrier.advance(item.epoch)
                    if item.waiter is not None:
                        self._resolve_ok(item.waiter, self._barrier.current_epoch)
                # Remove processed barrier/init and continue with any remaining SQL items in batch
                batch = [x for x in batch if not (x.is_init or x.is_barrier)]
                if not batch:
                    return
                break

        lease_start = time.perf_counter()
        exec_start: float | None = None
        try:
            with self._maintenance_lease.operation_lease(self._profile.resolved_path):
                exec_start = time.perf_counter()
                conn = self._ensure_conn_open()
                self._run_tx_batch(conn, batch, thread_name, lease_start, exec_start)
        except BaseException as exc:
            mapped: BaseException = exc
            if is_sqlite_busy_or_locked(exc):
                with self._lock:
                    self._busy_error_total += 1
                mapped = SqliteBusyTimeoutError(self._profile.db_id, str(exc))
            max_epoch = max(item.epoch for item in batch)
            self._barrier.advance(max_epoch)
            now = time.perf_counter()
            for item in batch:
                if not item.is_sync:
                    self._telemetry.inflight.finish(item.op_id)
                q_wait = max(0.0, (lease_start - item.enqueued_mono) * 1000.0)
                acquired = now if exec_start is None else exec_start
                lease_ms = max(0.0, (acquired - lease_start) * 1000.0)
                exec_ms = max(0.0, (now - acquired) * 1000.0)
                total_ms = item.fair_queue_wait_ms + q_wait + lease_ms + exec_ms
                self._telemetry.record_span(
                    op_id=item.op_id,
                    db_id=self._profile.db_id,
                    operation=item.operation,
                    lane="hot_write_sync" if item.is_sync else "hot_write_async",
                    sql_fingerprint=item.sql_fingerprint,
                    caller_id=item.caller_id,
                    fair_queue_wait_ms=item.fair_queue_wait_ms,
                    db_queue_wait_ms=q_wait,
                    lease_or_busy_wait_ms=lease_ms,
                    sqlite_exec_ms=exec_ms,
                    total_ms=total_ms,
                    batch_size=len(batch),
                    status="error",
                    error_code=getattr(mapped, "code", type(mapped).__name__),
                    trace_id=item.trace_id,
                )
                if item.waiter is not None:
                    self._resolve_err(item.waiter, mapped)
                if item.on_complete is not None:
                    try:
                        item.on_complete(False, mapped)
                    except Exception:
                        pass

    def _run_tx_batch(
        self,
        conn: sqlite3.Connection,
        batch: list[_WriteItem],
        thread_name: str,
        lease_start: float,
        start_exec_mono: float,
    ) -> None:
        lease_wait_ms = max(0.0, (start_exec_mono - lease_start) * 1000.0)
        batch_size = len(batch)
        outcomes: list[tuple[_WriteItem, bool, Any, BaseException | None, int, int | None, float]] = []

        for item in batch:
            self._telemetry.inflight.update_phase(item.op_id, phase="executing", worker_thread=thread_name)

        try:
            if batch_size == 1:
                conn.execute("BEGIN IMMEDIATE")
                item = batch[0]
                t0 = time.perf_counter()
                try:
                    val, rc, lid = self._exec_single_item(conn, item)
                    conn.execute("COMMIT")
                    item_exec_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                    outcomes.append((item, True, val, None, rc, lid, item_exec_ms))
                except BaseException as exc:
                    if conn.in_transaction:
                        try:
                            conn.execute("ROLLBACK")
                        except Exception:
                            pass
                    if is_sqlite_busy_or_locked(exc):
                        with self._lock:
                            self._busy_error_total += 1
                        exc = SqliteBusyTimeoutError(self._profile.db_id, str(exc))
                    item_exec_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                    outcomes.append((item, False, None, exc, 0, None, item_exec_ms))
            elif all(it.tx_fn is None for it in batch):
                # Optimistic pure-SQL Group Commit: run directly in one BEGIN IMMEDIATE...COMMIT
                # without per-item SAVEPOINT overhead; roll back and replay with SAVEPOINTs on any SQL error.
                conn.execute("BEGIN IMMEDIATE")
                optimistic_ok = True
                temp_outcomes: list[tuple[_WriteItem, bool, Any, BaseException | None, int, int | None, float]] = []
                for item in batch:
                    t0 = time.perf_counter()
                    try:
                        val, rc, lid = self._exec_single_item(conn, item)
                        item_exec_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                        temp_outcomes.append((item, True, val, None, rc, lid, item_exec_ms))
                    except BaseException:
                        optimistic_ok = False
                        if conn.in_transaction:
                            try:
                                conn.execute("ROLLBACK")
                            except Exception:
                                pass
                        break
                if optimistic_ok:
                    if conn.in_transaction:
                        conn.execute("COMMIT")
                    outcomes.extend(temp_outcomes)
                else:
                    self._run_savepoint_batch(conn, batch, outcomes)
            else:
                self._run_savepoint_batch(conn, batch, outcomes)
        except BaseException as commit_exc:
            if conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
            if is_sqlite_busy_or_locked(commit_exc):
                with self._lock:
                    self._busy_error_total += 1
                commit_exc = SqliteBusyTimeoutError(self._profile.db_id, str(commit_exc))
            outcomes = [
                (it, False, None, err or commit_exc, 0, None, it_ms)
                for (it, _ok, _val, err, _rc, _lid, it_ms) in outcomes
            ]

        commit_done_mono = time.perf_counter()
        total_batch_exec_ms = max(0.0, (commit_done_mono - start_exec_mono) * 1000.0)
        max_epoch = max(item.epoch for item in batch)
        succeeded_count = sum(1 for entry in outcomes if entry[1])
        with self._lock:
            if succeeded_count > 0:
                self._commits_total += 1
                self._committed_ops_in_batches += batch_size
                self._last_write_mono = commit_done_mono

        self._barrier.advance(max_epoch)

        for item, ok, val, exc, rc, lid, item_exec_ms in outcomes:
            if not item.is_sync:
                self._telemetry.inflight.finish(item.op_id)
            q_wait_ms = max(0.0, (lease_start - item.enqueued_mono) * 1000.0)
            eff_exec_ms = max(item_exec_ms, total_batch_exec_ms) if batch_size == 1 else total_batch_exec_ms
            total_ms = item.fair_queue_wait_ms + q_wait_ms + lease_wait_ms + eff_exec_ms
            self._telemetry.record_span(
                op_id=item.op_id,
                db_id=self._profile.db_id,
                operation=item.operation,
                lane="hot_write_sync" if item.is_sync else "hot_write_async",
                sql_fingerprint=item.sql_fingerprint,
                caller_id=item.caller_id,
                fair_queue_wait_ms=item.fair_queue_wait_ms,
                db_queue_wait_ms=q_wait_ms,
                lease_or_busy_wait_ms=lease_wait_ms,
                sqlite_exec_ms=eff_exec_ms,
                total_ms=total_ms,
                batch_size=batch_size,
                status="ok" if ok else "error",
                error_code=None if ok else getattr(exc, "code", type(exc).__name__),
                trace_id=item.trace_id,
            )
            if item.waiter is not None:
                if ok:
                    receipt = WriteReceipt(
                        db_id=self._profile.db_id,
                        write_epoch=item.epoch,
                        rowcount=rc,
                        lastrowid=lid,
                        batch_size=batch_size,
                        total_ms=round(total_ms, 3),
                        fair_queue_wait_ms=round(item.fair_queue_wait_ms, 3),
                        db_queue_wait_ms=round(q_wait_ms, 3),
                        lease_or_busy_wait_ms=round(lease_wait_ms, 3),
                        sqlite_exec_ms=round(eff_exec_ms, 3),
                    )
                    self._resolve_ok(item.waiter, (val, receipt))
                else:
                    assert exc is not None
                    self._resolve_err(item.waiter, exc)
            if item.on_complete is not None:
                try:
                    item.on_complete(ok, exc)
                except Exception:
                    pass

    def _run_savepoint_batch(
        self,
        conn: sqlite3.Connection,
        batch: list[_WriteItem],
        outcomes: list[tuple[_WriteItem, bool, Any, BaseException | None, int, int | None, float]],
    ) -> None:
        conn.execute("BEGIN IMMEDIATE")
        for idx, item in enumerate(batch):
            sp = f"_sqe_sp_{idx}"
            t0 = time.perf_counter()
            conn.execute(f"SAVEPOINT {sp}")
            try:
                val, rc, lid = self._exec_single_item(conn, item)
                conn.execute(f"RELEASE SAVEPOINT {sp}")
                item_exec_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                outcomes.append((item, True, val, None, rc, lid, item_exec_ms))
            except BaseException as exc:
                try:
                    conn.execute(f"ROLLBACK TO SAVEPOINT {sp}")
                    conn.execute(f"RELEASE SAVEPOINT {sp}")
                except Exception:
                    pass
                if is_sqlite_busy_or_locked(exc):
                    with self._lock:
                        self._busy_error_total += 1
                    exc = SqliteBusyTimeoutError(self._profile.db_id, str(exc))
                item_exec_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                outcomes.append((item, False, None, exc, 0, None, item_exec_ms))
        if conn.in_transaction:
            conn.execute("COMMIT")

    @staticmethod
    def _exec_single_item(conn: sqlite3.Connection, item: _WriteItem) -> tuple[Any, int, int | None]:
        if item.tx_fn is not None:
            result = item.tx_fn(conn)
            return result, 0, None
        assert item.sql is not None
        cur = conn.execute(item.sql, item.params)
        try:
            return None, int(cur.rowcount), cur.lastrowid
        finally:
            cur.close()

    @staticmethod
    def _resolve_ok(waiter: _WriteFutureWaiter | _WriteSyncWaiter, value: Any) -> None:
        if isinstance(waiter, _WriteSyncWaiter):
            waiter.result = value
            waiter.event.set()
            return
        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(
                    lambda fut=waiter.future, v=value: fut.set_result(v) if not fut.done() else None
                )
        except RuntimeError:
            pass

    @staticmethod
    def _resolve_err(waiter: _WriteFutureWaiter | _WriteSyncWaiter, exc: BaseException) -> None:
        if isinstance(waiter, _WriteSyncWaiter):
            waiter.exc = exc
            waiter.event.set()
            return
        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(
                    lambda fut=waiter.future, e=exc: fut.set_exception(e) if not fut.done() else None
                )
        except RuntimeError:
            pass
