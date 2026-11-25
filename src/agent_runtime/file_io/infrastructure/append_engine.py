"""Track A: High-throughput sequential append engine with double buffering, writev, group commit, and zero-stall rotation."""
from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
import weakref
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from agent_runtime.file_io.file_io_config import AppendChannelConfig
from agent_runtime.file_io.file_io_errors import (
    BackpressureRejectedError,
    BackpressureTimeoutError,
    FileIoClosedError,
)
from agent_runtime.file_io.file_io_models import (
    AppendAck,
    AppendChannelMetricsSnapshot,
    AppendReceipt,
    BackpressurePolicy,
    CallContext,
    Durability,
)
from agent_runtime.file_io.infrastructure.telemetry import TelemetryRegistry

_OPEN_FLAGS = os.O_CREAT | os.O_WRONLY | os.O_APPEND | getattr(os, "O_BINARY", 0)
_LAZY_PAYLOAD_ESTIMATE_BYTES = 256
_IDLE_POLL_SECONDS = 0.2
_COOPERATIVE_YIELD_RECORDS = 8


def _sync_fd(fd: int) -> None:
    if hasattr(os, "fdatasync"):
        os.fdatasync(fd)
    else:
        os.fsync(fd)


def _write_chunks_all(fd: int, chunks: list[bytes]) -> int:
    non_empty = [chunk for chunk in chunks if chunk]
    if not non_empty:
        return 0
    total = sum(len(c) for c in non_empty)
    if hasattr(os, "writev"):
        views = [memoryview(c) for c in non_empty]
        idx = 0
        offset = 0
        while idx < len(views):
            iov = [views[idx][offset:]] + views[idx + 1 :]
            written = os.writev(fd, iov)
            if written <= 0:
                raise OSError("os.writev wrote 0 bytes")
            rem = written
            while rem > 0 and idx < len(views):
                avail = len(views[idx]) - offset
                if rem < avail:
                    offset += rem
                    rem = 0
                else:
                    rem -= avail
                    idx += 1
                    offset = 0
        return total

    buf = non_empty[0] if len(non_empty) == 1 else b"".join(non_empty)
    view = memoryview(buf)
    pos = 0
    while pos < len(view):
        written = os.write(fd, view[pos:])
        if written <= 0:
            raise OSError("os.write wrote 0 bytes")
        pos += written
    return total


@dataclass(slots=True)
class _SyncWaiter:
    sequence: int
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[AppendReceipt]
    size_bytes: int = 0


@dataclass(slots=True)
class _AppendItem:
    sequence: int
    payload: bytes | Callable[[], bytes]
    durability: Durability
    estimated_bytes: int
    waiter: _SyncWaiter | None = None


@dataclass(slots=True)
class _PendingBatch:
    items: list[_AppendItem]
    estimated_bytes: int
    requires_sync: bool
    is_barrier: bool = False
    barrier_future: tuple[asyncio.AbstractEventLoop, asyncio.Future[None]] | None = None
    barrier_event: threading.Event | None = None


@dataclass(slots=True)
class _SpaceWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    abandoned: bool = False


def _cleanup_channel_at_exit(ref: weakref.ref[AsyncAppendChannel]) -> None:
    ch = ref()
    if ch is not None:
        try:
            ch.close_sync()
        except Exception:
            pass


class AsyncAppendChannel:
    """Thread-safe sequential append channel with double buffering and group commit."""

    def __init__(
        self,
        *,
        resolved_path: Path,
        config: AppendChannelConfig,
        telemetry: TelemetryRegistry,
    ) -> None:
        self._path = resolved_path
        self._config = config
        self._channel_id = config.channel_id or f"append-{uuid4().hex[:8]}"
        self._telemetry = telemetry

        self._lock = threading.Lock()
        self._wake_event = threading.Event()
        self._is_finalizing = sys.is_finalizing

        self._sequence = 0
        self._active_items: list[_AppendItem] = []
        self._active_bytes = 0
        self._active_requires_sync = False
        self._active_first_item_mono: float | None = None
        self._active_first_sync_mono: float | None = None

        self._ready_queue: deque[_PendingBatch] = deque()
        self._space_waiters: deque[_SpaceWaiter] = deque()

        self._closed = False
        self._stop_requested = False
        self._fd: int | None = None
        self._current_file_bytes = 0
        self._opened_at_mono = 0.0

        # Channel-local stats (protected by self._lock for O(1) snapshot)
        self._records_written_total = 0
        self._bytes_written_total = 0
        self._batches_written_total = 0
        self._fsync_count_total = 0
        self._group_commit_waiters_total = 0
        self._dropped_total = 0
        self._rotation_count_total = 0

        self._writer_thread: threading.Thread | None = None
        self._telemetry.register_append_channel_provider(self._channel_id, self.metrics_snapshot)
        self._exit_cleanup = weakref.finalize(self, _cleanup_channel_at_exit, weakref.ref(self))

    @property
    def channel_id(self) -> str:
        return self._channel_id

    @property
    def path(self) -> Path:
        return self._path

    @property
    def config(self) -> AppendChannelConfig:
        return self._config

    def _ensure_writer_locked(self) -> None:
        if self._writer_thread is not None and self._writer_thread.is_alive():
            return
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name=f"fio-append-{self._channel_id[:24]}",
            daemon=True,
        )
        self._writer_thread.start()

    def metrics_snapshot(self) -> AppendChannelMetricsSnapshot:
        with self._lock:
            ready_depth = len(self._ready_queue)
            max_pending = self._config.max_pending_buffers
            batches = self._batches_written_total
            fsyncs = self._fsync_count_total
            return AppendChannelMetricsSnapshot(
                channel_id=self._channel_id,
                durability=self._config.durability.value,
                backpressure=self._config.backpressure.value,
                ready_queue_depth=ready_depth,
                max_pending_buffers=max_pending,
                ready_queue_ratio=round(ready_depth / max_pending, 4) if max_pending > 0 else 0.0,
                active_buffer_bytes=self._active_bytes,
                buffer_size_bytes=self._config.buffer_size_bytes,
                records_written_total=self._records_written_total,
                bytes_written_total=self._bytes_written_total,
                batches_written_total=batches,
                avg_batch_records=round(self._records_written_total / batches, 4) if batches > 0 else 0.0,
                avg_batch_bytes=round(self._bytes_written_total / batches, 2) if batches > 0 else 0.0,
                fsync_count_total=fsyncs,
                group_commit_waiters_total=self._group_commit_waiters_total,
                group_commit_ratio=round(self._group_commit_waiters_total / fsyncs, 4) if fsyncs > 0 else 0.0,
                dropped_total=self._dropped_total,
                rotation_count_total=self._rotation_count_total,
                closed=self._closed,
            )

    def try_append(
        self,
        payload: bytes | Callable[[], bytes],
        *,
        ctx: CallContext | None = None,
    ) -> AppendAck:
        del ctx
        start_mono = time.perf_counter()
        est_size = _estimate_payload_size(payload)
        policy = self._config.backpressure

        dropped_items: list[_AppendItem] = []
        with self._lock:
            if self._closed:
                raise FileIoClosedError(f"AppendChannel '{self._channel_id}' is closed.")
            self._ensure_writer_locked()

            if self._would_overflow_on_spill_locked(est_size):
                if policy == BackpressurePolicy.DROP_OLDEST and self._evict_oldest_locked(dropped_items):
                    pass
                else:
                    self._dropped_total += 1
                    self._telemetry.record_append_drop(self._channel_id, policy.value)
                    self._telemetry.record_append_enqueue((time.perf_counter() - start_mono) * 1_000_000.0)
                    return AppendAck(
                        accepted=False,
                        dropped=True,
                        channel_id=self._channel_id,
                        sequence=None,
                        dropped_reason="ready_queue_full",
                    )

            self._sequence += 1
            seq = self._sequence
            item = _AppendItem(
                sequence=seq,
                payload=payload,
                durability=Durability.BUFFERED,
                estimated_bytes=est_size,
                waiter=None,
            )
            spilled = self._enqueue_item_locked(item)

        if dropped_items:
            self._fail_dropped_waiters(dropped_items, policy)
        if spilled:
            self._wake_event.set()
        self._telemetry.record_append_enqueue((time.perf_counter() - start_mono) * 1_000_000.0)
        return AppendAck(
            accepted=True,
            dropped=False,
            channel_id=self._channel_id,
            sequence=seq,
        )

    async def append(
        self,
        payload: bytes | Callable[[], bytes],
        *,
        durability_override: Durability | None = None,
        ctx: CallContext | None = None,
    ) -> AppendReceipt:
        start_mono = time.perf_counter()
        loop = asyncio.get_running_loop()
        eff_durability = durability_override or self._config.durability
        est_size = _estimate_payload_size(payload)
        policy = self._config.backpressure
        timeout_ms = (
            ctx.deadline_ms
            if ctx is not None and ctx.deadline_ms is not None
            else self._config.wait_timeout_ms
        )
        deadline_mono = (
            time.perf_counter() + timeout_ms / 1000.0
            if policy == BackpressurePolicy.WAIT_WITH_TIMEOUT
            else None
        )

        wait_future: asyncio.Future[AppendReceipt] | None = None
        seq = 0
        spilled_any = False
        while True:
            dropped_items: list[_AppendItem] = []
            space_waiter: _SpaceWaiter | None = None
            with self._lock:
                if self._closed:
                    raise FileIoClosedError(f"AppendChannel '{self._channel_id}' is closed.")
                self._ensure_writer_locked()

                if self._would_overflow_on_spill_locked(est_size):
                    if policy == BackpressurePolicy.DROP_NEWEST:
                        self._dropped_total += 1
                        self._telemetry.record_append_drop(self._channel_id, policy.value)
                        raise BackpressureRejectedError(
                            self._channel_id,
                            policy=policy.value,
                            pending_buffers=len(self._ready_queue),
                            max_pending_buffers=self._config.max_pending_buffers,
                        )
                    if policy == BackpressurePolicy.DROP_OLDEST:
                        if not self._evict_oldest_locked(dropped_items):
                            self._dropped_total += 1
                            self._telemetry.record_append_drop(self._channel_id, policy.value)
                            raise BackpressureRejectedError(
                                self._channel_id,
                                policy=policy.value,
                                pending_buffers=len(self._ready_queue),
                                max_pending_buffers=self._config.max_pending_buffers,
                            )
                    else:
                        # WAIT_WITH_TIMEOUT or BLOCK_ASYNC: suspend until ready_queue drains.
                        sfut: asyncio.Future[None] = loop.create_future()
                        space_waiter = _SpaceWaiter(loop=loop, future=sfut)
                        self._space_waiters.append(space_waiter)

                if space_waiter is None:
                    self._sequence += 1
                    seq = self._sequence
                    if eff_durability in (Durability.GROUP_SYNC, Durability.STRICT_ATOMIC):
                        wait_future = loop.create_future()
                        waiter = _SyncWaiter(sequence=seq, loop=loop, future=wait_future)
                    else:
                        waiter = None
                    item = _AppendItem(
                        sequence=seq,
                        payload=payload,
                        durability=eff_durability,
                        estimated_bytes=est_size,
                        waiter=waiter,
                    )
                    spilled = self._enqueue_item_locked(item)
                    spilled_any = spilled
                    should_wake = spilled or eff_durability in (Durability.GROUP_SYNC, Durability.STRICT_ATOMIC)
                    if dropped_items:
                        self._fail_dropped_waiters(dropped_items, policy)
                    if should_wake:
                        self._wake_event.set()
                    break

            if dropped_items:
                self._fail_dropped_waiters(dropped_items, policy)
            self._wake_event.set()
            assert space_waiter is not None
            try:
                if deadline_mono is not None:
                    remaining = deadline_mono - time.perf_counter()
                    if remaining <= 0:
                        self._dropped_total += 1
                        self._telemetry.record_append_drop(self._channel_id, policy.value)
                        raise BackpressureTimeoutError(self._channel_id, timeout_ms)
                    try:
                        await asyncio.wait_for(asyncio.shield(space_waiter.future), timeout=remaining)
                    except asyncio.TimeoutError as exc:
                        self._dropped_total += 1
                        self._telemetry.record_append_drop(self._channel_id, policy.value)
                        raise BackpressureTimeoutError(self._channel_id, timeout_ms) from exc
                else:
                    await asyncio.shield(space_waiter.future)
            finally:
                space_waiter.abandoned = True
                with self._lock:
                    try:
                        self._space_waiters.remove(space_waiter)
                    except ValueError:
                        pass

        self._telemetry.record_append_enqueue((time.perf_counter() - start_mono) * 1_000_000.0)
        if wait_future is None:
            if spilled_any or (seq % _COOPERATIVE_YIELD_RECORDS == 0):
                await asyncio.sleep(0)
            return AppendReceipt(
                channel_id=self._channel_id,
                sequence=seq,
                bytes_written=est_size,
                synced=False,
                group_commit_batch_size=1,
            )
        return await wait_future

    def _enqueue_barrier_locked(
        self,
        *,
        sync: bool,
        barrier_future: tuple[asyncio.AbstractEventLoop, asyncio.Future[None]] | None = None,
        barrier_event: threading.Event | None = None,
    ) -> None:
        self._ensure_writer_locked()
        self._seal_active_locked()
        self._ready_queue.append(
            _PendingBatch(
                items=[],
                estimated_bytes=0,
                requires_sync=sync,
                is_barrier=True,
                barrier_future=barrier_future,
                barrier_event=barrier_event,
            )
        )

    async def flush(self) -> None:
        loop = asyncio.get_running_loop()
        barrier_future: asyncio.Future[None] = loop.create_future()
        with self._lock:
            if self._closed:
                return
            self._enqueue_barrier_locked(sync=True, barrier_future=(loop, barrier_future))
        self._wake_event.set()
        await barrier_future

    def flush_sync(self, *, sync: bool = True, timeout_seconds: float = 5.0) -> bool:
        """Synchronous barrier flush for non-async callers (e.g. logging handlers or atexit)."""
        if self._is_finalizing():
            return False
        done = threading.Event()
        with self._lock:
            if self._closed:
                return False
            self._enqueue_barrier_locked(sync=sync, barrier_event=done)
        self._wake_event.set()
        return done.wait(timeout=max(0.05, float(timeout_seconds)))

    async def aclose(self) -> None:
        thread: threading.Thread | None
        space_to_wake: list[_SpaceWaiter] = []
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_requested = True
            self._seal_active_locked()
            while self._space_waiters:
                space_to_wake.append(self._space_waiters.popleft())
            thread = self._writer_thread
        for sw in space_to_wake:
            self._wake_space_waiter(sw)
        self._wake_event.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, thread.join, 5.0)
        self._telemetry.unregister_append_channel_provider(self._channel_id)
        self._exit_cleanup.detach()

    def close_sync(self) -> None:
        space_to_wake: list[_SpaceWaiter] = []
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_requested = True
            self._seal_active_locked()
            while self._space_waiters:
                space_to_wake.append(self._space_waiters.popleft())
            thread = self._writer_thread
        for sw in space_to_wake:
            self._wake_space_waiter(sw)
        self._wake_event.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        self._telemetry.unregister_append_channel_provider(self._channel_id)
        self._exit_cleanup.detach()

    def _would_overflow_on_spill_locked(self, incoming_bytes: int) -> bool:
        if len(self._ready_queue) < self._config.max_pending_buffers:
            return False
        if self._active_items:
            return (self._active_bytes + incoming_bytes) > self._config.buffer_size_bytes
        return incoming_bytes >= self._config.buffer_size_bytes

    def _evict_oldest_locked(self, dropped_items_out: list[_AppendItem]) -> bool:
        for idx, batch in enumerate(self._ready_queue):
            if not batch.is_barrier:
                del self._ready_queue[idx]
                self._dropped_total += len(batch.items)
                self._telemetry.record_append_drop(self._channel_id, self._config.backpressure.value)
                dropped_items_out.extend(batch.items)
                return True
        return False

    def _enqueue_item_locked(self, item: _AppendItem) -> bool:
        spilled = False
        if self._active_items and (self._active_bytes + item.estimated_bytes) > self._config.buffer_size_bytes:
            self._seal_active_locked()
            spilled = True
        now = time.perf_counter()
        if not self._active_items:
            self._active_first_item_mono = now
        self._active_items.append(item)
        self._active_bytes += item.estimated_bytes
        if item.durability in (Durability.GROUP_SYNC, Durability.STRICT_ATOMIC):
            self._active_requires_sync = True
            if self._active_first_sync_mono is None:
                self._active_first_sync_mono = now
        if self._active_bytes >= self._config.buffer_size_bytes:
            if len(self._ready_queue) < self._config.max_pending_buffers:
                self._seal_active_locked()
            spilled = True
        return spilled

    def _seal_active_locked(self) -> None:
        if not self._active_items:
            return
        batch = _PendingBatch(
            items=self._active_items,
            estimated_bytes=self._active_bytes,
            requires_sync=self._active_requires_sync,
        )
        self._ready_queue.append(batch)
        self._active_items = []
        self._active_bytes = 0
        self._active_requires_sync = False
        self._active_first_item_mono = None
        self._active_first_sync_mono = None

    def _fail_dropped_waiters(self, items: list[_AppendItem], policy: BackpressurePolicy) -> None:
        for item in items:
            if item.waiter is not None:
                err = BackpressureRejectedError(
                    self._channel_id,
                    policy=policy.value,
                    pending_buffers=self._config.max_pending_buffers,
                    max_pending_buffers=self._config.max_pending_buffers,
                    message="Batch evicted under drop_oldest policy",
                )
                self._resolve_waiter_error(item.waiter, err)

    def _writer_loop(self) -> None:
        try:
            while not self._is_finalizing():
                batch, wait_timeout = self._pop_next_batch_or_timeout()
                if batch is None:
                    if self._should_exit_writer():
                        break
                    self._wake_event.wait(timeout=wait_timeout)
                    self._wake_event.clear()
                    continue
                self._process_batch(batch)
                if self._should_exit_writer():
                    break
        finally:
            self._drain_remaining_on_exit()
            self._close_fd()

    def _should_exit_writer(self) -> bool:
        with self._lock:
            return self._stop_requested and not self._ready_queue and not self._active_items

    def _pop_next_batch_or_timeout(self) -> tuple[_PendingBatch | None, float]:
        space_to_wake: list[_SpaceWaiter] = []
        with self._lock:
            if self._ready_queue:
                batch = self._ready_queue.popleft()
                self._collect_space_waiters_locked(space_to_wake)
                return_batch = batch
                timeout = 0.0
            elif self._active_items:
                now = time.perf_counter()
                flush_due = False
                timeout = _IDLE_POLL_SECONDS
                if self._stop_requested:
                    flush_due = True
                elif self._active_requires_sync and self._active_first_sync_mono is not None:
                    has_strict = any(item.durability == Durability.STRICT_ATOMIC for item in self._active_items)
                    window_s = 0.0 if has_strict else (self._config.group_commit_window_ms / 1000.0)
                    elapsed_sync = now - self._active_first_sync_mono
                    if elapsed_sync >= window_s:
                        flush_due = True
                    else:
                        timeout = max(0.0005, window_s - elapsed_sync)
                elif self._active_first_item_mono is not None:
                    interval_s = self._config.flush_interval_ms / 1000.0
                    elapsed = now - self._active_first_item_mono
                    if elapsed >= interval_s:
                        flush_due = True
                    else:
                        timeout = max(0.001, interval_s - elapsed)

                if flush_due:
                    self._seal_active_locked()
                    return_batch = self._ready_queue.popleft()
                    self._collect_space_waiters_locked(space_to_wake)
                else:
                    return_batch = None
            else:
                if self._stop_requested:
                    return None, 0.0
                return_batch = None
                timeout = _IDLE_POLL_SECONDS

        for sw in space_to_wake:
            self._wake_space_waiter(sw)
        return return_batch, timeout

    def _collect_space_waiters_locked(self, out: list[_SpaceWaiter]) -> None:
        while self._space_waiters and len(self._ready_queue) < self._config.max_pending_buffers:
            waiter = self._space_waiters.popleft()
            if not waiter.abandoned:
                out.append(waiter)

    @staticmethod
    def _signal_barrier_done(batch: _PendingBatch, exc: BaseException | None = None) -> None:
        if batch.barrier_event is not None:
            batch.barrier_event.set()
        if batch.barrier_future is not None:
            loop, future = batch.barrier_future
            if exc is None:
                AsyncAppendChannel._resolve_barrier_ok(loop, future)
            else:
                AsyncAppendChannel._resolve_barrier_error(loop, future, exc)

    def _process_batch(self, batch: _PendingBatch) -> None:
        if self._is_finalizing():
            if batch.is_barrier:
                self._signal_barrier_done(batch)
            return
        if batch.is_barrier:
            try:
                if batch.requires_sync and self._fd is not None:
                    t0 = time.perf_counter()
                    _sync_fd(self._fd)
                    sync_ms = (time.perf_counter() - t0) * 1000.0
                    self._telemetry.record_append_fsync(sync_ms)
                    with self._lock:
                        self._fsync_count_total += 1
            except Exception as exc:
                self._signal_barrier_done(batch, exc)
                return
            self._signal_barrier_done(batch)
            return

        rendered_chunks: list[bytes] = []
        valid_items: list[tuple[_AppendItem, bytes]] = []
        failed_items: list[tuple[_AppendItem, Exception]] = []

        for item in batch.items:
            try:
                data = item.payload() if callable(item.payload) else item.payload
                if not isinstance(data, (bytes, bytearray, memoryview)):
                    data = bytes(data)
                else:
                    data = bytes(data)
                rendered_chunks.append(data)
                valid_items.append((item, data))
            except Exception as exc:
                failed_items.append((item, exc))

        for item, exc in failed_items:
            if item.waiter is not None:
                self._resolve_waiter_error(item.waiter, exc)

        if not valid_items:
            return

        total_bytes = 0
        sync_waiters = [item.waiter for item, _ in valid_items if item.waiter is not None]
        group_size = len(sync_waiters)
        try:
            self._ensure_fd_open()
            self._maybe_rotate_before_write()
            assert self._fd is not None
            total_bytes = _write_chunks_all(self._fd, rendered_chunks)
            self._current_file_bytes += total_bytes

            synced = False
            if batch.requires_sync:
                sync_t0 = time.perf_counter()
                _sync_fd(self._fd)
                sync_ms = (time.perf_counter() - sync_t0) * 1000.0
                self._telemetry.record_append_fsync(sync_ms)
                synced = True
                if sync_ms >= self._telemetry.config.slow_append_fsync_ms:
                    self._telemetry.record_operation(
                        op_id=f"fio_append_{uuid4().hex[:8]}",
                        track="append",
                        operation="append.group_sync",
                        caller_id=self._channel_id,
                        trace_id=None,
                        parent_span_id=None,
                        path=str(self._path),
                        size_bytes=total_bytes,
                        fair_queue_wait_ms=0.0,
                        pool_queue_wait_ms=0.0,
                        path_lock_wait_ms=0.0,
                        os_syscall_exec_ms=sync_ms,
                        append_fsync_ms=sync_ms,
                        total_ms=sync_ms,
                        status="ok",
                    )

            with self._lock:
                self._records_written_total += len(valid_items)
                self._bytes_written_total += total_bytes
                self._batches_written_total += 1
                if synced:
                    self._fsync_count_total += 1
                    self._group_commit_waiters_total += group_size

            for item, raw in valid_items:
                if item.waiter is not None:
                    receipt = AppendReceipt(
                        channel_id=self._channel_id,
                        sequence=item.sequence,
                        bytes_written=len(raw),
                        synced=synced,
                        group_commit_batch_size=max(1, group_size),
                    )
                    self._resolve_waiter_ok(item.waiter, receipt)
        except Exception as exc:
            for item, _ in valid_items:
                if item.waiter is not None:
                    self._resolve_waiter_error(item.waiter, exc)

    def _ensure_fd_open(self) -> None:
        if self._fd is not None:
            return
        if self._config.create_parents:
            self._path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(os.fspath(self._path), _OPEN_FLAGS, 0o644)
        try:
            st = os.fstat(fd)
            self._current_file_bytes = int(st.st_size)
        except Exception:
            self._current_file_bytes = 0
        self._fd = fd
        self._opened_at_mono = time.monotonic()

    def _maybe_rotate_before_write(self) -> None:
        policy = self._config.rotation
        if policy is None or self._fd is None:
            return
        now = time.monotonic()
        if not policy.should_rotate(
            current_bytes=self._current_file_bytes,
            opened_at_monotonic=self._opened_at_mono,
            now_monotonic=now,
        ):
            return
        t0 = time.perf_counter()
        if self._config.durability != Durability.BUFFERED:
            _sync_fd(self._fd)
        self._close_fd()
        backup_count = policy.backup_count
        if backup_count == 0:
            if self._path.exists():
                os.unlink(self._path)
        else:
            for idx in range(backup_count - 1, 0, -1):
                src = Path(f"{self._path}.{idx}")
                dst = Path(f"{self._path}.{idx + 1}")
                if src.exists():
                    os.replace(src, dst)
            if self._path.exists():
                os.replace(self._path, Path(f"{self._path}.1"))
        self._ensure_fd_open()
        duration_ms = (time.perf_counter() - t0) * 1000.0
        with self._lock:
            self._rotation_count_total += 1
        self._telemetry.record_append_rotation(duration_ms)

    def _close_fd(self) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

    def _drain_remaining_on_exit(self) -> None:
        if self._is_finalizing():
            pending_barriers: list[_PendingBatch] = []
            with self._lock:
                while self._ready_queue:
                    batch = self._ready_queue.popleft()
                    if batch.is_barrier:
                        pending_barriers.append(batch)
            for batch in pending_barriers:
                self._signal_barrier_done(batch)
            return
        while True:
            with self._lock:
                self._seal_active_locked()
                if not self._ready_queue:
                    break
                batch = self._ready_queue.popleft()
            self._process_batch(batch)

    @staticmethod
    def _resolve_waiter_ok(waiter: _SyncWaiter, receipt: AppendReceipt) -> None:
        def _set() -> None:
            if not waiter.future.done():
                waiter.future.set_result(receipt)

        try:
            waiter.loop.call_soon_threadsafe(_set)
        except RuntimeError:
            pass

    @staticmethod
    def _resolve_waiter_error(waiter: _SyncWaiter, exc: BaseException) -> None:
        def _set() -> None:
            if not waiter.future.done():
                waiter.future.set_exception(exc)

        try:
            waiter.loop.call_soon_threadsafe(_set)
        except RuntimeError:
            pass

    @staticmethod
    def _resolve_barrier_ok(loop: asyncio.AbstractEventLoop, future: asyncio.Future[None]) -> None:
        def _set() -> None:
            if not future.done():
                future.set_result(None)

        try:
            loop.call_soon_threadsafe(_set)
        except RuntimeError:
            pass

    @staticmethod
    def _resolve_barrier_error(
        loop: asyncio.AbstractEventLoop,
        future: asyncio.Future[None],
        exc: BaseException,
    ) -> None:
        def _set() -> None:
            if not future.done():
                future.set_exception(exc)

        try:
            loop.call_soon_threadsafe(_set)
        except RuntimeError:
            pass

    @staticmethod
    def _wake_space_waiter(waiter: _SpaceWaiter) -> None:
        def _set() -> None:
            if not waiter.future.done():
                waiter.future.set_result(None)

        try:
            waiter.loop.call_soon_threadsafe(_set)
        except RuntimeError:
            pass


def _estimate_payload_size(payload: bytes | Callable[[], bytes]) -> int:
    if callable(payload):
        return _LAZY_PAYLOAD_ESTIMATE_BYTES
    return len(payload)
