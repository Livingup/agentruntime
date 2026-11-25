"""Async concurrency primitives: FairScheduler, AsyncDbLockRegistry, VisibilityBarrier, and SingleflightGroup."""
from __future__ import annotations

import asyncio
import threading
import time
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, TypeVar

from agent_runtime.sqlite_engine.sqlite_engine_errors import (
    SqliteBackpressureRejectedError,
    SqliteBackpressureTimeoutError,
)

_T = TypeVar("_T")


@dataclass(slots=True)
class _FairWaiter:
    caller_id: str
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[float]
    enqueued_mono: float
    granted: bool = False
    abandoned: bool = False


@dataclass(slots=True)
class FairSchedulerStats:
    pool_name: str
    inflight_total: int
    global_cap: int
    waiting_count: int
    max_pending: int
    rejected_total: int
    timeout_total: int


class FairScheduler:
    """Two-tier quota scheduler with round-robin fairness across callers."""

    def __init__(
        self,
        *,
        pool_name: str,
        global_cap: int,
        per_caller_soft_cap: int,
        max_pending: int,
    ) -> None:
        if global_cap <= 0 or per_caller_soft_cap <= 0 or max_pending <= 0:
            raise ValueError("FairScheduler limits must all be > 0.")
        self._pool_name = pool_name
        self._global_cap = global_cap
        self._per_caller_soft_cap = min(per_caller_soft_cap, global_cap)
        self._max_pending = max_pending
        self._lock = threading.Lock()
        self._inflight_total = 0
        self._inflight_by_caller: dict[str, int] = {}
        self._wait_queues: OrderedDict[str, deque[_FairWaiter]] = OrderedDict()
        self._waiting_count = 0
        self._rejected_total = 0
        self._timeout_total = 0
        self._rr_cursor = 0

    def stats(self) -> FairSchedulerStats:
        with self._lock:
            return FairSchedulerStats(
                pool_name=self._pool_name,
                inflight_total=self._inflight_total,
                global_cap=self._global_cap,
                waiting_count=self._waiting_count,
                max_pending=self._max_pending,
                rejected_total=self._rejected_total,
                timeout_total=self._timeout_total,
            )

    @asynccontextmanager
    async def acquire(
        self,
        caller_id: str,
        *,
        deadline_ms: int | None = None,
    ) -> AsyncIterator[float]:
        waiter, immediate_wait_ms = self._try_acquire_or_enqueue(caller_id)
        if waiter is None:
            try:
                yield immediate_wait_ms
            finally:
                self._release(caller_id)
            return

        wait_ms = 0.0
        try:
            if deadline_ms is not None:
                try:
                    wait_ms = await asyncio.wait_for(
                        asyncio.shield(waiter.future),
                        timeout=deadline_ms / 1000.0,
                    )
                except asyncio.TimeoutError as exc:
                    self._abandon_waiter(waiter, is_timeout=True)
                    raise SqliteBackpressureTimeoutError(self._pool_name, deadline_ms) from exc
            else:
                wait_ms = await asyncio.shield(waiter.future)
        except asyncio.CancelledError:
            self._abandon_waiter(waiter, is_timeout=False)
            raise

        try:
            yield wait_ms
        finally:
            self._release(caller_id)

    def _has_other_waiters_locked(self, caller_id: str) -> bool:
        for cid, queue in self._wait_queues.items():
            if cid != caller_id and queue:
                return True
        return False

    def _can_grant_locked(self, caller_id: str) -> bool:
        if self._inflight_total >= self._global_cap:
            return False
        caller_inflight = self._inflight_by_caller.get(caller_id, 0)
        if caller_inflight < self._per_caller_soft_cap:
            return True
        return not self._has_other_waiters_locked(caller_id)

    def _grant_locked(self, caller_id: str) -> None:
        self._inflight_total += 1
        self._inflight_by_caller[caller_id] = self._inflight_by_caller.get(caller_id, 0) + 1

    def _try_acquire_or_enqueue(self, caller_id: str) -> tuple[_FairWaiter | None, float]:
        loop = asyncio.get_running_loop()
        with self._lock:
            caller_queue = self._wait_queues.get(caller_id)
            if not caller_queue and self._can_grant_locked(caller_id):
                self._grant_locked(caller_id)
                return None, 0.0
            if self._waiting_count >= self._max_pending:
                self._rejected_total += 1
                raise SqliteBackpressureRejectedError(
                    self._pool_name,
                    policy="fair_scheduler_overflow",
                    pending=self._waiting_count,
                    max_pending=self._max_pending,
                )
            fut: asyncio.Future[float] = loop.create_future()
            waiter = _FairWaiter(
                caller_id=caller_id,
                loop=loop,
                future=fut,
                enqueued_mono=time.perf_counter(),
            )
            if caller_queue is None:
                caller_queue = deque()
                self._wait_queues[caller_id] = caller_queue
            caller_queue.append(waiter)
            self._waiting_count += 1
            return waiter, 0.0

    def _abandon_waiter(self, waiter: _FairWaiter, *, is_timeout: bool) -> None:
        release_granted = False
        to_wake: list[tuple[_FairWaiter, float]] = []
        with self._lock:
            if is_timeout:
                self._timeout_total += 1
            if waiter.granted:
                waiter.abandoned = True
                release_granted = True
            elif not waiter.abandoned:
                waiter.abandoned = True
                q = self._wait_queues.get(waiter.caller_id)
                if q is not None:
                    try:
                        q.remove(waiter)
                        self._waiting_count = max(0, self._waiting_count - 1)
                    except ValueError:
                        pass
                    if not q:
                        self._wait_queues.pop(waiter.caller_id, None)
                self._dispatch_locked(to_wake)

        if release_granted:
            self._release(waiter.caller_id)
        for next_w, wait_ms in to_wake:
            self._wake_waiter(next_w, wait_ms)

    def _release(self, caller_id: str) -> None:
        to_wake: list[tuple[_FairWaiter, float]] = []
        with self._lock:
            self._inflight_total = max(0, self._inflight_total - 1)
            cur = self._inflight_by_caller.get(caller_id, 0)
            if cur <= 1:
                self._inflight_by_caller.pop(caller_id, None)
            else:
                self._inflight_by_caller[caller_id] = cur - 1
            self._dispatch_locked(to_wake)

        for next_w, wait_ms in to_wake:
            self._wake_waiter(next_w, wait_ms)

    def _dispatch_locked(self, out: list[tuple[_FairWaiter, float]]) -> None:
        now = time.perf_counter()
        while self._inflight_total < self._global_cap and self._wait_queues:
            keys = list(self._wait_queues.keys())
            if not keys:
                break
            start = self._rr_cursor % len(keys)
            progressed = False
            for offset in range(len(keys)):
                idx = (start + offset) % len(keys)
                cid = keys[idx]
                queue = self._wait_queues.get(cid)
                if not queue:
                    self._wait_queues.pop(cid, None)
                    continue
                if not self._can_grant_locked(cid):
                    continue
                waiter = queue.popleft()
                self._waiting_count = max(0, self._waiting_count - 1)
                if not queue:
                    self._wait_queues.pop(cid, None)
                if waiter.abandoned or waiter.future.done():
                    progressed = True
                    continue
                waiter.granted = True
                self._grant_locked(cid)
                wait_ms = max(0.0, (now - waiter.enqueued_mono) * 1000.0)
                out.append((waiter, wait_ms))
                self._rr_cursor = (idx + 1) % max(1, len(keys))
                progressed = True
                break
            if not progressed:
                break

    def _wake_waiter(self, waiter: _FairWaiter, wait_ms: float) -> None:
        def _resolve() -> None:
            if waiter.abandoned or waiter.future.done():
                self._release(waiter.caller_id)
                return
            waiter.future.set_result(wait_ms)

        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(_resolve)
            else:
                self._release(waiter.caller_id)
        except RuntimeError:
            self._release(waiter.caller_id)


@dataclass(slots=True)
class _DbLockWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    granted: bool = False
    abandoned: bool = False


@dataclass(slots=True)
class _DbLockEntry:
    waiters: deque[_DbLockWaiter]
    held: bool = False
    refcount: int = 0


class AsyncDbLockRegistry:
    """Coroutine-level FIFO per-database lock preventing worker pool exhaustion on cold DBs."""

    def __init__(self) -> None:
        self._guard = threading.Lock()
        self._entries: dict[str, _DbLockEntry] = {}

    def active_lock_count(self) -> int:
        with self._guard:
            return len(self._entries)

    @asynccontextmanager
    async def async_lease(self, db_id: str, *, timeout_ms: int | None = None) -> AsyncIterator[float]:
        wait_start = time.perf_counter()
        immediate = False
        waiter: _DbLockWaiter | None = None
        loop = asyncio.get_running_loop()
        with self._guard:
            entry = self._entries.get(db_id)
            if entry is None:
                entry = _DbLockEntry(waiters=deque(), held=False, refcount=0)
                self._entries[db_id] = entry
            entry.refcount += 1
            if not entry.held and not entry.waiters:
                entry.held = True
                immediate = True
            else:
                fut: asyncio.Future[None] = loop.create_future()
                waiter = _DbLockWaiter(loop=loop, future=fut)
                entry.waiters.append(waiter)

        if not immediate and waiter is not None:
            try:
                if timeout_ms is not None:
                    try:
                        await asyncio.wait_for(asyncio.shield(waiter.future), timeout=timeout_ms / 1000.0)
                    except asyncio.TimeoutError as exc:
                        self._abandon_waiter(db_id, waiter)
                        raise SqliteBackpressureTimeoutError(f"cold_db_lock:{db_id}", timeout_ms) from exc
                else:
                    await asyncio.shield(waiter.future)
            except asyncio.CancelledError:
                self._abandon_waiter(db_id, waiter)
                raise

        waited_ms = (time.perf_counter() - wait_start) * 1000.0
        try:
            yield waited_ms
        finally:
            self._release(db_id)

    def _abandon_waiter(self, db_id: str, waiter: _DbLockWaiter) -> None:
        release_held = False
        with self._guard:
            entry = self._entries.get(db_id)
            if entry is None:
                return
            if waiter.granted:
                waiter.abandoned = True
                release_held = True
            elif not waiter.abandoned:
                waiter.abandoned = True
                try:
                    entry.waiters.remove(waiter)
                except ValueError:
                    pass
                entry.refcount -= 1
                if entry.refcount <= 0 and not entry.held and not entry.waiters:
                    self._entries.pop(db_id, None)
        if release_held:
            self._release(db_id)

    def _release(self, db_id: str) -> None:
        to_wake: _DbLockWaiter | None = None
        with self._guard:
            entry = self._entries.get(db_id)
            if entry is None:
                return
            entry.refcount -= 1
            while entry.waiters:
                candidate = entry.waiters.popleft()
                if candidate.abandoned or candidate.future.done():
                    entry.refcount -= 1
                    continue
                candidate.granted = True
                entry.held = True
                to_wake = candidate
                break
            if to_wake is None:
                entry.held = False
                if entry.refcount <= 0 and not entry.waiters:
                    self._entries.pop(db_id, None)

        if to_wake is not None:
            self._wake_waiter(db_id, to_wake)

    def _wake_waiter(self, db_id: str, waiter: _DbLockWaiter) -> None:
        def _resolve() -> None:
            if waiter.abandoned or waiter.future.done():
                self._release(db_id)
                return
            waiter.future.set_result(None)

        try:
            if not waiter.loop.is_closed():
                waiter.loop.call_soon_threadsafe(_resolve)
            else:
                self._release(db_id)
        except RuntimeError:
            self._release(db_id)


@dataclass(slots=True)
class _EpochWaiter:
    target_epoch: int
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]


class VisibilityBarrier:
    """Zero-thread async epoch barrier ensuring read-your-own-writes across async writes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._visible_epoch = 0
        self._waiters: list[_EpochWaiter] = []

    @property
    def current_epoch(self) -> int:
        return self._visible_epoch

    def advance(self, new_epoch: int) -> None:
        ready: list[_EpochWaiter] = []
        with self._lock:
            if new_epoch <= self._visible_epoch:
                return
            self._visible_epoch = new_epoch
            remaining: list[_EpochWaiter] = []
            for w in self._waiters:
                if w.target_epoch <= self._visible_epoch:
                    ready.append(w)
                else:
                    remaining.append(w)
            self._waiters = remaining

        for waiter in ready:
            try:
                if not waiter.loop.is_closed():
                    waiter.loop.call_soon_threadsafe(
                        lambda fut=waiter.future: fut.set_result(None) if not fut.done() else None
                    )
            except RuntimeError:
                pass

    async def wait_visible(self, target_epoch: int, *, timeout_ms: int | None = None) -> None:
        if target_epoch <= 0:
            return
        loop = asyncio.get_running_loop()
        waiter: _EpochWaiter | None = None
        with self._lock:
            if self._visible_epoch >= target_epoch:
                return
            fut: asyncio.Future[None] = loop.create_future()
            waiter = _EpochWaiter(target_epoch=target_epoch, loop=loop, future=fut)
            self._waiters.append(waiter)

        try:
            if timeout_ms is not None:
                try:
                    await asyncio.wait_for(asyncio.shield(waiter.future), timeout=timeout_ms / 1000.0)
                except asyncio.TimeoutError as exc:
                    raise SqliteBackpressureTimeoutError(f"visibility_epoch:{target_epoch}", timeout_ms) from exc
            else:
                await asyncio.shield(waiter.future)
        finally:
            with self._lock:
                try:
                    self._waiters.remove(waiter)
                except ValueError:
                    pass


@dataclass(slots=True)
class _FlightEntry:
    task: asyncio.Task[Any]
    waiter_count: int = 0
    closed: bool = False


class SingleflightGroup:
    """Cancel-isolated concurrent identical-read coalescing group."""

    def __init__(self) -> None:
        self._flights: dict[Any, _FlightEntry] = {}

    def _evict_if_same(self, key: Any, expected_entry: _FlightEntry) -> None:
        cur = self._flights.get(key)
        if cur is expected_entry:
            self._flights.pop(key, None)

    async def execute(self, key: Any, factory: Callable[[], Awaitable[_T]]) -> tuple[_T, bool]:
        entry = self._flights.get(key)
        shared = True
        if entry is None:
            shared = False
            task = asyncio.create_task(factory())
            entry = _FlightEntry(task=task, waiter_count=0)
            self._flights[key] = entry
            task.add_done_callback(lambda _fut, k=key, ent=entry: self._evict_if_same(k, ent))

        entry.waiter_count += 1
        try:
            result = await asyncio.shield(entry.task)
            return result, shared
        except asyncio.CancelledError:
            entry.waiter_count = max(0, entry.waiter_count - 1)
            if entry.waiter_count == 0 and not entry.task.done():
                self._evict_if_same(key, entry)
                entry.task.cancel()
            raise
        finally:
            if not entry.task.cancelled():
                entry.waiter_count = max(0, entry.waiter_count - 1)

    async def aclose(self) -> None:
        entries = list(self._flights.values())
        self._flights.clear()
        for entry in entries:
            if not entry.task.done():
                entry.task.cancel()
        for entry in entries:
            try:
                await entry.task
            except BaseException:
                pass
