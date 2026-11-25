"""Per-caller Deficit/Round-Robin fair scheduler protecting against noisy neighbors."""
from __future__ import annotations

import asyncio
import threading
import time
from collections import OrderedDict, deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from agent_runtime.file_io.file_io_errors import BackpressureRejectedError, BackpressureTimeoutError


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
    """Two-tier quota scheduler with round-robin fairness across callers.

    Allows a single caller to burst up to ``global_cap`` when no other callers are
    waiting, while strictly enforcing ``per_caller_soft_cap`` whenever other callers
    are queued so noisy neighbors cannot starve peers.
    """

    def __init__(
        self,
        *,
        pool_name: str,
        global_cap: int,
        per_caller_soft_cap: int,
        max_pending: int,
    ) -> None:
        if global_cap <= 0:
            raise ValueError("global_cap must be > 0")
        if per_caller_soft_cap <= 0:
            raise ValueError("per_caller_soft_cap must be > 0")
        if max_pending <= 0:
            raise ValueError("max_pending must be > 0")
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
        self._rr_cursor: int = 0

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
                    raise BackpressureTimeoutError(self._pool_name, deadline_ms) from exc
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
        # Idle burst: allow exceeding soft cap only if no other caller is waiting.
        return not self._has_other_waiters_locked(caller_id)

    def _grant_locked(self, caller_id: str) -> None:
        self._inflight_total += 1
        self._inflight_by_caller[caller_id] = self._inflight_by_caller.get(caller_id, 0) + 1

    def _try_acquire_or_enqueue(self, caller_id: str) -> tuple[_FairWaiter | None, float]:
        loop = asyncio.get_running_loop()
        with self._lock:
            caller_queue = self._wait_queues.get(caller_id)
            has_own_queue = bool(caller_queue)
            if not has_own_queue and self._can_grant_locked(caller_id):
                self._grant_locked(caller_id)
                return None, 0.0
            if self._waiting_count >= self._max_pending:
                self._rejected_total += 1
                raise BackpressureRejectedError(
                    self._pool_name,
                    policy="fair_scheduler_overflow",
                    pending_buffers=self._waiting_count,
                    max_pending_buffers=self._max_pending,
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

    def _release(self, caller_id: str) -> None:
        to_wake: list[tuple[_FairWaiter, float]] = []
        with self._lock:
            self._inflight_total = max(0, self._inflight_total - 1)
            cur = self._inflight_by_caller.get(caller_id, 0) - 1
            if cur <= 0:
                self._inflight_by_caller.pop(caller_id, None)
            else:
                self._inflight_by_caller[caller_id] = cur
            self._dispatch_waiters_locked(to_wake)

        for waiter, wait_ms in to_wake:
            self._resolve_waiter(waiter, wait_ms)

    def _dispatch_waiters_locked(self, to_wake: list[tuple[_FairWaiter, float]]) -> None:
        now = time.perf_counter()
        while self._inflight_total < self._global_cap and self._waiting_count > 0:
            active_callers = [cid for cid, q in self._wait_queues.items() if q]
            if not active_callers:
                break
            n = len(active_callers)
            start = self._rr_cursor % n
            picked_idx: int | None = None
            for offset in range(n):
                idx = (start + offset) % n
                cid = active_callers[idx]
                if self._can_grant_locked(cid):
                    picked_idx = idx
                    break
            if picked_idx is None:
                break
            picked_caller = active_callers[picked_idx]
            queue = self._wait_queues[picked_caller]
            waiter = queue.popleft()
            self._waiting_count = max(0, self._waiting_count - 1)
            if not queue:
                self._wait_queues.pop(picked_caller, None)
            self._rr_cursor = picked_idx + 1
            if waiter.abandoned:
                continue
            waiter.granted = True
            self._grant_locked(picked_caller)
            wait_ms = max(0.0, (now - waiter.enqueued_mono) * 1000.0)
            to_wake.append((waiter, wait_ms))

    def _abandon_waiter(self, waiter: _FairWaiter, *, is_timeout: bool) -> None:
        to_wake: list[tuple[_FairWaiter, float]] = []
        should_release = False
        with self._lock:
            if is_timeout:
                self._timeout_total += 1
            if waiter.granted:
                # Already admitted in a race with cancellation/timeout: return slot cleanly.
                should_release = True
            elif not waiter.abandoned:
                waiter.abandoned = True
                queue = self._wait_queues.get(waiter.caller_id)
                if queue is not None:
                    try:
                        queue.remove(waiter)
                        self._waiting_count = max(0, self._waiting_count - 1)
                    except ValueError:
                        pass
                    if not queue:
                        self._wait_queues.pop(waiter.caller_id, None)
            if not should_release:
                self._dispatch_waiters_locked(to_wake)
        if should_release:
            self._release(waiter.caller_id)
            return
        for next_waiter, wait_ms in to_wake:
            self._resolve_waiter(next_waiter, wait_ms)

    @staticmethod
    def _resolve_waiter(waiter: _FairWaiter, wait_ms: float) -> None:
        def _set() -> None:
            if not waiter.future.done():
                waiter.future.set_result(wait_ms)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is waiter.loop:
            _set()
        else:
            try:
                waiter.loop.call_soon_threadsafe(_set)
            except RuntimeError:
                pass
