"""Lexicographical canonical path lock registry and async write visibility barrier."""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
import os
from pathlib import Path
import threading
import time
from typing import TypeVar

from agent_runtime.file_io.file_io_errors import PathLockTimeoutError

_T = TypeVar('_T')


@dataclass(frozen=True, slots=True)
class PathLockLeaseInfo:
    keys: tuple[str, ...]
    lock_wait_ms: float


@dataclass(slots=True)
class _AsyncLockWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    granted: bool = False
    abandoned: bool = False


@dataclass(slots=True)
class _AsyncPathLockEntry:
    key: str
    held: bool = False
    references: int = 0
    waiters: deque[_AsyncLockWaiter] = field(default_factory=deque)


def _raw_async_path_key(raw_path: str | Path) -> str:
    """Normalize a path key purely in memory without touching the filesystem."""
    expanded = os.path.expanduser(os.fspath(raw_path))
    return os.path.normcase(os.path.abspath(expanded))


class CanonicalPathLockRegistry:
    """Reference-counted per-path lock registry with deadlock-free sorted acquisition."""

    def __init__(self) -> None:
        self._guard = threading.Lock()
        # Each key has one FIFO of physical owners/waiters, shared by threads and coroutines.
        self._entries: dict[str, dict[Future[None], None]] = {}
        self._async_guard = threading.Lock()
        self._async_entries: dict[str, _AsyncPathLockEntry] = {}

    def active_lock_count(self) -> int:
        with self._guard:
            sync_keys = set(self._entries.keys())
        with self._async_guard:
            async_keys = set(self._async_entries.keys())
        return len(sync_keys | async_keys)

    @asynccontextmanager
    async def async_lease(
        self,
        *raw_paths: str | Path,
        timeout_ms: int | None = None,
    ) -> AsyncIterator[PathLockLeaseInfo]:
        """Acquire coroutine-level per-path locks in sorted order before entering worker pools."""
        keys = tuple(sorted({_raw_async_path_key(p) for p in raw_paths}))
        if not keys:
            yield PathLockLeaseInfo(keys=(), lock_wait_ms=0.0)
            return

        loop = asyncio.get_running_loop()
        entries: list[_AsyncPathLockEntry] = []
        with self._async_guard:
            for key in keys:
                entry = self._async_entries.get(key)
                if entry is None:
                    entry = _AsyncPathLockEntry(key=key)
                    self._async_entries[key] = entry
                entry.references += 1
                entries.append(entry)

        acquired: list[_AsyncPathLockEntry] = []
        wait_start = time.perf_counter()
        deadline = (wait_start + timeout_ms / 1000.0) if timeout_ms is not None else None
        try:
            for entry in entries:
                waiter: _AsyncLockWaiter | None = None
                with self._async_guard:
                    if not entry.held:
                        entry.held = True
                    else:
                        fut: asyncio.Future[None] = loop.create_future()
                        waiter = _AsyncLockWaiter(loop=loop, future=fut)
                        entry.waiters.append(waiter)

                if waiter is not None:
                    try:
                        if deadline is not None:
                            remaining = deadline - time.perf_counter()
                            if remaining <= 0:
                                raise asyncio.TimeoutError()
                            await asyncio.wait_for(asyncio.shield(waiter.future), timeout=remaining)
                        else:
                            await asyncio.shield(waiter.future)
                    except asyncio.TimeoutError as exc:
                        self._abandon_async_waiter(entry, waiter)
                        assert timeout_ms is not None
                        raise PathLockTimeoutError(keys, timeout_ms) from exc
                    except asyncio.CancelledError:
                        self._abandon_async_waiter(entry, waiter)
                        raise

                acquired.append(entry)

            lock_wait_ms = max(0.0, (time.perf_counter() - wait_start) * 1000.0)
            yield PathLockLeaseInfo(keys=keys, lock_wait_ms=lock_wait_ms)
        finally:
            to_wake: list[_AsyncLockWaiter] = []
            with self._async_guard:
                for entry in reversed(acquired):
                    self._release_single_async_entry_locked(entry, to_wake)
                for entry in entries:
                    entry.references -= 1
                    if (
                        entry.references == 0
                        and not entry.held
                        and not entry.waiters
                        and self._async_entries.get(entry.key) is entry
                    ):
                        self._async_entries.pop(entry.key, None)
            for next_waiter in to_wake:
                self._wake_async_waiter(next_waiter)

    def _abandon_async_waiter(self, entry: _AsyncPathLockEntry, waiter: _AsyncLockWaiter) -> None:
        to_wake: list[_AsyncLockWaiter] = []
        with self._async_guard:
            if waiter.granted:
                self._release_single_async_entry_locked(entry, to_wake)
            elif not waiter.abandoned:
                waiter.abandoned = True
                try:
                    entry.waiters.remove(waiter)
                except ValueError:
                    pass
        for next_waiter in to_wake:
            self._wake_async_waiter(next_waiter)

    @staticmethod
    def _release_single_async_entry_locked(
        entry: _AsyncPathLockEntry,
        to_wake: list[_AsyncLockWaiter],
    ) -> None:
        while entry.waiters:
            cand = entry.waiters.popleft()
            if cand.abandoned:
                continue
            cand.granted = True
            entry.held = True
            to_wake.append(cand)
            return
        entry.held = False

    @staticmethod
    def _wake_async_waiter(waiter: _AsyncLockWaiter) -> None:
        def _resolve() -> None:
            if not waiter.future.done():
                waiter.future.set_result(None)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is waiter.loop:
            _resolve()
        else:
            try:
                waiter.loop.call_soon_threadsafe(_resolve)
            except RuntimeError:
                pass

    def _reserve(self, key: str) -> Future[None]:
        ready: Future[None] = Future()
        with self._guard:
            queue = self._entries.setdefault(key, {})
            queue[ready] = None
            if len(queue) == 1:
                ready.set_result(None)
        return ready

    def _release(self, key: str, ready: Future[None]) -> None:
        with self._guard:
            queue = self._entries[key]
            was_head = next(iter(queue)) is ready
            del queue[ready]
            if not queue:
                del self._entries[key]
            elif was_head:
                # Futures are private. The sole async callback only wakes its event loop.
                next(iter(queue)).set_result(None)
        if not ready.done():
            ready.cancel()

    @contextmanager
    def lease(self, *canonical_keys: str, timeout_ms: int | None = None) -> Iterator[PathLockLeaseInfo]:
        keys = tuple(sorted(set(canonical_keys)))
        if not keys:
            yield PathLockLeaseInfo(keys=(), lock_wait_ms=0.0)
            return
        tickets: list[tuple[str, Future[None]]] = []
        start = time.perf_counter()
        deadline = None if timeout_ms is None else start + timeout_ms / 1000
        try:
            for key in keys:
                ready = self._reserve(key)
                tickets.append((key, ready))
                try:
                    ready.result(None if deadline is None else max(0, deadline - time.perf_counter()))
                except TimeoutError as exc:
                    assert timeout_ms is not None
                    raise PathLockTimeoutError(keys, timeout_ms) from exc
            yield PathLockLeaseInfo(keys, (time.perf_counter() - start) * 1000)
        finally:
            for key, ready in reversed(tickets):
                self._release(key, ready)

    async def run_in_worker(
        self, canonical_key: str, submit: Callable[[Callable[[], _T]], Awaitable[_T]], work: Callable[[], _T],
    ) -> _T:
        """Wait alongside sync writers before dispatch. Only the physical owner can release.

        Resolve the key off-loop. work must not reacquire this key; submit must invoke it
        at most once. Cancellation before claim vetoes work even if it was already enqueued.
        """
        ready = self._reserve(canonical_key)
        claimed: Future[None] = Future()

        def run() -> _T:
            if not claimed.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            try:
                return work()
            finally:
                self._release(canonical_key, ready)

        try:
            if not ready.done():
                await asyncio.shield(asyncio.wrap_future(ready))
            return await submit(run)
        finally:
            if claimed.cancel():
                self._release(canonical_key, ready)


@dataclass(slots=True)
class _BarrierWaiter:
    target_epoch: int
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]


class VisibilityBarrier:
    """Async write-epoch barrier ensuring reads/commands observe prior accepted writes.

    Waiting never consumes a thread pool worker; waiters suspend purely on an
    ``asyncio.Future`` woken via ``call_soon_threadsafe`` once all writes with
    ``epoch <= target_epoch`` complete.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_epoch = 0
        self._active_epochs: set[int] = set()
        self._waiters: list[_BarrierWaiter] = []

    def begin_write(self) -> int:
        with self._lock:
            self._next_epoch += 1
            epoch = self._next_epoch
            self._active_epochs.add(epoch)
            return epoch

    def end_write(self, epoch: int) -> None:
        ready_waiters: list[_BarrierWaiter] = []
        with self._lock:
            self._active_epochs.discard(epoch)
            if self._waiters:
                remaining: list[_BarrierWaiter] = []
                for waiter in self._waiters:
                    if self._is_visible_locked(waiter.target_epoch):
                        ready_waiters.append(waiter)
                    else:
                        remaining.append(waiter)
                self._waiters = remaining

        for waiter in ready_waiters:
            self._wake_waiter(waiter)

    def snapshot_epoch(self) -> int | None:
        with self._lock:
            return self._next_epoch if self._active_epochs else None

    def _is_visible_locked(self, target_epoch: int) -> bool:
        return not any(epoch <= target_epoch for epoch in self._active_epochs)

    async def wait_visible(self, epoch: int, *, timeout_ms: int | None = None) -> None:
        if timeout_ms is not None and timeout_ms <= 0:
            raise ValueError("VisibilityBarrier.wait_visible timeout_ms must be > 0.")
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._is_visible_locked(epoch):
                return
            future: asyncio.Future[None] = loop.create_future()
            waiter = _BarrierWaiter(target_epoch=epoch, loop=loop, future=future)
            self._waiters.append(waiter)

        try:
            if timeout_ms is not None:
                await asyncio.wait_for(asyncio.shield(future), timeout=timeout_ms / 1000.0)
            else:
                await asyncio.shield(future)
        finally:
            with self._lock:
                try:
                    self._waiters.remove(waiter)
                except ValueError:
                    pass

    @staticmethod
    def _wake_waiter(waiter: _BarrierWaiter) -> None:
        def _resolve() -> None:
            if not waiter.future.done():
                waiter.future.set_result(None)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is waiter.loop:
            _resolve()
        else:
            try:
                waiter.loop.call_soon_threadsafe(_resolve)
            except RuntimeError:
                pass
