"""Pluggable I/O driver SPI and isolated thread pool implementation."""
from __future__ import annotations

import asyncio
import contextvars
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future as ConcurrentFuture
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

from agent_runtime.file_io.file_io_config import PoolConfig

_T = TypeVar("_T")
PoolKind = Literal["fast", "scan"]


@dataclass(frozen=True, slots=True)
class DriverCallResult:
    """Result envelope including pool wait and OS execution timings."""

    value: Any
    pool_queue_wait_ms: float
    os_syscall_exec_ms: float
    worker_thread: str


@runtime_checkable
class FileIoDriver(Protocol):
    """Driver SPI abstracting underlying OS/threading execution strategy."""

    async def submit(
        self,
        pool: PoolKind,
        fn: Callable[..., _T],
        *args: Any,
        on_started: Callable[[str], None] | None = None,
        **kwargs: Any,
    ) -> DriverCallResult: ...

    def pool_runtime_stats(self, pool: PoolKind) -> tuple[int, int, int]:
        """Return (active_workers, max_workers, queued_in_executor)."""
        ...

    async def aclose(self) -> None: ...


@dataclass(slots=True)
class _PoolBucket:
    name: str
    max_workers: int
    thread_prefix: str
    executor: ThreadPoolExecutor | None = None
    active_workers: int = 0
    queued_in_executor: int = 0


@dataclass(slots=True)
class _RunState:
    started: bool = False


class IsolatedThreadPoolDriver:
    """Default cross-platform driver using physically isolated fast/scan ThreadPoolExecutors."""

    def __init__(self, config: PoolConfig) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._closed = False
        self._buckets: dict[PoolKind, _PoolBucket] = {
            "fast": _PoolBucket(
                name="file-fast",
                max_workers=config.fast_max_workers,
                thread_prefix="fio-fast",
            ),
            "scan": _PoolBucket(
                name="file-scan",
                max_workers=config.scan_max_workers,
                thread_prefix="fio-scan",
            ),
        }

    def _get_or_create_executor(self, pool: PoolKind) -> tuple[ThreadPoolExecutor, _PoolBucket]:
        with self._lock:
            if self._closed:
                raise RuntimeError("IsolatedThreadPoolDriver is closed.")
            bucket = self._buckets[pool]
            if bucket.executor is None:
                bucket.executor = ThreadPoolExecutor(
                    max_workers=bucket.max_workers,
                    thread_name_prefix=bucket.thread_prefix,
                )
            bucket.queued_in_executor += 1
            return bucket.executor, bucket

    def pool_runtime_stats(self, pool: PoolKind) -> tuple[int, int, int]:
        with self._lock:
            bucket = self._buckets[pool]
            return bucket.active_workers, bucket.max_workers, bucket.queued_in_executor

    async def submit(
        self,
        pool: PoolKind,
        fn: Callable[..., _T],
        *args: Any,
        on_started: Callable[[str], None] | None = None,
        **kwargs: Any,
    ) -> DriverCallResult:
        loop = asyncio.get_running_loop()
        executor, bucket = self._get_or_create_executor(pool)
        ctx = contextvars.copy_context()
        submitted_mono = time.perf_counter()
        state = _RunState()

        def _worker_entry() -> DriverCallResult:
            started_mono = time.perf_counter()
            thread_name = threading.current_thread().name
            with self._lock:
                if not state.started:
                    state.started = True
                    bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)
                bucket.active_workers += 1
            try:
                if on_started is not None:
                    on_started(thread_name)
                value = fn(*args, **kwargs)
                exec_ms = (time.perf_counter() - started_mono) * 1000.0
                queue_ms = max(0.0, (started_mono - submitted_mono) * 1000.0)
                return DriverCallResult(
                    value=value,
                    pool_queue_wait_ms=queue_ms,
                    os_syscall_exec_ms=exec_ms,
                    worker_thread=thread_name,
                )
            finally:
                with self._lock:
                    bucket.active_workers = max(0, bucket.active_workers - 1)

        try:
            cf_future: ConcurrentFuture[DriverCallResult] = executor.submit(ctx.run, _worker_entry)
        except BaseException:
            with self._lock:
                if not state.started:
                    state.started = True
                    bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)
            raise

        def _cleanup_on_cancel(fut: ConcurrentFuture[DriverCallResult]) -> None:
            if fut.cancelled():
                with self._lock:
                    if not state.started:
                        state.started = True
                        bucket.queued_in_executor = max(0, bucket.queued_in_executor - 1)

        cf_future.add_done_callback(_cleanup_on_cancel)
        aio_future = asyncio.wrap_future(cf_future, loop=loop)
        return await aio_future

    async def aclose(self) -> None:
        with self._lock:
            self._closed = True
            executors = [bucket.executor for bucket in self._buckets.values() if bucket.executor is not None]
            for bucket in self._buckets.values():
                bucket.executor = None
        if not executors:
            return
        # Shutdown pools off the event loop or wait cleanly.
        loop = asyncio.get_running_loop()
        for executor in executors:
            await loop.run_in_executor(None, executor.shutdown, True)
