"""Read acceleration primitives: Singleflight coalescing, fingerprint LRU cache, and BufferPool."""
from __future__ import annotations

import asyncio
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from agent_runtime.file_io.file_io_config import ReadCacheConfig
from agent_runtime.file_io.file_io_models import FileStat

_T = TypeVar("_T")


class BufferPool:
    """Thread-safe bounded pool of reusable bytearrays to reduce GC pressure."""

    _TIERS: tuple[int, ...] = (4096, 65536, 1048576)

    def __init__(self, max_per_tier: int = 32) -> None:
        self._max_per_tier = max(1, int(max_per_tier))
        self._lock = threading.Lock()
        self._pools: dict[int, deque[bytearray]] = {size: deque() for size in self._TIERS}

    def acquire(self, min_size: int) -> bytearray:
        tier = self._select_tier(min_size)
        if tier is None:
            return bytearray(min_size)
        with self._lock:
            pool = self._pools[tier]
            if pool:
                return pool.popleft()
        return bytearray(tier)

    def release(self, buf: bytearray) -> None:
        tier = len(buf)
        if tier not in self._pools:
            return
        with self._lock:
            pool = self._pools[tier]
            if len(pool) < self._max_per_tier:
                pool.append(buf)

    def _select_tier(self, min_size: int) -> int | None:
        for tier in self._TIERS:
            if min_size <= tier:
                return tier
        return None


@dataclass(frozen=True, slots=True)
class CacheEntry:
    data: bytes
    stat: FileStat
    sha256: str
    size: int


class FingerprintLruCache:
    """Bounded immutable read cache keyed by canonical path and verified via stat fingerprint."""

    def __init__(self, config: ReadCacheConfig) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, CacheEntry] = OrderedDict()
        self._total_bytes = 0
        self._hot_bypass_ns = int(config.hot_mtime_bypass_seconds * 1_000_000_000)

    def _is_hot_mtime(self, mtime_ns: int, now_ns: int) -> bool:
        return self._hot_bypass_ns > 0 and (now_ns - mtime_ns) < self._hot_bypass_ns

    def get_if_fresh(self, key: str, current_stat: FileStat, now_ns: int) -> CacheEntry | None:
        if not self._config.enabled:
            return None
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            if (
                entry.stat.dev != current_stat.dev
                or entry.stat.ino != current_stat.ino
                or entry.stat.mtime_ns != current_stat.mtime_ns
                or entry.stat.size != current_stat.size
            ):
                self._remove_locked(key)
                return None
            if self._is_hot_mtime(current_stat.mtime_ns, now_ns):
                return None
            self._entries.move_to_end(key)
            return entry

    def put(self, key: str, data: bytes, stat: FileStat, sha256: str, now_ns: int | None = None) -> None:
        if not self._config.enabled:
            return
        effective_now_ns = time.time_ns() if now_ns is None else now_ns
        if self._is_hot_mtime(stat.mtime_ns, effective_now_ns):
            with self._lock:
                self._remove_locked(key)
            return
        size = len(data)
        if size > self._config.max_entry_bytes or size > self._config.max_total_bytes:
            return
        entry = CacheEntry(data=data, stat=stat, sha256=sha256, size=size)
        with self._lock:
            if key in self._entries:
                self._remove_locked(key)
            while self._entries and (self._total_bytes + size) > self._config.max_total_bytes:
                evicted_key, evicted = self._entries.popitem(last=False)
                del evicted_key
                self._total_bytes -= evicted.size
            self._entries[key] = entry
            self._total_bytes += size

    def invalidate(self, key: str) -> None:
        with self._lock:
            self._remove_locked(key)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._total_bytes = 0

    def stats(self) -> tuple[int, int]:
        with self._lock:
            return self._total_bytes, len(self._entries)

    def _remove_locked(self, key: str) -> None:
        entry = self._entries.pop(key, None)
        if entry is not None:
            self._total_bytes = max(0, self._total_bytes - entry.size)


@dataclass(slots=True)
class _Flight(Generic[_T]):
    task: asyncio.Task[_T]
    waiters: int = 0


class SingleflightGroup:
    """Coalesces concurrent identical async reads while isolating per-waiter cancellations.

    Uses request-local short-lived helper tasks bound to active waiters: the underlying
    task is only cancelled if every joining waiter cancels before completion.
    """

    def __init__(self) -> None:
        self._flights: dict[Any, _Flight[Any]] = {}

    async def do(
        self,
        key: Any,
        factory: Callable[[], Awaitable[_T]],
    ) -> tuple[_T, bool]:
        flight = self._flights.get(key)
        coalesced = flight is not None
        if flight is None:
            # Request-local coalesced flight; lifecycle is strictly bounded by waiters.
            task = asyncio.create_task(factory(), name="file-io-singleflight")
            flight = _Flight(task=task, waiters=0)
            self._flights[key] = flight

            def _cleanup(_done_task: asyncio.Task[Any], flight_ref: _Flight[Any] = flight, k: Any = key) -> None:
                if self._flights.get(k) is flight_ref:
                    self._flights.pop(k, None)

            task.add_done_callback(_cleanup)

        flight.waiters += 1
        cancelled = False
        try:
            result = await asyncio.shield(flight.task)
            return result, coalesced
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            flight.waiters = max(0, flight.waiters - 1)
            if cancelled and flight.waiters == 0 and not flight.task.done():
                if self._flights.get(key) is flight:
                    self._flights.pop(key, None)
                flight.task.cancel()
                with suppress(BaseException):
                    await flight.task

    async def aclose(self) -> None:
        flights = list(self._flights.values())
        self._flights.clear()
        for flight in flights:
            if not flight.task.done():
                flight.task.cancel()
        for flight in flights:
            with suppress(BaseException):
                await flight.task
