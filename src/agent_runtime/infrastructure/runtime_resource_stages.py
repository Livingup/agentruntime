"""Host resource boundary timers. No business objects, I/O, callbacks, threads or PerfHub imports."""
from __future__ import annotations

import asyncio
import math
import threading
from collections import deque
from concurrent.futures import CancelledError as FutureCancelled
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from time import perf_counter_ns as _now_ns  # QPC on Windows, including Python 3.11
from typing import Iterator


class ResourceStage(Enum):
    PATH_WAIT = 'workspace.path_wait'
    VISIBILITY_WAIT = 'workspace.visibility_wait'
    WRITE_WORK = 'workspace.write_work'
    REST_PREPARE = 'workspace.rest_save_prepare'
    REST_WRITE = 'workspace.rest_save_work'
    PROVIDER_ADMISSION = 'provider.admission'
    TERMINAL_SELECT = 'terminal.selection_wait'
    TERMINAL_JOIN = 'terminal.same_start_wait'
    TERMINAL_LAUNCH = 'terminal.launch'
    TERMINAL_READY = 'terminal.ready_wait'
    PG_CONNECT = 'postgres.connect'
    PG_SESSION = 'postgres.connection_use'
    # LASP 受管客户端（R7·P13）：仅用于 _timed_lock 等锁计时与锁外阶段计时，零业务正文
    LASP_STATE_LOCK_WAIT = 'lasp.state_lock_wait'
    LASP_SEND_LOCK_WAIT = 'lasp.send_lock_wait'
    LASP_PERSIST_WRITE = 'lasp.persist_write'
    LASP_UPLINK_FLUSH = 'lasp.uplink_flush'


_CAPACITY = 256
_WINDOW_NS = 60_000_000_000


@dataclass(slots=True)
class _Stage:
    lock: threading.Lock = field(default_factory=threading.Lock)
    active: int = 0
    peak: int = 0
    finished: int = 0
    failed: int = 0
    cancelled: int = 0
    timed_out: int = 0
    samples: deque[tuple[int, int]] = field(default_factory=lambda: deque(maxlen=_CAPACITY))

    def snapshot(self, now: int) -> dict:
        with self.lock:
            result = dict(active=self.active, peak=self.peak, finished=self.finished, failed=self.failed,
                          cancelled=self.cancelled, timed_out=self.timed_out)
            samples = tuple(self.samples)
        values = sorted(ns for end, ns in samples if end >= now - _WINDOW_NS)
        def ms(q: float) -> float:
            return round(values[math.ceil(q * len(values)) - 1] / 1_000_000, 3) if values else 0.0
        result['latency_ms'] = dict(count=len(values), p50_ms=ms(.50), p95_ms=ms(.95), p99_ms=ms(.99), max_ms=ms(1.0))
        return result


class _Outcome:
    __slots__ = ('timed_out',)

    def __init__(self) -> None:
        self.timed_out = False


_binding_lock = threading.Lock()
_current: dict[ResourceStage, _Stage] | None = None
_subscribers = 0


class ResourceStageSubscription:
    """Overlapping hosts share one process measurement, counted once per operation."""

    def __init__(self) -> None:
        global _current, _subscribers
        with _binding_lock:
            if _current is None:
                _current = {stage: _Stage() for stage in ResourceStage}
            self._stages = _current
            _subscribers += 1

    def detach(self) -> None:
        global _current, _subscribers
        with _binding_lock:
            if self._stages is not None:
                self._stages = None
                _subscribers -= 1
                if not _subscribers:
                    _current = None  # pending spans finish on the old generation only

    def snapshot(self) -> dict:
        stages = self._stages
        if stages is None:
            return {'available': False}
        now = _now_ns()
        return {'available': True, 'window_seconds': _WINDOW_NS // 1_000_000_000, 'sample_limit': _CAPACITY,
                'stages': {key.value: bucket.snapshot(now) for key, bucket in stages.items()}}


@contextmanager
def observe_stage(stage: ResourceStage, *, enabled: bool = True) -> Iterator[_Outcome | None]:
    """Only the caller's stage body may raise to its caller; never serialize across the body."""
    stages = _current if enabled else None
    if stages is None:
        yield None
        return
    try:
        bucket = stages[stage]  # closed label set; unknown labels never allocate
        outcome = _Outcome()
        start = _now_ns()
        with bucket.lock:
            bucket.active += 1
            bucket.peak = max(bucket.peak, bucket.active)
    except Exception:
        yield None
        return
    result = 'ok'
    try:
        yield outcome
    except (asyncio.CancelledError, FutureCancelled):
        result = 'cancelled'
        raise
    except TimeoutError:
        result = 'timed_out'
        raise
    except BaseException:
        result = 'failed'
        raise
    finally:
        try:
            with bucket.lock:
                bucket.active -= 1
                bucket.finished += 1
                if outcome.timed_out or result == 'timed_out':
                    bucket.timed_out += 1
                elif result == 'cancelled':
                    bucket.cancelled += 1
                elif result == 'failed':
                    bucket.failed += 1
                end = _now_ns()
                bucket.samples.append((end, max(0, end - start)))
        except Exception:
            pass  # dropping a measurement cannot alter business/cancellation semantics
