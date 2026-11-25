"""Cooperative event-loop lag probe with optional host task accounting."""
from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from typing import Any, Protocol

from agent_runtime.perf_monitor.infrastructure.sharded_metrics import ShardedPerfMetrics
from agent_runtime.perf_monitor.perf_monitor_config import PerfThresholdsConfig
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfCategory,
    PerfHealthState,
    PerfProbeSnapshot,
    PerfSeverity,
)


class ProbeTaskRegistry(Protocol):
    def register_task(self, task: asyncio.Task[None], /, *, owner_type: str, owner_id: str,
                      task_class: str, diagnostic_context: dict[str, Any]) -> asyncio.Task[None]: ...

    def mark_progress(self, task: asyncio.Task[Any], /, *, diagnostic_context: dict[str, Any]) -> None: ...

    def cancel(self, task: asyncio.Task[Any], /, *, message: str, diagnostic_context: dict[str, Any]) -> bool: ...


class EventLoopPerfProbe:
    """Measures event loop wakeup drift and tracks asyncio task population safely."""

    def __init__(
        self,
        *,
        sample_interval_seconds: float,
        recent_window_seconds: int,
        thresholds: PerfThresholdsConfig,
        on_anomaly: Callable[[PerfAnomalyRecord], None] | None = None,
        task_registry: ProbeTaskRegistry | None = None,
    ) -> None:
        self._interval_s = float(sample_interval_seconds)
        self._recent_window_s = int(recent_window_seconds)
        self._thresholds = thresholds
        self._on_anomaly = on_anomaly
        self._registry = task_registry
        self._registry_error_total = 0
        self._metrics = ShardedPerfMetrics(recent_window_seconds=self._recent_window_s)
        self._lock = threading.Lock()
        self._task: asyncio.Task[None] | None = None
        self._last_lag_ms = 0.0
        self._max_lag_ms = 0.0
        self._slow_ticks = 0
        self._blocked_ticks = 0
        self._last_tick_mono: float | None = None
        self._last_slow_mono: float | None = None
        self._last_blocked_mono: float | None = None
        self._cached_task_count: int | None = None

    @property
    def probe_name(self) -> str:
        return "event_loop"

    def cached_task_count(self) -> int | None:
        with self._lock:
            return self._cached_task_count

    def start(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        with self._lock:
            if self._task is not None and not self._task.done():
                return
            self._cached_task_count = len(asyncio.all_tasks(loop))
            worker = self._run()
            try:
                task = loop.create_task(worker, name="perf-monitor-event-loop-probe")
            except Exception:
                worker.close()
                raise
            self._task = task
        if self._registry is not None:
            try:
                self._registry.register_task(
                    task, owner_type="perf_monitor", owner_id="event_loop", task_class="lag_probe",
                    diagnostic_context={"sample_interval_seconds": self._interval_s,
                                        "slow_ms": self._thresholds.event_loop_slow_ms,
                                        "blocked_ms": self._thresholds.event_loop_blocked_ms},
                )
            except Exception:
                self._registry_error()

    def request_stop(self) -> None:
        """Sync close may run off-loop: deliver cancellation on the task's owning loop."""
        with self._lock:
            task = self._task
        if task is not None and not task.done() and not task.get_loop().is_closed():
            task.get_loop().call_soon_threadsafe(self._cancel, task)

    def _cancel(self, task: asyncio.Task[None]) -> None:
        if task.done() or task.cancelling():
            return
        if self._registry is not None:
            try:
                self._registry.cancel(task, message="perf_monitor event loop probe stop",
                                      diagnostic_context={"component": "perf_monitor_event_loop_probe"})
            except Exception:
                self._registry_error()
        if not task.done() and not task.cancelling():
            task.cancel()

    async def astop(self) -> None:
        with self._lock:
            task = self._task
        if task is None:
            return
        if task.get_loop() is not asyncio.get_running_loop():
            self.request_stop()
            return
        self._cancel(task)
        # gather consumes child cancellation/errors but does not swallow the caller's cancellation.
        await asyncio.gather(task, return_exceptions=True)
        with self._lock:
            if self._task is task:
                self._task = None

    def _registry_error(self) -> None:
        with self._lock:
            self._registry_error_total += 1

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        expected = time.perf_counter() + self._interval_s
        while True:
            await asyncio.sleep(self._interval_s)
            now = time.perf_counter()
            lag_ms = max(0.0, (now - expected) * 1000.0)
            expected = now + self._interval_s
            self._metrics.observe_latency("event_loop_lag_ms", lag_ms)
            task_count = len(asyncio.all_tasks(loop))

            anomaly: PerfAnomalyRecord | None = None
            with self._lock:
                self._last_lag_ms = lag_ms
                if lag_ms > self._max_lag_ms:
                    self._max_lag_ms = lag_ms
                self._last_tick_mono = now
                self._cached_task_count = task_count
                if lag_ms >= self._thresholds.event_loop_blocked_ms:
                    self._blocked_ticks += 1
                    self._last_blocked_mono = now
                    anomaly = PerfAnomalyRecord(
                        category=PerfCategory.EVENT_LOOP,
                        name="event_loop.blocked",
                        severity=PerfSeverity.ERROR,
                        duration_ms=round(lag_ms, 3),
                        message=f"Event loop blocked for {lag_ms:.1f}ms",
                        context={"asyncio_task_count": task_count},
                        timestamp=time.time(),
                        dedup_key="event_loop.blocked",
                    )
                elif lag_ms >= self._thresholds.event_loop_slow_ms:
                    self._slow_ticks += 1
                    self._last_slow_mono = now
                    anomaly = PerfAnomalyRecord(
                        category=PerfCategory.EVENT_LOOP,
                        name="event_loop.slow",
                        severity=PerfSeverity.WARNING,
                        duration_ms=round(lag_ms, 3),
                        message=f"Event loop lag reached {lag_ms:.1f}ms",
                        context={"asyncio_task_count": task_count},
                        timestamp=time.time(),
                        dedup_key="event_loop.slow",
                    )

            if self._registry is not None:
                task = asyncio.current_task()
                if task is not None:
                    try:
                        self._registry.mark_progress(task, diagnostic_context={
                            "last_lag_ms": round(lag_ms, 2), "slow_ticks": self._slow_ticks,
                            "blocked_ticks": self._blocked_ticks,
                        })
                    except Exception:
                        self._registry_error()
            if anomaly is not None and self._on_anomaly is not None:
                try:
                    self._on_anomaly(anomaly)
                except Exception:
                    pass

    def collect_snapshot(self) -> PerfProbeSnapshot:
        now = time.perf_counter()
        recent = self._metrics.summarize_recent("event_loop_lag_ms")
        cumulative = self._metrics.summarize_cumulative("event_loop_lag_ms")
        with self._lock:
            running = self._task is not None and not self._task.done()
            last_lag = self._last_lag_ms
            max_lag = self._max_lag_ms
            slow_ticks = self._slow_ticks
            blocked_ticks = self._blocked_ticks
            last_slow = self._last_slow_mono
            last_blocked = self._last_blocked_mono
            task_count = self._cached_task_count
            registry_errors = self._registry_error_total

        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if last_blocked is not None and (now - last_blocked) <= self._recent_window_s:
            state = PerfHealthState.OVERLOADED
            reasons.append(f"blocked_recently(max_ms={max_lag:.1f})")
        elif last_slow is not None and (now - last_slow) <= self._recent_window_s:
            state = PerfHealthState.DEGRADED
            reasons.append(f"slow_recently(last_ms={last_lag:.1f})")

        gauges: dict[str, float | int] = {
            "last_lag_ms": round(last_lag, 3),
            "max_lag_ms": round(max_lag, 3),
            "slow_ticks": slow_ticks,
            "blocked_ticks": blocked_ticks,
            "monitor_running": 1 if running else 0,
            "registry_error_total": registry_errors,
        }
        if task_count is not None:
            gauges["asyncio_task_count"] = task_count

        return PerfProbeSnapshot(
            name=self.probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={
                "recent_lag_ms": recent,
                "cumulative_lag_ms": cumulative,
            },
            gauges=gauges,
            stuck_operations=(),
            timestamp=time.time(),
        )
