"""Root-cause-first health evaluator and dedup rate limiter."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict

from agent_runtime.perf_monitor.perf_monitor_config import PerfThresholdsConfig
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfHealthState,
    PerfProbeSnapshot,
    ProcessResourceSnapshot,
)


class PerfHealthEvaluator:
    """Evaluates unified system health ordered by infrastructure root cause before symptoms."""

    def __init__(self, config: PerfThresholdsConfig) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._last_alerts: OrderedDict[str, float] = OrderedDict()

    def allow_alert(self, dedup_key: str | None, *, now_mono: float | None = None) -> bool:
        """Return True if an anomaly with dedup_key should pass alert throttling."""
        if not dedup_key or self._config.alert_dedup_window_seconds <= 0:
            return True
        now = time.perf_counter() if now_mono is None else now_mono
        with self._lock:
            last = self._last_alerts.get(dedup_key)
            if last is not None and (now - last) < self._config.alert_dedup_window_seconds:
                return False
            self._last_alerts[dedup_key] = now
            self._last_alerts.move_to_end(dedup_key)
            while len(self._last_alerts) > 1024:
                self._last_alerts.popitem(last=False)
            return True

    def evaluate(
        self,
        *,
        process: ProcessResourceSnapshot | None,
        probes: dict[str, PerfProbeSnapshot],
    ) -> tuple[PerfHealthState, str | None, tuple[str, ...]]:
        """Evaluate system state following priority: event_loop > process_resources > probes."""
        overloaded: list[tuple[str, str]] = []
        degraded: list[tuple[str, str]] = []

        el_probe = probes.get("event_loop")
        if el_probe is not None:
            if el_probe.health_state == PerfHealthState.OVERLOADED:
                overloaded.append(("event_loop_blocked", "; ".join(el_probe.health_reasons) or "event_loop_blocked"))
            elif el_probe.health_state == PerfHealthState.DEGRADED:
                degraded.append(("event_loop_slow", "; ".join(el_probe.health_reasons) or "event_loop_slow"))

        if process is not None and process.rss_bytes is not None:
            if process.rss_bytes >= self._config.rss_overloaded_bytes:
                overloaded.append(("process_memory_overloaded", f"rss_bytes={process.rss_bytes}"))
            elif process.rss_bytes >= self._config.rss_degraded_bytes:
                degraded.append(("process_memory_degraded", f"rss_bytes={process.rss_bytes}"))

        if process is not None and process.open_handles_or_fds is not None:
            if process.open_handles_or_fds >= self._config.handles_overloaded_count:
                overloaded.append(("process_handles_overloaded", f"handles={process.open_handles_or_fds}"))
            elif process.open_handles_or_fds >= self._config.handles_degraded_count:
                degraded.append(("process_handles_degraded", f"handles={process.open_handles_or_fds}"))

        if process is not None and process.thread_count >= self._config.threads_overloaded_count:
            overloaded.append(("process_threads_overloaded", f"threads={process.thread_count}"))
        elif process is not None and process.thread_count >= self._config.threads_degraded_count:
            degraded.append(("process_threads_degraded", f"threads={process.thread_count}"))

        for name in sorted(probes):
            if name == "event_loop":
                continue
            probe = probes[name]
            if probe.health_state == PerfHealthState.OVERLOADED:
                reason_text = "; ".join(probe.health_reasons) if probe.health_reasons else f"{name}_overloaded"
                overloaded.append((f"{name}_overloaded", f"{name}: {reason_text}"))
            elif probe.health_state == PerfHealthState.DEGRADED:
                reason_text = "; ".join(probe.health_reasons) if probe.health_reasons else f"{name}_degraded"
                degraded.append((f"{name}_degraded", f"{name}: {reason_text}"))

        if overloaded:
            reasons = tuple(r for _, r in overloaded + degraded)
            return PerfHealthState.OVERLOADED, overloaded[0][0], reasons
        if degraded:
            reasons = tuple(r for _, r in degraded)
            return PerfHealthState.DEGRADED, degraded[0][0], reasons
        return PerfHealthState.HEALTHY, None, ()
