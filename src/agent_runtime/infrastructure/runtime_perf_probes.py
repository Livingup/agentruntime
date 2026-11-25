"""Application-level read-only performance probes, with no dependency on business modules."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
import threading
import time
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import blocking_scheduler_health_snapshot
from agent_runtime.perf_monitor import (
    PerfHealthState,
    PerfLatencySummary,
    PerfProbeSnapshot,
    PerfStuckOperation,
)

_MAX_POOL_DETAIL_ENTRIES = 16
_MAX_STUCK_OPERATION_ENTRIES = 16
_MAX_CONGESTED_STREAM_ENTRIES = 10


def _coerce_int(value: Any, default: int = 0) -> int:
    try:
        return int(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def _coerce_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def _aggregate_latency_entries(entries: Iterable[Mapping[str, Any]]) -> PerfLatencySummary:
    """Aggregate one or more `{sample_count, p50_ms, p95_ms, max_ms}` mappings."""
    total_count = 0
    weighted_p50 = 0.0
    weighted_p95 = 0.0
    weighted_p99 = 0.0
    max_ms = 0.0

    for entry in entries:
        count = max(0, _coerce_int(entry.get("sample_count"), _coerce_int(entry.get("count"), 0)))
        if count <= 0:
            continue
        p50 = _coerce_float(entry.get("p50_ms"))
        p95 = _coerce_float(entry.get("p95_ms"))
        p99 = _coerce_float(entry.get("p99_ms"), p95)
        entry_max = _coerce_float(entry.get("max_ms"))

        total_count += count
        weighted_p50 += p50 * count
        weighted_p95 += p95 * count
        weighted_p99 += p99 * count
        if entry_max > max_ms:
            max_ms = entry_max

    if total_count <= 0:
        return PerfLatencySummary(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, max_ms=0.0)

    return PerfLatencySummary(
        count=total_count,
        p50_ms=round(weighted_p50 / total_count, 3),
        p95_ms=round(weighted_p95 / total_count, 3),
        p99_ms=round(weighted_p99 / total_count, 3),
        max_ms=round(max_ms, 3),
    )


class ResourceStagesPerfProbe:
    probe_name = 'resource_stages'

    def __init__(self, source: Callable[[], Mapping[str, Any]]) -> None:
        self._source = source

    def collect_snapshot(self) -> PerfProbeSnapshot:
        raw = self._source()
        available = raw.get('available') is True
        stages = raw.get('stages', {})
        return PerfProbeSnapshot(
            name=self.probe_name, timestamp=time.time(),
            health_state=PerfHealthState.HEALTHY if available else PerfHealthState.DEGRADED,
            health_reasons=() if available else ('resource_stage_sampling_unavailable',),
            stage_latencies={k: PerfLatencySummary(**v['latency_ms']) for k, v in stages.items()},
            gauges={f'{k}.{field}': v[field] for k, v in stages.items()
                    for field in ('active', 'peak', 'finished', 'cancelled', 'timed_out', 'failed')},
            details={k: raw[k] for k in ('available', 'window_seconds', 'sample_limit', 'terminal_capacity') if k in raw},
        )


class BlockingPoolPerfProbe:
    """Read-only PerfProbe projecting BlockingPool scheduler watermarks into PerfHub."""

    def __init__(
        self,
        *,
        snapshot_provider: Callable[[], Mapping[str, Any]] | None = None,
        probe_name: str = "blocking_pool",
    ) -> None:
        self._snapshot_provider = snapshot_provider or blocking_scheduler_health_snapshot
        self._probe_name = probe_name
        self._lock = threading.Lock()
        self._prev_rejected: int = 0
        self._prev_overloaded: int = 0
        self._prev_admission_timeouts: int = 0

    @property
    def probe_name(self) -> str:
        return self._probe_name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        """Sample blocking pool telemetry cleanly in O(pools + bounded stuck ops)."""
        raw = self._snapshot_provider() or {}
        raw_pools = raw.get("pools")
        pools: Mapping[str, Mapping[str, Any]] = raw_pools if isinstance(raw_pools, Mapping) else {}

        total_pending = 0
        total_active = 0
        total_waiting = 0
        total_rejected = 0
        total_overloaded = 0
        total_admission_timeouts = 0
        saturated_pools: list[str] = []
        queue_wait_entries: list[Mapping[str, Any]] = []
        exec_duration_entries: list[Mapping[str, Any]] = []
        admission_wait_entries: list[Mapping[str, Any]] = []
        pool_summaries: list[tuple[int, str, dict[str, int]]] = []

        for pool_name, stats in sorted(pools.items()):
            if not isinstance(stats, Mapping):
                continue
            pending = max(0, _coerce_int(stats.get("pending")))
            active = max(0, _coerce_int(stats.get("active")))
            waiting = max(0, _coerce_int(stats.get("waiting")))
            rejected = max(0, _coerce_int(stats.get("rejected")))
            overloaded = max(0, _coerce_int(stats.get("overloaded")))
            admission_timeouts = max(0, _coerce_int(stats.get("admission_timeouts")))
            max_waiters = stats.get("max_waiters")
            max_pending = stats.get("max_pending")

            total_pending += pending
            total_active += active
            total_waiting += waiting
            total_rejected += rejected
            total_overloaded += overloaded
            total_admission_timeouts += admission_timeouts

            if max_waiters is not None and _coerce_int(max_waiters) > 0 and waiting >= _coerce_int(max_waiters):
                saturated_pools.append(f"{pool_name}:waiters({waiting}/{_coerce_int(max_waiters)})")
            if max_pending is not None and _coerce_int(max_pending) > 0 and pending >= _coerce_int(max_pending):
                saturated_pools.append(f"{pool_name}:pending({pending}/{_coerce_int(max_pending)})")

            for bucket_name, target in (
                ("queue_wait_ms", queue_wait_entries),
                ("exec_duration_ms", exec_duration_entries),
                ("admission_wait_ms", admission_wait_entries),
            ):
                metric = stats.get(bucket_name)
                if isinstance(metric, Mapping):
                    target.append(metric)

            pool_summaries.append(
                (
                    pending + active + waiting,
                    str(pool_name),
                    {
                        "active": active,
                        "pending": pending,
                        "waiting": waiting,
                        "rejected": rejected,
                        "overloaded": overloaded,
                        "admission_timeouts": admission_timeouts,
                    },
                )
            )

        with self._lock:
            delta_rejected = max(0, total_rejected - self._prev_rejected)
            delta_overloaded = max(0, total_overloaded - self._prev_overloaded)
            delta_admission_timeouts = max(0, total_admission_timeouts - self._prev_admission_timeouts)
            self._prev_rejected = total_rejected
            self._prev_overloaded = total_overloaded
            self._prev_admission_timeouts = total_admission_timeouts

        raw_stuck = raw.get("stuck_or_slow_in_flight") or ()
        stuck_candidates = [item for item in raw_stuck if isinstance(item, Mapping)]
        def elapsed(item: Mapping[str, Any]) -> float:
            return _coerce_float(item.get('phase_elapsed_ms', item.get('elapsed_ms')))

        stuck_candidates.sort(key=elapsed, reverse=True)
        stuck_ops = tuple(
            PerfStuckOperation(
                op_id=str(item.get("blocking_call_id") or ""),
                probe_name=self._probe_name,
                operation=str(item.get("operation") or "blocking"),
                phase=str(item.get("phase") or "running"),
                elapsed_ms=round(elapsed(item), 3),
                worker_thread=item.get("worker_thread_name"),
                target_hint=str(item.get('pool') or item.get('pool_name') or ''),
                caller_id=str(item.get("caller") or ""),
            )
            for item in stuck_candidates[:_MAX_STUCK_OPERATION_ENTRIES]
        )

        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if (
            delta_overloaded > 0
            or delta_rejected > 0
            or delta_admission_timeouts > 0
            or saturated_pools
            or len(stuck_ops) >= 3
        ):
            state = PerfHealthState.OVERLOADED
            if delta_overloaded > 0:
                reasons.append(f"overloaded_delta={delta_overloaded}")
            if delta_rejected > 0:
                reasons.append(f"rejected_delta={delta_rejected}")
            if delta_admission_timeouts > 0:
                reasons.append(f"admission_timeouts_delta={delta_admission_timeouts}")
            if saturated_pools:
                reasons.append(f"saturated={','.join(saturated_pools[:4])}")
            if len(stuck_ops) >= 3:
                reasons.append(f"stuck_ops={len(stuck_ops)}")
        elif stuck_ops or total_waiting > 0:
            state = PerfHealthState.DEGRADED
            if stuck_ops:
                reasons.append(f"stuck_ops={len(stuck_ops)}")
            if total_waiting > 0:
                reasons.append(f"waiting={total_waiting}")

        pool_summaries.sort(key=lambda item: (-item[0], item[1]))
        bounded_pools = {name: summary for _, name, summary in pool_summaries[:_MAX_POOL_DETAIL_ENTRIES]}

        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={
                "queue_wait_ms": _aggregate_latency_entries(queue_wait_entries),
                "exec_duration_ms": _aggregate_latency_entries(exec_duration_entries),
                "admission_wait_ms": _aggregate_latency_entries(admission_wait_entries),
            },
            gauges={
                "active_calls_count": max(0, _coerce_int(raw.get("active_calls_count"), total_active)),
                "pending_total": total_pending,
                "active_total": total_active,
                "waiting_total": total_waiting,
                "rejected_delta": delta_rejected,
                "overloaded_delta": delta_overloaded,
                "admission_timeouts_delta": delta_admission_timeouts,
                "rejected_total": total_rejected,
                "overloaded_total": total_overloaded,
                "admission_timeouts_total": total_admission_timeouts,
            },
            stuck_operations=stuck_ops,
            details={
                "pools": bounded_pools,
                "recent_slow_count": len(raw.get("recent_slow_blocking_calls") or ()),
            },
            timestamp=time.time(),
        )


class EventHubPerfProbe:
    """Read-only PerfProbe projecting SSE EventHub queue backpressure into PerfHub."""

    def __init__(
        self,
        *,
        snapshot_provider: Callable[[], Mapping[str, Any]],
        probe_name: str = "event_hub",
        queue_degraded_ratio: float = 0.75,
    ) -> None:
        self._snapshot_provider = snapshot_provider
        self._probe_name = probe_name
        self._queue_degraded_ratio = float(queue_degraded_ratio)
        self._lock = threading.Lock()
        self._prev_overflow_disconnects: int = 0

    @property
    def probe_name(self) -> str:
        return self._probe_name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        """Sample SSE EventHub watermarks without touching subscriber locks directly."""
        raw = self._snapshot_provider() or {}
        active_streams = max(0, _coerce_int(raw.get("active_stream_count")))
        total_subscribers = max(0, _coerce_int(raw.get("total_subscribers")))
        max_queue_size = max(0, _coerce_int(raw.get("max_subscriber_queue_size")))
        queue_capacity = max(0, _coerce_int(raw.get("subscriber_queue_capacity")))
        overflow_disconnects = max(0, _coerce_int(raw.get("overflow_disconnect_count")))
        congested_raw = raw.get("congested_streams") or ()
        congested = [dict(item) for item in congested_raw[:_MAX_CONGESTED_STREAM_ENTRIES] if isinstance(item, Mapping)]

        with self._lock:
            delta_overflow = max(0, overflow_disconnects - self._prev_overflow_disconnects)
            self._prev_overflow_disconnects = overflow_disconnects

        raw_latency = raw.get("publish_to_yield_ms")
        latency_entries: list[Mapping[str, Any]] = []
        if isinstance(raw_latency, Mapping):
            if "sample_count" in raw_latency or "count" in raw_latency:
                latency_entries.append(raw_latency)
            else:
                for value in raw_latency.values():
                    if isinstance(value, Mapping):
                        latency_entries.append(value)

        queue_ratio = (max_queue_size / queue_capacity) if queue_capacity > 0 else 0.0
        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if delta_overflow > 0 or (queue_capacity > 0 and max_queue_size >= queue_capacity):
            state = PerfHealthState.OVERLOADED
            if delta_overflow > 0:
                reasons.append(f"overflow_disconnect_delta={delta_overflow}")
            if queue_capacity > 0 and max_queue_size >= queue_capacity:
                reasons.append(f"subscriber_queue_full({max_queue_size}/{queue_capacity})")
        elif queue_ratio >= self._queue_degraded_ratio or len(congested) > 0:
            state = PerfHealthState.DEGRADED
            if queue_ratio >= self._queue_degraded_ratio:
                reasons.append(f"queue_fill_ratio={queue_ratio:.2f}")
            if congested:
                reasons.append(f"congested_streams={len(congested)}")

        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={
                "publish_to_yield_ms": _aggregate_latency_entries(latency_entries),
            },
            gauges={
                "active_stream_count": active_streams,
                "total_subscribers": total_subscribers,
                "max_subscriber_queue_size": max_queue_size,
                "subscriber_queue_capacity": queue_capacity,
                "overflow_disconnect_delta": delta_overflow,
                "overflow_disconnect_count": overflow_disconnects,
                "congested_streams_count": len(congested),
            },
            stuck_operations=(),
            details={"congested_streams": congested},
            timestamp=time.time(),
        )
