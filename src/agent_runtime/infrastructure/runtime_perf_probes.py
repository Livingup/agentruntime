"""Application-level read-only performance probes, with no dependency on business modules."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
import threading
import time
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import blocking_scheduler_health_snapshot
from agent_runtime.infrastructure.runtime_resource_stages import (
    LASP_ACK_SKIPS, LASP_CONNECTION_STATES, LASP_DESKTOP_ACTIONS, LASP_DESKTOP_OUTCOMES,
    LASP_FRAME_BUCKETS, LASP_HUB_DISPATCH_STATES, LASP_HUB_FRAME_BUCKETS, LASP_HUB_RPC_OUTCOMES,
    ResourceStage,
)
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
        sizes = {}
        for stage in (ResourceStage.LASP_WAL_ENCODE, ResourceStage.LASP_METADATA_ENCODE):
            key = stage.value
            if key in stages:
                item = stages[key]
                for field in ('encoded_bytes_total', 'encoded_outputs_total'):
                    sizes[f'{key}.{field}'] = item.get(field, 0)
                for field in ('count', 'p50_bytes', 'p95_bytes', 'p99_bytes', 'max_bytes'):
                    sizes[f'{key}.size.{field}'] = item.get('encoded_size', {}).get(field, 0)
        return PerfProbeSnapshot(
            name=self.probe_name, timestamp=time.time(),
            health_state=PerfHealthState.HEALTHY if available else PerfHealthState.DEGRADED,
            health_reasons=() if available else ('resource_stage_sampling_unavailable',),
            stage_latencies={k: PerfLatencySummary(**v['latency_ms']) for k, v in stages.items()},
            gauges=sizes | {f'{k}.{field}': v[field] for k, v in stages.items()
                    for field in ('active', 'peak', 'finished', 'cancelled', 'timed_out', 'failed')},
            details={k: raw[k] for k in ('available', 'window_seconds', 'sample_limit', 'terminal_capacity', 'mcp_capacity') if k in raw},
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


def _http_stats_to_latency_summary(stats: Mapping[str, Any]) -> PerfLatencySummary:
    """Convert RuntimeNetworkMonitor bucket stats into PerfLatencySummary."""
    count = max(0, _coerce_int(stats.get("requests")))
    if count <= 0:
        return PerfLatencySummary(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, max_ms=0.0)
    max_ms = max(0.0, _coerce_float(stats.get("max_ms")))
    p50_raw = stats.get("p50_upper_bound_ms")
    p95_raw = stats.get("p95_upper_bound_ms")
    p50_ms = max_ms if p50_raw is None else max(0.0, _coerce_float(p50_raw))
    p95_ms = max_ms if p95_raw is None else max(0.0, _coerce_float(p95_raw))
    return PerfLatencySummary(
        count=count,
        p50_ms=round(p50_ms, 3),
        p95_ms=round(p95_ms, 3),
        p99_ms=round(p95_ms, 3),
        max_ms=round(max_ms, 3),
    )


class HttpNetworkPerfProbe:
    """Read-only PerfProbe projecting inbound HTTP network metrics into PerfHub.

    Only consumes aggregated low-cardinality snapshots; never imports
    ``runtime_network_monitor`` or emits URLs, routes, headers, or bodies.
    """

    def __init__(
        self,
        *,
        snapshot_provider: Callable[[], Mapping[str, Any]],
        probe_name: str = "http_network",
    ) -> None:
        self._snapshot_provider = snapshot_provider
        self._probe_name = probe_name
        self._lock = threading.Lock()
        self._prev_completed = 0
        self._prev_slow = 0
        self._prev_errors = 0
        self._prev_cancelled = 0

    @property
    def probe_name(self) -> str:
        return self._probe_name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        raw = self._snapshot_provider() or {}
        if not isinstance(raw, Mapping):
            raw = {}
        http_raw = raw.get("http") if isinstance(raw.get("http"), Mapping) else {}
        recent = http_raw.get("recent") if isinstance(http_raw.get("recent"), Mapping) else {}
        lifetime = http_raw.get("lifetime") if isinstance(http_raw.get("lifetime"), Mapping) else {}

        active_http = max(0, _coerce_int(raw.get("active_http_requests")))
        active_sse = max(0, _coerce_int(raw.get("active_sse_connections")))
        total_http = max(0, _coerce_int(raw.get("total_http_requests")))
        completed_http = max(0, _coerce_int(raw.get("completed_http_requests"), _coerce_int(lifetime.get("requests"))))
        cancelled_http = max(0, _coerce_int(raw.get("cancelled_http_requests")))
        slow_http = max(0, _coerce_int(raw.get("slow_http_requests"), _coerce_int(lifetime.get("slow"))))
        error_http = max(0, _coerce_int(raw.get("error_http_requests"), _coerce_int(lifetime.get("errors"))))
        suppressed_auth = max(0, _coerce_int(raw.get("suppressed_auth_failure_records")))

        recent_requests = max(0, _coerce_int(recent.get("requests")))
        recent_slow = max(0, _coerce_int(raw.get("recent_slow_http_requests"), _coerce_int(recent.get("slow"))))
        recent_errors = max(0, _coerce_int(raw.get("recent_error_http_requests"), _coerce_int(recent.get("errors"))))
        window_seconds = max(
            1,
            _coerce_int(raw.get("http_metrics_window_seconds"), _coerce_int(http_raw.get("window_seconds"), 60)),
        )
        recent_mean_ms = round(max(0.0, _coerce_float(recent.get("mean_ms"))), 3)

        with self._lock:
            completed_delta = max(0, completed_http - self._prev_completed)
            slow_delta = max(0, slow_http - self._prev_slow)
            error_delta = max(0, error_http - self._prev_errors)
            cancelled_delta = max(0, cancelled_http - self._prev_cancelled)
            self._prev_completed = completed_http
            self._prev_slow = slow_http
            self._prev_errors = error_http
            self._prev_cancelled = cancelled_http

        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if (
            slow_delta >= 10
            or (recent_requests >= 20 and recent_slow / recent_requests >= 0.25)
            or active_http >= 64
        ):
            state = PerfHealthState.OVERLOADED
            if slow_delta >= 10:
                reasons.append(f"slow_http_delta={slow_delta}")
            if recent_requests >= 20 and recent_slow / recent_requests >= 0.25:
                reasons.append(f"recent_slow_ratio={recent_slow / recent_requests:.2f}")
            if active_http >= 64:
                reasons.append(f"active_http={active_http}")
        elif (
            slow_delta > 0
            or recent_slow >= 3
            or (recent_requests >= 20 and recent_errors / recent_requests >= 0.5)
        ):
            state = PerfHealthState.DEGRADED
            if slow_delta > 0:
                reasons.append(f"slow_http_delta={slow_delta}")
            if recent_slow >= 3:
                reasons.append(f"recent_slow_http={recent_slow}")
            if recent_requests >= 20 and recent_errors / recent_requests >= 0.5:
                reasons.append(f"recent_error_ratio={recent_errors / recent_requests:.2f}")

        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={
                "response_headers_recent_ms": _http_stats_to_latency_summary(recent),
                "response_headers_lifetime_ms": _http_stats_to_latency_summary(lifetime),
            },
            gauges={
                "active_http_requests": active_http,
                "active_sse_connections": active_sse,
                "total_http_requests": total_http,
                "completed_http_requests": completed_http,
                "cancelled_http_requests": cancelled_http,
                "slow_http_requests": slow_http,
                "error_http_requests": error_http,
                "recent_requests": recent_requests,
                "recent_slow_http_requests": recent_slow,
                "recent_error_http_requests": recent_errors,
                "recent_mean_ms": recent_mean_ms,
                "completed_delta": completed_delta,
                "slow_delta": slow_delta,
                "error_delta": error_delta,
                "cancelled_delta": cancelled_delta,
                "suppressed_auth_failure_records": suppressed_auth,
            },
            stuck_operations=(),
            details={
                "window_seconds": window_seconds,
                "phase": "response.headers",
                "population": "all_observed_http_results",
                "recent_requests": recent_requests,
                "recent_slow": recent_slow,
                "recent_errors": recent_errors,
                "slow_delta": slow_delta,
                "error_delta": error_delta,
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


class LaspClientPerfProbe:
    """LASP 受管客户端旁路探针：只消费 ``LaspClient.perf_snapshot()`` 的低基数快照，不 import ``lasp_client``。

    快照键全部为数值型聚合计数 / 水位（零 instance_id、client_id、workspace_path 与业务正文）；
    ``*_delta`` 为相邻两次采样的增量；``details`` 只保留固定键。
    """

    _GAUGE_KEYS = (
        "buffered_events_total",
        "buffered_events_bytes",
        "buffered_events_peak_per_instance",
        "buffered_events_spilled_total",
        "spilled_instance_count",
        "wal_compactions_total",
        "wal_pending_records",
        "inbound_inflight_current",
        "inbound_inflight_peak",
        "inbound_inflight_max",
        "uplink_queue_depth",
        "uplink_queue_maxsize",
        "uplink_dropped_total",
        "uplink_send_failures_total",
        "replay_events_total",
        "reconnect_total",
        "managed_session_count",
        "connected",
        "desktop_command_inflight",
        *("desktop_commands_total." + a for a in LASP_DESKTOP_ACTIONS),
        *("desktop_command_outcomes." + o for o in LASP_DESKTOP_OUTCOMES),
    )
    _P16_KEYS = (
        'unacked_events_count', 'unacked_events_bytes', 'unacked_known_bytes', 'unacked_streams',
        'unacked_bytes_known_streams', 'unacked_age_known_streams', 'unacked_oldest_age_ms',
        'unacked_oldest_known_age_ms', 'admission_accepted_total', 'admission_backpressured_total',
        'admission_rejected_total', 'send_deferred_offline_total', 'send_deferred_catchup_total',
        'head_refresh_errors_total', 'ws_send_failures_total',
        *('frames_received.' + v for v in LASP_FRAME_BUCKETS),
        *('connection_state.' + v for v in LASP_CONNECTION_STATES),
        *(s + '_skipped.' + r for s in ('ack', 'cursor') for r in LASP_ACK_SKIPS),
        *(s + '_' + m for s in ('ack', 'cursor') for m in (
            'advances_total', 'events_covered_total', 'lag_valid_total', 'lag_unavailable.clock',
            'lag_unavailable.head', 'lag_unavailable.timestamp')),
    )
    # 累计计数器 → 对应的增量 gauge 名（相邻两次采样之差，单调计数回绕时按 0 处理）
    _DELTA_KEYS = {
        "buffered_events_spilled_total": "buffered_events_spilled_delta",
        "wal_compactions_total": "wal_compactions_delta",
        "uplink_dropped_total": "uplink_dropped_delta",
        "uplink_send_failures_total": "uplink_send_failures_delta",
        "replay_events_total": "replay_events_delta",
        "desktop_command_outcomes.timeout": "desktop_command_timeout_delta",
        "desktop_command_outcomes.expired": "desktop_command_expired_delta",
        "desktop_command_outcomes.busy": "desktop_command_busy_delta",
    }
    _DETAIL_KEYS = (
        "buffered_events_total",
        "buffered_events_bytes",
        "buffered_events_peak_per_instance",
        "spilled_instance_count",
        "wal_pending_records",
        "inbound_inflight_current",
        "inbound_inflight_peak",
        "inbound_inflight_max",
        "uplink_queue_depth",
        "uplink_queue_maxsize",
        "managed_session_count",
        "connected",
        "desktop_command_inflight",
        *("desktop_commands_total." + a for a in LASP_DESKTOP_ACTIONS),
        *("desktop_command_outcomes." + o for o in LASP_DESKTOP_OUTCOMES),
    )
    _DROPPED_OVERLOAD_THRESHOLD = 50
    _QUEUE_DEGRADED_RATIO = 0.75
    _INBOUND_DEGRADED_RATIO = 0.8

    def __init__(
        self,
        snapshot_provider: Callable[[], Mapping[str, Any]],
        *,
        probe_name: str = "lasp_client",
    ) -> None:
        self._snapshot_provider = snapshot_provider
        self._probe_name = probe_name
        self._lock = threading.Lock()
        self._prev: dict[str, int] = {}

    @property
    def probe_name(self) -> str:
        return self._probe_name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        raw = self._snapshot_provider() or {}
        if not isinstance(raw, Mapping):
            raw = {}
        gauges = {key: max(0, _coerce_int(raw.get(key))) for key in self._GAUGE_KEYS}
        # Optional, unknown or partially covered gauges are absent, never fabricated zero.
        if 'unacked_streams' in raw:
            optional = ('unacked_oldest_age_ms', 'unacked_oldest_known_age_ms', 'unacked_events_bytes')
            gauges.update({k: max(0, _coerce_int(raw.get(k))) for k in self._P16_KEYS
                           if k not in optional or k in raw})
        with self._lock:
            deltas = {}
            for key, delta_name in self._DELTA_KEYS.items():
                total = gauges[key]
                deltas[delta_name] = max(0, total - self._prev.get(key, 0))
                self._prev[key] = total

        uplink_max = gauges["uplink_queue_maxsize"]
        uplink_ratio = (gauges["uplink_queue_depth"] / uplink_max) if uplink_max > 0 else 0.0
        inbound_max = gauges["inbound_inflight_max"]
        inbound_ratio = (gauges["inbound_inflight_current"] / inbound_max) if inbound_max > 0 else 0.0
        uplink_full = uplink_max > 0 and gauges["uplink_queue_depth"] >= uplink_max
        inbound_full = inbound_max > 0 and gauges["inbound_inflight_current"] >= inbound_max
        dropped_overload = gauges["uplink_dropped_total"] >= self._DROPPED_OVERLOAD_THRESHOLD

        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if dropped_overload or uplink_full or inbound_full:
            state = PerfHealthState.OVERLOADED
            if dropped_overload:
                reasons.append(f"uplink_dropped_total={gauges['uplink_dropped_total']}")
            if uplink_full:
                reasons.append(f"uplink_queue_full({gauges['uplink_queue_depth']}/{uplink_max})")
            if inbound_full:
                reasons.append(f"inbound_inflight_full({gauges['inbound_inflight_current']}/{inbound_max})")
        elif (
            deltas["uplink_dropped_delta"] > 0
            or deltas["uplink_send_failures_delta"] > 0
            or deltas["buffered_events_spilled_delta"] > 0
            or deltas["desktop_command_timeout_delta"] > 0
            or deltas["desktop_command_expired_delta"] > 0
            or deltas["desktop_command_busy_delta"] > 0
            or uplink_ratio >= self._QUEUE_DEGRADED_RATIO
            or inbound_ratio >= self._INBOUND_DEGRADED_RATIO
        ):
            state = PerfHealthState.DEGRADED
            if deltas["uplink_dropped_delta"] > 0:
                reasons.append(f"uplink_dropped_delta={deltas['uplink_dropped_delta']}")
            if deltas["uplink_send_failures_delta"] > 0:
                reasons.append(f"uplink_send_failures_delta={deltas['uplink_send_failures_delta']}")
            if deltas["buffered_events_spilled_delta"] > 0:
                reasons.append(f"buffered_events_spilled_delta={deltas['buffered_events_spilled_delta']}")
            if deltas["desktop_command_timeout_delta"] > 0:
                reasons.append(f"desktop_command_timeout_delta={deltas['desktop_command_timeout_delta']}")
            if deltas["desktop_command_expired_delta"] > 0:
                reasons.append(f"desktop_command_expired_delta={deltas['desktop_command_expired_delta']}")
            if deltas["desktop_command_busy_delta"] > 0:
                reasons.append(f"desktop_command_busy_delta={deltas['desktop_command_busy_delta']}")
            if uplink_ratio >= self._QUEUE_DEGRADED_RATIO:
                reasons.append(f"uplink_queue_fill_ratio={uplink_ratio:.2f}")
            if inbound_ratio >= self._INBOUND_DEGRADED_RATIO:
                reasons.append(f"inbound_inflight_fill_ratio={inbound_ratio:.2f}")

        probe_gauges = dict(gauges)
        probe_gauges.update(deltas)
        details = {key: gauges[key] for key in self._DETAIL_KEYS}
        details.update(deltas)
        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={},
            gauges=probe_gauges,
            stuck_operations=(),
            details=details,
            timestamp=time.time(),
        )


class LaspHubPerfProbe:
    """LASP Hub 旁路探针：只消费 ``LaspHubService.perf_snapshot()`` 的低基数快照，不 import ``lasp_hub``。"""

    _GAUGE_KEYS = (
        "dispatch_depth",
        "dispatch_capacity",
        "dispatch.oldest_age_ms_max",
        "shard_count",
        "sealed_readers_active",
        "shard_rolls_total",
        "shard_pruned_total",
        "shard_prune_skipped_lease_total",
        "shard_prune_skipped_release_total",
        "shard_dedupe_hits_total",
        "shard_dedupe_misses_total",
        "ws_connected_clients",
        "ws_inbound_inflight_current",
        "ws_inbound_inflight_peak",
        "active_delivery_workers",
        "change_jobs_inflight",
        "change_slots_max",
        "routing_active",
        "event_skipped.malformed",
        "event_skipped.unknown_instance",
        "event_skipped.epoch_mismatch",
        "sse_unconfirmed_total",
        "sse_not_started_total",
        *("dispatch.queue_depth." + s for s in LASP_HUB_DISPATCH_STATES),
        *("rpc_outcome." + o for o in LASP_HUB_RPC_OUTCOMES),
        *("frames_received." + b for b in LASP_HUB_FRAME_BUCKETS),
    )
    _OPTIONAL_AGE_KEYS = tuple("dispatch.oldest_age_ms." + s for s in LASP_HUB_DISPATCH_STATES)
    _DELTA_KEYS = {
        "rpc_outcome.timeout": "rpc_outcome_timeout_delta",
        "sse_unconfirmed_total": "sse_unconfirmed_delta",
        "shard_rolls_total": "shard_rolls_delta",
        "shard_pruned_total": "shard_pruned_delta",
        "shard_prune_skipped_lease_total": "shard_prune_skipped_lease_delta",
    }
    _DETAIL_KEYS = (
        "dispatch_depth",
        "dispatch_capacity",
        "dispatch.oldest_age_ms_max",
        "shard_count",
        "sealed_readers_active",
        "ws_connected_clients",
        "ws_inbound_inflight_current",
        "active_delivery_workers",
        "change_jobs_inflight",
        "change_slots_max",
        "routing_active",
    )
    _QUEUE_DEGRADED_RATIO = 0.75
    _OLDEST_AGE_DEGRADED_MS = 30_000
    _TIMEOUT_DELTA_OVERLOAD = 5

    def __init__(
        self,
        snapshot_provider: Callable[[], Mapping[str, Any]],
        *,
        probe_name: str = "lasp_hub",
    ) -> None:
        self._snapshot_provider = snapshot_provider
        self._probe_name = probe_name
        self._lock = threading.Lock()
        self._prev: dict[str, int] = {}

    @property
    def probe_name(self) -> str:
        return self._probe_name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        raw = self._snapshot_provider() or {}
        if not isinstance(raw, Mapping):
            raw = {}
        gauges = {key: max(0, _coerce_int(raw.get(key))) for key in self._GAUGE_KEYS}
        for key in self._OPTIONAL_AGE_KEYS:
            if key in raw and raw[key] is not None:
                gauges[key] = max(0, _coerce_int(raw[key]))
        with self._lock:
            deltas: dict[str, int] = {}
            for key, delta_name in self._DELTA_KEYS.items():
                total = gauges[key]
                deltas[delta_name] = max(0, total - self._prev.get(key, 0))
                self._prev[key] = total

        cap = gauges["dispatch_capacity"]
        depth = gauges["dispatch_depth"]
        queue_ratio = (depth / cap) if cap > 0 else 0.0
        queue_full = cap > 0 and depth >= cap
        change_full = gauges["change_slots_max"] > 0 and gauges["change_jobs_inflight"] >= gauges["change_slots_max"]
        timeout_burst = deltas["rpc_outcome_timeout_delta"] >= self._TIMEOUT_DELTA_OVERLOAD

        reasons: list[str] = []
        state = PerfHealthState.HEALTHY
        if queue_full or change_full or timeout_burst:
            state = PerfHealthState.OVERLOADED
            if queue_full:
                reasons.append(f"dispatch_queue_full({depth}/{cap})")
            if change_full:
                reasons.append(f"change_slots_full({gauges['change_jobs_inflight']}/{gauges['change_slots_max']})")
            if timeout_burst:
                reasons.append(f"rpc_timeout_delta={deltas['rpc_outcome_timeout_delta']}")
        elif (
            queue_ratio >= self._QUEUE_DEGRADED_RATIO
            or deltas["rpc_outcome_timeout_delta"] > 0
            or deltas["sse_unconfirmed_delta"] > 0
            or deltas["shard_prune_skipped_lease_delta"] > 0
            or gauges["dispatch.oldest_age_ms_max"] >= self._OLDEST_AGE_DEGRADED_MS
        ):
            state = PerfHealthState.DEGRADED
            if queue_ratio >= self._QUEUE_DEGRADED_RATIO:
                reasons.append(f"dispatch_fill_ratio={queue_ratio:.2f}")
            if deltas["rpc_outcome_timeout_delta"] > 0:
                reasons.append(f"rpc_timeout_delta={deltas['rpc_outcome_timeout_delta']}")
            if deltas["sse_unconfirmed_delta"] > 0:
                reasons.append(f"sse_unconfirmed_delta={deltas['sse_unconfirmed_delta']}")
            if deltas["shard_prune_skipped_lease_delta"] > 0:
                reasons.append(f"shard_prune_skipped_lease_delta={deltas['shard_prune_skipped_lease_delta']}")
            if gauges["dispatch.oldest_age_ms_max"] >= self._OLDEST_AGE_DEGRADED_MS:
                reasons.append(f"dispatch_oldest_age_ms={gauges['dispatch.oldest_age_ms_max']}")

        probe_gauges = dict(gauges)
        probe_gauges.update(deltas)
        details = {key: gauges[key] for key in self._DETAIL_KEYS}
        details.update(deltas)
        return PerfProbeSnapshot(
            name=self._probe_name,
            health_state=state,
            health_reasons=tuple(reasons),
            stage_latencies={},
            gauges=probe_gauges,
            stuck_operations=(),
            details=details,
            timestamp=time.time(),
        )
