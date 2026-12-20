"""Zero-backpressure self-monitoring and external telemetry integration SPI."""
from __future__ import annotations

import asyncio
import math
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import uuid4

from agent_runtime.file_io.file_io_config import TelemetryConfig
from agent_runtime.file_io.file_io_models import (
    AppendChannelMetricsSnapshot,
    BaseTelemetryObserver,
    CallerStatsSnapshot,
    FileIoMetricsSnapshot,
    HealthState,
    InFlightOperationSnapshot,
    IoSpanRecord,
    LatencySummary,
    PoolMetricsSnapshot,
    SlowIoRecord,
    TelemetryObserver,
    render_prometheus_metrics,
)
from agent_runtime.file_io.path_policy import sanitize_path_hint

_LOG_HISTOGRAM_BOUNDS_MS: tuple[float, ...] = (
    0.1,
    0.5,
    1.0,
    2.0,
    5.0,
    10.0,
    20.0,
    50.0,
    100.0,
    200.0,
    500.0,
    1000.0,
    2000.0,
    5000.0,
    math.inf,
)

_STAGE_LATENCY_NAMES: tuple[str, ...] = (
    "fair_queue_wait_ms",
    "pool_queue_wait_ms",
    "path_lock_wait_ms",
    "os_syscall_exec_ms",
)


class _LogHistogram:
    """Fixed log-bucket latency histogram for lock-light shard recording."""

    __slots__ = ("buckets", "count", "max_value", "total_value")

    def __init__(self) -> None:
        self.buckets: list[int] = [0] * len(_LOG_HISTOGRAM_BOUNDS_MS)
        self.count: int = 0
        self.max_value: float = 0.0
        self.total_value: float = 0.0

    def observe(self, value: float) -> None:
        val = max(0.0, float(value))
        self.count += 1
        self.total_value += val
        if val > self.max_value:
            self.max_value = val
        for idx, bound in enumerate(_LOG_HISTOGRAM_BOUNDS_MS):
            if val <= bound:
                self.buckets[idx] += 1
                break

    def merge_into(self, target_buckets: list[int]) -> tuple[int, float, float]:
        for idx, val in enumerate(self.buckets):
            target_buckets[idx] += val
        return self.count, self.max_value, self.total_value


def _quantile_from_buckets(buckets: list[int], total_count: int, max_value: float, q: float) -> float:
    if total_count <= 0:
        return 0.0
    rank = max(1.0, math.ceil(q * total_count))
    cumulative = 0
    prev_bound = 0.0
    for idx, bucket_count in enumerate(_LOG_HISTOGRAM_BOUNDS_MS):
        upper = bucket_count
        next_cum = cumulative + buckets[idx]
        if next_cum >= rank:
            if math.isinf(upper):
                return round(max_value, 4)
            if buckets[idx] <= 0:
                return round(min(max_value, upper), 4)
            fraction = (rank - cumulative) / buckets[idx]
            interpolated = prev_bound + (upper - prev_bound) * fraction
            return round(min(max_value, interpolated), 4)
        cumulative = next_cum
        prev_bound = upper
    return round(max_value, 4)


@dataclass(slots=True)
class _TelemetryShard:
    lock: threading.Lock = field(default_factory=threading.Lock)
    histograms: dict[str, _LogHistogram] = field(default_factory=dict)
    counters: dict[str, int] = field(default_factory=dict)
    zerocopy_bytes: dict[str, int] = field(default_factory=dict)
    append_dropped: dict[str, int] = field(default_factory=dict)
    caller_ops: dict[str, int] = field(default_factory=dict)
    caller_bytes: dict[str, int] = field(default_factory=dict)

    def histogram(self, name: str) -> _LogHistogram:
        hist = self.histograms.get(name)
        if hist is None:
            hist = _LogHistogram()
            self.histograms[name] = hist
        return hist


class ShardedTelemetryStore:
    """Thread-sharded counters and histograms avoiding global lock contention on hot paths."""

    def __init__(self) -> None:
        self._shards_lock = threading.Lock()
        self._shards: dict[int, _TelemetryShard] = {}

    def _shard(self) -> _TelemetryShard:
        tid = threading.get_ident()
        shard = self._shards.get(tid)
        if shard is not None:
            return shard
        with self._shards_lock:
            shard = self._shards.get(tid)
            if shard is None:
                shard = _TelemetryShard()
                self._shards[tid] = shard
            return shard

    def observe_histogram(self, name: str, value: float) -> None:
        shard = self._shard()
        with shard.lock:
            shard.histogram(name).observe(value)

    def incr_counter(self, name: str, delta: int = 1) -> None:
        if delta == 0:
            return
        shard = self._shard()
        with shard.lock:
            shard.counters[name] = shard.counters.get(name, 0) + delta

    def incr_append_dropped(self, key: str, delta: int = 1) -> None:
        if delta == 0:
            return
        shard = self._shard()
        with shard.lock:
            shard.append_dropped[key] = shard.append_dropped.get(key, 0) + delta

    def add_zerocopy_bytes(self, mode: str, size_bytes: int) -> None:
        if size_bytes <= 0:
            return
        shard = self._shard()
        with shard.lock:
            shard.zerocopy_bytes[mode] = shard.zerocopy_bytes.get(mode, 0) + size_bytes

    def record_caller_usage(self, caller_id: str, size_bytes: int) -> None:
        shard = self._shard()
        with shard.lock:
            shard.caller_ops[caller_id] = shard.caller_ops.get(caller_id, 0) + 1
            if size_bytes > 0:
                shard.caller_bytes[caller_id] = shard.caller_bytes.get(caller_id, 0) + size_bytes

    def summarize_histogram(self, name: str) -> LatencySummary:
        with self._shards_lock:
            shards = tuple(self._shards.values())
        merged_buckets = [0] * len(_LOG_HISTOGRAM_BOUNDS_MS)
        total_count = 0
        max_value = 0.0
        for shard in shards:
            with shard.lock:
                hist = shard.histograms.get(name)
                if hist is not None:
                    c, m, _t = hist.merge_into(merged_buckets)
                    total_count += c
                    if m > max_value:
                        max_value = m
        if total_count == 0:
            return LatencySummary(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, max_ms=0.0)
        return LatencySummary(
            count=total_count,
            p50_ms=_quantile_from_buckets(merged_buckets, total_count, max_value, 0.50),
            p95_ms=_quantile_from_buckets(merged_buckets, total_count, max_value, 0.95),
            p99_ms=_quantile_from_buckets(merged_buckets, total_count, max_value, 0.99),
            max_ms=round(max_value, 4),
        )

    def snapshot_counters(self) -> tuple[dict[str, int], dict[str, int], dict[str, int], dict[str, int], dict[str, int]]:
        with self._shards_lock:
            shards = tuple(self._shards.values())
        counters: dict[str, int] = {}
        zerocopy: dict[str, int] = {}
        append_dropped: dict[str, int] = {}
        caller_ops: dict[str, int] = {}
        caller_bytes: dict[str, int] = {}
        for shard in shards:
            with shard.lock:
                for k, v in shard.counters.items():
                    counters[k] = counters.get(k, 0) + v
                for k, v in shard.zerocopy_bytes.items():
                    zerocopy[k] = zerocopy.get(k, 0) + v
                for k, v in shard.append_dropped.items():
                    append_dropped[k] = append_dropped.get(k, 0) + v
                for k, v in shard.caller_ops.items():
                    caller_ops[k] = caller_ops.get(k, 0) + v
                for k, v in shard.caller_bytes.items():
                    caller_bytes[k] = caller_bytes.get(k, 0) + v
        return counters, zerocopy, append_dropped, caller_ops, caller_bytes


@dataclass(slots=True)
class _ActiveOp:
    op_id: str
    track: str
    operation: str
    caller_id: str
    path_hint: str
    phase: str
    started_mono: float
    worker_thread: str | None = None
    trace_id: str | None = None


class InFlightTracker:
    """Tracks currently active file operations for instant stuck-operation diagnostics."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ops: dict[str, _ActiveOp] = {}

    def start(
        self,
        *,
        track: str,
        operation: str,
        caller_id: str,
        path_hint: str,
        phase: str = "init",
        trace_id: str | None = None,
    ) -> str:
        op_id = f"fio_{uuid4().hex[:12]}"
        op = _ActiveOp(
            op_id=op_id,
            track=track,
            operation=operation,
            caller_id=caller_id,
            path_hint=path_hint,
            phase=phase,
            started_mono=time.perf_counter(),
            trace_id=trace_id,
        )
        with self._lock:
            self._ops[op_id] = op
        return op_id

    def update(self, op_id: str, *, phase: str, worker_thread: str | None = None) -> None:
        with self._lock:
            op = self._ops.get(op_id)
            if op is None:
                return
            op.phase = phase
            if worker_thread is not None:
                op.worker_thread = worker_thread

    def finish(self, op_id: str) -> None:
        with self._lock:
            self._ops.pop(op_id, None)

    def count(self) -> int:
        with self._lock:
            return len(self._ops)

    def inflight_by_caller(self) -> dict[str, int]:
        with self._lock:
            counts: dict[str, int] = {}
            for op in self._ops.values():
                counts[op.caller_id] = counts.get(op.caller_id, 0) + 1
            return counts

    def list_stuck(self, min_elapsed_ms: float = 1000.0) -> list[InFlightOperationSnapshot]:
        now = time.perf_counter()
        threshold = max(0.0, float(min_elapsed_ms))
        results: list[InFlightOperationSnapshot] = []
        with self._lock:
            for op in self._ops.values():
                elapsed_ms = (now - op.started_mono) * 1000.0
                if elapsed_ms >= threshold:
                    results.append(
                        InFlightOperationSnapshot(
                            op_id=op.op_id,
                            track=op.track,
                            operation=op.operation,
                            caller_id=op.caller_id,
                            path_hint=op.path_hint,
                            phase=op.phase,
                            elapsed_ms=round(elapsed_ms, 3),
                            worker_thread=op.worker_thread,
                            trace_id=op.trace_id,
                        )
                    )
        results.sort(key=lambda item: item.elapsed_ms, reverse=True)
        return results


class SlowOpRingBuffer:
    """Bounded in-memory archive of slow operations; drops oldest on overflow."""

    def __init__(self, capacity: int, on_drop: Callable[[], None]) -> None:
        self._capacity = max(1, int(capacity))
        self._ring: deque[SlowIoRecord] = deque(maxlen=self._capacity)
        self._lock = threading.Lock()
        self._on_drop = on_drop

    def append(self, record: SlowIoRecord) -> None:
        evicted = False
        with self._lock:
            if len(self._ring) >= self._capacity:
                evicted = True
            self._ring.append(record)
        if evicted:
            self._on_drop()

    def recent(self, limit: int = 50) -> list[SlowIoRecord]:
        count = max(1, int(limit))
        with self._lock:
            items = list(self._ring)
        return list(reversed(items[-count:]))


class PushTaskRegistry(Protocol):
    """Optional host lifecycle port; the SDK owns and joins its push task."""

    def register_task(self, task: asyncio.Task[None], /, *, owner_type: str, owner_id: str,
                      task_class: str, diagnostic_context: dict[str, Any]) -> asyncio.Task[None]: ...

    def cancel(self, task: asyncio.Task[None], /, *, message: str, diagnostic_context: dict[str, Any]) -> bool: ...


class TelemetryRegistry:
    """Central zero-backpressure telemetry coordinator for LocalFileIO SDK.

    Strictly forbids calling back into AppendChannel or any blocking file I/O
    from diagnostics paths to guarantee zero self-recursive deadlocks.
    """

    def __init__(
        self,
        config: TelemetryConfig,
        *,
        observers: Sequence[TelemetryObserver] = (),
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> None:
        self._push_task_registry = push_task_registry
        self._trace_id_provider = trace_id_provider
        self._config = config
        self._store = ShardedTelemetryStore()
        self._inflight = InFlightTracker()
        self._slow_ring = SlowOpRingBuffer(
            config.slow_ring_capacity,
            on_drop=lambda: self._store.incr_counter("telemetry_dropped_total"),
        )
        self._observers_lock = threading.Lock()
        self._observers: list[TelemetryObserver] = list(observers)
        self._span_observers: tuple[TelemetryObserver, ...] = tuple(
            obs for obs in self._observers if type(obs).on_span_finished is not BaseTelemetryObserver.on_span_finished
        )
        self._health_lock = threading.Lock()
        self._health_state: HealthState = HealthState.HEALTHY
        self._health_reasons: tuple[str, ...] = ()
        self._last_eval_dropped_total: int = 0
        self._last_eval_rejected_total: int = 0
        self._last_eval_timeout_total: int = 0
        self._last_eval_win_retry_total: int = 0
        self._pool_providers: dict[str, Callable[[], PoolMetricsSnapshot]] = {}
        self._append_providers: dict[str, Callable[[], AppendChannelMetricsSnapshot]] = {}
        self._cache_stats_provider: Callable[[], tuple[int, int]] | None = None
        self._active_lock_count_provider: Callable[[], int] | None = None
        self._push_task: asyncio.Task[None] | None = None

    @property
    def config(self) -> TelemetryConfig:
        return self._config

    @property
    def inflight(self) -> InFlightTracker:
        return self._inflight

    def register_observer(self, observer: TelemetryObserver) -> None:
        with self._observers_lock:
            if observer not in self._observers:
                self._observers.append(observer)
                self._span_observers = tuple(
                    obs for obs in self._observers
                    if type(obs).on_span_finished is not BaseTelemetryObserver.on_span_finished
                )

    def unregister_observer(self, observer: TelemetryObserver) -> None:
        with self._observers_lock:
            self._observers = [obs for obs in self._observers if obs is not observer]
            self._span_observers = tuple(
                obs for obs in self._observers
                if type(obs).on_span_finished is not BaseTelemetryObserver.on_span_finished
            )

    def register_pool_provider(self, pool_name: str, provider: Callable[[], PoolMetricsSnapshot]) -> None:
        self._pool_providers[pool_name] = provider

    def register_append_channel_provider(
        self,
        channel_id: str,
        provider: Callable[[], AppendChannelMetricsSnapshot],
    ) -> None:
        self._append_providers[channel_id] = provider

    def unregister_append_channel_provider(self, channel_id: str) -> None:
        self._append_providers.pop(channel_id, None)

    def register_cache_stats_provider(self, provider: Callable[[], tuple[int, int]]) -> None:
        self._cache_stats_provider = provider

    def register_active_lock_count_provider(self, provider: Callable[[], int]) -> None:
        self._active_lock_count_provider = provider

    def record_append_enqueue(self, elapsed_us: float) -> None:
        self._store.observe_histogram("append_enqueue_latency_us", elapsed_us)

    def record_append_fsync(self, elapsed_ms: float) -> None:
        self._store.observe_histogram("append_fsync_latency_ms", elapsed_ms)

    def record_append_rotation(self, elapsed_ms: float) -> None:
        self._store.observe_histogram("append_rotation_duration_ms", elapsed_ms)

    def record_append_drop(self, channel_id: str, policy: str) -> None:
        self._store.incr_append_dropped(f"{channel_id}:{policy}")

    def record_cache_hit(self) -> None:
        self._store.incr_counter("point_read_cache_hits_total")

    def record_cache_miss(self) -> None:
        self._store.incr_counter("point_read_cache_misses_total")

    def record_singleflight_saved(self) -> None:
        self._store.incr_counter("point_read_singleflight_saved_total")

    def record_cas_conflict(self) -> None:
        self._store.incr_counter("point_write_cas_conflict_total")

    def record_win_retry(self, retries: int = 1) -> None:
        self._store.incr_counter("point_write_win_retry_total", retries)

    def record_zerocopy_bytes(self, mode: str, size_bytes: int) -> None:
        self._store.add_zerocopy_bytes(mode, size_bytes)

    def record_telemetry_dropped(self, count: int = 1) -> None:
        self._store.incr_counter("telemetry_dropped_total", count)

    def _resolve_trace_id(self, explicit: str | None) -> str | None:
        if explicit:
            return explicit
        provider = self._trace_id_provider
        if provider is None:
            return None
        try:
            value = provider()
        except Exception:
            return None
        return value if isinstance(value, str) and value else None

    def record_operation(
        self,
        *,
        op_id: str,
        track: str,
        operation: str,
        caller_id: str,
        trace_id: str | None,
        parent_span_id: str | None,
        path: str,
        size_bytes: int,
        fair_queue_wait_ms: float,
        pool_queue_wait_ms: float,
        path_lock_wait_ms: float,
        os_syscall_exec_ms: float,
        append_fsync_ms: float = 0.0,
        win_retry_count: int = 0,
        total_ms: float,
        status: str,
        error_code: str | None = None,
        start_time: float | None = None,
        pool_name: str | None = None,
    ) -> None:
        self._store.observe_histogram("fair_queue_wait_ms", fair_queue_wait_ms)
        self._store.observe_histogram("pool_queue_wait_ms", pool_queue_wait_ms)
        self._store.observe_histogram("path_lock_wait_ms", path_lock_wait_ms)
        self._store.observe_histogram("os_syscall_exec_ms", os_syscall_exec_ms)
        self._store.record_caller_usage(caller_id, size_bytes)

        path_hint = sanitize_path_hint(path)
        is_slow = (
            fair_queue_wait_ms >= self._config.slow_fair_queue_wait_ms
            or pool_queue_wait_ms >= self._config.slow_pool_queue_wait_ms
            or path_lock_wait_ms >= self._config.slow_path_lock_wait_ms
            or os_syscall_exec_ms >= self._config.slow_os_syscall_exec_ms
            or append_fsync_ms >= self._config.slow_append_fsync_ms
            or win_retry_count > 0
        )
        resolved_trace_id: str | None = None
        trace_id_resolved = False
        if is_slow:
            resolved_trace_id = self._resolve_trace_id(trace_id)
            trace_id_resolved = True
            pool_snapshot: dict[str, Any] = {}
            if pool_name and pool_name in self._pool_providers:
                try:
                    pm = self._pool_providers[pool_name]()
                    pool_snapshot = {
                        "pool_name": pm.pool_name,
                        "active_workers": pm.active_workers,
                        "max_workers": pm.max_workers,
                        "pending_count": pm.pending_count,
                        "waiting_count": pm.waiting_count,
                    }
                except Exception:
                    pool_snapshot = {}
            slow_record = SlowIoRecord(
                op_id=op_id,
                track=track,
                operation=operation,
                caller_id=caller_id,
                trace_id=resolved_trace_id,
                path_hint=path_hint,
                size_bytes=size_bytes,
                fair_queue_wait_ms=round(fair_queue_wait_ms, 3),
                pool_queue_wait_ms=round(pool_queue_wait_ms, 3),
                path_lock_wait_ms=round(path_lock_wait_ms, 3),
                os_syscall_exec_ms=round(os_syscall_exec_ms, 3),
                append_fsync_ms=round(append_fsync_ms, 3),
                win_retry_count=win_retry_count,
                total_ms=round(total_ms, 3),
                status=status,
                error_code=error_code,
                pool_snapshot=pool_snapshot,
                timestamp=time.time(),
            )
            self._slow_ring.append(slow_record)
            self._notify_observers(lambda obs: obs.on_slow_operation(slow_record))

        span_observers = self._span_observers
        if span_observers:
            if not trace_id_resolved:
                resolved_trace_id = self._resolve_trace_id(trace_id)
            span = IoSpanRecord(
                op_id=op_id,
                track=track,
                operation=operation,
                caller_id=caller_id,
                trace_id=resolved_trace_id,
                parent_span_id=parent_span_id,
                path_hint=path_hint,
                start_time=start_time if start_time is not None else time.time(),
                duration_ms=round(total_ms, 3),
                status=status,
                error_code=error_code,
                attributes={
                    "size_bytes": size_bytes,
                    "fair_queue_wait_ms": round(fair_queue_wait_ms, 3),
                    "pool_queue_wait_ms": round(pool_queue_wait_ms, 3),
                    "path_lock_wait_ms": round(path_lock_wait_ms, 3),
                    "os_syscall_exec_ms": round(os_syscall_exec_ms, 3),
                },
            )
            self._notify_observers(lambda obs: obs.on_span_finished(span), observers=span_observers)

    def recent_slow_operations(self, limit: int = 50) -> list[SlowIoRecord]:
        return self._slow_ring.recent(limit)

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightOperationSnapshot]:
        return self._inflight.list_stuck(min_elapsed_ms)

    def snapshot(self) -> FileIoMetricsSnapshot:
        counters, zerocopy, append_dropped, caller_ops, caller_bytes = self._store.snapshot_counters()
        stage_latencies = {name: self._store.summarize_histogram(name) for name in _STAGE_LATENCY_NAMES}
        append_enqueue_us = self._store.summarize_histogram("append_enqueue_latency_us")
        append_fsync_ms = self._store.summarize_histogram("append_fsync_latency_ms")
        append_rotation_ms = self._store.summarize_histogram("append_rotation_duration_ms")

        pools: dict[str, PoolMetricsSnapshot] = {}
        for name, provider in list(self._pool_providers.items()):
            try:
                pools[name] = provider()
            except Exception:
                self._store.incr_counter("observer_error_total")

        append_channels: dict[str, AppendChannelMetricsSnapshot] = {}
        total_batches = 0
        total_records = 0
        total_bytes = 0
        total_fsyncs = 0
        total_group_waiters = 0
        for cid, provider in list(self._append_providers.items()):
            try:
                ch = provider()
                append_channels[cid] = ch
                total_batches += ch.batches_written_total
                total_records += ch.records_written_total
                total_bytes += ch.bytes_written_total
                total_fsyncs += ch.fsync_count_total
                total_group_waiters += ch.group_commit_waiters_total
            except Exception:
                self._store.incr_counter("observer_error_total")

        cache_hits = counters.get("point_read_cache_hits_total", 0)
        cache_misses = counters.get("point_read_cache_misses_total", 0)
        cache_total = cache_hits + cache_misses
        cache_ratio = round(cache_hits / cache_total, 4) if cache_total > 0 else 0.0
        cache_bytes, cache_entries = (0, 0)
        if self._cache_stats_provider is not None:
            try:
                cache_bytes, cache_entries = self._cache_stats_provider()
            except Exception:
                pass
        active_locks = 0
        if self._active_lock_count_provider is not None:
            try:
                active_locks = self._active_lock_count_provider()
            except Exception:
                pass

        inflight_by_caller = self._inflight.inflight_by_caller()
        all_callers = set(caller_ops) | set(inflight_by_caller)
        caller_items = [
            CallerStatsSnapshot(
                caller_id=cid,
                inflight=inflight_by_caller.get(cid, 0),
                total_ops=caller_ops.get(cid, 0),
                total_bytes=caller_bytes.get(cid, 0),
            )
            for cid in all_callers
        ]
        top_k = self._config.top_k_callers
        top_inflight = tuple(sorted(caller_items, key=lambda c: (c.inflight, c.total_ops), reverse=True)[:top_k])
        top_bytes = tuple(sorted(caller_items, key=lambda c: (c.total_bytes, c.total_ops), reverse=True)[:top_k])

        health_state, health_reasons = self._evaluate_health(
            pools=pools,
            stage_latencies=stage_latencies,
            append_dropped=append_dropped,
            win_retries=counters.get("point_write_win_retry_total", 0),
        )

        return FileIoMetricsSnapshot(
            health_state=health_state,
            health_reasons=health_reasons,
            stage_latencies=stage_latencies,
            append_enqueue_latency_us=append_enqueue_us,
            append_fsync_latency_ms=append_fsync_ms,
            append_rotation_duration_ms=append_rotation_ms,
            append_channels=append_channels,
            append_dropped_total=append_dropped,
            append_group_commit_ratio=round(total_group_waiters / total_fsyncs, 4) if total_fsyncs > 0 else 0.0,
            append_batch_records_avg=round(total_records / total_batches, 4) if total_batches > 0 else 0.0,
            append_batch_bytes_avg=round(total_bytes / total_batches, 2) if total_batches > 0 else 0.0,
            point_read_cache_hits_total=cache_hits,
            point_read_cache_misses_total=cache_misses,
            point_read_cache_hit_ratio=cache_ratio,
            point_read_cache_bytes=cache_bytes,
            point_read_cache_entries=cache_entries,
            point_read_singleflight_saved_total=counters.get("point_read_singleflight_saved_total", 0),
            point_write_cas_conflict_total=counters.get("point_write_cas_conflict_total", 0),
            point_write_win_retry_total=counters.get("point_write_win_retry_total", 0),
            point_active_path_locks=active_locks,
            zerocopy_bytes_total=zerocopy,
            pools=pools,
            top_callers_by_inflight=top_inflight,
            top_callers_by_bytes=top_bytes,
            inflight_count=self._inflight.count(),
            telemetry_dropped_total=counters.get("telemetry_dropped_total", 0),
            observer_error_total=counters.get("observer_error_total", 0),
            timestamp=time.time(),
        )

    def _evaluate_health(
        self,
        *,
        pools: dict[str, PoolMetricsSnapshot],
        stage_latencies: dict[str, LatencySummary],
        append_dropped: dict[str, int],
        win_retries: int,
    ) -> tuple[HealthState, tuple[str, ...]]:
        overloaded_reasons: list[str] = []
        degraded_reasons: list[str] = []

        dropped_total = sum(append_dropped.values())
        rejected_total = sum(pool.rejected_total for pool in pools.values())
        timeout_total = sum(pool.timeout_total for pool in pools.values())

        stuck_overloaded = self._inflight.list_stuck(self._config.overloaded_stuck_seconds * 1000.0)
        if stuck_overloaded:
            overloaded_reasons.append(f"stuck_operations_over_{self._config.overloaded_stuck_seconds}s={len(stuck_overloaded)}")

        with self._health_lock:
            dropped_delta = dropped_total - self._last_eval_dropped_total
            rejected_delta = rejected_total - self._last_eval_rejected_total
            timeout_delta = timeout_total - self._last_eval_timeout_total
            win_retry_delta = win_retries - self._last_eval_win_retry_total
            self._last_eval_dropped_total = dropped_total
            self._last_eval_rejected_total = rejected_total
            self._last_eval_timeout_total = timeout_total
            self._last_eval_win_retry_total = win_retries

            if dropped_delta > 0:
                overloaded_reasons.append(f"append_dropped_delta={dropped_delta}")
            if rejected_delta > 0:
                overloaded_reasons.append(f"pool_rejected_delta={rejected_delta}")
            if timeout_delta > 0:
                overloaded_reasons.append(f"pool_timeout_delta={timeout_delta}")

            for pool in pools.values():
                if pool.utilization_ratio >= self._config.degraded_pool_ratio:
                    degraded_reasons.append(f"pool_{pool.pool_name}_utilization={pool.utilization_ratio:.2f}")
                if pool.waiting_count > 0:
                    degraded_reasons.append(f"pool_{pool.pool_name}_fair_waiting={pool.waiting_count}")

            os_p99 = stage_latencies["os_syscall_exec_ms"].p99_ms
            if os_p99 > self._config.slow_os_syscall_exec_ms:
                degraded_reasons.append(f"os_syscall_exec_p99_ms={os_p99:.2f}")
            if win_retry_delta > 0:
                degraded_reasons.append(f"windows_sharing_retries_delta={win_retry_delta}")

            if not stuck_overloaded:
                stuck_degraded = self._inflight.list_stuck(self._config.degraded_stuck_seconds * 1000.0)
                if stuck_degraded:
                    degraded_reasons.append(f"stuck_operations_over_{self._config.degraded_stuck_seconds}s={len(stuck_degraded)}")

            if overloaded_reasons:
                next_state = HealthState.OVERLOADED
                reasons = tuple(overloaded_reasons + degraded_reasons)
            elif degraded_reasons:
                next_state = HealthState.DEGRADED
                reasons = tuple(degraded_reasons)
            else:
                next_state = HealthState.HEALTHY
                reasons = ()

            prev_state = self._health_state
            self._health_state = next_state
            self._health_reasons = reasons

        if next_state != prev_state:
            self._notify_observers(
                lambda obs: obs.on_health_state_changed(prev_state, next_state, list(reasons))
            )
        return next_state, reasons

    def start_push_loop(self) -> None:
        interval = self._config.push_interval_seconds
        if interval is None or self._push_task is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        # Service-owned: aclose cancels and joins this handle, even if host registration fails.
        self._push_task = loop.create_task(self._push_loop(interval), name="file-io-telemetry-push")
        if self._push_task_registry is not None:
            try:
                self._push_task_registry.register_task(
                    self._push_task, owner_type="file_io", owner_id="telemetry", task_class="telemetry_push",
                    diagnostic_context={"push_interval_seconds": interval},
                )
            except Exception:
                self._store.incr_counter("observer_error_total")

    async def stop_push_loop(self) -> None:
        task = self._push_task
        self._push_task = None
        if task is None:
            return
        reason = "file_io telemetry push stop"
        if not task.done() and self._push_task_registry is not None:
            try:
                self._push_task_registry.cancel(task, message=reason, diagnostic_context={"component": "file_io_telemetry"})
            except Exception:
                self._store.incr_counter("observer_error_total")
        if not task.done() and not task.cancelling():
            task.cancel(reason)
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            self._store.incr_counter("observer_error_total")

    async def _push_loop(self, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            snap = self.snapshot()
            self._notify_observers(lambda obs: obs.on_metrics_snapshot(snap))

    def _current_observers(self) -> tuple[TelemetryObserver, ...]:
        with self._observers_lock:
            return tuple(self._observers)

    def _notify_observers(
        self,
        fn: Callable[[TelemetryObserver], None],
        *,
        observers: tuple[TelemetryObserver, ...] | None = None,
    ) -> None:
        targets = observers if observers is not None else self._current_observers()
        for observer in targets:
            try:
                fn(observer)
            except Exception:
                self._store.incr_counter("observer_error_total")


__all__ = [
    "BaseTelemetryObserver",
    "InFlightTracker",
    "ShardedTelemetryStore",
    "SlowOpRingBuffer",
    "TelemetryObserver",
    "TelemetryRegistry",
    "render_prometheus_metrics",
]
