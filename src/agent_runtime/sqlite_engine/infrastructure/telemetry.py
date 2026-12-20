"""Zero-backpressure thread-sharded self-monitoring and external observer SPI for LocalSqliteEngine."""
from __future__ import annotations

import asyncio
import math
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from agent_runtime.sqlite_engine.sqlite_engine_config import SqliteTelemetryConfig
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    BaseSqliteTelemetryObserver,
    CallerStatsSnapshot,
    DatabaseMetricsSnapshot,
    InFlightSqlSnapshot,
    LatencySummary,
    PoolMetricsSnapshot,
    SlowSqlRecord,
    SqlSpanRecord,
    SqliteEngineMetricsSnapshot,
    SqliteHealthState,
    SqliteTelemetryObserver,
    WalAlertRecord,
    render_sqlite_prometheus_metrics,
)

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
    "db_queue_wait_ms",
    "lease_or_busy_wait_ms",
    "sqlite_exec_ms",
)


class _LogHistogram:
    """Fixed log-bucket latency histogram for lock-light thread-sharded recording."""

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
class _SqlTelemetryShard:
    lock: threading.Lock = field(default_factory=threading.Lock)
    histograms: dict[str, _LogHistogram] = field(default_factory=dict)
    counters: dict[str, int] = field(default_factory=dict)
    caller_ops: dict[str, int] = field(default_factory=dict)
    db_reads: dict[str, int] = field(default_factory=dict)

    def histogram(self, name: str) -> _LogHistogram:
        hist = self.histograms.get(name)
        if hist is None:
            hist = _LogHistogram()
            self.histograms[name] = hist
        return hist


class ShardedSqlTelemetryStore:
    """Sharded histogram and counter store keyed by OS thread ID to avoid hot lock contention."""

    def __init__(self, shard_count: int = 64) -> None:
        self._shards = [_SqlTelemetryShard() for _ in range(shard_count)]
        self._shard_count = shard_count

    def _current_shard(self) -> _SqlTelemetryShard:
        return self._shards[threading.get_ident() % self._shard_count]

    def record_stage_latencies(
        self,
        *,
        fair_queue_wait_ms: float,
        db_queue_wait_ms: float,
        lease_or_busy_wait_ms: float,
        sqlite_exec_ms: float,
        caller_id: str,
        db_id_for_read: str | None = None,
    ) -> None:
        shard = self._current_shard()
        with shard.lock:
            shard.histogram("fair_queue_wait_ms").observe(fair_queue_wait_ms)
            shard.histogram("db_queue_wait_ms").observe(db_queue_wait_ms)
            shard.histogram("lease_or_busy_wait_ms").observe(lease_or_busy_wait_ms)
            shard.histogram("sqlite_exec_ms").observe(sqlite_exec_ms)
            shard.caller_ops[caller_id] = shard.caller_ops.get(caller_id, 0) + 1
            if db_id_for_read is not None and db_id_for_read in shard.db_reads:
                shard.db_reads[db_id_for_read] += 1

    def db_read_count(self, db_id: str) -> int:
        total = 0
        for shard in self._shards:
            with shard.lock:
                total += shard.db_reads.get(db_id, 0)
        return total

    def register_database(self, db_id: str) -> None:
        for shard in self._shards:
            with shard.lock:
                shard.db_reads.setdefault(db_id, 0)

    def forget_database(self, db_id: str) -> None:
        for shard in self._shards:
            with shard.lock:
                shard.db_reads.pop(db_id, None)

    def record_wal_checkpoint_ms(self, duration_ms: float) -> None:
        shard = self._current_shard()
        with shard.lock:
            shard.histogram("wal_checkpoint_ms").observe(duration_ms)

    def incr_counter(self, key: str, delta: int = 1) -> None:
        shard = self._current_shard()
        with shard.lock:
            shard.counters[key] = shard.counters.get(key, 0) + delta

    def aggregate_histogram(self, name: str) -> LatencySummary:
        combined = [0] * len(_LOG_HISTOGRAM_BOUNDS_MS)
        total_count = 0
        max_val = 0.0
        for shard in self._shards:
            with shard.lock:
                hist = shard.histograms.get(name)
                if hist is None or hist.count == 0:
                    continue
                cnt, mx, _ = hist.merge_into(combined)
                total_count += cnt
                if mx > max_val:
                    max_val = mx
        if total_count == 0:
            return LatencySummary(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, max_ms=0.0)
        return LatencySummary(
            count=total_count,
            p50_ms=_quantile_from_buckets(combined, total_count, max_val, 0.50),
            p95_ms=_quantile_from_buckets(combined, total_count, max_val, 0.95),
            p99_ms=_quantile_from_buckets(combined, total_count, max_val, 0.99),
            max_ms=round(max_val, 4),
        )

    def aggregate_counters(self) -> tuple[dict[str, int], dict[str, int]]:
        counters: dict[str, int] = {}
        caller_ops: dict[str, int] = {}
        for shard in self._shards:
            with shard.lock:
                for k, v in shard.counters.items():
                    counters[k] = counters.get(k, 0) + v
                for cid, ops in shard.caller_ops.items():
                    caller_ops[cid] = caller_ops.get(cid, 0) + ops
        return counters, caller_ops


@dataclass(slots=True)
class _InFlightEntry:
    op_id: str
    db_id: str
    operation: str
    lane: str
    sql_fingerprint: str
    phase: str
    started_mono: float
    caller_id: str
    is_read_tx: bool
    worker_thread: str | None = None
    read_tx_started_mono: float | None = None


class InFlightSqlTracker:
    """Tracks live SQL operations to detect stuck queries and open read transaction duration."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seq = 0
        self._active: dict[str, _InFlightEntry] = {}

    def start(
        self,
        *,
        db_id: str,
        operation: str,
        lane: str,
        sql_fingerprint: str,
        caller_id: str,
        phase: str = "queued",
        is_read_tx: bool = False,
    ) -> str:
        now = time.perf_counter()
        with self._lock:
            self._seq += 1
            op_id = f"sq_{self._seq}"
            self._active[op_id] = _InFlightEntry(
                op_id=op_id,
                db_id=db_id,
                operation=operation,
                lane=lane,
                sql_fingerprint=sql_fingerprint,
                phase=phase,
                started_mono=now,
                caller_id=caller_id,
                is_read_tx=is_read_tx,
            )
        return op_id

    def update_phase(
        self,
        op_id: str,
        *,
        phase: str,
        worker_thread: str | None = None,
        mark_read_tx_open: bool = False,
    ) -> None:
        with self._lock:
            entry = self._active.get(op_id)
            if entry is not None:
                entry.phase = phase
                if worker_thread is not None:
                    entry.worker_thread = worker_thread
                if mark_read_tx_open and entry.is_read_tx and entry.read_tx_started_mono is None:
                    entry.read_tx_started_mono = time.perf_counter()

    def finish(self, op_id: str) -> None:
        with self._lock:
            self._active.pop(op_id, None)

    def count(self) -> int:
        with self._lock:
            return len(self._active)

    def inflight_by_caller(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        with self._lock:
            for entry in self._active.values():
                counts[entry.caller_id] = counts.get(entry.caller_id, 0) + 1
        return counts

    def longest_open_read_tx_ms(self) -> float:
        now = time.perf_counter()
        longest = 0.0
        with self._lock:
            for entry in self._active.values():
                if entry.is_read_tx and entry.read_tx_started_mono is not None:
                    elapsed = max(0.0, (now - entry.read_tx_started_mono) * 1000.0)
                    if elapsed > longest:
                        longest = elapsed
        return round(longest, 4)

    def list_stuck(self, min_elapsed_ms: float = 1000.0) -> list[InFlightSqlSnapshot]:
        now = time.perf_counter()
        stuck: list[InFlightSqlSnapshot] = []
        with self._lock:
            for entry in self._active.values():
                elapsed_ms = max(0.0, (now - entry.started_mono) * 1000.0)
                if elapsed_ms >= min_elapsed_ms:
                    stuck.append(
                        InFlightSqlSnapshot(
                            op_id=entry.op_id,
                            db_id=entry.db_id,
                            operation=entry.operation,
                            lane=entry.lane,
                            sql_fingerprint=entry.sql_fingerprint,
                            phase=entry.phase,
                            elapsed_ms=round(elapsed_ms, 3),
                            worker_thread=entry.worker_thread,
                            caller_id=entry.caller_id,
                        )
                    )
        stuck.sort(key=lambda item: item.elapsed_ms, reverse=True)
        return stuck


class SlowSqlRingBuffer:
    """Fixed-capacity bounded ring capturing sanitized slow/errored SQL operations."""

    def __init__(self, capacity: int) -> None:
        self._ring: deque[SlowSqlRecord] = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self._capacity = capacity
        self._evicted_total = 0

    def append(self, record: SlowSqlRecord) -> None:
        with self._lock:
            if len(self._ring) >= self._capacity:
                self._evicted_total += 1
            self._ring.append(record)

    def recent(self, limit: int = 50) -> list[SlowSqlRecord]:
        if limit <= 0:
            return []
        with self._lock:
            items = list(self._ring)
        return list(reversed(items[-limit:]))

    @property
    def evicted_total(self) -> int:
        with self._lock:
            return self._evicted_total


class PushTaskRegistry(Protocol):
    """Optional host lifecycle port; the SDK owns and joins its push task."""

    def register_task(self, task: asyncio.Task[None], /, *, owner_type: str, owner_id: str,
                      task_class: str, diagnostic_context: dict[str, Any]) -> asyncio.Task[None]: ...

    def cancel(self, task: asyncio.Task[None], /, *, message: str, diagnostic_context: dict[str, Any]) -> bool: ...


class SqliteTelemetryRegistry:
    """Aggregates sharded timings, WAL health, stuck ops, and non-blocking observer callbacks."""

    def __init__(
        self,
        config: SqliteTelemetryConfig,
        *,
        observers: Sequence[SqliteTelemetryObserver] = (),
        wal_hard_limit_bytes: int = 64 * 1024 * 1024,
        push_task_registry: PushTaskRegistry | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
    ) -> None:
        self._push_task_registry = push_task_registry
        self._trace_id_provider = trace_id_provider
        self._config = config
        self._wal_hard_limit_bytes = wal_hard_limit_bytes
        self._store = ShardedSqlTelemetryStore()
        self._inflight = InFlightSqlTracker()
        self._slow_ring = SlowSqlRingBuffer(config.slow_ring_capacity)
        self._wal_alerts: deque[WalAlertRecord] = deque(maxlen=config.slow_ring_capacity)
        self._wal_alerts_lock = threading.Lock()

        self._pool_providers: dict[str, Callable[[], PoolMetricsSnapshot]] = {}
        self._db_providers_lock = threading.Lock()
        self._db_providers: dict[str, Callable[[], DatabaseMetricsSnapshot]] = {}
        self._cold_lock_count_provider: Callable[[], int] = lambda: 0

        self._observers_lock = threading.Lock()
        self._observers: list[SqliteTelemetryObserver] = list(observers)
        self._observers_snapshot: tuple[SqliteTelemetryObserver, ...] = ()
        self._span_observers_snapshot: tuple[SqliteTelemetryObserver, ...] = ()
        self._refresh_observer_snapshots_locked()

        self._health_lock = threading.Lock()
        self._last_health_state = SqliteHealthState.HEALTHY
        self._prev_rejected_total = 0
        self._prev_timeout_total = 0
        self._prev_write_dropped_total = 0
        self._prev_busy_error_total = 0
        self._prev_blocked_checkpoints_total = 0

        self._push_task: asyncio.Task[None] | None = None

    @property
    def config(self) -> SqliteTelemetryConfig:
        return self._config

    @property
    def inflight(self) -> InFlightSqlTracker:
        return self._inflight

    def db_read_count(self, db_id: str) -> int:
        return self._store.db_read_count(db_id)

    def _refresh_observer_snapshots_locked(self) -> None:
        all_obs = tuple(self._observers)
        self._observers_snapshot = all_obs
        self._span_observers_snapshot = tuple(
            obs for obs in all_obs if type(obs).on_span_finished is not BaseSqliteTelemetryObserver.on_span_finished
        )

    def register_pool_provider(self, pool_name: str, provider: Callable[[], PoolMetricsSnapshot]) -> None:
        self._pool_providers[pool_name] = provider

    def register_db_provider(self, db_id: str, provider: Callable[[], DatabaseMetricsSnapshot]) -> None:
        with self._db_providers_lock:
            self._store.register_database(db_id)
            self._db_providers[db_id] = provider

    def unregister_db_provider(self, db_id: str) -> None:
        with self._db_providers_lock:
            self._db_providers.pop(db_id, None)
            self._store.forget_database(db_id)

    def register_cold_lock_count_provider(self, provider: Callable[[], int]) -> None:
        self._cold_lock_count_provider = provider

    def register_observer(self, observer: SqliteTelemetryObserver) -> None:
        with self._observers_lock:
            if observer not in self._observers:
                self._observers.append(observer)
                self._refresh_observer_snapshots_locked()

    def unregister_observer(self, observer: SqliteTelemetryObserver) -> None:
        with self._observers_lock:
            self._observers = [obs for obs in self._observers if obs is not observer]
            self._refresh_observer_snapshots_locked()

    def incr_singleflight_saved(self) -> None:
        self._store.incr_counter("singleflight_saved_total")

    def incr_read_interrupted(self) -> None:
        self._store.incr_counter("read_interrupted_total")

    def record_wal_checkpoint(self, duration_ms: float) -> None:
        self._store.record_wal_checkpoint_ms(duration_ms)

    def emit_wal_alert(self, record: WalAlertRecord) -> None:
        with self._wal_alerts_lock:
            self._wal_alerts.append(record)
        self._notify_observers(lambda obs: obs.on_wal_alert(record))

    def resolve_trace_id(self, explicit: str | None = None) -> str | None:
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

    def record_span(
        self,
        *,
        op_id: str,
        db_id: str,
        operation: str,
        lane: str,
        sql_fingerprint: str,
        caller_id: str,
        fair_queue_wait_ms: float,
        db_queue_wait_ms: float,
        lease_or_busy_wait_ms: float,
        sqlite_exec_ms: float,
        total_ms: float,
        batch_size: int = 1,
        has_full_table_scan: bool | None = None,
        status: str = "ok",
        error_code: str | None = None,
        db_id_for_read: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        self._store.record_stage_latencies(
            fair_queue_wait_ms=fair_queue_wait_ms,
            db_queue_wait_ms=db_queue_wait_ms,
            lease_or_busy_wait_ms=lease_or_busy_wait_ms,
            sqlite_exec_ms=sqlite_exec_ms,
            caller_id=caller_id,
            db_id_for_read=db_id_for_read,
        )
        span_observers = self._span_observers_snapshot
        observers = self._observers_snapshot
        is_slow = (
            status != "ok"
            or fair_queue_wait_ms >= self._config.slow_fair_queue_wait_ms
            or db_queue_wait_ms >= self._config.slow_db_queue_wait_ms
            or lease_or_busy_wait_ms >= self._config.slow_lease_or_busy_wait_ms
            or sqlite_exec_ms >= self._config.slow_sqlite_exec_ms
        )
        if not span_observers and not is_slow:
            return

        resolved_trace_id = self.resolve_trace_id(trace_id)
        now = time.time()
        if span_observers:
            span = SqlSpanRecord(
                op_id=op_id,
                db_id=db_id,
                operation=operation,
                lane=lane,
                sql_fingerprint=sql_fingerprint,
                caller_id=caller_id,
                fair_queue_wait_ms=round(fair_queue_wait_ms, 3),
                db_queue_wait_ms=round(db_queue_wait_ms, 3),
                lease_or_busy_wait_ms=round(lease_or_busy_wait_ms, 3),
                sqlite_exec_ms=round(sqlite_exec_ms, 3),
                total_ms=round(total_ms, 3),
                batch_size=batch_size,
                has_full_table_scan=has_full_table_scan,
                status=status,
                error_code=error_code,
                timestamp=now,
                trace_id=resolved_trace_id,
            )
            self._notify_observers(lambda obs: obs.on_span_finished(span), observers=span_observers)

        if is_slow:
            slow_record = SlowSqlRecord(
                op_id=op_id,
                db_id=db_id,
                operation=operation,
                lane=lane,
                sql_fingerprint=sql_fingerprint,
                caller_id=caller_id,
                fair_queue_wait_ms=round(fair_queue_wait_ms, 3),
                db_queue_wait_ms=round(db_queue_wait_ms, 3),
                lease_or_busy_wait_ms=round(lease_or_busy_wait_ms, 3),
                sqlite_exec_ms=round(sqlite_exec_ms, 3),
                total_ms=round(total_ms, 3),
                batch_size=batch_size,
                has_full_table_scan=has_full_table_scan,
                status=status,
                error_code=error_code,
                timestamp=now,
                trace_id=resolved_trace_id,
            )
            self._slow_ring.append(slow_record)
            if observers:
                self._notify_observers(lambda obs: obs.on_slow_operation(slow_record), observers=observers)

    def snapshot(self) -> SqliteEngineMetricsSnapshot:
        stage_latencies = {stage: self._store.aggregate_histogram(stage) for stage in _STAGE_LATENCY_NAMES}
        wal_ckpt_summary = self._store.aggregate_histogram("wal_checkpoint_ms")
        counters, caller_ops = self._store.aggregate_counters()

        pools: dict[str, PoolMetricsSnapshot] = {}
        for name, provider in list(self._pool_providers.items()):
            try:
                pools[name] = provider()
            except Exception:
                self._store.incr_counter("observer_error_total")

        databases: dict[str, DatabaseMetricsSnapshot] = {}
        with self._db_providers_lock:
            providers = tuple(self._db_providers.items())
        for db_id, provider in providers:
            try:
                databases[db_id] = provider()
            except Exception:
                self._store.incr_counter("observer_error_total")

        inflight_by_caller = self._inflight.inflight_by_caller()
        top_k = self._config.top_k_callers
        all_callers = set(caller_ops.keys()) | set(inflight_by_caller.keys())
        caller_snapshots = [
            CallerStatsSnapshot(
                caller_id=cid,
                inflight=inflight_by_caller.get(cid, 0),
                total_ops=caller_ops.get(cid, 0),
            )
            for cid in all_callers
        ]
        top_by_inflight = tuple(
            sorted(caller_snapshots, key=lambda c: (c.inflight, c.total_ops), reverse=True)[:top_k]
        )
        top_by_ops = tuple(sorted(caller_snapshots, key=lambda c: (c.total_ops, c.inflight), reverse=True)[:top_k])

        longest_open_read_tx_ms = self._inflight.longest_open_read_tx_ms()
        health_state, health_reasons = self._evaluate_health(
            pools=pools,
            databases=databases,
            stage_latencies=stage_latencies,
            longest_open_read_tx_ms=longest_open_read_tx_ms,
        )

        return SqliteEngineMetricsSnapshot(
            health_state=health_state,
            health_reasons=tuple(health_reasons),
            stage_latencies=stage_latencies,
            wal_checkpoint_latency_ms=wal_ckpt_summary,
            pools=pools,
            databases=databases,
            inflight_count=self._inflight.count(),
            active_cold_db_locks=self._cold_lock_count_provider(),
            longest_open_read_tx_ms=longest_open_read_tx_ms,
            singleflight_saved_total=counters.get("singleflight_saved_total", 0),
            read_interrupted_total=counters.get("read_interrupted_total", 0),
            telemetry_dropped_total=self._slow_ring.evicted_total,
            observer_error_total=counters.get("observer_error_total", 0),
            top_callers_by_inflight=top_by_inflight,
            top_callers_by_ops=top_by_ops,
            timestamp=time.time(),
        )

    def _evaluate_health(
        self,
        *,
        pools: dict[str, PoolMetricsSnapshot],
        databases: dict[str, DatabaseMetricsSnapshot],
        stage_latencies: dict[str, LatencySummary],
        longest_open_read_tx_ms: float,
    ) -> tuple[SqliteHealthState, list[str]]:
        overloaded_reasons: list[str] = []
        degraded_reasons: list[str] = []

        overloaded_stuck = self._inflight.list_stuck(self._config.overloaded_stuck_seconds * 1000.0)
        degraded_stuck = self._inflight.list_stuck(self._config.degraded_stuck_seconds * 1000.0)
        if overloaded_stuck:
            overloaded_reasons.append(f"stuck_sql_ops>={self._config.overloaded_stuck_seconds}s:{len(overloaded_stuck)}")
        elif degraded_stuck:
            degraded_reasons.append(f"stuck_sql_ops>={self._config.degraded_stuck_seconds}s:{len(degraded_stuck)}")

        if longest_open_read_tx_ms >= self._config.overloaded_stuck_seconds * 1000.0:
            overloaded_reasons.append(f"open_read_tx_ms={longest_open_read_tx_ms:.1f}")
        elif longest_open_read_tx_ms >= self._config.degraded_stuck_seconds * 1000.0:
            degraded_reasons.append(f"open_read_tx_ms={longest_open_read_tx_ms:.1f}")

        for pname, pool in pools.items():
            if pool.max_pending > 0 and pool.pending_count >= int(pool.max_pending * 0.9):
                overloaded_reasons.append(f"pool_queue_near_full:{pname}")
            elif pool.utilization_ratio >= self._config.degraded_pool_ratio or pool.waiting_count > 0:
                degraded_reasons.append(f"pool_pressure:{pname}(util={pool.utilization_ratio},wait={pool.waiting_count})")

        exec_p99 = stage_latencies["sqlite_exec_ms"].p99_ms
        if exec_p99 >= self._config.slow_sqlite_exec_ms * 2.0:
            overloaded_reasons.append(f"sqlite_exec_p99_ms={exec_p99}")
        elif exec_p99 >= self._config.slow_sqlite_exec_ms:
            degraded_reasons.append(f"sqlite_exec_p99_ms={exec_p99}")

        for db_id, db_snap in databases.items():
            if db_snap.write_queue_ratio >= 0.9:
                overloaded_reasons.append(f"db_write_queue_near_full:{db_id}")
            elif db_snap.write_queue_ratio >= self._config.degraded_pool_ratio:
                degraded_reasons.append(f"db_write_queue_pressure:{db_id}")
            if db_snap.wal_size_bytes >= self._wal_hard_limit_bytes:
                overloaded_reasons.append(f"wal_hard_limit_exceeded:{db_id}({db_snap.wal_size_bytes}B)")

        total_rejected = sum(p.rejected_total for p in pools.values())
        total_timeouts = sum(p.timeout_total for p in pools.values())
        total_dropped = sum(d.write_dropped_total for d in databases.values())
        total_busy = sum(d.busy_error_total for d in databases.values())
        total_blocked_ckpt = sum(d.wal_checkpoint_blocked_total for d in databases.values())

        with self._health_lock:
            new_rejected = total_rejected - self._prev_rejected_total
            new_timeouts = total_timeouts - self._prev_timeout_total
            new_dropped = total_dropped - self._prev_write_dropped_total
            new_busy = total_busy - self._prev_busy_error_total
            new_blocked_ckpt = total_blocked_ckpt - self._prev_blocked_checkpoints_total

            self._prev_rejected_total = total_rejected
            self._prev_timeout_total = total_timeouts
            self._prev_write_dropped_total = total_dropped
            self._prev_busy_error_total = total_busy
            self._prev_blocked_checkpoints_total = total_blocked_ckpt

            if new_rejected > 0 or new_timeouts > 0 or new_dropped > 0:
                overloaded_reasons.append(
                    f"backpressure_failures:rejected={new_rejected},timeout={new_timeouts},write_dropped={new_dropped}"
                )
            if new_busy > 0:
                degraded_reasons.append(f"sqlite_busy_errors={new_busy}")
            if new_blocked_ckpt > 0:
                degraded_reasons.append(f"wal_checkpoint_blocked={new_blocked_ckpt}")

            if overloaded_reasons:
                new_state = SqliteHealthState.OVERLOADED
                reasons = overloaded_reasons + degraded_reasons
            elif degraded_reasons:
                new_state = SqliteHealthState.DEGRADED
                reasons = degraded_reasons
            else:
                new_state = SqliteHealthState.HEALTHY
                reasons = []

            prev_state = self._last_health_state
            self._last_health_state = new_state

        if prev_state != new_state:
            self._notify_observers(lambda obs: obs.on_health_state_changed(prev_state, new_state, reasons))
        return new_state, reasons

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightSqlSnapshot]:
        return self._inflight.list_stuck(min_elapsed_ms)

    def recent_slow_operations(self, limit: int = 50) -> list[SlowSqlRecord]:
        return self._slow_ring.recent(limit)

    def recent_wal_alerts(self, limit: int = 20) -> list[WalAlertRecord]:
        if limit <= 0:
            return []
        with self._wal_alerts_lock:
            items = list(self._wal_alerts)
        return list(reversed(items[-limit:]))

    def prometheus_metrics(self) -> str:
        return render_sqlite_prometheus_metrics(self.snapshot())

    def start_push_loop(self) -> None:
        interval = self._config.push_interval_seconds
        if interval is None or self._push_task is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        # Service-owned: aclose cancels and joins this handle, even if host registration fails.
        self._push_task = loop.create_task(self._push_loop(interval), name="sqlite-engine-telemetry-push")
        if self._push_task_registry is not None:
            try:
                self._push_task_registry.register_task(
                    self._push_task, owner_type="sqlite_engine", owner_id="telemetry", task_class="telemetry_push",
                    diagnostic_context={"push_interval_seconds": interval},
                )
            except Exception:
                self._store.incr_counter("observer_error_total")

    async def stop_push_loop(self) -> None:
        task = self._push_task
        self._push_task = None
        if task is None:
            return
        reason = "sqlite_engine telemetry push stop"
        if not task.done() and self._push_task_registry is not None:
            try:
                self._push_task_registry.cancel(task, message=reason, diagnostic_context={"component": "sqlite_engine_telemetry"})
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

    def _current_observers(self) -> tuple[SqliteTelemetryObserver, ...]:
        return self._observers_snapshot

    def _notify_observers(
        self,
        fn: Callable[[SqliteTelemetryObserver], None],
        *,
        observers: tuple[SqliteTelemetryObserver, ...] | None = None,
    ) -> None:
        targets = observers if observers is not None else self._current_observers()
        for observer in targets:
            try:
                fn(observer)
            except Exception:
                self._store.incr_counter("observer_error_total")
