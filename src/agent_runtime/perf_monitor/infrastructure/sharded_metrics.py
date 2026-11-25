"""Thread-sharded counters and log-bucketed cumulative + sliding-window histograms."""
from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field

from agent_runtime.perf_monitor.perf_monitor_models import PerfLatencySummary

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


class _LogHistogram:
    """Fixed 15-bucket log histogram avoiding per-sample sorting overhead."""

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

    def merge_into(self, target_buckets: list[int]) -> tuple[int, float]:
        for idx, val in enumerate(self.buckets):
            target_buckets[idx] += val
        return self.count, self.max_value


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
class _MetricShard:
    lock: threading.Lock = field(default_factory=threading.Lock)
    cumulative_histograms: dict[str, _LogHistogram] = field(default_factory=dict)
    recent_buckets: deque[tuple[int, dict[str, _LogHistogram]]] = field(default_factory=deque)
    counters: dict[str, int] = field(default_factory=dict)

    def cumulative_hist(self, name: str) -> _LogHistogram:
        hist = self.cumulative_histograms.get(name)
        if hist is None:
            hist = _LogHistogram()
            self.cumulative_histograms[name] = hist
        return hist

    def recent_hist(self, now_sec: int, name: str, window_seconds: int) -> _LogHistogram:
        cutoff = now_sec - window_seconds
        while self.recent_buckets and self.recent_buckets[0][0] <= cutoff:
            self.recent_buckets.popleft()
        if not self.recent_buckets or self.recent_buckets[-1][0] != now_sec:
            bucket_map: dict[str, _LogHistogram] = {}
            self.recent_buckets.append((now_sec, bucket_map))
        else:
            bucket_map = self.recent_buckets[-1][1]
        hist = bucket_map.get(name)
        if hist is None:
            hist = _LogHistogram()
            bucket_map[name] = hist
        return hist


class ShardedPerfMetrics:
    """Zero-contention per-thread metrics store supporting cumulative & recent window quantiles."""

    def __init__(self, *, recent_window_seconds: int = 60) -> None:
        if recent_window_seconds <= 0:
            raise ValueError("recent_window_seconds must be > 0")
        self._window_seconds = int(recent_window_seconds)
        self._shards_lock = threading.Lock()
        self._shards: dict[int, _MetricShard] = {}

    @property
    def recent_window_seconds(self) -> int:
        return self._window_seconds

    def _shard(self) -> _MetricShard:
        tid = threading.get_ident()
        shard = self._shards.get(tid)
        if shard is not None:
            return shard
        with self._shards_lock:
            shard = self._shards.get(tid)
            if shard is None:
                shard = _MetricShard()
                self._shards[tid] = shard
            return shard

    def observe_latency(self, name: str, value_ms: float) -> None:
        now_sec = int(time.monotonic())
        shard = self._shard()
        with shard.lock:
            shard.cumulative_hist(name).observe(value_ms)
            shard.recent_hist(now_sec, name, self._window_seconds).observe(value_ms)

    def incr(self, name: str, delta: int = 1) -> None:
        if delta == 0:
            return
        shard = self._shard()
        with shard.lock:
            shard.counters[name] = shard.counters.get(name, 0) + delta

    def summarize_cumulative(self, name: str) -> PerfLatencySummary:
        with self._shards_lock:
            shards = tuple(self._shards.values())
        merged_buckets = [0] * len(_LOG_HISTOGRAM_BOUNDS_MS)
        total_count = 0
        max_value = 0.0
        for shard in shards:
            with shard.lock:
                hist = shard.cumulative_histograms.get(name)
                if hist is not None:
                    c, m = hist.merge_into(merged_buckets)
                    total_count += c
                    if m > max_value:
                        max_value = m
        return self._build_summary(merged_buckets, total_count, max_value)

    def summarize_recent(self, name: str) -> PerfLatencySummary:
        now_sec = int(time.monotonic())
        cutoff = now_sec - self._window_seconds
        with self._shards_lock:
            shards = tuple(self._shards.values())
        merged_buckets = [0] * len(_LOG_HISTOGRAM_BOUNDS_MS)
        total_count = 0
        max_value = 0.0
        for shard in shards:
            with shard.lock:
                while shard.recent_buckets and shard.recent_buckets[0][0] <= cutoff:
                    shard.recent_buckets.popleft()
                for _sec, bucket_map in shard.recent_buckets:
                    hist = bucket_map.get(name)
                    if hist is not None:
                        c, m = hist.merge_into(merged_buckets)
                        total_count += c
                        if m > max_value:
                            max_value = m
        return self._build_summary(merged_buckets, total_count, max_value)

    def snapshot_counters(self) -> dict[str, int]:
        with self._shards_lock:
            shards = tuple(self._shards.values())
        out: dict[str, int] = {}
        for shard in shards:
            with shard.lock:
                for k, v in shard.counters.items():
                    out[k] = out.get(k, 0) + v
        return out

    @staticmethod
    def _build_summary(buckets: list[int], count: int, max_value: float) -> PerfLatencySummary:
        if count <= 0:
            return PerfLatencySummary(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, max_ms=0.0)
        return PerfLatencySummary(
            count=count,
            p50_ms=_quantile_from_buckets(buckets, count, max_value, 0.50),
            p95_ms=_quantile_from_buckets(buckets, count, max_value, 0.95),
            p99_ms=_quantile_from_buckets(buckets, count, max_value, 0.99),
            max_ms=round(max_value, 4),
        )
