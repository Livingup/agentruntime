from __future__ import annotations

import math
import threading
import time
from bisect import bisect_left
from collections import deque, OrderedDict
from contextvars import ContextVar, Token
from typing import Any, Callable
from uuid import uuid4

NETWORK_LOG_MAX_BYTES = 10 * 1024 * 1024
NETWORK_LOG_MAX_FILES = 5
NETWORK_LOG_QUEUE_SIZE = 2000
NETWORK_LOG_BATCH_SIZE = 100
NETWORK_LOG_FLUSH_INTERVAL_SECONDS = 1.0
NETWORK_SNAPSHOT_INTERVAL_SECONDS = 10.0
NETWORK_MAX_STRING_LENGTH = 500
AUTH_FAILURE_LOG_SAMPLE_WINDOW_SECONDS = 60.0
AUTH_FAILURE_LOG_SAMPLE_MAX_KEYS = 512


HTTP_METRICS_WINDOW_SECONDS = 60
HTTP_METRICS_MAX_ROUTES = 128
HTTP_LATENCY_BOUNDS_MS = (10, 50, 100, 250, 500, 1000, 2000, 5000, 10000)


class _HttpStats:
    def __init__(self) -> None:
        self.requests = 0
        self.errors = 0
        self.slow = 0
        self.counts = [0] * (len(HTTP_LATENCY_BOUNDS_MS) + 1)
        self.sum_ms = 0.0
        self.max_ms = 0.0

    def observe(self, duration: Any, *, error: bool, slow: bool) -> None:
        self.requests += 1
        self.errors += int(error)
        self.slow += int(slow)
        if isinstance(duration, (int, float)) and not isinstance(duration, bool) and math.isfinite(duration) and duration >= 0:
            self.counts[bisect_left(HTTP_LATENCY_BOUNDS_MS, duration)] += 1
            self.sum_ms += duration
            self.max_ms = max(self.max_ms, duration)

    def merge(self, other: _HttpStats) -> None:
        self.requests += other.requests
        self.errors += other.errors
        self.slow += other.slow
        self.counts = [left + right for left, right in zip(self.counts, other.counts)]
        self.sum_ms += other.sum_ms
        self.max_ms = max(self.max_ms, other.max_ms)

    def snapshot(self) -> dict[str, Any]:
        count = sum(self.counts)

        def upper_bound(percentile: float) -> int | None:
            if not count:
                return None
            rank = math.ceil(count * percentile)
            cumulative = 0
            for bound, bucket_count in zip((*HTTP_LATENCY_BOUNDS_MS, None), self.counts):
                cumulative += bucket_count
                if cumulative >= rank:
                    return bound
            return None

        return {
            "requests": self.requests, "errors": self.errors, "slow": self.slow,
            "latency_count": count, "bucket_upper_bounds_ms": [*HTTP_LATENCY_BOUNDS_MS, None],
            "bucket_counts": list(self.counts), "histogram_kind": "non_cumulative",
            "p50_upper_bound_ms": upper_bound(0.5), "p95_upper_bound_ms": upper_bound(0.95),
            "mean_ms": round(self.sum_ms / count, 3) if count else None,
            "max_ms": round(self.max_ms, 3) if count else None,
        }


class RuntimeNetworkMonitor:
    """纯内存实时网络与 SSE 状态监控器（已下线冗余的 network-backend.jsonl 磁盘写线程）。"""

    def __init__(self, *, clock: Callable[[], float] | None = None) -> None:
        self._clock = clock or time.monotonic
        self._http_lifetime = _HttpStats()
        self._http_windows: deque[tuple[int, _HttpStats]] = deque()
        self._http_routes: dict[tuple[str, str], _HttpStats] = {}
        self._cancelled_http_requests = 0
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=256)
        self._recent_anomalies: deque[dict[str, Any]] = deque(maxlen=128)
        self._lock = threading.RLock()
        self._active_http_requests = 0
        self._active_sse_connections = 0
        self._total_http_requests = 0
        self._slow_http_requests = 0
        self._error_http_requests = 0
        self._dropped_log_records = 0
        self._event_hub_subscribers = 0
        self._event_hub_queue_full_count = 0
        self._auth_failure_windows: OrderedDict[str, tuple[float, int]] = OrderedDict()
        self._suppressed_auth_failure_records = 0

    def start(self) -> None:
        return None

    def stop(self) -> None:
        return None

    def begin_http_request(self) -> int:
        with self._lock:
            self._active_http_requests += 1
            self._total_http_requests += 1
            return self._active_http_requests

    def end_http_request(self) -> int:
        with self._lock:
            self._active_http_requests = max(self._active_http_requests - 1, 0)
            return self._active_http_requests

    def begin_sse_connection(self) -> int:
        with self._lock:
            self._active_sse_connections += 1
            return self._active_sse_connections

    def end_sse_connection(self) -> int:
        with self._lock:
            self._active_sse_connections = max(self._active_sse_connections - 1, 0)
            return self._active_sse_connections

    def event_hub_subscribed(self) -> int:
        with self._lock:
            self._event_hub_subscribers += 1
            return self._event_hub_subscribers

    def event_hub_unsubscribed(self) -> int:
        with self._lock:
            self._event_hub_subscribers = max(self._event_hub_subscribers - 1, 0)
            return self._event_hub_subscribers

    def event_hub_queue_full(self, count: int = 1) -> int:
        with self._lock:
            self._event_hub_queue_full_count += max(count, 0)
            return self._event_hub_queue_full_count

    def _recent_http_stats(self) -> _HttpStats:
        cutoff = int(self._clock()) - HTTP_METRICS_WINDOW_SECONDS
        while self._http_windows and self._http_windows[0][0] <= cutoff:
            self._http_windows.popleft()
        result = _HttpStats()
        for _, stats in self._http_windows:
            result.merge(stats)
        return result

    def http_metrics_snapshot(self, *, include_routes: bool = False, limit: int = 20) -> dict[str, Any]:
        with self._lock:
            result = {
                "phase": "response.headers", "population": "all_observed_http_results",
                "window_seconds": HTTP_METRICS_WINDOW_SECONDS, "bucket_seconds": 1,
                "lifetime": self._http_lifetime.snapshot(),
                "recent": self._recent_http_stats().snapshot(),
                "route_limit": HTTP_METRICS_MAX_ROUTES,
            }
            if include_routes:
                result["routes"] = [
                    {"method": method, "route": route, **stats.snapshot()}
                    for (method, route), stats in sorted(
                        self._http_routes.items(), key=lambda item: item[1].requests, reverse=True,
                    )[:max(1, min(int(limit), 100))]
                ]
            return result

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            recent = self._recent_http_stats()
            return {
                "completed_http_requests": self._http_lifetime.requests,
                "cancelled_http_requests": self._cancelled_http_requests,
                "recent_error_http_requests": recent.errors,
                "recent_slow_http_requests": recent.slow,
                "http_metrics_window_seconds": HTTP_METRICS_WINDOW_SECONDS,
                "active_http_requests": self._active_http_requests,
                "active_sse_connections": self._active_sse_connections,
                "total_http_requests": self._total_http_requests,
                "slow_http_requests": self._slow_http_requests,
                "error_http_requests": self._error_http_requests,
                "event_hub_subscribers": self._event_hub_subscribers,
                "event_hub_queue_full_count": self._event_hub_queue_full_count,
                "dropped_log_records": self._dropped_log_records,
                "queued_log_records": 0,
                "suppressed_auth_failure_records": self._suppressed_auth_failure_records,
            }

    def recent_anomalies(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._recent_anomalies)
        return items[-max(int(limit), 1) :]

    def admit_auth_failure_record(self, key: str, *, now: float | None = None) -> tuple[bool, int]:
        with self._lock:
            t = time.monotonic() if now is None else now
            existing = self._auth_failure_windows.get(key)
            if existing is None or (t - existing[0]) >= AUTH_FAILURE_LOG_SAMPLE_WINDOW_SECONDS:
                prev_suppressed = existing[1] if existing is not None else 0
                self._auth_failure_windows[key] = (t, 0)
                self._auth_failure_windows.move_to_end(key)
                if len(self._auth_failure_windows) > AUTH_FAILURE_LOG_SAMPLE_MAX_KEYS:
                    self._auth_failure_windows.popitem(last=False)
                return True, prev_suppressed
            start_time, suppressed_count = existing
            self._auth_failure_windows[key] = (start_time, suppressed_count + 1)
            self._suppressed_auth_failure_records += 1
            return False, 0

    def record(self, event: dict[str, Any], *, retain: bool = True) -> None:
        event_type = str(event.get("type") or "")
        duration_ms = event.get("duration_ms")
        status_code = event.get("status", event.get("status_code"))
        is_http_result = event_type in {"http.request.end", "http.request.error"}
        # SSE lifetime and time to the first business event are not HTTP latency.
        is_slow = (
            is_http_result
            and isinstance(duration_ms, (int, float))
            and not isinstance(duration_ms, bool)
            and math.isfinite(duration_ms)
            and duration_ms >= 1000
        )
        is_error = (
            bool(event.get("error_type"))
            or event_type.endswith((".error", ".failed", ".timeout"))
            or "overflow" in event_type
            or (isinstance(status_code, int) and status_code >= 400)
        )
        with self._lock:
            if is_http_result:
                self._http_lifetime.observe(duration_ms, error=is_error, slow=is_slow)
                second = int(self._clock())
                while self._http_windows and self._http_windows[0][0] <= second - HTTP_METRICS_WINDOW_SECONDS:
                    self._http_windows.popleft()
                if not self._http_windows or self._http_windows[-1][0] != second:
                    self._http_windows.append((second, _HttpStats()))
                self._http_windows[-1][1].observe(duration_ms, error=is_error, slow=is_slow)
                method = str(event.get("method") or "OTHER").upper()
                if method not in {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}:
                    method = "OTHER"
                route = str(event.get("route") or "<middleware-or-unmatched>")[:160]
                key = (method, route)
                if key not in self._http_routes and len(self._http_routes) >= HTTP_METRICS_MAX_ROUTES - 1:
                    key = ("OTHER", "<other-routes>")
                if key not in self._http_routes:
                    self._http_routes[key] = _HttpStats()
                self._http_routes[key].observe(duration_ms, error=is_error, slow=is_slow)
            elif event_type == "http.request.cancelled":
                self._cancelled_http_requests += 1
            if is_slow:
                self._slow_http_requests += 1
            if is_http_result and is_error:
                self._error_http_requests += 1
            if not retain or (not is_slow and not is_error and not event_type.startswith("sse.")):
                return
        record = _sanitize_record({
            **event,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()) + f".{int((time.time() % 1) * 1000):03d}",
        })
        with self._lock:
            self._recent_events.append(record)
            if is_slow or is_error:
                self._recent_anomalies.append(record)


runtime_network_monitor = RuntimeNetworkMonitor()


_CURRENT_NETWORK_TRACE_ID: ContextVar[str | None] = ContextVar(
    "runtime_network_trace_id",
    default=None,
)


def get_current_trace_id() -> str | None:
    """Return the active HTTP request trace_id bound to this context, if any."""
    return _CURRENT_NETWORK_TRACE_ID.get()


def set_current_trace_id(trace_id: str | None) -> Token[str | None]:
    """Bind the active HTTP request trace_id to this execution context."""
    return _CURRENT_NETWORK_TRACE_ID.set(trace_id)


def reset_current_trace_id(token: Token[str | None]) -> None:
    """Restore the previous HTTP request trace_id binding."""
    _CURRENT_NETWORK_TRACE_ID.reset(token)


def new_network_trace_id(prefix: str = "backend") -> str:
    return f"{prefix}-{uuid4().hex[:16]}"


def _sanitize_record(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, list):
        return [_sanitize_record(item) for item in value[:20]]
    if isinstance(value, str):
        return _sanitize_string(value)
    if not isinstance(value, dict):
        return value
    result: dict[str, Any] = {}
    for key, raw_value in value.items():
        lower_key = str(key).lower()
        if "body" in lower_key or "payload" in lower_key:
            continue
        if "authorization" in lower_key or "cookie" in lower_key:
            continue
        result[str(key)] = _sanitize_record(raw_value)
    return result


def _sanitize_string(value: str) -> str:
    trimmed = value if len(value) <= NETWORK_MAX_STRING_LENGTH else f"{value[:NETWORK_MAX_STRING_LENGTH]}…"
    for marker in ("api_key=", "apikey=", "token=", "access_token=", "refresh_token=", "key="):
        index = trimmed.lower().find(marker)
        if index >= 0:
            end = trimmed.find("&", index)
            if end < 0:
                return f"{trimmed[:index + len(marker)]}<redacted>"
            return f"{trimmed[:index + len(marker)]}<redacted>{trimmed[end:]}"
    return trimmed
