from __future__ import annotations

import threading
import time
from collections import deque, OrderedDict
from typing import Any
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


class RuntimeNetworkMonitor:
    """纯内存实时网络与 SSE 状态监控器（已下线冗余的 network-backend.jsonl 磁盘写线程）。"""

    def __init__(self) -> None:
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

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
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

    def record(self, event: dict[str, Any]) -> None:
        event_type = str(event.get("type") or "")
        duration_ms = event.get("duration_ms")
        status_code = event.get("status_code")
        is_slow = isinstance(duration_ms, (int, float)) and duration_ms >= 1000
        is_error = (
            bool(event.get("error_type"))
            or "error" in event_type
            or "overflow" in event_type
            or (isinstance(status_code, int) and status_code >= 400)
        )
        with self._lock:
            if is_slow:
                self._slow_http_requests += 1
            if is_error:
                self._error_http_requests += 1
            if not is_slow and not is_error and not event_type.startswith("sse."):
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
