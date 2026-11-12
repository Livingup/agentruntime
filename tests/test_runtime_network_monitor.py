from __future__ import annotations

import pytest

from agent_runtime.runtime_network_monitor import RuntimeNetworkMonitor


@pytest.mark.parametrize("status_field", ["status", "status_code"])
@pytest.mark.parametrize("status", [401, 422, 500])
def test_http_status_errors_are_counted(status_field: str, status: int) -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.end", status_field: status, "duration_ms": 12})

    assert monitor.snapshot()["error_http_requests"] == 1
    assert monitor.snapshot()["slow_http_requests"] == 0
    assert len(monitor.recent_anomalies()) == 1


@pytest.mark.parametrize("event_type", ["sse.open", "sse.first_event", "sse.close"])
def test_sse_lifetime_and_idle_wait_are_not_slow_http(event_type: str) -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": event_type, "status": 200, "duration_ms": 60_000})

    assert monitor.snapshot()["slow_http_requests"] == 0
    assert monitor.snapshot()["error_http_requests"] == 0
    assert monitor.recent_anomalies() == []


@pytest.mark.parametrize("event_type", ["sse.error", "event_hub.queue_overflow"])
def test_stream_errors_remain_anomalies_without_inflating_http_errors(event_type: str) -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": event_type, "duration_ms": 5_000, "error_type": "StreamError"})

    assert monitor.snapshot()["slow_http_requests"] == 0
    assert monitor.snapshot()["error_http_requests"] == 0
    assert monitor.recent_anomalies()[0]["type"] == event_type


def test_slow_success_is_not_an_http_failure() -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.end", "status": 201, "duration_ms": 4_605})

    assert monitor.snapshot()["slow_http_requests"] == 1
    assert monitor.snapshot()["error_http_requests"] == 0


def test_transport_exception_counts_without_http_status() -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.error", "error_type": "ConnectionError", "duration_ms": 1_000})

    assert monitor.snapshot()["slow_http_requests"] == 1
    assert monitor.snapshot()["error_http_requests"] == 1


def test_start_event_does_not_increment_terminal_counters() -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.start", "duration_ms": 2_000})

    assert monitor.snapshot()["slow_http_requests"] == 0
    assert monitor.snapshot()["error_http_requests"] == 0


def test_http_status_is_the_canonical_field() -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.end", "status": 200, "status_code": 500, "duration_ms": 12})

    assert monitor.snapshot()["error_http_requests"] == 0


@pytest.mark.parametrize("duration", [float("inf"), float("nan"), -1, None])
def test_invalid_durations_do_not_create_slow_requests(duration: float | None) -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.record({"type": "http.request.end", "status": 200, "duration_ms": duration})

    assert monitor.snapshot()["slow_http_requests"] == 0
    assert monitor.http_metrics_snapshot()["lifetime"]["latency_count"] == 0


def test_sampling_does_not_change_full_population_counts() -> None:
    monitor = RuntimeNetworkMonitor(clock=lambda: 10)
    for _ in range(20):
        monitor.begin_http_request()
        monitor.end_http_request()
        monitor.record({"type": "http.request.end", "status": 200, "duration_ms": 12})
    for _ in range(3):
        admitted, _ = monitor.admit_auth_failure_record("GET /api/private", now=10)
        monitor.begin_http_request()
        monitor.end_http_request()
        monitor.record({"type": "http.request.end", "status": 401, "duration_ms": 12}, retain=admitted)
    snapshot = monitor.snapshot()
    assert snapshot["total_http_requests"] == snapshot["completed_http_requests"] == 23
    assert snapshot["active_http_requests"] == 0
    assert snapshot["error_http_requests"] == 3
    assert snapshot["suppressed_auth_failure_records"] == 2
    assert len(monitor.recent_anomalies()) == 1
    metrics = monitor.http_metrics_snapshot()["lifetime"]
    assert metrics["latency_count"] == 23
    assert metrics["p95_upper_bound_ms"] == 50


def test_recent_histogram_expires_without_resetting_lifetime_counts() -> None:
    now = 0
    monitor = RuntimeNetworkMonitor(clock=lambda: now)
    for second in range(121):
        now = second
        monitor.record({
            "type": "http.request.end", "status": 500 if second == 0 else 200,
            "duration_ms": 4_000 if second == 0 else 10,
        })
    metrics = monitor.http_metrics_snapshot()
    assert metrics["lifetime"]["requests"] == 121
    assert metrics["lifetime"]["errors"] == 1
    assert metrics["lifetime"]["p95_upper_bound_ms"] == 10
    assert metrics["recent"]["requests"] == 60
    assert metrics["recent"]["errors"] == 0
    assert len(monitor._http_windows) <= 60
    assert monitor.snapshot()["recent_error_http_requests"] == 0
    now = 200
    assert monitor.http_metrics_snapshot()["recent"]["requests"] == 0


def test_route_cardinality_and_diagnostic_output_are_bounded() -> None:
    monitor = RuntimeNetworkMonitor()
    for index in range(300):
        monitor.record({
            "type": "http.request.end", "status": 200, "duration_ms": 12,
            "method": "GET", "route": f"/api/resource-{index}",
        })
    assert len(monitor._http_routes) == 128
    assert sum(stats.requests for stats in monitor._http_routes.values()) == 300
    assert "routes" not in monitor.http_metrics_snapshot()
    routes = monitor.http_metrics_snapshot(include_routes=True, limit=1)["routes"]
    assert len(routes) == 1
    assert routes[0]["route"] == "<other-routes>"
    assert routes[0]["requests"] == 173


def test_cancelled_request_is_not_an_error_or_latency_sample() -> None:
    monitor = RuntimeNetworkMonitor()
    monitor.begin_http_request()
    monitor.end_http_request()
    monitor.record({"type": "http.request.cancelled"}, retain=False)
    snapshot = monitor.snapshot()
    assert snapshot["active_http_requests"] == 0
    assert snapshot["cancelled_http_requests"] == 1
    assert snapshot["completed_http_requests"] == snapshot["error_http_requests"] == 0


def test_event_loop_recent_status_expires_but_lifetime_max_remains(monkeypatch) -> None:
    from types import SimpleNamespace
    from agent_runtime.runtime_health import EventLoopLagMonitor

    now = 100.0
    monkeypatch.setattr("agent_runtime.runtime_health.time.perf_counter", lambda: now)
    monitor = EventLoopLagMonitor()
    monitor._task = SimpleNamespace(done=lambda: False)
    monitor._last_tick_mono = 100
    monitor._last_blocked_tick_mono = 90
    monitor._last_slow_tick_mono = 95
    monitor._max_lag_seconds = 12
    monitor._last_lag_seconds = 0.001
    snapshot = monitor.snapshot()
    assert snapshot["status"] == "blocked_recently"
    assert snapshot["last_tick_status"] == "ok"
    assert snapshot["last_tick_age_ms"] == 0
    now = 391
    assert monitor.snapshot()["status"] == "slow_recently"
    now = 401
    snapshot = monitor.snapshot()
    assert snapshot["status"] == "ok"
    assert snapshot["max_lag_ms"] == 12_000
    assert snapshot["last_tick_age_ms"] == 301_000


def test_network_health_does_not_treat_lifetime_sampling_counts_as_current_errors() -> None:
    from agent_runtime.runtime_health import runtime_concurrency_health_snapshot

    def health(recent_errors):
        return runtime_concurrency_health_snapshot(
            event_loop_snapshot={"monitor_running": True, "status": "ok", "status_scope": "recent_window"},
            network_snapshot={
                "error_http_requests": 100, "recent_error_http_requests": recent_errors,
                "suppressed_auth_failure_records": 100,
            },
            runtime_task_summary={}, blocking_scheduler_snapshot={},
        )

    assert health(0)["status"] == "ok"
    assert health(0)["signals"]["network"]["reported_failures"] is False
    assert health(1)["status"] == "attention"
