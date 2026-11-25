"""Stateless northbound gateway adapter delegating strictly to PerfHub."""
from __future__ import annotations

from typing import Any

from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfProbe,
    PerfSink,
    PerfStuckOperation,
    PerfSystemSnapshot,
)
from agent_runtime.perf_monitor.perf_monitor_service import PerfHub


class PerfMonitorGatewayImpl:
    """Thin northbound adapter delegating performance monitoring operations to PerfHub."""

    def __init__(self, hub: PerfHub) -> None:
        self._hub = hub

    @property
    def session_id(self) -> str:
        return self._hub.session_id

    def snapshot(self) -> PerfSystemSnapshot:
        return self._hub.snapshot()

    def recent_anomalies(self, limit: int = 50) -> list[PerfAnomalyRecord]:
        return self._hub.recent_anomalies(limit=limit)

    def list_stuck_operations(self, min_elapsed_ms: float | None = None) -> list[PerfStuckOperation]:
        return self._hub.list_stuck_operations(min_elapsed_ms=min_elapsed_ms)

    def register_probe(self, probe: PerfProbe) -> None:
        self._hub.register_probe(probe)

    def unregister_probe(self, probe_name: str) -> None:
        self._hub.unregister_probe(probe_name)

    def register_sink(self, sink: PerfSink) -> None:
        self._hub.register_sink(sink)

    def unregister_sink(self, sink: PerfSink) -> None:
        self._hub.unregister_sink(sink)

    def record_anomaly(self, record: PerfAnomalyRecord) -> bool:
        return self._hub.record_anomaly(record)

    def flush(self, *, timeout_seconds: float = 2.0) -> bool:
        return self._hub.flush(timeout_seconds=timeout_seconds)

    async def aflush(self, *, timeout_seconds: float = 2.0) -> bool:
        return await self._hub.aflush(timeout_seconds=timeout_seconds)

    def close(self, *, timeout_seconds: float = 2.0) -> None:
        self._hub.close(timeout_seconds=timeout_seconds)

    async def aclose(self, *, timeout_seconds: float = 2.0) -> None:
        await self._hub.aclose(timeout_seconds=timeout_seconds)

    def __enter__(self) -> PerfMonitorGatewayImpl:
        self._hub.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()

    async def __aenter__(self) -> PerfMonitorGatewayImpl:
        await self._hub.start_async()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()
