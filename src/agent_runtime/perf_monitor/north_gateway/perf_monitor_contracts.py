"""Stable northbound gateway contracts exposed by perf_monitor to upper callers."""
from __future__ import annotations

from typing import Protocol, runtime_checkable

from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfAnomalyRecord,
    PerfProbe,
    PerfSink,
    PerfStuckOperation,
    PerfSystemSnapshot,
)


@runtime_checkable
class PerfMonitorGateway(Protocol):
    """Stable read-only & probe registration gateway contract for backend performance monitoring."""

    @property
    def session_id(self) -> str: ...

    def snapshot(self) -> PerfSystemSnapshot: ...

    def recent_anomalies(self, limit: int = 50) -> list[PerfAnomalyRecord]: ...

    def list_stuck_operations(self, min_elapsed_ms: float | None = None) -> list[PerfStuckOperation]: ...

    def register_probe(self, probe: PerfProbe) -> None: ...

    def unregister_probe(self, probe_name: str) -> None: ...

    def register_sink(self, sink: PerfSink) -> None: ...

    def unregister_sink(self, sink: PerfSink) -> None: ...

    def record_anomaly(self, record: PerfAnomalyRecord) -> bool: ...

    def flush(self, *, timeout_seconds: float = 2.0) -> bool: ...

    async def aflush(self, *, timeout_seconds: float = 2.0) -> bool: ...

    def close(self, *, timeout_seconds: float = 2.0) -> None: ...

    async def aclose(self, *, timeout_seconds: float = 2.0) -> None: ...
