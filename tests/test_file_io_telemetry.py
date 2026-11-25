import asyncio
import threading
import time
from pathlib import Path

from agent_runtime.file_io import (
    BaseTelemetryObserver,
    CallContext,
    FileIoConfig,
    FileIoFactory,
    HealthState,
    IoSpanRecord,
    SlowIoRecord,
    TelemetryConfig,
    render_prometheus_metrics,
)
from agent_runtime.file_io.infrastructure import point_store


class _RecordingObserver(BaseTelemetryObserver):
    def __init__(self) -> None:
        self.snapshots = []
        self.slow_ops: list[SlowIoRecord] = []
        self.health_changes: list[tuple[HealthState, HealthState, list[str]]] = []
        self.spans: list[IoSpanRecord] = []

    def on_metrics_snapshot(self, snapshot) -> None:
        self.snapshots.append(snapshot)

    def on_slow_operation(self, record: SlowIoRecord) -> None:
        self.slow_ops.append(record)

    def on_health_state_changed(self, prev: HealthState, curr: HealthState, reasons: list[str]) -> None:
        self.health_changes.append((prev, curr, reasons))

    def on_span_finished(self, span: IoSpanRecord) -> None:
        self.spans.append(span)


class _BrokenObserver(BaseTelemetryObserver):
    def on_slow_operation(self, record: SlowIoRecord) -> None:
        del record
        raise RuntimeError("observer failure must be isolated")

    def on_span_finished(self, span: IoSpanRecord) -> None:
        del span
        raise ValueError("broken span handler")


def test_telemetry_4_stages_slow_ring_inflight_and_observer_isolation(
    tmp_path: Path,
    monkeypatch,
) -> None:
    target = tmp_path / "slow.txt"
    target.write_bytes(b"abc")

    entered = threading.Event()
    release = threading.Event()
    orig_read_sync = point_store.PointStore._read_sync

    def slow_read(self, path, offset, length, use_cache):
        entered.set()
        release.wait(timeout=5.0)
        time.sleep(0.025)
        return orig_read_sync(self, path, offset, length, use_cache)

    monkeypatch.setattr(point_store.PointStore, "_read_sync", slow_read)

    async def run() -> None:
        rec_obs = _RecordingObserver()
        broken_obs = _BrokenObserver()
        cfg = FileIoConfig(
            telemetry=TelemetryConfig(
                slow_os_syscall_exec_ms=10.0,
                slow_ring_capacity=2,
                degraded_stuck_seconds=0.02,
            )
        )
        async with FileIoFactory.create(cfg, observers=[rec_obs, broken_obs]) as fio:
            t = asyncio.create_task(fio.read(target, ctx=CallContext(caller_id="diag-caller", trace_id="tr-1")))
            for _ in range(100):
                if entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert entered.is_set()
            await asyncio.sleep(0.03)

            stuck = fio.telemetry.list_stuck_operations(min_elapsed_ms=20.0)
            assert len(stuck) == 1
            assert stuck[0].caller_id == "diag-caller"
            assert stuck[0].phase == "executing"
            assert stuck[0].worker_thread and stuck[0].worker_thread.startswith("fio-fast")

            # Snapshot while stuck > degraded_stuck_seconds transitions health to DEGRADED
            snap_during = fio.telemetry.snapshot()
            assert snap_during.health_state in (HealthState.DEGRADED, HealthState.OVERLOADED)

            release.set()
            res = await t
            assert res.data == b"abc"

            # Trigger 3 more slow ops to verify SlowOpRing capacity=2 drops oldest and increments telemetry_dropped_total
            monkeypatch.setattr(point_store.PointStore, "_read_sync", lambda self, p, o, l, u: (time.sleep(0.015), orig_read_sync(self, p, o, l, u))[1])
            for i in range(3):
                await fio.read(target, use_cache=False, ctx=CallContext(caller_id=f"slow-{i}"))

            snap = fio.telemetry.snapshot()
            for stage in ("fair_queue_wait_ms", "pool_queue_wait_ms", "path_lock_wait_ms", "os_syscall_exec_ms"):
                assert stage in snap.stage_latencies
                assert snap.stage_latencies[stage].count >= 4

            assert snap.stage_latencies["os_syscall_exec_ms"].max_ms >= 10.0
            assert len(fio.telemetry.recent_slow_operations(limit=10)) == 2
            assert snap.telemetry_dropped_total >= 2
            assert snap.observer_error_total >= 2
            assert len(rec_obs.slow_ops) >= 4
            assert len(rec_obs.spans) >= 4
            assert len(rec_obs.health_changes) >= 1

            prom_text = fio.telemetry.prometheus_metrics()
            assert "file_io_health_state" in prom_text
            assert "file_io_stage_latency_ms" in prom_text
            assert render_prometheus_metrics(snap)

    asyncio.run(run())


def test_telemetry_push_loop_registration_and_shutdown(tmp_path: Path) -> None:
    del tmp_path

    async def run() -> None:
        obs = _RecordingObserver()
        cfg = FileIoConfig(telemetry=TelemetryConfig(push_interval_seconds=0.02))
        async with FileIoFactory.create(cfg, observers=[obs]) as fio:
            assert fio is not None
            await asyncio.sleep(0.06)
        assert len(obs.snapshots) >= 1

    asyncio.run(run())
