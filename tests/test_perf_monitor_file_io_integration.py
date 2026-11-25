import ast
import asyncio
import json
import os
from pathlib import Path
import threading
import time

from agent_runtime.file_io import (
    AppendChannelConfig,
    CallContext,
    Durability,
    FileIoConfig,
    FileIoFactory,
    ReadCacheConfig,
)
from agent_runtime.file_io.infrastructure import point_store
from agent_runtime.perf_monitor import (
    BasePerfSink,
    PerfHealthState,
    PerfMonitorConfig,
    PerfMonitorFactory,
    PerfRecord,
    PerfSystemSnapshot,
    PerfThresholdsConfig,
    PerfWriterConfig,
    ResourceSamplerConfig,
)


def _extract_imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def test_zero_circular_dependency_architecture_boundaries() -> None:
    base_dir = Path(__file__).resolve().parents[1] / "src" / "agent_runtime"
    file_io_dir = base_dir / "file_io"
    perf_dir = base_dir / "perf_monitor"

    # 1. file_io must never import perf_monitor
    for py_file in file_io_dir.rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("perf_monitor" in mod for mod in imports), f"file_io imports perf_monitor: {py_file}"

    # 2. perf_monitor must never import logging or file_io (except unidirectional file_io_probe & factory attach helper)
    for py_file in perf_dir.rglob("*.py"):
        rel = py_file.relative_to(perf_dir).as_posix()
        imports = _extract_imported_modules(py_file)
        assert not any(mod == "logging" or mod.startswith("logging.") for mod in imports), (
            f"perf_monitor must not depend on logging framework: {py_file}"
        )
        if rel not in ("infrastructure/file_io_probe.py", "perf_monitor_factory.py", "__init__.py"):
            assert not any("file_io" in mod for mod in imports), (
                f"core perf_monitor file must stay independent of file_io: {py_file}"
            )

    # 3. Four-layer isolation inside perf_monitor
    for py_file in (perf_dir / "north_gateway").rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("infrastructure" in mod for mod in imports)
    for py_file in (perf_dir / "infrastructure").rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("north_gateway" in mod for mod in imports)


def test_perf_monitor_with_100_concurrent_file_io_workload_and_jsonl(tmp_path: Path) -> None:
    perf_log = tmp_path / "logs" / "backend-performance.jsonl"
    hotspot = tmp_path / "hot.json"
    hotspot.write_bytes(b'{"k":1}')
    old_ns = time.time_ns() - 10_000_000_000
    os.utime(hotspot, ns=(old_ns, old_ns))

    class _CountingSink(BasePerfSink):
        def __init__(self) -> None:
            self.snapshots: list[PerfSystemSnapshot] = []
            self.records: list[PerfRecord] = []

        def on_snapshot(self, snapshot: PerfSystemSnapshot) -> None:
            self.snapshots.append(snapshot)

        def on_record(self, record: PerfRecord) -> None:
            self.records.append(record)

    async def run() -> None:
        sink = _CountingSink()
        perf_cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(
                log_path=perf_log,
                batch_size=50,
                flush_interval_ms=25,
            ),
            sampler=ResourceSamplerConfig(enabled=True, sample_interval_seconds=0.05),
            thresholds=PerfThresholdsConfig(),
            enable_event_loop_probe=True,
            event_loop_sample_interval_seconds=0.02,
        )
        fio_cfg = FileIoConfig(read_cache=ReadCacheConfig(enabled=True, hot_mtime_bypass_seconds=1.0))

        async with FileIoFactory.create(fio_cfg) as fio:
            async with PerfMonitorFactory.create_gateway(perf_cfg, sinks=[sink], auto_start=False) as perf_gw:
                # Attach file_io unidirectionally using public service + hub or adapter
                from agent_runtime.perf_monitor import FileIoPerfAdapter

                adapter = FileIoPerfAdapter.attach(
                    perf_gw._hub,  # verify gateway wraps hub cleanly too
                    fio,
                )
                try:
                    ch = await fio.open_append_channel(
                        tmp_path / "audit.jsonl",
                        AppendChannelConfig(
                            channel_id="perf-test-ch",
                            durability=Durability.GROUP_SYNC,
                            flush_interval_ms=10,
                            group_commit_window_ms=5,
                        ),
                    )

                    # Warm cache once before burst so concurrent reads also exercise cache hits
                    warm = await fio.read(hotspot, ctx=CallContext(caller_id="warmup"))
                    assert warm.data == b'{"k":1}'

                    async def worker(idx: int) -> None:
                        ctx = CallContext(caller_id=f"caller-{idx:03d}")
                        await fio.read(hotspot, ctx=ctx)
                        await fio.atomic_write(
                            tmp_path / f"work/w_{idx:03d}.txt",
                            f"payload-{idx}".encode("utf-8"),
                            durability=Durability.BUFFERED,
                            ctx=ctx,
                        )
                        await ch.append(f"event-{idx}\n".encode("utf-8"), ctx=ctx)

                    await asyncio.gather(*(worker(i) for i in range(100)))
                    await ch.flush()
                    await asyncio.sleep(0.1)

                    snap = perf_gw.snapshot()
                    assert "file_io" in snap.probes
                    assert "event_loop" in snap.probes
                    fio_probe = snap.probes["file_io"]
                    total_ops_accounted = (
                        fio_probe.stage_latencies["os_syscall_exec_ms"].count
                        + fio_probe.gauges["singleflight_saved_total"]
                    )
                    assert total_ops_accounted >= 200
                    assert fio_probe.gauges["cache_hit_ratio"] > 0.0
                    assert snap.process.rss_bytes is not None and snap.process.rss_bytes > 0
                    assert await perf_gw.aflush(timeout_seconds=2.0) is True
                finally:
                    adapter.detach()

        assert len(sink.snapshots) >= 1
        assert perf_log.exists()
        lines = [json.loads(line) for line in perf_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        names = {row["name"] for row in lines}
        assert "process.resources" in names
        assert "file_io.summary" in names
        assert "event_loop.summary" in names
        assert "perf_monitor.writer_health" in names
        for row in lines:
            assert row["schema_version"] == 1
            assert row["source"] == "backend"
            assert "timestamp" in row and "monotonic_ms" in row

    asyncio.run(run())


def test_file_io_slow_stuck_and_anti_deadlock_jsonl_flush(
    tmp_path: Path,
    monkeypatch,
) -> None:
    target = tmp_path / "blocked.txt"
    target.write_bytes(b"hello")
    perf_log = tmp_path / "perf.jsonl"

    entered = threading.Event()
    release = threading.Event()
    orig_read_sync = point_store.PointStore._read_sync

    def blocked_read(self, path, offset, length, use_cache):
        entered.set()
        release.wait(timeout=5.0)
        time.sleep(0.03)
        return orig_read_sync(self, path, offset, length, use_cache)

    monkeypatch.setattr(point_store.PointStore, "_read_sync", blocked_read)

    async def run() -> None:
        from agent_runtime.file_io import TelemetryConfig

        fio_cfg = FileIoConfig(
            telemetry=TelemetryConfig(
                slow_os_syscall_exec_ms=15.0,
                degraded_stuck_seconds=0.02,
            )
        )
        perf_cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(log_path=perf_log, batch_size=10, flush_interval_ms=20),
            sampler=ResourceSamplerConfig(enabled=True, sample_interval_seconds=0.03),
            thresholds=PerfThresholdsConfig(stuck_op_min_elapsed_ms=20.0),
        )

        async with FileIoFactory.create(fio_cfg) as fio:
            async with PerfMonitorFactory.create(perf_cfg) as hub:
                adapter = PerfMonitorFactory.attach_file_io(hub, fio)
                read_task = asyncio.create_task(
                    fio.read(target, ctx=CallContext(caller_id="stuck-caller"))
                )
                for _ in range(100):
                    if entered.is_set():
                        break
                    await asyncio.sleep(0.005)
                assert entered.is_set()
                await asyncio.sleep(0.04)

                # While file_io worker is completely stalled, PerfHub must STILL inspect stuck ops & write JSONL without deadlocking
                stuck = hub.list_stuck_operations(min_elapsed_ms=15.0)
                assert len(stuck) == 1
                assert stuck[0].probe_name == "file_io"
                assert stuck[0].caller_id == "stuck-caller"
                assert stuck[0].worker_thread and stuck[0].worker_thread.startswith("fio-fast")

                snap_during = hub.snapshot()
                assert snap_during.health_state in (PerfHealthState.DEGRADED, PerfHealthState.OVERLOADED)
                assert snap_during.primary_bottleneck in ("file_io_degraded", "file_io_overloaded")
                assert await hub.aflush(timeout_seconds=2.0) is True

                release.set()
                await read_task
                await hub.aflush(timeout_seconds=2.0)

                anomalies = hub.recent_anomalies()
                assert any(a.name == "file_io.slow_op" for a in anomalies)
                assert any(a.name == "file_io.health_changed" for a in anomalies)

                adapter.detach()
                assert "file_io" not in hub.list_probes()

        rows = [json.loads(line) for line in perf_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        row_names = {r["name"] for r in rows}
        assert "file_io.slow_op" in row_names
        assert "file_io.health_changed" in row_names
        assert "perf_monitor.health_changed" in row_names

    asyncio.run(run())


def test_file_io_slow_op_storm_throttling_and_suppression_counter(
    tmp_path: Path,
    monkeypatch,
) -> None:
    target = tmp_path / "storm.txt"
    target.write_bytes(b"payload")
    orig_read_sync = point_store.PointStore._read_sync

    def slightly_slow_read(self, path, offset, length, use_cache):
        time.sleep(0.012)
        return orig_read_sync(self, path, offset, length, use_cache)

    monkeypatch.setattr(point_store.PointStore, "_read_sync", slightly_slow_read)

    async def run() -> None:
        from agent_runtime.file_io import TelemetryConfig

        fio_cfg = FileIoConfig(telemetry=TelemetryConfig(slow_os_syscall_exec_ms=5.0))
        perf_cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(log_path=tmp_path / "throttle.jsonl", flush_interval_ms=20),
            sampler=ResourceSamplerConfig(enabled=False),
        )
        async with FileIoFactory.create(fio_cfg) as fio:
            async with PerfMonitorFactory.create(perf_cfg) as hub:
                adapter = PerfMonitorFactory.attach_file_io(
                    hub,
                    fio,
                    slow_op_throttle_window_seconds=0.5,
                )
                try:
                    for idx in range(12):
                        await fio.read(target, use_cache=False, ctx=CallContext(caller_id=f"c-{idx}"))

                    anomalies_during = [a for a in hub.recent_anomalies(50) if a.name == "file_io.slow_op"]
                    snap_during = hub.snapshot().probes["file_io"]
                    assert len(anomalies_during) <= 2
                    assert snap_during.gauges["slow_op_suppressed_total"] >= 10

                    await asyncio.sleep(0.55)
                    await fio.read(target, use_cache=False, ctx=CallContext(caller_id="after-window"))

                    anomalies_after = [a for a in hub.recent_anomalies(50) if a.name == "file_io.slow_op"]
                    latest = anomalies_after[0]
                    assert latest.context["dominant_stage"] == "os_syscall_exec_ms"
                    assert latest.context["suppressed_since_last"] >= 10
                finally:
                    adapter.detach()

    asyncio.run(run())
