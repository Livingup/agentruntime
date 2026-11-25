import asyncio
import gc
import json
import os
import threading
import time
from pathlib import Path

from agent_runtime.perf_monitor import (
    BasePerfSink,
    PerfAnomalyRecord,
    PerfCategory,
    PerfHealthState,
    PerfMonitorConfig,
    PerfMonitorFactory,
    PerfProbeSnapshot,
    PerfRecord,
    PerfSeverity,
    PerfThresholdsConfig,
    PerfWriterConfig,
    ResourceSamplerConfig,
    resolve_perf_log_path,
)
from agent_runtime.perf_monitor.infrastructure.health_evaluator import PerfHealthEvaluator
from agent_runtime.perf_monitor.infrastructure.jsonl_writer import AsyncJsonlPerfWriter
from agent_runtime.perf_monitor.infrastructure.process_sampler import GcPauseTracker, ProcessResourceSampler
from agent_runtime.perf_monitor.infrastructure.sharded_metrics import ShardedPerfMetrics


class _DummyProbe:
    def __init__(self, name: str, state: PerfHealthState, reasons: tuple[str, ...] = ()) -> None:
        self._name = name
        self._state = state
        self._reasons = reasons

    @property
    def probe_name(self) -> str:
        return self._name

    def collect_snapshot(self) -> PerfProbeSnapshot:
        return PerfProbeSnapshot(
            name=self._name,
            health_state=self._state,
            health_reasons=self._reasons,
            timestamp=time.time(),
        )


def test_resolve_perf_log_path_priority(monkeypatch, tmp_path: Path) -> None:
    explicit = tmp_path / "custom" / "perf.jsonl"
    stderr_sibling = tmp_path / "desktop" / "backend-stderr.log"
    data_root = tmp_path / "data-root"

    monkeypatch.setenv("SPREAD_AI_DATA_ROOT", str(data_root))
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_BACKEND_PERF_LOG", raising=False)
    assert resolve_perf_log_path() == (data_root / "logs" / "backend-performance.jsonl").resolve()

    monkeypatch.setenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", str(stderr_sibling))
    assert resolve_perf_log_path() == (stderr_sibling.parent / "backend-performance.jsonl").resolve()

    monkeypatch.setenv("SPREAD_AI_BACKEND_PERF_LOG", str(explicit))
    assert resolve_perf_log_path() == explicit.resolve()


def test_process_sampler_and_gc_tracker_lifecycle() -> None:
    slow_events: list[tuple[float, int]] = []
    tracker = GcPauseTracker(
        slow_pause_ms=0.0001,
        on_slow_gc=lambda elapsed_ms, gen: slow_events.append((elapsed_ms, gen)),
    )
    tracker.install()
    tracker.install()  # idempotent
    try:
        sampler = ProcessResourceSampler(gc_tracker=tracker)
        snap1 = sampler.sample()
        assert snap1.pid == os.getpid()
        assert snap1.thread_count >= 1
        assert snap1.rss_bytes is not None and snap1.rss_bytes > 0
        assert snap1.open_handles_or_fds is not None and snap1.open_handles_or_fds > 0

        gc.collect()
        snap2 = sampler.sample()
        assert snap2.cpu_percent is not None and snap2.cpu_percent >= 0.0
        assert snap2.gc.pause_count >= 1
        assert len(slow_events) >= 1
    finally:
        tracker.uninstall()

    assert tracker._callback_ref not in gc.callbacks


def test_sharded_metrics_multithread_and_recent_window() -> None:
    metrics = ShardedPerfMetrics(recent_window_seconds=60)

    def worker(offset: int) -> None:
        for i in range(50):
            metrics.observe_latency("op_ms", float((i + offset) % 20 + 1))
            metrics.incr("ops_total")

    threads = [threading.Thread(target=worker, args=(idx,)) for idx in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    cum = metrics.summarize_cumulative("op_ms")
    rec = metrics.summarize_recent("op_ms")
    assert cum.count == 400
    assert rec.count == 400
    assert 0.0 < cum.p50_ms <= cum.p95_ms <= cum.p99_ms <= cum.max_ms <= 20.0
    assert metrics.snapshot_counters()["ops_total"] == 400


def test_jsonl_writer_schema_sanitization_priority_shedding_rotation_and_backoff(
    tmp_path: Path,
    monkeypatch,
) -> None:
    log_path = tmp_path / "perf" / "backend-performance.jsonl"

    # 1. Schema v1, sanitization, and size rotation
    writer = AsyncJsonlPerfWriter(
        PerfWriterConfig(
            log_path=log_path,
            max_bytes=550,
            backup_count=2,
            max_queue_size=100,
            batch_size=2,
            flush_interval_ms=20,
            max_string_length=24,
        )
    )
    try:
        for idx in range(10):
            writer.enqueue(
                PerfRecord(
                    schema_version=1,
                    timestamp="2026-11-21T12:00:00Z",
                    monotonic_ms=100.0 + idx,
                    session_id="sess-1",
                    source="backend",
                    release="dev",
                    mode="test",
                    category="process",
                    name="process.resources",
                    severity="info",
                    context={
                        "token": "secret-jwt-value",
                        "api_key": "sk-12345",
                        "long_hint": "x" * 100,
                        "idx": idx,
                    },
                )
            )
        assert writer.flush(timeout_seconds=3.0) is True
        health = writer.health_snapshot()
        assert health.written_records_total == 10
        assert health.rotation_count_total >= 1

        all_files = sorted(log_path.parent.glob("backend-performance.jsonl*"))
        assert len(all_files) <= 3  # active + 2 backups
        assert not (log_path.parent / "backend-performance.jsonl.3").exists()

        parsed_rows = []
        for f in all_files:
            for line in f.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    parsed_rows.append(json.loads(line))
        assert len(parsed_rows) >= 1
        sample = parsed_rows[0]
        assert sample["schema_version"] == 1
        assert sample["source"] == "backend"
        assert sample["context"]["token"] == "[redacted]"
        assert sample["context"]["api_key"] == "[redacted]"
        assert "truncated" in sample["context"]["long_hint"]
    finally:
        writer.close()

    # 2. Priority shedding + write failure backoff isolation
    failing_writer = AsyncJsonlPerfWriter(
        PerfWriterConfig(
            log_path=tmp_path / "fail.jsonl",
            max_queue_size=3,
            batch_size=10,
            flush_interval_ms=200,
            failure_backoff_seconds=0.5,
        )
    )
    gate = threading.Event()
    from agent_runtime.perf_monitor.infrastructure import jsonl_writer as jw_mod

    orig_write = jw_mod._write_all_fd

    def flaky_write(fd: int, data: bytes) -> None:
        del fd, data
        if not gate.is_set():
            raise OSError("simulated disk full")
        return orig_write(fd, data)

    monkeypatch.setattr(jw_mod, "_write_all_fd", flaky_write)

    # Hold queue without flushing until full, then force error via flaky_write
    monkeypatch.setattr(jw_mod, "_write_all_fd", lambda fd, data: (_ for _ in ()).throw(OSError("disk full")))
    try:
        failing_writer.enqueue(
            PerfRecord(1, "t", 1.0, "s", "backend", "dev", "t", "process", "p1", severity="info")
        )
        assert failing_writer.flush(timeout_seconds=0.15) is False
        h_fail = failing_writer.health_snapshot()
        assert h_fail.write_failures_total >= 1
        assert h_fail.consecutive_failures >= 1
        assert h_fail.last_error and "disk full" in h_fail.last_error

        # Fill queue past max_queue_size=3 with INFO + WARNING -> WARNING must evict INFO
        for idx in range(4):
            failing_writer.enqueue(
                PerfRecord(1, "t", 2.0 + idx, "s", "backend", "dev", "t", "process", f"info-{idx}", severity="info")
            )
        accepted_warn = failing_writer.enqueue(
            PerfRecord(1, "t", 9.0, "s", "backend", "dev", "t", "alert", "important-warn", severity="warning")
        )
        assert accepted_warn is True
        assert failing_writer.health_snapshot().dropped_records_total >= 1
    finally:
        failing_writer.close(timeout_seconds=0.5)


def test_health_evaluator_root_cause_priority_and_alert_dedup() -> None:
    thresholds = PerfThresholdsConfig(
        rss_degraded_bytes=1000,
        rss_overloaded_bytes=2000,
        handles_degraded_count=50,
        handles_overloaded_count=100,
        threads_degraded_count=20,
        threads_overloaded_count=40,
        alert_dedup_window_seconds=2.0,
    )
    evaluator = PerfHealthEvaluator(thresholds)

    # dedup test
    assert evaluator.allow_alert("k1", now_mono=10.0) is True
    assert evaluator.allow_alert("k1", now_mono=10.5) is False
    assert evaluator.allow_alert("k1", now_mono=12.1) is True

    proc_healthy = ProcessResourceSampler().sample()
    from dataclasses import replace

    proc_mem_over = replace(proc_healthy, rss_bytes=2500, open_handles_or_fds=10, thread_count=4)
    el_over = _DummyProbe("event_loop", PerfHealthState.OVERLOADED, ("blocked",))
    fio_over = _DummyProbe("file_io", PerfHealthState.OVERLOADED, ("dropped",))

    # Priority 1: event_loop > process_memory > file_io
    state1, bn1, _ = evaluator.evaluate(process=proc_mem_over, probes={"event_loop": el_over.collect_snapshot(), "file_io": fio_over.collect_snapshot()})
    assert state1 == PerfHealthState.OVERLOADED
    assert bn1 == "event_loop_blocked"

    # Priority 2: process_memory > file_io
    state2, bn2, _ = evaluator.evaluate(process=proc_mem_over, probes={"file_io": fio_over.collect_snapshot()})
    assert state2 == PerfHealthState.OVERLOADED
    assert bn2 == "process_memory_overloaded"

    # Priority 3: file_io overloaded when process healthy
    proc_ok = replace(proc_healthy, rss_bytes=500, open_handles_or_fds=10, thread_count=4)
    state3, bn3, _ = evaluator.evaluate(process=proc_ok, probes={"file_io": fio_over.collect_snapshot()})
    assert state3 == PerfHealthState.OVERLOADED
    assert bn3 == "file_io_overloaded"


def test_event_loop_probe_captures_lag_and_clean_shutdown(tmp_path: Path) -> None:
    class _CollectingSink(BasePerfSink):
        def __init__(self) -> None:
            self.records: list[PerfRecord] = []

        def on_record(self, record: PerfRecord) -> None:
            self.records.append(record)

    async def run() -> None:
        sink = _CollectingSink()
        cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(log_path=tmp_path / "loop.jsonl", flush_interval_ms=20),
            sampler=ResourceSamplerConfig(enabled=False),
            thresholds=PerfThresholdsConfig(event_loop_slow_ms=30.0, event_loop_blocked_ms=500.0),
            enable_event_loop_probe=True,
            event_loop_sample_interval_seconds=0.02,
        )
        async with PerfMonitorFactory.create(cfg, sinks=[sink], auto_start=False) as hub:
            await asyncio.sleep(0.03)
            # Intentionally stall the event loop for 60ms to verify lag detection
            time.sleep(0.06)
            await asyncio.sleep(0.05)

            snap = hub.snapshot()
            assert "event_loop" in snap.probes
            el_snap = snap.probes["event_loop"]
            assert el_snap.gauges["max_lag_ms"] >= 30.0
            assert el_snap.health_state in (PerfHealthState.DEGRADED, PerfHealthState.OVERLOADED)
            anomalies = hub.recent_anomalies()
            assert any(a.name in ("event_loop.slow", "event_loop.blocked") for a in anomalies)
            await hub.aflush(timeout_seconds=2.0)

        assert any(r.name in ("event_loop.slow", "event_loop.blocked") for r in sink.records)

    asyncio.run(run())
