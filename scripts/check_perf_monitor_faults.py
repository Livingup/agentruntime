"""Standalone PerfHub fault checks. No ASGI, network, PG, external models, or E2E.

Run: python scripts/check_perf_monitor_faults.py
Real storage/threads for effects; patch only the component fault being injected.
"""
from __future__ import annotations

import asyncio
import gc
import json
import os
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from agent_runtime.file_io import FileIoConfig, FileIoFactory, TelemetryConfig
from agent_runtime.perf_monitor import (
    BasePerfSink, PerfAnomalyRecord, PerfCategory, PerfHealthState, PerfMonitorConfig,
    PerfMonitorFactory, PerfRecord, PerfSeverity, PerfWriterConfig, ResourceSamplerConfig,
    SqlitePerfAdapter, FileIoPerfAdapter,
)
from agent_runtime.perf_monitor.infrastructure import jsonl_writer as jw
from agent_runtime.sqlite_engine import DatabaseProfile, SqliteEngineConfig, SqliteEngineFactory, SqliteTelemetryConfig


def check(ok, message):
    if not ok:
        raise AssertionError(message)


def broken(*args, **kwargs):
    raise RuntimeError('injected component failure')


def row(name, **kwargs):
    return PerfRecord(1, 't', 1.0, 'test', 'backend', 'test', 'local', 'probe', name, **kwargs)


def anomaly(name):
    return PerfAnomalyRecord(PerfCategory.PROBE, name, PerfSeverity.WARNING, 1.0, 'sample')


def perf_threads():
    return {t.name for t in threading.enumerate() if t.name in
            {'perf-jsonl-writer', 'perf-monitor-sampler', 'perf-sink-delivery'}}


def writer_faults(root):
    path = root / 'rows.jsonl'
    writer = jw.AsyncJsonlPerfWriter(PerfWriterConfig(log_path=path, flush_interval_ms=10))
    try:
        writer.enqueue(row('bad', stats={'bad': object()}))
        writer.enqueue(row('good'))
        check(writer.flush(timeout_seconds=2), 'writer did not advance past an invalid row')
        health = writer.health_snapshot()
        check(health.written_records_total == health.dropped_records_total == 1, health)
        check(json.loads(path.read_text('utf-8'))['name'] == 'good', 'wrong persisted row')
    finally:
        writer.close()

    # A bounded join is not permission to close a descriptor underneath a live write.
    slow_path = root / 'stalled.jsonl'
    writer = jw.AsyncJsonlPerfWriter(PerfWriterConfig(log_path=slow_path, batch_size=1))
    entered, release = threading.Event(), threading.Event()
    original = jw._write_all_fd
    def held(fd, data):
        entered.set()
        if not release.wait(4):
            raise RuntimeError('test timed out releasing writer')
        original(fd, data)
    with patch.object(jw, '_write_all_fd', held):
        try:
            writer.enqueue(row('survives_close_timeout'))
            check(entered.wait(2), 'writer did not enter OS boundary')
            writer.close(timeout_seconds=.02)
            check(writer._writer_thread.is_alive(), 'expected a still-blocked OS call')
            check(not writer.flush(timeout_seconds=.01), 'false positive receipt during close')
        finally:
            release.set()
            writer.close(timeout_seconds=2)
    check(not writer._writer_thread.is_alive() and writer.health_snapshot().write_failures_total == 0,
          'descriptor closed by non-owner or worker survived release')
    check(json.loads(slow_path.read_text('utf-8'))['name'] == 'survives_close_timeout', 'live fd write lost')


class FaultRegistry:
    def __init__(self):
        self.tick = asyncio.Event()
        self.handles = {}

    def register_task(self, task, **meta):
        self.handles['register'] = task
        broken()

    def mark_progress(self, task, **meta):
        self.handles['tick'] = task
        self.tick.set()
        broken()

    def cancel(self, task, **meta):
        self.handles['cancel'] = task
        broken()


async def port_faults(root):
    registry = FaultRegistry()
    hub = PerfMonitorFactory.create(PerfMonitorConfig(
        writer=PerfWriterConfig(log_path=root / 'ports.jsonl'), sampler=ResourceSamplerConfig(enabled=False),
        enable_event_loop_probe=True, event_loop_sample_interval_seconds=.01,
    ), task_registry=registry, auto_start=False)
    with patch.object(hub._writer, 'start', broken):
        await hub.start_async()
    try:
        await asyncio.wait_for(registry.tick.wait(), 2)
        with (patch.object(hub._process_sampler, 'sample', broken),
              patch.object(hub._writer, 'health_snapshot', broken), patch.object(hub._writer, 'enqueue', broken),
              patch.object(hub._writer, 'flush', broken), patch.object(hub._evaluator, 'evaluate', broken)):
            snap = hub.emit_periodic_sample()
            check(snap.process is snap.writer_health is None and snap.health_state == PerfHealthState.DEGRADED, snap)
            check('event_loop' in snap.probes and len(snap.health_reasons) == 3, snap.health_reasons)
            check(hub.record_anomaly(anomaly('ring_survives')) and not await hub.aflush(), 'writer fault leaked')
            check(hub.recent_anomalies()[0].name == 'ring_survives', 'ring lost an accepted anomaly')
        with patch.object(hub._evaluator, 'allow_alert', broken):
            check(not hub.record_anomaly(anomaly('bad_alert')), 'invalid alert unexpectedly accepted')
        check(hub.snapshot().sink_error_total >= 8, 'failure counts missing')
    finally:
        stop = hub._event_loop_probe.astop
        async def stop_then_fail():
            await stop()
            broken()
        with patch.object(hub._event_loop_probe, 'astop', stop_then_fail):
            await hub.aclose()
    check(len(registry.handles) == 3 and len(set(registry.handles.values())) == 1, 'duplicate or orphan lag task')
    check(registry.handles['cancel'].cancelled(), 'local cancellation fallback failed')
    check(hub._writer.health_snapshot().closed and hub._gc_tracker._callback_ref not in gc.callbacks,
          'lag-probe fault skipped writer or GC cleanup')

    sync_hub = PerfMonitorFactory.create(PerfMonitorConfig(
        writer=PerfWriterConfig(enabled=False), sampler=ResourceSamplerConfig(enabled=False),
        enable_event_loop_probe=True))
    task = sync_hub._event_loop_probe._task
    await asyncio.to_thread(sync_hub.close)
    await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 1)
    check(task.cancelled(), 'off-loop sync close left lag task running')


async def host_faults(root):
    # Explicitly import host components only here, after standalone kernel checks.
    from agent_runtime.infrastructure.runtime_perf_monitor import RuntimePerfMonitor
    from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry

    reg = RuntimeTaskRegistry()
    cfg = SimpleNamespace(agent_runtime_service=SimpleNamespace(service_environment='test'),
                          agent_runtime=SimpleNamespace(data_dir=root / 'data'))
    fcfg = FileIoConfig(telemetry=TelemetryConfig(slow_os_syscall_exec_ms=0))
    scfg = SqliteEngineConfig(telemetry=SqliteTelemetryConfig(slow_sqlite_exec_ms=0))
    async with FileIoFactory.create(fcfg) as files, SqliteEngineFactory.create(scfg) as sql:
        db = sql.register_database(DatabaseProfile('proof', root / 'ok.db', schema_initializer=lambda conn:
            conn.execute('CREATE TABLE proof(token TEXT PRIMARY KEY)')))

        async def business(token):
            path = root / (token + '.bin')
            await asyncio.gather(files.atomic_write(path, token.encode()),
                                 db.execute_write('INSERT INTO proof VALUES (?)', (token,)))
            f, s = await asyncio.gather(files.read(path, use_cache=False),
                                        db.query_one('SELECT token FROM proof WHERE token=?', (token,)))
            check(f.data == token.encode() and s.rows == ((token,),), 'durable readback: ' + token)

        def mount():
            return RuntimePerfMonitor.mount(file_io=files, sqlite_engine=sql, event_hub_snapshot=broken,
                                            runtime_config=lambda: cfg, task_registry=reg)

        with patch.object(PerfMonitorFactory, 'create', broken):
            absent = mount()
        check(absent.hub is None and absent.failures == {'create': 'RuntimeError'}, absent.failures)
        await absent.start()
        await business('no-monitor')
        await absent.aclose()

        # Real SDK registers successfully *then* throws: compensate exactly that observer.
        for port, adapter_type, stage in ((files.telemetry, FileIoPerfAdapter, 'file_io'),
                                          (sql.telemetry, SqlitePerfAdapter, 'sqlite')):
            register, unregister = port.register_observer, port.unregister_observer
            seen = []
            def fail_after_add(adapter):
                register(adapter)
                seen.append(('add', adapter))
                broken()
            def remove(adapter):
                seen.append(('remove', adapter))
                unregister(adapter)
            with (patch.object(port, 'register_observer', fail_after_add),
                  patch.object(port, 'unregister_observer', remove)):
                partial = mount()
            try:
                check(partial.failures == {stage: 'RuntimeError'} and stage not in partial.hub.list_probes(),
                      partial.failures)
                check(len(seen) == 2 and seen[0][1] is seen[1][1] and isinstance(seen[0][1], adapter_type),
                      'partial attachment was not compensated')
                await business('partial-' + stage)
            finally:
                await partial.aclose()

        blocked = root / 'not-a-directory'
        blocked.write_bytes(b'fault fixture')
        with patch.dict(os.environ, SPREAD_AI_BACKEND_PERF_LOG=str(blocked / 'perf.jsonl')):
            mounted = mount()
        hub = mounted.hub
        check(hub and not mounted.failures and {'event_loop','event_hub','blocking_pool','file_io','sqlite'}
              <= set(hub.list_probes()), 'normal host wiring incomplete')
        try:
            await mounted.start()
            await business('disk-unwritable')
            snap = hub.emit_periodic_sample()
            check(snap.probes['event_hub'].health_state == PerfHealthState.DEGRADED, 'broken probe masked')
            check({'file_io.slow_op', 'sqlite.slow_op'} <= {x.name for x in hub.recent_anomalies()},
                  'fault did not exercise both real SDK observer paths')
            check(not await hub.aflush(timeout_seconds=.15), 'unexpected receipt for invalid disk target')
            before = hub.snapshot().writer_health
            check(before.write_failures_total >= 1, 'real OS failure not observed')
        finally:
            await asyncio.wait_for(mounted.aclose(), 4)
        after = hub.snapshot().writer_health
        check(after.closed and after.queue_depth == 0 and after.dropped_records_total > 0, after)
        check(after.write_failures_total == before.write_failures_total, 'shutdown retried during backoff')
        check(not perf_threads() and reg.snapshot()['active_count'] == 0, 'shutdown leaked a worker')
        await business('after-detach')
        return after.dropped_records_total


async def slow_sink(root):
    entered, release = threading.Event(), threading.Event()
    class SlowSink(BasePerfSink):
        def on_record(self, record):
            entered.set()
            if not release.wait(5):
                broken()
    cfg = PerfMonitorConfig(writer=PerfWriterConfig(log_path=root / 'slow-sink.jsonl', max_queue_size=4),
                            sampler=ResourceSamplerConfig(enabled=False))
    hub = PerfMonitorFactory.create(cfg, sinks=(SlowSink(),), auto_start=False)
    await hub.start_async()
    try:
        hub.record_anomaly(anomaly('first'))
        check(await asyncio.to_thread(entered.wait, 2), 'sink was not exercised')
        for n in range(32):
            check(hub.record_anomaly(anomaly(str(n))), 'sink backpressured ring')
        check(await hub.aflush(timeout_seconds=2), 'sink blocked the disk writer')
        snap = hub.snapshot()
        check(snap.sink_error_total == 0 and snap.sink_dropped_total >= 28, 'slow sink was not bounded')
        check(snap.writer_health.written_records_total > 0, 'no disk progress while sink blocked')
        await asyncio.wait_for(hub.aclose(timeout_seconds=.05), 2)
        check(hub._mailbox._worker.is_alive(), 'fixture did not hold sink through shutdown')
    finally:
        release.set()
        await hub.aclose()
        if hub._mailbox._worker is not None:
            await asyncio.to_thread(hub._mailbox._worker.join, 2)
    check(not perf_threads(), 'sink delivery survived callback release')
    return snap.sink_dropped_total


async def run():
    check('agent_runtime.infrastructure.runtime_task_registry' not in sys.modules, 'kernel loaded host registry')
    with tempfile.TemporaryDirectory(prefix='perf-faults-') as tmp:
        root = Path(tmp)
        writer_faults(root)
        await port_faults(root)
        sink_drops = await slow_sink(root)
        with patch.dict(os.environ, SPREAD_AI_BACKEND_PERF_LOG=str(root / 'mounted.jsonl')):
            disk_drops = await host_faults(root)
        check(not perf_threads(), perf_threads())
        print(json.dumps(dict(host_storage_readbacks=5, partial_attach_rollbacks=2,
                              monitor_disk_shutdown_drops=disk_drops, blocked_sink_drops=sink_drops,
                              remaining_perf_threads=0, e2e=False)), flush=True)


if __name__ == '__main__':
    if sys.argv[1:] == ['--child']:
        asyncio.run(run())
    else:
        subprocess.run([sys.executable, '-I', '-B', str(Path(__file__).resolve()), '--child'], check=True, timeout=40)
