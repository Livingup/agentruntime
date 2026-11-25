# -*- coding: utf-8 -*-
"""可重复的 file_io + perf_monitor 高并发性能与隔离微基准；仅运行于临时目录，不写业务数据目录。"""
from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import sys
import tempfile
import time
from typing import Any

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
BENCHMARK_SOURCE_ROOT = Path(os.environ.get("AGENT_RUNTIME_BENCHMARK_SOURCE_ROOT", str(REPOSITORY_ROOT / "src")))
sys.path.insert(0, str(BENCHMARK_SOURCE_ROOT))

from agent_runtime.file_io import (
    AppendChannelConfig,
    BackpressurePolicy,
    CallContext,
    Durability,
    FileIoConfig,
    FileIoFactory,
    PoolConfig,
    ReadCacheConfig,
    SizeRotationPolicy,
    TelemetryConfig,
)
from agent_runtime.perf_monitor import (
    PerfMonitorConfig,
    PerfMonitorFactory,
    PerfThresholdsConfig,
    PerfWriterConfig,
    ResourceSamplerConfig,
)


def _percentiles(samples: list[float]) -> dict[str, float | int]:
    if not samples:
        return {"count": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    ordered = sorted(samples)
    n = len(ordered)

    def _pick(q: float) -> float:
        return round(ordered[min(n - 1, int((n - 1) * q))], 3)

    return {
        "count": n,
        "p50_ms": _pick(0.50),
        "p95_ms": _pick(0.95),
        "p99_ms": _pick(0.99),
        "max_ms": round(ordered[-1], 3),
    }


async def _measure_loop_lag(stop: asyncio.Event, interval_s: float = 0.01) -> float:
    max_lag_ms = 0.0
    while not stop.is_set():
        t0 = time.perf_counter()
        await asyncio.sleep(interval_s)
        lag = max(0.0, (time.perf_counter() - t0 - interval_s) * 1000.0)
        if lag > max_lag_ms:
            max_lag_ms = lag
    return round(max_lag_ms, 2)


async def run_benchmark(*, soak_seconds: float) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="fio_perf_bench_") as tmp_dir:
        root = Path(tmp_dir)
        perf_log = root / "backend-performance.jsonl"

        perf_cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(
                log_path=perf_log,
                max_bytes=10 * 1024 * 1024,
                backup_count=5,
                max_queue_size=2000,
                batch_size=100,
                flush_interval_ms=200,
            ),
            sampler=ResourceSamplerConfig(enabled=True, sample_interval_seconds=0.5),
            thresholds=PerfThresholdsConfig(event_loop_slow_ms=50.0, event_loop_blocked_ms=500.0),
            enable_event_loop_probe=True,
            event_loop_sample_interval_seconds=0.02,
        )
        fio_cfg = FileIoConfig(
            pools=PoolConfig(fast_max_workers=16, fast_max_pending=512, scan_max_workers=4, scan_max_pending=128),
            read_cache=ReadCacheConfig(enabled=True, hot_mtime_bypass_seconds=1.0),
            telemetry=TelemetryConfig(slow_os_syscall_exec_ms=200.0, slow_append_fsync_ms=100.0),
        )

        report: dict[str, Any] = {}
        fio = FileIoFactory.create(fio_cfg)
        hub = PerfMonitorFactory.create(perf_cfg, auto_start=False)
        await hub.start_async()
        adapter = PerfMonitorFactory.attach_file_io(
            hub,
            fio,
            slow_op_throttle_window_seconds=1.0,
        )
        snap_before = hub.snapshot()
        report["resources_before"] = {
            "rss_mb": round((snap_before.process.rss_bytes or 0) / 1048576, 2),
            "handles": snap_before.process.open_handles_or_fds,
            "threads": snap_before.process.thread_count,
        }

        payload_str = "X" * 160
        payload_bytes = (payload_str + "\n").encode("utf-8")

        try:
            # S1A: Baseline stdlib RotatingFileHandler (20k records, 100 coroutines)
            n_std = 20_000
            std_log = root / "stdlib_rotating.log"
            std_handler = RotatingFileHandler(str(std_log), maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
            std_handler.setFormatter(logging.Formatter("%(message)s"))
            std_logger = logging.getLogger("bench_file_io_std_rotating")
            std_logger.setLevel(logging.INFO)
            std_logger.propagate = False
            std_logger.handlers = [std_handler]

            stop_lag = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop_lag))
            await asyncio.sleep(0.02)
            t0 = time.perf_counter()

            async def _std_worker(idx: int) -> None:
                for j in range(n_std // 100):
                    std_logger.info(f"{idx:03d}-{j:04d}-{payload_str}")

            await asyncio.gather(*(_std_worker(i) for i in range(100)))
            std_handler.flush()
            t_std = time.perf_counter() - t0
            stop_lag.set()
            std_lag_ms = await lag_task
            std_handler.close()
            report["s1a_stdlib_rotating"] = {
                "records": n_std,
                "elapsed_s": round(t_std, 3),
                "ops_per_sec": round(n_std / t_std, 1),
                "event_loop_max_lag_ms": std_lag_ms,
            }

            # S1B: file_io AsyncAppendChannel BUFFERED (50k records, 100 coroutines, cooperative yield)
            n_buf = 50_000
            ch_buf = await fio.open_append_channel(
                root / "fio_buffered.log",
                AppendChannelConfig(
                    channel_id="bench-buf",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.BLOCK_ASYNC,
                    buffer_size_bytes=256 * 1024,
                    max_pending_buffers=16,
                    flush_interval_ms=10,
                    rotation=SizeRotationPolicy(max_bytes=10 * 1024 * 1024, backup_count=5),
                ),
            )
            stop_lag = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop_lag))
            await asyncio.sleep(0.02)
            t0 = time.perf_counter()

            async def _buf_worker(idx: int) -> None:
                for j in range(n_buf // 100):
                    await ch_buf.append(
                        lambda i=idx, k=j: f"{i:03d}-{k:04d}-{payload_str}\n".encode("utf-8"),
                        ctx=CallContext(caller_id=f"app-{idx:03d}"),
                    )

            await asyncio.gather(*(_buf_worker(i) for i in range(100)))
            await ch_buf.flush()
            t_buf = time.perf_counter() - t0
            stop_lag.set()
            buf_lag_ms = await lag_task
            ch_buf_snap = ch_buf.metrics_snapshot()
            await fio.close_append_channel("bench-buf")
            report["s1b_file_io_buffered"] = {
                "records": ch_buf_snap.records_written_total,
                "elapsed_s": round(t_buf, 3),
                "ops_per_sec": round(n_buf / t_buf, 1),
                "mb_per_sec": round((ch_buf_snap.bytes_written_total / 1048576) / t_buf, 2),
                "batches": ch_buf_snap.batches_written_total,
                "event_loop_max_lag_ms": buf_lag_ms,
                "dropped": ch_buf_snap.dropped_total,
            }

            # S1C: file_io GROUP_SYNC (5k durable fsynced writes, 100 coroutines)
            n_sync = 5_000
            sync_log = root / "fio_groupsync.log"
            ch_sync = await fio.open_append_channel(
                sync_log,
                AppendChannelConfig(
                    channel_id="bench-sync",
                    durability=Durability.GROUP_SYNC,
                    backpressure=BackpressurePolicy.BLOCK_ASYNC,
                    buffer_size_bytes=256 * 1024,
                    max_pending_buffers=16,
                    flush_interval_ms=10,
                    group_commit_window_ms=5,
                ),
            )
            stop_lag = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop_lag))
            await asyncio.sleep(0.02)
            t0 = time.perf_counter()

            async def _sync_worker(idx: int) -> None:
                for j in range(n_sync // 100):
                    r = await ch_sync.append(
                        f"{idx:03d}-{j:04d}-{payload_str}\n".encode("utf-8"),
                        ctx=CallContext(caller_id=f"sync-{idx:03d}"),
                    )
                    assert r.synced is True

            await asyncio.gather(*(_sync_worker(i) for i in range(100)))
            t_sync = time.perf_counter() - t0
            stop_lag.set()
            sync_lag_ms = await lag_task
            sync_snap = ch_sync.metrics_snapshot()
            await fio.close_append_channel("bench-sync")
            report["s1c_file_io_group_sync"] = {
                "records": sync_snap.records_written_total,
                "elapsed_s": round(t_sync, 3),
                "durable_ops_per_sec": round(n_sync / t_sync, 1),
                "fsync_count": sync_snap.fsync_count_total,
                "group_commit_ratio": sync_snap.group_commit_ratio,
                "event_loop_max_lag_ms": sync_lag_ms,
            }

            # S2: Hotspot Reads + Contended CoW Writes + Single-Hotspot Head-of-Line Isolation
            hot_file = root / "hotspot_16k.bin"
            hot_data = b"H" * (16 * 1024)
            hot_file.write_bytes(hot_data)
            old_ns = time.time_ns() - 10_000_000_000
            os.utime(hot_file, ns=(old_ns, old_ns))
            await fio.read(hot_file)

            t0 = time.perf_counter()

            async def _raw_read_worker() -> None:
                for _ in range(50):
                    assert len(await asyncio.to_thread(hot_file.read_bytes)) == len(hot_data)

            await asyncio.gather(*(_raw_read_worker() for _ in range(100)))
            t_raw = time.perf_counter() - t0

            t0 = time.perf_counter()

            async def _fio_read_worker(idx: int) -> None:
                ctx = CallContext(caller_id=f"r-{idx:03d}")
                for _ in range(50):
                    assert len((await fio.read(hot_file, ctx=ctx)).data) == len(hot_data)

            await asyncio.gather(*(_fio_read_worker(i) for i in range(100)))
            t_fio_r = time.perf_counter() - t0

            # Single-hotspot writer storm vs independent file writes (test async_lease head-of-line fix)
            single_hot = root / "cow" / "single_hot.dat"
            other_lats_ms: list[float] = []

            async def _single_hot_writer(idx: int) -> None:
                ctx = CallContext(caller_id=f"single-{idx:02d}")
                for j in range(10):
                    await fio.atomic_write(single_hot, f"s-{idx}-{j}-".encode() + b"Z" * 1024, durability=Durability.BUFFERED, ctx=ctx)

            async def _other_file_writer(idx: int) -> None:
                ctx = CallContext(caller_id=f"other-{idx:02d}")
                target = root / "cow" / f"other_{idx:02d}.dat"
                for j in range(10):
                    wt0 = time.perf_counter()
                    await fio.atomic_write(target, f"o-{idx}-{j}-".encode() + b"A" * 1024, durability=Durability.BUFFERED, ctx=ctx)
                    other_lats_ms.append((time.perf_counter() - wt0) * 1000.0)

            t0 = time.perf_counter()
            await asyncio.gather(
                *(_single_hot_writer(i) for i in range(32)),
                *(_other_file_writer(i) for i in range(32)),
            )
            t_cow_mix = time.perf_counter() - t0
            fio_s2 = fio.telemetry.snapshot()
            report["s2_point_ops_and_single_file_isolation"] = {
                "raw_to_thread_5k_reads_s": round(t_raw, 3),
                "fio_5k_reads_s": round(t_fio_r, 3),
                "read_speedup_x": round(t_raw / max(0.001, t_fio_r), 2),
                "cache_hit_ratio": fio_s2.point_read_cache_hit_ratio,
                "singleflight_saved": fio_s2.point_read_singleflight_saved_total,
                "mixed_640_writes_s": round(t_cow_mix, 3),
                "other_files_latency": _percentiles(other_lats_ms),
                "active_path_locks_after": fio_s2.point_active_path_locks,
                "win_retries": fio_s2.point_write_win_retry_total,
            }

            # S3: Heavy scan + fast_copy storm concurrently competing with fast reads
            big_file = root / "big_24mb.bin"
            big_file.write_bytes(os.urandom(24 * 1024 * 1024))
            tree_root = root / "tree"
            for d_i in range(15):
                sub = tree_root / f"dir_{d_i:02d}"
                sub.mkdir(parents=True)
                for f_i in range(40):
                    (sub / f"f_{f_i:02d}.txt").write_bytes(b"small")

            scan_stop = asyncio.Event()
            scan_ops = {"streams": 0, "copies": 0, "scans": 0}

            async def _scan_storm(worker_idx: int) -> None:
                while not scan_stop.is_set():
                    async for _batch in fio.iter_dir(tree_root, batch_size=64, ctx=CallContext(caller_id="storm-dir")):
                        pass
                    scan_ops["scans"] += 1
                    if scan_stop.is_set():
                        break
                    await fio.fast_copy(big_file, root / f"copy_{worker_idx}.bin", ctx=CallContext(caller_id="storm-copy"))
                    scan_ops["copies"] += 1
                    if scan_stop.is_set():
                        break
                    async for _chunk in fio.stream_read(big_file, chunk_size=256 * 1024, ctx=CallContext(caller_id="storm-stream")):
                        pass
                    scan_ops["streams"] += 1

            fast_lats_ms: list[float] = []
            storm_tasks = [asyncio.create_task(_scan_storm(i)) for i in range(4)]
            # Wait until at least 2 copy/scan ops complete so fio-scan & disk are genuinely hot
            while scan_ops["copies"] < 2:
                await asyncio.sleep(0.02)

            stop_lag = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop_lag))
            await asyncio.sleep(0.02)
            t0 = time.perf_counter()

            async def _fast_probe(idx: int) -> None:
                ctx = CallContext(caller_id=f"fast-{idx:02d}")
                for _ in range(30):
                    ft0 = time.perf_counter()
                    await fio.read(hot_file, ctx=ctx)
                    fast_lats_ms.append((time.perf_counter() - ft0) * 1000.0)

            await asyncio.gather(*(_fast_probe(i) for i in range(50)))
            t_iso = time.perf_counter() - t0
            scan_stop.set()
            stop_lag.set()
            iso_lag_ms = await lag_task
            await asyncio.gather(*storm_tasks)
            report["s3_bulkhead_isolation_with_copy_storm"] = {
                "scan_ops_completed": scan_ops,
                "fast_1500_reads_s": round(t_iso, 3),
                "fast_latency": _percentiles(fast_lats_ms),
                "event_loop_max_lag_ms": iso_lag_ms,
            }

            # S4: Rapid rotation + DROP_NEWEST extreme backpressure conservation
            rot_log = root / "rot" / "storm.log"
            ch_rot = await fio.open_append_channel(
                rot_log,
                AppendChannelConfig(
                    channel_id="bench-rot",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.DROP_NEWEST,
                    buffer_size_bytes=16 * 1024,
                    max_pending_buffers=4,
                    flush_interval_ms=5,
                    rotation=SizeRotationPolicy(max_bytes=64 * 1024, backup_count=5),
                ),
            )
            accepted_cnt = 0
            dropped_cnt = 0
            t0 = time.perf_counter()
            for _ in range(20_000):
                ack = ch_rot.try_append(payload_bytes)
                if ack.accepted:
                    accepted_cnt += 1
                else:
                    dropped_cnt += 1
            await ch_rot.flush()
            t_rot = time.perf_counter() - t0
            rot_snap = ch_rot.metrics_snapshot()
            await fio.close_append_channel("bench-rot")
            report["s4_backpressure_and_rotation"] = {
                "elapsed_s": round(t_rot, 3),
                "try_append_ops_per_sec": round(20_000 / t_rot, 1),
                "accepted": accepted_cnt,
                "dropped": dropped_cnt,
                "written_total": rot_snap.records_written_total,
                "rotations": rot_snap.rotation_count_total,
                "files_on_disk": len(list(rot_log.parent.glob("storm.log*"))),
                "conservation_ok": (
                    accepted_cnt == rot_snap.records_written_total and accepted_cnt + dropped_cnt == 20_000
                ),
            }

            # S5: Steady-state soak
            soak_ch = await fio.open_append_channel(
                root / "soak.jsonl",
                AppendChannelConfig(channel_id="soak-ch", durability=Durability.GROUP_SYNC, group_commit_window_ms=5),
            )
            soak_ops = 0
            soak_end = time.perf_counter() + max(0.1, float(soak_seconds))

            async def _soak_worker(idx: int) -> None:
                nonlocal soak_ops
                ctx = CallContext(caller_id=f"soak-{idx:02d}")
                step = 0
                while time.perf_counter() < soak_end:
                    step += 1
                    await fio.read(hot_file, ctx=ctx)
                    await fio.atomic_write(
                        root / f"soak_{idx % 10:02d}.txt",
                        f"{idx}-{step}".encode("utf-8"),
                        durability=Durability.BUFFERED,
                        ctx=ctx,
                    )
                    await soak_ch.append(f"{idx}-{step}\n".encode("utf-8"), ctx=ctx)
                    soak_ops += 3

            await asyncio.gather(*(_soak_worker(i) for i in range(25)))
            await fio.close_append_channel("soak-ch")
            report["s5_soak"] = {
                "soak_seconds": soak_seconds,
                "total_ops": soak_ops,
                "ops_per_sec": round(soak_ops / max(0.1, float(soak_seconds)), 1),
            }

            # Peak snapshot before shutdown
            hub.emit_periodic_sample()
            await hub.aflush(timeout_seconds=3.0)
            snap_peak = hub.snapshot()
            fio_probe_peak = snap_peak.probes["file_io"]
            report["s6_peak_monitoring"] = {
                "health_state": snap_peak.health_state.value,
                "primary_bottleneck": snap_peak.primary_bottleneck,
                "rss_mb": round((snap_peak.process.rss_bytes or 0) / 1048576, 2),
                "handles": snap_peak.process.open_handles_or_fds,
                "threads": snap_peak.process.thread_count,
                "active_path_locks": fio_probe_peak.gauges["active_path_locks"],
                "slow_op_suppressed_total": fio_probe_peak.gauges["slow_op_suppressed_total"],
                "file_io_stages": {k: v.to_dict() for k, v in fio_probe_peak.stage_latencies.items()},
                "writer_health": {
                    "written_records": snap_peak.writer_health.written_records_total,
                    "dropped_records": snap_peak.writer_health.dropped_records_total,
                    "write_failures": snap_peak.writer_health.write_failures_total,
                },
            }
        finally:
            adapter.detach()
            await fio.aclose()
            await hub.aclose()

        # Post-close resource reclamation verification
        gc.collect()
        await asyncio.sleep(0.05)
        from agent_runtime.perf_monitor.infrastructure.process_sampler import ProcessResourceSampler

        after_proc = ProcessResourceSampler().sample()
        jsonl_lines = [json.loads(line) for line in perf_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        cat_counts: dict[str, int] = {}
        for row in jsonl_lines:
            k = f"{row['category']}:{row['name']}"
            cat_counts[k] = cat_counts.get(k, 0) + 1

        report["resources_after_aclose"] = {
            "rss_mb": round((after_proc.rss_bytes or 0) / 1048576, 2),
            "handles": after_proc.open_handles_or_fds,
            "threads": after_proc.thread_count,
            "threads_reclaimed_to_baseline": after_proc.thread_count <= snap_before.process.thread_count + 9,
            "jsonl_total_lines": len(jsonl_lines),
            "jsonl_breakdown": cat_counts,
        }
        return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark LocalFileIO SDK + PerfMonitor kernel.")
    parser.add_argument("--output", default=None, help="Optional JSON output file path.")
    parser.add_argument("--soak-seconds", type=float, default=3.0, help="Steady-state soak duration in seconds.")
    args = parser.parse_args()

    result = asyncio.run(run_benchmark(soak_seconds=args.soak_seconds))
    formatted = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        Path(args.output).write_text(formatted + "\n", encoding="utf-8")
    print(formatted)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
