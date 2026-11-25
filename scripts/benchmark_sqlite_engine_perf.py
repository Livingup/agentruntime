# -*- coding: utf-8 -*-
"""可重复的 sqlite_engine + perf_monitor 高并发性能与隔离微基准；仅运行于临时目录，不写业务数据目录。"""
from __future__ import annotations

import argparse
import asyncio
import gc
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
from typing import Any

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
BENCHMARK_SOURCE_ROOT = Path(os.environ.get("AGENT_RUNTIME_BENCHMARK_SOURCE_ROOT", str(REPOSITORY_ROOT / "src")))
sys.path.insert(0, str(BENCHMARK_SOURCE_ROOT))

from agent_runtime.perf_monitor import (
    PerfMonitorConfig,
    PerfMonitorFactory,
    PerfThresholdsConfig,
    PerfWriterConfig,
    ResourceSamplerConfig,
)
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    ReadPoolConfig,
    SqliteEngineConfig,
    SqliteEngineFactory,
    SqliteQueryInterruptedError,
    SqliteTelemetryConfig,
    WalCheckpointConfig,
    WriteBackpressurePolicy,
    WriterConfig,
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


def _init_bench_table(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS records (id INTEGER PRIMARY KEY, caller TEXT NOT NULL, payload TEXT NOT NULL)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_records_caller ON records(caller)")


def _init_baseline_conn(db_path: Path) -> tuple[sqlite3.Connection, threading.RLock]:
    conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("CREATE TABLE IF NOT EXISTS records (id INTEGER PRIMARY KEY, caller TEXT NOT NULL, payload TEXT NOT NULL)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_records_caller ON records(caller)")
    conn.commit()
    return conn, threading.RLock()


async def run_benchmark(*, soak_seconds: float) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="sqe_perf_bench_") as tmp_dir:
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
        sqe_cfg = SqliteEngineConfig(
            writer=WriterConfig(
                group_commit_window_ms=0,
                max_batch_ops=64,
                buffered_flush_interval_ms=20,
                max_pending_writes=4096,
                backpressure=WriteBackpressurePolicy.BLOCK_ASYNC,
            ),
            read_pool=ReadPoolConfig(
                fast_max_workers=8,
                fast_max_pending=512,
                heavy_max_workers=3,
                heavy_max_pending=64,
                cold_write_max_workers=4,
                cold_write_max_pending=128,
            ),
            wal=WalCheckpointConfig(
                enabled=True,
                checkpoint_interval_seconds=5.0,
                wal_soft_limit_bytes=64 * 1024,
                wal_hard_limit_bytes=256 * 1024,
            ),
            telemetry=SqliteTelemetryConfig(
                slow_fair_queue_wait_ms=100.0,
                slow_db_queue_wait_ms=150.0,
                slow_lease_or_busy_wait_ms=100.0,
                slow_sqlite_exec_ms=50.0,
            ),
        )

        report: dict[str, Any] = {}
        engine = SqliteEngineFactory.create(sqe_cfg)
        hub = PerfMonitorFactory.create(perf_cfg, auto_start=False)
        await hub.start_async()
        adapter = PerfMonitorFactory.attach_sqlite(hub, engine, slow_op_throttle_window_seconds=1.0)

        try:
            init_proc = hub.snapshot().process
            report["resources_before"] = {
                "rss_mb": round((init_proc.rss_bytes or 0) / (1024 * 1024), 2),
                "handles": init_proc.open_handles_or_fds,
                "threads": init_proc.thread_count,
            }

            # =====================================================================
            # B1: 100-coroutine write throughput: baseline RLock vs Group Commit vs BUFFERED_ASYNC
            # =====================================================================
            base_conn, base_lock = _init_baseline_conn(root / "baseline_b1.db")

            def _base_write_sync(row_id: int, caller: str, payload: str) -> None:
                with base_lock:
                    base_conn.execute(
                        "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                        (row_id, caller, payload),
                    )
                    base_conn.commit()

            stop = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop))
            t0 = time.perf_counter()

            async def _b1_base_worker(w_idx: int) -> None:
                caller = f"base-{w_idx:03d}"
                for j in range(20):
                    row_id = w_idx * 100 + j + 1
                    await asyncio.to_thread(_base_write_sync, row_id, caller, "x" * 128)

            await asyncio.gather(*[_b1_base_worker(i) for i in range(100)])
            b1_base_s = time.perf_counter() - t0
            stop.set()
            b1_base_lag = await lag_task
            base_count = base_conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
            base_conn.close()

            hot_b1 = engine.register_database(
                DatabaseProfile(
                    db_id="hot_b1",
                    path=root / "hot_b1.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await hot_b1.ensure_initialized()

            stop = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop))
            t0 = time.perf_counter()

            async def _b1_sync_worker(w_idx: int) -> None:
                ctx = CallContext(caller_id=f"sqe-{w_idx:03d}", operation_name="b1_sync_write")
                for j in range(20):
                    row_id = w_idx * 100 + j + 1
                    await hot_b1.execute_write(
                        "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                        (row_id, ctx.caller_id, "x" * 128),
                        ctx=ctx,
                    )

            await asyncio.gather(*[_b1_sync_worker(i) for i in range(100)])
            b1_sync_s = time.perf_counter() - t0
            stop.set()
            b1_sync_lag = await lag_task
            b1_sync_snap = hot_b1.metrics_snapshot()
            b1_sync_rows = (await hot_b1.query_one("SELECT COUNT(*) FROM records")).rows[0][0]

            hot_b1_async = engine.register_database(
                DatabaseProfile(
                    db_id="hot_b1_async",
                    path=root / "hot_b1_async.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await hot_b1_async.ensure_initialized()

            stop = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop))
            t0 = time.perf_counter()
            async_dropped = 0

            async def _b1_async_worker(w_idx: int) -> int:
                caller = f"buf-{w_idx:03d}"
                ctx = CallContext(caller_id=caller, operation_name="b1_async_write")
                drops = 0
                for j in range(200):
                    row_id = w_idx * 1000 + j + 1
                    ack = await hot_b1_async.enqueue_write(
                        "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                        (row_id, caller, "x" * 128),
                        ctx=ctx,
                    )
                    if ack.dropped:
                        drops += 1
                return drops

            drop_counts = await asyncio.gather(*[_b1_async_worker(i) for i in range(100)])
            async_dropped = sum(drop_counts)
            await hot_b1_async.flush()
            b1_async_s = time.perf_counter() - t0
            stop.set()
            b1_async_lag = await lag_task
            b1_async_rows = (await hot_b1_async.query_one("SELECT COUNT(*) FROM records")).rows[0][0]

            report["b1_write_throughput"] = {
                "baseline_rlock_2k_s": round(b1_base_s, 3),
                "baseline_ops_per_sec": round(2000 / max(b1_base_s, 1e-6), 1),
                "baseline_loop_lag_ms": b1_base_lag,
                "baseline_rows": base_count,
                "sync_group_commit_2k_s": round(b1_sync_s, 3),
                "sync_ops_per_sec": round(2000 / max(b1_sync_s, 1e-6), 1),
                "sync_speedup_x": round(b1_base_s / max(b1_sync_s, 1e-6), 2),
                "avg_batch_tx_size": b1_sync_snap.avg_batch_tx_size,
                "commits_total": b1_sync_snap.commits_total,
                "busy_errors": b1_sync_snap.busy_error_total,
                "sync_loop_lag_ms": b1_sync_lag,
                "sync_rows": b1_sync_rows,
                "buffered_async_20k_s": round(b1_async_s, 3),
                "buffered_ops_per_sec": round((20000 - async_dropped) / max(b1_async_s, 1e-6), 1),
                "buffered_dropped": async_dropped,
                "buffered_loop_lag_ms": b1_async_lag,
                "buffered_rows": b1_async_rows,
            }

            # =====================================================================
            # B2: Mixed concurrent batch writes + aggregation reads & Read-Your-Own-Writes
            # =====================================================================
            mix_base_conn, mix_base_lock = _init_baseline_conn(root / "baseline_b2.db")
            mix_base_conn.executemany(
                "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                [(idx, f"c-{idx % 20}", f"msg-{idx}-" + ("v" * 200)) for idx in range(1, 10001)],
            )
            mix_base_conn.commit()

            def _base_mix_read(needle: str) -> list[Any]:
                with mix_base_lock:
                    cur = mix_base_conn.execute(
                        "SELECT COUNT(*), SUM(LENGTH(payload)) FROM records WHERE payload LIKE ?",
                        (needle,),
                    )
                    try:
                        return cur.fetchall()
                    finally:
                        cur.close()

            def _base_mix_write(w_idx: int) -> None:
                with mix_base_lock:
                    for k in range(5):
                        mix_base_conn.execute(
                            "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                            (20000 + w_idx * 10 + k, f"c-{w_idx % 20}", "m" * 256),
                        )
                    mix_base_conn.commit()

            t0 = time.perf_counter()

            await asyncio.gather(
                *([asyncio.to_thread(_base_mix_write, i) for i in range(50)]),
                *([asyncio.to_thread(_base_mix_read, f"%msg-{i % 100}%") for i in range(100)]),
            )
            b2_base_s = time.perf_counter() - t0
            mix_base_conn.close()

            hot_b2 = engine.register_database(
                DatabaseProfile(
                    db_id="hot_b2",
                    path=root / "hot_b2.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await hot_b2.write_transaction(
                lambda conn: conn.executemany(
                    "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                    [(idx, f"c-{idx % 20}", f"msg-{idx}-" + ("v" * 200)) for idx in range(1, 10001)],
                )
            )

            b2_read_latencies: list[float] = []
            t0 = time.perf_counter()

            async def _b2_sqe_writer(w: int) -> None:
                ctx = CallContext(caller_id=f"w-{w}", operation_name="b2_batch_write")
                await hot_b2.write_transaction(
                    lambda conn: [
                        conn.execute(
                            "INSERT INTO records(id, caller, payload) VALUES (?, ?, ?)",
                            (20000 + w * 10 + k, f"c-{w % 20}", "m" * 256),
                        )
                        for k in range(5)
                    ],
                    ctx=ctx,
                )

            async def _b2_sqe_reader(r: int) -> None:
                ctx = CallContext(caller_id=f"r-{r}", operation_name="b2_agg_read")
                rt0 = time.perf_counter()
                await hot_b2.query_all(
                    "SELECT COUNT(*), SUM(LENGTH(payload)) FROM records WHERE payload LIKE ?",
                    (f"%msg-{r % 100}%",),
                    lane=ReadLane.FAST,
                    ctx=ctx,
                )
                b2_read_latencies.append((time.perf_counter() - rt0) * 1000.0)

            await asyncio.gather(
                *([_b2_sqe_writer(i) for i in range(50)] + [_b2_sqe_reader(i) for i in range(100)])
            )
            b2_sqe_s = time.perf_counter() - t0

            # Read-your-own-writes check via enqueue_write + min_write_epoch
            ack_ryow = await hot_b2.enqueue_write(
                "INSERT INTO records(id, caller, payload) VALUES (999999, 'ryow', 'visible-now')"
            )
            assert ack_ryow.write_epoch is not None
            ryow_res = await hot_b2.query_one(
                "SELECT payload FROM records WHERE id = 999999",
                min_write_epoch=ack_ryow.write_epoch,
            )
            report["b2_mixed_read_write"] = {
                "baseline_rlock_s": round(b2_base_s, 3),
                "sqe_wal_split_s": round(b2_sqe_s, 3),
                "speedup_x": round(b2_base_s / max(b2_sqe_s, 1e-6), 2),
                "sqe_read_latency": _percentiles(b2_read_latencies),
                "ryow_ok": ryow_res.rows == (("visible-now",),),
            }

            # =====================================================================
            # B3: Multi-DB isolation (Hot A vs Hot B, Slow Cold C1 vs Fast Cold C2)
            # =====================================================================
            hot_clean = engine.register_database(
                DatabaseProfile(
                    db_id="hot_clean",
                    path=root / "hot_clean.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await hot_clean.ensure_initialized()

            async def _flood_hot_b1() -> None:
                await asyncio.gather(
                    *[
                        hot_b1.execute_write(
                            "INSERT INTO records(caller, payload) VALUES ('flood', ?)",
                            ("z" * 256,),
                            ctx=CallContext(caller_id=f"flood-{i % 20}"),
                        )
                        for i in range(800)
                    ]
                )

            hot_clean_latencies: list[float] = []

            async def _clean_hot_ops() -> None:
                for k in range(1, 61):
                    wt0 = time.perf_counter()
                    await hot_clean.execute_write(
                        "INSERT INTO records(id, caller, payload) VALUES (?, 'clean', 'ok')",
                        (k,),
                        ctx=CallContext(caller_id="clean-agent"),
                    )
                    hot_clean_latencies.append((time.perf_counter() - wt0) * 1000.0)

            await asyncio.gather(_flood_hot_b1(), _clean_hot_ops())

            cold_1 = engine.register_database(
                DatabaseProfile(
                    db_id="cold_1",
                    path=root / "cold_1.db",
                    tier=DatabaseTier.COLD,
                    schema_initializer=_init_bench_table,
                )
            )
            cold_2 = engine.register_database(
                DatabaseProfile(
                    db_id="cold_2",
                    path=root / "cold_2.db",
                    tier=DatabaseTier.COLD,
                    schema_initializer=_init_bench_table,
                )
            )
            await cold_1.ensure_initialized()
            await cold_2.ensure_initialized()

            hold_c1 = [True]
            c1_entered = asyncio.Event()
            loop = asyncio.get_running_loop()

            def _block_c1(conn: sqlite3.Connection) -> None:
                loop.call_soon_threadsafe(c1_entered.set)
                while hold_c1[0]:
                    time.sleep(0.01)
                conn.execute("INSERT INTO records(caller, payload) VALUES ('c1', 'done')")

            c1_blocker = asyncio.create_task(cold_1.write_transaction(_block_c1))
            await c1_entered.wait()
            c1_queued = [
                asyncio.create_task(cold_1.execute_write("INSERT INTO records(caller, payload) VALUES ('c1', 'q')"))
                for _ in range(8)
            ]
            await asyncio.sleep(0.02)

            c2_latencies: list[float] = []
            for k in range(1, 21):
                ct0 = time.perf_counter()
                await cold_2.execute_write("INSERT INTO records(id, caller, payload) VALUES (?, 'c2', 'fast')", (k,))
                c2_latencies.append((time.perf_counter() - ct0) * 1000.0)

            hold_c1[0] = False
            await c1_blocker
            await asyncio.gather(*c1_queued)

            report["b3_multi_db_isolation"] = {
                "hot_clean_write_latency_during_flood": _percentiles(hot_clean_latencies),
                "cold_c2_write_latency_while_c1_blocked": _percentiles(c2_latencies),
                "active_cold_db_locks_after": engine.telemetry.snapshot().active_cold_db_locks,
            }

            # =====================================================================
            # B4: Read-heavy scan bulkhead isolation & conn.interrupt() on slow query timeout
            # =====================================================================
            heavy_cte = """
                WITH RECURSIVE cnt(x) AS (
                    SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 25000000
                )
                SELECT COUNT(*) FROM cnt
            """
            heavy_tasks = [
                asyncio.create_task(
                    hot_b1.query_one(heavy_cte, lane=ReadLane.HEAVY, deadline_ms=5000)
                )
                for _ in range(3)
            ]
            await asyncio.sleep(0.03)

            stop = asyncio.Event()
            lag_task = asyncio.create_task(_measure_loop_lag(stop))
            fast_latencies: list[float] = []
            t0 = time.perf_counter()

            async def _fast_worker(f_idx: int) -> None:
                ctx = CallContext(caller_id=f"fast-{f_idx % 30}")
                for j in range(50):
                    ft0 = time.perf_counter()
                    await hot_b1.query_one(
                        "SELECT payload FROM records WHERE id = ?",
                        (((f_idx * 13 + j) % 200) + 1,),
                        lane=ReadLane.FAST,
                        ctx=ctx,
                    )
                    fast_latencies.append((time.perf_counter() - ft0) * 1000.0)

            await asyncio.gather(*[_fast_worker(i) for i in range(30)])
            b4_fast_s = time.perf_counter() - t0
            stop.set()
            b4_lag = await lag_task

            for ht in heavy_tasks:
                ht.cancel()
            await asyncio.gather(*heavy_tasks, return_exceptions=True)

            # Explicit timeout interrupt check
            interrupted_ok = False
            it0 = time.perf_counter()
            try:
                await hot_b1.query_one(heavy_cte, lane=ReadLane.HEAVY, deadline_ms=100)
            except SqliteQueryInterruptedError:
                interrupted_ok = True
            interrupt_ms = round((time.perf_counter() - it0) * 1000.0, 2)

            report["b4_read_bulkhead_and_interrupt"] = {
                "fast_1500_reads_s": round(b4_fast_s, 3),
                "fast_latency_during_heavy_scan": _percentiles(fast_latencies),
                "event_loop_max_lag_ms": b4_lag,
                "slow_query_interrupted_ok": interrupted_ok,
                "interrupt_elapsed_ms": interrupt_ms,
                "read_interrupted_total": engine.telemetry.snapshot().read_interrupted_total,
            }

            # =====================================================================
            # B5: WAL checkpoint recovery & SAVEPOINT batch conflict isolation
            # =====================================================================
            wal_db = engine.register_database(
                DatabaseProfile(
                    db_id="hot_wal",
                    path=root / "hot_wal.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await asyncio.gather(
                *[
                    wal_db.execute_write(
                        "INSERT INTO records(id, caller, payload) VALUES (?, 'wal', ?)",
                        (i, "w" * 512),
                    )
                    for i in range(1, 401)
                ]
            )
            wal_file = root / "hot_wal.db-wal"
            wal_before = wal_file.stat().st_size if wal_file.exists() else 0
            ckpt_res = await wal_db.checkpoint_now(mode="TRUNCATE")
            wal_after = wal_db.metrics_snapshot().wal_size_bytes

            # Mix duplicate primary keys (1..20) with fresh keys (1001..1080) in concurrent batches
            async def _mixed_conflict(pk: int) -> bool:
                try:
                    await wal_db.execute_write(
                        "INSERT INTO records(id, caller, payload) VALUES (?, 'sp', 'ok')",
                        (pk,),
                    )
                    return True
                except sqlite3.IntegrityError:
                    return False

            sp_outcomes = await asyncio.gather(
                *([_mixed_conflict(i) for i in range(1, 21)] + [_mixed_conflict(i) for i in range(1001, 1081)])
            )
            wal_total_rows = (await wal_db.query_one("SELECT COUNT(*) FROM records")).rows[0][0]
            report["b5_wal_and_savepoint"] = {
                "wal_bytes_before_ckpt": wal_before,
                "wal_bytes_after_ckpt": wal_after,
                "ckpt_duration_ms": ckpt_res.duration_ms,
                "ckpt_busy": ckpt_res.busy,
                "savepoint_conflicts_rejected": sum(1 for ok in sp_outcomes if not ok),
                "savepoint_valid_succeeded": sum(1 for ok in sp_outcomes if ok),
                "savepoint_conservation_ok": wal_total_rows == 480,
            }

            # =====================================================================
            # B6: Soak + peak telemetry storm suppression audit + cleanup verification
            # =====================================================================
            soak_start = time.perf_counter()
            soak_ops = 0

            async def _soak_worker(idx: int) -> int:
                ops = 0
                ctx = CallContext(caller_id=f"soak-{idx:02d}")
                while (time.perf_counter() - soak_start) < soak_seconds:
                    await hot_b2.execute_write(
                        "UPDATE records SET payload = ? WHERE id = ?",
                        (f"soak-{ops}", (idx % 200) + 1),
                        ctx=ctx,
                    )
                    await hot_b2.query_one("SELECT payload FROM records WHERE id = ?", ((idx % 200) + 1,), ctx=ctx)
                    ops += 2
                return ops

            soak_counts = await asyncio.gather(*[_soak_worker(i) for i in range(20)])
            soak_ops = sum(soak_counts)

            # Inject a repetitive slow burst directly via a custom 1-second slow transaction
            # plus rapid slow reads to confirm slow_op throttling activates without flooding JSONL.
            slow_burst_db = engine.register_database(
                DatabaseProfile(
                    db_id="hot_slow_burst",
                    path=root / "hot_slow_burst.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_bench_table,
                )
            )
            await slow_burst_db.execute_write("INSERT INTO records(id, caller, payload) VALUES (1, 'sb', 'ok')")
            await asyncio.gather(
                *[
                    slow_burst_db.write_transaction(lambda c: time.sleep(0.06))
                    for _ in range(20)
                ]
            )

            peak_sys = hub.emit_periodic_sample()
            sq_probe = peak_sys.probes["sqlite"]
            report["b6_soak_and_peak_monitoring"] = {
                "soak_seconds": soak_seconds,
                "soak_total_ops": soak_ops,
                "soak_ops_per_sec": round(soak_ops / max(soak_seconds, 1e-6), 1),
                "health_state": peak_sys.health_state.value,
                "primary_bottleneck": peak_sys.primary_bottleneck,
                "rss_mb": round((peak_sys.process.rss_bytes or 0) / (1024 * 1024), 2),
                "handles": peak_sys.process.open_handles_or_fds,
                "threads": peak_sys.process.thread_count,
                "slow_op_suppressed_total": sq_probe.gauges.get("slow_op_suppressed_total"),
                "stage_latencies": {k: v.to_dict() for k, v in sq_probe.stage_latencies.items()},
                "writer_health": {
                    "written_records": peak_sys.writer_health.written_records_total,
                    "dropped_records": peak_sys.writer_health.dropped_records_total,
                    "write_failures": peak_sys.writer_health.write_failures_total,
                },
            }
        finally:
            adapter.detach()
            await engine.aclose()
            await hub.aflush(timeout_seconds=2.0)
            await hub.aclose(timeout_seconds=2.0)

        gc.collect()
        after_sampler = hub._process_sampler.sample()  # reuse read-only OS/process watermark helper
        jsonl_counts: dict[str, int] = {}
        total_lines = 0
        if perf_log.exists():
            for line in perf_log.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                total_lines += 1
                rec = json.loads(line)
                key = f"{rec['category']}:{rec['name']}"
                jsonl_counts[key] = jsonl_counts.get(key, 0) + 1

        report["resources_after_aclose"] = {
            "rss_mb": round((after_sampler.rss_bytes or 0) / (1024 * 1024), 2),
            "handles": after_sampler.open_handles_or_fds,
            "threads": after_sampler.thread_count,
            "jsonl_total_lines": total_lines,
            "jsonl_event_counts": jsonl_counts,
        }
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark LocalSqliteEngine & PerfMonitor integration.")
    parser.add_argument("--output", type=str, default=None, help="Optional JSON report path.")
    parser.add_argument("--soak-seconds", type=float, default=3.0, help="Soak duration in seconds.")
    args = parser.parse_args()

    result = asyncio.run(run_benchmark(soak_seconds=args.soak_seconds))
    rendered = json.dumps(result, ensure_ascii=False, indent=2)
    print(rendered)
    if args.output:
        Path(args.output).expanduser().write_text(rendered + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
