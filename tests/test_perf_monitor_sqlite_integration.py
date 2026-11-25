import ast
import asyncio
import json
from pathlib import Path
import sqlite3
import time

from agent_runtime.perf_monitor import (
    BasePerfSink,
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
    SqliteEngineConfig,
    SqliteEngineFactory,
    SqliteTelemetryConfig,
    WalCheckpointConfig,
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


def test_sqlite_engine_and_perf_monitor_zero_reverse_dependency_boundaries() -> None:
    base_dir = Path(__file__).resolve().parents[1] / "src" / "agent_runtime"
    sqe_dir = base_dir / "sqlite_engine"
    perf_dir = base_dir / "perf_monitor"

    # 1. sqlite_engine must never import perf_monitor, file_io, logging, or logging_setup
    for py_file in sqe_dir.rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("perf_monitor" in m for m in imports), f"sqlite_engine imports perf_monitor: {py_file}"
        assert not any("file_io" in m for m in imports), f"sqlite_engine imports file_io: {py_file}"
        assert not any(
            m == "logging" or m.startswith("logging.") or "logging_setup" in m for m in imports
        ), f"sqlite_engine imports logging: {py_file}"

    # 2. Four-layer isolation inside sqlite_engine
    for py_file in (sqe_dir / "north_gateway").rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("infrastructure" in m for m in imports)
    for py_file in (sqe_dir / "infrastructure").rglob("*.py"):
        imports = _extract_imported_modules(py_file)
        assert not any("north_gateway" in m for m in imports)

    # 3. perf_monitor must not touch sqlite_engine outside approved adapter boundaries
    for py_file in perf_dir.rglob("*.py"):
        rel = py_file.relative_to(perf_dir).as_posix()
        imports = _extract_imported_modules(py_file)
        if rel not in ("infrastructure/sqlite_probe.py", "perf_monitor_factory.py", "__init__.py"):
            assert not any("sqlite_engine" in m for m in imports), (
                f"core perf_monitor file must stay independent of sqlite_engine: {py_file}"
            )
        assert not any("sqlite_engine.infrastructure" in m for m in imports), (
            f"perf_monitor must only import sqlite_engine top-level exports: {py_file}"
        )


def test_sqlite_perf_adapter_jsonl_integration_and_slow_op_storm_throttling(tmp_path: Path) -> None:
    perf_log = tmp_path / "logs" / "backend-performance.jsonl"

    async def run() -> None:
        perf_cfg = PerfMonitorConfig(
            writer=PerfWriterConfig(log_path=perf_log, batch_size=32, flush_interval_ms=20),
            sampler=ResourceSamplerConfig(enabled=True, sample_interval_seconds=0.05),
            thresholds=PerfThresholdsConfig(stuck_op_min_elapsed_ms=50.0),
            enable_event_loop_probe=True,
            event_loop_sample_interval_seconds=0.02,
        )
        sqe_cfg = SqliteEngineConfig(
            wal=WalCheckpointConfig(wal_soft_limit_bytes=512, wal_hard_limit_bytes=2048),
            telemetry=SqliteTelemetryConfig(
                slow_sqlite_exec_ms=0.0,  # every SQL triggers slow_op for storm-throttle verification
                degraded_stuck_seconds=0.05,
                overloaded_stuck_seconds=5.0,
            ),
        )
        sink = BasePerfSink()
        async with SqliteEngineFactory.create(sqe_cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="obs_db",
                    path=tmp_path / "obs.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=lambda c: c.execute(
                        "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, body TEXT NOT NULL)"
                    ),
                )
            )
            async with PerfMonitorFactory.create_gateway(perf_cfg, sinks=[sink], auto_start=False) as perf_gw:
                adapter = PerfMonitorFactory.attach_sqlite(
                    perf_gw._hub,
                    engine,
                    slow_op_throttle_window_seconds=1.0,
                )
                try:
                    # Fire 50 identical writes rapidly: 1st emits sqlite.slow_op, next 49 are throttled
                    await asyncio.gather(
                        *[
                            db.execute_write(
                                "INSERT INTO events(id, body) VALUES (?, ?)",
                                (i, "payload"),
                                ctx=CallContext(caller_id="storm-caller"),
                            )
                            for i in range(1, 51)
                        ]
                    )
                    # Same identical SELECT 25 times -> also throttled
                    for _ in range(25):
                        await db.query_one("SELECT COUNT(*) FROM events")

                    # Force checkpoint to emit WAL alert (wal > 2048 bytes)
                    await asyncio.gather(
                        *[
                            db.execute_write(
                                "INSERT INTO events(id, body) VALUES (?, ?)",
                                (i, "x" * 200),
                            )
                            for i in range(100, 140)
                        ]
                    )
                    await db.checkpoint_now(mode="TRUNCATE")

                    # Stall a transaction briefly to trigger health change & non-blocking PerfHub stuck detection
                    hold = [True]
                    started = [False]

                    def _stall(conn: sqlite3.Connection) -> None:
                        del conn
                        started[0] = True
                        while hold[0]:
                            time.sleep(0.01)

                    stall_task = asyncio.create_task(db.write_transaction(_stall))
                    while not started[0]:
                        await asyncio.sleep(0.005)
                    await asyncio.sleep(0.12)

                    sys_snap = perf_gw.snapshot()
                    assert "sqlite" in sys_snap.probes
                    sq_probe = sys_snap.probes["sqlite"]
                    assert sq_probe.gauges["slow_op_suppressed_total"] > 0
                    assert len(sq_probe.stuck_operations) >= 1

                    hold[0] = False
                    await stall_task
                    await perf_gw.aflush()
                finally:
                    adapter.detach()

        assert perf_log.exists()
        records = [json.loads(line) for line in perf_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        names = [r["name"] for r in records]
        assert "sqlite.summary" in names
        assert "sqlite.slow_op" in names
        assert "sqlite.wal_alert" in names
        assert "sqlite.health_changed" in names
        slow_op_count = sum(1 for r in records if r["name"] == "sqlite.slow_op")
        # 50 identical writes + 40 identical writes + 25 reads should be compressed by time-window throttling
        assert slow_op_count < 15

    asyncio.run(run())
