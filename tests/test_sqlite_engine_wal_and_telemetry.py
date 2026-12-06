import asyncio
from pathlib import Path
import sqlite3
import time

from agent_runtime.sqlite_engine import (
    BaseSqliteTelemetryObserver,
    CallContext,
    DatabaseProfile,
    DatabaseTier,
    SlowSqlRecord,
    SqliteEngineConfig,
    SqliteEngineFactory,
    SqliteHealthState,
    SqliteTelemetryConfig,
    WalAlertRecord,
    WalCheckpointConfig,
)
from agent_runtime.sqlite_engine.infrastructure.connection_factory import sanitize_sql_fingerprint


def _init_scan_table(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS logs (id INTEGER PRIMARY KEY, category TEXT NOT NULL, payload TEXT NOT NULL)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_logs_category ON logs(category)")


def test_sql_fingerprint_sanitization_redacts_secrets_and_collapses_in_lists() -> None:
    raw = """
        -- user lookup query
        SELECT id, /* inline */ payload
        FROM logs
        WHERE category = 'secret_token_123' AND id IN (1, 2, 3, 4, 5)
    """
    fp = sanitize_sql_fingerprint(raw)
    assert "secret_token_123" not in fp
    assert "user lookup query" not in fp
    assert "inline" not in fp
    assert "IN (?)" in fp
    assert "category = ?" in fp


def test_wal_checkpoint_and_wal_hard_limit_alert(tmp_path: Path) -> None:
    alerts: list[WalAlertRecord] = []

    class _AlertObserver(BaseSqliteTelemetryObserver):
        def on_wal_alert(self, record: WalAlertRecord) -> None:
            alerts.append(record)

    async def run() -> None:
        cfg = SqliteEngineConfig(
            wal=WalCheckpointConfig(
                enabled=True,
                checkpoint_interval_seconds=10.0,
                wal_soft_limit_bytes=1024,
                wal_hard_limit_bytes=4096,
            ),
        )
        async with SqliteEngineFactory.create(cfg, observers=[_AlertObserver()]) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="wal_db",
                    path=tmp_path / "wal.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_scan_table,
                )
            )
            payload = "x" * 200
            await asyncio.gather(
                *[
                    db.execute_write(
                        "INSERT INTO logs(category, payload) VALUES (?, ?)",
                        ("cat", payload),
                    )
                    for _ in range(120)
                ]
            )
            wal_file = tmp_path / "wal.db-wal"
            assert wal_file.exists() and wal_file.stat().st_size > 4096

            # Force checkpoint PASSIVE -> triggers hard-limit WAL alert & resets WAL frames
            status = await db.checkpoint_now(mode="TRUNCATE")
            assert status.duration_ms >= 0.0
            assert len(alerts) >= 1
            assert alerts[0].db_id == "wal_db"

            # Subsequent snapshot captures WAL checkpoint metrics cleanly
            snap = engine.telemetry.snapshot()
            assert snap.wal_checkpoint_latency_ms.count >= 1
            assert snap.databases["wal_db"].wal_checkpoint_total >= 1

    asyncio.run(run())


def test_full_table_scan_detection_stuck_ops_and_prometheus(tmp_path: Path) -> None:
    slow_events: list[SlowSqlRecord] = []

    class _ScanObs(BaseSqliteTelemetryObserver):
        def on_slow_operation(self, record: SlowSqlRecord) -> None:
            slow_events.append(record)

    async def run_scan_check() -> None:
        cfg = SqliteEngineConfig(
            telemetry=SqliteTelemetryConfig(
                slow_sqlite_exec_ms=0.0,  # trigger EXPLAIN QUERY PLAN inspection on SELECT
            ),
        )
        async with SqliteEngineFactory.create(cfg, observers=[_ScanObs()]) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="scan_db",
                    path=tmp_path / "scan.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_scan_table,
                )
            )
            await db.execute_write("INSERT INTO logs(category, payload) VALUES ('alpha', 'secret_payload')")

            await db.query_all(
                "SELECT id FROM logs WHERE category = ?",
                ("alpha",),
                ctx=CallContext(caller_id="reader-a"),
            )
            await db.query_all(
                "SELECT id FROM logs WHERE payload = ?",
                ("secret_payload",),
                ctx=CallContext(caller_id="reader-b"),
            )
            assert any(r.has_full_table_scan is False for r in slow_events if "category = ?" in r.sql_fingerprint)
            assert any(r.has_full_table_scan is True for r in slow_events if "payload = ?" in r.sql_fingerprint)

    asyncio.run(run_scan_check())

    health_changes: list[tuple[SqliteHealthState, SqliteHealthState]] = []

    class _HealthObs(BaseSqliteTelemetryObserver):
        def on_health_state_changed(
            self,
            prev_state: SqliteHealthState,
            new_state: SqliteHealthState,
            reasons: list[str],
        ) -> None:
            del reasons
            health_changes.append((prev_state, new_state))

    async def run_health_check() -> None:
        cfg = SqliteEngineConfig(
            telemetry=SqliteTelemetryConfig(
                slow_sqlite_exec_ms=5000.0,
                degraded_stuck_seconds=0.05,
                overloaded_stuck_seconds=10.0,
            ),
        )
        async with SqliteEngineFactory.create(cfg, observers=[_HealthObs()]) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="tele_db",
                    path=tmp_path / "tele.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_scan_table,
                )
            )
            await db.ensure_initialized()

            # In-flight stuck detection while writer stalls
            hold = [True]
            entered = [False]

            def _staller(conn: sqlite3.Connection) -> None:
                del conn
                entered[0] = True
                while hold[0]:
                    time.sleep(0.01)

            task = asyncio.create_task(
                db.write_transaction(_staller, ctx=CallContext(caller_id="stuck-caller", operation_name="stall_tx"))
            )
            while not entered[0]:
                await asyncio.sleep(0.005)
            await asyncio.sleep(0.08)

            stuck = engine.telemetry.list_stuck_operations(min_elapsed_ms=30.0)
            assert len(stuck) >= 1
            assert stuck[0].caller_id == "stuck-caller"

            snap = engine.telemetry.snapshot()
            assert snap.health_state == SqliteHealthState.DEGRADED
            assert any(curr == SqliteHealthState.DEGRADED for _prev, curr in health_changes)

            prom = engine.telemetry.prometheus_metrics()
            assert "sqlite_engine_health_state" in prom
            assert "sqlite_engine_stage_latency_ms" in prom

            hold[0] = False
            await task

    asyncio.run(run_health_check())


def test_wal_idle_truncate_and_epoch_dedup_and_subquery_scan_false_positive(tmp_path: Path) -> None:
    slow_events: list[SlowSqlRecord] = []

    class _ScanObs(BaseSqliteTelemetryObserver):
        def on_slow_operation(self, record: SlowSqlRecord) -> None:
            slow_events.append(record)

    async def run() -> None:
        cfg = SqliteEngineConfig(
            wal=WalCheckpointConfig(
                enabled=True,
                checkpoint_interval_seconds=0.05,
                idle_checkpoint_seconds=0.05,
                idle_wal_min_bytes=1024,
                wal_soft_limit_bytes=2048,
                wal_hard_limit_bytes=1024 * 1024,
            ),
            telemetry=SqliteTelemetryConfig(slow_sqlite_exec_ms=0.0),
        )
        async with SqliteEngineFactory.create(cfg, observers=[_ScanObs()]) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="idle_db",
                    path=tmp_path / "idle.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_scan_table,
                )
            )
            payload = "y" * 256
            for _ in range(30):
                await db.execute_write(
                    "INSERT INTO logs(category, payload) VALUES (?, ?)",
                    ("cat", payload),
                )
            wal_file = tmp_path / "idle.db-wal"
            assert wal_file.exists() and wal_file.stat().st_size >= 1024

            # Wait briefly so idle TRUNCATE runs once and reclaims WAL to 0 bytes.
            deadline = time.perf_counter() + 2.0
            while wal_file.exists() and wal_file.stat().st_size > 0 and time.perf_counter() < deadline:
                await asyncio.sleep(0.05)

            assert (not wal_file.exists()) or wal_file.stat().st_size == 0
            count_after_idle = engine.telemetry.snapshot().databases["idle_db"].wal_checkpoint_total
            assert count_after_idle >= 1

            # Wait across multiple 50ms sweep ticks without writes -> checkpoint_total must stay frozen.
            await asyncio.sleep(0.3)
            count_after_quiet = engine.telemetry.snapshot().databases["idle_db"].wal_checkpoint_total
            assert count_after_quiet == count_after_idle

            # Indexed subquery wrapper must NOT be flagged as full table scan.
            slow_events.clear()
            rows = await db.query_all(
                "SELECT COUNT(*) FROM (SELECT id FROM logs WHERE category = ?)",
                ("cat",),
                ctx=CallContext(caller_id="subquery-reader"),
            )
            assert rows.rows[0][0] == 30
            assert any(r.caller_id == "subquery-reader" and r.has_full_table_scan is False for r in slow_events)

            # CTE CO-ROUTINE / MATERIALIZE alias SCAN must NOT be flagged as full table scan.
            slow_events.clear()
            cte_rows = await db.query_all(
                "WITH latest_bubbles AS (SELECT id FROM logs WHERE category = ?) "
                "SELECT COUNT(*) FROM latest_bubbles",
                ("cat",),
                ctx=CallContext(caller_id="cte-reader"),
            )
            assert cte_rows.rows[0][0] == 30
            assert any(r.caller_id == "cte-reader" and r.has_full_table_scan is False for r in slow_events)

    asyncio.run(run())
