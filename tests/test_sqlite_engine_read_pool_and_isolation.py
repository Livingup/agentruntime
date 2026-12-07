import asyncio
from pathlib import Path
import sqlite3
import tempfile
import time

import pytest

from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    ReadPoolConfig,
    SqliteEngineConfig,
    SqliteEngineFactory,
    SqliteQueryInterruptedError,
    SqliteReadOnlyViolationError,
)


def _init_kv(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_kv_val ON kv(val)")


def test_query_only_enforced_and_concurrent_wal_reads_unblocked(tmp_path: Path) -> None:
    async def run() -> None:
        async with SqliteEngineFactory.create() as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="ro_test",
                    path=tmp_path / "ro_test.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_kv,
                )
            )
            await db.execute_write("INSERT INTO kv(id, val) VALUES (1, 'hello')")

            # Read connection has query_only=ON
            with pytest.raises(SqliteReadOnlyViolationError):
                await db.query_all("INSERT INTO kv(id, val) VALUES (2, 'illegal')")

            # Readers never block even while a writer transaction holds the write connection open
            in_tx = [False]
            release_tx = [False]

            def _slow_writer(conn: sqlite3.Connection) -> None:
                in_tx[0] = True
                conn.execute("INSERT INTO kv(id, val) VALUES (2, 'pending')")
                while not release_tx[0]:
                    time.sleep(0.01)

            writer_task = asyncio.create_task(db.write_transaction(_slow_writer))
            while not in_tx[0]:
                await asyncio.sleep(0.005)

            read_res = await asyncio.wait_for(db.query_all("SELECT id, val FROM kv ORDER BY id"), timeout=1.5)
            assert read_res.rows == ((1, "hello"),)

            release_tx[0] = True
            await writer_task

            after_res = await db.query_all("SELECT id, val FROM kv ORDER BY id")
            assert after_res.rows == ((1, "hello"), (2, "pending"))

    asyncio.run(run())


def test_read_bulkhead_fast_vs_heavy_and_singleflight_cancel_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        cfg = SqliteEngineConfig(
            read_pool=ReadPoolConfig(fast_max_workers=2, heavy_max_workers=1),
        )
        async with SqliteEngineFactory.create(cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="bulkhead",
                    path=tmp_path / "bulkhead.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_kv,
                )
            )
            await db.execute_write("INSERT INTO kv(id, val) VALUES (1, 'one')")

            # Occupy the single heavy read worker with a slow recursive CTE
            heavy_sql = """
                WITH RECURSIVE r(n) AS (
                    SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 20000000
                )
                SELECT MAX(n) FROM r
            """
            heavy_task = asyncio.create_task(db.query_one(heavy_sql, lane=ReadLane.HEAVY, deadline_ms=5000))
            await asyncio.sleep(0.02)

            # Fast read lane completes rapidly despite saturated heavy lane
            fast_res = await asyncio.wait_for(db.query_one("SELECT val FROM kv WHERE id = 1", lane=ReadLane.FAST), timeout=1.0)
            assert fast_res.rows[0][0] == "one"
            heavy_task.cancel()
            with pytest.raises((asyncio.CancelledError, SqliteQueryInterruptedError)):
                await heavy_task

            # Singleflight: concurrent calls share one query, cancelling one waiter does not fail peers
            sf_tasks = [
                asyncio.create_task(
                    db.query_all(
                        "SELECT id, val FROM kv",
                        singleflight_key="all_kv",
                        ctx=CallContext(caller_id=f"c-{i}"),
                    )
                )
                for i in range(10)
            ]
            sf_tasks[0].cancel()
            results = await asyncio.gather(*sf_tasks, return_exceptions=True)
            assert isinstance(results[0], asyncio.CancelledError)
            for res in results[1:]:
                assert not isinstance(res, BaseException)
                assert res.rows == ((1, "one"),)
            assert engine.telemetry.snapshot().singleflight_saved_total >= 1

    asyncio.run(run())


def test_conn_interrupt_aborts_slow_read_on_timeout_and_releases_windows_handles() -> None:
    async def run() -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            async with SqliteEngineFactory.create() as engine:
                db = engine.register_database(
                    DatabaseProfile(
                        db_id="interrupt_db",
                        path=tmp_path / "interrupt.db",
                        tier=DatabaseTier.HOT,
                        schema_initializer=_init_kv,
                    )
                )
                await db.execute_write("INSERT INTO kv(id, val) VALUES (1, 'v')")

                slow_cte = """
                    WITH RECURSIVE cnt(x) AS (
                        SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 100000000
                    )
                    SELECT COUNT(*) FROM cnt
                """
                t0 = time.perf_counter()
                with pytest.raises(SqliteQueryInterruptedError):
                    await db.query_one(slow_cte, lane=ReadLane.HEAVY, deadline_ms=100)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                assert elapsed_ms < 2500.0

                snap = engine.telemetry.snapshot()
                assert snap.read_interrupted_total >= 1
                assert snap.databases["interrupt_db"].read_interrupted_total >= 1

                # Pool remains healthy for subsequent reads
                ok = await db.query_one("SELECT val FROM kv WHERE id = 1")
                assert ok.rows[0][0] == "v"
        # Reaching here confirms TemporaryDirectory rmtree succeeded on Windows with zero open handle leaks.

    asyncio.run(run())


def test_find_database_by_path_normalized_lookup(tmp_path: Path) -> None:
    async def run() -> None:
        target = tmp_path / "sub" / "lookup.db"
        unregistered = tmp_path / "sub" / "other.db"
        async with SqliteEngineFactory.create() as engine:
            assert engine.find_database_by_path(target) is None
            handle = engine.register_database(
                DatabaseProfile(
                    db_id="lookup_db",
                    path=target,
                    tier=DatabaseTier.COLD,
                    schema_initializer=_init_kv,
                )
            )
            found = engine.find_database_by_path(tmp_path / "sub" / "." / "lookup.db")
            assert found is not None and found.db_id == handle.db_id
            assert engine.find_database_by_path(unregistered) is None
            await engine.unregister_database("lookup_db")
            assert engine.find_database_by_path(target) is None

    asyncio.run(run())
