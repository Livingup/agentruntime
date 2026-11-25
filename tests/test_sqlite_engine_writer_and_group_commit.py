import asyncio
from pathlib import Path
import sqlite3
import time

import pytest

from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseProfile,
    DatabaseTier,
    ReadPoolConfig,
    SqliteBackpressureRejectedError,
    SqliteBackpressureTimeoutError,
    SqliteEngineConfig,
    SqliteEngineFactory,
    WriteBackpressurePolicy,
    WriterConfig,
)


def _init_items_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS items (
            id INTEGER PRIMARY KEY,
            val TEXT NOT NULL
        )
        """
    )


def test_100_coroutine_group_commit_and_row_conservation(tmp_path: Path) -> None:
    async def run() -> None:
        cfg = SqliteEngineConfig(
            writer=WriterConfig(group_commit_window_ms=3, max_batch_ops=64),
        )
        async with SqliteEngineFactory.create(cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="hot_group",
                    path=tmp_path / "hot_group.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_items_table,
                )
            )
            receipts = await asyncio.gather(
                *[
                    db.execute_write(
                        "INSERT INTO items(id, val) VALUES (?, ?)",
                        (i, f"v-{i}"),
                        ctx=CallContext(caller_id=f"agent-{i % 10}", operation_name="insert_item"),
                    )
                    for i in range(1, 101)
                ]
            )
            assert len(receipts) == 100
            max_batch_seen = max(r.batch_size for r in receipts)
            assert max_batch_seen > 1

            snap = db.metrics_snapshot()
            assert snap.writes_total == 100
            assert snap.avg_batch_tx_size > 1.0
            assert snap.busy_error_total == 0

            res = await db.query_all("SELECT COUNT(*) FROM items")
            assert res.rows[0][0] == 100

    asyncio.run(run())


def test_savepoint_isolates_single_item_error_in_group_commit_batch(tmp_path: Path) -> None:
    async def run() -> None:
        cfg = SqliteEngineConfig(
            writer=WriterConfig(group_commit_window_ms=5, max_batch_ops=32),
        )
        async with SqliteEngineFactory.create(cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="savepoint_db",
                    path=tmp_path / "savepoint.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_items_table,
                )
            )
            await db.execute_write("INSERT INTO items(id, val) VALUES (1, 'seed')")

            async def _write_row(idx: int) -> str:
                try:
                    await db.execute_write("INSERT INTO items(id, val) VALUES (?, ?)", (idx, f"row-{idx}"))
                    return "ok"
                except sqlite3.IntegrityError:
                    return "integrity_err"

            # Force duplicate id=1 into the concurrent batch alongside valid ids 2..15.
            results = await asyncio.gather(*([_write_row(1)] + [_write_row(i) for i in range(2, 16)]))
            assert results[0] == "integrity_err"
            assert all(r == "ok" for r in results[1:])

            cnt = await db.query_one("SELECT COUNT(*) FROM items")
            assert cnt.rows[0][0] == 15

    asyncio.run(run())


def test_write_transaction_atomic_read_modify_write(tmp_path: Path) -> None:
    async def run() -> None:
        async with SqliteEngineFactory.create() as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="tx_db",
                    path=tmp_path / "tx.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=lambda c: c.execute(
                        "CREATE TABLE IF NOT EXISTS counters (k TEXT PRIMARY KEY, n INTEGER NOT NULL)"
                    ),
                )
            )
            await db.execute_write("INSERT INTO counters(k, n) VALUES ('c', 0)")

            def _inc(conn: sqlite3.Connection) -> int:
                cur = conn.execute("SELECT n FROM counters WHERE k = 'c'")
                cur_val = int(cur.fetchone()[0])
                cur.close()
                new_val = cur_val + 1
                conn.execute("UPDATE counters SET n = ? WHERE k = 'c'", (new_val,))
                return new_val

            results = await asyncio.gather(*[db.write_transaction(_inc) for _ in range(25)])
            returned_vals = sorted(res for res, _receipt in results)
            assert returned_vals == list(range(1, 26))

    asyncio.run(run())


def test_buffered_async_cooperative_yield_and_read_your_own_writes(tmp_path: Path) -> None:
    async def run() -> None:
        max_lag_ms = 0.0
        stop_ticker = False

        async def _lag_ticker() -> None:
            nonlocal max_lag_ms
            last = time.perf_counter()
            while not stop_ticker:
                await asyncio.sleep(0.005)
                now = time.perf_counter()
                lag = max(0.0, (now - last - 0.005) * 1000.0)
                if lag > max_lag_ms:
                    max_lag_ms = lag
                last = now

        cfg = SqliteEngineConfig(
            writer=WriterConfig(group_commit_window_ms=1, buffered_flush_interval_ms=10, max_pending_writes=4096),
        )
        async with SqliteEngineFactory.create(cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="buf_db",
                    path=tmp_path / "buf.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_items_table,
                )
            )
            await db.ensure_initialized()
            ticker = asyncio.create_task(_lag_ticker())
            try:
                last_ack = None
                for i in range(1, 1001):
                    ack = await db.enqueue_write("INSERT INTO items(id, val) VALUES (?, ?)", (i, f"b-{i}"))
                    assert ack.accepted and not ack.dropped
                    last_ack = ack

                assert last_ack is not None and last_ack.write_epoch is not None
                row = await db.query_one(
                    "SELECT COUNT(*) FROM items",
                    min_write_epoch=last_ack.write_epoch,
                )
                assert row.rows[0][0] == 1000
                assert max_lag_ms < 150.0
            finally:
                stop_ticker = True
                await ticker

    asyncio.run(run())


def test_write_backpressure_policies(tmp_path: Path) -> None:
    async def run() -> None:
        # 1. REJECT_NEWEST when queue capacity=2 is saturated by a stalled transaction
        reject_cfg = SqliteEngineConfig(
            writer=WriterConfig(
                group_commit_window_ms=0,
                max_batch_ops=1,
                max_pending_writes=2,
                backpressure=WriteBackpressurePolicy.REJECT_NEWEST,
            )
        )
        gate_started = asyncio.Event()
        release_event = [False]

        async with SqliteEngineFactory.create(reject_cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="bp_reject",
                    path=tmp_path / "bp_reject.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_items_table,
                )
            )
            await db.ensure_initialized()

            def _slow_first(conn: sqlite3.Connection) -> None:
                del conn
                while not release_event[0]:
                    time.sleep(0.01)

            slow_task = asyncio.create_task(db.write_transaction(_slow_first))
            await asyncio.sleep(0.03)
            # Fill pending queue slots (max_pending_writes=2)
            a1 = await db.enqueue_write("INSERT INTO items(id, val) VALUES (1, 'a')")
            a2 = await db.enqueue_write("INSERT INTO items(id, val) VALUES (2, 'b')")
            assert a1.accepted and a2.accepted
            a3 = await db.enqueue_write("INSERT INTO items(id, val) VALUES (3, 'c')")
            assert not a3.accepted and a3.dropped
            with pytest.raises(SqliteBackpressureRejectedError):
                await db.execute_write("INSERT INTO items(id, val) VALUES (4, 'd')")
            release_event[0] = True
            await slow_task
            await db.flush()
            del gate_started

        # 2. WAIT_WITH_TIMEOUT times out cleanly when queue stays blocked
        timeout_cfg = SqliteEngineConfig(
            writer=WriterConfig(
                group_commit_window_ms=0,
                max_batch_ops=1,
                max_pending_writes=1,
                wait_timeout_ms=60,
                backpressure=WriteBackpressurePolicy.WAIT_WITH_TIMEOUT,
            )
        )
        hold_flag = [True]
        async with SqliteEngineFactory.create(timeout_cfg) as engine:
            db = engine.register_database(
                DatabaseProfile(
                    db_id="bp_timeout",
                    path=tmp_path / "bp_timeout.db",
                    tier=DatabaseTier.HOT,
                    schema_initializer=_init_items_table,
                )
            )
            await db.ensure_initialized()

            def _blocker(conn: sqlite3.Connection) -> None:
                del conn
                while hold_flag[0]:
                    time.sleep(0.01)

            t1 = asyncio.create_task(db.write_transaction(_blocker))
            await asyncio.sleep(0.03)
            t2 = asyncio.create_task(db.execute_write("INSERT INTO items(id, val) VALUES (1, 'q')"))
            await asyncio.sleep(0.01)
            with pytest.raises(SqliteBackpressureTimeoutError):
                await db.execute_write("INSERT INTO items(id, val) VALUES (2, 't')")
            hold_flag[0] = False
            await t1
            await t2

    asyncio.run(run())


def test_cold_db_async_lease_isolates_distinct_cold_databases(tmp_path: Path) -> None:
    async def run() -> None:
        cfg = SqliteEngineConfig(
            read_pool=ReadPoolConfig(cold_write_max_workers=2, cold_write_max_pending=32),
        )
        hold_c1 = [True]
        c1_entered = [False]
        async with SqliteEngineFactory.create(cfg) as engine:
            c1 = engine.register_database(
                DatabaseProfile(
                    db_id="cold_1",
                    path=tmp_path / "cold1.db",
                    tier=DatabaseTier.COLD,
                    schema_initializer=_init_items_table,
                )
            )
            c2 = engine.register_database(
                DatabaseProfile(
                    db_id="cold_2",
                    path=tmp_path / "cold2.db",
                    tier=DatabaseTier.COLD,
                    schema_initializer=_init_items_table,
                )
            )
            await c1.ensure_initialized()
            await c2.ensure_initialized()

            def _slow_c1(conn: sqlite3.Connection) -> None:
                c1_entered[0] = True
                while hold_c1[0]:
                    time.sleep(0.01)
                conn.execute("INSERT INTO items(id, val) VALUES (1, 'c1')")

            c1_blocker = asyncio.create_task(c1.write_transaction(_slow_c1))
            while not c1_entered[0]:
                await asyncio.sleep(0.005)

            # Flood c1 with 6 queued writers. Without pre-pool async_lease(db_id),
            # the 2nd queued c1 writer would consume the 2nd worker in cold_write pool (max=2)
            # and deadlock/starve c2!
            c1_waiters = [
                asyncio.create_task(c1.execute_write("INSERT INTO items(id, val) VALUES (?, ?)", (i, "wait")))
                for i in range(10, 16)
            ]
            await asyncio.sleep(0.02)

            # c2 must complete immediately using the free 2nd cold_write worker!
            await asyncio.wait_for(
                c2.execute_write("INSERT INTO items(id, val) VALUES (1, 'fast_c2')"),
                timeout=1.5,
            )

            hold_c1[0] = False
            await c1_blocker
            await asyncio.gather(*c1_waiters)

            c2_row = await c2.query_one("SELECT COUNT(*) FROM items")
            assert c2_row.rows[0][0] == 1
            assert engine.telemetry.snapshot().active_cold_db_locks == 0

    asyncio.run(run())
