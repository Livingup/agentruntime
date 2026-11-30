from __future__ import annotations

import asyncio
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from agent_runtime.sqlite_engine import (
    ReadLane,
    ReadPoolConfig,
    SqliteEngineClosedError,
    SqliteEngineConfig,
    SqliteEngineFactory,
    SqliteReadOnlyViolationError,
    SqliteSealedFileError,
    DatabaseProfile,
    DatabaseTier,
    SealedReaderContract,
    DatabaseNotRegisteredError,
)


def _make_sealed(path: Path, *, rows: tuple[tuple[int, str], ...] = ((1, "one"),)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
        conn.executemany("INSERT INTO kv(id, value) VALUES (?, ?)", rows)
        conn.commit()
    finally:
        conn.close()


class _GateLease:
    def __init__(self) -> None:
        self.block = False
        self.entered = threading.Event()
        self.release = threading.Event()

    @contextmanager
    def operation_lease(self, db_path: Path):
        del db_path
        if self.block:
            self.entered.set()
            if not self.release.wait(5):
                raise TimeoutError("test lease gate was not released")
        yield


def test_missing_database_is_not_created_and_has_no_registration(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "missing" / "sealed.db"
        engine = SqliteEngineFactory.create()
        try:
            with pytest.raises(FileNotFoundError):
                await engine.register_sealed_reader("missing", path)
            assert not path.exists()
            assert not path.parent.exists()
            assert engine.list_databases() == ()
            assert not engine.telemetry.snapshot().databases
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_invalid_header_is_rejected_and_deleted_registered_file_is_not_reopened(tmp_path: Path) -> None:
    async def run() -> None:
        engine = SqliteEngineFactory.create()
        invalid = tmp_path / "not-sqlite.db"
        invalid.write_bytes(b"not a sqlite database")
        try:
            with pytest.raises(SqliteSealedFileError) as invalid_error:
                await engine.register_sealed_reader("invalid", invalid)
            assert invalid_error.value.reason == "invalid_header"
            path = tmp_path / "deleted-after-register.db"
            _make_sealed(path)
            handle = await engine.register_sealed_reader("deleted", path)
            path.unlink()
            with pytest.raises(SqliteSealedFileError) as changed_error:
                await handle.query_one("SELECT id FROM kv")
            assert changed_error.value.reason == "file_changed"
            assert not path.exists()
            assert await handle.aclose() is True
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_a_committed_row_still_only_in_wal_is_refused_not_returned_stale(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "pending-wal.db"
        writer = sqlite3.connect(path, isolation_level=None)
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("INSERT INTO kv VALUES (7, 'committed-in-wal')")
        assert Path(f"{path}-wal").is_file() and Path(f"{path}-wal").stat().st_size > 0
        # A conventional read-only connection sees the commit; ignoring the WAL would be stale.
        normal_ro = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
        try:
            assert normal_ro.execute("SELECT value FROM kv WHERE id=7").fetchone() == ("committed-in-wal",)
        finally:
            normal_ro.close()
        engine = SqliteEngineFactory.create()
        try:
            with pytest.raises(SqliteSealedFileError) as exc_info:
                await engine.register_sealed_reader("pending", path)
            assert exc_info.value.code == "sqlite_sealed_file"
            assert exc_info.value.reason == "sidecar_present"
            assert "-wal" in str(exc_info.value)
            assert "pending" not in engine.telemetry.snapshot().databases
        finally:
            await engine.aclose()
            writer.close()

    asyncio.run(run())


def test_real_dual_read_pool_runs_concurrent_reads_counts_them_and_enforces_read_only(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "concurrent.db"
        _make_sealed(path, rows=((1, "one"), (2, "two")))
        config = SqliteEngineConfig(read_pool=ReadPoolConfig(fast_max_workers=2, heavy_max_workers=1))
        engine = SqliteEngineFactory.create(config)
        handle = await engine.register_sealed_reader("sealed", path)
        try:
            sql = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2000000) SELECT COUNT(*) FROM r"
            reads = [asyncio.create_task(handle.query_one(sql)) for _ in range(2)]
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and engine.telemetry.snapshot().pools["sqlite-read-fast"].active_workers < 2:
                await asyncio.sleep(0.005)
            assert engine.telemetry.snapshot().pools["sqlite-read-fast"].active_workers == 2
            results = await asyncio.gather(*reads)
            assert [result.rows for result in results] == [((2000000,),), ((2000000,),)]
            result = await handle.query_all("SELECT id, value FROM kv ORDER BY id")
            assert result.rows == ((1, "one"), (2, "two"))
            assert result.write_epoch_observed == 0
            for sql in (
                "INSERT INTO kv VALUES (3, 'three')",
                "CREATE TABLE forbidden (id INTEGER)",
                "DROP TABLE kv",
                "PRAGMA user_version=99",
                "ATTACH DATABASE ':memory:' AS attached",
            ):
                with pytest.raises(SqliteReadOnlyViolationError):
                    await handle.query_all(sql)
            snapshot = engine.database_metrics_snapshot("sealed")
            assert snapshot.tier == "sealed"
            assert snapshot.reads_total == 3
            assert snapshot.writes_total == snapshot.commits_total == 0
        finally:
            assert await handle.aclose() is True
            await engine.aclose()

    asyncio.run(run())


def test_active_reader_pins_file_until_generation_close_returns_true(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "pinned.db"
        _make_sealed(path)
        lease = _GateLease()
        engine = SqliteEngineFactory.create(
            SqliteEngineConfig(read_pool=ReadPoolConfig(fast_max_workers=1, heavy_max_workers=1)),
            maintenance_lease=lease,
        )
        handle = await engine.register_sealed_reader("pinned", path)
        lease.block = True
        query = asyncio.create_task(handle.query_all("SELECT id FROM kv"))
        assert await asyncio.to_thread(lease.entered.wait, 2)
        release = asyncio.create_task(handle.aclose())
        await asyncio.sleep(0.03)
        assert not release.done()
        lease.release.set()
        assert (await query).rows == ((1,),)
        assert await asyncio.wait_for(release, 2) is True
        assert "pinned" not in engine.telemetry.snapshot().databases
        path.unlink()
        assert not path.exists()
        await engine.aclose()

    asyncio.run(run())


def test_old_generation_neither_reopens_deleted_path_nor_closes_replacement(tmp_path: Path) -> None:
    async def run() -> None:
        old_path = tmp_path / "retired.db"
        _make_sealed(old_path)
        engine = SqliteEngineFactory.create()
        old = await engine.register_sealed_reader("rotating", old_path)
        assert await old.aclose() is True
        old_path.unlink()
        assert not old_path.exists()
        with pytest.raises(DatabaseNotRegisteredError):
            await old.query_all("SELECT id FROM kv")
        assert not old_path.exists()
        new_path = tmp_path / "replacement.db"
        _make_sealed(new_path, rows=((2, "new"),))
        replacement = await engine.register_sealed_reader("rotating", new_path)
        assert old.close_sync() is False
        assert (await replacement.query_one("SELECT id FROM kv")).rows == ((2,),)
        assert new_path.is_file()
        assert await replacement.aclose() is True
        await engine.aclose()

    asyncio.run(run())


def test_engine_stop_waits_for_worker_and_old_handle_reports_not_owned_release(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "stop.db"
        _make_sealed(path)
        lease = _GateLease()
        engine = SqliteEngineFactory.create(
            SqliteEngineConfig(read_pool=ReadPoolConfig(fast_max_workers=1, heavy_max_workers=1)),
            maintenance_lease=lease,
        )
        handle = await engine.register_sealed_reader("stop", path)
        lease.block = True
        query = asyncio.create_task(handle.query_one("SELECT id FROM kv"))
        assert await asyncio.to_thread(lease.entered.wait, 2)
        stopped = asyncio.create_task(engine.aclose())
        await asyncio.sleep(0.03)
        assert not stopped.done()
        lease.release.set()
        with pytest.raises(SqliteEngineClosedError):
            await query
        await asyncio.wait_for(stopped, 3)
        assert handle.close_sync() is False
        path.unlink()
        assert not path.exists()

    asyncio.run(run())


def test_path_change_and_sidecar_created_after_registration_fail_closed(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "changed.db"
        _make_sealed(path)
        engine = SqliteEngineFactory.create()
        handle = await engine.register_sealed_reader("changed", path)
        sidecar = Path(f"{path}-wal")
        sidecar.write_bytes(b"")
        try:
            with pytest.raises(SqliteSealedFileError) as exc_info:
                await handle.query_all("SELECT id FROM kv")
            assert exc_info.value.reason == "sidecar_present"
        finally:
            sidecar.unlink(missing_ok=True)
            assert await handle.aclose() is True
            await engine.aclose()

    asyncio.run(run())


def test_gateway_async_and_worker_sync_registration_share_public_contract(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "gateway.db"
        _make_sealed(path)
        gateway = SqliteEngineFactory.create_gateway()
        try:
            with pytest.raises(RuntimeError, match="cannot block an event loop"):
                gateway.register_sealed_reader_sync("wrong-thread", path)
            async_handle = await gateway.register_sealed_reader("async", path)
            assert isinstance(async_handle, SealedReaderContract)
            assert (await async_handle.query_one("SELECT id FROM kv")).rows == ((1,),)
            assert await async_handle.aclose() is True
            sync_handle = await asyncio.to_thread(
                gateway.register_sealed_reader_sync, "sync-worker", path,
            )
            assert isinstance(sync_handle, SealedReaderContract)
            assert (await sync_handle.query_one("SELECT id FROM kv")).rows == ((1,),)
            assert await sync_handle.aclose() is True
        finally:
            await gateway.aclose()

    asyncio.run(run())


def test_sealed_file_path_cannot_be_registered_as_writable_or_twice(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "exclusive.db"
        _make_sealed(path)
        engine = SqliteEngineFactory.create()
        owner = await engine.register_sealed_reader("owner", path)
        try:
            with pytest.raises(SqliteSealedFileError) as writable_alias:
                engine.register_database(DatabaseProfile(db_id="writer-alias", path=path, tier=DatabaseTier.HOT))
            assert writable_alias.value.reason == "managed_path"
            with pytest.raises(SqliteSealedFileError) as reader_alias:
                await engine.register_sealed_reader("reader-alias", path)
            assert reader_alias.value.reason == "managed_path"
            assert (await owner.query_one("SELECT id FROM kv")).rows == ((1,),)
        finally:
            assert await owner.aclose() is True
            await engine.aclose()

    asyncio.run(run())


def test_false_close_is_not_a_delete_fence_when_another_id_pins_same_path(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "shared-after-generation.db"
        _make_sealed(path)
        engine = SqliteEngineFactory.create()
        first = await engine.register_sealed_reader("first", path)
        assert first.close_sync() is True
        second = await engine.register_sealed_reader("second", path)
        # False only says this stale handle performed no release. It cannot authorize unlinking path.
        assert first.close_sync() is False
        assert (await second.query_one("SELECT id FROM kv")).rows == ((1,),)
        assert path.is_file()
        assert await second.aclose() is True
        path.unlink()
        await engine.aclose()

    asyncio.run(run())
