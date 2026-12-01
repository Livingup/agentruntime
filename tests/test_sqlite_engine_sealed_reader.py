from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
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
from agent_runtime.sqlite_engine.infrastructure import read_pool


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
        self.loop = asyncio.get_running_loop()
        self.entered = asyncio.Event()
        self.release = threading.Event()

    @contextmanager
    def operation_lease(self, db_path: Path):
        del db_path
        if self.block:
            self.loop.call_soon_threadsafe(self.entered.set)
            if not self.release.wait(5):
                raise TimeoutError("test lease gate was not released")
        yield


def test_missing_database_is_not_created_and_has_no_registration(tmp_path: Path) -> None:
    async def run() -> None:
        path = tmp_path / "missing" / "sealed.db"

        class NoLeaseExpected:
            def operation_lease(self, db_path):
                pytest.fail(f"unsafe/missing file reached host lease: {db_path}")

        engine = SqliteEngineFactory.create(maintenance_lease=NoLeaseExpected())
        try:
            with pytest.raises(FileNotFoundError):
                await engine.register_sealed_reader("missing", path)
            with pytest.raises(SqliteSealedFileError) as unsafe:
                await engine.register_sealed_reader("unsafe", path.parent / ".." / "sealed.db")
            assert unsafe.value.reason == "unsafe_path"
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
        await asyncio.wait_for(lease.entered.wait(), 2)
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
        with pytest.raises(DatabaseNotRegisteredError) as error:
            await old.query_all("SELECT id FROM kv")
        assert (error.value.code, error.value.db_id) == ("db_not_registered", "rotating")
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
        await asyncio.wait_for(lease.entered.wait(), 2)
        stopped = asyncio.create_task(engine.aclose())
        await asyncio.sleep(0.03)
        assert not stopped.done()
        lease.release.set()
        with pytest.raises(SqliteEngineClosedError):
            await query
        await asyncio.wait_for(stopped, 3)
        path.unlink()
        with pytest.raises(SqliteEngineClosedError) as error:
            await handle.query_one("SELECT id FROM kv")
        assert error.value.code == "sqlite_engine_closed"
        assert await handle.aclose() is False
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


@pytest.mark.parametrize("entry", ["async", "sync_worker"])
def test_registration_validates_files_on_worker_outside_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str,
) -> None:
    async def run() -> None:
        path = tmp_path / "registration.db"
        _make_sealed(path)
        loop_tid = threading.get_ident()
        local = threading.local()
        observations = []

        class ObservedLease:
            @contextmanager
            def operation_lease(self, lease_path: Path):
                assert lease_path == path
                local.leased = True
                try:
                    yield
                finally:
                    local.leased = False

        engine = SqliteEngineFactory.create(maintenance_lease=ObservedLease())
        real_lstat, real_open = Path.lstat, Path.open

        def observe(kind, target):
            observations.append((kind, target, threading.get_ident() == loop_tid,
                                 engine._registry._is_owned(), getattr(local, "leased", False)))

        def observed_lstat(target, *args, **kwargs):
            observe("stat", target)
            return real_lstat(target, *args, **kwargs)

        def observed_open(target, *args, **kwargs):
            observe("open", target)
            return real_open(target, *args, **kwargs)

        try:
            with monkeypatch.context() as m:
                m.setattr(Path, "lstat", observed_lstat)
                m.setattr(Path, "open", observed_open)
                if entry == "async":
                    handle = await engine.register_sealed_reader("checked", path)
                else:
                    handle = await asyncio.to_thread(engine.register_sealed_reader_sync, "checked", path)
            # Let the OS validate the path: observe the real calls, not a mocked success.
            misplaced = [(kind, on_loop, held, leased) for kind, _, on_loop, held, leased in observations
                         if on_loop or held]
            assert not misplaced, f"file I/O on loop or under registry: {misplaced}"
            header = next(i for i, event in enumerate(observations) if event[:2] == ("open", path))
            assert observations[header][4]  # header read inside operation_lease
            assert ("stat", path, False, False, False) in observations[:header]  # pre-lease guard
            final_stats = {p for kind, p, _, _, leased in observations[header + 1:] if kind == "stat" and leased}
            assert {path, *(Path(f"{path}{suffix}") for suffix in ("-wal", "-shm", "-journal"))} <= final_stats
            assert (await handle.query_one("SELECT id FROM kv")).rows == ((1,),)
            assert await handle.aclose() is True
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_cancelling_registration_never_publishes_an_orphan(tmp_path: Path) -> None:
    async def run() -> None:
        # A marker on this same single worker fences any non-cancellable executor work.
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
        lease = _GateLease()
        lease.block = True
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        path = tmp_path / "cancel-registration.db"
        _make_sealed(path)
        registering = asyncio.create_task(engine.register_sealed_reader("cancelled", path))
        try:
            await asyncio.wait_for(lease.entered.wait(), 2)
            registering.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(registering, 2)
            lease.release.set()
            await asyncio.wait_for(asyncio.to_thread(lambda: None), 2)
            assert "cancelled" not in engine.telemetry.snapshot().databases
            assert "cancelled" not in engine._read_pool._profiles
            owner = await engine.register_sealed_reader("cancelled", path)
            assert (await owner.query_one("SELECT id FROM kv")).rows == ((1,),)
            assert await owner.aclose() is True
        finally:
            lease.release.set()
            await engine.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("entry", ["async", "sync_worker"])
def test_stop_drains_registration_and_prevents_late_publish(tmp_path: Path, entry: str) -> None:
    async def run() -> None:
        lease = _GateLease()
        lease.block = True
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        path = tmp_path / "stop-registration.db"
        _make_sealed(path)
        registering = asyncio.create_task(
            engine.register_sealed_reader("closing", path) if entry == "async" else
            asyncio.to_thread(engine.register_sealed_reader_sync, "closing", path)
        )
        try:
            await asyncio.wait_for(lease.entered.wait(), 2)
            stopping = asyncio.create_task(engine.aclose())
            await asyncio.sleep(0)  # let aclose close admission while the file is still leased
            assert engine.is_closed and not stopping.done()
            assert "closing" not in engine.telemetry.snapshot().databases
            lease.release.set()
            with pytest.raises(SqliteEngineClosedError):
                await asyncio.wait_for(registering, 2)
            await asyncio.wait_for(stopping, 2)
            assert "closing" not in engine._sealed and "closing" not in engine._read_pool._profiles
            assert "closing" not in engine.telemetry.snapshot().databases
            path.unlink()
        finally:
            lease.release.set()
            await engine.aclose()

    asyncio.run(run())


def test_registration_result_delivered_after_shutdown_cannot_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        path = tmp_path / "late-delivery.db"
        _make_sealed(path)
        engine = SqliteEngineFactory.create()
        prepared, deliver = asyncio.Event(), asyncio.Event()
        submit = asyncio.to_thread

        async def paused_delivery(fn, *args, **kwargs):
            result = await submit(fn, *args, **kwargs)
            if fn == engine._prepare_sealed:
                prepared.set()
                await deliver.wait()
            return result

        monkeypatch.setattr(asyncio, "to_thread", paused_delivery)
        registering = asyncio.create_task(engine.register_sealed_reader("late", path))
        try:
            await asyncio.wait_for(prepared.wait(), 2)
            await asyncio.wait_for(engine.aclose(), 2)
            assert not registering.done()
            deliver.set()
            with pytest.raises(SqliteEngineClosedError):
                await asyncio.wait_for(registering, 2)
            assert "late" not in engine._sealed and "late" not in engine._read_pool._profiles
            assert "late" not in engine.telemetry.snapshot().databases
        finally:
            deliver.set()
            await asyncio.gather(registering, return_exceptions=True)
            await engine.aclose()

    asyncio.run(run())


def test_cancelled_sealed_read_is_drained_by_handle_retirement_and_engine_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        lease = _GateLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        path = tmp_path / "cancel-read.db"
        _make_sealed(path)
        handle = await engine.register_sealed_reader("retiring", path)
        loop = asyncio.get_running_loop()
        draining = asyncio.Event()
        real_close = engine._read_pool.close_database_readers

        def observed_close(db_id):
            loop.call_soon_threadsafe(draining.set)
            real_close(db_id)

        monkeypatch.setattr(engine._read_pool, "close_database_readers", observed_close)
        lease.block = True
        query = asyncio.create_task(handle.query_one("SELECT id FROM kv"))
        try:
            await asyncio.wait_for(lease.entered.wait(), 2)
            query.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(query, 2)
            retire = asyncio.create_task(handle.aclose())
            await asyncio.wait_for(draining.wait(), 2)
            stopping = asyncio.create_task(engine.aclose())
            await asyncio.sleep(0)
            assert engine.is_closed and not retire.done() and not stopping.done()
            lease.release.set()
            assert await asyncio.wait_for(retire, 2) is True
            await asyncio.wait_for(stopping, 2)
            assert await handle.aclose() is False
            assert "retiring" not in engine.telemetry.snapshot().databases
            path.unlink()  # single-owner fixture, no competing writer/registration
        finally:
            lease.release.set()
            await engine.aclose()

    asyncio.run(run())


def test_sealed_fast_and_heavy_execute_sql_at_the_same_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        path = tmp_path / "two-lanes.db"
        _make_sealed(path)
        config = SqliteEngineConfig(read_pool=ReadPoolConfig(fast_max_workers=1, heavy_max_workers=1))
        engine = SqliteEngineFactory.create(config)
        handle = await engine.register_sealed_reader("two-lanes", path)
        loop = asyncio.get_running_loop()
        entered = {lane.value: asyncio.Event() for lane in (ReadLane.FAST, ReadLane.HEAVY)}
        release = threading.Event()
        real_open = read_pool.open_reader_connection

        def inside_select(lane):
            loop.call_soon_threadsafe(entered[lane].set)
            if not release.wait(5):
                raise TimeoutError("both sealed SQLite VMs must enter the scalar function")
            return lane

        def open_instrumented(profile):
            conn = real_open(profile)
            conn.create_function("observe_lane", 1, inside_select)
            return conn

        monkeypatch.setattr(read_pool, "open_reader_connection", open_instrumented)
        queries = [asyncio.create_task(handle.query_one(
            "SELECT observe_lane(?), value FROM kv WHERE id=1", (lane.value,), lane=lane,
        )) for lane in (ReadLane.FAST, ReadLane.HEAVY)]
        try:
            await asyncio.wait_for(asyncio.gather(*(gate.wait() for gate in entered.values())), 3)
            pools = engine.telemetry.snapshot().pools
            assert pools["sqlite-read-fast"].active_workers == pools["sqlite-read-heavy"].active_workers == 1
            release.set()
            fast, heavy = await asyncio.wait_for(asyncio.gather(*queries), 2)
            assert (fast.lane, fast.rows) == ("fast", (("fast", "one"),))
            assert (heavy.lane, heavy.rows) == ("heavy", (("heavy", "one"),))
            assert engine.database_metrics_snapshot("two-lanes").reads_total == 2
        finally:
            release.set()
            await asyncio.gather(*queries, return_exceptions=True)
            await engine.aclose()

    asyncio.run(run())
