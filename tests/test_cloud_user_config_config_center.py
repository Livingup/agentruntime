# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, replace
import sqlite3
from pathlib import Path
from threading import Event
from typing import Any
from unittest.mock import MagicMock

import pytest

from agent_runtime.cloud_user_config import postgres_store as pg
from agent_runtime.cloud_user_config.local_state import (
    BootstrapDatabaseBinding, CloudUserConfigLocalStateRepository, atomic_commit_database_reconfigure,
)
from agent_runtime.sqlite_engine import SqliteEngineFactory

from agent_runtime.cloud_user_config.postgres_store import (
    CloudUserConfigCacheSnapshot,
    CloudUserConfigWriteUnavailableError,
    PostgresUserConfigStore,
    CONFIG_CENTER_POLL_INTERVAL_SECONDS,
)


@dataclass(frozen=True)
class _FakePoolConfig:
    connect_timeout_seconds: int = 1


@dataclass(frozen=True)
class _FakeDatabaseConfig:
    host: str = "localhost"
    port: int = 5432
    database: str = "agent"
    username: str = "agent"
    sslmode: str = "prefer"
    bootstrap_data_dir: str = ""
    pool: _FakePoolConfig = _FakePoolConfig()

    def require_password(self) -> str:
        return "password"


class _FakeSchemaConnection:
    def __init__(self, *, fail_on_schema: bool = False) -> None:
        self.fail_on_schema = fail_on_schema
        self.statements: list[tuple[str, tuple[object, ...] | None]] = []
        self.commits = 0
        self.closed = False

    def execute(self, sql: str, params: tuple[object, ...] | None = None):
        self.statements.append((sql, params))
        if self.fail_on_schema and "CREATE TABLE" in sql:
            raise RuntimeError("schema init failed")
        if "SELECT revision" in sql:
            return self

        return self

    def fetchone(self) -> dict[str, int]:
        return {"revision": 1}

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        self.closed = True


class _FakeSchemaStore(PostgresUserConfigStore):
    def __init__(self, config: _FakeDatabaseConfig, *, fail_on_schema: bool = False) -> None:
        self._config = config
        self.fail_on_schema = fail_on_schema
        self.connections: list[_FakeSchemaConnection] = []
        super().__init__(lambda: self._config)

    @contextmanager
    def _connect(self):
        conn = _FakeSchemaConnection(fail_on_schema=self.fail_on_schema)
        self.connections.append(conn)
        try:
            yield conn
        finally:
            conn.close()


class _FakeCachedConfigStore(PostgresUserConfigStore):
    def __init__(self, bootstrap_data_dir: str) -> None:
        self._config = _FakeDatabaseConfig(bootstrap_data_dir=bootstrap_data_dir)
        super().__init__(
            lambda: self._config,
            local_state_repository=CloudUserConfigLocalStateRepository(lambda: bootstrap_data_dir),
        )
        self.database_revision = 1
        self.database_items: dict[tuple[str, str], dict[str, Any]] = {
            ("prompt_snippet", "welcome"): {"name": "welcome", "text": "v1"},
        }
        self.snapshot_reads = 0
        self.revision_reads = 0

    def ensure_schema(self) -> None:
        return None

    def _read_cache_snapshot_from_database(self) -> CloudUserConfigCacheSnapshot:
        self.snapshot_reads += 1
        return CloudUserConfigCacheSnapshot(
            revision=self.database_revision,
            items={key: dict(value) for key, value in self.database_items.items()},
        )

    def _read_database_revision(self) -> int:
        self.revision_reads += 1
        return self.database_revision


def test_postgres_schema_initialization_is_cached_per_process_config_key() -> None:
    _FakeSchemaStore.reset_process_cache_for_tests()
    config = _FakeDatabaseConfig()
    first_store = _FakeSchemaStore(config)
    second_store = _FakeSchemaStore(config)

    first_store.get_current_config_revision()
    second_store.get_current_config_revision()

    assert len(first_store.connections) == 2
    first_schema_statements = [statement for statement, _ in first_store.connections[0].statements]
    assert first_schema_statements[0] == "SELECT pg_advisory_xact_lock(%s)"
    assert any("CREATE OR REPLACE FUNCTION cloud_user_config_touch_revision" in statement for statement in first_schema_statements)
    assert first_store.connections[0].commits == 1

    assert len(second_store.connections) == 1
    second_statements = [statement for statement, _ in second_store.connections[0].statements]
    assert second_statements == [
        """
            SELECT revision
            FROM cloud_user_config_revision_state
            WHERE id = TRUE
            """
    ]


def test_postgres_schema_initialization_failure_is_not_cached() -> None:
    _FakeSchemaStore.reset_process_cache_for_tests()
    config = _FakeDatabaseConfig()
    failing_store = _FakeSchemaStore(config, fail_on_schema=True)

    try:
        failing_store.ensure_schema()
    except RuntimeError as exc:
        assert str(exc) == "schema init failed"
    else:
        raise AssertionError("schema initialization failure should be propagated")

    retry_store = _FakeSchemaStore(config)
    retry_store.ensure_schema()

    assert len(retry_store.connections) == 1
    retry_statements = [statement for statement, _ in retry_store.connections[0].statements]
    assert retry_statements[0] == "SELECT pg_advisory_xact_lock(%s)"
    assert any("CREATE TABLE IF NOT EXISTS cloud_user_config_items" in statement for statement in retry_statements)


def test_postgres_schema_initialization_reruns_for_new_database_config_key() -> None:
    _FakeSchemaStore.reset_process_cache_for_tests()
    first_store = _FakeSchemaStore(_FakeDatabaseConfig(database="agent"))
    second_store = _FakeSchemaStore(_FakeDatabaseConfig(database="agent_other"))

    first_store.ensure_schema()
    second_store.ensure_schema()

    assert len(first_store.connections) == 1
    assert len(second_store.connections) == 1
    assert [statement for statement, _ in first_store.connections[0].statements][0] == "SELECT pg_advisory_xact_lock(%s)"
    assert [statement for statement, _ in second_store.connections[0].statements][0] == "SELECT pg_advisory_xact_lock(%s)"


def test_backend_cache_loads_postgres_config_snapshot_and_serves_reads_from_memory(tmp_path: Path) -> None:
    _FakeCachedConfigStore.reset_process_cache_for_tests()
    store = _FakeCachedConfigStore(str(tmp_path / "cloud-user-config"))
    store.reload_cache_from_database()
    _FakeCachedConfigStore.reset_process_cache_for_tests()

    assert store.list_payloads("prompt_snippet") == [{"name": "welcome", "text": "v1"}]
    assert store.get_payload("prompt_snippet", "welcome") == {"name": "welcome", "text": "v1"}
    assert store.contains_payload("prompt_snippet", "welcome") is True

    store.database_items[("prompt_snippet", "welcome")] = {"name": "welcome", "text": "v2"}
    assert store.get_payload("prompt_snippet", "welcome") == {"name": "welcome", "text": "v1"}
    assert store.snapshot_reads == 1


def test_backend_poll_refreshes_memory_cache_only_when_database_revision_changes(tmp_path: Path) -> None:
    _FakeCachedConfigStore.reset_process_cache_for_tests()
    store = _FakeCachedConfigStore(str(tmp_path / "cloud-user-config"))
    store.reload_cache_from_database()
    _FakeCachedConfigStore.reset_process_cache_for_tests()

    store.ensure_cache_loaded()
    unchanged = store.refresh_cache_if_revision_changed()
    assert unchanged.revision == 1
    assert store.get_payload("prompt_snippet", "welcome") == {"name": "welcome", "text": "v1"}
    assert store.snapshot_reads == 1
    assert store.revision_reads == 1

    store.database_revision = 2
    store.database_items[("prompt_snippet", "welcome")] = {"name": "welcome", "text": "v2"}
    refreshed = store.refresh_cache_if_revision_changed()

    assert refreshed.revision == 2
    assert store.get_payload("prompt_snippet", "welcome") == {"name": "welcome", "text": "v2"}
    assert store.snapshot_reads == 2
    assert store.revision_reads == 2


@pytest.mark.parametrize('commit_fails', [False, True], ids=['committed', 'rejected'])
def test_save_publishes_committed_values_before_reply(tmp_path, monkeypatch, commit_fails):
    _FakeCachedConfigStore.reset_process_cache_for_tests()
    writer = _FakeCachedConfigStore(str(tmp_path))
    reader = _FakeCachedConfigStore(str(tmp_path))
    writer.reload_cache_from_database()
    key = ('prompt_snippet', 'welcome')
    before, after = dict(writer.database_items[key]), {'name': 'welcome', 'text': 'v2'}
    events = []
    conn = MagicMock()

    def commit():
        assert reader.get_payload(*key) == before
        events.append('commit')
        if commit_fails:
            raise RuntimeError('fixture: commit failed')
        namespace, item_id, jsonb = conn.execute.call_args.args[1]
        writer.database_items[namespace, item_id] = jsonb.obj
        writer.database_revision = 2

    @contextmanager
    def connect():
        yield conn

    pull = writer._read_cache_snapshot_from_database
    def observe_pull():
        assert events == ['commit'] and reader.get_payload(*key) == before
        events.append('refresh')
        return pull()

    conn.commit.side_effect = commit
    monkeypatch.setattr(writer, '_connect', connect)
    monkeypatch.setattr(writer, '_read_cache_snapshot_from_database', observe_pull)
    if commit_fails:
        with pytest.raises(CloudUserConfigWriteUnavailableError):
            writer.save_payload(*key, after)
        assert events == ['commit']
        want, revision = before, 1
    else:
        assert writer.save_payload(*key, after) == 2
        assert events == ['commit', 'refresh']
        want, revision = after, 2
    assert reader.get_payload(*key) == want
    snapshot = CloudUserConfigLocalStateRepository(lambda: str(tmp_path)).get_snapshot()
    assert snapshot is not None and (snapshot.revision, snapshot.items[key]) == (revision, want)


@pytest.mark.parametrize('hold_at', ['after_pull', 'before_local_write'])
def test_late_poll_cannot_undo_an_acknowledged_setting(tmp_path, monkeypatch, hold_at):
    _FakeCachedConfigStore.reset_process_cache_for_tests()
    writer, poller = (_FakeCachedConfigStore(str(tmp_path)) for _ in range(2))
    key = ('prompt_snippet', 'welcome')
    writer.reload_cache_from_database()
    poller.database_revision = 2
    poller.database_items[key] = {'text': 'intermediate'}
    ready, release = Event(), Event()

    def wait_here():
        ready.set()
        assert release.wait(8)

    if hold_at == 'after_pull':
        pull = poller._read_cache_snapshot_from_database
        def held_pull():
            snapshot = pull()
            wait_here()
            return snapshot
        monkeypatch.setattr(poller, '_read_cache_snapshot_from_database', held_pull)
    else:
        local = poller._local_state()
        persist = local.refresh_active_snapshot
        def held_persist(**kwargs):
            wait_here()
            return persist(**kwargs)
        monkeypatch.setattr(local, 'refresh_active_snapshot', held_persist)

    conn = MagicMock()
    def commit():
        namespace, item_id, jsonb = conn.execute.call_args.args[1]
        writer.database_items[namespace, item_id] = jsonb.obj
        writer.database_revision = 3
    conn.commit.side_effect = commit
    monkeypatch.setattr(writer, '_connect', lambda: nullcontext(conn))

    latest = {'text': 'committed setting'}
    with ThreadPoolExecutor(max_workers=2) as workers:
        lagging = workers.submit(poller.refresh_cache_if_revision_changed)
        try:
            assert ready.wait(3)
            assert workers.submit(writer.save_payload, *key, latest).result(timeout=3) == 3
            assert writer.get_payload(*key) == latest and not lagging.done()
        finally:
            release.set()
        lagging.result(timeout=3)
    assert writer.get_payload(*key) == latest
    durable = CloudUserConfigLocalStateRepository(lambda: str(tmp_path)).get_snapshot()
    assert durable is not None and (durable.revision, durable.items[key]) == (3, latest)


def test_default_backend_config_center_poll_interval_is_five_seconds() -> None:
    assert CONFIG_CENTER_POLL_INTERVAL_SECONDS == 5


class _PollPasses:
    """Only the production poller's sleep is gated; other timers, workers and locks are real."""
    def __init__(self, root, monkeypatch):
        self.config = _FakeDatabaseConfig(bootstrap_data_dir=str(root))
        self.key = pg._config_key(self.config)
        self.item = ('fixture', 'entry')
        self.revision = 1
        self.pulls, self.checks, self.receipts = [], [], []
        self.finished = asyncio.Queue()
        self.after_pull = lambda snapshot: None
        self.reader = PostgresUserConfigStore(lambda: self.config)
        self.local = CloudUserConfigLocalStateRepository(lambda: str(root))

        def pull(store):
            rev = self.revision
            self.pulls.append(rev)
            assert pg._config_key(store._config_accessor()) == self.key
            snap = CloudUserConfigCacheSnapshot(rev, {self.item: {'value': [rev]}}, self.key)
            self.after_pull(snap)
            return snap

        def check(store):
            self.checks.append(self.revision)
            return self.revision

        async def sleep(seconds):
            assert seconds == 5
            release = asyncio.Event()
            self.finished.put_nowait(release)
            await release.wait()

        class Clock:
            def __getattr__(self, name):
                return sleep if name == 'sleep' else getattr(asyncio, name)

        def forbidden(*args, **kwargs):
            raise AssertionError('Real PG or standalone write on host poll path')

        persist = BootstrapDatabaseBinding.refresh_active_snapshot
        async def recorded(binding, *args):
            receipt = await persist(binding, *args)
            self.receipts.append(receipt.rowcount)
            return receipt

        monkeypatch.setattr(pg, 'asyncio', Clock())
        monkeypatch.setattr(PostgresUserConfigStore, '_connect', forbidden)
        monkeypatch.setattr(PostgresUserConfigStore, '_read_database_revision', check)
        monkeypatch.setattr(PostgresUserConfigStore, '_read_cache_snapshot_from_database', pull)
        monkeypatch.setattr(BootstrapDatabaseBinding, 'refresh_active_snapshot', recorded)

    async def complete(self):
        return (await asyncio.wait_for(self.finished.get(), 5)).set

    def assert_visible(self, live, durable, key=None):
        assert self.reader.get_payload(*self.item) == {'value': [live]}
        snapshot = self.local.get_snapshot(expected_config_key=key or self.key)
        assert snapshot and (snapshot.revision, snapshot.items[self.item]) == (durable, {'value': [durable]})


@pytest.fixture
def passes(tmp_path, monkeypatch):
    PostgresUserConfigStore.reset_process_cache_for_tests()
    try:
        yield _PollPasses(tmp_path, monkeypatch)
    finally:
        PostgresUserConfigStore.reset_process_cache_for_tests()


async def _stop(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)


@pytest.mark.asyncio
async def test_registered_poll_skips_unchanged_work_and_retries_failed_commit(passes, tmp_path, monkeypatch):
    p = passes
    ordinary_copy = pg.deepcopy
    def only_payloads(value):
        assert not isinstance(value, dict) or p.item not in value, 'unused full copy on background path'
        return ordinary_copy(value)
    monkeypatch.setattr(pg, 'deepcopy', only_payloads)
    def forbid_local_write(*args):
        pytest.fail('host attempted a direct SQLite write')
    monkeypatch.setattr(CloudUserConfigLocalStateRepository, 'refresh_prepared_active_snapshot', forbid_local_write)
    async with SqliteEngineFactory.create() as engine:
        poll = PostgresUserConfigStore.start_background_revision_polling(lambda: p.config, engine)
        try:
            tick = await p.complete()
            db = engine.get_database('cloud_user_config_bootstrap')
            p.assert_visible(1, 1)
            returned = p.reader.get_payload(*p.item)
            returned['value'].append(100)
            tick()
            tick = await p.complete()
            assert p.pulls == [1] and p.checks == [1] and p.receipts == [1]
            assert db.metrics_snapshot().reads_total == 0 and db.metrics_snapshot().commits_total == 1
            p.assert_visible(1, 1)
            with closing(sqlite3.connect(tmp_path / 'cloud_user_config_bootstrap.db')) as observer:
                observer.execute("CREATE TRIGGER fail_refresh BEFORE UPDATE ON cloud_user_config_shared_snapshot "
                                 "BEGIN SELECT RAISE(ABORT, 'fixture-rejected'); END")
                observer.commit()
                p.revision = 2
                tick()
                tick = await p.complete()
                p.assert_visible(1, 1)
                assert p.receipts == [1] and db.metrics_snapshot().commits_total == 1
                observer.execute('DROP TRIGGER fail_refresh')
                observer.commit()
            tick()  # PG revision remains 2.
            tick = await p.complete()
            p.assert_visible(2, 2)
            assert p.pulls == [1, 2, 2] and p.receipts == [1, 1]
            p.revision = 1  # A real revision reset, previous=2 is still current on disk.
            tick()
            await p.complete()
            p.assert_visible(1, 1)
            assert db.metrics_snapshot().commits_total == 3
        finally:
            await _stop(poll)


@pytest.mark.asyncio
@pytest.mark.parametrize('race', ['during_pull', 'before_submit', 'staged_target'])
async def test_host_poll_never_replaces_acknowledged_or_next_start_settings(passes, tmp_path, monkeypatch, race):
    p = passes
    ready, resume = asyncio.Event(), asyncio.Event()
    worker_release = Event()
    loop = asyncio.get_running_loop()
    persist = BootstrapDatabaseBinding.refresh_active_snapshot
    def gate_pull(snapshot):
        if race == 'during_pull' and snapshot.revision == 2:
            loop.call_soon_threadsafe(ready.set)
            assert worker_release.wait(8)

    async def gate_write(binding, directory, params):
        if race != 'during_pull' and params[1] == 2:
            ready.set()
            await asyncio.wait_for(resume.wait(), 8)
        return await persist(binding, directory, params)

    p.after_pull = gate_pull
    monkeypatch.setattr(BootstrapDatabaseBinding, 'refresh_active_snapshot', gate_write)
    async with SqliteEngineFactory.create() as engine:
        poll = PostgresUserConfigStore.start_background_revision_polling(lambda: p.config, engine)
        try:
            tick = await p.complete()
            p.revision = 2
            tick()
            await asyncio.wait_for(ready.wait(), 5)
            if race == 'staged_target':
                candidate = replace(p.config, database='next')
                saved_key = pg._config_key(candidate)
                await asyncio.to_thread(
                    atomic_commit_database_reconfigure, tmp_path, enabled=True, backend='postgresql',
                    host=candidate.host, port=candidate.port, database=candidate.database, username=candidate.username,
                    password='fixture', sslmode=candidate.sslmode, pool_min_size=1, pool_max_size=1,
                    connect_timeout_seconds=1, config_key=saved_key, revision=8, items={p.item: {'value': [8]}},
                    object_storage_decision='skipped',
                )
                p.assert_visible(1, 8, saved_key)
            else:
                conn = MagicMock()
                def commit():
                    p.revision = 3
                conn.commit.side_effect = commit
                monkeypatch.setattr(p.reader, 'ensure_schema', lambda: None)
                monkeypatch.setattr(p.reader, '_connect', lambda: nullcontext(conn))
                assert await asyncio.wait_for(asyncio.to_thread(p.reader.save_payload, *p.item, {'value': [3]}), 5) == 3
                p.assert_visible(3, 3)
            assert not poll.done()
            worker_release.set()
            resume.set()
            tick = await p.complete()
            if race == 'staged_target':
                p.assert_visible(2, 8, saved_key)
                tick()
                await p.complete()
                assert p.receipts == [1, 0] and p.pulls == [1, 2]
                PostgresUserConfigStore.reset_process_cache_for_tests()
                assert PostgresUserConfigStore(lambda: candidate).get_payload(*p.item) == {'value': [8]}
            else:
                p.assert_visible(3, 3)
                assert p.receipts == ([1] if race == 'during_pull' else [1, 0])
        finally:
            worker_release.set()
            resume.set()
            await _stop(poll)


@pytest.mark.asyncio
@pytest.mark.parametrize('phase', ['pg', 'encoding'])
async def test_cancel_before_local_admission_discards_late_worker_result(passes, monkeypatch, phase):
    p = passes
    entered, returned, release = asyncio.Event(), asyncio.Event(), Event()
    loop = asyncio.get_running_loop()
    def hold():
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(8)
    if phase == 'pg':
        read = PostgresUserConfigStore._read_poll_candidate
        p.after_pull = lambda snapshot: hold() if snapshot.revision == 2 else None
        def observed_read(store, force):
            result = read(store, force)
            if result is not None and result.snapshot.revision == 2:
                loop.call_soon_threadsafe(returned.set)
            return result
        monkeypatch.setattr(PostgresUserConfigStore, '_read_poll_candidate', observed_read)
    else:
        encode = pg.prepare_active_snapshot
        def observed_encode(key, rev, items, previous):
            if rev == 2:
                hold()
            result = encode(key, rev, items, previous)
            if rev == 2:
                loop.call_soon_threadsafe(returned.set)
            return result
        monkeypatch.setattr(pg, 'prepare_active_snapshot', observed_encode)
    async with SqliteEngineFactory.create() as engine:
        poll = PostgresUserConfigStore.start_background_revision_polling(lambda: p.config, engine)
        try:
            tick = await p.complete()
            p.revision = 2
            tick()
            await asyncio.wait_for(entered.wait(), 4)
            await _stop(poll)
            assert not returned.is_set()
        finally:
            release.set()
            if not poll.done():
                await _stop(poll)
        await asyncio.wait_for(returned.wait(), 4)
        assert p.receipts == [1] and engine.get_database('cloud_user_config_bootstrap').metrics_snapshot().commits_total == 1
        p.assert_visible(1, 1)
