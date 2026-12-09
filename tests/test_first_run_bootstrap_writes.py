"""First-run POST contract: real local transactions and ASGI, no network or external credentials."""
import asyncio
import json
import sqlite3
import threading
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agent_runtime.cloud_user_config import local_state, postgres_store as pg
from agent_runtime.cloud_user_config.bootstrap_readiness import BootstrapReadinessReader
from agent_runtime.cloud_user_config.bootstrap_settings import CloudUserConfigBootstrapSettingsRepository
from agent_runtime.cloud_user_config.north_gateway.bootstrap_rest_adapter import create_runtime_bootstrap_router
from agent_runtime.config import ConfigRegistry
from agent_runtime.file_resource.settings_repository import OBJECT_STORAGE_SHARED_KEY
from agent_runtime.sqlite_engine import SqliteEngineFactory


DB = {'host': 'fixture.invalid', 'port': 5432, 'database': 'first', 'username': 'fixture', 'password': 'only-in-fixture'}
OSS = {
    'object_storage_endpoint': 'https://oss-cn-hongkong.aliyuncs.com',
    'object_storage_region': 'cn-hongkong',
    'object_storage_bucket_name': 'fixture-bucket',
    'object_storage_public_base_url': 'https://fixture-bucket.oss-cn-hongkong.aliyuncs.com/folder',
    'object_storage_access_key_id': ' fixture-id ',
    'object_storage_access_key_secret': ' fixture-secret ',
    'object_storage_object_key_prefix': '/folder/',
    'connect_timeout_seconds': 1,
}
BOOT = '/api/runtime-bootstrap'
SNAP = 'cloud_user_config_shared_snapshot'
CREDS = 'cloud_user_config_bootstrap_settings'
STATE = 'cloud_user_config_bootstrap_state'
ERROR_TEXT = 'fixture-error-not-for-diagnostics'


class Authority:
    def __init__(self):
        self.revision = 7
        self.items = {('fixture', 'one'): {'v': 1}}
        self.events = []
        self.failure = None

    def stage(self, name):
        assert threading.current_thread().name.startswith('blocking-db-core')
        self.events.append(name)
        if self.failure == name:
            raise RuntimeError(ERROR_TEXT)

    def pull(self, store):
        self.stage('pull')
        return pg.CloudUserConfigCacheSnapshot(self.revision, dict(self.items), pg._config_key(store._config_accessor()))

    @contextmanager
    def connect(self, store):
        pending = {}
        authority = self

        class Session:
            def execute(self, sql, params):
                assert 'INSERT INTO cloud_user_config_items' in sql and tuple(params[:2]) == OBJECT_STORAGE_SHARED_KEY
                authority.stage('execute')
                pending[tuple(params[:2])] = params[2].obj

            def commit(self):
                authority.stage('commit')
                authority.items.update(pending)
                authority.revision += 1

        yield Session()


@asynccontextmanager
async def first_run_router(directory, monkeypatch, activation=None):
    registry = ConfigRegistry({'cloud_user_config_database': {'bootstrap_data_dir': str(directory)}}, 'unused')
    monkeypatch.setattr(ConfigRegistry, 'instance', lambda: registry)
    bypasses = []
    def forbidden(*args, **kwargs):
        bypasses.append(True)
        raise AssertionError('host first-run used an independent local repository or dynamic synchronous accessor')
    monkeypatch.setattr(ConfigRegistry, 'cloud_user_config_database', property(forbidden))
    monkeypatch.setattr(CloudUserConfigBootstrapSettingsRepository, '_connect', forbidden)
    monkeypatch.setattr(local_state.CloudUserConfigLocalStateRepository, '_connect', forbidden)
    authority = Authority()
    monkeypatch.setattr(pg.PostgresUserConfigStore, '_connect', lambda s: authority.connect(s))
    monkeypatch.setattr(pg.PostgresUserConfigStore, 'ensure_schema', lambda s: None)
    monkeypatch.setattr(pg.PostgresUserConfigStore, '_read_cache_snapshot_from_database', lambda s: authority.pull(s))
    pg.PostgresUserConfigStore.reset_process_cache_for_tests()
    try:
        async with SqliteEngineFactory.create() as engine:
            app = FastAPI()
            app.include_router(create_runtime_bootstrap_router(
                cloud_user_config_database_active_at_start=False, bootstrap_reader=BootstrapReadinessReader(engine),
                first_run_database=local_state.BootstrapDatabaseBinding(engine), on_bootstrap_ready=activation,
            ), prefix=BOOT)
            async with AsyncClient(transport=ASGITransport(app), base_url='http://test') as http:
                assert (await http.get(BOOT + '/status')).status_code == 200
                yield http, engine.get_database('cloud_user_config_bootstrap'), authority, registry
            assert not bypasses
    finally:
        pg.PostgresUserConfigStore.reset_process_cache_for_tests()


def read_file(path):
    with closing(sqlite3.connect(path)) as conn:
        snapshot = conn.execute(f'SELECT revision,items_json FROM {SNAP}').fetchone()
        credentials = conn.execute(f'SELECT database_name,port FROM {CREDS}').fetchone()
        state = conn.execute(f'SELECT object_storage_decision,completed_at FROM {STATE}').fetchone()
    return snapshot, credentials, state


def trigger(path, when, table, statement, *, event='INSERT'):
    with closing(sqlite3.connect(path)) as conn:
        conn.execute(f'CREATE TRIGGER fixture_{when}_{event}_{table} {when} {event} ON {table} BEGIN {statement}; END')
        conn.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize('fault,http_code,receipts', [
    ('empty', 400, 0), ('invalid', 400, 0), ('pg_pull', 400, 0), ('snapshot', 400, 0),
    ('snapshot_confirmation', 400, 1), ('credentials', 500, 1), ('credential_confirmation', 500, 2),
    ('reset', 500, 2), ('conflicting_oss', 400, 3),
 ])
async def test_connection_failures_leave_only_preceding_commits(tmp_path, monkeypatch, caplog, fault, http_code, receipts):
    activate = AsyncMock()
    async with first_run_router(tmp_path, monkeypatch, activate) as (http, db, pg_db, _):
        path = db.profile.resolved_path
        body = {'cloud_user_config_database': DB, 'object_storage_skipped': True}
        if fault == 'empty':
            body = {'object_storage_skipped': True}
        elif fault == 'invalid':
            body['cloud_user_config_database'] = {**DB, 'password': ' '}
        elif fault == 'pg_pull':
            pg_db.failure = 'pull'
        elif fault == 'snapshot_confirmation':
            trigger(path, 'AFTER', SNAP, f"UPDATE {SNAP} SET revision='{ERROR_TEXT}'")
        elif fault == 'credential_confirmation':
            trigger(path, 'AFTER', CREDS, f"UPDATE {CREDS} SET port='{ERROR_TEXT}'")
        elif fault == 'conflicting_oss':
            body['object_storage_settings'] = OSS
        else:
            trigger(path, 'BEFORE', {'snapshot': SNAP, 'credentials': CREDS, 'reset': STATE}[fault],
                    f"SELECT RAISE(ABORT,'{ERROR_TEXT}')")
        result = await http.post(BOOT + '/configure', json=body)
        assert result.status_code == http_code
        assert db.metrics_snapshot().commits_total == receipts
        snapshot, saved, state = read_file(path)
        assert bool(snapshot) == (receipts >= 1) and bool(saved) == (receipts >= 2)
        assert state == (('pending', None) if receipts == 3 else None)
        assert pg_db.events == ([] if fault in {'empty', 'invalid'} else ['pull'])
        assert ERROR_TEXT not in result.text + caplog.text and DB['password'] not in result.text + caplog.text
        activate.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('fault,code,committed,local_commits,ready', [
    ('commit', 500, False, 0, False), ('pull', 500, True, 0, False), ('snapshot', 500, True, 0, False),
    ('decision', 500, True, 1, False), ('activation', 500, True, 2, True), ('none', 200, True, 2, True),
 ])
async def test_oss_authority_and_durable_decision_are_separate(tmp_path, monkeypatch, caplog, fault, code, committed, local_commits, ready):
    activate = AsyncMock(side_effect=RuntimeError(ERROR_TEXT) if fault == 'activation' else None)
    async with first_run_router(tmp_path, monkeypatch, activate) as (http, db, pg_db, _):
        first = await http.post(BOOT + '/configure', json={'cloud_user_config_database': DB})
        assert first.status_code == 200 and not first.json()['ready'] and db.metrics_snapshot().commits_total == 3
        path = db.profile.resolved_path
        pg_db.events.clear()
        pg_db.failure = fault
        if fault in {'snapshot', 'decision'}:
            trigger(path, 'BEFORE', SNAP if fault == 'snapshot' else STATE, f"SELECT RAISE(ABORT,'{ERROR_TEXT}')")
        result = await http.post(BOOT + '/configure', json={'object_storage_settings': OSS})
        assert result.status_code == code and (await http.get(BOOT + '/status')).json()['ready'] == ready
        assert pg_db.events == (['execute', 'commit', 'pull'] if committed else ['execute', 'commit'])
        assert (OBJECT_STORAGE_SHARED_KEY in pg_db.items) == committed
        assert db.metrics_snapshot().commits_total == 3 + local_commits
        snapshot, credentials, state = read_file(path)
        assert credentials == ('first', 5432) and snapshot[0] == (8 if local_commits else 7)
        rows = {(r['namespace'], r['item_id']): r['payload'] for r in json.loads(snapshot[1])}
        assert (OBJECT_STORAGE_SHARED_KEY in rows) == bool(local_commits)
        if local_commits:
            payload = rows[OBJECT_STORAGE_SHARED_KEY]
            assert payload == pg_db.items[OBJECT_STORAGE_SHARED_KEY]
            assert payload['object_storage_object_key_prefix'] == 'folder' and payload['connect_timeout_seconds'] == 120
            assert payload['object_storage_access_key_id'] == 'fixture-id'
        assert (state[0], bool(state[1])) == (('configured', True) if ready else ('pending', False))
        assert activate.await_count == int(ready) and pg.PostgresUserConfigStore._cache_config_key is None
        assert not any(value in result.text + caplog.text for value in (ERROR_TEXT, DB['password'], 'fixture-secret'))
        if fault == 'none':
            assert result.json()['object_storage']['configured']
            # A no-op POST on a complete state confirms and activates but does not write.
            assert (await http.post(BOOT + '/configure', json={})).json()['ready']
            assert activate.await_count == 2 and db.metrics_snapshot().commits_total == 5


@pytest.mark.asyncio
@pytest.mark.parametrize('matches', [True, False], ids=['active-target', 'staged-target'])
async def test_first_run_on_an_active_host_does_not_publish_a_staged_target(tmp_path, monkeypatch, matches):
    async with first_run_router(tmp_path, monkeypatch) as (http, db, pg_db, registry):
        assert (await http.post(BOOT + '/configure', json={'cloud_user_config_database': DB})).status_code == 200
        active = replace(registry.cloud_user_config_database_base, enabled=True, backend='postgresql', host=DB['host'],
                         database=DB['database'] if matches else 'still-active', username=DB['username'], password='fixture')
        registry.activate_cloud_database(active)
        store = pg.PostgresUserConfigStore(lambda: active)
        hot = {'object_storage_access_key_id': 'original'}
        store._apply_process_cache(pg.CloudUserConfigCacheSnapshot(7, {OBJECT_STORAGE_SHARED_KEY: hot}, pg._config_key(active)))
        result = await http.post(BOOT + '/configure', json={'object_storage_settings': OSS})
        assert result.status_code == 200 and result.json()['ready'] and result.json()['object_storage']['configured']
        assert store.get_payload(*OBJECT_STORAGE_SHARED_KEY) == (pg_db.items[OBJECT_STORAGE_SHARED_KEY] if matches else hot)
        assert read_file(db.profile.resolved_path)[0][0] == 8


@pytest.mark.asyncio
async def test_cancel_joins_only_dispatched_snapshot_while_status_finishes(tmp_path, monkeypatch):
    from agent_runtime.sqlite_engine.infrastructure import cold_writer

    at_commit, release = threading.Event(), threading.Event()
    timed_out = []
    open_writer = cold_writer.open_writer_connection
    def hold_commit(profile, **kwargs):
        conn = open_writer(profile, **kwargs)
        if profile.db_id == 'cloud_user_config_bootstrap':
            has_snapshot = False
            def trace(sql):
                nonlocal has_snapshot
                if sql.startswith(f'INSERT INTO {SNAP}'):
                    has_snapshot = True
                if sql == 'COMMIT' and has_snapshot:
                    at_commit.set()
                    if not release.wait(10):
                        timed_out.append(True)
            conn.set_trace_callback(trace)
        return conn
    monkeypatch.setattr(cold_writer, 'open_writer_connection', hold_commit)
    activate = AsyncMock()
    async with first_run_router(tmp_path, monkeypatch, activate) as (http, db, pg_db, _):
        write = asyncio.create_task(http.post(BOOT + '/configure', json={
            'cloud_user_config_database': DB, 'object_storage_skipped': True,
        }))
        try:
            assert await asyncio.to_thread(at_commit.wait, 5), 'POST did not reach the real COLD COMMIT'
            for _ in range(2):
                write.cancel()
                await asyncio.sleep(0)
            status = await asyncio.wait_for(http.get(BOOT + '/status'), 3)
            assert status.status_code == 200 and not status.json()['ready'] and not write.done()
            assert read_file(db.profile.resolved_path) == (None, None, None) and db.metrics_snapshot().commits_total == 0
        finally:
            release.set()
            await asyncio.wait_for(asyncio.gather(write, return_exceptions=True), 6)
        assert write.cancelled() and db.metrics_snapshot().commits_total == 1
        snapshot, credentials, state = read_file(db.profile.resolved_path)
        assert snapshot[0] == 7 and not credentials and not state and pg_db.events == ['pull']
        assert not timed_out
        activate.assert_not_awaited()


@pytest.mark.asyncio
async def test_active_write_publishes_before_local_confirmation_but_cannot_mark_ready_on_failure(tmp_path, monkeypatch):
    activate = AsyncMock()
    async with first_run_router(tmp_path, monkeypatch, activate) as (http, db, pg_db, registry):
        assert (await http.post(BOOT + '/configure', json={'cloud_user_config_database': DB})).status_code == 200
        active = replace(registry.cloud_user_config_database_base, enabled=True, backend='postgresql', host=DB['host'],
                         database=DB['database'], username=DB['username'], password='fixture')
        registry.activate_cloud_database(active)
        store = pg.PostgresUserConfigStore(lambda: active)
        store._apply_process_cache(pg.CloudUserConfigCacheSnapshot(7, {}, pg._config_key(active)))
        trigger(db.profile.resolved_path, 'BEFORE', SNAP, "SELECT RAISE(ABORT,'local unavailable')")
        result = await http.post(BOOT + '/configure', json={'object_storage_settings': OSS})
        assert result.status_code == 500 and db.metrics_snapshot().commits_total == 3
        assert store.get_payload(*OBJECT_STORAGE_SHARED_KEY) == pg_db.items[OBJECT_STORAGE_SHARED_KEY]
        snapshot, _, state = read_file(db.profile.resolved_path)
        assert snapshot[0] == 7 and state == ('pending', None)
        activate.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_during_pg_commit_joins_it_without_writing_the_marker(tmp_path, monkeypatch):
    at_commit, release = threading.Event(), threading.Event()
    async with first_run_router(tmp_path, monkeypatch) as (http, db, authority, _):
        assert (await http.post(BOOT + '/configure', json={'cloud_user_config_database': DB})).status_code == 200
        previous = read_file(db.profile.resolved_path)
        stage = authority.stage
        def hold(name):
            stage(name)
            if name == 'commit':
                at_commit.set()
                assert release.wait(10)
        monkeypatch.setattr(authority, 'stage', hold)
        post = asyncio.create_task(http.post(BOOT + '/configure', json={'object_storage_settings': OSS}))
        try:
            assert await asyncio.to_thread(at_commit.wait, 5)
            post.cancel()
            await asyncio.sleep(0)
            post.cancel()
            status = await asyncio.wait_for(http.get(BOOT + '/status'), 3)
            assert not status.json()['ready'] and not post.done() and OBJECT_STORAGE_SHARED_KEY not in authority.items
        finally:
            release.set()
            await asyncio.wait_for(asyncio.gather(post, return_exceptions=True), 5)
        assert post.cancelled() and OBJECT_STORAGE_SHARED_KEY in authority.items
        assert authority.events == ['pull', 'execute', 'commit'] and db.metrics_snapshot().commits_total == 3
        assert read_file(db.profile.resolved_path) == previous
        retry = await http.post(BOOT + '/configure', json={'object_storage_settings': OSS})
        assert retry.status_code == 200 and retry.json()['ready'] and db.metrics_snapshot().commits_total == 5


def test_host_auth_renewal_and_status_finish_before_first_run_credential_commit(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from fastapi.testclient import TestClient
    from agent_runtime.server import create_app
    from agent_runtime.sqlite_engine.infrastructure import cold_writer
    from test_runtime_bootstrap_server_activation import _write_runtime_config

    root, config = tmp_path / 'data', tmp_path / 'runtime.yaml'
    _write_runtime_config(config, root)
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(root))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(root / 'perf.jsonl'))
    monkeypatch.setattr(pg.PostgresUserConfigStore, 'start_background_revision_polling', lambda *_: None)
    authority = Authority()
    monkeypatch.setattr(pg.PostgresUserConfigStore, '_read_cache_snapshot_from_database', lambda s: authority.pull(s))
    bypasses = []
    def forbidden(*args, **kwargs):
        bypasses.append(True)
        raise AssertionError('unexpected connection while serving the first-run POST')
    monkeypatch.setattr(pg.PostgresUserConfigStore, '_connect', forbidden)
    at_commit, release = threading.Event(), threading.Event()
    commit_threads, timeouts = [], []
    open_writer = cold_writer.open_writer_connection
    def gated(profile, **kwargs):
        conn = open_writer(profile, **kwargs)
        if profile.db_id == 'cloud_user_config_bootstrap':
            wrote_credentials = False
            def trace(sql):
                nonlocal wrote_credentials
                if sql.startswith(f'INSERT INTO {CREDS}'):
                    wrote_credentials = True
                if sql == 'COMMIT' and wrote_credentials:
                    commit_threads.append(threading.current_thread().name)
                    at_commit.set()
                    if not release.wait(18):
                        timeouts.append(True)
            conn.set_trace_callback(trace)
        return conn
    monkeypatch.setattr(cold_writer, 'open_writer_connection', gated)
    try:
        ConfigRegistry.load(str(config), watch=False)
        app = create_app()
        with TestClient(app) as http, ThreadPoolExecutor(2) as callers:
            auth = http.post('/api/auth/bootstrap', json={'username': 'admin', 'password': 'StrongerPassw0rd!',
                                                          'device_id': 'fixture', 'client_kind': 'pytest'})
            assert auth.status_code == 200
            headers = {'Authorization': 'Bearer ' + auth.json()['access_token']}
            with monkeypatch.context() as guard:
                guard.setattr(CloudUserConfigBootstrapSettingsRepository, '_connect', forbidden)
                guard.setattr(local_state.CloudUserConfigLocalStateRepository, '_connect', forbidden)
                a = callers.submit(http.post, BOOT + '/configure', json={'cloud_user_config_database': DB}, headers=headers)
                try:
                    assert at_commit.wait(5), 'POST bypassed the host COLD writer'
                    db = app.state.sqlite_engine.get_database('cloud_user_config_bootstrap')
                    auth_db = app.state.sqlite_engine.get_database('runtime_auth')
                    assert db.metrics_snapshot().commits_total == 1  # snapshot only
                    before = auth_db.metrics_snapshot().writes_total
                    me = callers.submit(http.get, '/api/auth/me', headers=headers).result(timeout=4)
                    assert me.status_code == 200 and me.json()['authenticated'] and me.json()['account']['username'] == 'admin'
                    assert auth_db.metrics_snapshot().writes_total == before
                    state = callers.submit(http.get, BOOT + '/status', headers=headers).result(timeout=4)
                    assert state.status_code == 200 and not state.json()['cloud_user_config_database']['configured']
                    assert not a.done() and read_file(db.profile.resolved_path)[1:] == (None, None)
                finally:
                    release.set()
                reply = a.result(timeout=6)
                assert reply.status_code == 200 and reply.json()['missing_required_items'] == ['object_storage_decision']
                assert db.metrics_snapshot().commits_total == 3 and read_file(db.profile.resolved_path)[2] == ('pending', None)
                assert commit_threads[0].startswith('sqlite-cold-write') and not timeouts and not bypasses
    finally:
        release.set()
        ConfigRegistry.reset()


@pytest.mark.asyncio
async def test_host_put_database_settings_commits_atomically_via_cold_engine(tmp_path, monkeypatch):
    from agent_runtime.cloud_user_config.north_gateway import bootstrap_rest_adapter as router

    def forbidden(*args, **kwargs):
        raise AssertionError('host PUT /database-settings bypassed sqlite_engine')

    monkeypatch.setattr(router, 'atomic_commit_database_reconfigure', forbidden)
    async with first_run_router(tmp_path, monkeypatch) as (http, db, authority, registry):
        assert (await http.post(BOOT + '/configure', json={
            'cloud_user_config_database': DB,
            'object_storage_skipped': True,
        })).status_code == 200
        active = replace(registry.cloud_user_config_database_base, enabled=True, backend='postgresql', host=DB['host'],
                         port=DB['port'], database=DB['database'], username=DB['username'], password=DB['password'])
        registry.activate_cloud_database(active)
        store = pg.PostgresUserConfigStore(lambda: active)
        store._apply_process_cache(pg.CloudUserConfigCacheSnapshot(7, {('k', 'v'): {'v': 1}}, pg._config_key(active)))
        commits_before = db.metrics_snapshot().commits_total

        authority.revision = 11
        authority.items = {OBJECT_STORAGE_SHARED_KEY: {
            'gateway_provider': 'aliyun_oss',
            'object_storage_endpoint': 'https://oss.example.com',
            'object_storage_region': 'cn-hongkong',
            'object_storage_bucket_name': 'bucket',
            'object_storage_public_base_url': 'https://cdn.example.com',
            'object_storage_access_key_id': 'ak',
            'object_storage_access_key_secret': 'sk',
        }}
        res = await http.put(BOOT + '/database-settings', json={
            'enabled': True, 'backend': 'postgresql', 'host': '127.0.0.1', 'port': 5432,
            'database': 'next_db', 'username': 'next_user', 'password': '', 'sslmode': 'disable',
            'connect_timeout_seconds': 15,
        })
        assert res.status_code == 200
        body = res.json()
        assert body['host'] == '127.0.0.1' and body['snapshot_revision'] == 11 and body['restart_required'] is True
        assert db.metrics_snapshot().commits_total == commits_before + 1
        assert pg.PostgresUserConfigStore._cache_revision == 7
        assert pg.PostgresUserConfigStore._cache_config_key == pg._config_key(active)

        snapshot, credentials, state = read_file(db.profile.resolved_path)
        assert credentials == ('next_db', 5432) and snapshot[0] == 11 and state[0] == 'configured'
        with closing(sqlite3.connect(db.profile.resolved_path)) as conn:
            saved_pw = conn.execute(f'SELECT password FROM {CREDS} WHERE id = 1').fetchone()[0]
        assert saved_pw == DB['password']


@pytest.mark.asyncio
async def test_host_put_database_settings_rolls_back_on_snapshot_fault_and_serializes_concurrent_puts(tmp_path, monkeypatch):
    from agent_runtime.cloud_user_config.north_gateway import bootstrap_rest_adapter as router

    def forbidden(*args, **kwargs):
        raise AssertionError('host PUT /database-settings bypassed sqlite_engine')

    monkeypatch.setattr(router, 'atomic_commit_database_reconfigure', forbidden)
    async with first_run_router(tmp_path, monkeypatch) as (http, db, authority, _registry):
        assert (await http.post(BOOT + '/configure', json={
            'cloud_user_config_database': DB,
            'object_storage_skipped': True,
        })).status_code == 200
        path = db.profile.resolved_path
        before = read_file(path)

        trigger(path, 'BEFORE', SNAP, f"SELECT RAISE(ABORT,'{ERROR_TEXT}')", event='UPDATE')
        failed = await http.put(BOOT + '/database-settings', json={
            'enabled': True, 'backend': 'postgresql', 'host': '10.1.1.1', 'port': 6432,
            'database': 'broken_db', 'username': 'broken_user', 'password': 'new-pw', 'sslmode': 'disable',
            'connect_timeout_seconds': 8,
        })
        assert failed.status_code == 500
        assert read_file(path) == before

        with closing(sqlite3.connect(path)) as conn:
            conn.execute(f'DROP TRIGGER fixture_BEFORE_UPDATE_{SNAP}')
            conn.commit()

        authority.revision = 15
        res_a, res_b = await asyncio.gather(
            http.put(BOOT + '/database-settings', json={
                'enabled': True, 'backend': 'postgresql', 'host': '10.0.0.1', 'port': 5432,
                'database': 'agent_runtime', 'username': 'u1', 'password': '', 'sslmode': 'disable',
                'connect_timeout_seconds': 8,
            }),
            http.put(BOOT + '/database-settings', json={
                'enabled': True, 'backend': 'postgresql', 'host': '10.0.0.2', 'port': 5433,
                'database': 'agent_runtime', 'username': 'u2', 'password': '', 'sslmode': 'disable',
                'connect_timeout_seconds': 8,
            }),
        )
        assert res_a.status_code == 200 and res_b.status_code == 200
        snapshot, credentials, _state = read_file(path)
        assert snapshot[0] == 15
        assert credentials in {('agent_runtime', 5432), ('agent_runtime', 5433)}
