"""Real local SQLite and ASGI probes. No real PostgreSQL or machine credentials."""
import asyncio
from contextlib import closing
from dataclasses import replace
import sqlite3
import threading
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from agent_runtime.cloud_user_config import bootstrap_readiness
from agent_runtime.cloud_user_config.bootstrap_readiness import BootstrapReadinessReader
from agent_runtime.cloud_user_config.config import CloudUserConfigDatabaseConfig
from agent_runtime.cloud_user_config.local_state import CloudUserConfigLocalStateRepository
from agent_runtime.cloud_user_config.north_gateway import bootstrap_rest_adapter
from agent_runtime.cloud_user_config.postgres_store import CloudUserConfigCacheSnapshot, PostgresUserConfigStore
from agent_runtime.codex_oauth.service import CodexOAuthService
from agent_runtime.config import ConfigRegistry
from agent_runtime.server import create_app
from agent_runtime.sqlite_engine import DatabaseTier, SqliteEngineFactory
from test_runtime_bootstrap_server_activation import _persist_durable_bootstrap_state, _write_runtime_config


@pytest.mark.asyncio
async def test_readiness_uses_existing_db_and_revalidates_all_four_conditions(tmp_path, monkeypatch, caplog):
    a, b = tmp_path / 'a', tmp_path / 'b'
    base = CloudUserConfigDatabaseConfig(bootstrap_data_dir=str(a))
    target = a / 'cloud_user_config_bootstrap.db'
    decode_threads = []
    decode = bootstrap_readiness._decode

    def watch_decode(*args):
        decode_threads.append(threading.get_ident())
        return decode(*args)

    monkeypatch.setattr(bootstrap_readiness, '_decode', watch_decode)
    async with SqliteEngineFactory.create() as engine:
        probe = BootstrapReadinessReader(engine)
        assert not target.exists() and not engine.list_databases()
        assert await probe.read_config(base) is None
        db = engine.get_database('cloud_user_config_bootstrap')
        assert target == db.profile.resolved_path and db.profile.tier == DatabaseTier.COLD
        _persist_durable_bootstrap_state(a)
        ready = await probe.read_config(base)
        assert ready is not None and ready.is_postgresql_enabled
        # Legitimate first-run/Settings writers are independent connections to this same file.
        with closing(sqlite3.connect(target)) as conn:
            for table, column, value in (
                ('cloud_user_config_bootstrap_settings', 'password', '\t  '),
                ('cloud_user_config_shared_snapshot', 'config_key_json', '["other"]'),
                ('cloud_user_config_shared_snapshot', 'config_key_json', '{"wrong":"shape"}'),
                ('cloud_user_config_bootstrap_state', 'object_storage_decision', 'unknown'),
                ('cloud_user_config_shared_snapshot', 'items_json', 'not-json'),
                ('cloud_user_config_shared_snapshot', 'items_json', '[{"payload":{}}]'),
                ('cloud_user_config_shared_snapshot', 'revision', 'test-value-not-for-diagnostics'),
                ('cloud_user_config_bootstrap_state', 'object_storage_decision', 'pending'),
                ('cloud_user_config_bootstrap_state', 'completed_at', None),
            ):
                original, = conn.execute(f'SELECT {column} FROM {table} WHERE id=1').fetchone()
                conn.execute(f'UPDATE {table} SET {column}=? WHERE id=1', (value,))
                conn.commit()
                assert await probe.read_config(base) is None, (table, column)
                conn.execute(f'UPDATE {table} SET {column}=? WHERE id=1', (original,))
                conn.commit()
        assert await probe.read_config(replace(base, bootstrap_data_dir=str(b))) is None
        assert await probe.read_config(base) == ready
        assert len(engine.list_databases()) == 2 and db.metrics_snapshot().reads_total == 12
        assert decode_threads and threading.get_ident() not in decode_threads
        assert 'test-value-not-for-diagnostics' not in caplog.text


@pytest.mark.parametrize('route', ['status', 'database-settings'])
def test_diagnostic_get_does_not_mix_an_intervening_commit(tmp_path, monkeypatch, route):
    from concurrent.futures import ThreadPoolExecutor
    from agent_runtime.cloud_user_config import local_state

    data = tmp_path / 'data'
    directory = data / 'cloud-user-config'
    cfg = tmp_path / 'runtime.yaml'
    _write_runtime_config(cfg, data)
    _persist_durable_bootstrap_state(directory)
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(data / 'perf.jsonl'))
    monkeypatch.setattr(PostgresUserConfigStore, 'start_background_revision_polling', lambda *_: None)
    monkeypatch.setattr(CodexOAuthService, 'ensure_builtin_provider', AsyncMock(return_value=None))
    def no_pg(*args, **kwargs):
        raise AssertionError('diagnostics must not open PostgreSQL')
    monkeypatch.setattr(PostgresUserConfigStore, '_connect', no_pg)
    PostgresUserConfigStore.reset_process_cache_for_tests()
    try:
        ConfigRegistry.load(str(cfg), watch=False)
        app = create_app()
        with TestClient(app) as client, ThreadPoolExecutor(2) as callers:
            auth = client.post('/api/auth/bootstrap', json={'username': 'admin', 'password': 'StrongerPassw0rd!',
                                                            'client_kind': 'pytest', 'device_id': 'pytest'})
            assert auth.status_code == 200
            headers = {'Authorization': f"Bearer {auth.json()['access_token']}"}
            path = f'/api/runtime-bootstrap/{route}'
            def get():
                result = client.get(path, headers=headers)
                assert result.status_code == 200, result.text
                return result.json()
            old = get()
            db = app.state.sqlite_engine.get_database('cloud_user_config_bootstrap')
            reads = db.metrics_snapshot().reads_total
            first, release = threading.Event(), threading.Event()
            decode = local_state._items_from_json
            def hold_after_decode(raw):
                items = decode(raw)
                if not first.is_set():
                    first.set()
                    assert release.wait(8), 'diagnostic decode blocked unrelated work'
                return items
            monkeypatch.setattr(local_state, '_items_from_json', hold_after_decode)
            pending = callers.submit(get)
            try:
                assert first.wait(3), 'GET did not validate the durable snapshot'
                assert callers.submit(client.get, '/api/health').result(timeout=3).status_code == 200
                active = ConfigRegistry.instance().active_cloud_database
                assert active is not None
                local_state.atomic_commit_database_reconfigure(
                    directory, enabled=True, backend='postgresql', host=active.host, port=active.port,
                    database='next-db', username=active.username, password='replacement-fixture',
                    sslmode=active.sslmode, pool_min_size=1, pool_max_size=5, connect_timeout_seconds=7,
                    config_key=(active.host, active.port, 'next-db', active.username, active.sslmode),
                    revision=29, items={('file_resource.object_storage_settings', 'default'): {
                        'object_storage_access_key_id': 'fixture-id', 'object_storage_access_key_secret': 'fixture-key',
                        'updated_at': 'candidate-oss',
                    }}, object_storage_decision='configured',
                )
            finally:
                release.set()
            assert pending.result(timeout=3) == old
            new = get()
            assert db.metrics_snapshot().reads_total == reads + 2
            if route == 'status':
                assert old['ready'] and old['object_storage']['skipped']
                assert new['ready'] and new['object_storage']['configured'] and not new['object_storage']['skipped']
                assert new['object_storage']['updated_at'] == 'candidate-oss'
            else:
                assert old['snapshot_revision'] == 1 and not old['restart_required']
                assert new['snapshot_revision'] == 29 and new['database'] == 'next-db' and new['restart_required']
            assert 'replacement-fixture' not in str(new) and 'fixture-key' not in str(new)
    finally:
        ConfigRegistry.reset()
        PostgresUserConfigStore.reset_process_cache_for_tests()


@pytest.mark.asyncio
async def test_diagnostic_get_partial_rows_corruption_and_host_lane(tmp_path, monkeypatch, caplog):
    import json
    from fastapi import FastAPI
    from agent_runtime.sqlite_engine.infrastructure import read_pool

    directory = tmp_path / 'bootstrap'
    path = directory / 'cloud_user_config_bootstrap.db'
    registry = ConfigRegistry({'cloud_user_config_database': {'bootstrap_data_dir': str(directory)}}, 'unused')
    monkeypatch.setattr(ConfigRegistry, 'instance', lambda: registry)
    bypasses, sql_threads, decode_threads = [], [], []
    def forbid(*args, **kwargs):
        bypasses.append(True)
        raise AssertionError('a diagnostic GET used a legacy repository, mode probe or PostgreSQL')
    monkeypatch.setattr(ConfigRegistry, 'cloud_user_config_database', property(forbid))
    monkeypatch.setattr(bootstrap_rest_adapter, '_cloud_bootstrap_repository', forbid)
    monkeypatch.setattr(bootstrap_rest_adapter, '_local_state_repository', forbid)
    monkeypatch.setattr(PostgresUserConfigStore, '_connect', forbid)
    open_reader = read_pool.open_reader_connection
    def trace_reader(profile):
        conn = open_reader(profile)
        if profile.resolved_path == path:
            def trace(sql):
                if sql.lstrip().upper().startswith('SELECT'):
                    sql_threads.append(threading.current_thread().name)
            conn.set_trace_callback(trace)
        return conn
    decode = bootstrap_readiness._diagnostic_view
    def trace_decode(*args):
        decode_threads.append(threading.get_ident())
        return decode(*args)
    monkeypatch.setattr(read_pool, 'open_reader_connection', trace_reader)
    monkeypatch.setattr(bootstrap_readiness, '_diagnostic_view', trace_decode)
    marker = 'fixture-value-never-echo'
    async with SqliteEngineFactory.create() as engine:
        app = FastAPI()
        app.include_router(bootstrap_rest_adapter.create_runtime_bootstrap_router(
            cloud_user_config_database_active_at_start=False, bootstrap_reader=BootstrapReadinessReader(engine),
        ))
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url='http://test') as http:
            async def fetch(route, code=200):
                count = len(sql_threads)
                response = await http.get('/' + route)
                assert response.status_code == code and marker not in response.text
                assert len(sql_threads) == count + 1 and len(decode_threads) == count + 1
                return response.json() if code == 200 else None

            st = await fetch('status')
            assert st['missing_required_items'] == ['cloud_user_config_database', 'object_storage_decision']
            ds = await fetch('database-settings')
            assert not ds['configured'] and not ds['restart_required'] and ds['bootstrap_db_path'] == str(path)
            _persist_durable_bootstrap_state(directory)
            before = await fetch('status')
            db_before = await fetch('database-settings')
            assert before['ready'] and before['object_storage']['skipped']
            assert db_before['snapshot_revision'] == 1 and db_before['password_configured'] and 'password' not in db_before
            assert 'postgres-secret' not in str((before, db_before))
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('BEGIN IMMEDIATE')
                conn.execute('UPDATE cloud_user_config_bootstrap_state SET completed_at=NULL WHERE id=1')
                conn.execute('UPDATE cloud_user_config_shared_snapshot SET revision=4 WHERE id=1')
                assert await fetch('status') == before and await fetch('database-settings') == db_before
                conn.commit()
                st = await fetch('status')
                assert not st['ready'] and not st['repair_required'] and st['missing_required_items'] == []
                assert st['object_storage']['skipped'] and (await fetch('database-settings'))['snapshot_revision'] == 4
                key, = conn.execute('SELECT config_key_json FROM cloud_user_config_shared_snapshot WHERE id=1').fetchone()
                conn.execute("UPDATE cloud_user_config_bootstrap_state SET completed_at='done' WHERE id=1")
                conn.execute('UPDATE cloud_user_config_shared_snapshot SET config_key_json=? WHERE id=1', ('["other"]',))
                conn.commit()
                st = await fetch('status')
                assert st['missing_required_items'] == ['shared_config_snapshot'] and st['repair_required']
                assert st['object_storage']['skipped'] and st['cloud_user_config_database']['error_message'] is None
                ds = await fetch('database-settings')
                assert not ds['shared_config_snapshot_ready'] and ds['snapshot_revision'] is None and ds['warnings']
                conn.execute('UPDATE cloud_user_config_shared_snapshot SET config_key_json=?, revision=? WHERE id=1',
                             (key, marker))
                conn.commit()
                st = await fetch('status')
                assert not st['ready'] and st['repair_required'] and st['cloud_user_config_database']['error_message']
                await fetch('database-settings', 500)
                bad_oss = json.dumps([{'namespace': 'file_resource.object_storage_settings', 'item_id': 'default',
                                       'payload': {'connect_timeout_seconds': marker}}])
                conn.execute('UPDATE cloud_user_config_shared_snapshot SET revision=7, items_json=? WHERE id=1', (bad_oss,))
                conn.commit()
                st = await fetch('status')
                assert st['ready'] and st['object_storage']['skipped'] and st['object_storage']['error_message']
                assert (await fetch('database-settings'))['snapshot_revision'] == 7
                conn.execute('UPDATE cloud_user_config_bootstrap_settings SET port=? WHERE id=1', (marker,))
                conn.commit()
                await fetch('status', 500)
                await fetch('database-settings', 500)
                conn.execute('DELETE FROM cloud_user_config_bootstrap_settings WHERE id=1')
                conn.commit()
                st = await fetch('status')
                assert st['missing_required_items'] == ['cloud_user_config_database'] and st['object_storage']['skipped']
        db = engine.get_database('cloud_user_config_bootstrap')
        assert db.profile.tier == DatabaseTier.COLD and db.metrics_snapshot().reads_total == len(sql_threads)
        assert all(name.startswith('sqlite-read-heavy') for name in sql_threads)
        assert threading.get_ident() not in decode_threads and not bypasses and marker not in caplog.text


@pytest.mark.asyncio
async def test_readiness_does_not_join_an_uncommitted_settings_reconfiguration(tmp_path, monkeypatch):
    from agent_runtime.cloud_user_config import local_state

    base = CloudUserConfigDatabaseConfig(bootstrap_data_dir=str(tmp_path))
    _persist_durable_bootstrap_state(tmp_path)
    entered, release = threading.Event(), threading.Event()
    write_snapshot = local_state._tx_write_shared_snapshot

    def hold_between_tables(conn, **kwargs):
        entered.set()
        if not release.wait(8):
            raise AssertionError('the host read did not finish while the writer held the transaction')
        write_snapshot(conn, **kwargs)

    monkeypatch.setattr(local_state, '_tx_write_shared_snapshot', hold_between_tables)
    async with SqliteEngineFactory.create() as engine:
        reader = BootstrapReadinessReader(engine)
        before = await reader.read_config(base)
        assert before is not None
        after = replace(before, username='replacement-user')
        write = asyncio.create_task(asyncio.to_thread(
            local_state.atomic_commit_database_reconfigure, tmp_path, enabled=True, backend='postgresql',
            host=after.host, port=after.port, database=after.database, username=after.username,
            password=after.password, sslmode=after.sslmode, pool_min_size=after.pool.min_size,
            pool_max_size=after.pool.max_size, connect_timeout_seconds=after.pool.connect_timeout_seconds,
            config_key=(after.host, after.port, after.database, after.username, after.sslmode),
            revision=2, items={}, object_storage_decision='configured',
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert await asyncio.wait_for(reader.read_config(base), 3) == before
            assert not write.done()
        finally:
            release.set()
            await asyncio.wait_for(write, 5)
        assert await reader.read_config(base) == after


@pytest.mark.asyncio
async def test_verified_build_config_is_limited_to_its_synchronous_worker(tmp_path, monkeypatch):
    from agent_runtime import config

    base = CloudUserConfigDatabaseConfig(bootstrap_data_dir=str(tmp_path))
    outer, inner = replace(base, username='outer'), replace(base, username='inner')
    registry = ConfigRegistry({'cloud_user_config_database': {'bootstrap_data_dir': str(tmp_path)}}, 'unused')
    monkeypatch.setattr(config, '_apply_cloud_user_config_bootstrap', lambda section: section)
    entered, release = threading.Event(), threading.Event()

    def build():
        with pytest.raises(LookupError), registry.bootstrap_component_build(outer):
            assert registry.cloud_user_config_database is outer
            with registry.bootstrap_component_build(inner):
                assert registry.cloud_user_config_database is inner
                entered.set()
                assert release.wait(5)
            assert registry.cloud_user_config_database is outer
            raise LookupError('test restore')
        return registry.cloud_user_config_database

    worker = asyncio.create_task(asyncio.to_thread(build))
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        assert registry.cloud_user_config_database == base
    finally:
        release.set()
        assert await worker == base


@pytest.mark.parametrize('old_ready', [False, True], ids=['not-ready', 'ready'])
def test_first_run_commit_rechecks_after_cancelled_guard_with_old_snapshot(tmp_path, monkeypatch, old_ready):
    data = tmp_path / 'data'
    directory = data / 'cloud-user-config'
    config_path = tmp_path / 'runtime.yaml'
    _write_runtime_config(config_path, data)
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(data / 'perf.jsonl'))
    monkeypatch.setattr(PostgresUserConfigStore, 'start_background_revision_polling', lambda *_: None)
    monkeypatch.setattr(CodexOAuthService, 'ensure_builtin_provider', AsyncMock(return_value=None))

    def no_pg(*args, **kwargs):
        raise AssertionError('the readiness guard must not connect to a remote database')

    candidate = {'host': '127.0.0.1', 'port': 9, 'database': 'agent_runtime',
                 'username': 'replacement-user', 'password': 'fixture-only'}
    old_target = 'agent_runtime_client' if old_ready else None
    new_target = candidate['username']
    builds = []
    build = ConfigRegistry.bootstrap_component_build

    def candidate_snapshot(store):
        cfg = store._config_accessor()
        assert cfg.username == new_target
        current = CloudUserConfigLocalStateRepository(lambda: str(directory)).get_snapshot(expected_config_key=None)
        assert current is not None
        return CloudUserConfigCacheSnapshot(2, current.items, (cfg.host, cfg.port, cfg.database, cfg.username, cfg.sslmode))

    def observe_build(registry, verified):
        builds.append(verified.username)
        return build(registry, verified)

    monkeypatch.setattr(PostgresUserConfigStore, '_connect', no_pg)
    monkeypatch.setattr(PostgresUserConfigStore, '_read_cache_snapshot_from_database', candidate_snapshot)
    monkeypatch.setattr(ConfigRegistry, 'bootstrap_component_build', observe_build)
    read = BootstrapReadinessReader.read_config
    build_router = bootstrap_rest_adapter.create_runtime_bootstrap_router
    old_read, release, commit_callback = (asyncio.Event() for _ in range(3))
    decisions = []

    async def hold_old_result(self, base):
        result = await read(self, base)
        decisions.append(result.username if result else None)
        if len(decisions) == 1:
            old_read.set()
            await asyncio.wait_for(release.wait(), 12)
        return result

    def observe_callback(**kwargs):
        activate = kwargs['on_bootstrap_ready']

        async def after_commit():
            commit_callback.set()
            await activate()

        return build_router(**{**kwargs, 'on_bootstrap_ready': after_commit})

    monkeypatch.setattr(BootstrapReadinessReader, 'read_config', hold_old_result)
    monkeypatch.setattr(bootstrap_rest_adapter, 'create_runtime_bootstrap_router', observe_callback)

    async def exercise(app, token):
        async with AsyncClient(transport=ASGITransport(app), base_url='http://testserver',
                               headers={'Authorization': f'Bearer {token}'}) as http:
            guard = asyncio.create_task(http.get('/api/prompt-snippets/'))
            save = None
            try:
                await asyncio.wait_for(old_read.wait(), 5)
                assert decisions == [old_target]
                save = asyncio.create_task(http.post('/api/runtime-bootstrap/configure', json={
                    'cloud_user_config_database': candidate, 'object_storage_skipped': True,
                }))
                await asyncio.wait_for(commit_callback.wait(), 5)
                guard.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(guard, 3)
                # Guard and POST's inherited pool limits both observe the pre-save target.
                assert not save.done() and decisions == [old_target, old_target] and not builds
                release.set()
                saved = await asyncio.wait_for(save, 10)
                assert saved.status_code == 200 and saved.json()['ready'], saved.text
                assert decisions == [old_target, old_target, new_target] and builds == [new_target]
                assert candidate['password'] not in saved.text
                receipts = app.state.sqlite_engine.database_metrics_snapshot('cloud_user_config_bootstrap')
                assert receipts.commits_total == 4  # initial snapshot, credentials, reset, explicit skip
                reads = receipts.reads_total
                assert reads == 9  # guard/recheck, inherited limits, four commit confirmations, rebuild snapshot warm, POST status
                assert (await http.get('/api/prompt-snippets/')).status_code == 200
                assert app.state.sqlite_engine.database_metrics_snapshot('cloud_user_config_bootstrap').reads_total == reads
            finally:
                release.set()
                await asyncio.gather(*[t for t in (guard, save) if t is not None], return_exceptions=True)

    try:
        PostgresUserConfigStore.reset_process_cache_for_tests()
        ConfigRegistry.load(str(config_path), watch=False)
        app = create_app()
        with TestClient(app) as client:
            _persist_durable_bootstrap_state(directory)
            if not old_ready:
                CloudUserConfigLocalStateRepository(lambda: str(directory)).reset_object_storage_decision()
            auth = client.post('/api/auth/bootstrap', json={'username': 'admin', 'password': 'StrongerPassw0rd!',
                                                           'client_kind': 'pytest', 'device_id': 'pytest'})
            assert auth.status_code == 200
            client.portal.call(exercise, app, auth.json()['access_token'])
    finally:
        PostgresUserConfigStore.reset_process_cache_for_tests()
        ConfigRegistry.reset()


@pytest.mark.asyncio
async def test_lifespan_joins_physical_poll_commit_without_blocking_other_receipts(tmp_path, monkeypatch):
    from agent_runtime.cloud_user_config import local_state, postgres_store
    from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
    from agent_runtime.sqlite_engine.infrastructure import cold_writer

    root, directory = tmp_path / 'data', tmp_path / 'data' / 'cloud-user-config'
    cfg = tmp_path / 'runtime.yaml'
    _write_runtime_config(cfg, root)
    _persist_durable_bootstrap_state(directory)
    local = CloudUserConfigLocalStateRepository(lambda: str(directory))
    initial = local.get_snapshot()
    marker = ('fixture', 'poll')
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(root))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(root / 'perf.jsonl'))
    monkeypatch.setattr(CodexOAuthService, 'ensure_builtin_provider', AsyncMock(return_value=None))
    release = threading.Event()
    committing, started, stop, cancelling = (asyncio.Event() for _ in range(4))
    loop = asyncio.get_running_loop()
    threads, bypasses, timeouts = {}, [], []
    def forbidden(*args, **kwargs):
        bypasses.append(True)
        raise AssertionError('host poll cannot use real PG or the local sync repository')
    def pull(store):
        threads['pull'] = threading.get_ident()
        assert postgres_store._config_key(store._config_accessor()) == initial.config_key
        return CloudUserConfigCacheSnapshot(7, {**initial.items, marker: {'revision': 7}}, initial.config_key)
    monkeypatch.setattr(PostgresUserConfigStore, '_read_cache_snapshot_from_database', pull)
    monkeypatch.setattr(PostgresUserConfigStore, '_connect', forbidden)
    encode = local_state._items_to_json
    def watch_encoding(items):
        threads['encode'] = threading.get_ident()
        return encode(items)
    monkeypatch.setattr(local_state, '_items_to_json', watch_encoding)

    open_writer = cold_writer.open_writer_connection
    def gated_connection(profile, **kwargs):
        db = open_writer(profile, **kwargs)
        if profile.db_id == 'cloud_user_config_bootstrap':
            writing = False
            def trace(sql):
                nonlocal writing
                if sql.startswith('INSERT INTO cloud_user_config_shared_snapshot'):
                    writing = True
                elif writing and sql == 'COMMIT':
                    threads['commit'] = threading.current_thread().name
                    loop.call_soon_threadsafe(committing.set)
                    if not release.wait(18):
                        timeouts.append(True)
            db.set_trace_callback(trace)
        return db
    monkeypatch.setattr(cold_writer, 'open_writer_connection', gated_connection)
    registry = get_runtime_task_registry()
    cancel = registry.cancel
    pollers = []
    def watch_cancel(task, **kwargs):
        result = cancel(task, **kwargs)
        if isinstance(task, asyncio.Task) and task.get_name() == 'cloud-user-config-cache-revision-poller':
            pollers.append(task)
            cancelling.set()
        return result
    monkeypatch.setattr(registry, 'cancel', watch_cancel)

    engine = SqliteEngineFactory.create()
    owner = None
    try:
        PostgresUserConfigStore.reset_process_cache_for_tests()
        ConfigRegistry.load(str(cfg), watch=False)
        app = create_app(sqlite_engine=engine)
        # The initial bootstrap decision before the engine exists legitimately uses this repository.
        monkeypatch.setattr(CloudUserConfigLocalStateRepository, '_connect', forbidden)
        async def lifespan():
            async with app.router.lifespan_context(app):
                started.set()
                await stop.wait()
        owner = asyncio.create_task(lifespan())
        await asyncio.wait_for(started.wait(), 8)
        await asyncio.wait_for(committing.wait(), 5)
        assert app.state.sqlite_engine is engine
        db = engine.get_database('cloud_user_config_bootstrap')
        assert db.profile.tier == DatabaseTier.COLD and db.metrics_snapshot().commits_total == 0
        read = 'SELECT revision FROM cloud_user_config_shared_snapshot WHERE id=1'
        async with AsyncClient(transport=ASGITransport(app), base_url='http://test') as client:
            health = await asyncio.wait_for(client.get('/api/health'), 2)
            assert health.status_code == 200
        assert (await asyncio.wait_for(db.query_one(read), 3)).rows == ((1,),)
        stop.set()
        await asyncio.wait_for(cancelling.wait(), 5)
        poller, = pollers
        poller.cancel()  # Repeated shutdown cannot orphan its already admitted transaction.
        await asyncio.sleep(0)
        assert not owner.done() and not poller.done() and db.metrics_snapshot().commits_total == 0
        release.set()
        await asyncio.wait_for(asyncio.shield(owner), 8)
        assert poller.cancelled() and db.metrics_snapshot().commits_total == 1
        assert (await db.query_one(read)).rows == ((7,),)  # borrowed engine still usable after lifespan
        assert PostgresUserConfigStore(lambda: ConfigRegistry.instance().cloud_user_config_database).get_payload(*marker) == {'revision': 7}
        assert threads['pull'] != threading.get_ident() and threads['encode'] != threading.get_ident()
        assert threads['commit'].startswith('sqlite-cold-write') and not bypasses and not timeouts
    finally:
        release.set()
        stop.set()
        try:
            if owner is not None:
                await asyncio.wait_for(owner, 12)
        finally:
            await engine.aclose()
            PostgresUserConfigStore.reset_process_cache_for_tests()
            ConfigRegistry.reset()
