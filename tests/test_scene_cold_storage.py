"""Scene's real runtime path: native COLD SQLite, atomic transitions, lazy ownership."""
from __future__ import annotations

import asyncio
import sqlite3
import threading
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI

from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import SqliteAgentRuntimeRepository
from agent_runtime.agent.north_gateway.agent_runtime_gateway_impl import AgentRuntimeGatewayImpl
from agent_runtime.agent.north_gateway.agent_runtime_rest_adapter import create_agent_runtime_router
from agent_runtime.agent.task_completion import SceneTaskCompletionResult
from agent_runtime.scene.infrastructure.file_project_manifest_repository import FileProjectManifestRepository
from agent_runtime.scene.infrastructure.file_recent_workspaces_index import FileRecentWorkspacesIndex
from agent_runtime.scene.infrastructure.sqlite_scene_repository import SqliteSceneRepository
from agent_runtime.scene.north_gateway.scene_rest_adapter import create_scene_router
from agent_runtime.scene.scene import Scene
from agent_runtime.scene.scene_service import SceneService
from agent_runtime.sqlite_engine import DatabaseTier, ReadLane, SqliteEngineFactory


def make_service(root, repo):
    return SceneService(FileProjectManifestRepository(),
                        FileRecentWorkspacesIndex(lambda: str(root / 'recent.json')), repo)


def make_scene(key='first'):
    return Scene(key, 'project-a', 'hello', '', 'active', 'def-a', metadata={'语言': '中文'})


def test_lazy_binding_and_read_lanes_on_borrowed_engine(tmp_path, monkeypatch):
    path = tmp_path / 'lazy' / 'scene.db'
    caller = threading.get_ident()
    leases = []
    paths = []

    class Lease:
        @contextmanager
        def operation_lease(self, db_path):
            assert threading.get_ident() != caller
            leases.append(db_path)
            yield

    def path_accessor():
        assert threading.get_ident() != caller
        paths.append(path)
        return str(path)

    async def run():
        engine = SqliteEngineFactory.create(maintenance_lease=Lease())
        try:
            repo = SqliteSceneRepository(path_accessor, sqlite_engine=engine)
            rebuilt = SqliteSceneRepository(path_accessor, sqlite_engine=engine)
            repo.close()
            assert not path.parent.exists() and not paths and not engine.list_databases()
            with pytest.raises(RuntimeError, match='async'):
                repo.get_scene('wrong-mode')
            await asyncio.gather(repo.aensure_initialized(), rebuilt.aensure_initialized())
            assert paths == [path, path] and engine.list_databases() == ('scene',)
            assert engine.get_profile('scene').tier == DatabaseTier.COLD
            one = AsyncMock(wraps=engine.query_one)
            many = AsyncMock(wraps=engine.query_all)
            monkeypatch.setattr(engine, 'query_one', one)
            monkeypatch.setattr(engine, 'query_all', many)
            created = await repo.acreate_scene(make_scene())
            with pytest.raises(ValueError, match=created.scene_id):
                await repo.acreate_scene(created)
            assert await rebuilt.aget_scene(created.scene_id) == created
            assert await rebuilt.alist_scenes_by_project('project-a') == [created]
            assert one.await_args.kwargs['lane'] == ReadLane.FAST
            assert many.await_args.kwargs['lane'] == ReadLane.HEAVY
            assert leases and all(p == path for p in leases)
            repo.close()
            assert not engine.is_closed and await rebuilt.aget_scene('unknown') is None
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_legacy_migration_rolls_back_and_retries_with_indexes(tmp_path):
    path = tmp_path / 'scene.db'
    ts = '2024-08-02T00:00:00+00:00'
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute('CREATE TABLE scenes(scene_id TEXT PRIMARY KEY, project_id TEXT, name TEXT, '
                     'description TEXT, status TEXT, created_at TEXT, last_active_at TEXT, '
                     'default_agent_definition_id TEXT, default_llm_provider_id TEXT, metadata_json TEXT)')
        for column in ('project_id', 'last_active_at', 'status'):
            conn.execute(f'CREATE INDEX idx_scenes_{column} ON scenes({column})')
        conn.executemany('INSERT INTO scenes VALUES (?,?,?,?,?,?,?,?,?,?)', [
            ('old', 'proj', 'kept', '', 'archived', ts, ts, 'def-old', 'p', '{"legacy":true}'),
            ('repair', 'proj', 'old null', None, 'active', ts, ts, '', None, '{}'),
        ])

    async def run():
        engine = SqliteEngineFactory.create()
        try:
            from agent_runtime.sqlite_engine.sqlite_engine_errors import SqliteSchemaInitError
            repo = SqliteSceneRepository(lambda: str(path), sqlite_engine=engine)
            with pytest.raises(SqliteSchemaInitError) as error:
                await repo.aensure_initialized()
            assert isinstance(error.value.__cause__, sqlite3.IntegrityError)
            with closing(sqlite3.connect(path)) as conn, conn:
                assert 'default_agent_definition_id' in {r[1] for r in conn.execute('PRAGMA table_info(scenes)')}
                assert conn.execute('SELECT count(*) FROM scenes').fetchone()[0] == 2
                assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='scenes_legacy_v1'").fetchall()
                conn.execute("UPDATE scenes SET description='' WHERE scene_id='repair'")
            first = await repo.aget_scene('old')
            assert (first.status, first.bound_agent_definition_id, first.metadata) == ('archived', 'def-old', {'legacy': True})
            assert first.bound_root_conversation_id is None and first.created_at.isoformat() == ts
            assert (await repo.aget_scene('repair')).bound_agent_definition_id == '__legacy_unknown__'
            with closing(sqlite3.connect(path)) as conn:
                assert {'idx_scenes_project_id', 'idx_scenes_status', 'idx_scenes_last_active_at'} <= {
                    r[1] for r in conn.execute('PRAGMA index_list(scenes)')
                }
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_scene_read_modify_write_invariants_and_isolated_cold_db(tmp_path):
    async def run():
        engine = SqliteEngineFactory.create()
        release = threading.Event()
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        repo = SqliteSceneRepository(lambda: str(tmp_path / 'a.db'), sqlite_engine=engine)
        other = SqliteSceneRepository(lambda: str(tmp_path / 'b.db'), sqlite_engine=engine)
        service = make_service(tmp_path, repo)
        workspace = str(tmp_path / 'project')
        slow = None
        updates = []
        try:
            project = await service.aopen_or_create_project(workspace)
            scene = await service.acreate_scene(workspace, project_id=project.project_id, name='test',
                                                bound_agent_definition_id='def-a')
            key = scene.scene_id

            def blocked_archive(current):
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(timeout=8), 'loop could not progress while writer was busy'
                return current.archive()

            slow = asyncio.create_task(repo.amutate_scene(key, blocked_archive))
            await asyncio.wait_for(entered.wait(), timeout=3)
            updates = [asyncio.create_task(service.aupdate_scene(workspace, key, name=f'update-{i}'))
                       for i in range(8)]
            # Another physical cold DB can initialize/write before the first writer is released.
            written = await asyncio.wait_for(other.acreate_scene(make_scene()), timeout=3)
            assert await other.aget_scene(written.scene_id) == written
            assert not slow.done()
            release.set()
            await asyncio.gather(slow, *updates)
            assert (await service.aget_scene(workspace, key)).is_archived
            with pytest.raises(ValueError):
                await service.aupdate_scene(workspace, key, status='active')
            bindings = await asyncio.gather(*(
                service.aset_bound_root_conversation_id(workspace, key, value) for value in ('conv-a', 'conv-b')
            ), return_exceptions=True)
            assert sum(isinstance(b, ValueError) for b in bindings) == 1
            winner = (await service.aget_scene(workspace, key)).bound_root_conversation_id
            assert winner in ('conv-a', 'conv-b')
            assert (await service.aset_bound_root_conversation_id(workspace, key, winner)).is_archived
            db_ids = engine.list_databases()
            assert len(db_ids) == 2 and 'scene' in db_ids
            rebuilt = SqliteSceneRepository(lambda: str(tmp_path / 'b.db'), sqlite_engine=engine)
            assert (await rebuilt.aget_scene('first')).name == 'hello' and engine.list_databases() == db_ids
        finally:
            release.set()
            if slow is not None:
                await asyncio.gather(slow, *updates, return_exceptions=True)
            await engine.aclose()

    asyncio.run(run())


def test_scene_and_runtime_rest_share_engine_and_reject_wrong_workspace(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.scene.scene_factory import SceneFactory

    scene_path = tmp_path / 'scene.db'
    scene_config = SimpleNamespace(scenes_db_path=str(scene_path),
                                  recent_workspaces_path=str(tmp_path / 'recent.json'))
    monkeypatch.setattr(ConfigRegistry, 'instance', staticmethod(lambda: SimpleNamespace(scene=scene_config)))

    async def run():
        engine, fio = SqliteEngineFactory.create(), FileIoFactory.create()
        try:
            gateway = SceneFactory.create(sqlite_engine=engine, file_io_service=fio)
            assert not engine.list_databases() and not scene_path.exists()
            runtime = AgentRuntimeGatewayImpl(AgentRuntimeService(SqliteAgentRuntimeRepository(
                tmp_path / 'runtime', sqlite_engine=engine)), scene_gateway=gateway)
            completion = AsyncMock()
            app = FastAPI()
            app.include_router(create_scene_router(gateway))
            app.include_router(create_agent_runtime_router(runtime, scene_gateway=gateway, execution_engine=completion),
                               prefix='/api/agent-runtime')
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
                ws = {'workspace_path': str(tmp_path / 'ws')}
                wrong = {'workspace_path': str(tmp_path / 'different')}
                projects = '/api/scene/projects'
                assert (await client.get(projects + '/by-workspace', params=ws)).status_code == 404
                opened = await client.post(projects + '/open-or-create', json=ws)
                assert opened.status_code == 200, opened.text
                project = opened.json()['project_id']
                updated = await client.patch(projects, json={**ws, 'name': 'renamed', 'metadata': {'x': 1}})
                assert updated.status_code == 200 and updated.json()['metadata'] == {'x': 1}
                touched = await client.post(projects + '/touch', params=ws)
                assert touched.status_code == 200 and touched.json()['project_id'] == project
                recent = await client.get(projects + '/recent')
                assert recent.status_code == 200 and recent.json()[0]['project_name'] == 'renamed'
                assert (await client.delete(projects + '/recent', params=ws)).status_code == 204
                assert (await client.get(projects + '/recent')).json() == []
                assert (await client.get(projects + '/by-workspace', params=ws)).json()['project_id'] == project
                assert (await client.post(projects + '/open-or-create', json=wrong)).status_code == 200
                created = await client.post('/api/scene/scenes', json={**ws, 'project_id': project,
                                            'name': 'demo', 'bound_agent_definition_id': 'def-a'})
                assert created.status_code == 201, created.text
                key = created.json()['scene_id']
                url = f'/api/scene/scenes/{key}'
                attach = f'/api/agent-runtime/scenes/{key}/attach'
                complete = f'/api/agent-runtime/scenes/{key}/tasks/current/complete'
                assert (await client.get(url, params=wrong)).status_code == 404
                assert (await client.delete(url, params=wrong)).status_code == 404
                assert (await client.post(complete, json=wrong)).status_code == 404
                completion.complete_current_scene_task.assert_not_awaited()
                assert (await client.get('/api/scene/projects/scenes', params={**ws, 'project_id': project})).json()[0]['scene_id'] == key
                resp = await client.post(attach, json={**ws, 'llm_provider_id': 'p', 'llm_model_binding_id': 'm'})
                assert resp.status_code == 200 and resp.json()['mode'] == 'created', resp.text
                assert (await client.post(attach, json=ws)).json()['mode'] == 'resumed'
                completion.complete_current_scene_task.return_value = SceneTaskCompletionResult(
                    'task_not_started', 'idle', key, None, None)
                assert (await client.post(complete, json=ws)).json()['outcome'] == 'task_not_started'
                assert (await client.post(f'{url}/touch', params=ws)).status_code == 200
                assert (await client.delete(url, params=ws)).status_code == 204
                assert (await client.patch(url, json={**ws, 'status': 'active'})).status_code == 400
                assert (await client.post(attach, json=ws)).status_code == 409
                assert (await client.get(url, params=ws)).json()['status'] == 'archived'
                assert engine.database_metrics_snapshot('scene').writes_total >= 3
        finally:
            await engine.aclose()
            await fio.aclose()

    asyncio.run(run())
