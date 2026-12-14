"""Offline reclamation invariants and authenticated, isolated HTTP/SSE acceptance."""
from __future__ import annotations

import asyncio
import base64
import socket
import sqlite3
import threading
import time
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn

from agent_runtime.conversation_message.message.models import Conversation, ImagePart, TextPart, UserMessage
from agent_runtime.file_resource.infrastructure import SqliteFileResourceArchiveRepository
from agent_runtime.file_resource.local_storage import LocalResourceStorage
from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
from agent_runtime.file_resource.reclamation import FileResourceReclaimer
from agent_runtime.file_resource.service import FileResourceService, ResourceOperationGates
from agent_runtime.file_resource.south_gateway.object_storage.aliyun_oss import AliyunOssObjectStorageGateway
from test_file_resource_upload_task_service import _minimal_png_bytes
from test_runtime_bootstrap_server_activation import _persist_durable_bootstrap_state, _write_runtime_config


class Bucket:
    def __init__(self):
        self.keys = set()
        self.deleted = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()
        self.failure = None
        self.inflight = self.peak = 0

    def put_object(self, key, data, **kwargs):
        self.keys.add(key)

    def delete_object(self, key):
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        try:
            self.entered.set()
            assert self.release.wait(20), 'delete barrier expired'
            if self.failure:
                raise self.failure
            self.deleted.append(key)
            self.keys.discard(key)
        finally:
            self.inflight -= 1


@pytest.fixture
def bucket(monkeypatch):
    fake = Bucket()
    monkeypatch.setattr(AliyunOssObjectStorageGateway, '_create_oss_bucket', lambda *a, **kw: fake)
    return fake


def gateway(bucket_name='original'):
    return AliyunOssObjectStorageGateway('https://oss-cn-hongkong.aliyuncs.com', 'cn-hongkong',
                                         bucket_name, 'https://cdn.invalid/files', 'files', 'fixture', 'fixture')


def service_at(path):
    repo = SqliteFileResourceArchiveRepository(path / 'archive')
    return FileResourceService(repo, LocalResourceStorage(str(path / 'local')), gateway(),
                               operation_gates=ResourceOperationGates())


async def upload(service, seed):
    data = base64.b64encode(_minimal_png_bytes(seed)).decode()
    return (await service.acreate_resources_from_base64_contents([
        Base64CreateRequest(resource_base64_content=data, resource_mime_type='image/png'),
    ]))[0]


def collector(service):
    async def terminal(task_id):
        return task_id == 'done'

    async def owner(cid):
        return 'done' if cid == 'legacy' else None

    return FileResourceReclaimer(lambda: service, terminal, owner)


@pytest.mark.asyncio
async def test_restart_before_claim_and_after_unknown_delete_with_new_upload(tmp_path, bucket):
    first = service_at(tmp_path)
    old = await upload(first, 4)
    rid = old.resource_id
    await first.abind_conversation_resources('legacy', [rid])
    await collector(first).scan_page()  # no notification
    first._archive_repository.close()
    second = service_at(tmp_path)
    repo = second._archive_repository
    assert not await repo.ahas_conversation_bindings(rid)
    assert await repo.aclaim_version(rid, old.object_storage_url, 'expired', time.time()) == 1
    gateway().delete_resource_version(rid, old.object_storage_url)  # crash before ack
    repo.close()
    with sqlite3.connect(tmp_path / 'archive' / 'file_resource.db') as conn:
        conn.execute("UPDATE file_resource_evictions SET due=0 WHERE claim='expired'")
    third = service_at(tmp_path)
    try:
        new = await upload(third, 4)
        assert new.resource_id == rid and new.object_storage_url != old.object_storage_url
        await third.abind_conversation_resources('new', [rid], 'live')
        await collector(third).dispatch_batch()
        assert bucket.deleted == ['files/' + old.object_storage_url.split('/')[-1]] * 2
        assert bucket.keys == {'files/' + new.object_storage_url.split('/')[-1]}
        assert (await third.aget_resources([rid]))[0].object_storage_url == new.object_storage_url
        assert not await third.adue_evictions(time.time() + 300, 2)
    finally:
        third._archive_repository.close()


@pytest.mark.asyncio
async def test_shared_rebind_child_release_and_slow_old_version(tmp_path, bucket):
    service = service_at(tmp_path)
    worker = collector(service)
    old = await upload(service, 8)
    rid = old.resource_id
    await service.abind_conversation_resources('old', [rid], 'done')
    await service.abind_conversation_resources('child', [rid], 'live')
    await worker.scan_page()
    assert not await service.adue_evictions(time.time(), 2)
    await service.arelease_conversation_resources('child')
    await worker.scan_page()
    await service.abind_conversation_resources('parent', [rid], 'live')
    await worker.dispatch_batch()
    assert not bucket.deleted and not await service.arelease_unreferenced_resource_object_storage(rid)
    await service.arelease_conversation_resources('parent')
    await worker.scan_page()
    bucket.release.clear()
    pending = asyncio.create_task(worker.dispatch_batch())
    try:
        assert await asyncio.to_thread(bucket.entered.wait, 3)
        assert not await service.arelease_unreferenced_resource_object_storage(rid)
        assert not (await service.aget_resources([rid]))[0].object_storage_url
        new = await asyncio.wait_for(upload(service, 8), 3)
        await asyncio.wait_for(service.abind_conversation_resources('next', [rid], 'live'), 3)
        assert new.object_storage_url != old.object_storage_url and new.resource_id == rid
    finally:
        bucket.release.set()
        await pending
    assert (await service.aget_resources([rid]))[0].object_storage_url == new.object_storage_url
    assert len(bucket.deleted) == len(bucket.keys) == 1
    service._archive_repository.close()


@pytest.mark.asyncio
async def test_transaction_rollback_capacity_missing_owner_and_retries(tmp_path, bucket, monkeypatch):
    from agent_runtime.file_resource.infrastructure import sqlite_file_resource_archive_repository as archive
    monkeypatch.setattr(archive, '_QUEUE_LIMIT', 1)
    service = service_at(tmp_path)
    worker = collector(service)
    repo = service._archive_repository
    for i in range(66):
        await service.abind_conversation_resources(f'active-{i}', [str(i)], 'live')
    await service.abind_conversation_resources('ambiguous', ['unresolved'])
    for i in range(2):
        row = await upload(service, i)
        await service.abind_conversation_resources(f'old-{i}', [row.resource_id], 'done')
    assert await worker.scan_page()
    db = tmp_path / 'archive' / 'file_resource.db'
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER stop BEFORE INSERT ON file_resource_evictions BEGIN SELECT RAISE(ABORT,'stop'); END")
        with pytest.raises(sqlite3.IntegrityError):
            await worker.scan_page()
        assert conn.execute("SELECT count(*) FROM file_resource_conversation_bindings WHERE task_id='done'").fetchone()[0] == 2
        conn.execute('DROP TRIGGER stop')
        await worker.scan_page()
        assert conn.execute("SELECT count(*) FROM file_resource_conversation_bindings WHERE task_id='done'").fetchone()[0] == 1
        assert await repo.ahas_conversation_bindings('unresolved')
        bucket.failure = TimeoutError('do not persist secrets')
        await worker.dispatch_batch()
        error, due = conn.execute('SELECT error,due FROM file_resource_evictions').fetchone()
        assert error == 'TimeoutError' and due > time.time()
        conn.execute('UPDATE file_resource_evictions SET due=0')
        conn.commit()
        bucket.failure = None
        await worker.dispatch_batch()
        assert len(bucket.deleted) == 1
        while await worker.scan_page():
            pass
        service._object_storage_gateway = gateway('changed')
        await worker.dispatch_batch()
        assert len(bucket.deleted) == 1
        assert conn.execute('SELECT error,due FROM file_resource_evictions').fetchone() == ('ValueError', None)
        blocked = conn.execute('SELECT target FROM file_resource_evictions').fetchone()[0]
        service._object_storage_gateway = gateway()
        fresh = await upload(service, 2)
        await service.abind_conversation_resources('later', [fresh.resource_id], 'done')
        while await worker.scan_page():
            pass
        await worker.dispatch_batch()
        assert len(bucket.deleted) == 2 and fresh.object_storage_url.endswith(bucket.deleted[-1])
        assert conn.execute('SELECT target,due FROM file_resource_evictions').fetchall() == [(blocked, None)]
    repo.close()


@pytest.mark.asyncio
async def test_interrupted_owner_write_preserves_reference_across_restart(tmp_path, bucket, monkeypatch):
    service = service_at(tmp_path)
    repo = service._archive_repository
    original = repo._atx
    row = await upload(service, 6)
    rid = row.resource_id
    await service.abind_conversation_resources('old', [rid], 'done')
    await collector(service).scan_page()
    assert await service.adue_evictions(time.time(), 1)

    async def interrupted(fn, operation):
        if operation == 'archive.bind_task':
            raise sqlite3.OperationalError('interrupted')
        return await original(fn, operation)

    monkeypatch.setattr(repo, '_atx', interrupted)
    await service.abind_conversation_resources('legacy', [rid], 'done')
    repo.close()
    reopened = service_at(tmp_path)
    try:
        worker = collector(reopened)
        await worker.dispatch_batch()
        assert not bucket.deleted and await reopened._archive_repository.ahas_conversation_bindings(rid)
        await worker.scan_page()
        await worker.dispatch_batch()
        assert len(bucket.deleted) == 1
    finally:
        reopened._archive_repository.close()


def test_verified_legacy_key_only_and_explicit_namespace_check(bucket):
    g = gateway()
    current = g.upload_resource_content('rid', b'fixture', 'image/png')
    with pytest.raises(ValueError):
        gateway('changed').delete_resource_version('rid', current.object_storage_url)
    with pytest.raises(ValueError):
        g.delete_resource_version('rid', 'https://cdn.invalid/files/rid')
    assert not bucket.deleted
    base = 'https://original.oss-cn-hongkong.aliyuncs.com/files'
    legacy = AliyunOssObjectStorageGateway('https://oss-cn-hongkong.aliyuncs.com', 'cn-hongkong',
                                          'original', base, 'files', 'fixture', 'fixture')
    legacy.delete_resource_version('rid', base + '/rid')
    assert bucket.deleted == ['files/rid']


@asynccontextmanager
async def host(tmp_path, monkeypatch):
    from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine
    from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_resource.factory import FileResourceServiceFactory
    from agent_runtime.server import create_app
    from agent_runtime.lasp_client.client import LaspClient
    from agent_runtime.lasp_hub.lasp_hub_service import LaspHubService
    from unittest.mock import AsyncMock

    monkeypatch.setattr(LaspClient, 'start', AsyncMock())
    monkeypatch.setattr(LaspHubService, 'start', AsyncMock())

    data = tmp_path / 'data'
    config = tmp_path / 'runtime.yaml'
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(data / 'perf.jsonl'))
    monkeypatch.setattr(PostgresUserConfigStore, 'start_background_revision_polling', lambda *a: None)
    def deny(*args, **kwargs):
        raise AssertionError('external database disabled')
    monkeypatch.setattr(PostgresUserConfigStore, '_connect', deny)
    monkeypatch.setattr(FileResourceServiceFactory, '_create_object_storage_gateway', staticmethod(lambda *a, **kw: gateway()))
    engines, launched = [], []
    init = AgentExecutionEngine.__init__
    def capture(self, *args, **kwargs):
        init(self, *args, **kwargs)
        engines.append(self)
    monkeypatch.setattr(AgentExecutionEngine, '__init__', capture)
    # Stop at next turn admission: no provider call or external tools.
    monkeypatch.setattr(AgentExecutionEngine, '_launch_tracked_execution', lambda self, **kw: launched.append(kw))
    PostgresUserConfigStore.reset_process_cache_for_tests()
    _write_runtime_config(config, data)
    _persist_durable_bootstrap_state(data / 'cloud-user-config')
    try:
        ConfigRegistry.load(str(config), watch=False)
        app = create_app()
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            url = f'http://127.0.0.1:{sock.getsockname()[1]}'
            server = uvicorn.Server(uvicorn.Config(app, log_config=None, access_log=False, lifespan='on'))
            running = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(15):
                    while not server.started:
                        assert not running.done(), 'ASGI startup failed'
                        await asyncio.sleep(0.01)
                async with httpx.AsyncClient(base_url=url, trust_env=False, timeout=6) as client:
                    auth = await client.post('/api/auth/bootstrap', json=dict(username='admin', password='StrongerPassw0rd!',
                                                                               device_id='pytest', client_kind='pytest'))
                    client.headers['Authorization'] = 'Bearer ' + auth.raise_for_status().json()['access_token']
                    yield client, app.state.file_resource_service.target, engines[-1], launched
            finally:
                server.should_exit = True
                await asyncio.wait_for(running, 25)
    finally:
        PostgresUserConfigStore.reset_process_cache_for_tests()
        ConfigRegistry.reset()


@pytest.mark.asyncio
async def test_delete_can_finish_during_binding_and_releases_late_reference(tmp_path, monkeypatch, bucket):
    async with host(tmp_path, monkeypatch) as (_, service, engine, _):
        repo = engine._conversation_repository
        row = await upload(service, 11)
        conv = Conversation(id='race', general_system_prompt_template_id='tpl', tool_ids=())
        conv.append_message(UserMessage(content=(TextPart(text='late bind'), ImagePart(resource_id=row.resource_id))))
        entered, proceed = asyncio.Event(), asyncio.Event()
        bind = service.abind_conversation_resources

        async def delayed(*args, **kwargs):
            entered.set()
            await proceed.wait()
            await bind(*args, **kwargs)

        monkeypatch.setattr(service, 'abind_conversation_resources', delayed)
        creating = asyncio.create_task(repo.create(conv, task_id='live', thread_id='thread',
                                                   agent_id='fixture', agent_instance_id='instance'))
        try:
            await asyncio.wait_for(entered.wait(), 4)
            await asyncio.wait_for(repo.delete(conv.id), 4)
        finally:
            proceed.set()
            await creating
        assert await repo.task_for_conversation(conv.id) is None
        worker = collector(service)
        await worker.scan_page()
        await worker.dispatch_batch()
        assert len(bucket.deleted) == 1 and not bucket.keys


async def completed_event(client, stream_id, ready):
    async with client.stream('GET', f'/api/communication/streams/{stream_id}/events') as response:
        response.raise_for_status()
        ready.set()
        async for line in response.aiter_lines():
            if line.startswith('data:') and 'agent.task.completed' in line:
                return line


@pytest.mark.asyncio
@pytest.mark.parametrize('count', [0, 29, 80])
async def test_authenticated_completion_and_next_admission_before_oss(tmp_path, monkeypatch, bucket, count):
    async with host(tmp_path, monkeypatch) as (client, service, engine, launched):
        async def post(path, **body):
            return (await client.post('/api/' + path, json=body)).raise_for_status().json()

        workspace = str(tmp_path)
        project = await post('scene/projects/open-or-create', workspace_path=workspace)
        scene = await post('scene/scenes', workspace_path=workspace, project_id=project['project_id'],
                           name='isolated', bound_agent_definition_id='fixture')
        sid = scene['scene_id']
        path = f'agent-runtime/scenes/{sid}'
        attached = await post(path + '/attach', workspace_path=workspace, llm_provider_id='offline',
                              llm_model_binding_id='fixture')
        runtime = engine._runtime_gateway
        task, = await runtime.alist_scene_tasks(sid)
        assert task.task_id == attached['task']['task_id']
        tid, root = task.task_id, task.root_agent_instance_id
        await runtime.astart_task(tid)
        original = await runtime.aget_agent_instance(root)
        await runtime.abind_agent_instance_conversation(root, 'original')
        rows = [await upload(service, i) for i in range(count)]
        for index in range(0, max(count, 1), 3):
            conv = Conversation(id='original' if index == 0 else f'conv-{index}',
                                general_system_prompt_template_id='tpl', tool_ids=())
            images = tuple(ImagePart(resource_id=r.resource_id) for r in rows[index:index+3])
            conv.append_message(UserMessage(content=(TextPart(text='previous turn'), *images)))
            await engine._conversation_repository.create(conv, task_id=tid, thread_id=original.thread_id,
                                                         agent_id='fixture', agent_instance_id=root)
        assert len(bucket.keys) == count
        ready = asyncio.Event()
        event = asyncio.create_task(completed_event(client, attached['communication_stream_id'], ready))
        bucket.release.clear()
        try:
            await asyncio.wait_for(ready.wait(), 4)
            start = time.perf_counter()
            result = await post(path + '/tasks/current/complete', workspace_path=workspace)
            completed = time.perf_counter()
            assert result['outcome'] == 'completed' and result['task_id'] == tid
            assert tid in await asyncio.wait_for(event, 4)
            notified = time.perf_counter()
            if count:
                assert await asyncio.to_thread(bucket.entered.wait, 4)
            assert (await post(path + '/tasks/current/complete', workspace_path=workspace))['outcome'] == 'task_ended'
            before = time.perf_counter()
            next_turn = await post(f'agent-runtime/instances/{root}/messages', user_message='isolated next turn')
            elapsed = time.perf_counter() - before
            assert next_turn['status'] == 'accepted' and next_turn['task_id'] != tid
            assert len(launched) == 1
            new = launched[0]['instance']
            assert new.instance_id == root and new.thread_id != original.thread_id and new.conversation_id is None
            assert new.trace_id != original.trace_id
            assert [m.message_id for m in new.pending_user_messages] == [next_turn['pending_message_id']]
            assert not bucket.deleted and not bucket.release.is_set()
            assert (await runtime.aget_task(tid)).is_terminal
            print(f'attachments={count} POST={completed-start:.3f}s SSE={notified-start:.3f}s next={elapsed:.3f}s')
        finally:
            bucket.release.set()
            event.cancel()
            await asyncio.gather(event, return_exceptions=True)
        async with asyncio.timeout(15):
            while bucket.keys:
                await asyncio.sleep(0.05)
        assert len(bucket.deleted) == count and bucket.peak <= 2
        if count:
            assert (await client.get(f'/api/file-resources/{rows[0].resource_id}/content')).content == _minimal_png_bytes(0)
        unbound = await upload(service, 240)
        delete_url = '/api/file-resources/' + unbound.resource_id
        assert (await client.delete(delete_url)).json()['oss_deleted'] is True
        assert (await client.delete(delete_url)).json()['oss_deleted'] is False
