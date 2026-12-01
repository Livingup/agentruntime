"""F3: durable Hub dispatch admission, claims, replay and bounded SQL work."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import httpx
import pytest
from fastapi import FastAPI

from agent_runtime.config import ConfigRegistry
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.attachment_storage import LaspHubAttachmentStorage
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_settings_repository import SqliteLaspHubSettingsRepository
from agent_runtime.lasp_hub.infrastructure import sqlite_lasp_hub_store_repository as sql
from agent_runtime.lasp_hub.lasp_hub_repository import DISPATCH_CAPACITY_CODE, PENDING_STATES, DispatchCapacityError
from agent_runtime.lasp_hub.lasp_hub_service import LaspHubService, LaspRpcError
from agent_runtime.lasp_hub.models import HubPendingDispatch, ManagedLaspInstance, RegisteredLaspClient
from agent_runtime.lasp_hub.north_gateway.lasp_hub_gateway_impl import LaspHubGatewayImpl
from agent_runtime.lasp_hub.north_gateway.lasp_hub_rest_adapter import create_lasp_hub_router
from agent_runtime.lasp_hub.router_agent import BoundMessageTarget, RouterTurnResult


@pytest.fixture
def stores(tmp_path):
    opened = []

    def make(capacity=1024):
        config = capacity if callable(capacity) else lambda: LaspHubConfig(max_pending_dispatches=capacity)
        repo = sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path), config_accessor=config)
        opened.append(repo)
        return repo

    yield make
    for repo in opened:
        repo.close()


def race(*actions):
    barrier = Barrier(len(actions))

    def run(fn):
        barrier.wait(timeout=10)
        return fn()

    with ThreadPoolExecutor(len(actions)) as pool:
        futures = [pool.submit(run, fn) for fn in actions]
        return [future.result(timeout=20) for future in futures]


def draft(key, state='queued', *, target=None, **kw):
    return HubPendingDispatch(key, 0, state=state, target_instance_id=target,
                              created_at=kw.pop('created_at', '2026-01-01T00:00:00Z'), **kw)


def test_config_registry_loads_only_positive_integer_capacity(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / 'runtime.yaml'
    monkeypatch.setattr(ConfigRegistry, '_instance', None)
    for yaml, expected in [('{}', 1024), ('lasp_hub: {max_pending_dispatches: 2}', 2)]:
        path.write_text(yaml, encoding='utf-8')
        ConfigRegistry.load(str(path))
        assert ConfigRegistry.instance().lasp_hub.max_pending_dispatches == expected
    for invalid in ('0', '-1', 'true', '1.5', '"2"', 'null'):
        path.write_text(f'lasp_hub: {{max_pending_dispatches: {invalid}}}', encoding='utf-8')
        ConfigRegistry.load(str(path))
        with pytest.raises(ValueError, match='max_pending_dispatches'):
            _ = ConfigRegistry.instance().lasp_hub


def test_seven_states_share_one_last_slot_and_lowering_only_blocks_growth(stores, tmp_path):
    limit = [7]
    r, s = (stores(lambda: LaspHubConfig(max_pending_dispatches=limit[0])) for _ in range(2))
    for state in PENDING_STATES[:-1]:
        r.enqueue_dispatch(draft(state, state, target='A'))
    s.get_dispatch('queued')  # distinct connections to the same initialized DB

    def submit(repo, item):
        try:
            return repo.enqueue_dispatch(item).seq_no
        except DispatchCapacityError:
            return None

    outcomes = race(lambda: submit(r, draft('router')), lambda: submit(s, draft('direct', 'queued_send', target='B')))
    assert sorted(n for n in outcomes if n is not None) == [7]
    winner = 'router' if outcomes[0] is not None else 'direct'
    r.delete_dispatch(winner)
    last = r.enqueue_dispatch(draft('last', PENDING_STATES[-1], target='A'))
    assert last.seq_no == 8  # refused enqueue did not advance cursor
    snapshot = r.dispatch_queue_snapshot().to_dict()
    assert snapshot['ready'] and snapshot['depth'] == 7
    assert all(s['depth'] == 1 and s['head_created_at'] == last.created_at for s in snapshot['states'].values())
    limit[0] = 1
    with pytest.raises(DispatchCapacityError):
        r.enqueue_dispatch(draft('over'))
    parent = r.get_dispatch('routing')
    zero_net = r.replace_dispatch_batch(replace(parent, state='queued_send', target_instance_id='B'), ())
    assert zero_net and len(zero_net.children) == 1 and len(r.list_pending_dispatches()) == 7
    with sqlite3.connect(tmp_path / 'lasp_hub_state.db') as conn:
        assert conn.execute('select last_seq_no from lasp_dispatch_cursor').fetchone() == (8,)
    for item in r.list_pending_dispatches():
        r.delete_dispatch(item.dispatch_id)
    assert r.enqueue_dispatch(draft('empty')).seq_no == 9


def test_four_route_decisions_exclusive_resume_claim_and_key_order(stores):
    r, s = stores(), stores()
    def pick(repo, active=None):
        return repo.claim_routing_dispatch(updated_at='now', active_dispatch_id=active)
    q = r.enqueue_dispatch(draft('q'))
    busy = r.enqueue_dispatch(draft('plain', 'routing'))
    assert pick(r) == (None, False)
    def add_answer(key):
        item = r.enqueue_dispatch(draft(key, 'routing', clarification_response={'answer': 'yes'}))
        assert r.save_dispatch(replace(item, seq_no=q.seq_no, sub_index=2))
    add_answer('b')
    add_answer('a')
    for blocker in ('waiting_clarification', 'routing_failed'):
        r.enqueue_dispatch(draft('block', blocker))
        assert pick(r) == (None, False)
        r.delete_dispatch('block')
    picked = race(lambda: pick(r), lambda: pick(s))
    claims = [(d.dispatch_id, publish) for d, publish in picked if d]
    assert claims == [('a', False)]  # same seq and sub_index: dispatch_id is the tie-breaker
    assert pick(s) == (None, False)
    r.delete_dispatch('a')
    assert pick(s, active='b') == (None, False)
    assert pick(r)[0].dispatch_id == 'b'
    r.delete_dispatch('b')
    assert pick(r) == (None, False)  # unrelated legacy routing blocks new queued
    r.delete_dispatch(busy.dispatch_id)
    picked = race(lambda: pick(r), lambda: pick(s))
    assert [(d.dispatch_id, publish) for d, publish in picked if d] == [('q', True)]
    assert r.get_dispatch('q').state == 'routing'


def test_true_three_state_target_heads_are_atomic_and_independent(stores):
    r, s = stores(), stores()
    for key in ('z', 'a'):
        d = r.enqueue_dispatch(draft(key, 'queued_send', target='A'))
        r.save_dispatch(replace(d, seq_no=1))
    r.enqueue_dispatch(draft('b', 'queued_send', target='B'))
    def claim(repo, target):
        return repo.claim_delivery_dispatch(target, updated_at='now')
    results = race(lambda: claim(r, 'A'), lambda: claim(s, 'A'))
    assert [d.dispatch_id for d in results if d] == ['a']
    assert claim(r, 'A') is None and claim(s, 'B').dispatch_id == 'b'
    first = r.get_dispatch('a')
    assert r.save_dispatch(replace(first, state='send_failed'), expected_state='sending')
    assert s.get_delivery_head('A').dispatch_id == 'a' and claim(s, 'A') is None
    r.delete_dispatch('a')
    assert claim(s, 'A').dispatch_id == 'z'


def test_restart_retains_answer_and_idempotency_and_releases_private_claim(stores):
    r = stores()
    res = r.enqueue_dispatch(draft('resume', 'routing', clarification_response={'answer': 2},
                                   router_session_state={'transcript': 1}))
    assert r.claim_routing_dispatch(updated_at='t') == (res, False)
    r.enqueue_dispatch(draft('plain', 'routing'))
    r.enqueue_dispatch(draft('ack-unknown', 'sending', target='A', client_msg_id='stable'))
    r.enqueue_dispatch(draft('waiting', 'waiting_clarification'))
    r.close()
    s = stores()
    rows = {x.dispatch_id: x for x in s.recover_pending_dispatches_on_startup('after')}
    assert rows['resume'] == res and rows['plain'].state == 'queued'
    assert rows['ack-unknown'].error_code == 'DELIVERY_UNCERTAIN' and rows['ack-unknown'].client_msg_id == 'stable'
    assert rows['waiting'].state == 'waiting_clarification'
    s.delete_dispatch('waiting')
    assert s.claim_routing_dispatch(updated_at='t2') == (res, False)


def test_atomic_durable_split_retries_once_and_no_resurrection(stores):
    r = stores(2)
    parent = r.enqueue_dispatch(draft('p', 'routing'))
    occupied = r.enqueue_dispatch(draft('o', 'sending', target='elsewhere'))
    first = replace(parent, state='queued_send', target_instance_id='A', client_msg_id='ca')
    extra = replace(first, dispatch_id='extra', target_instance_id='B', sub_index=1, client_msg_id='cb')
    pending = r.replace_dispatch_batch(first, (extra,))
    assert pending and not pending.children and pending.parent.error_code == DISPATCH_CAPACITY_CODE
    assert [x.dispatch_id for x in r.list_pending_dispatches()] == ['p', 'o']
    r.close()
    a, b = stores(2), stores(2)
    a.recover_pending_dispatches_on_startup('restart')
    with pytest.raises(DispatchCapacityError):
        a.retry_prepared_dispatch('p', updated_at='again')
    assert a.get_dispatch('p') == pending.parent and a.get_dispatch('extra') is None
    a.delete_dispatch(occupied.dispatch_id)
    results = race(lambda: a.retry_prepared_dispatch('p', updated_at='now'),
                   lambda: b.retry_prepared_dispatch('p', updated_at='now'))
    assert sum(result is not None for result in results) == 1
    assert [(d.seq_no, d.sub_index, d.client_msg_id) for d in a.list_pending_dispatches()] == [(1, 0, 'ca'), (1, 1, 'cb')]
    a.delete_dispatch('p'); a.delete_dispatch('extra')
    old = a.enqueue_dispatch(draft('cancel', 'routing'))
    a.delete_dispatch('cancel')
    late = replace(old, state='queued_send', target_instance_id='A')
    assert a.replace_dispatch_batch(late, ()) is None
    assert not a.save_dispatch(replace(old, state='routing_failed'), expected_state='routing')
    assert a.retry_prepared_dispatch('cancel', updated_at='late') is None and a.list_pending_dispatches() == []


def test_mid_batch_collision_rolls_back_rows_counters_and_observation(stores):
    r = stores(4)
    p = r.enqueue_dispatch(draft('p', 'routing'))
    r.enqueue_dispatch(draft('existing', 'queued_send', target='A'))
    head = replace(p, state='queued_send', target_instance_id='A')
    before = r.dispatch_queue_snapshot()
    with pytest.raises(ValueError, match='duplicate'):
        r.replace_dispatch_batch(head, (replace(head, dispatch_id='new', sub_index=1),
                                        replace(head, dispatch_id='existing', sub_index=2)))
    assert r.dispatch_queue_snapshot() == before and r.get_dispatch('p') == p
    assert r.get_dispatch('new') is None and len(r.list_pending_dispatches()) == 2


@pytest.mark.asyncio
async def test_real_rest_429_preserves_seq_attachment_snapshot_and_sse(tmp_path):
    config = LaspHubConfig(data_dir=str(tmp_path), max_pending_dispatches=1)
    store = sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path), config_accessor=lambda: config)
    settings = SqliteLaspHubSettingsRepository(lambda: str(tmp_path))
    class Comm:
        def __init__(self): self.published = []
        async def aensure_stream(self, _req): return None
        async def publish_message(self, req): self.published.append(req)
    comm = Comm()
    service = LaspHubService(settings_repository=settings, store_repository=store,
                             attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
                             communication_gateway=comm, config_accessor=lambda: config)
    await service.start()
    try:
        uploaded = await service.save_uploaded_attachment(kind='image', name='kept.png',
                                                           content_bytes=b'\x89PNG\r\n\x1a\n'+b'x'*32,
                                                           mime_type='image/png')
        store.enqueue_dispatch(draft('occupy'))
        before_rows = [d.to_dict() for d in store.list_pending_dispatches()]
        before_seq = store._state_conn.execute('select last_seq_no from lasp_dispatch_cursor').fetchone()[0]
        before_snapshot = service.dispatch_queue_snapshot()
        before_sse = list(comm.published)
        before_attachment_file = (tmp_path/'attachments'/uploaded.rel_path).is_file()
        assert before_attachment_file
        app = FastAPI()
        app.include_router(create_lasp_hub_router(LaspHubGatewayImpl(service)))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            response = await client.post('/messages', json={'content':'must reject','attachment_ids':[uploaded.attachment_id]})
        assert response.status_code == 429
        assert response.json()['detail']['error_code'] == 'DISPATCH_QUEUE_FULL'
        after_rows = [d.to_dict() for d in store.list_pending_dispatches()]
        after_seq = store._state_conn.execute('select last_seq_no from lasp_dispatch_cursor').fetchone()[0]
        after_snapshot = service.dispatch_queue_snapshot()
        after_sse = list(comm.published)
        loaded = await service.read_attachment_content(uploaded.attachment_id, require_token=False)
        after_attachment_file = (tmp_path/'attachments'/uploaded.rel_path).is_file()
        assert after_rows == before_rows
        assert after_seq == before_seq
        assert after_snapshot == before_snapshot
        assert after_sse == before_sse
        assert loaded is not None and loaded[0].attachment_id == uploaded.attachment_id
        assert after_attachment_file == before_attachment_file
        print('HUB REST 429 OBSERVATION', {'http_status':response.status_code,
              'error_code':response.json()['detail']['error_code'],
              'before':{'dispatch_ids':[d['dispatch_id'] for d in before_rows],'seq_cursor':before_seq,
                        'queue_metrics':before_snapshot,'attachment_record_id':uploaded.attachment_id,
                        'attachment_file':before_attachment_file,'sse_count':len(before_sse)},
              'after':{'dispatch_ids':[d['dispatch_id'] for d in after_rows],'seq_cursor':after_seq,
                       'queue_metrics':after_snapshot,'attachment_record_id':loaded[0].attachment_id,
                       'attachment_file':after_attachment_file,'sse_count':len(after_sse)}})
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_online_target_dispatch_cost_is_invariant_to_offline_backlog(tmp_path):
    observations = []
    for backlog in (0, 1000):
        root = tmp_path / str(backlog)
        root.mkdir()
        config = LaspHubConfig(data_dir=str(root), max_pending_dispatches=1024)
        store = sql.SqliteLaspHubStoreRepository(lambda: str(root), config_accessor=lambda: config)
        settings = SqliteLaspHubSettingsRepository(lambda: str(root))
        class Comm:
            async def aensure_stream(self, _req): return None
            async def publish_message(self, _req): return None
        service = LaspHubService(settings_repository=settings, store_repository=store,
                                 attachment_storage=LaspHubAttachmentStorage(lambda: str(root)),
                                 communication_gateway=Comm(), config_accessor=lambda: config)
        await service.start()
        store.upsert_client(RegisteredLaspClient('online-client','spread-ai',online=True))
        store.upsert_client(RegisteredLaspClient('offline-client','spread-ai',online=False))
        store.upsert_instance(ManagedLaspInstance('online','online-client','spread-ai','agent','Agent','C:/online',state='waiting_input'))
        store.upsert_instance(ManagedLaspInstance('offline','offline-client','spread-ai','agent','Agent','C:/offline',state='disconnected'))
        if backlog:
            conn=store._state_conn
            conn.execute('BEGIN IMMEDIATE')
            for i in range(backlog):
                sql._upsert_dispatch_tx(conn, draft(f'offline-{i:04d}','queued_send',target='offline',
                                                     client_msg_id=f'offline-msg-{i:04d}'))
            conn.commit()
        delivered = asyncio.Event()
        sent=[]
        async def inject(instance_id, content, **_kwargs):
            sent.append((instance_id, content))
            delivered.set()
        service.inject_user_message = inject
        ensure = service._ensure_target_delivery_running
        service._ensure_target_delivery_running = lambda _iid: None
        conn=store._state_conn
        steps=0
        def progress():
            nonlocal steps
            steps += 1
            return 0
        conn.set_progress_handler(progress, 1)
        started=time.perf_counter()
        try:
            result=await service.submit_composer_message(content='live request',target_instance_id='online')
        finally:
            elapsed_ms=(time.perf_counter()-started)*1000
            conn.set_progress_handler(None,0)
        after_enqueue=store.get_dispatch(result['dispatch']['dispatch_id'])
        assert after_enqueue is not None and after_enqueue.state=='queued_send'
        service._ensure_target_delivery_running=ensure
        started=time.perf_counter()
        ensure('online')
        await asyncio.wait_for(delivered.wait(),timeout=3)
        delivery_ms=(time.perf_counter()-started)*1000
        assert sent==[('online','live request')]
        measurements={'offline_backlog':backlog,'admission_elapsed_ms':round(elapsed_ms,3),
                      'admission_sql_vm_steps':steps,'head_to_inject_elapsed_ms':round(delivery_ms,3)}
        observations.append(measurements)
        print('HUB SERVICE OBSERVATION', measurements)
        for _ in range(200):
            if store.get_dispatch(result['dispatch']['dispatch_id']) is None: break
            await asyncio.sleep(.005)
        assert store.get_dispatch(result['dispatch']['dispatch_id']) is None
        assert len(store.list_pending_dispatches()) == backlog
        for _ in range(200):
            if not service._target_delivery_tasks: break
            await asyncio.sleep(.005)
        assert not service._target_delivery_tasks
        await service.close()
    assert [o['offline_backlog'] for o in observations]==[0,1000]
    assert abs(observations[0]['admission_sql_vm_steps'] - observations[1]['admission_sql_vm_steps']) <= 32


@pytest.mark.asyncio
async def test_service_cold_split_retry_applies_once_without_replaying_router(tmp_path):
    config = LaspHubConfig(data_dir=str(tmp_path), max_pending_dispatches=2)
    class Router:
        def __init__(self): self.calls=0
        async def run_turn(self, **_kwargs):
            self.calls += 1
            return RouterTurnResult(reply_text='done', bound_targets=(
                BoundMessageTarget('target-a','verbatim','A'),
                BoundMessageTarget('target-b','adjusted','B'),
            ))
    router=Router()
    def make_store():
        return sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path), config_accessor=lambda: config)
    def make_service(store, comm):
        service=LaspHubService(settings_repository=SqliteLaspHubSettingsRepository(lambda: str(tmp_path)),
                               store_repository=store,
                               attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
                               communication_gateway=comm, router_runner=router,
                               config_accessor=lambda: config)
        service._ensure_target_delivery_running=lambda _iid: None
        return service
    class Comm:
        def __init__(self): self.published=[]
        async def aensure_stream(self, _req): return None
        async def publish_message(self, req): self.published.append(req)
    store=make_store(); comm=Comm(); service=make_service(store,comm)
    await service.start()
    store.enqueue_dispatch(draft('occupied','queued_send',target='offline'))
    initial=(await service.submit_composer_message(content='split this'))['dispatch']
    for _ in range(400):
        parent=store.get_dispatch(initial['dispatch_id'])
        if parent is not None and parent.state=='routing_failed': break
        await asyncio.sleep(.005)
    assert parent.error_code == DISPATCH_CAPACITY_CODE and '原有计划' in parent.error_message
    assert store.get_dispatch('disp-never-created') is None
    assert len(store.list_pending_dispatches())==2 and router.calls==1
    await service.close()  # seal a full process boundary while the plan is durable
    restarted=make_store(); comm2=Comm(); service2=make_service(restarted,comm2)
    await service2.start()
    before_retry_events=list(comm2.published)
    app=FastAPI()
    app.include_router(create_lasp_hub_router(LaspHubGatewayImpl(service2)))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
        full=await client.post(f"/dispatches/{initial['dispatch_id']}/retry")
    assert full.status_code==429 and full.json()['detail']['error_code']==DISPATCH_CAPACITY_CODE
    assert comm2.published==before_retry_events and restarted.get_dispatch(initial['dispatch_id'])==parent
    restarted.delete_dispatch('occupied')
    results=await asyncio.gather(service2.retry_dispatch(initial['dispatch_id']),
                                 service2.retry_dispatch(initial['dispatch_id']),return_exceptions=True)
    assert sum(isinstance(item,dict) for item in results)==1
    assert sum(isinstance(item,Exception) for item in results)==1
    children=[item for item in restarted.list_pending_dispatches() if item.dispatch_id!= 'occupied']
    assert len(children)==2 and sorted(item.sub_index for item in children)==[0,1]
    assert all(item.state=='queued_send' and item.seq_no==initial['seq_no'] for item in children)
    assert router.calls==1
    assert sum(evt.message_type=='lasp.dispatch.batch_synced' for evt in comm2.published)==1
    assert sum(evt.message_type=='lasp.system_error.cleared' for evt in comm2.published)==1
    assert service2.dispatch_queue_snapshot()['depth']==2
    await service2.close()


@pytest.mark.asyncio
async def test_service_cancel_during_router_work_never_resurrects_late_result(tmp_path):
    config=LaspHubConfig(data_dir=str(tmp_path),max_pending_dispatches=4)
    entered=asyncio.Event(); release=asyncio.Event()
    class LateRouter:
        calls=0
        async def run_turn(self, **_kwargs):
            self.calls+=1
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()  # simulate an already-issued external result arriving late
            return RouterTurnResult(reply_text='late',bound_targets=(
                BoundMessageTarget('must-not-exist','verbatim','late result'),
            ))
    router=LateRouter()
    store=sql.SqliteLaspHubStoreRepository(lambda:str(tmp_path),config_accessor=lambda:config)
    class Comm:
        def __init__(self): self.published=[]
        async def aensure_stream(self,_req): return None
        async def publish_message(self,req): self.published.append(req)
    comm=Comm()
    service=LaspHubService(settings_repository=SqliteLaspHubSettingsRepository(lambda:str(tmp_path)),
                           store_repository=store,
                           attachment_storage=LaspHubAttachmentStorage(lambda:str(tmp_path)),
                           communication_gateway=comm,router_runner=router,config_accessor=lambda:config)
    service._ensure_target_delivery_running=lambda _iid: None
    await service.start()
    try:
        submitted=await service.submit_composer_message(content='will cancel')
        did=submitted['dispatch']['dispatch_id']
        await asyncio.wait_for(entered.wait(),timeout=3)
        assert store.get_dispatch(did).state=='routing'
        await service.cancel_dispatch(did)
        assert store.get_dispatch(did) is None
        before_batch=sum(evt.message_type=='lasp.dispatch.batch_synced' for evt in comm.published)
        release.set()
        for _ in range(300):
            if service._active_routing_turn_task is None and not store.list_pending_dispatches(): break
            await asyncio.sleep(.005)
        assert store.list_pending_dispatches()==[]
        assert store.get_dispatch(did) is None
        assert sum(evt.message_type=='lasp.dispatch.batch_synced' for evt in comm.published)==before_batch==0
        assert sum(evt.message_type=='lasp.dispatch.removed' for evt in comm.published)==1
        assert router.calls==1
    finally:
        release.set()
        await service.close()


@pytest.mark.asyncio
async def test_slow_route_notice_does_not_hold_delivery_or_reorder_cancel(tmp_path):
    from agent_runtime.lasp_hub.lasp_hub_factory import LaspHubFactory
    from agent_runtime.sqlite_engine.sqlite_engine_factory import SqliteEngineFactory

    entered, release, injected, deleted = (asyncio.Event() for _ in range(4))
    completed = []
    router_calls = []

    class Gateway:
        async def aensure_stream(self, _req): pass

        async def publish_message(self, req):
            did = req.payload.get('dispatch_id') or req.payload.get('dispatch', {}).get('dispatch_id')
            state = req.payload.get('dispatch', {}).get('state')
            if state == 'routing':
                entered.set()
                await release.wait()
            completed.append((did, req.message_type, state))

    class Runner:
        async def run_turn(self, **_kwargs):
            router_calls.append('late')
            return RouterTurnResult(reply_text='done')

    engine = SqliteEngineFactory.create()
    cfg = LaspHubConfig(data_dir=str(tmp_path), max_pending_dispatches=4)
    service = LaspHubFactory.create_service(sqlite_engine=engine, data_dir_accessor=lambda: str(tmp_path),
                                            config_accessor=lambda: cfg, communication_gateway=Gateway())
    service._router_runner = Runner()
    store = service._store_repository
    db_call = service._db_call

    async def observed_db(fn, *, operation):
        result = await db_call(fn, operation=operation)
        if operation == 'cancel_dispatch.delete':
            deleted.set()
        return result

    async def inject(**kwargs):
        assert kwargs['instance_id'] == 'B'
        injected.set()

    service._db_call = observed_db
    service.inject_user_message = inject
    pending = []
    try:
        await service.start()
        await asyncio.to_thread(store.enqueue_dispatch, draft('B.1', 'queued_send', target='B'))
        submitted = await service.submit_composer_message(content='route A')
        aid = submitted['dispatch']['dispatch_id']
        await asyncio.wait_for(entered.wait(), 3)
        assert store._state_bridge.is_available() and store._state_conn is None
        assert (await asyncio.to_thread(store.get_dispatch, aid)).state == 'routing'
        c = await asyncio.to_thread(store.enqueue_dispatch, draft('C.1', 'send_failed', target='C'))
        assert c.seq_no == 3
        b = asyncio.create_task(service._deliver_target_loop('B'))
        pending.append(b)
        await asyncio.wait_for(injected.wait(), 2)  # the release gate is still CLOSED
        await asyncio.wait_for(b, 2)
        assert await asyncio.to_thread(store.get_dispatch, 'B.1') is None
        cancel = asyncio.create_task(service.cancel_dispatch(aid))
        pending.append(cancel)
        await asyncio.wait_for(deleted.wait(), 2)
        assert not cancel.done() and not any(d == aid and t.endswith('removed') for d, t, _ in completed)
        assert not release.is_set()
        print('COLD gate closed: unrelated SQL seq=3; B injected/removed; A delete committed, removal ordered')
        release.set()
        await asyncio.wait_for(cancel, 2)
        assert [(t, s) for d, t, s in completed if d == aid] == [
            ('lasp.dispatch.created', 'queued'), ('lasp.dispatch.updated', 'routing'),
            ('lasp.dispatch.removed', None), ('lasp.system_error.cleared', None),
        ]
        assert not router_calls and await asyncio.to_thread(store.get_dispatch, aid) is None
    finally:
        release.set()
        if pending: await asyncio.gather(*pending, return_exceptions=True)
        await service.close()
        await engine.aclose()


def _notice_test_hub(root, publish, capacity=8):
    cfg = LaspHubConfig(data_dir=str(root), max_pending_dispatches=capacity)

    class Gateway:
        async def aensure_stream(self, _req): pass

        async def publish_message(self, req):
            await publish(req)

    store = sql.SqliteLaspHubStoreRepository(lambda: str(root), config_accessor=lambda: cfg)
    service = LaspHubService(settings_repository=SqliteLaspHubSettingsRepository(lambda: str(root)),
                             store_repository=store, attachment_storage=LaspHubAttachmentStorage(lambda: str(root)),
                             communication_gateway=Gateway(), config_accessor=lambda: cfg)
    return service, store


@pytest.mark.asyncio
async def test_accepted_split_notice_failure_and_cancelled_retry_cannot_replay_or_overtake(tmp_path, caplog):
    entered, release, deleted, cleared = (asyncio.Event() for _ in range(4))
    accepted = []
    wakes = []

    async def publish(req):
        did = req.payload.get('primary_id') or req.payload.get('dispatch_id')
        accepted.append((req.message_type, did))  # accepted before acknowledgement failure
        if req.message_type == 'lasp.dispatch.batch_synced':
            assert [d['dispatch_id'] for d in req.payload['dispatches']] == ['p', 'child']
            entered.set()
            await release.wait()
            raise OSError('do-not-log-private-payload')
        if (req.message_type, did) == ('lasp.system_error.cleared', 'child'):
            cleared.set()

    service, store = _notice_test_hub(tmp_path, publish, capacity=2)
    service._ensure_target_delivery_running = wakes.append
    service._ensure_routing_worker_started = lambda: None
    db = service._db_call

    async def observed_db(fn, *, operation):
        result = await db(fn, operation=operation)
        if operation == 'cancel_dispatch.delete': deleted.set()
        return result

    service._db_call = observed_db
    tasks = []
    try:
        store.enqueue_dispatch(draft('fill', 'queued_send', target='offline'))
        parent = store.enqueue_dispatch(draft('p', 'routing'))
        first = replace(parent, state='queued_send', target_instance_id='T1')
        child = replace(first, dispatch_id='child', sub_index=1, target_instance_id='T2')
        assert not store.replace_dispatch_batch(first, [child]).children
        with pytest.raises(LaspRpcError) as full:
            await service.retry_dispatch('p')
        assert full.value.error_code == DISPATCH_CAPACITY_CODE and not accepted
        store.delete_dispatch('fill')
        retry = asyncio.create_task(service.retry_dispatch('p'))
        tasks.append(retry)
        await asyncio.wait_for(entered.wait(), 2)
        with pytest.raises(ValueError):
            await asyncio.wait_for(service.retry_dispatch('p'), 2)
        retry.cancel()
        with pytest.raises(asyncio.CancelledError): await retry
        cancel = asyncio.create_task(service.cancel_dispatch('child'))
        tasks.append(cancel)
        await asyncio.wait_for(deleted.wait(), 2)
        assert not cancel.done() and store.get_dispatch('child') is None
        assert accepted == [('lasp.dispatch.batch_synced', 'p')]
        release.set()
        await asyncio.wait_for(cleared.wait(), 2)
        await cancel
        assert accepted == [('lasp.dispatch.batch_synced', 'p'), ('lasp.system_error.cleared', 'p'),
                            ('lasp.dispatch.removed', 'child'), ('lasp.system_error.cleared', 'child')]
        assert wakes.count('T1') == 1 and store.get_dispatch('p').state == 'queued_send'
        assert 'unconfirmed: type=lasp.dispatch.batch_synced key=p' in caplog.text
        assert 'do-not-log-private-payload' not in caplog.text
        print('split: full retry=0 events; after-accept exception/HTTP cancel: batch attempts=1, parent clear=1, child remove/clear ordered')
    finally:
        release.set()
        if tasks: await asyncio.gather(*tasks, return_exceptions=True)
        await service.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('drain', [True, False], ids=['graceful', 'deadline'])
async def test_close_drains_owned_notifications_or_reports_unconfirmed_and_unstarted(tmp_path, monkeypatch, caplog, drain):
    from agent_runtime.lasp_hub import lasp_hub_service as module

    entered, release, exited = (asyncio.Event() for _ in range(3))
    accepted = []

    async def publish(req):
        accepted.append(req.message_type)
        if req.message_type == 'lasp.dispatch.updated':
            entered.set()
            try:
                await release.wait()
            finally:
                exited.set()

    monkeypatch.setattr(module, '_DISPATCH_CLOSE_GRACE', 2.0 if drain else 0.05)
    service, store = _notice_test_hub(tmp_path, publish)
    store.enqueue_dispatch(draft('failed', 'send_failed', target='A'))
    req = asyncio.create_task(service.retry_dispatch('failed'))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        req.cancel()
        with pytest.raises(asyncio.CancelledError): await req
        assert store.get_dispatch('failed').state == 'queued_send'
        closer = asyncio.create_task(service.close())
        await asyncio.sleep(0)  # close sets the deadline before its first suspension
        assert service._closed and not closer.done()
        if drain: release.set()
        await asyncio.wait_for(closer, 2)
        assert exited.is_set() and not service._change_jobs and not service._notice_tails and not service._notice_deadlines
        assert accepted == (['lasp.dispatch.updated', 'lasp.system_error.cleared'] if drain else ['lasp.dispatch.updated'])
        if not drain:
            assert 'unconfirmed: type=lasp.dispatch.updated key=failed cause=TimeoutError' in caplog.text
            assert 'not_started: type=lasp.system_error.cleared key=failed reason=shutdown_deadline' in caplog.text
        reopened = sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path))
        try: assert reopened.get_dispatch('failed').state == 'queued_send'
        finally: reopened.close()
        print('close drain=', drain, 'attempts=', accepted, 'live_jobs=0, durable=queued_send')
    finally:
        release.set()
        await asyncio.gather(req, return_exceptions=True)
        if not service._closed: await service.close()


@pytest.mark.asyncio
async def test_saturated_notice_owners_backpressure_before_creation_no_lost_admitted_events(tmp_path, monkeypatch):
    from agent_runtime.lasp_hub import lasp_hub_service as module

    monkeypatch.setattr(module, '_MAX_DISPATCH_CHANGES', 3)
    full, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def publish(req):
        calls.append(req.payload['dispatch']['dispatch_id'])
        if len(calls) == 3: full.set()
        await release.wait()

    service, store = _notice_test_hub(tmp_path, publish)
    service._ensure_target_delivery_running = lambda _target: None
    jobs = []
    try:
        def submit(i):
            return asyncio.create_task(service._enqueue_composer_dispatch(draft(str(i), 'queued_send', target='A')))
        jobs.extend(submit(i) for i in range(3))
        await asyncio.wait_for(full.wait(), 2)
        jobs.extend(submit(i) for i in range(3, 6))
        await asyncio.sleep(0)
        assert len(service._change_jobs) == len(service._notice_tails) == 3
        assert store.dispatch_queue_snapshot().to_dict()['depth'] == 3
        jobs[3].cancel()  # unadmitted: no DB write or socket event
        jobs[0].cancel()  # admitted: takes ownership to completion
        release.set()
        result = await asyncio.wait_for(asyncio.gather(*jobs, return_exceptions=True), 2)
        assert sum(isinstance(r, asyncio.CancelledError) for r in result) == 2
        assert sorted(calls) == ['0', '1', '2', '4', '5']
        assert [d.dispatch_id for d in store.list_pending_dispatches()] == ['0', '1', '2', '4', '5']
        assert not service._notice_tails and not service._change_jobs
        print('saturation: owners=3; next callers wait before commit; pre-admission cancellation writes=0; committed attempts=5')
    finally:
        release.set()
        await asyncio.gather(*jobs, return_exceptions=True)
        await service.close()


@pytest.mark.asyncio
async def test_acked_message_notice_survives_cancel_without_duplicate_bubble_or_rpc(tmp_path):
    entered, release, done = (asyncio.Event() for _ in range(3))
    accepted, rpc = [], []

    async def publish(req):
        accepted.append(req.message_type)
        if req.message_type == 'lasp.message.appended':
            entered.set()
            await release.wait()
        if req.message_type == 'lasp.interaction.resolved': done.set()

    service, store = _notice_test_hub(tmp_path, publish)
    inst = ManagedLaspInstance('A', 'c', 'spread-ai', 'agent', 'agent', 'C:/workspace', state='waiting_input')
    store.upsert_instance(inst)
    from types import SimpleNamespace
    service._sessions['c'] = SimpleNamespace(origin_base_url='http://test')

    async def send(client_id, payload, **_kwargs): rpc.append((client_id, payload['client_msg_id']))
    service._send_rpc = send
    req = asyncio.create_task(service.inject_user_message(instance_id='A', content='example', client_msg_id='m',
                                                          interaction_id='i', nickname='updated'))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        req.cancel()
        with pytest.raises(asyncio.CancelledError): await req
        release.set()
        await asyncio.wait_for(done.wait(), 2)
        assert accepted == ['lasp.instance.updated', 'lasp.message.appended', 'lasp.interaction.resolved']
        assert rpc == [('c', 'm')]
        assert [m.entry_id for m in store.list_active_group_messages()] == ['hub-user:m']
        print('ACK: caller canceled during message SSE; RPC=1, stored bubble=1, message attempt=1, interaction=1')
    finally:
        release.set()
        service._sessions.clear()
        await service.close()


def _vm_steps(conn, fn):
    count = 0

    def step():
        nonlocal count
        count += 1
        return 0

    conn.set_progress_handler(step, 1)
    try:
        result = fn()
    finally:
        conn.set_progress_handler(None, 0)
    return count, result


def test_index_plans_and_vm_steps_bound_the_examined_work(tmp_path, monkeypatch):
    # A query returning one row can still read every earlier routing/target candidate.
    queries = {
        'block': (sql._ROUTE_BLOCKED, ()), 'active': (sql._ROUTE_ACTIVE, ()),
        'resume': (sql._ROUTE_RESUME, ('skip', 'skip')), 'inflight': (sql._ROUTE_INFLIGHT, ()),
        'queued': (sql._ROUTE_QUEUED, ()), 'target': (sql._TARGET_HEAD, ('rare',)),
        'tally': (sql._TALLY, ()), 'heads': (sql._DISPATCH_STATS, ()),
        'bad_resume': (sql._ROUTE_RESUME.replace('INDEXED BY idx_lasp_dispatch_resume_k', 'NOT INDEXED'),
                       ('skip', 'skip')),
        'bad_target': (sql._TARGET_HEAD.replace(f'FROM {sql._PENDING} ', f'FROM {sql._PENDING} NOT INDEXED '),
                       ('rare',)),
    }
    measurements = {}
    for n in (10, 100, 1000):
        root = tmp_path / str(n)
        r = sql.SqliteLaspHubStoreRepository(lambda: str(root), config_accessor=lambda: LaspHubConfig(max_pending_dispatches=3000))
        try:
            r.recover_pending_dispatches_on_startup('init')
            conn = r._state_conn  # instrument the actual connection used for the complete admissions/claims
            conn.execute('BEGIN IMMEDIATE')
            for i in range(n-3):
                noise = draft(f'r{i}', 'routing') if i%2 == 0 else draft(f's{i}', 'queued_send', target='common')
                sql._upsert_dispatch_tx(conn, replace(noise, seq_no=i))
            for d in [draft('res', 'routing', clarification_response={'answer': 1}),
                      draft('target', 'queued_send', target='rare'), draft('queued')]:
                sql._upsert_dispatch_tx(conn, replace(d, seq_no=n+1))
            conn.commit()
            assert conn.execute('SELECT COUNT(*) FROM lasp_pending_dispatches').fetchone() == (n,)
            row = measurements[n] = {}
            for name, (query, params) in queries.items():
                eqp = [e[3] for e in conn.execute('EXPLAIN QUERY PLAN ' + query, params)]
                row[name], result = _vm_steps(conn, lambda: conn.execute(query, params).fetchall())
                if name == 'resume':
                    assert result == [('res',)]
                if name == 'target':
                    assert result == [('target', 'queued_send')]
                if n == 1000:
                    print(f'F3 EQP {name}: {eqp}')
                if name not in ('bad_resume', 'bad_target'):
                    assert not any('TEMP B-TREE' in text for text in eqp)
            row['claim_resume'], (res, published) = _vm_steps(conn, lambda: r.claim_routing_dispatch(updated_at='t'))
            assert res.dispatch_id == 'res' and not published
            row['claim_target'], delivered = _vm_steps(conn, lambda: r.claim_delivery_dispatch('rare', updated_at='t'))
            assert delivered.dispatch_id == 'target'
            row['enqueue'], new = _vm_steps(conn, lambda: r.enqueue_dispatch(draft('enqueued')))
            assert new.seq_no == n+2
            r.delete_dispatch('res')
            conn.execute("UPDATE lasp_pending_dispatches SET state='queued' WHERE state='routing'")
            conn.commit()  # fixture preparation outside measured claim
            row['claim_queued'], (first, published) = _vm_steps(conn, lambda: r.claim_routing_dispatch(updated_at='t'))
            assert first.dispatch_id == 'r0' and published
            with monkeypatch.context() as guards:
                def forbidden(*_a, **_kw):
                    raise AssertionError('sampler touched filesystem or DB')
                for attr in ('_query_state_rows', '_write_state', '_root_dir', '_list_shards'):
                    guards.setattr(r, attr, forbidden)
                row['sample'], sample = _vm_steps(conn, lambda: r.dispatch_queue_snapshot().to_dict())
                assert sample['depth'] == n and row['sample'] == 0
        finally:
            r.close()
    print('F3 VM steps by N:', measurements)
    for name in measurements[10]:
        values = [measurements[n][name] for n in (10, 100, 1000)]
        if name.startswith('bad_'):
            assert values[2] > values[0]*20, (name, values)
        else:
            assert max(values) <= min(values) + 64, (name, values)


@pytest.mark.asyncio
async def test_slow_session_realtime_sse_does_not_block_other_session_ws_ack_or_delivery(tmp_path):
    sse_a_entered, sse_a_release, deliver_b_done = (asyncio.Event() for _ in range(3))

    class Gateway:
        async def aensure_stream(self, _req):
            pass

        async def publish_message(self, req):
            msg_obj = req.payload.get("message") or {}
            inst_obj = req.payload.get("instance") or {}
            if req.message_type == "lasp.message.appended" and msg_obj.get("instance_id") == "A":
                sse_a_entered.set()
                await sse_a_release.wait()
            elif req.message_type == "lasp.instance.updated" and inst_obj.get("instance_id") == "A":
                sse_a_entered.set()
                await sse_a_release.wait()

    store = sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path))
    service = LaspHubService(
        settings_repository=SqliteLaspHubSettingsRepository(lambda: str(tmp_path)),
        store_repository=store,
        attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
        communication_gateway=Gateway(),
    )
    inst_a = ManagedLaspInstance("A", "cli-1", "spread-ai", "coder", "Coder", "C:/ws-a", state="waiting_input")
    inst_b = ManagedLaspInstance("B", "cli-1", "spread-ai", "coder", "Coder", "C:/ws-b", state="waiting_input")
    store.upsert_instance(inst_a)
    store.upsert_instance(inst_b)
    store.enqueue_dispatch(draft("disp-b", "queued_send", target="B"))

    class FakeWebSocket:
        def __init__(self):
            self.headers = {}
            self.client = type("Client", (), {"host": "127.0.0.1"})()
            self.url = type("Url", (), {"scheme": "ws"})()
            self.inbound: asyncio.Queue[str] = asyncio.Queue()
            self.sent: list[dict] = []

        async def accept(self):
            pass

        async def close(self, code=1000, reason=""):
            from fastapi import WebSocketDisconnect
            await self.inbound.put("")
            raise WebSocketDisconnect(code=code)

        async def receive_text(self):
            text = await self.inbound.get()
            if text == "":
                from fastapi import WebSocketDisconnect
                raise WebSocketDisconnect(code=1000)
            return text

        async def send_text(self, text: str):
            frame = json.loads(text)
            self.sent.append(frame)
            if frame.get("type") == "message.inject_user":
                # Client immediately ACKs Session B over the same WebSocket!
                await self.inbound.put(json.dumps({
                    "type": "message.inject_ack",
                    "request_id": frame["request_id"],
                    "success": True,
                }))
                deliver_b_done.set()

    ws = FakeWebSocket()
    await service.start()
    try:
        # Enqueue client.register with both instances A and B; register will emit lasp.instance.updated for A (stalled)
        await ws.inbound.put(json.dumps({
            "type": "client.register",
            "request_id": "reg-1",
            "protocol_version": "0.1",
            "client_id": "cli-1",
            "client_type": "spread-ai",
            "capabilities": {},
            "agents": [],
            "instances": [
                {"instance_id": "A", "epoch": 1, "state": "waiting_input"},
                {"instance_id": "B", "epoch": 1, "state": "waiting_input"},
            ],
        }))
        ws_task = asyncio.create_task(service.handle_ws_connection(ws))
        await asyncio.wait_for(sse_a_entered.wait(), 2)
        # Session B must complete its delivery while Session A's register SSE is still blocked!
        await asyncio.wait_for(deliver_b_done.wait(), 2)
        for _ in range(100):
            if store.get_dispatch("disp-b") is None:
                break
            await asyncio.sleep(0.01)
        assert store.get_dispatch("disp-b") is None

        # Now release register SSE and test stalled conversation.event SSE on Session A vs second Session B dispatch
        sse_a_release.set()
        await asyncio.sleep(0.05)
        sse_a_entered.clear()
        sse_a_release.clear()
        deliver_b_done.clear()

        store.enqueue_dispatch(draft("disp-b2", "queued_send", target="B"))
        await ws.inbound.put(json.dumps({
            "type": "conversation.event",
            "instance_id": "A",
            "epoch": 1,
            "seq": 1,
            "payload": {"kind": "assistant_message", "content": "slow sse from A"},
        }))
        await asyncio.wait_for(sse_a_entered.wait(), 2)
        service._ensure_target_delivery_running("B")
        await asyncio.wait_for(deliver_b_done.wait(), 2)
        for _ in range(100):
            if store.get_dispatch("disp-b2") is None:
                break
            await asyncio.sleep(0.01)
        assert store.get_dispatch("disp-b2") is None

        sse_a_release.set()
        await ws.inbound.put("")
        await asyncio.wait_for(ws_task, 2)
    finally:
        sse_a_release.set()
        await service.close()


@pytest.mark.asyncio
async def test_slow_finish_route_sse_does_not_block_next_session_routing_and_indexed_delete(tmp_path):
    finish_a_entered, finish_a_release, b_routed = (asyncio.Event() for _ in range(3))

    class Gateway:
        async def aensure_stream(self, _req):
            pass

        async def publish_message(self, req):
            if req.message_type == "lasp.dispatch.batch_synced":
                if any(d.get("target_instance_id") == "A" for d in req.payload.get("dispatches", [])):
                    finish_a_entered.set()
                    await finish_a_release.wait()

    class Runner:
        async def run_turn(self, *, user_content, **_kwargs):
            if "B" in user_content:
                b_routed.set()
                return RouterTurnResult(
                    reply_text="ok",
                    bound_targets=(BoundMessageTarget(instance_id="B", bind_type="verbatim", resolved_content=user_content),),
                )
            return RouterTurnResult(
                reply_text="ok",
                bound_targets=(BoundMessageTarget(instance_id="A", bind_type="verbatim", resolved_content=user_content),),
            )

    store = sql.SqliteLaspHubStoreRepository(lambda: str(tmp_path))
    service = LaspHubService(
        settings_repository=SqliteLaspHubSettingsRepository(lambda: str(tmp_path)),
        store_repository=store,
        attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
        communication_gateway=Gateway(),
        router_runner=Runner(),
    )
    store.upsert_instance(ManagedLaspInstance("A", "cli-1", "spread-ai", "coder", "Coder", "C:/a", state="waiting_input"))
    store.upsert_instance(ManagedLaspInstance("B", "cli-1", "spread-ai", "coder", "Coder", "C:/b", state="waiting_input"))
    # Also ensure delivery workers don't fail without live client
    service._ensure_target_delivery_running = lambda _target: None

    await service.start()
    try:
        store.enqueue_dispatch(draft("route-a", "queued", raw_content="for A"))
        store.enqueue_dispatch(draft("route-b", "queued", raw_content="for B"))
        service._routing_wakeup.set()
        await asyncio.wait_for(finish_a_entered.wait(), 2)
        await asyncio.wait_for(b_routed.wait(), 2)
        for _ in range(100):
            rb = store.get_dispatch("route-b")
            if rb is not None and rb.state == "queued_send":
                break
            await asyncio.sleep(0.01)
        assert store.get_dispatch("route-b").state == "queued_send"

        # Indexed purge deletes only matching target_instance_id dispatches without touching other targets
        deleted = store.delete_bound_dispatches_for_instance("A")
        assert [d.dispatch_id for d in deleted] == ["route-a"]
        eqp = [
            row[3]
            for row in store._state_conn.execute(
                f"EXPLAIN QUERY PLAN SELECT {sql._DISPATCH_COLUMNS} FROM {sql._PENDING} "
                f"WHERE target_instance_id = ? AND state IN {sql._SEND_STATES} ORDER BY {sql._K}",
                ("B",),
            ).fetchall()
        ]
        assert any("idx_lasp_dispatch_target_k" in line for line in eqp), eqp
        assert not any("SCAN" in line for line in eqp), eqp
        assert store.get_dispatch("route-b") is not None
    finally:
        finish_a_release.set()
        await service.close()
