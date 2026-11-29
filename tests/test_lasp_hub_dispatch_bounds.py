"""F3: durable Hub dispatch admission, claims, replay and bounded SQL work."""
from __future__ import annotations

import asyncio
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
