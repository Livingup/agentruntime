"""Local archive load test. No HTTP server, Agents, credentials, or external storage.

    python scripts/benchmark_archive_concurrency.py --clients 1 100 128 --rounds 3 --faults --cutover

The unit of latency is one client workflow within a synchronized wave, measured
from release of the start gate to completion (including dispatch/queueing).
Only the three measured waves enter throughput; setup and invariants do not.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import logging
import math
import platform
import random
import sqlite3
import struct
import sys
import tempfile
import threading
import zlib
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from agent_runtime.file_io import FileIoFactory
from agent_runtime.file_resource.infrastructure import SqliteFileResourceArchiveRepository
from agent_runtime.file_resource.local_storage import LocalResourceStorage
from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
from agent_runtime.file_resource.service import FileResourceService
from agent_runtime.file_resource.south_gateway.object_storage.in_memory import InMemoryObjectStorageGateway
from agent_runtime.file_resource.upload_task_service import (
    FileResourceUploadTaskService, UploadCapacityError, UploadServiceClosedError,
 )
from agent_runtime.sqlite_engine import SqliteEngineFactory


def check(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def png(seed: int) -> bytes:
    """Valid deterministic 32×32 RGB PNGs; build outside the timed waves."""
    def chunk(tag, data):
        return struct.pack('>I', len(data)) + tag + data + struct.pack('>I', zlib.crc32(tag + data))
    rng = random.Random(seed)
    rows = b''.join(b'\x00' + rng.randbytes(32 * 3) for _ in range(32))
    return (b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', struct.pack('>IIBBBBB', 32, 32, 8, 2, 0, 0, 0))
            + chunk(b'IDAT', zlib.compress(rows)) + chunk(b'IEND', b''))


def percentiles(ms):
    ordered = sorted(ms)
    def p(q):
        return round(ordered[math.ceil(q * len(ordered)) - 1], 2) if ordered else None
    return {'samples': len(ordered), 'p50_ms': p(.50), 'p95_ms': p(.95), 'p99_ms': p(.99), 'max_ms': p(1.0)}


class Wave:
    def __init__(self):
        self.samples = []
        self.wall = 0.0

    async def run(self, n, operation):
        start = asyncio.Event()
        tasks = []

        async def client(i):
            await start.wait()
            value = await operation(i)
            self.samples.append((perf_counter() - released) * 1000)
            return value

        async with asyncio.TaskGroup() as tg:
            for i in range(n):
                tasks.append(tg.create_task(client(i)))
            await asyncio.sleep(0)
            released = perf_counter()
            start.set()
        self.wall += perf_counter() - released
        return [task.result() for task in tasks]

    def result(self):
        return {**percentiles(self.samples), 'flows_per_s': round(len(self.samples) / self.wall, 1),
                'measured_wall_s': round(self.wall, 4)}


class CountedStore(InMemoryObjectStorageGateway):
    def __init__(self):
        super().__init__('https://memory.invalid')  # Identifier only; never dereferenced.
        self.lock = threading.Lock()
        self.uploads = self.deletes = 0

    def upload_resource_content(self, *args, **kwargs):
        result = super().upload_resource_content(*args, **kwargs)
        with self.lock:
            self.uploads += 1
        return result

    def delete_resource_content(self, rid):
        super().delete_resource_content(rid)
        with self.lock:
            self.deletes += 1


async def run_case(root: Path, n: int, rounds: int, sharing: int) -> dict:
    engine = SqliteEngineFactory.create()
    file_io = FileIoFactory.create()
    store = CountedStore()
    repo = SqliteFileResourceArchiveRepository(root / 'archive', sqlite_engine=engine)
    service = FileResourceService(repo, LocalResourceStorage(str(root / 'preview'), file_io_service=file_io), store)
    groups = math.ceil(n / sharing)
    encoded = [base64.b64encode(png(g)).decode('ascii') for g in range(groups)]
    requests = [[Base64CreateRequest(data, 'image/png')] for data in encoded]
    waves = {key: Wave() for key in ('ingest_and_bind', 'metadata_and_preview', 'release_with_keeper')}
    lag, thread_counts = [], []
    loop = asyncio.get_running_loop()
    stop, outstanding = threading.Event(), threading.Event()
    stopped = asyncio.Event()

    def observe(sent):
        lag.append(1000 * (perf_counter() - sent))
        thread_counts.append(threading.active_count())
        outstanding.clear()

    def heartbeat():
        # On Python 3.11/Windows a 10 ms asyncio timer may fire early (15.625 ms clock).
        # Sample queue-to-dispatch latency, not the OS timer's sleep precision.
        try:
            while not stop.wait(.010):
                if not outstanding.is_set():
                    outstanding.set()
                    loop.call_soon_threadsafe(observe, perf_counter())
        finally:
            loop.call_soon_threadsafe(stopped.set)

    probe = None
    try:
        # Initialize schema/pools outside timing; warm parser and do not count its archive.
        warm = (await service.acreate_resources_from_base64_contents(
            [Base64CreateRequest(base64.b64encode(png(-9000)).decode('ascii'), 'image/png')]))[0]
        check(await service.arelease_unreferenced_resource_object_storage(warm.resource_id), 'warm-up eviction failed')
        await repo.adelete_archive(warm.resource_id)
        up0, del0 = store.uploads, store.deletes
        db = engine.get_database('file_resource')
        before = db.metrics_snapshot()
        probe = threading.Thread(target=heartbeat, name='archive-benchmark-probe')
        probe.start()
        previous_ids = None
        for r in range(rounds):
            conversation = lambda i: f'bench-{r}-{i}'

            async def ingest(i):
                created = (await service.acreate_resources_from_base64_contents(requests[i // sharing]))[0]
                await service.abind_conversation_resources(conversation(i), [created.resource_id])
                return created.resource_id

            ids = await waves['ingest_and_bind'].run(n, ingest)
            group_ids = ids[::sharing]
            check(len(set(group_ids)) == groups and all(rid == group_ids[i // sharing] for i, rid in enumerate(ids)),
                  'content deduplication mismatch')
            check(previous_ids is None or group_ids == previous_ids, 'restore created a new archive ID')
            previous_ids = group_ids
            check(store.uploads - up0 == (r + 1) * groups, 'duplicate or missing object upload')
            for g, rid in enumerate(group_ids):
                await service.abind_conversation_resources(f'keeper-{g}', [rid])

            async def read(i):
                rid = ids[i]
                meta = (await service.aget_resource_metadata_batch([rid]))[0]
                check(meta is not None and meta.resource_base64_content == '' and meta.object_storage_url,
                      'metadata lookup returned missing or full content')
                preview = (await service.aget_resources([rid]))[0]
                check(preview is not None and preview.resource_base64_content == encoded[i // sharing], 'preview mismatch')

            await waves['metadata_and_preview'].run(n, read)
            released = await waves['release_with_keeper'].run(n, lambda i: service.arelease_conversation_resources(conversation(i)))
            check(all(items == [] for items in released), 'object evicted with a live reference')
            for g, rid in enumerate(group_ids):
                check(store.get_stored_content(rid) is not None, 'referenced object missing')
                check(await service.arelease_conversation_resources(f'keeper-{g}') == [rid], 'last release not reported')
                check(store.get_stored_content(rid) is None, 'unreferenced object still stored')
                preview = (await service.aget_resources([rid]))[0]
                check(preview is not None and preview.object_storage_url == '' and preview.resource_base64_content == encoded[g],
                      'last release lost local preview or left stale URL')
            check(store.deletes - del0 == (r + 1) * groups, 'incorrect object delete count')
        counts = await db.query_one('SELECT (SELECT COUNT(*) FROM file_resource_archives), '
                                    '(SELECT COUNT(*) FROM file_resource_conversation_bindings)')
        check(counts.rows == ((groups, 0),), 'incorrect final persistent state')
        after = db.metrics_snapshot()
        check(after.write_queue_depth == 0 and after.write_dropped_total == before.write_dropped_total,
              'archive writer did not drain cleanly')
        stop.set()
        await stopped.wait()
        return {'clients': n, 'rounds': rounds, 'conversations_per_content': sharing, 'distinct_archives': groups,
                'body_bytes': len(png(0)), 'waves': {k: w.result() for k, w in waves.items()},
                'loop_dispatch_10ms': percentiles(lag), 'peak_python_threads_including_sampler': max(thread_counts, default=0),
                'db_tier': db.profile.tier.value, 'db_reads': after.reads_total - before.reads_total,
                'db_writes': after.writes_total - before.writes_total, 'final_bindings': counts.rows[0][1],
                'object_uploads': store.uploads - up0, 'object_deletes': store.deletes - del0, 'checks': 'passed'}
    finally:
        stop.set()
        if probe is not None:
            await stopped.wait()
        try:
            await engine.aclose()
        finally:
            await file_io.aclose()


class FaultStore(CountedStore):
    """Pause a single put AFTER storing the object, like an SDK still waiting for its reply."""

    def __init__(self):
        super().__init__()
        self.loop = asyncio.get_running_loop()
        self.block = None
        self.last_id = None

    def hold_next(self):
        entered, resume = asyncio.Event(), threading.Event()
        with self.lock:
            check(self.block is None, 'unconsumed test barrier')
            self.block = entered, resume
        return entered, resume

    def upload_resource_content(self, resource_id, *args, **kwargs):
        with self.lock:
            block, self.block = self.block, None
            self.last_id = resource_id
        value = super().upload_resource_content(resource_id, *args, **kwargs)
        if block is not None:
            entered, resume = block
            self.loop.call_soon_threadsafe(entered.set)
            if not resume.wait(15):
                raise TimeoutError('benchmark put barrier timed out')
        return value


class ReceiptLossRepository(SqliteFileResourceArchiveRepository):
    lose_next_receipt = False

    async def asave_archive(self, archive):
        await super().asave_archive(archive)
        if self.lose_next_receipt:
            self.lose_next_receipt = False
            raise ConnectionError('synthetic lost receipt AFTER local commit')


async def run_faults(root: Path) -> dict:
    engine, file_io = SqliteEngineFactory.create(), FileIoFactory.create()
    store = FaultStore()
    repo = ReceiptLossRepository(root / 'archive', sqlite_engine=engine)
    local = LocalResourceStorage(str(root / 'preview'), file_io_service=file_io)
    service = FileResourceService(repo, local, store)
    jobs = FileResourceUploadTaskService(service, max_in_flight=2)
    barriers, owned = [], []

    def hold():
        entered, resume = store.hold_next()
        barriers.append(resume)
        return entered, resume

    def request(seed):
        return [Base64CreateRequest(base64.b64encode(png(seed)).decode('ascii'), 'image/png')]

    async def absent(seed, rid):
        digest = hashlib.sha256(png(seed)).hexdigest()
        check(await repo.aget_archive_by_content_hash(digest) is None, 'rolled-back archive still exists')
        check(store.get_stored_content(rid) is None, 'unarchived object survived rollback')
        try:
            await file_io.stat(local.build_local_storage_path('image', digest, 'image/png'))
        except FileNotFoundError:
            return
        raise RuntimeError('unarchived preview survived rollback')

    try:
        entered, resume = hold()
        req = request(11)
        op = asyncio.create_task(service.acreate_resources_from_base64_contents(req))
        owned.append(op)
        await asyncio.wait_for(entered.wait(), 10)
        first_id = store.last_id
        for _ in range(2):
            op.cancel()
            await asyncio.sleep(0)
            check(not op.done(), 'caller released before the blocked put finished')
        resume.set()
        outcome, = await asyncio.gather(op, return_exceptions=True)
        check(isinstance(outcome, asyncio.CancelledError), 'caller lost cancellation')
        await absent(11, first_id)

        before = store.uploads
        retried = await Wave().run(100, lambda _: service.acreate_resources_from_base64_contents(req))
        ids = {item[0].resource_id for item in retried}
        check(len(ids) == 1 and store.uploads == before + 1, 'duplicate upload on concurrent same-content retry')
        retried_id, = ids
        check(await service.aget_resource_content(retried_id) == (png(11), 'image/png'), 'incorrect retry preview')

        db = engine.get_database('file_resource')
        def fail_insert(conn):
            conn.execute("CREATE TRIGGER fault_insert BEFORE INSERT ON file_resource_archives "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic rollback'); END")
        def allow_insert(conn):
            conn.execute('DROP TRIGGER fault_insert')
        await db.write_transaction(fail_insert)
        try:
            await service.acreate_resources_from_base64_contents(request(12))
        except sqlite3.IntegrityError as exc:
            check('synthetic rollback' in str(exc), 'unexpected integrity error')
        else:
            raise RuntimeError('injected SQL rollback was not reported')
        finally:
            await db.write_transaction(allow_insert)
        await absent(12, store.last_id)

        repo.lose_next_receipt = True
        try:
            await service.acreate_resources_from_base64_contents(request(13))
        except ConnectionError:
            pass
        else:
            raise RuntimeError('lost commit receipt was hidden')
        committed = store.last_id
        before = store.uploads
        recovered, = await service.acreate_resources_from_base64_contents(request(13))
        check(recovered.resource_id == committed and store.uploads == before, 'lost receipt caused duplicate write')
        check(store.get_stored_content(committed) is not None and
              await service.aget_resource_content(committed) == (png(13), 'image/png'), 'committed content was destroyed')

        entered, resume = hold()
        job = jobs.create_task(resources=request(14), names=['blocked.png'])
        await asyncio.wait_for(entered.wait(), 10)
        blocked_id = store.last_id
        queued = jobs.create_task(resources=request(15), names=['queued.png'])
        try:
            jobs.create_task(resources=request(16), names=['excess.png'])
        except UploadCapacityError:
            pass
        else:
            raise RuntimeError('admission limit ignored')
        jobs.cancel_task(queued.task_id)  # before first execution on loop
        closing = asyncio.create_task(jobs.aclose())
        owned.append(closing)
        await asyncio.sleep(0)
        check(not closing.done() and jobs.snapshot(job)['status'] == 'cancelling', 'early shutdown')
        try:
            jobs.create_task(resources=req, names=['late.png'])
        except UploadServiceClosedError:
            pass
        else:
            raise RuntimeError('accepted upload while draining')
        resume.set()
        await closing
        await absent(14, blocked_id)
        for item in (queued, job):
            state = jobs.snapshot(item)
            check(state['status'] == 'cancelled' and not item.resources, 'terminal payload retained or job not cancelled')
            jobs.cancel_task(item.task_id)
            check(jobs.snapshot(item) == state, 'terminal status or sequence changed')
            events = jobs.list_events_after(item, 0)
            check(all(a.seq < b.seq for a, b in zip(events, events[1:])), 'unordered upload events')
        final = await db.query_one('SELECT count(*) FROM file_resource_archives')
        check(final.rows == ((2,),), 'unexpected durable records after fault checks')
        return {'checks': 'passed', 'backend': 'COLD SQLite + FileIo + barrier-controlled memory OSS',
                'concurrent_retries': len(retried), 'distinct_retry_ids': len(ids), 'final_archives': 2,
                'cases': ['repeated cancellation during put', 'same-content retry', 'SQL rollback',
                          'receipt loss after commit', 'active and queued cancellation', 'admission and shutdown drain']}
    finally:
        for resume in barriers:
            resume.set()
        try:
            await asyncio.gather(*owned, return_exceptions=True)
            await jobs.aclose()
        finally:
            try:
                await engine.aclose()
            finally:
                await file_io.aclose()


async def run_cutover(root: Path, clients: int) -> dict:
    """Exercise only the app resource scope. No server, PG, external OSS, or bootstrap credentials."""
    from unittest.mock import Mock, patch

    from agent_runtime.file_resource.config import FileResourceServiceConfig
    from agent_runtime.file_resource.factory import FileResourceServiceFactory
    from agent_runtime.server import _ApplicationFileResources

    engine, file_io = SqliteEngineFactory.create(), FileIoFactory.create()
    store = FaultStore()
    # Two settings generations point at the same physical object namespace. These
    # spies distinguish which target actually received a put, without copying storage.
    old_store, new_store = Mock(wraps=store), Mock(wraps=store)
    config = FileResourceServiceConfig(file_resource_batch_limit=20, local_resource_storage_root_path=str(root / 'data'))
    body = png(81)
    requests = [Base64CreateRequest(base64.b64encode(body).decode('ascii'), 'image/png')]
    digest = hashlib.sha256(body).hexdigest()
    jobs = None
    barriers, owned = [], []

    async def terminal(job):
        while True:
            state = jobs.snapshot(job)
            if state['status'] in {'completed', 'cancelled', 'failed'}:
                return state
            await jobs.wait_for_event_async(job, state['latest_seq'], 5)

    try:
        with patch.object(FileResourceServiceFactory, '_create_object_storage_gateway',
                          side_effect=[old_store, new_store, ValueError('synthetic settings error')]):
            scope = _ApplicationFileResources(lambda: config, sqlite_engine=engine, file_io_service=file_io)
            jobs = scope.uploads
            old = scope.current()
            entered, resume = store.hold_next()
            barriers.append(resume)
            queued = jobs.create_task(resources=requests, names=['old-target.png'])
            scope.refresh()  # No yield: the old job has an ID but cannot have started yet.
            new = scope.current()
            check(old is not new and jobs is scope.uploads and jobs.get_task(queued.task_id) is queued,
                  'target replacement lost a queued job or did not replace the service')
            await asyncio.wait_for(entered.wait(), 10)
            check(old_store.upload_resource_content.call_count == 1 and new_store.upload_resource_content.call_count == 0,
                  'job resolved the target at execution instead of admission')

            arrivals = 0
            at_gate = asyncio.Event()
            actual_gate = new._gate
            def observe_gate(kind, key):
                nonlocal arrivals
                lock = actual_gate(kind, key)  # Observe only; never substitute the mutex or change admission.
                if kind == 'content' and key == digest:
                    arrivals += 1
                    if arrivals == clients:
                        at_gate.set()
                return lock

            with patch.object(new, '_gate', side_effect=observe_gate):
                retries = [asyncio.create_task(new.acreate_resources_from_base64_contents(requests)) for _ in range(clients)]
                owned.extend(retries)
                try:
                    await asyncio.wait_for(at_gate.wait(), 10)
                    check(actual_gate('content', digest) is old._gate('content', digest)
                          and actual_gate('content', digest).locked(), 'old and new service do not share the held gate')
                    check(new_store.upload_resource_content.call_count == 0, 'new generation issued an overlapping put')
                finally:
                    resume.set()
                results = await asyncio.gather(*retries)
            state = await terminal(queued)
            check(state['status'] == 'completed' and len(state['resources']) == 1, 'queued job lost its result')
            rid = state['resources'][0]['resource_id']
            check(all(items[0].resource_id == rid for items in results) and store.uploads == 1,
                  'cross-target deduplication did not preserve a single object and archive ID')

            try:
                scope.refresh()
            except ValueError as exc:
                check(str(exc) == 'synthetic settings error', 'unexpected target refresh failure')
            else:
                raise RuntimeError('failed settings refresh was hidden')
            check(scope.current() is new and scope.uploads is jobs, 'failed refresh displaced a usable scope')

            entered, resume = store.hold_next()
            barriers.append(resume)
            other = [Base64CreateRequest(base64.b64encode(png(82)).decode('ascii'), 'image/png')]
            active = jobs.create_task(resources=other, names=['new-target.png'])
            await asyncio.wait_for(entered.wait(), 10)
            blocked_id = store.last_id
            check(new_store.upload_resource_content.call_count == 1, 'new admission used the old target')
            closing = asyncio.create_task(jobs.aclose())
            owned.append(closing)
            await asyncio.sleep(0)
            check(not closing.done() and jobs.snapshot(active)['status'] == 'cancelling', 'drain returned before put settled')
            resume.set()
            await closing
            check(jobs.snapshot(active)['status'] == 'cancelled' and store.get_stored_content(blocked_id) is None,
                  'cancelled new-target job left an object')
            # Drain is not engine ownership. Both real borrowed SDKs must still serve reads.
            check(await new.aget_resource_content(rid) == (body, 'image/png'), 'committed preview inaccessible after job drain')
            db = engine.get_database('file_resource')
            count = await db.query_one('SELECT COUNT(*) FROM file_resource_archives')
            check(count.rows == ((1,),), 'cutover created an extra durable record')
            return {'checks': 'passed', 'scope': 'production resource composition only', 'competing_calls': arrivals,
                    'admitted_before_switch': state['status'], 'same_content_puts': old_store.upload_resource_content.call_count,
                    'new_content_cancelled_puts': new_store.upload_resource_content.call_count, 'durable_archives': 1,
                    'borrowed_sqlite_and_preview_readable_after_drain': True, 'failed_refresh_preserved_target': True}
    finally:
        for barrier in barriers:
            barrier.set()
        try:
            await asyncio.gather(*owned, return_exceptions=True)
            if jobs is not None:
                await jobs.aclose()
        finally:
            try:
                await engine.aclose()
            finally:
                await file_io.aclose()


async def run(args):
    print(json.dumps({'benchmark': 'file_resource_archive', 'python': platform.python_version(),
                      'platform': platform.system(), 'storage': 'temporary COLD SQLite + FileIo + in-memory objects',
                      'unit': 'client workflow; nearest-rank latency from synchronized wave start'}), flush=True)
    for n in args.clients:
        with tempfile.TemporaryDirectory(prefix='archive-bench-') as root:
            async with asyncio.timeout(180):
                report = await run_case(Path(root), n, args.rounds, args.share)
            print(json.dumps(report), flush=True)
    if args.cutover:
        with tempfile.TemporaryDirectory(prefix='archive-cutover-') as root:
            async with asyncio.timeout(90):
                print(json.dumps({'cutover': await run_cutover(Path(root), max(args.clients))}), flush=True)
    if args.faults:
        with tempfile.TemporaryDirectory(prefix='archive-faults-') as root:
            async with asyncio.timeout(90):
                print(json.dumps({'faults': await run_faults(Path(root))}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clients', nargs='+', type=int, default=[1, 100, 128])
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--faults', action='store_true', help='also verify cancellation, rollback, retry, and process-local job drain')
    parser.add_argument('--cutover', action='store_true', help='verify target switching, job pinning and ownership with the real app resource scope')
    parser.add_argument('--share', type=int, default=4, help='clients sharing each distinct image')
    args = parser.parse_args()
    if (len(args.clients) > 8 or not all(1 <= n <= 256 for n in args.clients)
            or not 1 <= args.rounds <= 20 or not 1 <= args.share <= 256):
        parser.error('use at most 8 client counts (1..256), 1..20 rounds, and 1..256 clients per image')
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(run(args))
