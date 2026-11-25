"""Offline mixed-runtime component benchmark. Run in its own Python process, from agentruntime:

    python -B scripts/benchmark_agent_mixed_turns.py --agents 1 100 128 --rounds 3 --prove-overlap

Each timed turn loads a pre-seeded conversation, runs two local protocol replies and
one private fixed tool through the real dispatcher, with uncached file and committed
SQLite readback. Preparation, independent validation, the 50 ms storage/milestone
diagnostic and the optional held-admission proof are NOT throughput samples.
No server, remote model, MCP, shell command, account, external config or network.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import json
import logging
import math
from pathlib import Path
import platform
import tempfile
import threading
from time import perf_counter

from agent_mixed_fixture import HISTORY_BYTES, PAYLOAD_BYTES, MixedCatalog, MixedResponses, Storage, seed, validate
from benchmark_agent_turns import DispatchProbe, Harness, distribution, require
from agent_runtime.infrastructure.asyncio_diagnostics import shutdown_blocking_executors
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

SAMPLE_INTERVAL = .05
PHASES = (
    ('submit', 'model1', 'submit_to_first_protocol'), ('model1', 'reply1', 'first_local_protocol'),
    ('reply1', 'tool', 'first_reply_to_tool'), ('tool', 'wrote_file', 'atomic_write'),
    ('wrote_file', 'read_file', 'uncached_read'), ('read_file', 'wrote_sql', 'receipt_commit'),
    ('wrote_sql', 'read_sql', 'receipt_query'), ('read_sql', 'model2', 'tool_to_second_protocol'),
    ('model2', 'reply2', 'second_local_protocol'), ('reply2', 'ready', 'final_reply_to_ready'),
)


def queues(h, *, detail=False):
    s, f, a = h.sql.telemetry.snapshot(), h.files.telemetry.snapshot(), h.admission.snapshot()
    values = {
        'provider_waiting': a['waiting'], 'provider_inflight': a['inflight'],
        'sql_writer_queued': sum(d.write_queue_depth for d in s.databases.values()),
        'sql_inflight': s.inflight_count, 'file_inflight': f.inflight_count,
        'append_ready_batches': sum(c.ready_queue_depth for c in f.append_channels.values()),
        'append_active_bytes': sum(c.active_buffer_bytes for c in f.append_channels.values()),
    }
    for name, snap in [('sql', s), ('file', f)]:
        for metric in ('pending_count', 'waiting_count', 'active_workers'):
            values[f'{name}_pool_{metric}'] = sum(getattr(pool, metric) for pool in snap.pools.values())
        if detail:
            for pool, info in snap.pools.items():
                values[f'{name}.{pool}.pending'] = info.pending_count
    if detail:
        for db, info in s.databases.items():
            values[f'sql.{db}.writer_queued'] = info.write_queue_depth
    return values


def storage_counters(h):
    s, f = h.sql.telemetry.snapshot(), h.files.telemetry.snapshot()
    counts = {'sql_writes': sum(d.writes_total for d in s.databases.values()),
              'sql_reads': sum(d.reads_total for d in s.databases.values()),
              'sql_commits': sum(d.commits_total for d in s.databases.values()),
              'busy_errors': sum(d.busy_error_total for d in s.databases.values()),
              'dropped_writes': sum(d.write_dropped_total for d in s.databases.values()),
              'dropped_append': sum(f.append_dropped_total.values())}
    for key, snap in [('sql', s), ('file', f)]:
        counts[f'{key}_rejected'] = sum(v.rejected_total for v in snap.pools.values())
        counts[f'{key}_timeout'] = sum(v.timeout_total for v in snap.pools.values())
    return counts


class QueueProbe:
    def __init__(self, harness):
        self.h = harness
        self.peak = {}
        self.samples = 0
        self.stop = asyncio.Event()

    def sample(self):
        current = queues(self.h, detail=True)
        self.peak = {k: max(v, self.peak.get(k, 0)) for k, v in current.items()}
        self.samples += 1

    async def run(self):
        self.sample()
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(), SAMPLE_INTERVAL)
            except TimeoutError:
                self.sample()


async def bounded(items, fn):
    # Verification/seeding traffic is outside the clock, and does not flood shared queues.
    out = []
    for i in range(0, len(items), 8):
        async with asyncio.TaskGroup() as tg:
            tasks = [tg.create_task(fn(item)) for item in items[i:i + 8]]
        out.extend(t.result() for t in tasks)
    return out


async def wave(h, storage, options, n, prefix, expected=None, *, proof=False, diagnostic=False):
    ids = [f'{prefix}-{i}' for i in range(n)]
    prepared = await bounded(ids, lambda key: seed(h, storage, key, options.history_pairs))
    require(len({job.conversation for _, job in prepared}) == n, 'duplicate seeded conversation')
    gate, probe = asyncio.Event(), DispatchProbe()
    q = QueueProbe(h) if diagnostic else None
    if diagnostic:
        for _, job in prepared:
            job.marks = {}
    baseline = storage_counters(h)
    h.admission.reset(n)
    h.transport.hold = asyncio.Event() if proof else None
    h.transport.peak = 0
    before = h.transport.calls
    registry = get_runtime_task_registry()
    overlap = None

    async def run(req, job):
        await gate.wait()
        result = await h.engine.run_root_agent(req)
        ready = perf_counter()
        if diagnostic:
            job.marks.update(submit=started, ready=ready)
        return result, (ready - started)*1000

    async with asyncio.TaskGroup() as group:
        clients = [group.create_task(run(req, job)) for req, job in prepared]
        if q is not None:
            group.create_task(q.run())
        await asyncio.sleep(0)
        probe.start()
        started = perf_counter()
        gate.set()
        try:
            if proof:
                leases = await h.admission.registered_at_hold()
                owners = {t['owner_id'] for t in registry.snapshot(include_completed=False)['tasks']
                          if t['task_class'] == 'agent_instance_execution'}
                require(owners == {f'root-{k}' for k in ids} and leases['inflight'] == min(n, options.slots)
                        and leases['waiting'] == n - leases['inflight'], 'overlap rendezvous failed')
                overlap = {'distinct_live_execution_owners': len(owners), 'leased': leases['inflight'],
                           'waiting': leases['waiting']}
                h.transport.hold.set()
            completed = await asyncio.gather(*clients)
            end = queues(h)  # All clients returned; no validation queries yet.
        finally:
            if h.transport.hold is not None:
                h.transport.hold.set()
            if q is not None:
                q.stop.set()
            await probe.close()
    h.transport.hold = None
    durations = [dt for _, dt in completed]
    delta = {k: v - baseline[k] for k, v in storage_counters(h).items()}
    admission = list(h.admission.wait_ms)
    require(h.transport.calls - before == h.admission.entries == len(admission) == 2*n
            and h.transport.inflight == 0 and h.transport.peak <= min(n, options.slots), 'extra or leaked LLM calls')
    require(not registry.snapshot(include_completed=False)['active_by_class'].get('agent_instance_execution'),
            'Agent execution still registered')
    require(not any(delta[k] for k in ('dropped_writes', 'dropped_append', 'sql_rejected', 'sql_timeout',
                                        'file_rejected', 'file_timeout')), f'storage errors: {delta}')
    require(not (end['provider_inflight'] or end['provider_waiting']), 'provider lease not released')
    async def verify(pair):
        (_, job), (result, _) = pair
        await storage.verify(job)
        return await validate(h, job, result)
    facts = await bounded(list(zip(prepared, completed, strict=True)), verify)
    reference = expected or facts[0]
    require(all(f == reference for f in facts), 'events differ from the verified single turn')
    stages = {}
    if diagnostic:
        i = sorted(range(n), key=durations.__getitem__)[math.ceil(.99*n)-1]
        marks = prepared[i][1].marks
        dt = {label: (marks[b] - marks[a])*1000 for a, b, label in PHASES}
        require(min(dt.values()) >= 0 and abs(sum(dt.values()) - durations[i]) < 1e-4, 'bad phase partition')
        stages = {'turns': n, 'queue_samples': q.samples, 'sampled_peaks_not_exact_high_water': q.peak,
                  'same_p99_turn_ms': round(durations[i], 2),
                  'same_p99_turn_phases_ms': {k: round(v, 2) for k, v in dt.items()}}
    for key in ids:
        del storage.jobs[key]
    return dict(events=reference, durations=durations, wall=max(durations)/1000, acquire=admission, dispatch=probe.ms,
                threads=max(probe.threads, default=0), end=end, overlap=overlap, diagnostic=stages, delta=delta)


def aggregate(runs):
    durations = [dt for w in runs for dt in w['durations']]
    elapsed = sum(w['wall'] for w in runs)
    return {
        'timed_turns': len(durations), 'timed_tool_roundtrips': len(durations), 'timed_model_calls': 2*len(durations),
        'events_verified_per_turn': len(runs[0]['events']), 'timed_wall_s': round(elapsed, 4),
        'turns_s': round(len(durations)/elapsed, 2), 'submission_to_ready_ms': distribution(durations),
        'lease_acquire_ms': distribution([t for w in runs for t in w['acquire']]),
        'loop_dispatch_ms': distribution([t for w in runs for t in w['dispatch']]),
        'sampled_process_threads_max': max(w['threads'] for w in runs),
        'timed_storage_activity': {k: sum(w['delta'][k] for w in runs) for k in runs[0]['delta']},
        'wave_wall_s': [round(w['wall'], 4) for w in runs],
        'max_at_ready_before_verification': {k: max(w['end'][k] for w in runs) for k in runs[0]['end']},
    }


async def measure(root, n, args):
    previous_tasks = asyncio.all_tasks()
    storage = Storage()
    transport = MixedResponses(storage, args.model_ms)
    h = Harness(root, args, n, catalog=MixedCatalog(storage), transport=transport)
    async def checked(size, prefix, expected=None, **kind):
        async with asyncio.timeout(args.timeout):
            return await wave(h, storage, args, size, prefix, expected, **kind)
    try:
        await storage.bind(h)
        warm = await checked(1, 'warm')
        runs = [await checked(n, f'wave{r}', warm['events']) for r in range(args.rounds)]
        report = aggregate(runs)
        report['separate_diagnostic'] = (await checked(n, 'diag', warm['events'], diagnostic=True))['diagnostic']
        if args.prove_overlap:
            report['untimed_overlap_check'] = (await checked(n, 'proof', warm['events'], proof=True))['overlap']
        count = (await storage.db.query_one('SELECT count(*) FROM receipts')).rows[0][0]
        expected_count = 1 + n * (args.rounds + 1 + int(args.prove_overlap))
        require(count == expected_count and not storage.jobs, 'missing or duplicate receipt')
        report['committed_receipts_including_untimed'] = count
        report['after_readback'] = queues(h)
        # SDKs may expose buffered state after submissions; verify actual completion, not just admission.
        require(not any(report['after_readback'].values()), f"resources did not drain: {report['after_readback']}")
        report['agents_per_wave'] = n
    finally:
        await h.close()
    await asyncio.sleep(0)
    unexpected = [t.get_name() for t in asyncio.all_tasks() - previous_tasks if not t.done()]
    require(not unexpected, f'async tasks left after close: {unexpected}')
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--agents', nargs='+', type=int, default=[1, 100, 128])
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--slots', type=int, default=16)
    p.add_argument('--model-ms', type=int, default=40)
    p.add_argument('--history-pairs', type=int, default=32)
    p.add_argument('--prove-overlap', action='store_true')
    p.add_argument('--timeout', type=int, default=180, help='Wall deadline per wave, including setup and validation')
    args = p.parse_args()
    if (len(args.agents) > 4 or not all(1 <= n <= 128 for n in args.agents) or not 1 <= args.rounds <= 5
            or not 1 <= args.slots <= 128 or not 0 <= args.model_ms <= 1000 or not 0 <= args.history_pairs <= 32
            or not 1 <= args.timeout <= 600):
        p.error('agents/slots 1..128, <=4 cases, rounds 1..5, history-pairs 0..32, model-ms 0..1000, timeout 1..600')
    args.communication = 'sqlite'
    logging.basicConfig(level=logging.ERROR)
    print(json.dumps({'kind': 'local_agent_mixed_turns', 'python': platform.python_version(),
                      'platform': platform.platform(), 'config': vars(args), 'history_bytes_per_message': HISTORY_BYTES,
                      'tool_file_bytes': PAYLOAD_BYTES, 'queue_sample_interval_s': SAMPLE_INTERVAL}), flush=True)
    for n in args.agents:
        before = set(threading.enumerate())
        # This CLI owns its process; do NOT shut a shared host scheduler from an imported fixture.
        try:
            with tempfile.TemporaryDirectory(prefix='local-agent-mixed-') as tmp:
                report = asyncio.run(measure(Path(tmp), n, args))
        finally:
            shutdown_blocking_executors(wait=True, cancel_futures=True)
        leftovers = Counter(t.name for t in threading.enumerate() if t not in before and t.is_alive())
        report['threads_remaining_after_close'] = dict(leftovers)
        require(not leftovers, f'new threads still alive after CLI teardown: {dict(leftovers)}')
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
