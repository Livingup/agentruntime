"""Dissect the existing one-reply local Agent benchmark without instrumenting the host.

    python scripts/diagnose_agent_turn_latency.py --agents 128 --rounds 2

Milestones partition each root's submission-to-return wall time. The operation table
is a second, inclusive view: counts and await times include queueing/resumption;
nested or concurrent operations must NOT be summed as exclusive time. Neither view
measures CPU consumption. Use the uninstrumented benchmark for throughput.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import defaultdict
from contextlib import ExitStack
from contextvars import ContextVar
import json
import logging
import math
from pathlib import Path
import tempfile
from time import perf_counter
from unittest.mock import patch

from benchmark_agent_turns import Harness, distribution, require, wave
from agent_runtime.sqlite_engine import BaseSqliteTelemetryObserver


PHASES = (  # (begin marker, end marker, elapsed interval name)
    ('submit', 'root', 'dispatch_client'),
    ('root', 'execution', 'create_enqueue_launch'),
    ('execution', 'load', 'stream_start_and_publish'),
    ('load', 'drain', 'load_create_and_loop_setup'),
    ('drain', 'send', 'drain_persist_and_prepare'),
    ('send', 'lease', 'request_before_lease'),
    ('lease', 'transport', 'admit_and_enter_protocol'),
    ('transport', 'received', 'local_protocol'),
    ('received', 'response', 'normalize_and_finish_request'),
    ('response', 'ready', 'persist_reply_pause_and_return'),
)


class WaveTrace(BaseSqliteTelemetryObserver):
    def __init__(self):
        self.current = ContextVar('diagnostic_turn', default=None)
        self.marks = {}
        self.awaits = defaultdict(list)
        self.read_spans = defaultdict(list)

    def on_span_finished(self, span):
        if (span.caller_id == 'agent_runtime' and span.operation in ('get_task', 'get_agent_instance')
                and span.lane == 'read_fast' and self.current.get() is not None):
            self.read_spans[span.operation].append(span)

    def install(self, stack, h):
        h.sql.telemetry.register_observer(self)
        stack.callback(h.sql.telemetry.unregister_observer, self)
        # The real tracked Agent task and its children inherit the request context.
        # Warm-up runs before installation; readback runs outside that context.
        original_root = h.engine.run_root_agent
        async def root(req):
            key = req.task_id
            require(key not in self.marks, 'duplicate diagnostic root')
            marks = self.marks[key] = {'root': perf_counter()}
            token = self.current.set(marks)
            try:
                result = await original_root(req)
                marks['ready'] = perf_counter()
                return result
            finally:
                self.current.reset(token)
        stack.enter_context(patch.object(h.engine, 'run_root_agent', root))

        def watch(obj, method, *, begin=None, end=None, label=None, sql=False):
            original = getattr(obj, method)
            async def observed(*args, **kwargs):
                marks = self.current.get()
                if marks is None:
                    return await original(*args, **kwargs)
                started = perf_counter()
                if begin is not None:
                    require(begin not in marks, f'repeated diagnostic milestone: {begin}')
                    marks[begin] = started
                op = label
                if sql:
                    ctx = kwargs.get('ctx')
                    op = f'sql:{ctx.caller_id}:{ctx.operation_name or method}' if ctx else f'sql:{method}'
                try:
                    return await original(*args, **kwargs)
                finally:
                    finished = perf_counter()
                    if end is not None:
                        marks[end] = finished
                    if op is not None:
                        self.awaits[op].append(1000 * (finished - started))
            stack.enter_context(patch.object(obj, method, observed))

        watch(h.engine, '_run_agent_instance', begin='execution')
        watch(h.engine, '_load_or_create_conversation', begin='load')
        watch(h.engine, '_drain_pending_user_messages_to_conversation', begin='drain')
        watch(h.engine, '_send_prompt_with_policy_failover', begin='send', end='response')
        watch(h.admission, 'acquire', begin='lease')
        watch(h.transport, 'request', begin='transport', end='received')
        watch(h.engine._llm_request_service, 'resolve_request_definitions', label='llm:resolve_definitions')
        watch(h.engine._llm_request_service, 'refresh_conversation_statistics', label='llm:conversation_statistics')
        for name in ('execute_write', 'write_transaction', 'query_one', 'query_all'):
            watch(h.sql, name, sql=True)
        for name in ('stat', 'read', 'append_bytes', 'atomic_write'):
            watch(h.files, name, label=f'file:{name}')

    def report(self, run, n):
        require(len(self.marks) == n, 'missing diagnostic root')
        rows = []
        for key, marks in self.marks.items():
            marks['submit'] = run.started
            require(set(marks) == {'submit', *(end for _, end, _ in PHASES)}, f'incomplete turn: {key}')
            durations = {label: 1000 * (marks[b] - marks[a]) for a, b, label in PHASES}
            require(min(durations.values()) >= 0, f'out-of-order turn: {key}')
            total = 1000 * (marks['ready'] - marks['submit'])
            require(abs(total - sum(durations.values())) < 1e-5, 'invalid partition')
            rows.append((total, key, durations))
        rows.sort()
        for observed, actual in zip((row[0] for row in rows), sorted(run.done), strict=True):
            require(observed <= actual, 'root-return clock outside submission benchmark')
        require(any(k.startswith('sql:') for k in self.awaits) and 'file:append_bytes' in self.awaits
                and 'llm:resolve_definitions' in self.awaits, 'incomplete operation coverage')
        total, key, tail = rows[math.ceil(.99 * n) - 1]
        top = sorted(self.awaits.items(), key=lambda item: -sum(item[1]))[:12]
        stages = ('fair_queue_wait_ms', 'db_queue_wait_ms', 'lease_or_busy_wait_ms', 'sqlite_exec_ms')
        read_cost = {}
        for op in ('get_task', 'get_agent_instance'):
            logical = len(self.awaits.get(f'sql:agent_runtime:{op}', ()))
            if logical:
                spans = self.read_spans[op]
                require(0 < len(spans) <= logical and all(s.status == 'ok' for s in spans),
                        f'missing or invalid physical read samples: {op}')
                read_cost[op] = {'physical': len(spans), 'logical': logical,
                                 'mean_ms_per_physical_read': {k: round(sum(getattr(s, k) for s in spans) / len(spans), 3)
                                                               for k in stages}}
        return {
            'sdk_runtime_read_stages': read_cost,
            'roots_verified': n, 'events_per_root': len(run.events),
            'submission_to_return_ms': distribution([row[0] for row in rows]),
            'phases_ms': {k: distribution([row[2][k] for row in rows]) for k in tail},
            'same_p99_root': {'task': key, 'total_ms': round(total, 2),
                              'phases_ms': {k: round(v, 2) for k, v in tail.items()}},
            'top_inclusive_awaits': {k: {'calls': len(v), 'mean_sum_ms_per_root': round(sum(v) / n, 2),
                                         'call_p95_ms': distribution(v)['p95']} for k, v in top},
        }


async def diagnose(root, args):
    h = Harness(root, args, args.agents)
    try:
        warm = await wave(h, 'warm', 1)
        for i in range(args.rounds):
            trace = WaveTrace()
            with ExitStack() as stack:
                trace.install(stack, h)
                run = await wave(h, f'phase{i}', args.agents, expected_events=warm.events)
            print(json.dumps(trace.report(run, args.agents)), flush=True)
    finally:
        await h.close()


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--agents', type=int, default=128)
    p.add_argument('--rounds', type=int, default=2)
    p.add_argument('--communication', choices=('sqlite', 'memory'), default='sqlite')
    args = p.parse_args()
    if not 1 <= args.agents <= 512 or not 1 <= args.rounds <= 20:
        p.error('agents: 1..512; rounds: 1..20')
    args.slots, args.model_ms, args.timeout = 16, 40, 120
    logging.basicConfig(level=logging.ERROR)
    print(json.dumps({'kind': 'local_instrumented_diagnosis_not_capacity', 'config': vars(args)}), flush=True)
    with tempfile.TemporaryDirectory(prefix='agent-turn-phase-') as directory:
        asyncio.run(diagnose(Path(directory), args))
