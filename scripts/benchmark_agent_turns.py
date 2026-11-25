"""Local Agent turn load; no server, network, credentials, subprocess or external config.

    python scripts/benchmark_agent_turns.py --agents 1 100 128 --rounds 3 --prove-overlap

Measures new, independent roots from simultaneous submission to a persisted plain-text
reply and return to ready. The separate rendezvous proves live Agent overlap; its
artificial wait never enters the timing percentiles. No full application/E2E claim.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import platform
import sys
import tempfile
import threading
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine, AgentExecutionRequest
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.agent_trace_recorder import AgentTraceRecorder
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import SqliteAgentRuntimeRepository
from agent_runtime.agent.north_gateway.agent_runtime_gateway_impl import AgentRuntimeGatewayImpl
from agent_runtime.agent.tool_dispatch.tool_dispatcher import AgentToolDispatcher
from agent_runtime.agent_definition.agent_definition import AgentDefinition, SystemPromptSegment
from agent_runtime.communication.communication_service import CommunicationService
from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
from agent_runtime.communication.infrastructure.sqlite_communication_repository import SqliteCommunicationRepository
from agent_runtime.communication.north_gateway.communication_gateway_impl import CommunicationGatewayImpl
from agent_runtime.communication.runtime_event_publisher import CommunicationRuntimeEventPublisher
from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import SqliteConversationRepository
from agent_runtime.file_io import FileIoFactory
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.llm_api_protocol import API_FORMAT_OPENAI_RESPONSES
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_client.provider_admission import ProviderAdmissionController
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
from agent_runtime.llm_model_registry.llm_provider_definition import LlmRetryPolicy
from agent_runtime.sqlite_engine import SqliteEngineFactory


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def distribution(samples):
    ordered = sorted(samples)
    def at(p):
        return round(ordered[math.ceil(len(ordered) * p) - 1], 2) if ordered else None
    return {'n': len(ordered), 'p50': at(.50), 'p95': at(.95), 'p99': at(.99), 'max': at(1)}


class FixtureCatalog:
    """Read-only Agent, model, template and empty tool catalog ports; no live registries."""
    definition = AgentDefinition(agent_id='turn-probe', system_prompt=(SystemPromptSegment(text='Reply briefly.'),))
    model = ResolvedLlmProviderModel(
        provider_id='fixture', binding_id='fixture', model_id='fixture', model_alias='fixture',
        api_format=API_FORMAT_OPENAI_RESPONSES, sdk_platform='openai', api_base_url='https://unused.invalid',
        api_keys=(), custom_headers={}, retry=LlmRetryPolicy(max_retries_per_key=0), tool_choice=None,
        thinking=None, custom_request_params=None, context_window=32768, max_output_tokens=64,
        compression_threshold=None, supports_tool_calling=False, supports_structured_output=False,
        supported_input_modalities=('text',),
    )

    def get_agent_definition(self, agent_id):
        require(agent_id == self.definition.agent_id, 'wrong Agent definition')
        return self.definition

    def resolve_provider_model(self, provider_id, binding_id):
        require((provider_id, binding_id) == ('fixture', 'fixture'), 'unexpected provider/binding')
        return self.model

    def list_tools(self, *, public_only=False, group_by=False):
        return ()

    def get_snippet(self, template_id):
        return SimpleNamespace(text='Local one-turn check. {{role_section}}')


class ObservedAdmission(ProviderAdmissionController):
    """Time the actual lease acquire; the counter is observational, not a second limiter."""
    def __init__(self, slots, n):
        super().__init__(max_inflight=slots, max_waiters=n)
        self.reset(0)

    def reset(self, target):
        self.target, self.entries, self.wait_ms = target, 0, []
        self.entered = asyncio.Event()

    async def registered_at_hold(self):
        # Called only with replies held and inside the wave's existing timeout.
        # A caller may have entered acquire but not acquired the Condition yet.
        await self.entered.wait()
        while True:
            leases = self.snapshot()
            if leases['inflight'] + leases['waiting'] >= self.target:
                return leases  # callers still require the exact slot/waiter split
            await asyncio.sleep(.002)

    async def acquire(self, scope, **kwargs):
        self.entries += 1
        if self.entries == self.target:
            self.entered.set()
        started = perf_counter()
        lease = await super().acquire(scope, **kwargs)
        self.wait_ms.append((perf_counter() - started) * 1000)
        return lease


class LocalResponses:
    """Only the protocol transport is simulated. Return raw provider-shaped JSON, not an Agent result."""
    api_format = API_FORMAT_OPENAI_RESPONSES

    def __init__(self, latency_ms):
        self.latency = latency_ms / 1000
        self.hold = None
        self.calls = self.inflight = self.peak = 0

    async def request(self, *, rendered_messages, http_trace_context, tools, **unused):
        task = http_trace_context.task_id
        require(not tools and f'question::{task}::end' in json.dumps(rendered_messages.input),
                f'wrong user input rendered for {task}')
        self.calls += 1
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        try:
            if self.hold is not None:
                await self.hold.wait()
            await asyncio.sleep(self.latency)
            return {'id': f'resp-{task}', 'status': 'completed', 'output': [
                {'type': 'message', 'id': f'msg-{task}', 'role': 'assistant', 'status': 'completed',
                 'content': [{'type': 'output_text', 'text': f'answer::{task}::end', 'annotations': []}]}]}
        finally:
            self.inflight -= 1


class DispatchProbe:
    """One outstanding callback at a time; measures cross-thread post-to-dispatch, not timer granularity."""
    def __init__(self):
        self.ms, self.threads = [], []
        self.stop, self.pending = threading.Event(), threading.Event()
        self.finished = asyncio.Event()

    def start(self):
        loop = asyncio.get_running_loop()
        def observed(sent):
            self.ms.append(1000 * (perf_counter() - sent))
            self.threads.append(threading.active_count())
            self.pending.clear()
        def beat():
            try:
                while not self.stop.is_set():
                    if not self.pending.is_set():
                        self.pending.set()
                        loop.call_soon_threadsafe(observed, perf_counter())
                    self.stop.wait(.010)
            finally:
                loop.call_soon_threadsafe(self.finished.set)
        self.thread = threading.Thread(target=beat, name='turn-benchmark-probe')
        self.thread.start()

    async def close(self):
        self.stop.set()
        await self.finished.wait()
        self.thread.join()


class Harness:
    def __init__(self, root, args, n, *, catalog=None, transport=None, skill_gateway=None, mcp_gateway=None):
        self.root, self.args = root, args
        self.cwd = root / 'empty-workspace'
        self.cwd.mkdir(parents=True)
        self.sql, self.files = SqliteEngineFactory.create(), FileIoFactory.create()
        self.hub = InMemoryCommunicationEventHub(enable_idle_reclaimer=False)
        comm_repo = SqliteCommunicationRepository(lambda: str(root), sqlite_engine=self.sql)
        self.comm = CommunicationGatewayImpl(CommunicationService(comm_repo, self.hub, storage_mode=args.communication))
        publisher = CommunicationRuntimeEventPublisher(self.comm)
        self.runtime = AgentRuntimeGatewayImpl(AgentRuntimeService(SqliteAgentRuntimeRepository(root, sqlite_engine=self.sql)),
                                               communication_gateway=self.comm)
        self.conversations = SqliteConversationRepository(root, sqlite_engine=self.sql, file_io_service=self.files)
        self.transport = LocalResponses(args.model_ms) if transport is None else transport
        self.admission = ObservedAdmission(args.slots, n)
        llm = LlmRequestService((self.transport,), resource_resolver=None, event_publisher=publisher,
                                provider_admission=self.admission)
        catalog = FixtureCatalog() if catalog is None else catalog
        self.trace = AgentTraceRecorder(lambda: str(root / 'traces'), enabled=False, file_io_service=self.files)
        self.engine = AgentExecutionEngine(
            runtime_gateway=self.runtime, agent_definition_gateway=catalog, llm_registry_gateway=catalog,
            conversation_repository=self.conversations, prompt_snippet_gateway=catalog, local_tool_gateway=catalog,
            mcp_client_gateway=mcp_gateway, skill_gateway=skill_gateway, llm_request_service=llm,
            file_io_service=self.files,
            tool_dispatcher=AgentToolDispatcher(local_tool_gateway=catalog, event_publisher=publisher),
            trace_recorder=self.trace, communication_gateway=self.comm, event_publisher=publisher,
        )

    def request(self, task):
        return AgentExecutionRequest.from_text(
            thread_id=f'thread-{task}', current_working_directory=str(self.cwd), agent_definition_id='turn-probe',
            llm_provider_id='fixture', llm_model_binding_id='fixture', user_text=f'question::{task}::end',
            task_id=task, root_instance_id=f'root-{task}', client_message_id=f'client-{task}',
        )

    async def validate(self, task, result):
        require((result.task_id, result.instance_id) == (task, f'root-{task}'), f'wrong task/instance for {task}')
        instance = await self.runtime.aget_agent_instance(result.instance_id)
        lifecycle = await self.runtime.aget_task(task)
        require(instance.status == 'ready' and lifecycle.status == 'unfinished' and not instance.pending_user_messages
                and instance.conversation_id == result.conversation_id, f'bad final lifecycle for {task}')
        conversation = await self.conversations.get(result.conversation_id)
        require([m.TYPE for m in conversation.messages] == ['agent_definition', 'user', 'assistant']
                and conversation.messages[1].content[0].text == f'question::{task}::end'
                and conversation.messages[2].content[0].text == f'answer::{task}::end', f'wrong saved facts for {task}')
        events = await self.comm.alist_messages(result.communication_stream_id)
        require([e.seq for e in events] == list(range(1, len(events) + 1))
                and all(e.metadata.get('task_id') == task for e in events)
                and {'agent.task.started', 'llm.request.started', 'user.message.accepted', 'agent.task.paused'}
                <= {e.type for e in events}, f'incomplete or crossed event stream for {task}')
        return tuple(e.type for e in events)

    async def close(self):
        self.hub.close()
        self.trace.close()
        try:
            await self.sql.aclose()
        finally:
            await self.files.aclose()


async def wave(h, prefix, n, *, proof=False, expected_events=None):
    ids = [f'{prefix}-{i}' for i in range(n)]
    requests = [h.request(key) for key in ids]
    gate, done_ms = asyncio.Event(), []
    h.admission.reset(n)
    h.transport.peak = 0
    h.transport.hold = asyncio.Event() if proof else None
    calls0 = h.transport.calls
    registry = get_runtime_task_registry()
    probe = DispatchProbe()
    captured = None
    async def client(req):
        await gate.wait()
        result = await h.engine.run_root_agent(req)
        done_ms.append((perf_counter() - started) * 1000)
        return result
    async with asyncio.timeout(h.args.timeout):
        async with asyncio.TaskGroup() as group:
            clients = [group.create_task(client(req)) for req in requests]
            await asyncio.sleep(0)
            probe.start()
            started = perf_counter()
            gate.set()
            try:
                if proof:
                    leases = await h.admission.registered_at_hold()
                    live = registry.snapshot(include_completed=False)
                    owners = {t['owner_id'] for t in live['tasks'] if t['task_class'] == 'agent_instance_execution'}
                    require(owners == {f'root-{task}' for task in ids}, 'did not observe every distinct live Agent')
                    require(leases['inflight'] == min(n, h.args.slots) and leases['waiting'] == n - leases['inflight'],
                            'wrong real admission counts at rendezvous')
                    captured = {'registered_agent_owners': len(owners), 'inflight': leases['inflight'],
                                'queued': leases['waiting'], 'ramp_ms': round(1000 * (perf_counter() - started), 2)}
                    h.transport.hold.set()
                await asyncio.gather(*clients)
                wall = perf_counter() - started
            finally:
                if h.transport.hold is not None:
                    h.transport.hold.set()
                await probe.close()
    h.transport.hold = None
    require(h.transport.calls - calls0 == n and h.admission.entries == n and h.transport.inflight == 0
            and h.transport.peak <= min(n, h.args.slots), 'extra, missing or leaked provider calls')
    require(not registry.snapshot(include_completed=False)['active_by_class'].get('agent_instance_execution'),
            'registered Agent execution not drained')
    leases = h.admission.snapshot()
    require(not (leases['inflight'] or leases['waiting']), 'leaked provider admissions')
    results = [t.result() for t in clients]
    require(len({r.conversation_id for r in results}) == n, 'duplicate conversation ID')
    event_lists = await asyncio.gather(*(h.validate(key, r) for key, r in zip(ids, results)))
    expected = expected_events or event_lists[0]
    require(all(items == expected for items in event_lists), 'missing or reordered events vs warm single turn')
    return SimpleNamespace(started=started, wall=wall, done=done_ms, wait=h.admission.wait_ms, lag=probe.ms, threads=probe.threads,
                           peak=h.transport.peak, overlap=captured, events=expected)


async def case(root, n, args):
    h = Harness(root, args, n)
    try:
        warm = await wave(h, 'warm', 1)
        runs = [await wave(h, f'round-{r}', n, expected_events=warm.events) for r in range(args.rounds)]
        wall = sum(run.wall for run in runs)
        count = n * args.rounds
        result = {
            'agents_per_wave': n, 'timed_turns': count, 'measured_wall_s': round(wall, 4),
            'turns_per_second': round(count / wall, 2),
            'submission_to_ready_ms': distribution([s for run in runs for s in run.done]),
            'lease_acquire_ms': distribution([s for run in runs for s in run.wait]),
            'loop_dispatch_ms': distribution([s for run in runs for s in run.lag]),
            'observed_process_threads_including_probe': max(t for run in runs for t in run.threads),
            'peak_timed_protocol_calls': max(run.peak for run in runs),
            'events_verified_per_turn': len(warm.events),
        }
        if args.prove_overlap:
            result['separate_overlap_check'] = (await wave(h, 'proof', n, proof=True, expected_events=warm.events)).overlap
        return result
    finally:
        await h.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--agents', type=int, nargs='+', default=[1, 100, 128])
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--slots', type=int, default=16, help='Maximum in-flight requests to the single model fixture')
    parser.add_argument('--model-ms', type=int, default=40)
    parser.add_argument('--communication', choices=('memory', 'sqlite'), default='sqlite')
    parser.add_argument('--prove-overlap', action='store_true')
    parser.add_argument('--timeout', type=int, default=120, help='Execution deadline in seconds per wave')
    args = parser.parse_args()
    if not all(1 <= n <= 512 for n in args.agents) or not 1 <= args.rounds <= 20 or not 1 <= args.slots <= 512:
        parser.error('agents and slots: 1..512; rounds: 1..20')
    if not 0 <= args.model_ms <= 5000 or not 1 <= args.timeout <= 600:
        parser.error('model-ms: 0..5000; timeout: 1..600')
    logging.basicConfig(level=logging.ERROR)
    print(json.dumps({'kind': 'local_agent_turns', 'python': platform.python_version(), 'platform': platform.platform(),
                      'config': vars(args), 'upstream': 'deterministic local Responses transport; static catalogs'}), flush=True)
    for n in args.agents:
        with tempfile.TemporaryDirectory(prefix='local-agent-turns-') as directory:
            print(json.dumps(asyncio.run(case(Path(directory), n, args))), flush=True)


if __name__ == '__main__':
    main()
