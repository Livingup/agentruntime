"""Fixed, private workload for benchmark_agent_mixed_turns. Never registered with the host."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from time import perf_counter

from benchmark_agent_turns import FixtureCatalog, LocalResponses, require
from agent_runtime.conversation_message.message.models import AgentDefinitionMessage, AssistantMessage, TextPart, UserMessage
from agent_runtime.conversation_message.message.operations import create_conversation
from agent_runtime.file_io import CallContext as FileContext, Durability
from agent_runtime.llm_api_protocol import API_FORMAT_OPENAI_RESPONSES
from agent_runtime.prompt_template.runtime_templates import GENERAL_TEMPLATE_ID
from agent_runtime.sqlite_engine import CallContext as SqlContext, DatabaseProfile, DatabaseTier
from agent_runtime.tool.infrastructure.in_memory_tool_repository import InMemoryToolRepository
from agent_runtime.tool.infrastructure.openai_responses_schema_generator import OpenAIResponsesSchemaGenerator
from agent_runtime.tool.local_tool_definition import LocalToolDefinition
from agent_runtime.tool.local_tool_service import LocalToolService
from agent_runtime.tool.north_gateway.local_tool_gateway_impl import LocalToolGatewayImpl
from agent_runtime.tool.tool_execution_models import ToolRuntimeContext
from agent_runtime.tool.tool_schema_cache import ToolSchemaCache

TOOL = 'bench_storage_receipt'
HISTORY_BYTES = 512
PAYLOAD_BYTES = 4096


def history_text(task, index, role):
    prefix = f'hist/{task}/{index}/{role}: '
    return (prefix + 'A local reference note for this record. ' * 16)[:HISTORY_BYTES]


@dataclass
class Job:
    task: str
    conversation: str
    path: Path
    pairs: int
    calls: int = 0
    tool_ref: str | None = None
    marks: dict[str, float] | None = None

    def mark(self, label):
        if self.marks is not None:  # Only the separate diagnostic wave collects these milestones.
            self.marks[label] = perf_counter()

    @property
    def payload(self):
        return sha256(self.task.encode()).digest() * (PAYLOAD_BYTES // 32)

    @property
    def digest(self):
        return sha256(self.payload).hexdigest()

    @property
    def receipt(self):
        return f'receipt/{self.task}/{self.digest}/end'

    @property
    def answer(self):
        return f'confirmed/{self.receipt}'


class Storage:
    def __init__(self):
        self.jobs = {}

    async def bind(self, harness):
        self.files = harness.files
        self.db = harness.sql.register_database(DatabaseProfile(
            db_id='bench_receipts', path=harness.root / 'receipts.db', tier=DatabaseTier.HOT,
            schema_initializer=lambda conn: conn.execute(
                'CREATE TABLE IF NOT EXISTS receipts(task TEXT PRIMARY KEY, owner TEXT NOT NULL, '
                'conversation TEXT NOT NULL, ref TEXT NOT NULL, bytes INTEGER NOT NULL, digest TEXT NOT NULL)'),
        ))
        await self.db.ensure_initialized()

    async def round_trip(self, ctx: ToolRuntimeContext) -> str:
        # No model-controlled paths, statements, payload sizes, or commands. Look up a prepared owner.
        job = self.jobs[ctx.task_id]
        require(ctx.agent_instance_id == f'root-{job.task}' and ctx.conversation_id == job.conversation
                and ctx.request_id and job.tool_ref is None, 'duplicate or misrouted tool call')
        job.tool_ref = ctx.request_id
        job.mark('tool')
        fc = FileContext(caller_id='bench.mixed', trace_id=job.task)
        await self.files.atomic_write(job.path, job.payload, durability=Durability.BUFFERED, ctx=fc)
        job.mark('wrote_file')
        data = (await self.files.read(job.path, use_cache=False, ctx=fc)).data
        job.mark('read_file')
        digest = sha256(data).hexdigest()
        require(len(data) == PAYLOAD_BYTES and digest == job.digest, 'wrong uncached file readback')
        row = (job.task, ctx.agent_instance_id, job.conversation, ctx.request_id, len(data), digest)
        await self.db.execute_write('INSERT INTO receipts VALUES (?,?,?,?,?,?)', row,
                                    ctx=SqlContext(caller_id='bench.mixed', operation_name='receipt.insert'))
        job.mark('wrote_sql')
        result = await self.db.query_one('SELECT task,owner,conversation,ref,bytes,digest FROM receipts WHERE task=?',
                                         (job.task,), ctx=SqlContext(caller_id='bench.mixed', operation_name='receipt.get'))
        require(result.rows == (row,), 'wrong committed SQLite readback')
        job.mark('read_sql')
        return f'receipt/{result.rows[0][0]}/{result.rows[0][-1]}/end'

    async def verify(self, job):
        data = (await self.files.read(job.path, use_cache=False)).data
        saved = await self.db.query_one('SELECT owner,conversation,ref,bytes,digest FROM receipts WHERE task=?',
                                        (job.task,))
        require(data == job.payload and saved.rows == ((f'root-{job.task}', job.conversation, job.tool_ref,
                                                       len(data), sha256(data).hexdigest()),),
                f'end-of-wave file/row mismatch: {job.task}')


class MixedCatalog(FixtureCatalog):
    definition = replace(FixtureCatalog.definition, tool_ids=(TOOL,))
    model = replace(FixtureCatalog.model, supports_tool_calling=True)

    def __init__(self, storage):
        repo, cache = InMemoryToolRepository(), ToolSchemaCache()
        repo.add(LocalToolDefinition(TOOL, 'Verify the local benchmark record.', storage.round_trip, group='benchmark'))
        cache.register_generator(OpenAIResponsesSchemaGenerator())
        gateway = LocalToolGatewayImpl(LocalToolService(repo, cache))
        self.list_tools, self.get_tool, self.execute_tool = gateway.list_tools, gateway.get_tool, gateway.execute_tool


def texts(item):
    value = item.get('content', ())
    if isinstance(value, str):
        return (value,)
    return tuple(block['text'] for block in value if isinstance(block, dict) and isinstance(block.get('text'), str))


class MixedResponses(LocalResponses):
    """Only protocol transport/model behavior is simulated; second response requires adopted tool output."""

    def __init__(self, storage, latency_ms):
        super().__init__(latency_ms)
        self.storage = storage

    async def request(self, *, rendered_messages, http_trace_context, tools, **_):
        job = self.storage.jobs[http_trace_context.task_id]
        items = rendered_messages.input
        # User projection prepends a provenance header on its own line; the fixed
        # fixture bodies are single-line. Do not confuse that header with lost history.
        words = [text.rpartition('\n')[2] if item.get('role') == 'user' else text
                 for item in items for text in texts(item)]
        hist = [word for word in words if word.startswith('hist/')]
        require(hist == [history_text(job.task, i, role) for i in range(job.pairs) for role in ('u', 'a')],
                'missing history or cross-owner render')
        require(f'question::{job.task}::end' in words and [tool['name'] for tool in tools] == [TOOL],
                'wrong user or unexpected tool schema')
        job.calls += 1
        require(job.calls in (1, 2), 'unexpected extra protocol attempt')
        self.calls += 1
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        stage = job.calls
        job.mark(f'model{stage}')
        try:
            if self.hold is not None and stage == 1:
                await self.hold.wait()
            await asyncio.sleep(self.latency)
            outputs = [item for item in items if item.get('type') == 'function_call_output']
            if stage == 1:
                require(not outputs and job.tool_ref is None, 'first request already has a tool result')
                item = {'type': 'function_call', 'id': f'fc-{job.task}', 'call_id': f'call-{job.task}',
                        'name': TOOL, 'arguments': '{}', 'status': 'completed'}
            else:
                calls = [item for item in items if item.get('type') == 'function_call' and item.get('name') == TOOL]
                require(job.tool_ref and len(outputs) == len(calls) == 1
                        and outputs[0]['call_id'] == calls[0]['call_id'] == job.tool_ref
                        and isinstance(outputs[0]['output'], str) and not outputs[0]['output'].startswith('[ERROR]')
                        and job.receipt in outputs[0]['output'],
                        f'second request did not receive its tool result: {job.task}')
                item = {'type': 'message', 'id': f'msg-{job.task}', 'role': 'assistant', 'status': 'completed',
                        'content': [{'type': 'output_text', 'text': job.answer, 'annotations': []}]}
            return {'id': f'resp-{job.task}-{stage}', 'status': 'completed', 'output': [item]}
        finally:
            job.mark(f'reply{stage}')
            self.inflight -= 1


async def seed(h, storage, key, pairs):
    """Seed real persisted history before the start gate. Not a timed model conversation."""
    req = h.request(key)
    conv = create_conversation(GENERAL_TEMPLATE_ID, (TOOL,))
    conv.append_message(AgentDefinitionMessage(agent_definition_id=req.agent_definition_id))
    for i in range(pairs):
        conv.append_message(UserMessage(content=(TextPart(history_text(key, i, 'u')),)))
        conv.append_message(AssistantMessage(content=(TextPart(history_text(key, i, 'a')),),
                                             source_provider=API_FORMAT_OPENAI_RESPONSES))
    await h.conversations.create(conv, task_id=key, thread_id=req.thread_id, agent_id=req.agent_definition_id,
                                 agent_instance_id=req.root_instance_id)
    # Names are hashes of runner-generated keys; the model cannot select a path.
    job = Job(key, conv.id, h.cwd / (sha256(key.encode()).hexdigest() + '.bin'), pairs)
    storage.jobs[key] = job
    return replace(req, conversation_id=conv.id), job


async def validate(h, job, result):
    require((result.task_id, result.instance_id, result.conversation_id) ==
            (job.task, f'root-{job.task}', job.conversation), 'wrong result identity')
    instance = await h.runtime.aget_agent_instance(result.instance_id)
    task = await h.runtime.aget_task(job.task)
    require(instance.status == 'ready' and not instance.pending_user_messages and task.status == 'unfinished'
            and instance.conversation_id == job.conversation, 'bad final lifecycle')
    conv = await h.conversations.get(job.conversation)
    require([m.TYPE for m in conv.messages] == ['agent_definition', *(['user', 'assistant'] * job.pairs),
                                                'user', 'assistant', 'tool', 'assistant'], 'wrong saved messages')
    for i in range(job.pairs):
        for off, role in ((1, 'u'), (2, 'a')):
            require(conv.messages[2*i + off].content[0].text == history_text(job.task, i, role), 'history changed')
    user, use, tool, final = conv.messages[-4:]
    require(user.content[0].text == f'question::{job.task}::end' and len(use.content) == len(tool.results) == 1
            and use.content[0].name == TOOL and use.content[0].tool_use_id == tool.results[0].tool_use_id == job.tool_ref
            and not tool.results[0].is_error and any(job.receipt in p.text for p in tool.results[0].output)
            and final.content[0].text == job.answer and job.calls == 2, 'invalid saved tool chain')
    require(not await h.conversations.list_pending_tool_results(conv.id, len(conv.messages) - 3),
            'provisional result not cleared after ToolMessage save')
    events = await h.comm.alist_messages(result.communication_stream_id)
    pair = [e for e in events if e.type in ('tool.call.started', 'tool.call.completed')]
    require([e.seq for e in events] == list(range(1, len(events) + 1))
            and all(e.metadata.get('task_id') == job.task for e in events)
            and {'agent.task.started', 'llm.request.started', 'user.message.accepted', 'agent.task.paused'}
            <= {e.type for e in events}
            and [e.type for e in pair] == ['tool.call.started', 'tool.call.completed']
            and all(e.source == 'tool_dispatcher' and e.correlation_id == job.tool_ref
                    and e.payload.get('source') == 'local' and e.payload.get('tool_name') == TOOL for e in pair)
            and pair[1].payload.get('success') is True, 'missing, rejected or crossed dispatcher events')
    return tuple(e.type for e in events)
