"""Check the prompt portion of real local Agent turns. No HTTP, external MCP, account or model.

The catalogs and transport are fixtures. The engine, resolver, MCP summary adapter,
FileIo scan, HOT stores and turn readback are real. A blocked worker must receive an
ack from the owner loop: thread counts or a fast execution alone are not evidence.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import ExitStack
from dataclasses import replace
import json
import logging
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
from unittest.mock import patch

from benchmark_agent_turns import FixtureCatalog, Harness, LocalResponses, require
from agent_runtime.agent import agent_execution_engine as engine_module
from agent_runtime.agent_definition.agent_definition import AgentDefinition, McpToolBinding, SystemPromptSegment
from agent_runtime.llm_client import request_definitions
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_gateway_impl import McpClientGatewayImpl
from agent_runtime.prompt_template import prompt_variables


class Guard:
    def __init__(self):
        self.loop = asyncio.get_running_loop()
        self.owner = threading.get_ident()
        self.work, self.local = Counter(), Counter()
        self.failed = []

    def check(self, ok, reason):
        if not ok:
            self.failed.append(reason)  # Fail the probe even when an optional catalog catches an error.
            raise AssertionError(reason)

    def worker(self, label):
        self.check(threading.get_ident() != self.owner, f'{label}: ran on event loop')
        self.work[label] += 1
        if self.work[label] == 1:
            ack = threading.Event()
            self.loop.call_soon_threadsafe(ack.set)
            self.check(ack.wait(5), f'{label}: event loop could not acknowledge while worker waited')

    def owner_loop(self, label):
        self.check(threading.get_ident() == self.owner and asyncio.get_running_loop() is self.loop,
                   f'{label}: wrong owner loop')
        self.local[label] += 1


class Catalog(FixtureCatalog):
    definition = replace(FixtureCatalog.definition, system_prompt=(SystemPromptSegment(template_id='probe-body'),),
                         skill_ids=('probe-skill',), available_sub_agent_ids=('probe-child',),
                         mcp_tools=(McpToolBinding('probe-service', ('lookup',)),))

    def __init__(self, guard):
        self.g = guard
        self.body = 'body-v1 :: {{unknown_slot}}'
        self.services_present = True
        self.skill_text = 'skill-v1'

    def get_agent_definition(self, agent_id):
        self.g.worker('agent')
        if agent_id == 'probe-child':
            return AgentDefinition(agent_id=agent_id, description='child-description')
        return super().get_agent_definition(agent_id)

    def get_snippet(self, template_id):
        self.g.worker('snippet')
        return SimpleNamespace(text=self.body) if template_id == 'probe-body' else super().get_snippet(template_id)

    def list_tools(self, **options):
        self.g.worker('tools')
        return super().list_tools(**options)

    def resolve_provider_model(self, provider_id, binding_id):
        self.g.worker('model')
        return super().resolve_provider_model(provider_id, binding_id)

    def get_settings(self):
        self.g.worker('skill-settings')
        return SimpleNamespace(skills_dir='')

    def list_skills(self):
        self.g.worker('skills')
        return [SimpleNamespace(skill_id='probe-skill', description=self.skill_text, directory_path='fixture-skills')]

    def list_services(self):
        self.g.worker('mcp-definitions')
        return [SimpleNamespace(service_id='probe-service', name='probe', description='service-description',
                                transport_type='stdio', enabled=True, group='default')] if self.services_present else []

    def get_service(self, service_id):
        self.g.worker('mcp-validate')
        require(self.services_present and service_id == 'probe-service', 'unexpected MCP lookup')

    def get_connection_status(self, service_id):
        self.g.owner_loop('mcp-status')
        return SimpleNamespace(connected=True, status='connected', last_error=None, retry_attempt=0, next_retry_at=None)

    def get_tool_summaries(self, service_id):
        self.g.owner_loop('mcp-metadata')
        return [SimpleNamespace(name='lookup', description='tool-description')]


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from strings(item)


class Capture(LocalResponses):
    def __init__(self, guard):
        super().__init__(0)
        self.g = guard
        self.payloads = {}

    async def request(self, *, rendered_messages, http_trace_context, **kw):
        self.g.owner_loop('transport')
        self.payloads[http_trace_context.task_id] = '\n'.join(strings(rendered_messages.input))
        return await super().request(rendered_messages=rendered_messages, http_trace_context=http_trace_context, **kw)


def add_tree(root):
    for relative in ('a/.git/forbidden', 'z/.git/forbidden', 'node_modules/forbidden/.git', '.venv/forbidden/.git'):
        (root / relative).mkdir(parents=True)
    (root / 'linked-worktree').mkdir()
    (root / 'linked-worktree/.git').write_text('gitdir: elsewhere', encoding='utf-8')


async def scenario(root):
    g = Guard()
    c = Catalog(g)
    transport = Capture(g)
    gateway = McpClientGatewayImpl(c, c, metadata_registry=c, snapshot_repository=None, metadata_refresh_manager=None)
    h = Harness(root, SimpleNamespace(slots=2, model_ms=0, communication='sqlite'), 1, catalog=c,
                transport=transport, skill_gateway=c, mcp_gateway=gateway)
    scan_owners = []
    original_iter = h.files.iter_dir
    async def observe_scan(path, *, predicate, ctx, **kw):
        g.owner_loop('scan-submit')
        require(ctx.caller_id == 'agent.prompt', 'instance ID leaked into cumulative caller metrics')
        scan_owners.append(ctx.trace_id)
        def checked(entry):
            g.worker('scan-predicate')
            g.check(entry.name != 'forbidden', 'pruned subtree was entered')
            return predicate(entry)
        async for batch in original_iter(path, predicate=checked, ctx=ctx, **kw):
            yield batch

    async def turn(key):
        result = await h.engine.run_root_agent(h.request(key))
        await h.validate(key, result)
        text = transport.payloads[key]
        require('child-description' in text and '{{unknown_slot}}' in text, 'lost child or unknown variable')
        require('当前可用工具权限列表：[]' in text, 'wrong role permission line')
        return text

    def checked(label, fn):
        def invoke(*args, **kw):
            g.worker(label)
            return fn(*args, **kw)
        return invoke

    try:
        with ExitStack() as stack:
            stack.enter_context(patch.object(h.files, 'iter_dir', observe_scan))
            stack.enter_context(patch.object(prompt_variables, 'discover_git_roots_under',
                                            side_effect=AssertionError('SDK path must not do a fallback os.walk')))
            stack.enter_context(patch.object(engine_module._PreparedAgentPrompt, 'render',
                checked('render', engine_module._PreparedAgentPrompt.render)))
            stack.enter_context(patch.object(request_definitions, '_finish', checked('fingerprint', request_definitions._finish)))
            async with asyncio.timeout(40):
                plain = await turn('plain')
                require(not scan_owners and 'body-v1' in plain and 'tool-description' in plain, 'unused slot performed I/O or lost MCP')
                c.body = 'body-v2 :: {{unknown_slot}}'
                c.services_present = False
                # The slot comes from an appended skill description, not from the Agent template.
                c.skill_text = 'BEGIN[{{git_repo_roots}}]END'
                empty = await turn('empty')
                require(scan_owners == ['root-empty'] and 'body-v2' in empty and 'BEGIN[]END' in empty
                        and 'service-description' not in empty, 'stale definition, missing-service or empty-scan regression')
                await asyncio.to_thread(add_tree, h.cwd)
                c.services_present = True
                full = await turn('nested')
                expected = '\n'.join(f'- `{h.cwd / name}`' for name in ('a', 'z'))
                require(scan_owners == ['root-empty', 'root-nested'] and f'BEGIN[{expected}]END' in full,
                        'expected precisely two sorted real roots, no worktree file or pruned root')
                require('tool-description' in full, 'restored MCP binding not visible')
        expected_workers = {'agent', 'snippet', 'tools', 'model', 'skill-settings', 'skills', 'mcp-definitions',
                            'mcp-validate', 'scan-predicate', 'render', 'fingerprint'}
        require(not g.failed and set(g.work) == expected_workers and g.work['mcp-definitions'] == 3
                and g.work['mcp-validate'] == 2 and g.local['mcp-status'] == 2 and g.local['mcp-metadata'] == 2
                and g.local['transport'] == 3, 'missing boundaries or duplicated catalog reads')
        return {'real_turns_read_back': 3, 'acknowledged_worker_stages': sorted(g.work),
                'scan_owners': scan_owners, 'owner_loop_calls': dict(g.local), 'e2e': False}
    finally:
        await h.close()


if __name__ == '__main__':
    logging.basicConfig(level=logging.ERROR)
    with tempfile.TemporaryDirectory(prefix='agent-prompt-offload-') as tmp:
        print(json.dumps(asyncio.run(scenario(Path(tmp)))), flush=True)
