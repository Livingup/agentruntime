"""Task-scoped process log projection tested against the real LocalFileIO SDK, not mock files."""
import asyncio
import json
import re
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI

from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine
from agent_runtime.agent.agent_runtime_config import AgentRuntimeStateConfig
from agent_runtime.agent.orchestrator_process_logger import OrchestratorProcessLogger
from agent_runtime.agent.tool_dispatch.tool_dispatcher import ToolDispatchResult
from agent_runtime.agent_definition.agent_definition import AgentDefinition, SystemPromptSegment
from agent_runtime.config import _build_agent_runtime_state_config
from agent_runtime.conversation_message.message.models import (
    AssistantMessage, Conversation, LocalAgentMessage, RemoteAgentMessage, SystemMessage, TextPart, ThinkingPart,
    ToolMessage, ToolResultPart, ToolUsePart, UserMessage,
)
from agent_runtime.file_io import BackpressurePolicy, Durability, FileIoFactory
from agent_runtime.llm_client.llm_protocol_clients import LlmRequestCancelled
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
from agent_runtime.task_orchestration.north_gateway.task_orchestration_gateway_impl import TaskOrchestrationGatewayImpl
from agent_runtime.task_orchestration.north_gateway.task_orchestration_rest_adapter import create_task_orchestration_router
from agent_runtime.tool.tool_execution_models import BaseToolResult, LoopControl


ORCH = AgentDefinition(agent_id='custom-orchestrator', tool_ids=('orchestration_search',))


def _bind(logger, task='task-demo'):
    return logger.bind(task, ORCH.agent_id, ORCH)


async def _tool(log, name, args=None, *, out=None, error=None, part_error=None):
    use = ToolUsePart(
        'hidden-provider-call-id',
        name,
        {**(args or {}), 'call_id': 'hidden-call-id', 'problem_id': 'hidden-focus-id', 'type': 'write'},
    )
    result = BaseToolResult(success=not error, output=out, error_code='E_TEST' if error else None, error_message=error)
    part = ToolResultPart(use.tool_use_id, bool(error) if part_error is None else part_error, (TextPart('hidden-raw-result'),))
    await log.record_tool_batch((use,), ToolMessage(results=(part,)), (result,))


def test_config_follows_explicit_trace_root(tmp_path):
    trace = tmp_path / 'traces'
    assert AgentRuntimeStateConfig(trace_dir=str(trace)).orchestrator_log_dir == str(tmp_path / 'orchestrator-logs')
    assert _build_agent_runtime_state_config({'trace_dir': str(trace)}).orchestrator_log_dir == str(tmp_path / 'orchestrator-logs')
    assert _build_agent_runtime_state_config({'orchestrator_log_dir': 'custom'}).orchestrator_log_dir == 'custom'
    with pytest.raises(ValueError):
        AgentRuntimeStateConfig(orchestrator_log_dir=' ')


@pytest.mark.asyncio
async def test_real_sdk_channels_off_loop_and_reopen(tmp_path, monkeypatch):
    root = tmp_path / 'nested' / 'process'
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(root, file_io_service=io, max_open_channels=1)
        real_open = io.open_append_channel_sync
        owner = threading.get_ident()
        configs = []

        def observe(path, config):
            assert threading.get_ident() != owner
            configs.append(config)
            return real_open(path, config)

        monkeypatch.setattr(io, 'open_append_channel_sync', observe)
        log = _bind(logger)
        await log.incoming(UserMessage(content=(TextPart('first wake'),)))
        await _tool(log, 'focus', {'title': 'first focus'})
        await _bind(logger, 'other').incoming(UserMessage(content=(TextPart('other wake'),)))
        await log.incoming(UserMessage(content=(TextPart('second wake'),)))
        assert len(io.list_append_channels()) == 1
        await logger.close()
        assert not io.list_append_channels() and not io.is_closed
        # A new logger/process cannot rely on a per-run header cache.
        another = OrchestratorProcessLogger(root, file_io_service=io)
        await _tool(_bind(another), 'resolve', {'outcome': 'solved', 'conclusion': 'verified'})
        await another.close()
    assert len(configs) == 4
    assert all(c.durability == Durability.BUFFERED and c.backpressure == BackpressurePolicy.DROP_OLDEST
               and c.flush_interval_ms == 50 and c.rotation is None for c in configs)
    assert {p.name for p in root.iterdir()} == {'task-demo.md', 'other.md'}
    text = (root / 'task-demo.md').read_text(encoding='utf-8')
    assert text.count('# 中枢大脑过程日志') == 1
    assert '任务 ID：task-demo' in text
    assert re.search(r'开始时间：\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', text)
    assert text.index('first wake') < text.index('first focus') < text.index('second wake') < text.index('resolve')


@pytest.mark.asyncio
async def test_zero_writes_for_non_orchestrators_and_suppressed_facts(tmp_path):
    root = tmp_path / 'process'
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(root, file_io_service=io)
        for role in ('problem-worker', 'Scout', 'plain-agent', 'task-orchestrator'):
            assert logger.bind('task-demo', role, AgentDefinition(agent_id=role)) is None
        assert logger.bind('task-demo', 'problem-worker', ORCH) is None
        assert logger.bind('task-demo', 'plain-agent', None) is None
        assert logger.bind('task-demo', 'task-orchestrator', None) is not None
        templated = AgentDefinition(agent_id='custom', general_system_prompt=SystemPromptSegment(template_id='runtime.task_orchestrator'))
        log = logger.bind('task-demo', templated.agent_id, templated)
        assert log is not None and OrchestratorProcessLogger(root, enabled=False).bind('task-demo', 'custom', ORCH) is None
        await log.incoming(SystemMessage(content=(TextPart('private prompt'),)))
        await log.incoming(AssistantMessage(source_provider='test', content=(ThinkingPart('hidden thought'),)))
        excluded_tools = (
            'file_read', 'file_read_line_slice', 'image_read', 'context_document_discover',
            'orchestration_search', 'orchestration_get_digest',
            'list_subagents', 'get_agent_status',
            'terminal_create', 'terminal_execute_command', 'terminal_read_output', 'terminal_list',
            'web_search', 'read_url_context',
            'pause_task', 'end_task', 'fail_task', 'unknown_tool',
        )
        for name in excluded_tools:
            await _tool(log, name, out={'content': 'sensitive data'})
            await _tool(log, name, error='failed read or control')
        await _tool(log, 'mcp_call_tool', {'service_id': 'lacp', 'tool_name': 'lacp_discover', 'arguments': '{}'}, out={'peers': []})
        await log.boundary('PAUSE', 'await user')
        await log.boundary('TASK COMPLETED', 'done')
        await log.boundary('TASK FAILED', 'boom')
        await log.boundary('INTERRUPTED', 'cancelled')
        await log.boundary('ASSISTANT_TEXT (no tool)', 'plain text')
        await logger.close()
        assert not io.list_append_channels() and not root.exists()


@pytest.mark.asyncio
async def test_communication_and_verbatim_message_user_projection(tmp_path):
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path, file_io_service=io)
        log = _bind(logger)
        peer = dict(sender_name='Reviewer', sender_instance_id='agent-instance-a1b2c3', target_instance_id='root')
        await log.incoming(UserMessage(content=(TextPart('<p>Hello &amp; welcome</p>'),)))
        await log.incoming(LocalAgentMessage(content=(TextPart('local reply'),), **peer))
        await log.incoming(RemoteAgentMessage(content=(TextPart('<p>remote reply</p>'),), **peer))
        await _tool(
            log,
            'message_user',
            {
                'action': 'request_response',
                'text_format': 'html',
                'message': '<p>Approve?</p>\n<p>Line2</p>',
                'options': [{'label': 'Proceed', 'description': 'Continue work'}],
            },
        )
        await _tool(log, 'message_user', {'action': 'notify', 'message': 'bad delivery'}, error='offline')
        await _tool(
            log,
            'create_subagent',
            {'agent_definition_id': 'Scout', 'llm_policy_group_id': 'null', 'initial_message': 'find it'},
            error='LLM 执行策略组不存在: null',
        )
        await _tool(
            log,
            'create_subagent',
            {'agent_definition_id': 'Scout', 'initial_message': 'find it'},
            out={'child_agent_instance_id': 'agent-instance-f00abc', 'status': 'created'},
        )
        await _tool(
            log,
            'send_agent_message',
            {'to_agent_instance_id': 'agent-instance-f00abc', 'content': 'follow up'},
            out={'delivery': 'accepted'},
        )
        await _tool(
            log,
            'end_subagent',
            {'child_agent_instance_ids': ['agent-instance-f00abc'], 'reason': 'done'},
            out={'success_count': 1, 'failed_count': 0},
        )
        await _tool(
            log,
            'mcp_call_tool',
            {
                'service_id': 'lacp',
                'tool_name': 'lacp_send_message',
                'arguments': json.dumps({'to_instance_id': 'remote-peer', 'content': 'handover', 'api_key': 'never-key'}),
            },
            out={'delivery': 'accepted'},
        )
        await _tool(log, 'file_create', {'path': 'src/bad.py', 'content': 'print(1)'}, out={'created': True})
        await _tool(log, 'file_modify', {'path': 'src/bad.py', 'edits': []}, out={'modified': True})
        await log.incoming(UserMessage(content=(TextPart('Authorization: Bearer never-auth\napi_key=never-token\n{"raw": "keep-text"}'),)))
        await log.incoming(UserMessage(content=(TextPart('z' * 6001),)))
        await logger.close()

    text = (tmp_path / 'task-demo.md').read_text(encoding='utf-8')
    markers = (
        '## 用户消息',
        '## 子 Agent 消息 [Reviewer a1b2c3]',
        '## 远程 Agent 消息 [Reviewer a1b2c3]',
        '### 中枢大脑调用 `message_user`',
        '- **调用结果**：已发送',
        '- **调用结果**：失败（E_TEST: offline）',
        '### 中枢大脑调用 `create_subagent`',
        '### 中枢大脑调用 `send_agent_message`',
        '### 中枢大脑调用 `end_subagent`',
        '### 中枢大脑调用 `lacp_send_message`',
        '### 中枢大脑调用 `file_create`',
        '### 中枢大脑调用 `file_modify`',
    )
    assert [text.index(s) for s in markers] == sorted(text.index(s) for s in markers)
    for allowed in (
        '<p>Hello &amp; welcome</p>',
        '<p>Approve?</p>\n<p>Line2</p>',
        '<p>remote reply</p>',
        'local reply',
        '"llm_policy_group_id": "null"',
        '"error_message": "LLM 执行策略组不存在: null"',
        '"child_agent_instance_id": "agent-instance-f00abc"',
        '"delivery": "accepted"',
        '"success_count": 1',
        '"to_instance_id": "remote-peer"',
        '"api_key": "[redacted]"',
        '"path": "src/bad.py"',
        '{"raw": "keep-text"}',
        'z' * 6001,
    ):
        assert allowed in text
    for suppressed in ('request_response', 'text_format', 'Proceed', 'Continue work', 'never-', 'hidden-', '[truncated;'):
        assert suppressed not in text


# Fabricated lexical fixtures only; none came from a provider, account, or environment.
@pytest.mark.parametrize('candidate', [
    pytest.param('sk-proj-' + 'Demo_0-' * 8, id='openai-project'),
    pytest.param('sk-ant-api03-' + 'Demo-0_' * 8, id='anthropic'),
    pytest.param('AIza' + 'D3m0_' * 7, id='gemini-api'),
    pytest.param('AQ.' + 'D3m0_' * 8, id='google-authorization'),
    pytest.param('ya29.' + 'fake_value-' * 4, id='google-oauth-access'),
    pytest.param('1//' + 'fake_value-' * 4, id='google-oauth-refresh'),
    pytest.param('abcd' * 8 + '.' + 'Demo2026' * 2, id='zhipu-key-pair'),
    pytest.param('eyJ' + 'FakeHeader.OnlyFakeClaims.NotASignature', id='codex-jwt'),
    pytest.param('rt_' + 'fake_value-' * 4, id='codex-refresh'),
])
@pytest.mark.asyncio
async def test_standalone_credentials_are_scrubbed_from_every_narrative(tmp_path, candidate):
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path, file_io_service=io)
        log = _bind(logger)
        demo = f'普通文本{candidate}已轮换'
        await log.incoming(UserMessage(content=(TextPart(demo),)))
        await _tool(log, 'message_user', {'action': 'notify', 'message': f'<b>{demo}</b>'})
        await _tool(log, 'orchestration_mutate_plan', {'rationale': demo}, out={'warnings': [demo]})
        await _tool(log, 'orchestration_adjudicate', {'action': 'REQUEST_CHANGES'}, error=demo)
        await logger.close()
    text = (tmp_path / 'task-demo.md').read_text(encoding='utf-8')
    assert candidate not in text
    assert text.count('普通文本[redacted]已轮换') == 5


@pytest.mark.asyncio
async def test_scrub_keeps_the_surrounding_report_and_never_truncates_long_text(tmp_path):
    safe = 'checksum ' + 'abcd' * 8 + ', module agent_runtime.py, revision r12'
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path, file_io_service=io)
        log = _bind(logger)
        await log.incoming(UserMessage(content=(TextPart(safe),)))
        await log.incoming(UserMessage(content=(TextPart('https://example.invalid/?key=demo-opaque-value'),)))
        await log.incoming(UserMessage(content=(TextPart('OPENAI_API_KEY=demo-labeled-value&demo-suffix'),)))
        await log.incoming(UserMessage(content=(TextPart('a ' * 3500 + 'AIza' + 'Demo_' * 7 + ' tail-kept'),)))
        await logger.close()
    text = (tmp_path / 'task-demo.md').read_text(encoding='utf-8')
    assert safe in text and '[truncated;' not in text and 'a ' * 3500 in text and 'tail-kept' in text
    assert '[redacted]' in text and not any(s in text for s in ('demo-opaque', 'demo-labeled', 'demo-suffix'))
    assert 'AIza' not in text and 'Demo_' not in text


@pytest.mark.asyncio
async def test_plan_focus_resolve_json_projection_and_read_exclusion(tmp_path):
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path, file_io_service=io)
        log = _bind(logger)
        await _tool(log, 'orchestration_manage_charter', {
            'action': 'INIT', 'title': 'Delivery', 'objective': 'Ship',
            'rationale': 'customer request', 'acceptance_criteria': [{'id': 'AC1', 'description': 'verified'}],
        })
        await _tool(log, 'orchestration_mutate_plan', {
            'rationale': 'updated objective',
            'ops': [
                {'op_type': 'REVISE', 'node_id': 'P4', 'status': 'TODO', 'execution_mode': 'restart'},
                {'op_type': 'AMEND', 'node_id': 'P7', 'status': 'DONE'},
            ],
        }, out={
            'status_changes': [{'node_id': 'P4', 'previous_status': 'DONE', 'status': 'TODO'}],
            'warnings': ['pending dependencies'],
            'cancelled_assignment_ids': ['R2'],
            'invalidated_claim_ids': ['C5'],
            'turn_digest': 'never-digest',
        })
        for action in ('BIND', 'ATTACH_INSTANCE', 'MARK_SYNCED', 'CANCEL'):
            await _tool(
                log,
                'orchestration_bind_assignment',
                {'action': action, 'node_id': 'P4', 'assignment_id': 'R9'},
                out={'work_order_markdown': 'never-duplicate-work-order', 'assignment_id': 'R9'},
            )
        await _tool(log, 'orchestration_adjudicate', {'action': 'REQUEST_CHANGES', 'reject_reason': 'test gap'}, error='wrong revision')
        await _tool(log, 'focus', {'title': 'review code'}, out={'problem_id': 'focus-1', 'type': 'keep-nested'})
        await _tool(log, 'resolve', {'outcome': 'solved', 'conclusion': 'verified'}, out={'resolved': True})
        await _tool(log, 'file_read', out='never-file')
        await _tool(log, 'file_read', out={'body': 'never-file'}, error='missing\nfile')
        await logger.close()

    text = (tmp_path / 'task-demo.md').read_text(encoding='utf-8')
    for allowed in (
        '### 中枢大脑调用 `orchestration_manage_charter`',
        '### 中枢大脑调用 `orchestration_mutate_plan`',
        '```json',
        '"op_type": "REVISE"',
        '"execution_mode": "restart"',
        '"warnings": [',
        'pending dependencies',
        '### 中枢大脑调用 `orchestration_bind_assignment`',
        '"action": "BIND"',
        '"action": "ATTACH_INSTANCE"',
        '"action": "MARK_SYNCED"',
        '"action": "CANCEL"',
        '### 中枢大脑调用 `orchestration_adjudicate`',
        '"reject_reason": "test gap"',
        '"success": false',
        '"error_message": "wrong revision"',
        '### 中枢大脑调用 `focus`',
        '"title": "review code"',
        '### 中枢大脑调用 `resolve`',
        '"outcome": "solved"',
        '"conclusion": "verified"',
    ):
        assert allowed in text
    assert not any(s in text for s in ('never-', 'hidden-', 'file_read', 'work_order_markdown', 'turn_digest', 'call_id', '"type": "write"'))


@pytest.mark.asyncio
async def test_empty_file_concurrent_first_use_and_failed_io(tmp_path):
    path = tmp_path / 'task-demo.md'
    path.touch()
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path, file_io_service=io)
        await asyncio.gather(*(_tool(_bind(logger), 'focus', {'title': f'item {i}'}) for i in range(20)))
        assert len(io.list_append_channels()) == 1
        await logger.close()
        # An unwritable path cannot fail the actual agent turn.
        broken = OrchestratorProcessLogger(path, file_io_service=io)
        await _tool(_bind(broken), 'focus', {'title': 'ignored'})
        await broken.close()
    text = path.read_text(encoding='utf-8')
    assert text.count('# 中枢大脑过程日志') == 1 and text.count('### 中枢大脑调用 `focus`') == 20


@pytest.mark.asyncio
async def test_lru_recovers_after_open_fails_after_eviction(tmp_path, monkeypatch):
    async with FileIoFactory.create() as io:
        log = OrchestratorProcessLogger(tmp_path, file_io_service=io, max_open_channels=2)
        real_open = io.open_append_channel_sync

        def open_or_fail(path, config):
            if path.stem == 'blocked':
                raise PermissionError('unavailable')
            return real_open(path, config)

        monkeypatch.setattr(io, 'open_append_channel_sync', open_or_fail)
        for task in ('first', 'second', 'blocked', 'recovered'):
            await _tool(_bind(log, task), 'focus', {'title': task})
        assert set(io.list_append_channels()) == {'orchestrator-log-0', 'orchestrator-log-1'}
        await log.close()
    assert '### 中枢大脑调用 `focus`' in (tmp_path / 'recovered.md').read_text(encoding='utf-8')


@pytest.mark.asyncio
async def test_rest_streams_utf8_and_does_not_create_absent_logs(tmp_path):
    async with FileIoFactory.create() as io:
        logger = OrchestratorProcessLogger(tmp_path / 'logs', file_io_service=io)
        app = FastAPI()
        app.include_router(create_task_orchestration_router(TaskOrchestrationGatewayImpl(None, logger.read)),
                           prefix='/api/task-orchestration')
        url = '/api/task-orchestration/tasks/task-demo/process-log'
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.get(url)).status_code == 404 and not (tmp_path / 'logs').exists()
            assert (await client.post(url)).status_code == 405
            await _bind(logger).incoming(UserMessage(content=(TextPart('叙事'),)))
            await logger.close()
            response = await client.get(url)
            assert response.status_code == 200 and response.headers['content-type'].startswith('text/markdown')
            assert '叙事' in response.text
            assert response.content == (tmp_path / 'logs/task-demo.md').read_bytes()


class _ScriptedProvider:
    def __init__(self, responses):
        self.responses = iter(responses)

    async def send_prompt(self, request):
        response = next(self.responses)
        if isinstance(response, BaseException):
            raise response
        return LlmPromptResponse(raw_response={'secret': 'never-provider-envelope'},
                                 assistant_message=AssistantMessage(content=response, source_provider=request.resolved_model.api_format))


def _live_engine(root, io, service, responses, outcomes, role='agent-timeout'):
    # Reuse the same deterministic model registry, trace/publisher and in-memory repository
    # collaborators as the engine's existing pause lifecycle regression suite.
    from test_pause_task_timeout import _ConversationRepository, _LlmRegistryGateway, _NoopTraceRecorder, _RecordingEventPublisher

    definition = AgentDefinition(agent_id=role, tool_ids=tuple(outcomes))
    details = {n: SimpleNamespace(tool_name=n, category='business') for n in outcomes}
    conversation = Conversation(id='conversation-timeout', general_system_prompt_template_id='runtime.general')
    conversation.append_message(UserMessage(content=(TextPart('never-historical-replay'),)))

    async def dispatch(*, tool_use, **kwargs):
        result = outcomes[tool_use.name]
        return ToolDispatchResult(tool_name=tool_use.name, source='local', tool_result=result,
                                  result_part=ToolResultPart(tool_use.tool_use_id, not result.success, (TextPart('never-backend-payload'),)))

    return AgentExecutionEngine(
        runtime_gateway=service, agent_definition_gateway=SimpleNamespace(get_agent_definition=lambda _: definition),
        llm_registry_gateway=_LlmRegistryGateway(), conversation_repository=_ConversationRepository(conversation),
        local_tool_gateway=SimpleNamespace(get_tool=details.__getitem__, list_tools=lambda **_: tuple(details.values())),
        prompt_snippet_gateway=None, mcp_client_gateway=None, skill_gateway=None,
        llm_request_service=_ScriptedProvider(responses), tool_dispatcher=SimpleNamespace(dispatch_tool_call=dispatch),
        trace_recorder=_NoopTraceRecorder(), event_publisher=_RecordingEventPublisher(),
        orchestrator_process_logger=OrchestratorProcessLogger(root, file_io_service=io),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('terminal', ['complete', 'fail'])
async def test_real_engine_cross_wake_tool_batch_and_terminal(tmp_path, monkeypatch, terminal):
    from test_pause_task_timeout import _service_with_ready_instance

    # Terminal cleanup uses a process-global factory in production. No test may touch user terminals.
    cleanup = AsyncMock()
    monkeypatch.setattr(AgentExecutionEngine, '_delete_task_terminals', cleanup)
    root = tmp_path / 'process'
    service = _service_with_ready_instance()
    start = dict(agent_instance_id='agent-instance-timeout', communication_stream_id='stream-test')

    def call(name, **args):
        return ToolUsePart('raw-id-' + name, name, args)

    plan = 'orchestration_manage_charter'
    end = 'end_task' if terminal == 'complete' else 'fail_task'
    outcomes = {
        plan: BaseToolResult(output={'node_ids': ['P1'], 'warnings': ['budget warning']}),
        'file_read': BaseToolResult(output='never-file-content'),
        'bad_tool': BaseToolResult(success=False, error_code='E_DEMO', error_message='missing input'),
        end: BaseToolResult(
            output='verified terminal outcome' if terminal == 'complete' else 'Task marked as failed.',
            loop_control=LoopControl(decision=terminal, reason=f'{end}: verified terminal outcome'),
        ),
    }
    responses = [
        (ThinkingPart('never-thinking'), TextPart('first answer ' + 'x' * 715)),
        (TextPart('never-narrate-tool-preface'), call(plan, action='INIT', title='Ship', objective='Verify'),
         call('file_read'), call('bad_tool')),
        (call(end),),
    ]
    async with FileIoFactory.create() as io:
        engine = _live_engine(root, io, service, responses, outcomes)
        try:
            await engine.run_agent_instance_message(user_text='first wake', **start)
            assert not service.get_task('task-timeout').is_terminal
            service.enqueue_agent_instance_user_message('agent-instance-timeout', user_text='never-system', metadata={'source_type': 'system'})
            service.enqueue_agent_instance_user_message('agent-instance-timeout', user_text='peer evidence', metadata={
                'source_type': 'remote_agent', 'remote_agent': {'name': 'Reviewer', 'instance_id': 'agent-instance-abc123'}})
            await engine.run_agent_instance_message(user_text='second wake', **start)
            assert service.get_task('task-timeout').is_terminal
        finally:
            await engine.aclose()
        assert not io.list_append_channels() and not io.is_closed
    assert [p.name for p in root.iterdir()] == ['task-timeout.md']
    text = (root / 'task-timeout.md').read_text(encoding='utf-8')
    assert text.count('# 中枢大脑过程日志') == 1 and text.count('## 用户消息') == 2
    markers = (
        'first wake',
        '## 远程 Agent 消息 [Reviewer abc123]',
        'peer evidence',
        'second wake',
        '### 中枢大脑调用 `orchestration_manage_charter`',
        'budget warning',
    )
    assert [text.index(s) for s in markers] == sorted(text.index(s) for s in markers)
    for excluded in ('never-', 'raw-id', 'ASSISTANT_TEXT', 'PAUSE', 'file_read', 'bad_tool', 'TASK COMPLETED', 'TASK FAILED', end):
        assert excluded not in text
    cleanup.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('qualified', [False, True])
async def test_real_engine_scene_completion_after_pause(tmp_path, monkeypatch, qualified):
    from test_scene_task_completion import _CompletionHarness, ROOT_ID, SCENE_ID, TASK_ID

    harness = _CompletionHarness()
    service = harness.service
    cleanup = AsyncMock()
    monkeypatch.setattr(AgentExecutionEngine, '_delete_task_terminals', cleanup)
    root = tmp_path / 'process'
    async with FileIoFactory.create() as io:
        tools = {'orchestration_search': BaseToolResult()} if qualified else {}
        engine = _live_engine(root, io, harness.gateway, [(TextPart('paused response'),)], tools, role='root-agent')
        try:
            assert (await engine.complete_current_scene_task(SCENE_ID)).outcome == 'task_not_started'
            assert not root.exists()
            service.bind_agent_instance_conversation(ROOT_ID, 'conversation-timeout')
            await engine.run_agent_instance_message(agent_instance_id=ROOT_ID, user_text='wake',
                                                    communication_stream_id='scene-stream')
            assert not service.get_task(TASK_ID).is_terminal
            results = await asyncio.gather(*(engine.complete_current_scene_task(SCENE_ID) for _ in range(2)))
            assert sorted(r.outcome for r in results) == ['completed', 'task_ended']
            assert service.get_task(TASK_ID).status == 'completed'
        finally:
            await engine.aclose()
    cleanup.assert_awaited_once_with(TASK_ID)
    if not qualified:
        assert not root.exists()
    else:
        [path] = root.iterdir()
        assert path.name == TASK_ID + '.md'
        text = path.read_text(encoding='utf-8')
        assert '## 用户消息' in text and 'wake' in text
        assert 'PAUSE' not in text and 'TASK COMPLETED' not in text


@pytest.mark.asyncio
async def test_real_engine_interrupt_and_unqualified_role(tmp_path):
    from test_pause_task_timeout import _service_with_ready_instance

    args = dict(agent_instance_id='agent-instance-timeout', communication_stream_id='loop', user_text='queued input')
    async with FileIoFactory.create() as io:
        for qualified in (False, True):
            root = tmp_path / str(qualified)
            outcomes = {'orchestration_search': BaseToolResult()} if qualified else {}
            engine = _live_engine(root, io, _service_with_ready_instance(), [LlmRequestCancelled('native cancellation')], outcomes)
            try:
                await engine.run_agent_instance_message(**args)
            finally:
                await engine.aclose()
            if qualified:
                text = (root / 'task-timeout.md').read_text(encoding='utf-8')
                assert '## 用户消息' in text and 'queued input' in text
                assert 'INTERRUPTED' not in text and 'TASK FAILED' not in text
            else:
                assert not root.exists()
