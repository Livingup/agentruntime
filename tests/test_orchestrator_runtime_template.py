from __future__ import annotations

from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock
import pytest

from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.agent_definition.agent_definition import (
    DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
    AgentDefinition,
    SystemPromptSegment,
    default_general_system_prompt,
)
from agent_runtime.agent_definition.agent_definition_service import AgentDefinitionService
from agent_runtime.agent_definition.north_gateway.agent_definition_gateway_impl import (
    AgentDefinitionGatewayImpl,
)
from agent_runtime.agent_definition.north_gateway.agent_definition_rest_adapter import (
    create_agent_definition_router,
)
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    Conversation,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.focus_context.focus_service import FocusContextService
from agent_runtime.focus_context.inner_brain_runner import InnerBrainRunner
from agent_runtime.focus_context.job_scheduler import FocusJobScheduler
from agent_runtime.focus_context.models import FocusJob, Problem, Snapshot
from agent_runtime.focus_context import t0_extractor
from agent_runtime.focus_context.t2_compactor import T2CompactorRunner
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.request_definitions import RequestDefinitionResolver
from agent_runtime.prompt_template.runtime_templates import (
    AGENT_DEFINITION_GENERAL_PROMPT_PREFIX,
    GENERAL_TEMPLATE_ID,
    INNER_BRAIN_TEMPLATE_ID,
    ORCHESTRATOR_TEMPLATE,
    ORCHESTRATOR_TEMPLATE_ID,
    builtin_templates,
    install_initial_templates,
    resolve_conversation_general_prompt_ref,
)
from agent_runtime.subagent import subagent_runtime as sub_module


class _InMemoryAgentRepo:
    def __init__(self, items: list[AgentDefinition] | None = None):
        self._items = {item.agent_id: item for item in (items or ())}

    def find_all(self):
        return list(self._items.values())

    def find_by_id(self, agent_id: str):
        return self._items.get(agent_id)

    def save(self, definition: AgentDefinition):
        self._items[definition.agent_id] = definition

    def delete(self, agent_id: str) -> bool:
        return self._items.pop(agent_id, None) is not None

    def contains(self, agent_id: str) -> bool:
        return agent_id in self._items


class _FakePromptGateway:
    def __init__(self, snippets: dict[str, str] | None = None):
        self._snippets = dict(snippets or {})

    def list_snippets(self):
        return [NS(name=k, text=v) for k, v in self._snippets.items()]

    def get_snippet(self, name: str):
        if name not in self._snippets:
            raise KeyError(name)
        return NS(name=name, text=self._snippets[name])

    def create_snippet(self, req):
        self._snippets[req.name] = req.text

    def update_snippet(self, req):
        self._snippets[req.current_name] = req.new_text


def test_resolve_conversation_general_prompt_ref_and_install_initial_templates():
    orch_def = AgentDefinition(
        agent_id='task-orchestrator',
        general_system_prompt=SystemPromptSegment(template_id=ORCHESTRATOR_TEMPLATE_ID),
    )
    worker_def = AgentDefinition(
        agent_id='problem-worker',
        general_system_prompt=default_general_system_prompt(),
    )
    inline_def = AgentDefinition(
        agent_id='custom-inline',
        general_system_prompt=SystemPromptSegment(text='CUSTOM_INLINE_GENERAL_PROMPT'),
    )
    legacy_def = AgentDefinition(agent_id='legacy-no-field')

    assert resolve_conversation_general_prompt_ref(orch_def) == ORCHESTRATOR_TEMPLATE_ID
    assert resolve_conversation_general_prompt_ref(worker_def) == GENERAL_TEMPLATE_ID
    assert resolve_conversation_general_prompt_ref(inline_def) == f'{AGENT_DEFINITION_GENERAL_PROMPT_PREFIX}custom-inline'
    assert resolve_conversation_general_prompt_ref(legacy_def) == GENERAL_TEMPLATE_ID
    assert resolve_conversation_general_prompt_ref(None) == GENERAL_TEMPLATE_ID

    gateway = _FakePromptGateway({
        ORCHESTRATOR_TEMPLATE_ID: 'outdated orchestrator prompt',
        'runtime.web_search': 'custom web search prompt',
        'user.custom': 'keep me untouched',
    })
    install_initial_templates(gateway)
    templates = builtin_templates()
    assert ORCHESTRATOR_TEMPLATE_ID in templates
    assert gateway.get_snippet(ORCHESTRATOR_TEMPLATE_ID).text == ORCHESTRATOR_TEMPLATE
    assert gateway.get_snippet(GENERAL_TEMPLATE_ID).text == templates[GENERAL_TEMPLATE_ID]
    assert gateway.get_snippet(INNER_BRAIN_TEMPLATE_ID).text == templates[INNER_BRAIN_TEMPLATE_ID]
    # User-editable templates remain untouched once present.
    assert gateway.get_snippet('runtime.web_search').text == 'custom web search prompt'
    assert gateway.get_snippet('user.custom').text == 'keep me untouched'


def test_agent_definition_two_layer_general_system_prompt_roundtrip_and_rest():
    # Historical dict without general_system_prompt defaults to runtime.general
    loaded_legacy = AgentDefinition.from_dict('legacy-worker', {'agent_id': 'legacy-worker', 'system_prompt': []})
    assert loaded_legacy.general_system_prompt == SystemPromptSegment(template_id=DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID)
    assert loaded_legacy.to_dict()['general_system_prompt'] == {'template_id': DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID}

    inline_def = AgentDefinition(
        agent_id='inline-agent',
        general_system_prompt=SystemPromptSegment(text='INLINE_TOP_ENV'),
        system_prompt=(SystemPromptSegment(text='ROLE_BODY'),),
    )
    roundtrip = AgentDefinition.from_dict('inline-agent', inline_def.to_dict())
    assert roundtrip.general_system_prompt == SystemPromptSegment(text='INLINE_TOP_ENV')

    service = AgentDefinitionService(_InMemoryAgentRepo([loaded_legacy]))
    app = FastAPI()
    app.include_router(create_agent_definition_router(AgentDefinitionGatewayImpl(service)), prefix='/api/agents')
    client = TestClient(app)

    # Create defaults general_system_prompt to runtime.general
    create_resp = client.post('/api/agents', json={'agent_id': 'new-agent', 'system_prompt': [{'text': 'ROLE'}]})
    assert create_resp.status_code == 201
    assert create_resp.json()['general_system_prompt'] == {'template_id': DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID}

    # Update via subroute and verify enable/disable preserves general_system_prompt
    sub_put = client.put('/api/agents/new-agent/general-system-prompt', json={'text': 'CUSTOM_TOP_ENV'})
    assert sub_put.status_code == 200
    assert sub_put.json()['general_system_prompt'] == {'text': 'CUSTOM_TOP_ENV'}
    assert client.post('/api/agents/new-agent/disable').json()['general_system_prompt'] == {'text': 'CUSTOM_TOP_ENV'}
    assert client.post('/api/agents/new-agent/enable').json()['general_system_prompt'] == {'text': 'CUSTOM_TOP_ENV'}


@pytest.mark.asyncio
async def test_orchestrator_template_renders_clean_instructions_three_perspectives_and_self_learning():
    gateway = _FakePromptGateway()
    install_initial_templates(gateway)
    orch_def = AgentDefinition(
        agent_id='task-orchestrator',
        general_system_prompt=SystemPromptSegment(template_id=ORCHESTRATOR_TEMPLATE_ID),
        system_prompt=(
            SystemPromptSegment(template_id=ORCHESTRATOR_TEMPLATE_ID),
            SystemPromptSegment(text='ORCH_CORE'),
        ),
    )
    resolver = RequestDefinitionResolver(
        prompt_gateway=gateway,
        agent_gateway=NS(get_agent_definition=lambda _id: orch_def),
        tool_gateway=NS(list_tools=lambda *_args, **_kwargs: ()),
    )
    conv = Conversation(
        id='c-orch',
        general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID,
        tool_ids=(),
        messages=[AgentDefinitionMessage(agent_definition_id='task-orchestrator')],
    )
    target = NS(api_format='openai_responses', model_id='gpt-5', provider_id='openai', binding_id='b1')
    resolved = await resolver.resolve(LlmPromptRequest(conv, target), target)
    assert '中枢大脑专用' in resolved.instructions
    assert '脑内专注点' in resolved.instructions
    assert 'task_orchestration' in resolved.instructions
    assert '流程控制工具' in resolved.instructions
    assert '多角色沟通拓扑工具' in resolved.instructions
    assert '业务读写工具' in resolved.instructions
    assert '自学习（自我反思与学习沉淀）' in resolved.instructions
    assert 'file_modify' in resolved.instructions
    assert '{{role_section}}' not in resolved.instructions
    assert 'git-file-knowledge-sync' not in resolved.instructions
    assert '{{dedicated_memory_file}}' not in resolved.instructions
    assert '总架构师' not in resolved.instructions
    for token in ('TODO / DOING / BLOCKED / DONE / CANCELLED', 'assignee_instance_id', 'REVISE',
                  'REQUEST_CHANGES', 'warnings', '不必派工单', '绝不新建垃圾返工节点',
                  'ADD_TRACK', 'SET_TRACK_STATUS', 'ABANDON', '{{dedicated_skill_file}}'):
        assert token in resolved.instructions
    assert 'ORCH_CORE' in resolved.agent_definitions['task-orchestrator']
    assert '中枢大脑专用' not in resolved.agent_definitions['task-orchestrator']


@pytest.mark.asyncio
async def test_inline_and_dynamic_general_system_prompt_resolution_and_t1_bypass():
    gateway = _FakePromptGateway({'runtime.general': 'DEFAULT_GENERAL\n{{role_section}}', 'alt.tpl': 'ALT_TEMPLATE'})
    agents = {
        'custom-agent': AgentDefinition(
            agent_id='custom-agent',
            general_system_prompt=SystemPromptSegment(text='INLINE_ENV_V1\n{{role_section}}'),
            system_prompt=(SystemPromptSegment(text='INLINE_ENV_V1\n{{role_section}}'), SystemPromptSegment(text='AGENT_ROLE')),
        ),
    }
    resolver = RequestDefinitionResolver(
        prompt_gateway=gateway,
        agent_gateway=NS(get_agent_definition=lambda aid: agents[aid]),
        tool_gateway=NS(list_tools=lambda *_args, **_kwargs: ()),
    )
    conv_ref = resolve_conversation_general_prompt_ref(agents['custom-agent'])
    assert conv_ref == '@agent_definition:custom-agent'
    conv = Conversation(
        id='c-inline',
        general_system_prompt_template_id=conv_ref,
        tool_ids=(),
        messages=[AgentDefinitionMessage(agent_definition_id='custom-agent')],
    )
    target = NS(api_format='openai_responses', model_id='gpt-5', provider_id='openai', binding_id='b1')
    first = await resolver.resolve(LlmPromptRequest(conv, target), target)
    assert first.instructions.startswith('INLINE_ENV_V1')
    assert 'INLINE_ENV_V1' not in first.agent_definitions['custom-agent']
    assert 'AGENT_ROLE' in first.agent_definitions['custom-agent']

    # Hot-update AgentDefinition.general_system_prompt without mutating conversation
    agents['custom-agent'] = AgentDefinition(
        agent_id='custom-agent',
        general_system_prompt=SystemPromptSegment(template_id='alt.tpl'),
        system_prompt=(SystemPromptSegment(text='AGENT_ROLE'),),
    )
    second = await resolver.resolve(LlmPromptRequest(conv, target), target)
    assert second.instructions == 'ALT_TEMPLATE'

    # T1 bypass conversation without business AgentDefinitionMessage still resolves @agent_definition:<id>
    t1_conv = Conversation(
        id='c-t1',
        general_system_prompt_template_id=conv_ref,
        tool_ids=(),
        messages=[AgentDefinitionMessage(agent_definition_id='context_read_extractor')],
    )
    t1_resolved = await resolver.resolve(LlmPromptRequest(t1_conv, target), target)
    assert t1_resolved.instructions == 'ALT_TEMPLATE'


@pytest.mark.asyncio
async def test_subagent_child_uses_own_template_while_t0_follows_parent_template(monkeypatch):
    parent = NS(
        instance_id='inst-orch',
        task_id='task-1',
        conversation_id='conv-orch',
        current_working_directory='.',
        llm_policy_group_id=None,
        llm_provider_id='p',
        llm_model_binding_id='m',
    )
    parent_conv = Conversation(
        id='conv-orch',
        general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID,
        tool_ids=('focus', 'resolve'),
    )
    parent_conv.append_message(UserMessage(content=[TextPart(text='seed')]))
    created_convs: list[Conversation] = []

    async def _create_conv(conv, **_kwargs):
        created_convs.append(conv)
        return conv

    model = NS(api_format='openai_responses')
    defs = {
        'problem-worker': AgentDefinition(
            agent_id='problem-worker',
            general_system_prompt=SystemPromptSegment(template_id=GENERAL_TEMPLATE_ID),
        ),
    }
    runtime = sub_module.SubagentRuntime(
        runtime_gateway=None,
        agent_definition_gateway=NS(get_agent_definition=lambda aid: defs[aid]),
        llm_registry_gateway=NS(resolve_provider_model=lambda *_: model),
        execution_engine=NS(
            _llm_request_service=object(),
            _tool_dispatcher=NS(_local_tool_gateway=object()),
            refresh_conversation_statistics=AsyncMock(),
        ),
        conversation_repository=NS(get=AsyncMock(return_value=parent_conv), create=AsyncMock(side_effect=_create_conv)),
        event_publisher=None,
    )
    extract = AsyncMock(return_value=None)
    monkeypatch.setattr(t0_extractor, 'T0_PARENT_CONTEXT_THRESHOLD_TOKENS', 0)
    monkeypatch.setattr(t0_extractor, 'run_t0_parent_context_extractor', extract)

    await runtime._seed_child_conversation_from_parent_prefix(
        parent=parent,
        parent_agent_name='task-orchestrator',
        child_instance_id='inst-worker',
        child_thread_id='thread-w',
        child_agent_definition_id='problem-worker',
        parent_conversation_id='conv-orch',
        conversation_history_copy_message_count=1,
    )
    assert len(created_convs) == 1
    assert created_convs[0].general_system_prompt_template_id == GENERAL_TEMPLATE_ID
    assert extract.await_args.kwargs['parent_general_system_prompt_template_id'] == ORCHESTRATOR_TEMPLATE_ID


@pytest.mark.asyncio
async def test_t0_t1_t2_bypass_conversations_follow_source_template(monkeypatch):
    # T0
    captured_t0: list[str] = []
    monkeypatch.setattr(t0_extractor, 'T0_PARENT_CONTEXT_THRESHOLD_TOKENS', 0)

    def _fake_resp(text: str):
        return NS(
            assistant_message=AssistantMessage(content=[TextPart(text=text)], source_provider='openai_responses'),
            normalization_result=None,
            render_state={},
            raw_response={},
            usage=None,
        )

    async def _fake_t0_send(request):
        captured_t0.append(request.conversation.general_system_prompt_template_id)
        return _fake_resp('done')

    await t0_extractor.run_t0_parent_context_extractor(
        parent_messages=[UserMessage(content=[TextPart(text='hello')])],
        parent_tool_ids=('focus',),
        parent_general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID,
        resolved_model=NS(provider_id='p', binding_id='b', model_id='m', api_format='openai_responses'),
        llm_request_service=NS(send_prompt=AsyncMock(side_effect=_fake_t0_send)),
        local_tool_gateway=NS(execute_tool=AsyncMock()),
        target_agent_id='problem-worker',
        target_agent_name='problem-worker',
        target_agent_description='worker',
        initial_prompt='do work',
    )
    assert captured_t0 and set(captured_t0) == {ORCHESTRATOR_TEMPLATE_ID}

    # T1 via InnerBrainRunner & FocusJobScheduler
    captured_t1: list[str] = []
    async def _fake_t1_send(request):
        captured_t1.append(request.conversation.general_system_prompt_template_id)
        return _fake_resp('skip')

    runner = InnerBrainRunner(
        llm_request_service=NS(send_prompt=AsyncMock(side_effect=_fake_t1_send)),
        local_tool_gateway=NS(list_tools=lambda *_a, **_kw: (), execute_tool=AsyncMock()),
        llm_registry_gateway=None,
        runtime_gateway=None,
        settings_repository=None,
        repository=None,
    )
    job = FocusJob(
        job_id='j1',
        conversation_id='c1',
        problem_id='prob1',
        task_id='task1',
        agent_instance_id='inst1',
        segment_id='seg1',
        status='queued',
    )
    snap = Snapshot(
        problem=Problem(problem_id='prob1', title='审单', state='closed', outcome='solved', conclusion='ok'),
        units=(),
        prefix=(UserMessage(content=[TextPart(text='hi')]),),
        unit_hashes={},
        segment_id='seg1',
        replaced_read_tool_use_ids=('tu1',),
    )
    model = NS(provider_id='p', binding_id='b', model_id='m', api_format='openai_responses')
    await runner.run(job, snap, model, general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID)
    assert captured_t1 and set(captured_t1) == {ORCHESTRATOR_TEMPLATE_ID}

    # FocusJobScheduler passes conversation.general_system_prompt_template_id to runner.run
    mock_runner = NS(aresolve_model=AsyncMock(return_value=model), run=AsyncMock(return_value=NS()))
    mock_repo = NS(
        aload_snapshot=AsyncMock(return_value=snap),
        asave_snapshot=AsyncMock(),
        asave_patch=AsyncMock(),
        aupdate_job=AsyncMock(),
        aget_runnable_jobs=AsyncMock(return_value=()),
    )
    orch_conv = Conversation(id='c1', general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID, tool_ids=('focus',))
    scheduler = FocusJobScheduler(
        repository=mock_repo,
        conversation_repository=NS(get=AsyncMock(return_value=orch_conv)),
        runner=mock_runner,
        service=NS(publish=AsyncMock()),
    )
    await scheduler._run(job, orch_conv)
    assert mock_runner.run.await_args.kwargs['general_system_prompt_template_id'] == ORCHESTRATOR_TEMPLATE_ID

    # T2 Compactor
    captured_t2: list[str] = []
    async def _fake_t2_send(request):
        captured_t2.append(request.conversation.general_system_prompt_template_id)
        return _fake_resp('stop')

    compactor = T2CompactorRunner(
        llm_request_service=NS(send_prompt=AsyncMock(side_effect=_fake_t2_send)),
        local_tool_gateway=NS(list_tools=lambda *_a, **_kw: (), execute_tool=AsyncMock()),
        llm_registry_gateway=None,
        runtime_gateway=None,
        repository=None,
    )
    orch_conv.append_message(AgentDefinitionMessage(agent_definition_id='task-orchestrator'))
    orch_conv.append_message(UserMessage(content=[TextPart(text='hi')]))
    await compactor.run(orch_conv, resolved_model=model, target_budget_tokens=1000)
    assert captured_t2 and set(captured_t2) == {ORCHESTRATOR_TEMPLATE_ID}


def test_validate_problem_reference_warns_on_orchestration_short_id():
    service = FocusContextService(repository=None, conversation_repository=None, event_publisher=None)
    conv = Conversation(id='c-orch', general_system_prompt_template_id=ORCHESTRATOR_TEMPLATE_ID, tool_ids=('focus', 'orchestration_get_digest'))
    conv.state.focus_state = {
        'current_problem_id': 'focus-uuid-1',
        'problems': [{
            'problem_id': 'focus-uuid-1',
            'title': '审单并重规划',
            'state': 'open',
            'outcome': None,
            'conclusion': None,
        }],
        'shelved_problems': [],
    }
    bad_short_id = ToolUsePart(
        tool_use_id='tu-1',
        name='orchestration_get_digest',
        input={'call_id': 'c1', 'problem_id': 'P3', 'type': 'read'},
    )
    err = service.validate_problem_reference(conv, bad_short_id)
    assert err is not None
    assert 'task_orchestration' in err.error_message
    assert 'node_id' in err.error_message
    assert 'focus-uuid-1' in err.error_message

    bad_plain_id = ToolUsePart(
        tool_use_id='tu-2',
        name='orchestration_get_digest',
        input={'call_id': 'c2', 'problem_id': 'unknown-id', 'type': 'read'},
    )
    err2 = service.validate_problem_reference(conv, bad_plain_id)
    assert err2 is not None
    assert 'task_orchestration' not in err2.error_message
    assert "problem_id='unknown-id' 不存在" in err2.error_message
