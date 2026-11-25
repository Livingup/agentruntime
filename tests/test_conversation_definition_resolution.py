"""M12-M15/M25-M30: current definitions, request composition and pure adoption."""
from collections import Counter
from copy import deepcopy
from dataclasses import replace
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.agent_definition.agent_definition import AgentDefinition, SystemPromptSegment
from agent_runtime.conversation_message.message.models import AgentDefinitionMessage, UserMessage, TextPart, Conversation
from agent_runtime.conversation_message.message.message_codec import message_to_dict
from agent_runtime.conversation_message.message.normalization import ResponseNormalizationError
from agent_runtime.conversation_message.message.operations import render_messages
from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import SqliteConversationRepository
from agent_runtime.llm_client.request_definitions import RequestDefinitionResolver
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import LlmRequestService, accept_prompt_response
from agent_runtime.llm_client.llm_protocol_clients import OpenAIResponsesProtocolClient, LlmRequestCancelled
from agent_runtime.llm_client.provider_admission import ProviderAdmissionController
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
from agent_runtime.llm_model_registry.llm_provider_definition import LlmRetryPolicy
from agent_runtime.prompt_template.runtime_templates import ROLE_SECTION_A1, ROLE_SECTION_A2

PROVIDERS = ('openai_responses', 'codex_responses', 'anthropic_messages', 'gemini_generate_content', 'openai_chat_completions', 'zhipu_chat_completions')


def model(api_format='openai_responses', **changes):
    result = ResolvedLlmProviderModel(
        provider_id='provider', binding_id='binding', model_id='model', model_alias='model',
        api_format=api_format, sdk_platform='openai', api_base_url='https://example.test/v1',
        custom_headers={}, api_keys=(), retry=LlmRetryPolicy(max_retries_per_key=2, initial_delay_seconds=0),
        tool_choice=None, thinking=None, custom_request_params=None, max_output_tokens=100,
        context_window=10000, compression_threshold=None, supports_tool_calling=True,
        supports_structured_output=True, supported_input_modalities=('text',),
    )
    return replace(result, **changes)


class Definitions:
    def __init__(self):
        self.reads = Counter()
        self.templates = {'general': 'GENERAL\n{{role_section}}', 'business': 'BUSINESS_V1'}
        self.agents = {name: AgentDefinition(agent_id=name, tool_ids=('read',),
                       system_prompt=(SystemPromptSegment(template_id='business'),)) for name in ('parent', 'child')}
        self.tools = {}
        for name in ('read', 'write', 'pause_task'):
            self.tools[name] = SimpleNamespace(tool_name=name, category='lifecycle' if name=='pause_task' else 'business',
                schemas={provider: {'name': name, 'description': 'SCHEMA_V1', 'parameters': {'type': 'object', 'properties': {}}, 'target': provider} for provider in PROVIDERS})

    def get_snippet(self, name):
        self.reads[('template', name)] += 1
        return SimpleNamespace(text=self.templates[name])

    def get_agent_definition(self, name):
        self.reads[('agent', name)] += 1
        return self.agents[name]

    def get_tool(self, name):
        self.reads[('tool', name)] += 1
        return self.tools[name]

    def list_tools(self, **kwargs):
        return list(self.tools.values())

    def resolver(self):
        return RequestDefinitionResolver(prompt_gateway=self, tool_gateway=self, agent_gateway=self)


def conversation():
    return Conversation(id='definitions', general_system_prompt_template_id='general',
                        tool_ids=('read', 'write', 'pause_task'), messages=[
                            AgentDefinitionMessage(agent_definition_id='parent'),
                            UserMessage(content=(TextPart('question'),)),
                            AgentDefinitionMessage(agent_definition_id='child'),
                            AgentDefinitionMessage(agent_definition_id='child'),
                        ])


@pytest.mark.asyncio
async def test_hot_edits_same_ids_and_protocol_switch_without_new_conversation():
    sources = Definitions(); resolver = sources.resolver(); conv = conversation()
    before = [message_to_dict(m) for m in conv.messages]
    request = LlmPromptRequest(conv, model())
    first = await resolver.resolve(request, model())
    assert ROLE_SECTION_A1 in first.instructions
    assert len(first.tools) == 3 and 'write' not in first.agent_definitions['child']
    assert 'pause_task' in first.agent_definitions['child']
    assert sources.reads[('template','business')] == 1
    assert sources.reads[('agent','child')] == 1
    assert first == await resolver.resolve(request, model())
    sources.templates['general'] = 'GENERAL_V2\n{{role_section}}'
    sources.templates['business'] = 'BUSINESS_V2'
    sources.tools['read'].schemas['openai_responses']['description'] = 'SCHEMA_V2'
    sources.agents['child'] = replace(sources.agents['child'], tool_ids=('write',))
    second = await resolver.resolve(request, model())
    assert first.fingerprint != second.fingerprint
    assert second.tools[0]['description'] == 'SCHEMA_V2'
    assert 'BUSINESS_V2' in second.agent_definitions['child']
    assert 'write' in second.agent_definitions['child'] and 'read' not in second.agent_definitions['child']
    for provider in ('anthropic_messages', 'gemini_generate_content', 'openai_responses'):
        definitions = await resolver.resolve(request, model(provider))
        assert (ROLE_SECTION_A1 if provider=='openai_responses' else ROLE_SECTION_A2) in definitions.instructions
        rendered = await render_messages(conv, provider, None, {'agent_definitions': definitions.agent_definitions})
        items = getattr(rendered, 'input', getattr(rendered, 'messages', getattr(rendered, 'contents', None)))
        text = json.dumps(items)
        assert ('"developer"' in text) is (provider=='openai_responses')
        assert all(tool['target']==provider for tool in definitions.tools)
    assert [message_to_dict(m) for m in conv.messages] == before


@pytest.mark.asyncio
async def test_single_request_template_read_shared_with_general_and_custom_renderer():
    sources = Definitions()
    sources.agents['child'] = replace(sources.agents['child'], system_prompt=(SystemPromptSegment(template_id='general'),)*2)
    async def render(definition, allowed, request, resolved):
        return '|'.join(segment.text for segment in definition.system_prompt)
    resolver = RequestDefinitionResolver(prompt_gateway=sources, tool_gateway=sources, agent_gateway=sources, agent_renderer=render)
    await resolver.resolve(LlmPromptRequest(conversation(), model()), model())
    assert sources.reads[('template','general')] == 1
    assert sources.reads[('agent','child')] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async_callable', 'sync_returns_awaitable'])
async def test_renderer_boundaries_preserve_delivery_order_and_fingerprint(kind):
    import asyncio
    import threading

    sources = Definitions()
    request = LlmPromptRequest(conversation(), model())
    owner = threading.get_ident()
    loop = asyncio.get_running_loop()
    seen = []

    def body(definition):
        seen.append(definition.agent_id)
        return '|'.join(part.text for part in definition.system_prompt)

    def sync_render(definition, *_):
        assert threading.get_ident() != owner
        return body(definition)

    class AsyncRenderer:
        async def __call__(self, definition, *_):
            assert threading.get_ident() == owner and asyncio.get_running_loop() is loop
            return body(definition)

    def render_later(*args):
        assert threading.get_ident() != owner
        return AsyncRenderer()(*args)

    renderer = {'sync': sync_render, 'async_callable': AsyncRenderer(), 'sync_returns_awaitable': render_later}[kind]
    expected = await sources.resolver().resolve(request, model())
    resolver = RequestDefinitionResolver(prompt_gateway=sources, tool_gateway=sources, agent_gateway=sources,
                                         agent_renderer=renderer)
    assert await resolver.resolve(request, model()) == expected
    assert seen == ['parent', 'child']


@pytest.mark.asyncio
async def test_general_template_reference_is_not_repeated_in_agent_definition():
    sources = Definitions()
    sources.agents['child'] = replace(
        sources.agents['child'],
        system_prompt=(
            SystemPromptSegment(template_id='general'),
            SystemPromptSegment(template_id='business'),
            SystemPromptSegment(text='CUSTOM_TEXT'),
            SystemPromptSegment(template_id='general'),
        ),
    )
    resolved = await sources.resolver().resolve(LlmPromptRequest(conversation(), model()), model())

    assert resolved.instructions.startswith('GENERAL')
    child_prompt = resolved.agent_definitions['child']
    assert 'GENERAL' not in child_prompt
    assert 'BUSINESS_V1' in child_prompt
    assert 'CUSTOM_TEXT' in child_prompt
    assert sources.reads[('template', 'general')] == 1


@pytest.mark.asyncio
async def test_missing_reference_fails_normally_and_schema_copy_is_detached():
    sources=Definitions(); conv=conversation(); resolver=sources.resolver()
    definitions=await resolver.resolve(LlmPromptRequest(conv,model()),model())
    definitions.tools[0]['parameters']['properties']['injected']={}
    assert not sources.tools['read'].schemas['openai_responses']['parameters']['properties']
    del sources.agents['child']
    with pytest.raises(KeyError):
        await resolver.resolve(LlmPromptRequest(conv,model()),model())


@pytest.mark.asyncio
async def test_restart_stores_references_not_definition_snapshots(tmp_path):
    conv=conversation(); sources=Definitions(); repo=SqliteConversationRepository(tmp_path)
    await repo.create(conv, task_id='task', thread_id='thread', agent_id='child', agent_instance_id='instance')
    repo.close(); repo=SqliteConversationRepository(tmp_path)
    try:
        restored=await repo.get(conv.id)
        assert restored.tool_ids == conv.tool_ids
        assert [message_to_dict(m) for m in restored.messages] == [message_to_dict(m) for m in conv.messages]
        columns=[row[1] for row in repo._conn.execute('PRAGMA table_info(conversation_configuration)')]
        assert columns==['conversation_id','general_system_prompt_template_id','tool_ids']
        sources.templates['business']='UPDATED_AFTER_RESTART'
        defs=await sources.resolver().resolve(LlmPromptRequest(restored,model()),model())
        assert 'UPDATED_AFTER_RESTART' in defs.agent_definitions['parent']
        assert 'UPDATED_AFTER_RESTART' in defs.agent_definitions['child']
    finally:
        repo.close()


@pytest.mark.asyncio
async def test_responses_top_level_configuration_and_explicit_adoption(monkeypatch):
    sources=Definitions(); conv=conversation(); captured=[]
    raw={'output':[{'type':'message','role':'assistant','content':[{'type':'output_text','text':'answer'}]}]}
    async def post(url, headers, body, **kwargs):
        captured.append(deepcopy(body))
        return deepcopy(raw)
    monkeypatch.setattr('agent_runtime.llm_client.llm_protocol_clients._post_json',post)
    service=LlmRequestService((OpenAIResponsesProtocolClient(),),None,definition_resolver=sources.resolver())
    response=await service.send_prompt(LlmPromptRequest(conv,model()))
    assert len(conv.messages)==4 and not conv.provider_state
    body=captured[0]
    assert body['instructions'].startswith('GENERAL') and len(body['tools'])==3
    assert body['tools'][1]['name']=='write'
    assert 'additional_tools' not in json.dumps(body)
    developers=[item for item in body['input'] if item.get('role')=='developer']
    assert len(developers)==3 and 'parameters' not in json.dumps(developers)
    assert body['store'] is False and 'previous_response_id' not in body
    accept_prompt_response(conv,response)
    assert len(conv.messages)==5
    with pytest.raises(ValueError,match='Duplicate'):
        accept_prompt_response(conv,response)


@pytest.mark.asyncio
@pytest.mark.parametrize('field',['instructions','tools','input','messages','contents','system','systemInstruction','cachedContent'])
async def test_request_overrides_cannot_replace_resolved_definitions(field):
    client=SimpleNamespace(api_format='openai_responses',request=AsyncMock())
    service=LlmRequestService((client,),None,definition_resolver=Definitions().resolver())
    with pytest.raises(ValueError,match='resolved by ID'):
        await service.send_prompt(LlmPromptRequest(conversation(),model(),request_overrides={field:[]}))
    client.request.assert_not_called()


@pytest.mark.asyncio
async def test_media_normalization_failure_never_regenerates_response():
    client=SimpleNamespace(api_format='openai_responses',request=AsyncMock(return_value={
        'output':[{'type':'image_generation_call','result':'YQ=='}]}))
    media=SimpleNamespace(ingest=AsyncMock(side_effect=OSError('storage failed')))
    service=LlmRequestService((client,),None,definition_resolver=Definitions().resolver(),media_ingestion=media)
    conv=conversation()
    with pytest.raises(ResponseNormalizationError):
        await service.send_prompt(LlmPromptRequest(conv,model()))
    assert client.request.await_count==1 and len(conv.messages)==4 and not conv.provider_state


@pytest.mark.asyncio
async def test_cancellation_never_adopts_or_updates_provider_state():
    cancelled=False
    async def request(**kwargs):
        nonlocal cancelled
        cancelled=True
        return {'output':[{'type':'message','role':'assistant','content':[{'type':'output_text','text':'answer'}]}]}
    client=SimpleNamespace(api_format='openai_responses',request=request)
    service=LlmRequestService((client,),None,definition_resolver=Definitions().resolver())
    conv=conversation()
    with pytest.raises(LlmRequestCancelled):
        await service.send_prompt(LlmPromptRequest(conv,model(),cancellation_checker=lambda:cancelled))
    assert len(conv.messages)==4 and not conv.provider_state


@pytest.mark.asyncio
async def test_retry_uses_updated_definitions_without_mutating_history():
    from urllib.error import HTTPError
    sources = Definitions(); captured = []
    async def request(**kwargs):
        captured.append(deepcopy(kwargs))
        if len(captured) == 1:
            sources.templates['general'] = 'GENERAL_UPDATED {{role_section}}'
            sources.templates['business'] = 'BUSINESS_UPDATED'
            sources.tools['read'].schemas['openai_responses']['description'] = 'UPDATED_SCHEMA'
            raise HTTPError('https://example.test', 503, 'retry', {}, None)
        return {'output':[{'type':'message','role':'assistant','content':[{'type':'output_text','text':'ok'}]}]}
    service = LlmRequestService((SimpleNamespace(api_format='openai_responses',request=request),), None,
                                definition_resolver=sources.resolver())
    conv = conversation()
    response = await service.send_prompt(LlmPromptRequest(conv, model()))
    assert len(captured) == 2 and response.attempt_count == 2
    assert 'GENERAL_UPDATED' in captured[1]['system_prompt']
    assert 'BUSINESS_UPDATED' in str(captured[1]['rendered_messages'].input)
    assert captured[1]['tools'][0]['description'] == 'UPDATED_SCHEMA'
    assert sources.reads[('template','general')] == 2
    assert len(conv.messages) == 4 and not conv.provider_state


def test_modality_selection_ignores_text_references_and_uses_target_protocol():
    from agent_runtime.agent.agent_execution_engine import _missing_input_modalities
    from agent_runtime.conversation_message.message.models import AssistantMessage, ImagePart, AudioPart
    conv = Conversation(id='media', general_system_prompt_template_id='general', messages=[
        AssistantMessage(source_provider='openai_responses', content=(ImagePart('image'),)),
    ])
    assert _missing_input_modalities(conv, model('anthropic_messages')) == []
    assert _missing_input_modalities(conv, model('gemini_generate_content')) == ['image']
    conv.append_message(UserMessage(content=(AudioPart('audio'),)))
    assert _missing_input_modalities(conv, model('anthropic_messages')) == []
    assert _missing_input_modalities(conv, model('openai_chat_completions')) == ['audio']


@pytest.mark.asyncio
async def test_repository_append_rejects_duplicate_message(tmp_path):
    repo = SqliteConversationRepository(tmp_path)
    conv = conversation()
    await repo.create(conv, task_id='task', thread_id='thread', agent_id='child', agent_instance_id='instance')
    try:
        message = UserMessage(content=(TextPart('next'),))
        await repo.append_message(conv.id, message)
        with pytest.raises(ValueError, match='Duplicate'):
            await repo.append_message(conv.id, message)
        assert len((await repo.get(conv.id)).messages) == 5
    finally:
        repo.close()


@pytest.mark.asyncio
async def test_repository_save_skips_file_rewrites_when_messages_unchanged(tmp_path):
    """回归：消息未变更的 save() 必须跳过 messages.jsonl 全量重写（tmp+fsync+replace）
    与 messages_log 追加写；仅新增消息时 messages_log 只追加增量行。"""
    repo = SqliteConversationRepository(tmp_path)
    conv = conversation()
    await repo.create(conv, task_id='task', thread_id='thread', agent_id='child', agent_instance_id='instance')
    try:
        msg_path = tmp_path / 'messages' / 'task' / f'{conv.id}.jsonl'
        log_path = tmp_path / 'messages_log' / 'task' / f'{conv.id}.jsonl'
        assert msg_path.exists() and log_path.exists()
        before_stat = msg_path.stat()
        before_log = log_path.read_text(encoding='utf-8')
        assert len(before_log.strip().splitlines()) == len(conv.messages)

        # 1) 消息完全未变的 save：两个消息文件都必须零 I/O
        await repo.save(conv)
        unchanged = msg_path.stat()
        assert (unchanged.st_ino, unchanged.st_mtime_ns) == (before_stat.st_ino, before_stat.st_mtime_ns), \
            '消息未变更时 messages.jsonl 不得重写'
        assert log_path.read_text(encoding='utf-8') == before_log, \
            '消息未变更时 messages_log 不得追加任何行'

        # 2) 仅改 state 的 save：消息文件同样零 I/O
        conv.state.image_count += 1
        await repo.save(conv)
        state_only = msg_path.stat()
        assert (state_only.st_ino, state_only.st_mtime_ns) == (before_stat.st_ino, before_stat.st_mtime_ns), \
            '仅状态变更时 messages.jsonl 不得重写'
        assert log_path.read_text(encoding='utf-8') == before_log

        # 3) 追加新消息：messages_log 只追加一行旧内容原样保留，messages.jsonl 全量刷新
        conv.messages.append(UserMessage(content=(TextPart('more'),)))
        await repo.save(conv)
        after_log = log_path.read_text(encoding='utf-8')
        assert after_log.startswith(before_log), 'messages_log 必须保持追加语义'
        assert len(after_log.strip().splitlines()) == len(before_log.strip().splitlines()) + 1
        refreshed = msg_path.read_text(encoding='utf-8')
        assert len(refreshed.strip().splitlines()) == len(conv.messages)
    finally:
        repo.close()


@pytest.mark.asyncio
async def test_provider_admission_lease_is_released_across_retry_and_success():
    from urllib.error import HTTPError
    controller = ProviderAdmissionController(max_inflight=1)
    attempts = 0

    async def request(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise HTTPError(
                "https://example.test",
                503,
                "retry with shared cooldown",
                {"Retry-After": "0.01"},
                None,
            )
        return {'output':[{'type':'message','role':'assistant','content':[{'type':'output_text','text':'ok'}]}]}

    service = LlmRequestService(
        (SimpleNamespace(api_format='openai_responses', request=request),),
        None,
        definition_resolver=Definitions().resolver(),
        provider_admission=controller,
    )
    response = await service.send_prompt(LlmPromptRequest(conversation(), model()))

    assert attempts == 2
    assert response.attempt_count == 2
    snapshot = controller.snapshot()
    assert snapshot["inflight"] == 0
    assert snapshot["waiting"] == 0
    assert snapshot["scope_count"] == 0


def _script_sdk_responses(monkeypatch, *, status, headers, frames=()):
    """Exercise the installed SDK's HTTP classification/SSE parser. Only the wire is scripted."""
    from pythonsdk import OpenAIResponsesClient
    from agent_runtime.llm_client.pythonsdk_bridge import clients

    handles = []

    class Response:
        status_text = 'scripted'
        closed = False

        async def read_all(self, **kwargs):
            return b'{"error":"limited"}'

        async def iter_bytes(self, **kwargs):
            for frame in frames:
                yield f'event: {frame["type"]}\ndata: {json.dumps(frame)}\n\n'.encode()
            raise ConnectionResetError('offline stream disconnected')

        async def close(self):
            self.closed = True

    async def send_stream(**kwargs):
        response = Response()
        response.headers, response.status = headers, status
        handles.append(response)
        return response

    transport = SimpleNamespace(send_stream=send_stream)
    monkeypatch.setenv('SPREAD_AI_LLM_RESPONSE_HEADER_TIMEOUT_SECONDS', '10')
    monkeypatch.setattr(clients, 'OpenAIResponsesClient', lambda config: OpenAIResponsesClient(config, transport=transport))
    return clients.PythonSdkOpenAIResponsesClient(), handles


@pytest.mark.asyncio
@pytest.mark.parametrize('projected', [True, False], ids=['content', 'headers-and-response-start-only'])
async def test_sdk_outer_retries_stop_only_after_output(monkeypatch, projected):
    from agent_runtime.llm_client.llm_protocol_clients import LlmProviderResponseError
    from agent_runtime.llm_client.llm_request_service import LlmProviderModelServiceUnavailable
    from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey

    frames = [{'type': 'response.created', 'response': {'id': 'r', 'model': 'model'}}]
    if projected:
        frames.extend([
            {'type': 'response.output_item.added', 'output_index': 0, 'item': {'type': 'message', 'id': 'm'}},
            {'type': 'response.output_text.delta', 'output_index': 0, 'delta': 'partial'},
        ])
    client, handles = _script_sdk_responses(monkeypatch, status=200, headers={'Content-Type': 'text/event-stream'}, frames=frames)
    controller = ProviderAdmissionController(max_inflight=1)
    publisher = SimpleNamespace(publish=AsyncMock())
    service = LlmRequestService((client,), None, definition_resolver=Definitions().resolver(),
                                provider_admission=controller, event_publisher=publisher)
    resolved = model(api_keys=(LlmApiKey('fixture-a'), LlmApiKey('fixture-b')),
                     retry=LlmRetryPolicy(max_retries_per_key=1, initial_delay_seconds=0))
    conv = conversation()
    before = deepcopy(conv.messages), deepcopy(conv.provider_state)
    events = []
    request = LlmPromptRequest(conv, resolved, next_resolved_model=model(binding_id='next'),
                               request_event_observer=lambda name, payload: events.append((name, dict(payload))))
    with pytest.raises((LlmProviderResponseError, LlmProviderModelServiceUnavailable)) as failure:
        await service.send_prompt(request)
    failed = [payload for name, payload in events if name == 'llm.request.failed']
    published = Counter(call.args[1] for call in publisher.publish.await_args_list)
    assert published['llm.response.started'] == len(handles)
    assert published['llm.call.failed'] == int(projected)
    assert len(handles) == len(failed) == (1 if projected else 4)
    assert all(handle.closed for handle in handles)
    if projected:
        assert isinstance(failure.value, LlmProviderResponseError) and failure.value.partial_output
        assert failed[0]['partial_response'] is True and failed[0]['final'] is True
        assert not failed[0]['retryable'] and not failed[0]['will_retry']
        assert not any(key.startswith('next_') for key in failed[0])
    else:
        assert isinstance(failure.value, LlmProviderModelServiceUnavailable)
        assert not any(item['partial_response'] for item in failed)
        assert [(item['api_key_index'], item['retry_index']) for item in failed] == [(0, 0), (0, 1), (1, 0), (1, 1)]
        assert failed[-1]['will_retry'] and failed[-1]['next_binding_id'] == 'next'
    assert (conv.messages, conv.provider_state) == before
    assert controller.snapshot()['scope_count'] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(('headers', 'seconds'), [
    ({'rEtRy-AfTeR': '90', 'retry-after-ms': '100'}, 90),
    ({'Retry-After': 'not a date'}, None),
    ({'x-ratelimit-reset-requests': '90'}, None),
    ({}, None),
])
async def test_sdk_429_cooldown_requires_explicit_retry_after(monkeypatch, headers, seconds):
    from agent_runtime.llm_client.llm_protocol_clients import LlmHttpRequestError
    from agent_runtime.llm_client.llm_request_service import LlmProviderModelServiceUnavailable
    from agent_runtime.llm_client.provider_admission import ProviderAdmissionOverloadedError, ProviderAdmissionScope

    client, handles = _script_sdk_responses(monkeypatch, status=429, headers=headers)
    controller = ProviderAdmissionController(max_waiters=0)
    service = LlmRequestService((client,), None, definition_resolver=Definitions().resolver(), provider_admission=controller)
    resolved = model(retry=LlmRetryPolicy(max_retries_per_key=0))
    with pytest.raises(LlmProviderModelServiceUnavailable) as failure:
        await service.send_prompt(LlmPromptRequest(conversation(), resolved))
    cause = failure.value.cause
    assert isinstance(cause, LlmHttpRequestError) and cause.status_code == 429
    assert cause.retry_after_seconds == seconds and len(handles) == 1 and handles[0].closed
    scope = ProviderAdmissionScope(resolved.provider_id, resolved.binding_id, '0')
    snapshot = controller.snapshot()
    assert snapshot['inflight'] == snapshot['waiting'] == 0
    if seconds is not None:
        assert len(snapshot['scopes']) == 1 and 0 < snapshot['scopes'][0]['cooldown_remaining_ms'] <= seconds * 1000
        with pytest.raises(ProviderAdmissionOverloadedError):
            await controller.acquire(scope)
    else:
        assert not snapshot['scopes']
        await (await controller.acquire(scope)).release()
    for other in (replace(scope, key_slot='1'), replace(scope, binding_id='other')):
        await (await controller.acquire(other)).release()


@pytest.mark.asyncio
@pytest.mark.parametrize('pressure', ['inflight', 'cooldown'])
async def test_other_provider_and_binding_return_while_same_scope_waits(monkeypatch, pressure):
    import asyncio
    from urllib.error import HTTPError
    from agent_runtime.llm_client.llm_request_service import LlmProviderModelServiceUnavailable
    from agent_runtime.llm_client.provider_admission import ProviderAdmissionTimeoutError

    controller = ProviderAdmissionController(max_inflight=1, max_waiters=2)
    entered, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
    sent = []

    async def wire(*, resolved_model, **kwargs):
        tag = resolved_model.custom_headers['x-relay-session-id']
        sent.append(tag)
        if tag == 'A':
            entered.set()
            if pressure == 'cooldown':
                raise HTTPError('https://example.test', 429, 'limited', {'retry-after': '120'}, None)
            await release.wait()
        return {'output': [{'type': 'message', 'role': 'assistant',
                            'content': [{'type': 'output_text', 'text': 'receipt:' + tag}]}]}

    service = LlmRequestService((SimpleNamespace(api_format='openai_responses', request=wire),),
                                None, provider_admission=controller, definition_resolver=Definitions().resolver())
    base = model(retry=LlmRetryPolicy(max_retries_per_key=0))

    def send(tag, target, **kwargs):
        return service.send_prompt(LlmPromptRequest(replace(conversation(), id=tag), target, **kwargs))

    owner = asyncio.create_task(send('A', base))
    waiter = None
    try:
        await asyncio.wait_for(entered.wait(), 3)
        if pressure == 'cooldown':
            with pytest.raises(LlmProviderModelServiceUnavailable):
                await owner
        waiter = asyncio.create_task(send('same', replace(base, model_id='another-model'),
                                          request_canceller_observer=lambda _: waiting.set()))
        await asyncio.wait_for(waiting.wait(), 3)
        assert controller.snapshot()['waiting'] == 1 and sent == ['A']
        for name, other in [('provider', replace(base, provider_id='other')),
                            ('binding', replace(base, binding_id='other'))]:
            result = await asyncio.wait_for(send(name, other), 3)
            assert result.assistant_message.content[0].text == 'receipt:' + name
            assert (result.provider_id, result.binding_id) == (other.provider_id, other.binding_id)
            assert not waiter.done() and not release.is_set()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        # Change only the budget for the next attempt, not for an already running wire call.
        with monkeypatch.context() as patch:
            patch.setenv('SPREAD_AI_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS', '0.05')
            with pytest.raises(LlmProviderModelServiceUnavailable) as expired:
                await asyncio.wait_for(send('expired', base), 3)
            assert isinstance(expired.value.cause, ProviderAdmissionTimeoutError)
        state = controller.snapshot()
        assert state['waiting'] == 0 and state['inflight'] == int(pressure == 'inflight')
        assert sent == ['A', 'provider', 'binding']
        if pressure == 'inflight':
            release.set()
            assert (await asyncio.wait_for(owner, 3)).assistant_message.content[0].text == 'receipt:A'
            assert (await asyncio.wait_for(send('after', base), 3)).assistant_message.content[0].text == 'receipt:after'
            assert sent[-1] == 'after' and controller.snapshot()['scope_count'] == 0
        else:
            assert state['scope_count'] == 1 and state['scopes'][0]['cooldown_remaining_ms'] > 0
    finally:
        release.set()
        tasks = [task for task in (owner, waiter) if task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_compaction_uses_selected_slot_while_first_slot_cools():
    from agent_runtime.agent.openai_responses_compactor import execute_openai_responses_compaction
    from agent_runtime.llm_client.provider_admission import ProviderAdmissionScope
    from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey

    resolved = model(api_keys=(LlmApiKey('fixture-first'), LlmApiKey('fixture-second')),
                     retry=LlmRetryPolicy(max_retries_per_key=1, initial_delay_seconds=0))
    controller = ProviderAdmissionController(max_inflight=1, max_waiters=0)
    await controller.report_retry_after(ProviderAdmissionScope(resolved.provider_id, resolved.binding_id, '0'), 120)
    sent = []

    async def wire(*, api_key, rendered_messages, **kwargs):
        sent.append((api_key, rendered_messages.input[-1], controller.snapshot()['scopes']))
        return {'output': [{'type': 'compaction', 'encrypted_content': 'offline-receipt'}]}

    service = LlmRequestService((SimpleNamespace(api_format='openai_responses', request=wire),),
                                None, definition_resolver=Definitions().resolver(), provider_admission=controller)
    conv = conversation()
    result = await execute_openai_responses_compaction(conversation=conv, resolved_model=resolved,
                                                       to_compress_messages=conv.messages, preserved_messages=[],
                                                       llm_request_service=service)
    assert result.messages[0].raw['encrypted_content'] == 'offline-receipt'
    assert len(sent) == 1 and sent[0][:2] == ('fixture-second', {'type': 'compaction_trigger'})
    assert {(s['key_slot'], s['inflight']) for s in sent[0][2]} == {('0', 0), ('1', 1)}
    state = controller.snapshot()
    assert state['inflight'] == state['waiting'] == 0
    assert state['scope_count'] == 1 and state['scopes'][0]['cooldown_remaining_ms'] > 0


@pytest.mark.asyncio
@pytest.mark.parametrize('managed', [False, True], ids=['default-slot', 'managed-slot'])
async def test_standard_responses_keeps_default_and_managed_scopes(managed):
    from agent_runtime.llm_client.llm_request_service import CODEX_PROVIDER_ID

    controller = ProviderAdmissionController(max_inflight=1)
    resolved = model('codex_responses', provider_id=CODEX_PROVIDER_ID) if managed else model()
    observed = []

    async def wire(**kwargs):
        scope, = controller.snapshot()['scopes']
        observed.append((scope['key_slot'], scope['inflight'], kwargs['api_key']))
        assert 'api_key_index' not in kwargs and 'api_key_index' not in kwargs['request_params']
        return {'id': 'receipt'}

    client = SimpleNamespace(api_format=resolved.api_format, owns_credentials_and_retries=managed, request=wire)
    service = LlmRequestService((client,), None, provider_admission=controller)
    result = await service.request_standard_responses(
        resolved_model=resolved, conversation_id='local', input_items=[], system_prompt=None,
        tools=(), request_params={}, api_key='fixture', **({'api_key_index': 2} if managed else {}),
    )
    assert result == {'id': 'receipt'}
    assert observed == ([('managed', 1, None)] if managed else [('0', 1, 'fixture')])
    assert controller.snapshot()['scope_count'] == 0
