"""T2 protocol-view prompt and staging-editor regression tests."""
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.communication.runtime_event_publisher import (
    NoopRuntimeEventPublisher,
    RuntimeCommunicationContext,
)
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    CompactionMessage,
    Conversation,
    ImagePart,
    LocalAgentMessage,
    SystemMessage,
    TextPart,
    ThinkingPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.focus_context.focus_service import FocusContextService
from agent_runtime.conversation_message.message.projection import project_messages
from agent_runtime.focus_context.inner_brain_prompt import select_context_compactor_prompt
from agent_runtime.focus_context.inner_brain_tools import T2_HELPER_TOOL_NAMES
from agent_runtime.focus_context.t2_compactor import (
    T2_MAX_REQUEST_ROUNDS,
    T2CompactorRunner,
    T2StagingEditor,
)
from agent_runtime.focus_context.infrastructure.sqlite_focus_context_repository import (
    SqliteFocusContextRepository,
)
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
from agent_runtime.llm_client.request_definitions import RequestDefinitionResolver
from agent_runtime.tool.local_tool_factory import LocalToolFactory


CTX = RuntimeCommunicationContext(
    stream_id='stream-agent-task-task',
    metadata={'task_id': 'task', 'agent_instance_id': 'agent'},
)


def _conversation(*, tool_ids=()) -> Conversation:
    conv = Conversation(
        id='conv-t2-test',
        general_system_prompt_template_id='runtime.general',
        tool_ids=tuple(tool_ids),
    )
    conv.append_message(
        AgentDefinitionMessage(
            message_id='msg_agent_definition',
            agent_definition_id='software-builder-v2',
        )
    )
    return conv


def _service(**overrides) -> FocusContextService:
    params = {
        'repository': None,
        'conversation_repository': None,
        'event_publisher': NoopRuntimeEventPublisher(),
    }
    params.update(overrides)
    return FocusContextService(**params)


def _add_round(conv, name, params, output='ok', *, image_id=None):
    call_id = params['call_id']
    conv.append_message(
        AssistantMessage(
            content=[ToolUsePart(tool_use_id=call_id, name=name, input=params)],
            source_provider='test',
        )
    )
    output_parts = [TextPart(text=output)]
    if image_id:
        output_parts.append(ImagePart(resource_id=image_id))
    conv.append_message(
        ToolMessage(
            results=[
                ToolResultPart(tool_use_id=call_id, output=tuple(output_parts), is_error=False)
            ]
        )
    )


def _lifecycle(service, conv, name, params):
    call = ToolUsePart(
        tool_use_id=params['call_id'], name=name, input=params,
    )
    conv.append_message(
        AssistantMessage(content=[call], source_provider='test')
    )
    result = service.handle_lifecycle_call(conv, call)
    conv.append_message(
        ToolMessage(
            results=[
                ToolResultPart(
                    tool_use_id=call.tool_use_id,
                    output=[TextPart(text=result.output if result.success else result.error_message)],
                    is_error=not result.success,
                )
            ]
        )
    )
    assert result.success, result.error_message
    return result.output


def _focus(conv, call_id='focus-1', title='closed work') -> str:
    output = _lifecycle(
        _service(), conv, 'focus',
        {'call_id': call_id, 'title': title, 'problem_id': None},
    )
    return output.split(' ', 1)[1]


def _resolve(conv, problem_id, call_id='resolve-1', outcome='solved'):
    output = _lifecycle(
        _service(), conv, 'resolve',
        {
            'call_id': call_id,
            'problem_id': problem_id,
            'outcome': outcome,
            'conclusion': f'{problem_id} {outcome}',
        },
    )
    for index in range(4):
        conv.append_message(AssistantMessage(
            content=[TextPart(text=f'recent business response {index}')], source_provider='test',
        ))
    return output


def _tool_names(messages):
    return [
        part.name
        for message in messages
        if isinstance(message, AssistantMessage)
        for part in message.content
        if isinstance(part, ToolUsePart)
    ]


def _runner(send_prompt, *, repository=None) -> T2CompactorRunner:
    return T2CompactorRunner(
        llm_request_service=SimpleNamespace(send_prompt=send_prompt),
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        repository=repository,
    )


def _finish_review():
    return {
        'completion_reason': 'review_complete',
        'reviewed_scopes': ['work', 'communication', 'inherited_background'],
        'retention_reasons': 'Required user context and protocol identities are retained.',
    }


def _llm_response(*calls):
    return LlmPromptResponse(
        assistant_message=AssistantMessage(
            content=list(calls), source_provider='openai_responses',
        ),
        raw_response={},
    )


def test_t2_prompt_versions_use_only_llm_visible_concepts():
    developer = select_context_compactor_prompt(developer_supported=True)
    special_user = select_context_compactor_prompt(developer_supported=False)

    assert '各 Agent 定义以 developer 消息出现' in developer
    assert '【@Agent定义' not in developer
    assert '各 Agent 定义以带【@Agent定义 message_id=...】' in special_user
    assert '{{agent_definition_protocol_rule}}' not in developer + special_user
    for prompt in (developer, special_user):
        assert 'assistant 中的工具调用及其配对 tool 结果' in prompt
        assert 'delete_problem_work + problem_ids' in prompt
        assert '包括业务读写和 focus／resolve 段边界' in prompt
        assert '强制保留【@用户】【@本地Agent】【@角色名】来信' in prompt
        assert '每个 op 独立校验、独立应用' in prompt
        assert 'finish_compaction 不直接修改原始会话' in prompt
        assert '所有 Agent 定义始终不可修改' in prompt


@pytest.mark.parametrize(
    ('api_format', 'developer_supported'),
    [('openai_responses', True), ('anthropic_messages', False)],
)
@pytest.mark.asyncio
async def test_agent_definition_projection_and_default_resolver_use_same_protocol(
    api_format, developer_supported,
):
    conv = _conversation()
    projected = await project_messages(
        conv, api_format, None,
        {'agent_definitions': {'software-builder-v2': 'DEFINITION'}},
    )
    projected_text = json.dumps(projected, ensure_ascii=False)
    assert (projected[0]['role'] == 'developer') is developer_supported
    assert ('【@Agent定义 message_id=msg_agent_definition】' in projected_text) is not developer_supported

    helper = Conversation(id='helper', general_system_prompt_template_id='runtime.general')
    helper.append_message(AgentDefinitionMessage(agent_definition_id='context_compactor'))
    resolver = RequestDefinitionResolver(
        prompt_gateway=SimpleNamespace(
            get_snippet=lambda _id: SimpleNamespace(text='GENERAL {{role_section}}')
        ),
        tool_gateway=SimpleNamespace(list_tools=lambda **_kwargs: []),
        agent_gateway=None,
    )
    resolved = await resolver.resolve(
        SimpleNamespace(conversation=helper, render_options={}),
        SimpleNamespace(api_format=api_format),
    )
    prompt = resolved.agent_definitions['context_compactor']
    assert ('各 Agent 定义以 developer 消息出现' in prompt) is developer_supported
    assert ('【@Agent定义 message_id=...】' in prompt) is not developer_supported


@pytest.mark.parametrize(
    ('api_format', 'developer_supported'),
    [('openai_responses', True), ('anthropic_messages', False)],
)
@pytest.mark.asyncio
async def test_t2_runner_selects_protocol_prompt_and_finishes_without_mutating_source(
    api_format, developer_supported,
):
    conv = _conversation(tool_ids=('file_read',))
    conv.append_message(UserMessage(message_id='msg_user', content=[TextPart(text='keep')]))
    original = list(conv.messages)
    captured = []

    async def send(request):
        captured.append((request, request.conversation.messages[-1].content[0].text))
        return _llm_response(
            ToolUsePart(
                tool_use_id='finish-1', name='finish_compaction', input=_finish_review(),
            )
        )

    new_messages, _new_state, summary = await _runner(send).run(
        conv,
        resolved_model=SimpleNamespace(api_format=api_format),
        target_budget_tokens=100_000,
        task_id='task',
        agent_instance_id='agent',
    )

    assert summary['status'] == 'committed'
    assert new_messages == original
    assert list(conv.messages) == original
    request, index = captured[0]
    prompt = request.render_options['helper_agent_definitions']['context_compactor']['system_prompt']
    assert ('各 Agent 定义以 developer 消息出现' in prompt) is developer_supported
    assert ('【@Agent定义 message_id=...】' in prompt) is not developer_supported
    assert ('所有 Agent 定义（developer 消息' in index) is developer_supported
    assert ('所有 Agent 定义（【@Agent定义】user 消息' in index) is not developer_supported
    assert '[CompactionMessage]' not in index
    assert '[SystemMessage]' not in index
    assert set(T2_HELPER_TOOL_NAMES).issubset(request.conversation.tool_ids)


@pytest.mark.parametrize('finish_on_round', [None, 2, 35, 50])
@pytest.mark.parametrize('response_kind', ['plain', 'rejected_edit'])
@pytest.mark.asyncio
async def test_t2_runner_uses_50_round_limit_and_keeps_explicit_finish(
    tmp_path, finish_on_round, response_kind,
):
    assert T2_MAX_REQUEST_ROUNDS == 50
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_create', {'call_id': 'write-1', 'problem_id': pid})
    conv.append_message(UserMessage(message_id='msg_keep_user', content=[TextPart(text='keep')]))
    _resolve(conv, pid)
    original = list(conv.messages)
    original_focus_state = json.dumps(conv.state.focus_state, sort_keys=True)
    rounds = 0
    forked = None

    async def send(request):
        nonlocal rounds, forked
        rounds += 1
        forked = request.conversation
        assert list(conv.messages) == original
        assert json.dumps(conv.state.focus_state, sort_keys=True) == original_focus_state
        if rounds == 1:
            return _llm_response(
                ToolUsePart(
                    tool_use_id='edit-1', name='edit_work',
                    input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [pid]}]},
                )
            )
        if rounds == finish_on_round:
            return _llm_response(
                ToolUsePart(
                    tool_use_id=f'finish-{rounds}', name='finish_compaction', input=_finish_review(),
                )
            )
        if response_kind == 'plain':
            return _llm_response(TextPart(text='Continue reviewing historical context.'))
        return _llm_response(
            ToolUsePart(
                tool_use_id=f'edit-{rounds}', name='edit_work',
                input={'edits': [{'op': 'delete_calls', 'call_ids': ['missing-call']}]},
            )
        )

    repository = SqliteFocusContextRepository(tmp_path)
    try:
        new_messages, _new_state, summary = await _runner(
            send, repository=repository,
        ).run(
            conv,
            resolved_model=SimpleNamespace(api_format='openai_responses'),
            target_budget_tokens=100_000,
        )
        expected_rounds = finish_on_round or 50
        assert rounds == expected_rounds
        assert summary['status'] == 'committed'
        assert summary['completion_reason'] == ('review_complete' if finish_on_round else 'request_limit')
        assert summary['review_completed'] is bool(finish_on_round)
        assert 'file_create' not in _tool_names(new_messages)
        assert 'msg_keep_user' in {m.message_id for m in new_messages}
        assert list(conv.messages) == original
        assert json.dumps(conv.state.focus_state, sort_keys=True) == original_focus_state

        rows = repository.list_t2_edit_log(conversation_id=conv.id)
        commits = [row for row in rows if row['tool_name'] == '__t2_commit__']
        assert len(commits) == 1
        assert commits[0]['request_round'] == expected_rounds
        commit = json.loads(commits[0]['result'])
        if finish_on_round is None:
            assert commit['note'] == 'timeout_fallback_without_explicit_finish'
            assert not any(row['tool_name'] == 'finish_compaction' for row in rows)
        else:
            assert 'note' not in commit
            assert sum(row['tool_name'] == 'finish_compaction' for row in rows) == 1

        reminders = [
            part.text
            for message in forked.messages
            if type(message) is UserMessage
            for part in message.content
            if isinstance(part, TextPart)
            and part.text.startswith('请使用 edit_work / edit_communication')
        ]
        last_plain_round = expected_rounds if finish_on_round is None else expected_rounds - 1
        expected_reminders = [
            f'请使用 edit_work / edit_communication 压缩上下文后调用 finish_compaction。剩余 {50 - request_round} 次请求。'
            for request_round in range(2, last_plain_round + 1)
        ] if response_kind == 'plain' else []
        assert reminders == expected_reminders
    finally:
        repository.close()


def test_delete_problem_work_removes_all_work_but_preserves_communication_and_definitions():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'read-1', 'problem_id': pid})
    _add_round(conv, 'file_create', {'call_id': 'write-1', 'problem_id': pid})
    _add_round(
        conv, 'message_user',
        {'call_id': 'comm-1', 'problem_id': pid, 'message': 'keep', 'action': 'notify'},
    )
    conv.append_message(
        LocalAgentMessage(
            message_id='msg_local', sender_name='child', sender_instance_id='child',
            target_instance_id='agent', content=[TextPart(text='report')],
        )
    )
    conv.append_message(
        SystemMessage(message_id='msg_system', content=[TextPart(text='old hint')])
    )
    conv.append_message(
        CompactionMessage(message_id='msg_compaction', content=[TextPart(text='old summary')])
    )
    conv.append_message(
        CompactionMessage(
            message_id='msg_native_compaction', content=(),
            source_provider='openai_responses',
            raw={'type': 'compaction', 'encrypted_content': 'encrypted'},
        )
    )
    conv.append_message(
        AssistantMessage(
            message_id='msg_pure_assistant',
            content=[ThinkingPart(text='obsolete'), TextPart(text='scratch')],
            source_provider='test',
        )
    )
    _resolve(conv, pid)
    original_definition = conv.messages[0]

    editor = T2StagingEditor(conv)
    result = editor.edit_work([{'op': 'delete_problem_work', 'problem_ids': [pid]}])
    assert not result['rejected']
    assert len(result['applied']) == 1
    remaining_ids = {m.message_id for m in editor.staging_messages}
    assert 'msg_system' not in remaining_ids
    assert 'msg_compaction' not in remaining_ids
    assert 'msg_native_compaction' in remaining_ids
    assert 'msg_pure_assistant' not in remaining_ids
    assert 'msg_local' in remaining_ids
    assert 'msg_agent_definition' in remaining_ids
    assert editor.staging_messages[0] == original_definition
    assert _tool_names(editor.staging_messages) == ['message_user']
    assert editor.finish_compaction()['status'] == 'committed'


def test_delete_calls_expands_focus_resolve_and_can_then_delete_remaining_terminal_work():
    conv = _conversation()
    pid = _focus(conv, call_id='focus-work')
    _add_round(conv, 'file_read', {'call_id': 'read-work', 'problem_id': pid})
    _resolve(conv, pid, call_id='resolve-work')
    editor = T2StagingEditor(conv)

    first = editor.edit_work([{'op': 'delete_calls', 'call_ids': ['focus-work']}])
    assert not first['rejected']
    assert set(first['applied'][0]['expanded_call_ids']) == {'resolve-work'}
    assert set(first['applied'][0]['deleted_call_ids']) == {'focus-work', 'resolve-work'}
    assert 'focus' not in _tool_names(editor.staging_messages)
    assert 'resolve' not in _tool_names(editor.staging_messages)

    second = editor.edit_work([{'op': 'delete_calls', 'call_ids': ['read-work']}])
    assert not second['rejected']
    assert 'file_read' not in _tool_names(editor.staging_messages)
    assert editor.finish_compaction()['status'] == 'committed'


def test_compact_calls_requires_closed_same_segment_and_retains_result_media():
    conv = _conversation()
    _add_round(conv, 'file_read', {'call_id': 'outside-segment', 'problem_id': None})
    pid = _focus(conv)
    _add_round(
        conv, 'file_read', {'call_id': 'read-1', 'problem_id': pid}, image_id='resource-1',
    )
    _add_round(conv, 'file_read', {'call_id': 'read-2', 'problem_id': pid})
    _resolve(conv, pid)
    editor = T2StagingEditor(conv)

    result = editor.edit_work([
        {
            'op': 'compact_calls', 'call_ids': ['outside-segment'],
            'replacement_content': 'must not apply',
        },
        {
            'op': 'compact_calls', 'call_ids': ['read-1', 'read-2'],
            'replacement_content': 'two reads summarized',
        },
    ])

    assert len(result['rejected']) == 1
    assert result['rejected'][0]['reason'] == 'closed_segment_required'
    assert len(result['applied']) == 1
    created = result['applied'][0]['created_messages'][0]
    compaction = next(m for m in editor.staging_messages if m.message_id == created['message_id'])
    assert isinstance(compaction, CompactionMessage)
    assert any(isinstance(p, ImagePart) and p.resource_id == 'resource-1' for p in compaction.content)
    assert editor.state.compaction_sources[compaction.message_id]['problem_id'] == pid
    replaced = editor.edit_work([
        {
            'op': 'replace_message', 'message_id': compaction.message_id,
            'new_content': 'summary edited through returned id',
        }
    ])
    assert not replaced['rejected']
    replaced_id = replaced['applied'][0]['message_id_map'][compaction.message_id]
    assert compaction.message_id not in editor.state.compaction_sources
    assert editor.state.compaction_sources[replaced_id]['problem_id'] == pid
    remaining_call_ids = [
        p.tool_use_id
        for m in editor.staging_messages if isinstance(m, AssistantMessage)
        for p in m.content if isinstance(p, ToolUsePart)
    ]
    assert 'read-1' not in remaining_call_ids
    assert 'read-2' not in remaining_call_ids
    assert 'outside-segment' in remaining_call_ids
    assert editor.finish_compaction()['status'] == 'committed'

    cross = _conversation()
    p1 = _focus(cross, call_id='focus-p1')
    _add_round(cross, 'file_read', {'call_id': 'read-p1', 'problem_id': p1})
    _resolve(cross, p1, call_id='resolve-p1')
    p2 = _focus(cross, call_id='focus-p2')
    _add_round(cross, 'file_read', {'call_id': 'read-p2', 'problem_id': p2})
    _resolve(cross, p2, call_id='resolve-p2')
    rejected = T2StagingEditor(cross).edit_work([
        {
            'op': 'compact_calls', 'call_ids': ['read-p1', 'read-p2'],
            'replacement_content': 'cross segment',
        }
    ])
    assert rejected['rejected'][0]['reason'] == 'cross_segment_not_allowed'
    assert not rejected['applied']


def test_compact_calls_allows_crossing_retained_communication_and_preserves_it():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'read-before', 'problem_id': pid})
    conv.append_message(UserMessage(message_id='msg_between', content=[TextPart(text='keep')]))
    _add_round(conv, 'file_read', {'call_id': 'read-after', 'problem_id': pid})
    _resolve(conv, pid)
    editor = T2StagingEditor(conv)

    result = editor.edit_work([
        {
            'op': 'compact_calls', 'call_ids': ['read-before', 'read-after'],
            'replacement_content': 'reads summarized across communication',
        }
    ])

    assert not result['rejected']
    assert len(result['applied']) == 1
    remaining_ids = [
        p.tool_use_id
        for m in editor.staging_messages if isinstance(m, AssistantMessage)
        for p in m.content if isinstance(p, ToolUsePart)
    ]
    assert 'read-before' not in remaining_ids
    assert 'read-after' not in remaining_ids
    assert 'msg_between' in {m.message_id for m in editor.staging_messages}

    # Skipping an unselected non-communication work call in the same segment is still rejected.
    conv2 = _conversation()
    pid2 = _focus(conv2)
    _add_round(conv2, 'file_read', {'call_id': 'w1', 'problem_id': pid2})
    _add_round(conv2, 'file_read', {'call_id': 'w_skip', 'problem_id': pid2})
    _add_round(conv2, 'file_read', {'call_id': 'w2', 'problem_id': pid2})
    _resolve(conv2, pid2)
    editor2 = T2StagingEditor(conv2)
    rejected = editor2.edit_work([
        {
            'op': 'compact_calls', 'call_ids': ['w1', 'w2'],
            'replacement_content': 'cannot skip unselected work',
        }
    ])
    assert rejected['rejected'][0]['reason'] == 'non_contiguous_calls_not_allowed'


def test_work_and_communication_replace_preserve_attachments_and_reject_wrong_message_kinds():
    conv = _conversation()
    pid = _focus(conv)
    conv.append_message(
        CompactionMessage(
            message_id='msg_work_compaction', created_at='2024-01-01T00:00:00Z',
            content=[TextPart(text='old'), ImagePart(resource_id='work-image')],
        )
    )
    conv.append_message(SystemMessage(message_id='msg_work_hint', content=[TextPart(text='hint')]))
    conv.append_message(SystemMessage(message_id='msg_not_communication', content=[TextPart(text='hint 2')]))
    conv.append_message(
        UserMessage(
            message_id='msg_real_user', created_at='2024-02-01T00:00:00Z',
            content=[TextPart(text='old request'), ImagePart(resource_id='user-image')],
        )
    )
    _resolve(conv, pid)
    editor = T2StagingEditor(conv)

    work = editor.edit_work([
        {
            'op': 'replace_message', 'message_id': 'msg_work_compaction',
            'new_content': 'new summary',
        },
        {'op': 'delete_message', 'message_id': 'msg_work_hint'},
        {'op': 'delete_message', 'message_id': 'msg_agent_definition'},
    ])
    assert len(work['applied']) == 2
    assert len(work['rejected']) == 1
    new_work_id = work['applied'][0]['message_id_map']['msg_work_compaction']
    replaced_work = next(m for m in editor.staging_messages if m.message_id == new_work_id)
    assert isinstance(replaced_work, CompactionMessage)
    assert replaced_work.created_at == '2024-01-01T00:00:00Z'
    assert replaced_work.content[0] == TextPart(text='new summary')
    assert replaced_work.content[1] == ImagePart(resource_id='work-image')
    assert 'msg_work_hint' not in {m.message_id for m in editor.staging_messages}

    rejected_system = editor.edit_communication(
        [{'op': 'delete', 'message_id': 'msg_not_communication'}]
    )
    assert rejected_system['rejected'][0]['reason'] == 'protected_target'
    rejected_definition = editor.edit_communication(
        [{'op': 'delete', 'message_id': 'msg_agent_definition'}]
    )
    assert rejected_definition['rejected'][0]['reason'] == 'protected_target'
    comm = editor.edit_communication([
        {'op': 'replace', 'message_id': 'msg_real_user', 'new_content': 'new request'}
    ])
    assert not comm['rejected']
    new_user_id = comm['applied'][0]['message_id_map']['msg_real_user']
    replaced_user = next(m for m in editor.staging_messages if m.message_id == new_user_id)
    assert type(replaced_user) is UserMessage
    assert replaced_user.created_at == '2024-02-01T00:00:00Z'
    assert replaced_user.content[0] == TextPart(text='new request')
    assert replaced_user.content[1] == ImagePart(resource_id='user-image')
    assert editor.finish_compaction()['status'] == 'committed'


def _inherited_conversation():
    conv = Conversation(id='child', general_system_prompt_template_id='runtime.general')
    parent_definition = AgentDefinitionMessage(
        message_id='msg_parent_definition', agent_definition_id='parent-agent',
    )
    current_definition = AgentDefinitionMessage(
        message_id='msg_current_definition', agent_definition_id='current-agent',
    )
    conv.append_message(parent_definition)
    conv.append_message(
        UserMessage(
            message_id='msg_inherited_user',
            content=[TextPart(text='inherited'), ImagePart(resource_id='inherited-image')],
        )
    )
    conv.append_message(SystemMessage(message_id='msg_boundary', content=[TextPart(text='boundary')]))
    conv.append_message(current_definition)
    conv.append_message(UserMessage(message_id='msg_current_user', content=[TextPart(text='current')]))
    conv.state.focus_state = {'inherited_until_message_id': 'msg_boundary'}
    return conv, parent_definition, current_definition


def test_inherited_background_operations_never_remove_agent_definitions():
    conv, parent_definition, current_definition = _inherited_conversation()
    replaced = T2StagingEditor(conv)
    result = replaced.edit_work([
        {
            'op': 'replace_inherited_background',
            'replacement_content': 'new inherited summary',
        }
    ])
    assert not result['rejected']
    assert parent_definition in replaced.staging_messages
    assert current_definition in replaced.staging_messages
    assert 'msg_parent_definition' not in result['applied'][0]['deleted_message_ids']
    assert 'msg_boundary' in {m.message_id for m in replaced.staging_messages}
    compaction = next(m for m in replaced.staging_messages if isinstance(m, CompactionMessage))
    assert any(isinstance(p, ImagePart) and p.resource_id == 'inherited-image' for p in compaction.content)
    assert replaced.finish_compaction()['status'] == 'committed'

    conv2, parent_definition2, current_definition2 = _inherited_conversation()
    deleted = T2StagingEditor(conv2)
    result2 = deleted.edit_work([{'op': 'delete_inherited_background'}])
    assert not result2['rejected']
    assert parent_definition2 in deleted.staging_messages
    assert current_definition2 in deleted.staging_messages
    assert 'msg_boundary' not in {m.message_id for m in deleted.staging_messages}
    assert deleted.state.inherited_until_message_id is None
    assert deleted.finish_compaction()['status'] == 'committed'


def test_finish_compaction_rejects_broken_protocol_and_missing_agent_definition():
    conv = _conversation()
    conv.append_message(
        AssistantMessage(
            content=[ToolUsePart(tool_use_id='dangling', name='file_read', input={})],
            source_provider='test',
        )
    )
    with pytest.raises(ValueError, match='tool'):
        T2StagingEditor(conv).finish_compaction()

    conv2 = _conversation()
    editor = T2StagingEditor(conv2)
    editor.staging_messages = [
        m for m in editor.staging_messages if not isinstance(m, AgentDefinitionMessage)
    ]
    with pytest.raises(ValueError, match='agent definition messages are immutable'):
        editor.finish_compaction()


@pytest.mark.asyncio
async def test_finish_result_is_applied_to_original_conversation_by_focus_service():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_create', {'call_id': 'write-1', 'problem_id': pid})
    conv.append_message(UserMessage(message_id='msg_keep_user', content=[TextPart(text='keep')]))
    _resolve(conv, pid)
    original = list(conv.messages)
    rounds = 0

    async def send(_request):
        nonlocal rounds
        rounds += 1
        # The runner edits only its staging copy until FocusContextService applies the result.
        assert list(conv.messages) == original
        if rounds == 1:
            return _llm_response(
                ToolUsePart(
                    tool_use_id='edit-1', name='edit_work',
                    input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [pid]}]},
                )
            )
        return _llm_response(
            ToolUsePart(tool_use_id='finish-1', name='finish_compaction', input=_finish_review())
        )

    save = AsyncMock()
    service = _service(
        conversation_repository=SimpleNamespace(save=save),
        t2_runner=_runner(send),
    )
    changed = await service.maybe_run_t2_compaction(
        conv, CTX,
        resolved_model=SimpleNamespace(api_format='anthropic_messages'),
        high_water_tokens=1, target_budget_tokens=1,
    )

    assert changed is True
    assert rounds == 2
    assert 'file_create' not in _tool_names(conv.messages)
    assert 'msg_keep_user' in {m.message_id for m in conv.messages}
    assert 'msg_agent_definition' in {m.message_id for m in conv.messages}
    save.assert_awaited_once_with(conv)
