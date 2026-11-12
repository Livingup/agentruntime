"""Value-based T2 boundaries: active work is editable outside a frozen 4-round/20k tail."""
from dataclasses import replace

import pytest

from agent_runtime.conversation_message.message.models import (
    AssistantMessage, CompactionMessage, TextPart, ToolMessage, ToolResultPart, ToolUsePart, UserMessage,
)
from agent_runtime.focus_context.models import FocusState
from agent_runtime.focus_context.t2_compactor import T2StagingEditor
from agent_runtime.focus_context.t2_protection import build_t2_protection
from test_t2_compaction_protocol import _add_round, _conversation, _focus, _resolve


def _tail(conv, count=4):
    for i in range(count):
        _add_round(conv, 'file_read', {'call_id': f'tail-{i}', 'problem_id': None})


def test_recent_tail_uses_four_complete_rounds_and_is_frozen():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'old', 'problem_id': pid})
    _tail(conv, 5)
    editor = T2StagingEditor(conv)
    original_protection = editor.protection
    assert original_protection.recent_rounds == 4
    assert len(original_protection.recent_message_ids) == 8
    assert not editor.edit_work([{'op': 'delete_calls', 'call_ids': ['old', 'tail-0']}])['rejected']
    assert editor.protection is original_protection
    assert editor.edit_work([{'op': 'delete_calls', 'call_ids': ['tail-1']}])['rejected'][0]['reason'] == 'protected_target'
    assert editor.edit_work([{'op': 'delete_calls', 'call_ids': ['focus-1']}])['rejected'][0]['reason'] == 'protected_target'
    assert editor.state.current_problem_id == pid


def test_recent_token_limit_shrinks_window_and_oversized_last_round_has_no_recent_exemption(monkeypatch):
    conv = _conversation()
    _tail(conv, 4)
    sizes = {m.message_id: 4000 for m in conv.messages if isinstance(m, (AssistantMessage, ToolMessage))}
    monkeypatch.setattr(
        'agent_runtime.focus_context.t2_protection.estimate_message_tokens',
        lambda m: sizes.get(m.message_id, 0),
    )
    protection = build_t2_protection(conv.messages, FocusState())
    assert protection.recent_rounds == 2
    assert protection.recent_tokens == 16_000
    sizes[conv.messages[-1].message_id] = 20_001
    protection = build_t2_protection(conv.messages, FocusState())
    assert protection.recent_rounds == 0
    assert protection.recent_tokens == 0
    assert not protection.recent_message_ids
    assert conv.messages[0].message_id in protection.reasons


def test_recent_exact_token_boundary_is_inclusive(monkeypatch):
    conv = _conversation()
    _tail(conv, 4)
    monkeypatch.setattr(
        'agent_runtime.focus_context.t2_protection.estimate_message_tokens',
        lambda m: 2500 if isinstance(m, (AssistantMessage, ToolMessage)) else 0,
    )
    protection = build_t2_protection(conv.messages, FocusState())
    assert protection.recent_rounds == 4
    assert protection.recent_tokens == 20_000


def test_active_work_can_be_compacted_and_active_communication_can_be_shortened():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'old', 'problem_id': pid}, image_id='image-1')
    _add_round(conv, 'message_user', {'call_id': 'comm', 'problem_id': pid, 'message': 'long report'})
    conv.append_message(AssistantMessage(content=[TextPart(text='obsolete scratch')], source_provider='test'))
    scratch_id = conv.messages[-1].message_id
    _tail(conv)
    editor = T2StagingEditor(conv)
    compacted = editor.edit_work([{
        'op': 'compact_calls', 'call_ids': ['old'], 'replacement_content': 'Exact evidence, not a generic conclusion.',
    }])
    assert not compacted['rejected']
    mid = compacted['applied'][0]['created_messages'][0]['message_id']
    assert editor.state.compaction_sources[mid]['problem_id'] == pid
    assert not editor.edit_work([{'op': 'replace_message', 'message_id': mid, 'new_content': 'Exact evidence.'}])['rejected']
    assert not editor.edit_work([{'op': 'delete_message', 'message_id': scratch_id}])['rejected']
    assert not editor.edit_communication([{'op': 'replace', 'call_id': 'comm', 'new_content': 'report'}])['rejected']
    assert editor.finish_compaction()['status'] == 'committed'
    assert editor.state.current_problem_id == pid


def test_pending_incoming_and_incomplete_tool_round_are_hard_protected_even_with_oversized_tail():
    conv = _conversation()
    _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'large', 'problem_id': None}, output='x' * 200_000)
    conv.append_message(UserMessage(message_id='new-user', content=[TextPart(text='new requirement')]))
    editor = T2StagingEditor(conv)
    assert editor.protection.recent_rounds == 0
    assert editor.edit_communication([{'op': 'delete', 'message_id': 'new-user'}])['rejected'][0]['reason'] == 'protected_target'
    conv.append_message(AssistantMessage(content=[ToolUsePart(tool_use_id='pending', name='file_read', input={})], source_provider='test'))
    protection = build_t2_protection(conv.messages, FocusState.from_dict(conv.state.focus_state))
    assert 'incomplete_tool_round' in protection.reasons[conv.messages[-1].message_id]


def test_whole_problem_delete_cannot_bypass_recent_protection_and_rolls_back():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'old', 'problem_id': pid})
    _resolve(conv, pid)
    conv.messages = conv.messages[:-4]  # This test targets the recent resolved round itself.
    editor = T2StagingEditor(conv)
    original = list(editor.staging_messages)
    result = editor.edit_work([{'op': 'delete_problem_work', 'problem_ids': [pid]}])
    assert result['rejected'][0]['reason'] == 'protected_target'
    assert editor.staging_messages == original


def test_inherited_whole_edit_cannot_bypass_native_compaction_protection():
    conv = _conversation()
    conv.append_message(CompactionMessage(
        message_id='native', content=(), source_provider='openai_responses',
        raw={'type': 'compaction', 'encrypted_content': 'opaque'},
    ))
    conv.append_message(UserMessage(message_id='boundary', content=[TextPart(text='boundary')]))
    conv.state.focus_state = {'inherited_until_message_id': 'boundary'}
    editor = T2StagingEditor(conv)
    result = editor.edit_work([{'op': 'replace_inherited_background', 'replacement_content': 'summary'}])
    assert result['rejected'][0]['reason'] == 'protected_target'
    assert any(m.message_id == 'native' for m in editor.staging_messages)


def test_protected_records_cannot_be_modified_or_reordered_through_staging_mutation():
    conv = _conversation()
    _tail(conv)
    editor = T2StagingEditor(conv)
    editor.staging_messages[-1] = replace(
        editor.staging_messages[-1], results=(
            ToolResultPart(tool_use_id='tail-3', output=[TextPart(text='changed')], is_error=False),
        ),
    )
    with pytest.raises(ValueError, match='protected records'):
        editor.finish_compaction()


@pytest.mark.asyncio
@pytest.mark.parametrize('save_fails', [False, True])
async def test_active_t2_save_then_resolve_t1_does_not_resurrect_removed_write_cache(save_fails):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from agent_runtime.focus_context.file_modify_cache import record_file_modify_diff
    from agent_runtime.focus_context.focus_service import reconcile_state
    from agent_runtime.focus_context.snapshot_builder import build_snapshot, build_t1_patch_from_extraction
    from agent_runtime.focus_context.patch_applier import apply
    from test_t2_compaction_protocol import CTX, _service

    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'old-read', 'problem_id': pid}, output='old observation')
    for index in range(2):
        cid = f'write-{index}'
        _add_round(conv, 'file_modify', {'call_id': cid, 'problem_id': pid}, output='ok')
        record_file_modify_diff(
            conversation_id=conv.id, problem_id=pid, tool_use_id=cid, call_id=cid,
            file_path='a.py', before_content=f'value={index}\n', written_content=f'value={index + 1}\n',
        )
    _tail(conv)
    original = list(conv.messages)
    editor = T2StagingEditor(conv)
    assert not editor.edit_work([
        {'op': 'compact_calls', 'call_ids': ['old-read'], 'replacement_content': 'Exact retained observation'},
        {'op': 'delete_calls', 'call_ids': ['write-0']},
    ])['rejected']
    summary = editor.finish_compaction()
    save = AsyncMock(side_effect=OSError('save failed') if save_fails else None)
    service = _service(
        conversation_repository=SimpleNamespace(save=save),
        t2_runner=SimpleNamespace(run=AsyncMock(return_value=(editor.staging_messages, editor.state, summary))),
    )
    if save_fails:
        with pytest.raises(OSError, match='save failed'):
            await service.maybe_run_t2_compaction(conv, CTX, resolved_model=SimpleNamespace(), high_water_tokens=1)
        assert conv.messages == original
    else:
        assert await service.maybe_run_t2_compaction(
            conv, CTX, resolved_model=SimpleNamespace(), high_water_tokens=1,
        )
    assert reconcile_state(conv).current_problem_id == pid
    _resolve(conv, pid)
    snapshot = build_snapshot(conv, pid)
    if save_fails:
        assert set(snapshot.replaced_write_tool_use_ids) == {'write-0', 'write-1'}
    else:
        assert snapshot.replaced_write_tool_use_ids == ()
        assert snapshot.file_net_diff_section == ''
        assert 'old-read' not in snapshot.replaced_read_tool_use_ids
    patch = build_t1_patch_from_extraction(snapshot, 'job-after-t2', action='replace', extracted_content='New read facts')
    result = apply(conv.messages, [patch], FocusState.from_dict(conv.state.focus_state), allow_last_assistant=True)
    assert not result.failed
    assert result.applied
    if not save_fails:
        assert any(
            isinstance(m, CompactionMessage) and any(
                isinstance(p, TextPart) and p.text == 'Exact retained observation' for p in m.content
            ) for m in result.messages
        )
        calls = {p.tool_use_id for m in result.messages if isinstance(m, AssistantMessage)
                 for p in m.content if isinstance(p, ToolUsePart)}
        assert 'write-1' in calls and 'write-0' not in calls
