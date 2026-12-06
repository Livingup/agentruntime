"""Tests for T2 v2 editing primitives: compact_problem_work, out-of-segment work, and anti-no-op."""
from __future__ import annotations

import pytest

from agent_runtime.conversation_message.message.models import (
    AssistantMessage,
    CompactionMessage,
    ImagePart,
    LocalAgentMessage,
    SystemMessage,
    TextPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.focus_context.t2_compactor import T2StagingEditor
from test_t2_compaction_protocol import _add_round, _conversation, _focus, _resolve, _tool_names


def test_compact_problem_work_on_closed_and_shelved_preserves_communications_and_anchors():
    conv = _conversation()
    # 1) Closed problem with interleaved user/local-agent communications, image attachment, and multiple work calls
    pid_closed = _focus(conv, call_id='f-closed', title='investigate parser')
    _add_round(
        conv,
        'file_read',
        {'call_id': 'c-read-1', 'problem_id': pid_closed},
        output='very long file dump ' * 40,
        image_id='img-parser',
    )
    conv.append_message(
        UserMessage(message_id='msg_user_mid', content=[TextPart(text='Please keep checking edge cases.')])
    )
    _add_round(
        conv,
        'message_user',
        {'call_id': 'c-comm-out', 'problem_id': pid_closed, 'message': 'Progress update'},
    )
    _add_round(
        conv,
        'file_modify',
        {'call_id': 'c-write-1', 'problem_id': pid_closed},
        output='modified parser.py lines 10-40 successfully ' * 15,
    )
    _resolve(conv, pid_closed, call_id='r-closed', outcome='solved')

    # 2) Shelved problem with work + interleaved agent communication
    pid_shelved = _focus(conv, call_id='f-shelved', title='migrate index')
    _add_round(
        conv,
        'file_read',
        {'call_id': 's-read-1', 'problem_id': pid_shelved},
        output='large schema inspection output ' * 30,
    )
    conv.append_message(
        LocalAgentMessage(
            message_id='msg_local_mid',
            sender_name='helper',
            sender_instance_id='helper-1',
            target_instance_id='agent',
            content=[TextPart(text='Wait until migration window.')],
        )
    )
    _resolve(conv, pid_shelved, call_id='r-shelved', outcome='shelved')

    # 3) Current active open problem + tail
    pid_open = _focus(conv, call_id='f-open', title='active task')
    _add_round(conv, 'file_read', {'call_id': 'o-read-1', 'problem_id': pid_open}, output='active read')
    for idx in range(4):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    editor = T2StagingEditor(conv)
    # Active open problem cannot be whole-compacted
    rejected_open = editor.edit_work([
        {
            'op': 'compact_problem_work',
            'problem_id': pid_open,
            'replacement_content': 'should reject open',
        }
    ])
    assert rejected_open['rejected'][0]['reason'] == 'active_problem_protected'

    # Closed and shelved problems can be one-shot compacted while keeping communications & shelved anchors
    res = editor.edit_work([
        {
            'op': 'compact_problem_work',
            'problem_id': pid_closed,
            'replacement_content': 'Parser fixed in parser.py L10-40.',
        },
        {
            'op': 'compact_problem_work',
            'problem_id': pid_shelved,
            'replacement_content': 'Index schema checked; pending migration window.',
        },
    ])
    assert not res['rejected']
    assert len(res['applied']) == 2

    msg_ids = {m.message_id for m in editor.staging_messages}
    assert 'msg_user_mid' in msg_ids
    assert 'msg_local_mid' in msg_ids
    call_ids = {
        p.tool_use_id
        for m in editor.staging_messages if isinstance(m, AssistantMessage)
        for p in m.content if isinstance(p, ToolUsePart)
    }
    assert 'c-comm-out' in call_ids
    assert 'f-shelved' not in call_ids and 'r-shelved' not in call_ids
    assert 'f-closed' not in call_ids and 'r-closed' not in call_ids
    assert 'c-read-1' not in call_ids and 'c-write-1' not in call_ids and 's-read-1' not in call_ids
    assert editor.state.shelved_problems[pid_shelved]['title'] == 'migrate index'
    assert all(p.state != 'closed' for p in editor.state.problems if p.problem_id == pid_shelved)

    compactions = [m for m in editor.staging_messages if isinstance(m, CompactionMessage)]
    assert len(compactions) == 2
    assert any(
        any(isinstance(p, ImagePart) and p.resource_id == 'img-parser' for p in m.content)
        for m in compactions
    )
    assert editor.finish_compaction()['status'] == 'committed'
    from agent_runtime.conversation_message.message.models import Conversation as _Conv
    from agent_runtime.focus_context.focus_service import reconcile_state
    reconciled_conv = _Conv(id='tmp', general_system_prompt_template_id='runtime.general', messages=editor.staging_messages)
    reconciled_conv.state.focus_state = editor.state.to_dict()
    reconciled = reconcile_state(reconciled_conv)
    assert any(p.problem_id == pid_shelved and p.state == 'shelved' for p in reconciled.problems)


def test_compact_problem_work_protects_recent_window_and_rolls_back():
    conv = _conversation()
    pid = _focus(conv, call_id='f-recent')
    _add_round(conv, 'file_read', {'call_id': 'r-recent', 'problem_id': pid}, output='x' * 500)
    # Only resolve without adding 4 tail messages -> falls inside recent_window protection
    _resolve(conv, pid, call_id='res-recent', outcome='solved')
    conv.messages = conv.messages[:-4]
    editor = T2StagingEditor(conv)
    snapshot = list(editor.staging_messages)
    res = editor.edit_work([
        {
            'op': 'compact_problem_work',
            'problem_id': pid,
            'replacement_content': 'short',
        }
    ])
    assert res['rejected'][0]['reason'] == 'protected_target'
    assert editor.staging_messages == snapshot


def test_out_of_segment_work_delete_and_replace_supported():
    conv = _conversation()
    _add_round(conv, 'file_read', {'call_id': 'orphan-read', 'problem_id': None}, output='orphan noise ' * 30)
    conv.append_message(SystemMessage(message_id='msg_orphan_sys', content=[TextPart(text='orphan sys hint ' * 20)]))
    for idx in range(4):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    editor = T2StagingEditor(conv)
    res = editor.edit_work([
        {'op': 'delete_calls', 'call_ids': ['orphan-read']},
        {'op': 'replace_message', 'message_id': 'msg_orphan_sys', 'new_content': 'concise hint'},
    ])
    assert not res['rejected']
    assert 'file_read' not in _tool_names(editor.staging_messages)
    assert any(
        isinstance(m, SystemMessage) and m.content[0].text == 'concise hint'
        for m in editor.staging_messages
    )


def test_anti_noop_rejects_replacements_that_do_not_reduce_tokens():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(
        conv,
        'file_read',
        {'call_id': 'read-long', 'problem_id': pid},
        output='short content ' * 4,
    )
    long_comm = 'This is a communication message with enough tokens to evaluate shortening accurately. ' * 2
    conv.append_message(UserMessage(message_id='msg_long_user', content=[TextPart(text=long_comm)]))
    conv.append_message(
        CompactionMessage(
            message_id='msg_long_comp',
            content=[TextPart(text='Existing work compaction summary with enough words to exceed minimum threshold.')],
        )
    )
    _resolve(conv, pid)

    editor = T2StagingEditor(conv)
    bloated = 'Bloated replacement text that is much longer than the original content! ' * 60

    work_noop = editor.edit_work([
        {'op': 'compact_calls', 'call_ids': ['read-long'], 'replacement_content': bloated},
        {'op': 'compact_problem_work', 'problem_id': pid, 'replacement_content': bloated},
        {'op': 'replace_message', 'message_id': 'msg_long_comp', 'new_content': bloated},
    ])
    assert len(work_noop['applied']) == 0
    assert [r['reason'] for r in work_noop['rejected']] == [
        'no_token_reduction',
        'no_token_reduction',
        'no_token_reduction',
    ]

    comm_noop = editor.edit_communication([
        {'op': 'replace', 'message_id': 'msg_long_user', 'new_content': bloated},
    ])
    assert comm_noop['rejected'][0]['reason'] == 'no_token_reduction'

    comm_ok = editor.edit_communication([
        {'op': 'replace', 'message_id': 'msg_long_user', 'new_content': 'Shortened user requirement.'},
    ])
    assert not comm_ok['rejected']


def test_delete_calls_partial_success_and_out_of_segment_failed_call_editable():
    from agent_runtime.focus_context.focus_service import FocusContextService
    from agent_runtime.communication.runtime_event_publisher import NoopRuntimeEventPublisher
    from test_focus_context import lifecycle as _lifecycle, _focused as _foc

    svc = FocusContextService(repository=None, conversation_repository=None, event_publisher=NoopRuntimeEventPublisher())
    conv = _conversation()
    pid = _foc(_lifecycle(svc, conv, 'focus', {'call_id': 'f-open', 'title': 'main', 'problem_id': None}))
    _add_round(conv, 'file_read', {'call_id': 'in-closed-seg', 'problem_id': pid}, output='validation error')
    _lifecycle(svc, conv, 'resolve', {'call_id': 'res-closed-1', 'problem_id': pid, 'outcome': 'shelved', 'conclusion': 'done 1'})
    # Out-of-segment call carrying problem_id (like a blocked call between segments when problem was shelved/reopened)
    _add_round(conv, 'file_read', {'call_id': 'orphan-with-pid', 'problem_id': pid}, output='not open error')
    _foc(_lifecycle(svc, conv, 'focus', {'call_id': 'f-active-2', 'title': None, 'problem_id': pid}))
    svc.reconcile(conv)
    for idx in range(5):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    editor = T2StagingEditor(conv)
    # Mixed batch: valid calls ('in-closed-seg', 'orphan-with-pid'), active protected anchor ('f-active-2'), missing ('nope')
    res = editor.edit_work([
        {'op': 'delete_calls', 'call_ids': ['in-closed-seg', 'orphan-with-pid', 'f-active-2', 'nope']},
    ])
    assert not res['rejected']
    assert len(res['applied']) == 1
    assert set(res['applied'][0]['deleted_call_ids']) == {'in-closed-seg', 'orphan-with-pid'}
    rej_items = {item['call_id']: item['reason'] for item in res['applied'][0]['rejected_items']}
    assert rej_items == {'f-active-2': 'protected_target', 'nope': 'target_not_found'}


def test_segment_work_tools_on_open_problem_closed_segments_and_o1_protection():
    from agent_runtime.focus_context.t2_compactor import render_t2_compactor_index
    from agent_runtime.focus_context.t2_protection import build_t2_protection
    from agent_runtime.focus_context.focus_service import FocusContextService, reconcile_state
    from agent_runtime.communication.runtime_event_publisher import NoopRuntimeEventPublisher
    from agent_runtime.conversation_message.message.models import Conversation as _Conv

    service = FocusContextService(repository=None, conversation_repository=None, event_publisher=NoopRuntimeEventPublisher())
    conv = _conversation()
    from test_focus_context import lifecycle as _lifecycle, _focused as _foc
    p1 = _foc(_lifecycle(service, conv, 'focus', {'call_id': 'f-seg1', 'title': 'long open task', 'problem_id': None}))
    _add_round(conv, 'file_read', {'call_id': 's1-read', 'problem_id': p1}, output='seg1 verbose dump ' * 30)
    conv.append_message(UserMessage(message_id='msg_s1_user', content=[TextPart(text='Keep this constraint.')]))
    _lifecycle(service, conv, 'resolve', {'call_id': 'r-seg1', 'problem_id': p1, 'outcome': 'shelved', 'conclusion': 'done 1'})

    _foc(_lifecycle(service, conv, 'focus', {'call_id': 'f-seg2', 'title': None, 'problem_id': p1}))
    _add_round(conv, 'file_read', {'call_id': 's2-read', 'problem_id': p1}, output='seg2 verbose dump ' * 30)
    _lifecycle(service, conv, 'resolve', {'call_id': 'r-seg2', 'problem_id': p1, 'outcome': 'shelved', 'conclusion': 'done 2'})

    _foc(_lifecycle(service, conv, 'focus', {'call_id': 'f-seg3-open', 'title': None, 'problem_id': p1}))
    _add_round(conv, 'file_read', {'call_id': 's3-read', 'problem_id': p1}, output='active read')
    for idx in range(4):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    state = service.reconcile(conv)
    seg1_id, seg2_id, seg3_id = [s.segment_id for s in state.segments]
    prot = build_t2_protection(conv.messages, state)
    # O(1) bounded: historical closed segments seg1/seg2 are NOT locked by problem_state_anchor!
    # Only the active unclosed segment's focus AssistantMessage (+ paired ToolMessage) has problem_state_anchor.
    anchor_mids = {mid for mid, reasons in prot.reasons.items() if 'problem_state_anchor' in reasons}
    seg3_focus_mid = state.segments[2].focus_message_id
    seg3_focus_tool_mid = conv.messages[
        next(i for i, m in enumerate(conv.messages) if m.message_id == seg3_focus_mid) + 1
    ].message_id
    assert anchor_mids == {seg3_focus_mid, seg3_focus_tool_mid}

    editor = T2StagingEditor(conv)
    idx_text = render_t2_compactor_index(editor)
    assert f'segment_id={seg1_id}' in idx_text
    assert f'segment_id={seg2_id}' in idx_text
    assert 'call_ids=' in idx_text

    # compact_segment_work on seg1, delete_segment_work on seg2 + reject seg3 (active) in partial batch
    res = editor.edit_work([
        {'op': 'compact_segment_work', 'segment_id': seg1_id, 'replacement_content': 'seg1 distilled conclusion.'},
        {'op': 'delete_segment_work', 'segment_ids': [seg2_id, seg3_id]},
    ])
    assert not res['rejected']
    assert len(res['applied']) == 2
    assert res['applied'][1]['rejected_items'] == [{'segment_id': seg3_id, 'reason': 'active_segment_protected'}]
    assert 'msg_s1_user' in {m.message_id for m in editor.staging_messages}
    from agent_runtime.focus_context.retention_policy import get_part_call_id
    remaining_cids = {
        get_part_call_id(p) for m in editor.staging_messages if isinstance(m, AssistantMessage)
        for p in m.content if isinstance(p, ToolUsePart)
    }
    assert 'f-seg1' not in remaining_cids and 'r-seg1' not in remaining_cids
    assert 'f-seg2' not in remaining_cids and 'r-seg2' not in remaining_cids
    assert 'f-seg3-open' in remaining_cids

    # Calling compact_problem_work on already compacted problem -> already_empty (if closed)
    # Reconcile keeps p1 open and seg3 active
    tmp_conv = _Conv(id='tmp2', general_system_prompt_template_id='runtime.general', messages=editor.staging_messages)
    tmp_conv.state.focus_state = editor.state.to_dict()
    reconciled = reconcile_state(tmp_conv)
    assert reconciled.current_problem_id == p1
    assert len(reconciled.segments) == 1 and reconciled.segments[0].segment_id == seg3_id


def test_diagnostics_already_empty_and_comm_id_type_mismatch_and_cjk_fallback(monkeypatch):
    from agent_runtime.conversation_message.message import context_token_estimator as cte

    conv = _conversation()
    pid = _focus(conv, call_id='f-1')
    _add_round(conv, 'file_read', {'call_id': 'read-1', 'problem_id': pid}, output='dump ' * 40)
    conv.append_message(UserMessage(message_id='msg_u1', content=[TextPart(text='user instruction ' * 5)]))
    _add_round(conv, 'message_user', {'call_id': 'comm-call-1', 'problem_id': pid, 'message': 'hello'})
    _resolve(conv, pid, call_id='r-1', outcome='solved')
    for idx in range(4):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    editor = T2StagingEditor(conv)
    first = editor.edit_work([{'op': 'delete_problem_work', 'problem_ids': [pid]}])
    assert not first['rejected']
    second = editor.edit_work([{'op': 'compact_problem_work', 'problem_id': pid, 'replacement_content': 'x'}])
    assert second['rejected'][0]['reason'] == 'already_empty'

    # id_type_mismatch in edit_communication
    mismatch = editor.edit_communication([
        {'op': 'replace', 'call_id': 'msg_u1', 'new_content': 'short'},
        {'op': 'delete', 'message_id': 'comm-call-1'},
    ])
    assert [r['reason'] for r in mismatch['rejected']] == ['id_type_mismatch', 'id_type_mismatch']

    # CJK fallback heuristic should be significantly larger than len // 4 when tiktoken unavailable
    monkeypatch.setattr(cte, '_TIKTOKEN_ENCODING', None)
    cn_text = '这是一段中文测试文本用于校验离线估算精度' * 10
    assert cte._estimate_text_tokens(cn_text) > len(cn_text) // 2
