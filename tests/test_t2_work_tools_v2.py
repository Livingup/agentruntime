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
    assert 'f-shelved' in call_ids and 'r-shelved' in call_ids
    assert 'f-closed' not in call_ids and 'r-closed' not in call_ids
    assert 'c-read-1' not in call_ids and 'c-write-1' not in call_ids and 's-read-1' not in call_ids

    compactions = [m for m in editor.staging_messages if isinstance(m, CompactionMessage)]
    assert len(compactions) == 2
    assert any(
        any(isinstance(p, ImagePart) and p.resource_id == 'img-parser' for p in m.content)
        for m in compactions
    )
    assert editor.finish_compaction()['status'] == 'committed'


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
