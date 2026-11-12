"""T2 review contracts, live collaboration facts, and no-safe-snapshot retry guard."""
import json
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.conversation_message.message.models import AgentDefinitionMessage, AssistantMessage, TextPart, ToolUsePart, UserMessage
from agent_runtime.focus_context.models import FocusState
from agent_runtime.focus_context.inner_brain_prompt import select_context_compactor_prompt
from agent_runtime.focus_context.inner_brain_tools import FinishCompactionRequest
from agent_runtime.focus_context.t2_compactor import T2StagingEditor, render_t2_compactor_index
from test_t2_compaction_protocol import (
    CTX, _add_round, _conversation, _finish_review, _focus, _llm_response, _runner, _service,
)
from test_t2_value_policy import _tail


def test_value_prompt_index_and_metrics_agree_on_active_editability():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'file_read', {'call_id': 'old-read', 'problem_id': pid})
    _add_round(conv, 'message_user', {'call_id': 'old-comm', 'problem_id': pid, 'message': 'obsolete report'})
    _tail(conv)
    editor = T2StagingEditor(conv, target_budget_tokens=1)
    index = render_t2_compactor_index(editor)
    assert 'call_id=old-read' in index and 'call_id=old-comm' in index
    assert '全部记录：不可编辑' not in index
    assert '最多4个完整业务' in _runner(None)._render_system_prompt(editor, agent_instance_id='agent', developer_supported=True)
    metrics = editor.token_metrics()
    assert metrics['protected_tokens'] + metrics['unprotected_tokens'] == metrics['tokens_after']
    assert metrics['editable_candidate_tokens'] > 0
    for developer in (True, False):
        prompt = select_context_compactor_prompt(developer_supported=developer)
        assert '无任务价值' in prompt and '只需结论' in prompt and '仍需细节' in prompt
        assert '当前进行中的问题：保护区之外' in prompt
        assert '不要求固定压缩率' in prompt
        assert '50次T2请求只是防无限循环' in prompt


@pytest.mark.parametrize('developer_supported', [True, False])
def test_t2_context_has_only_identity_collaboration_and_index(developer_supported):
    conv = _conversation()
    pid = _focus(conv)
    _tail(conv)
    facts = {
        'unreleased_agents': [{'instance_id': 'child-live', 'runtime_status': 'paused', 'relation': 'child'}],
        'pending_results': 'not_tracked; infer obligations from communication history',
        'availability': 'available',
    }
    editor = T2StagingEditor(
        conv, target_budget_tokens=12345, job_id='t2-log-only-id', collaboration_context=facts,
    )
    template = select_context_compactor_prompt(developer_supported=developer_supported)
    assert set(re.findall(r'\{\{(\w+)\}\}', template)) == {
        'target_agent_name', 'target_instance_id', 'pending_work_and_agents_table', 'history_index',
    }
    prompt = _runner(None)._render_system_prompt(
        editor, agent_instance_id='agent', developer_supported=developer_supported,
    )
    for removed_label in ('源快照：', '当前 token：', '当前焦点及挂起工作：', '保护记录及必留信息：'):
        assert removed_label not in template and removed_label not in prompt
    assert 't2-log-only-id' not in prompt
    assert editor.job_id == 't2-log-only-id'  # Internal audit identity is unchanged.
    assert '{{' not in prompt
    facts_line = next(line for line in prompt.splitlines() if line.startswith('真实协作状态：'))
    assert json.loads(facts_line.removeprefix('真实协作状态：')) == facts
    assert prompt.count('结构化编辑索引：') == 1
    assert prompt.count(f'title="{editor.state.problems[0].title}"') == 1
    assert f'焦点问题 (保护区之外可精确编辑): {pid}' in prompt
    assert '## 3. 工作分段' in prompt and '## 6. 保护记录' in prompt
    assert f'"tokens_after": {editor.current_tokens()}' in prompt
    assert '"target_token_budget": 12345' in prompt
    for record in editor.protection.records:
        if developer_supported and isinstance(record, AgentDefinitionMessage):
            assert '所有 Agent 定义（developer 消息，无可用编辑目标）' in prompt
        else:
            assert record.message_id in prompt


def test_finish_requires_complete_review_and_reports_real_metrics_above_budget():
    conv = _conversation()
    _focus(conv)
    _tail(conv)
    editor = T2StagingEditor(conv, target_budget_tokens=1, require_review=True)
    with pytest.raises(ValueError, match='Finish requires'):
        editor.finish_compaction()
    incomplete = {**_finish_review(), 'reviewed_scopes': ['work', 'work', 'communication']}
    with pytest.raises(ValueError, match='Finish requires'):
        editor.finish_compaction(incomplete)
    with pytest.raises(ValueError):
        FinishCompactionRequest.model_validate({})
    summary = editor.finish_compaction({**_finish_review(), 'completion_reason': 'no_safe_candidates'})
    assert summary['review_completed']
    assert summary['completion_reason'] == 'no_safe_candidates'
    assert not summary['budget_met']
    assert summary['saved_tokens'] == 0
    assert summary['recent_preserved_rounds'] == 4
    assert summary['tokens_after'] == editor.current_tokens()
    assert editor.finish_compaction() == summary


def test_runtime_lease_is_not_confused_with_pending_result_and_prevents_topology_cleanup():
    conv = _conversation()
    pid = _focus(conv)
    _add_round(conv, 'create_subagent', {'call_id': 'create', 'problem_id': pid},
               output='{"agent_instance_id":"child"}')
    create_message_id = conv.messages[-2].message_id
    _add_round(conv, 'end_subagent', {'call_id': 'release', 'problem_id': pid, 'child_agent_instance_ids': ['child']})
    conv.append_message(UserMessage(message_id='old-user', content=[TextPart(text='obsolete')]))
    _tail(conv)
    runner = _runner(None)
    runner.runtime = SimpleNamespace(
        list_unreleased_child_agent_instances=lambda _id: [SimpleNamespace(
            instance_id='child', agent_definition_id='worker', status='ready',
        )],
        get_parent_agent_instance=lambda _id: None,
        get_agent_instance=lambda _id: SimpleNamespace(pending_user_messages=('pending',), agent_definition_id='builder'),
    )
    facts = runner.collaboration_snapshot('agent')
    assert facts['pending_incoming_count'] == 1
    assert facts['unreleased_agents'][0]['runtime_status'] == 'ready'
    assert facts['pending_results'].startswith('not_tracked')
    editor = T2StagingEditor(conv, collaboration_context=facts)
    assert 'live_relationship' in editor.protection.reasons[create_message_id]
    assert not editor.edit_communication([{'op': 'delete', 'message_id': 'old-user'}])['rejected']
    calls = editor._build_index()[0]
    assert 'create' in calls and 'release' in calls
    assert _runner(None).collaboration_snapshot('agent')['availability'] == 'unknown'


@pytest.mark.asyncio
async def test_no_safe_snapshot_is_persisted_and_changes_invalidate_it():
    conv = _conversation()
    _focus(conv)
    _tail(conv)
    calls = 0
    status = {'value': 'ready'}

    async def run(source, **_kwargs):
        nonlocal calls
        calls += 1
        editor = T2StagingEditor(source, require_review=True)
        summary = editor.finish_compaction({**_finish_review(), 'completion_reason': 'no_safe_candidates'})
        return editor.staging_messages, editor.state, summary

    runner = SimpleNamespace(run=run, collaboration_snapshot=lambda _id: {'status': status['value']})
    save = AsyncMock()
    service = _service(conversation_repository=SimpleNamespace(save=save), t2_runner=runner)
    args = {'resolved_model': SimpleNamespace(), 'high_water_tokens': 1}
    assert await service.maybe_run_t2_compaction(conv, CTX, **args)
    marker = FocusState.from_dict(conv.state.focus_state).t2_no_safe_snapshot_id
    assert marker
    assert not await service.maybe_run_t2_compaction(conv, CTX, **args)
    assert calls == 1
    status['value'] = 'running'
    assert await service.maybe_run_t2_compaction(conv, CTX, **args)
    assert calls == 2
    conv.append_message(UserMessage(content=[TextPart(text='new requirement')]))
    assert await service.maybe_run_t2_compaction(conv, CTX, **args)
    assert calls == 3
    assert not await service.maybe_run_t2_compaction(conv, CTX, **args)


@pytest.mark.asyncio
async def test_pending_tool_results_skip_t2_before_mutation():
    runner = SimpleNamespace(run=AsyncMock())
    service = _service(
        conversation_repository=SimpleNamespace(has_pending_tool_results=AsyncMock(return_value=True)),
        t2_runner=runner,
    )
    assert not await service.maybe_run_t2_compaction(_conversation(), CTX, resolved_model=SimpleNamespace(), high_water_tokens=1)
    runner.run.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_finish_review_and_parallel_helper_calls_are_rejected_then_recover():
    count = 0

    async def send(_request):
        nonlocal count
        count += 1
        if count == 1:
            return _llm_response(ToolUsePart(tool_use_id='empty', name='finish_compaction', input={}))
        finish = ToolUsePart(tool_use_id=f'finish-{count}', name='finish_compaction', input=_finish_review())
        if count == 2:
            return _llm_response(finish, ToolUsePart(
                tool_use_id='parallel', name='edit_work', input={'edits': [{'op': 'delete_inherited_background'}]},
            ))
        return _llm_response(finish)

    _, _, summary = await _runner(send).run(_conversation(), resolved_model=SimpleNamespace(api_format='openai_responses'))
    assert count == 3
    assert summary['review_completed'] and summary['completion_reason'] == 'review_complete'
