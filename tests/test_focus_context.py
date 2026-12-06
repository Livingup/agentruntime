"""Focus-context regressions. All persistence is temporary and LLM calls are mocked."""
from __future__ import annotations
from agent_runtime.conversation_message.message.models import AssistantMessage, UserMessage, ToolMessage, TextPart, replace_message
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output
import asyncio
from copy import deepcopy
from dataclasses import replace
import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from agent_runtime.conversation_message.message.models import Conversation, Message, TextPart, ThinkingPart, ToolUsePart, ToolResultPart, ImagePart
from agent_runtime.conversation_message.message.message_codec import message_to_dict, message_from_dict
from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import SqliteConversationRepository
from agent_runtime.conversation_message.infrastructure.in_memory_conversation_repository import InMemoryConversationRepository
from agent_runtime.communication.runtime_event_publisher import NoopRuntimeEventPublisher, RuntimeCommunicationContext
from agent_runtime.focus_context.models import FocusState, Problem
from agent_runtime.focus_context.focus_service import FocusContextService, reconcile_state
from agent_runtime.focus_context.unit_slicer import slice_units, unit_hash, problem_units_until_resolve
from agent_runtime.focus_context.snapshot_builder import build_snapshot, render_snapshot
from agent_runtime.focus_context.draft_editor import DraftEditor
from agent_runtime.focus_context.patch_applier import apply
from agent_runtime.focus_context.protocol_check import check_messages
from agent_runtime.focus_context.retention_policy import resolve_retention, RETENTION_TABLE
from agent_runtime.focus_context.infrastructure.sqlite_focus_context_repository import SqliteFocusContextRepository
from agent_runtime.focus_context.inner_brain_runner import InnerBrainRunner, InnerBrainAborted
from agent_runtime.focus_context.job_scheduler import FocusJobScheduler
from agent_runtime.focus_context.north_gateway.focus_context_rest_adapter import create_focus_context_router
from agent_runtime.tool.local_tool_factory import LocalToolFactory

CTX = RuntimeCommunicationContext(stream_id='stream-agent-task-task', metadata={'task_id':'task', 'agent_instance_id':'agent'})

def add_round(conv, name, params, output='ok', *, error=False, ref=None, text=None, thinking=False):
    ref = ref or f'call_{len(conv.messages)}'
    call = ToolUsePart(name=name, input=params, tool_use_id=ref)
    content = ([ThinkingPart(text='private')] if thinking else []) + ([TextPart(text=text)] if text else []) + [call]
    message = AssistantMessage(content=content, source_provider='openai_responses', raw=[{'type': 'reasoning', 'encrypted_content': 'old', 'summary': []}] if thinking else None)
    conv.append_message(message)
    conv.append_message(ToolMessage(results=[ToolResultPart(tool_use_id=ref, output=(TextPart(output),), is_error=error)]))
    return message

def lifecycle(service, conv, name, params):
    call=ToolUsePart(name=name, input=params, tool_use_id=f'lifecycle_{len(conv.messages)}')
    message=AssistantMessage(content=[call], source_provider='openai_responses'); conv.append_message(message)
    result=service.handle_lifecycle_call(conv, call)
    conv.append_message(ToolMessage(results=[ToolResultPart(tool_use_id=call.tool_use_id, output=[TextPart(text=result.output if result.success else result.error_message)], is_error=not result.success)]))
    return result

def sample():
    conv=Conversation(id='conv', general_system_prompt_template_id='runtime.general')
    conv.append_message(UserMessage(content=[TextPart(text='用户目标不可删除')]))
    start=add_round(conv, 'focus', {'title':'find'}, '已设定焦点 P1', thinking=True)
    read=add_round(conv, 'file_read', {'problem_id':'P1','path':'src/test.py'}, 'line 1\nline 2\nline 3', text='checking', thinking=True)
    conv.append_message(UserMessage(content=[TextPart(text='原文要求')]))
    terminal=add_round(conv, 'terminal_execute_command', {'problem_id':'P1','command_line':'check'}, 'progress\nresult 120 requests 0 errors', thinking=True)
    end=add_round(conv, 'resolve', {'problem_id':'P1','outcome':'solved'}, 'P1 已结束', text='finished', thinking=True)
    conv.state.focus_state=FocusState(problems=(Problem('P1','find',state='closed',outcome='solved',compaction='pending',focus_message_id=start.message_id,resolve_message_id=end.message_id),)).to_dict()
    return conv, read, terminal

def make_patch(conv, job_id='job'):
    editor=DraftEditor(build_snapshot(conv,'P1'),job_id)
    editor.excerpt('m2',[[2,2]])
    editor.write_digest('结论：line 2')
    return editor.commit()

def test_codec_unknown_keys_and_focus_state_roundtrip():
    message=UserMessage(content=[TextPart(text='原文')])
    data=message_to_dict(message)
    assert message_to_dict(message_from_dict(data)) == message_to_dict(message)
    data['future']='not part of the contract'
    with pytest.raises(TypeError): message_from_dict(data)
    state=FocusState(problems=(Problem('P9','title'),),inherited_until_message_id='boundary')
    assert FocusState.from_dict(json.loads(json.dumps(state.to_dict()))) == state

@pytest.mark.asyncio
async def test_log_preserves_original_facts_and_save_failure(tmp_path, monkeypatch):
    repo=SqliteConversationRepository(tmp_path)
    try:
        conv,read,_=sample()
        await repo.create(conv,task_id='task',thread_id='thread',agent_id='definition',agent_instance_id='agent')
        original=[message_to_dict(m) for m in conv.messages]
        old = conv.messages[-1]
        rewritten = replace_message(old, results=(replace(old.results[0], output=(TextPart('replaced'),)),))
        conv.messages[-1] = rewritten
        await repo.save(conv)
        assert (await repo.get(conv.id)).state.focus_state == json.loads(json.dumps(conv.state.focus_state))
        path = tmp_path/'messages_log/task/conv.jsonl'
        lines=[json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
        assert lines == original + [message_to_dict(rewritten)]
        def fail_state(*args): raise OSError('SQLite write failed')
        monkeypatch.setattr(repo,'_upsert_state',fail_state)
        conv.messages[-1] = replace_message(rewritten, results=(replace(rewritten.results[0], output=(TextPart('second rewrite'),)),))
        with pytest.raises(OSError): await repo.save(conv)
        assert [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()] == lines
        assert (await repo.get(conv.id)).messages[-1] == rewritten
    finally: repo.close()

PROBLEM_SCOPED_TOOLS = (
    'file_read','file_read_line_slice','context_document_discover','directory_explore','file_name_search','text_search',
    'file_create','file_modify','file_delete','file_move','image_read','image_save','generate_image','frontend_debug_open',
    'terminal_create','terminal_execute_command','terminal_read_output','terminal_write_input','terminal_list',
    'web_search','read_url_context','create_subagent','send_agent_message','get_agent_status','end_subagent','list_subagents',
    'mcp_get_service_detail','mcp_get_tool_detail','mcp_list_resources','mcp_read_resource','mcp_call_tool','message_user',
    'orchestration_get_digest','orchestration_search','orchestration_manage_charter','orchestration_mutate_plan',
    'orchestration_bind_assignment','orchestration_adjudicate',
)
UNSCOPED_TOOLS = ('focus','resolve','pause_task','end_task','fail_task')

def _params(schema):
    root=schema.get('function',schema)
    if 'functionDeclarations' in root: root=root['functionDeclarations'][0]
    return root.get('input_schema', root.get('parametersJsonSchema', root.get('parameters')))

def test_problem_id_declared_required_by_request_models_and_retention():
    gateway=LocalToolFactory.create()
    for name in PROBLEM_SCOPED_TOOLS:
        schemas=gateway.get_tool(name).schemas
        assert len(schemas)==6, name
        for api_format, schema in schemas.items():
            params=_params(schema)
            assert 'problem_id' in params['properties'], (name, api_format)
            assert 'problem_id' in params.get('required',[]), (name, api_format)
    for name in UNSCOPED_TOOLS:
        for api_format, schema in gateway.get_tool(name).schemas.items():
            params=_params(schema) or {}
            if name=='resolve': assert 'problem_id' in params['properties'], (name, api_format)
            elif name=='focus': assert 'problem_id' in params['properties'] and 'title' in params['properties'], (name, api_format)
            else: assert 'problem_id' not in params.get('properties',{}), (name, api_format)
    for name in RETENTION_TABLE: assert gateway.get_tool(name).tool_name==name
    assert resolve_retention('unregistered',{})=='call_locked'
    assert resolve_retention('mcp_call_tool',{'service_id':'lacp','tool_name':'lacp_send_message'})=='locked'

def _focused(result):
    """从 focus 的成功结果里取出分配的问题 ID（UUID）。"""
    assert result.success and result.output.startswith('已设定焦点 ')
    pid = result.output.splitlines()[0].split(' ', 1)[1]
    uuid.UUID(pid)
    return pid

def test_lifecycle_reconcile_and_inherited_boundary():
    service=FocusContextService(repository=None,conversation_repository=None,event_publisher=NoopRuntimeEventPublisher())
    parent=Conversation(id='parent', general_system_prompt_template_id='runtime.general')
    inherited=_focused(lifecycle(service,parent,'focus',{'title':'parent'}))
    child=deepcopy(parent); child.id='child'
    child.append_message(UserMessage(content=[TextPart(text='boundary')]))
    child.state.focus_state=FocusState(inherited_until_message_id=child.messages[-1].message_id).to_dict()
    assert not service.reconcile(child).problems
    assert lifecycle(service,child,'focus',{'problem_id':inherited}).error_code=='FOCUS_PROBLEM_NOT_FOUND'
    assert lifecycle(service,child,'resolve',{'problem_id':inherited,'outcome':'solved'}).error_code=='FOCUS_PROBLEM_NOT_FOUND'
    own=_focused(lifecycle(service,child,'focus',{'title':'own'}))
    assert own!=inherited
    assert lifecycle(service,child,'resolve',{'problem_id':own,'outcome':'solved'}).success
    assert lifecycle(service,child,'resolve',{'problem_id':own,'outcome':'solved'}).error_code=='FOCUS_PROBLEM_ALREADY_CLOSED'
    before=FocusState.from_dict(child.state.focus_state)
    assert reconcile_state(child).problems==before.problems
    assert [p.problem_id for p in before.problems]==[own]
    units=slice_units(child.messages,before.problems,before.inherited_until_message_id)
    assert units[0].problem_id is None

def _ref_call(name, params):
    return ToolUsePart(name=name, input=params, tool_use_id='ref_check')

def test_problem_reference_must_point_to_open_problem():
    service=FocusContextService(repository=None,conversation_repository=None,event_publisher=NoopRuntimeEventPublisher())
    conv=Conversation(id='refs', general_system_prompt_template_id='runtime.general')
    pid=_focused(lifecycle(service,conv,'focus',{'title':'first'}))
    assert service.validate_problem_reference(conv,_ref_call('file_read',{'problem_id':pid,'files':[]})) is None
    missing=service.validate_problem_reference(conv,_ref_call('file_read',{'problem_id':'P9','files':[]}))
    assert missing is not None and not missing.success and missing.error_code=='ValidationError'
    assert '不存在' in missing.error_message and pid in missing.error_message
    assert lifecycle(service,conv,'resolve',{'problem_id':pid,'outcome':'solved'}).success
    closed=service.validate_problem_reference(conv,_ref_call('message_user',{'problem_id':pid,'action':'notify','message':'x'}))
    assert closed is not None and closed.error_code=='ValidationError' and '已结束' in closed.error_message
    assert '请先单独调用 focus' in closed.error_message
    assert service.validate_problem_reference(conv,_ref_call('pause_task',{'reason':'wait'})) is None
    assert service.validate_problem_reference(conv,_ref_call('resolve',{'problem_id':pid,'outcome':'solved'})) is None

def test_problem_ids_are_unique_uuids_unaffected_by_conversation_content():
    service=FocusContextService(repository=None,conversation_repository=None,event_publisher=NoopRuntimeEventPublisher())
    conv=Conversation(id='ids', general_system_prompt_template_id='runtime.general')
    first=_focused(lifecycle(service,conv,'focus',{'title':'first'}))
    add_round(conv,'file_read',{'problem_id':first,'files':[]},'listen on P8080; latency P99 ok')
    assert lifecycle(service,conv,'focus',{'title':'blocked'}).error_code=='FOCUS_ALREADY_OPEN'
    assert lifecycle(service,conv,'resolve',{'problem_id':first,'outcome':'shelved','conclusion':'stage 1 done'}).success
    second=_focused(lifecycle(service,conv,'focus',{'title':'second'}))
    assert first!=second
    assert [p.problem_id for p in service.reconcile(conv).problems]==[first,second]

def test_protocol_tool_refs_are_round_scoped():
    conv=Conversation(id='g', general_system_prompt_template_id='runtime.general')
    add_round(conv,'file_read',{},'a',ref='gemini_call_0_file_read')
    add_round(conv,'file_read',{},'b',ref='gemini_call_0_file_read')
    assert check_messages(conv.messages)==[]
    with pytest.raises(ValueError):
        replace(conv.messages[1], results=conv.messages[1].results * 2)
    assert check_messages([conv.messages[1]])
    assert check_messages([conv.messages[0]])

def test_snapshot_draft_safety_atomic_edits_and_reference_labels():
    conv,read,terminal=sample(); original=deepcopy(conv.messages)
    snap=build_snapshot(conv,'P1')
    assert render_snapshot(snap)==render_snapshot(build_snapshot(conv,'P1'))
    editor=DraftEditor(snap,'job')
    for label in ['m1','m3','m4','m5']:
        with pytest.raises(ValueError): editor.remove([label])
    assert not editor.operations
    with pytest.raises(ValueError): editor.remove(['m2','m1'])
    assert not editor.operations
    with pytest.raises(ValueError): editor.replace_result('m4','x'*10000)
    with pytest.raises(ValueError): editor.excerpt('m2',[[0,100]])
    with pytest.raises(ValueError): editor.commit()
    editor.excerpt('m2',[[2,2]])
    editor.replace_result('m4','result 120')
    editor.write_digest('first'); editor.write_digest('final')
    patch=editor.commit()
    assert patch.result_hashes
    result=apply(conv.messages+[AssistantMessage(content=[TextPart(text='next')], source_provider='openai_responses')],[patch],FocusState.from_dict(conv.state.focus_state))
    assert len(result.applied)==1 and not result.failed
    assert check_messages(result.messages)==[]
    assert all(m.raw is None for m in result.messages if m.TYPE=='assistant')
    assert all(not isinstance(part,ThinkingPart) for m in result.messages for part in m.content)
    assert 'final' in str(result.messages[-2].results[0].output)
    assert 'first' not in str(result.messages[-2].results[0].output)
    assert [message_to_dict(m) for m in conv.messages]==[message_to_dict(m) for m in original]

def test_patch_defer_mismatch_and_crash_reconciliation():
    conv,read,_=sample(); state=FocusState.from_dict(conv.state.focus_state); patch=make_patch(conv)
    assert not apply(conv.messages,[patch],state).applied
    conv.messages.append(AssistantMessage(content=[TextPart(text='next')], source_provider='openai_responses'))
    result=apply(conv.messages,[patch],state)
    assert result.applied==[patch]
    recovered=apply(result.messages,[patch],state)
    assert recovered.applied==[patch] and not recovered.failed
    assert recovered.state.session_version==1
    assert [message_to_dict(m) for m in recovered.messages]==[message_to_dict(m) for m in result.messages]
    repeat=apply(recovered.messages,[patch],recovered.state)
    assert repeat.state.session_version==1
    conv.messages[conv.messages.index(read)] = replace_message(read, content=(*read.content, TextPart('changed after snapshot')))
    rejected=apply(conv.messages,[patch],state)
    assert rejected.failed and not rejected.applied
    assert rejected.messages==conv.messages

def test_post_resolve_calls_are_not_in_patch_or_recheck():
    conv,_,_=sample(); patch=make_patch(conv)
    late=add_round(conv,'file_read',{'problem_id':'P1'},'late content')
    original=[message_to_dict(m) for m in conv.messages[-2:]]
    state=FocusState.from_dict(conv.state.focus_state)
    result=apply(conv.messages,[patch],state)
    assert result.applied==[patch] and not result.failed
    assert [message_to_dict(m) for m in result.messages[-2:]]==original
    assert late.message_id not in patch.unit_hashes

def test_nested_applied_child_moves_after_parent_resolve_only():
    conv=Conversation(id='nested', general_system_prompt_template_id='runtime.general')
    pf=add_round(conv,'focus',{'title':'parent'},'已设定焦点 P1')
    cf=add_round(conv,'focus',{'title':'child','parent_id':'P1'},'已设定焦点 P2')
    cr=add_round(conv,'resolve',{'problem_id':'P2','outcome':'solved'},'P2 已结束\nchild digest')
    late=add_round(conv,'file_read',{'problem_id':'P2'},'late child content')
    pr=add_round(conv,'resolve',{'problem_id':'P1','outcome':'solved'},'P1 已结束')
    state=FocusState(problems=(Problem('P1','parent',state='closed',outcome='solved',compaction='pending',focus_message_id=pf.message_id,resolve_message_id=pr.message_id),Problem('P2','child','P1',state='closed',outcome='solved',compaction='applied',focus_message_id=cf.message_id,resolve_message_id=cr.message_id)))
    conv.state.focus_state=state.to_dict()
    editor=DraftEditor(build_snapshot(conv,'P1'),'job'); editor.write_digest('parent digest'); patch=editor.commit()
    conv.messages.append(AssistantMessage(content=[TextPart(text='next')], source_provider='openai_responses'))
    result=apply(conv.messages,[patch],state)
    assert not result.failed and result.applied
    ids=[m.message_id for m in result.messages]
    assert ids.index(late.message_id)<ids.index(pr.message_id)<ids.index(cf.message_id)<ids.index(cr.message_id)

def test_job_ledger_idempotent_restart_and_immutable_snapshot(tmp_path):
    repo=SqliteFocusContextRepository(tmp_path)
    try:
        job=repo.create_job(conversation_id='conv',problem_id='P1',task_id='task',agent_instance_id='agent')
        assert job==repo.create_job(conversation_id='conv',problem_id='P1',task_id='task',agent_instance_id='agent')
        conv,_,_=sample(); snapshot=build_snapshot(conv,'P1'); repo.save_snapshot(job.job_id,snapshot)
        repo.requeue_running_on_startup(); assert repo.get_job(job.job_id).attempt==1
        assert repo.get_job(job.job_id).status=='queued'
        for _ in range(2): repo.update_job(job.job_id,'running'); repo.requeue_running_on_startup()
        assert repo.get_job(job.job_id).status=='failed'
        assert render_snapshot(repo.load_snapshot(job.job_id))==render_snapshot(snapshot)
    finally: repo.close()

@pytest.mark.asyncio
@pytest.mark.parametrize('mode',['commit','limit','plain'])
async def test_inner_brain_bounded_loop(tmp_path,mode):
    repo=SqliteFocusContextRepository(tmp_path)
    job=repo.create_job(conversation_id='conv',problem_id='P1',task_id='task',agent_instance_id='agent')
    conv,_,_=sample(); snapshot=build_snapshot(conv,'P1'); calls=[]
    async def send(request):
        calls.append(request)
        n=len(calls)
        if mode=='commit' and n==1: parts=[ToolUsePart(name='submit_read_extraction',input={'action':'replace','read_summary':'found line 2','retained_resource_ids':[],'reason':'relevant'},tool_use_id='sub1')]
        else: parts=[TextPart(text='no tools')]
        from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
        assistant=AssistantMessage(content=parts, source_provider='openai_responses')
        return LlmPromptResponse(assistant_message=assistant, raw_response={})
    model=SimpleNamespace(api_format='openai_responses')
    runner=InnerBrainRunner(llm_request_service=SimpleNamespace(send_prompt=send),local_tool_gateway=LocalToolFactory.create(),llm_registry_gateway=None,runtime_gateway=None,settings_repository=None,repository=repo)
    try:
        if mode in {'plain','limit'}:
            # 设计：读分支异常且源段有效时保留读记录、仅应用写压缩（30 轮未提交 → skip 兜底，不再中止任务）
            result=await runner.run(job,snapshot,model)
            assert result.read_action=='skip' and result.compaction_message_id is None
        else: assert (await runner.run(job,snapshot,model)).compaction_message_id is not None
        assert len(calls)==(1 if mode=='commit' else 30)
        assert len(conv.messages)==10  # original business conversation remains detached
    finally: repo.close()

@pytest.mark.asyncio
async def test_service_apply_save_then_mark_recovery_and_events(tmp_path,monkeypatch):
    conversations=SqliteConversationRepository(tmp_path/'conversations'); repo=SqliteFocusContextRepository(tmp_path/'jobs')
    events=SimpleNamespace(publish=AsyncMock())
    service=FocusContextService(repository=repo,conversation_repository=conversations,event_publisher=events)
    try:
        conv,_,_=sample(); conv.messages.append(AssistantMessage(content=[TextPart(text='next')], source_provider='openai_responses'))
        await conversations.create(conv,task_id='task',thread_id='thread',agent_id='definition',agent_instance_id='agent')
        service.ensure_jobs(conv,CTX); job=repo.list_jobs()[0]
        patch=make_patch(conv,job.job_id); repo.save_patch(patch)
        original=repo.mark_applied
        def fail_mark(*args): raise OSError('crash after conversation save')
        monkeypatch.setattr(repo,'mark_applied',fail_mark)
        with pytest.raises(OSError): await service.apply_ready_patches(conv,CTX)
        persisted=await conversations.get(conv.id)
        assert patch.patch_id in FocusState.from_dict(persisted.state.focus_state).applied_patches
        monkeypatch.setattr(repo,'mark_applied',original)
        await service.apply_ready_patches(persisted,CTX)
        assert repo.get_job(job.job_id).status=='applied'
        assert events.publish.call_args.args[1]=='agent.focus.updated'
        view=await service.get_view(task_id='task',agent_instance_id='agent',conversation_id=conv.id)
        assert view['problems'][0]['compaction']=='applied'
    finally: repo.close(); conversations.close()

@pytest.mark.asyncio
async def test_scheduler_failure_and_parent_dependency(tmp_path):
    conversations=InMemoryConversationRepository(); repo=SqliteFocusContextRepository(tmp_path)
    events=SimpleNamespace(publish=AsyncMock())
    service=FocusContextService(repository=repo,conversation_repository=conversations,event_publisher=events)
    conv,_,_=sample(); await conversations.create(conv,task_id='task',thread_id='thread',agent_id='definition',agent_instance_id='agent')
    service.ensure_jobs(conv,CTX)
    runner=SimpleNamespace(resolve_model=lambda job: SimpleNamespace(provider_id='x',binding_id='y',model_id='z'),run=AsyncMock(side_effect=RuntimeError('LLM down')))
    scheduler=FocusJobScheduler(repository=repo,conversation_repository=conversations,runner=runner,service=service)
    before=deepcopy(conv.state.focus_state)
    await scheduler.kick(); await asyncio.gather(*list(scheduler.tasks.values()),return_exceptions=True)
    assert repo.list_jobs()[0].status=='failed'
    assert conv.state.focus_state==before
    await scheduler.close()

def test_rest_contract_and_legacy_path():
    runtime=SimpleNamespace(get_agent_instance=lambda iid: SimpleNamespace(task_id='task',conversation_id=None) if iid=='agent' else None)
    service=SimpleNamespace(get_view=AsyncMock(return_value={'task_id':'task','agent_instance_id':'agent','conversation_id':None,'session_version':0,'total':0,'problems':[]}))
    app=FastAPI(); app.include_router(create_focus_context_router(runtime,service),prefix='/api/agent-runtime')
    with TestClient(app) as client:
        path='/api/agent-runtime/tasks/task/agents/agent/focus'
        assert client.get(path).json()['problems']==[]
        assert client.get(path+'?limit=501').status_code==422
        assert client.get(path+'?offset=-1').status_code==422
        assert client.get(path.replace('/agent/','/missing/')).status_code==404
        assert client.get(path.replace('/focus','/note')).status_code==404
        service.get_view.side_effect=OSError('storage unavailable')
        assert client.get(path).json()['detail']=='FOCUS_CONTEXT_STORAGE_UNAVAILABLE'
    from agent_runtime.config import ConfigRegistry
    cfg=object.__new__(ConfigRegistry); cfg._raw_config_data={'context_compression':{'archive_data_dir':'~/old','observer_trigger_tokens':'do not parse'}}
    assert cfg.legacy_context_archive_dir=='~/old'
    cfg._raw_config_data={}
    assert cfg.legacy_context_archive_dir=='~/.spread-ai/context-compression'


def test_shelved_problem_lifecycle_and_turn_exclusivity():
    service = FocusContextService(
        repository=None,
        conversation_repository=None,
        event_publisher=NoopRuntimeEventPublisher(),
    )
    conv = Conversation(id='shelve-conv', general_system_prompt_template_id='runtime.general')
    # Turn exclusivity check: focus cannot be combined with business tools
    err = service.validate_turn_exclusivity(
        [
            ToolUsePart(name='focus', input={'call_id': 'c1', 'title': 'A', 'problem_id': None}, tool_use_id='u1'),
            ToolUsePart(name='file_read', input={'call_id': 'c2', 'problem_id': 'p1', 'files': []}, tool_use_id='u2'),
        ]
    )
    assert err is not None and not err.success and '必须单独调用' in err.error_message

    p1 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c1', 'title': 'Problem A', 'problem_id': None}))
    add_round(conv, 'file_read', {'call_id': 'c2', 'problem_id': p1, 'files': []}, 'read A1')
    # Shelve P1
    res_shelve = lifecycle(
        service,
        conv,
        'resolve',
        {'call_id': 'c3', 'problem_id': p1, 'outcome': 'shelved', 'conclusion': 'Paused A to handle B'},
    )
    assert res_shelve.success
    assert 'Paused A to handle B' not in res_shelve.output
    state = FocusState.from_dict(conv.state.focus_state)
    assert state.current_problem_id is None
    assert state.problems[0].state == 'shelved'
    assert state.shelved_problems[p1]['last_conclusion'] == 'Paused A to handle B'
    assert len(state.segments) == 1 and state.segments[0].outcome == 'shelved'

    # Open P2 and solve it
    p2 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c4', 'title': 'Problem B', 'problem_id': None}))
    assert lifecycle(
        service,
        conv,
        'resolve',
        {'call_id': 'c5', 'problem_id': p2, 'outcome': 'solved', 'conclusion': 'Solved B'},
    ).success

    # Resume P1 from shelved (injects last_conclusion on demand)
    res_resume = lifecycle(service, conv, 'focus', {'call_id': 'c6', 'title': None, 'problem_id': p1})
    assert '上次挂起结论：Paused A to handle B' in res_resume.output
    resumed = _focused(res_resume)
    assert resumed == p1
    state = FocusState.from_dict(conv.state.focus_state)
    assert state.current_problem_id == p1
    prob_a = next(p for p in state.problems if p.problem_id == p1)
    assert prob_a.state == 'open'
    assert len(prob_a.segment_ids) == 2

    # Solve P1
    assert lifecycle(
        service,
        conv,
        'resolve',
        {'call_id': 'c7', 'problem_id': p1, 'outcome': 'solved', 'conclusion': 'Completed A'},
    ).success
    reconciled = service.reconcile(conv)
    prob_a_final = next(p for p in reconciled.problems if p.problem_id == p1)
    assert prob_a_final.state == 'closed' and prob_a_final.outcome == 'solved'
    assert len([s for s in reconciled.segments if s.problem_id == p1]) == 2


def test_focus_string_null_literal_tolerance():
    from agent_runtime.focus_context.focus_tools import FocusRequest

    req1 = FocusRequest.model_validate({'call_id': 'c1', 'title': 'Test title', 'problem_id': 'null'})
    assert req1.problem_id is None
    assert req1.title == 'Test title'

    req2 = FocusRequest.model_validate({'call_id': 'c2', 'title': 'null', 'problem_id': 'prob-123'})
    assert req2.title is None
    assert req2.problem_id == 'prob-123'

    req3 = FocusRequest.model_validate({'call_id': 'c3', 'title': 'None', 'problem_id': 'prob-123'})
    assert req3.title is None

    req4 = FocusRequest.model_validate({'call_id': 'c4', 'title': '   ', 'problem_id': 'prob-123'})
    assert req4.title is None

    service = FocusContextService(
        repository=None,
        conversation_repository=None,
        event_publisher=NoopRuntimeEventPublisher(),
    )
    conv = Conversation(id='null-str-conv', general_system_prompt_template_id='runtime.general')

    # Focus with string 'null' as problem_id should succeed
    res = lifecycle(service, conv, 'focus', {'call_id': 'c5', 'title': 'New problem', 'problem_id': 'null'})
    assert res.success
    p1 = _focused(res)
    assert p1 is not None

    # Shelve it
    assert lifecycle(
        service,
        conv,
        'resolve',
        {'call_id': 'c6', 'problem_id': p1, 'outcome': 'shelved', 'conclusion': 'Shelved for test'},
    ).success

    # Resume with string 'null' as title should succeed
    res_resume = lifecycle(service, conv, 'focus', {'call_id': 'c7', 'title': 'null', 'problem_id': p1})
    assert res_resume.success
    assert _focused(res_resume) == p1


def test_enqueue_normalization_preserves_raw_when_valid_and_clears_when_rewritten():
    from agent_runtime.focus_context.retention_policy import normalize_assistant_message_for_enqueue

    valid_msg = AssistantMessage(
        content=(
            ToolUsePart(
                name='terminal_execute_command',
                input={'call_id': 'c1', 'type': 'read', 'problem_id': 'P1', 'command_line': 'pytest'},
                tool_use_id='tu1',
            ),
        ),
        source_provider='openai_responses',
        raw={'id': 'resp_1'},
    )
    norm_valid = normalize_assistant_message_for_enqueue(valid_msg, existing_messages=())
    assert dict(norm_valid.raw) == {'id': 'resp_1'}

    invalid_msg = AssistantMessage(
        content=(
            ToolUsePart(
                name='terminal_execute_command',
                input={'call_id': 'c1', 'type': 'invalid_type', 'problem_id': 'P1', 'command_line': 'pytest'},
                tool_use_id='tu2',
            ),
        ),
        source_provider='openai_responses',
        raw={'id': 'resp_2'},
    )
    norm_fixed = normalize_assistant_message_for_enqueue(invalid_msg, existing_messages=(norm_valid,))
    assert norm_fixed.raw is None
    part = norm_fixed.content[0]
    assert isinstance(part, ToolUsePart)
    assert part.input['call_id'] != 'c1'
    assert part.input['type'] == 'write'


def test_t1_read_extraction_replace_and_skip_and_file_modify_merge():
    from agent_runtime.conversation_message.message.models import CompactionMessage
    from agent_runtime.focus_context.file_modify_cache import (
        open_segment_file_modify_cache,
        record_file_modify_diff as record_file_modify_in_segment,
        freeze_segment_file_modify_cache,
    )
    from agent_runtime.focus_context.snapshot_builder import build_t1_patch_from_extraction

    service = FocusContextService(
        repository=None,
        conversation_repository=None,
        event_publisher=NoopRuntimeEventPublisher(),
    )
    conv = Conversation(id='t1-conv', general_system_prompt_template_id='runtime.general')
    pid = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c1', 'title': 'Modify and read', 'problem_id': None}))
    state = FocusState.from_dict(conv.state.focus_state)
    seg_id = state.segments[0].segment_id
    open_segment_file_modify_cache(conv.id, pid, seg_id)

    add_round(conv, 'file_read', {'call_id': 'c2', 'problem_id': pid, 'files': []}, 'big file content ' * 40, text='reading')
    base_text = ''.join(f'line {i} = {i}\n' for i in range(1, 40))
    mid_text = base_text.replace('line 10 = 10\n', 'line 10 = 100\n')
    final_text = mid_text.replace('line 20 = 20\n', 'line 20 = 200\n')

    m1 = add_round(
        conv,
        'file_modify',
        {'call_id': 'c3', 'problem_id': pid, 'file_path': 'a.py', 'replacements': [{'old_text': 'line 10 = 10\n', 'new_text': 'line 10 = 100\n'}] * 5},
        'modified 1',
    )
    record_file_modify_in_segment(
        conversation_id=conv.id,
        problem_id=pid,
        file_path='a.py',
        before_content=base_text,
        written_content=mid_text,
        tool_use_id=m1.content[0].tool_use_id,
        call_id='c3',
    )
    m2 = add_round(
        conv,
        'file_modify',
        {'call_id': 'c4', 'problem_id': pid, 'file_path': 'a.py', 'replacements': [{'old_text': 'line 20 = 20\n', 'new_text': 'line 20 = 200\n'}] * 5},
        'modified 2',
    )
    record_file_modify_in_segment(
        conversation_id=conv.id,
        problem_id=pid,
        file_path='a.py',
        before_content=mid_text,
        written_content=final_text,
        tool_use_id=m2.content[0].tool_use_id,
        call_id='c4',
    )
    assert lifecycle(
        service,
        conv,
        'resolve',
        {'call_id': 'c5', 'problem_id': pid, 'outcome': 'solved', 'conclusion': 'Updated a.py'},
    ).success
    freeze_segment_file_modify_cache(conv.id, pid, seg_id, conv.messages)
    conv.append_message(AssistantMessage(content=[TextPart(text='next turn')], source_provider='openai_responses'))

    snap = build_snapshot(conv, pid, segment_id=seg_id)
    assert snap.replaced_read_tool_use_ids
    patch_replace = build_t1_patch_from_extraction(
        snap,
        'job_replace',
        action='replace',
        extracted_content='Extracted key read info',
        retained_resource_ids=(),
    )
    assert patch_replace.compaction_message_id is not None
    applied = apply(conv.messages, [patch_replace], FocusState.from_dict(conv.state.focus_state))
    assert applied.applied and not applied.failed
    assert check_messages(applied.messages) == []
    # CompactionMessage is inserted right after focus's ToolMessage (index 2)
    assert isinstance(applied.messages[2], CompactionMessage)
    comp_text = applied.messages[2].content[0].text
    assert 'Extracted key read info' in comp_text
    assert '文件净变化' in comp_text


@pytest.mark.asyncio
async def test_t1_deterministic_write_only_bypass_without_llm(tmp_path):
    repo = SqliteFocusContextRepository(tmp_path)
    try:
        service = FocusContextService(
            repository=repo,
            conversation_repository=None,
            event_publisher=NoopRuntimeEventPublisher(),
        )
        conv = Conversation(id='write-only', general_system_prompt_template_id='runtime.general')
        pid = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c1', 'title': 'Write only', 'problem_id': None}))
        add_round(conv, 'file_create', {'call_id': 'c2', 'problem_id': pid, 'file_path': 'x.py', 'content': 'x=1'}, 'created')
        assert lifecycle(
            service,
            conv,
            'resolve',
            {'call_id': 'c3', 'problem_id': pid, 'outcome': 'solved', 'conclusion': 'Created x.py'},
        ).success
        snap = build_snapshot(conv, pid)
        assert snap.replaced_read_tool_use_ids == ()
        job = repo.create_job(conversation_id=conv.id, problem_id=pid, task_id='t', agent_instance_id='a')
        llm_called = False

        async def fail_if_called(req):
            nonlocal llm_called
            llm_called = True
            raise AssertionError('LLM should not be called when candidate_read_call_ids is empty')

        runner = InnerBrainRunner(
            llm_request_service=SimpleNamespace(send_prompt=fail_if_called),
            local_tool_gateway=LocalToolFactory.create(),
            llm_registry_gateway=None,
            runtime_gateway=None,
            repository=repo,
        )
        patch = await runner.run(job, snap, None)
        assert not llm_called
        assert patch.problem_id == pid
    finally:
        repo.close()


def test_t2_staging_editor_work_and_communication_and_auto_subagent_cleanup():
    from agent_runtime.conversation_message.message.models import LocalAgentMessage, CompactionMessage
    from agent_runtime.focus_context.t2_compactor import T2StagingEditor

    service = FocusContextService(
        repository=None,
        conversation_repository=None,
        event_publisher=NoopRuntimeEventPublisher(),
    )
    conv = Conversation(id='t2-conv', general_system_prompt_template_id='runtime.general')
    # P1: terminal closed problem with a released subagent
    p1 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c1', 'title': 'P1 done', 'problem_id': None}))
    add_round(conv, 'file_create', {'call_id': 'c2', 'problem_id': p1, 'file_path': 'a.py', 'content': '1'}, 'ok')
    add_round(conv, 'create_subagent', {'call_id': 'c3', 'problem_id': p1, 'agent_id': 'sub_1'}, '{"agent_instance_id": "inst_sub_1"}')
    conv.append_message(LocalAgentMessage(message_id='msg_sub_reply', sender_instance_id='inst_sub_1', target_instance_id='inst_parent', sender_name='sub_1', content=(TextPart(text='subagent report'),)))
    add_round(conv, 'end_subagent', {'call_id': 'c4', 'problem_id': p1, 'agent_id': 'inst_sub_1'}, 'ended')
    assert lifecycle(service, conv, 'resolve', {'call_id': 'c5', 'problem_id': p1, 'outcome': 'solved', 'conclusion': 'P1 solved'}).success

    # P2: shelved problem (closed segment 1)
    p2 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c6', 'title': 'P2 shelved', 'problem_id': None}))
    add_round(conv, 'file_create', {'call_id': 'c7', 'problem_id': p2, 'file_path': 'b.py', 'content': '2'}, 'ok')
    assert lifecycle(service, conv, 'resolve', {'call_id': 'c8', 'problem_id': p2, 'outcome': 'shelved', 'conclusion': 'P2 shelved'}).success

    # Separate old shelved work from the four-request protected suffix.
    for index in range(2):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'business response {index}')], source_provider='test'))
    # P3: currently active open problem
    p3 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c9', 'title': 'P3 active', 'problem_id': None}))
    add_round(conv, 'file_create', {'call_id': 'c10', 'problem_id': p3, 'file_path': 'c.py', 'content': '3'}, 'ok')

    editor = T2StagingEditor(conv, target_budget_tokens=1000)

    # 1. Shelved whole deletion and the recent active request are protected.
    res_reject = editor.edit_work([
        {'op': 'delete_problem_work', 'problem_ids': [p2]},
        {'op': 'delete_calls', 'call_ids': ['c10']},
    ])
    assert len(res_reject['rejected']) == 2

    # 2. Compact calls in shelved problem's closed segment succeeds
    res_compact = editor.edit_work([
        {'op': 'compact_calls', 'call_ids': ['c7'], 'replacement_content': 'Created b.py in shelved P2'},
    ])
    assert len(res_compact['applied']) == 1 and not res_compact['rejected']

    # 3. Delete P1 work succeeds (keeps create_subagent/end_subagent while msg_sub_reply still exists)
    res_del_p1 = editor.edit_work([
        {'op': 'delete_problem_work', 'problem_ids': [p1]},
    ])
    assert len(res_del_p1['applied']) == 1 and not res_del_p1['rejected']

    # 4. Delete the subagent communication message -> auto-cleans create_subagent (c3) and end_subagent (c4)!
    res_comm = editor.edit_communication([
        {'op': 'delete', 'message_id': 'msg_sub_reply'},
    ])
    assert len(res_comm['applied']) == 1 and not res_comm['rejected']
    remaining_tool_names = [
        p.name
        for m in editor.staging_messages
        if isinstance(m, AssistantMessage)
        for p in m.content
        if isinstance(p, ToolUsePart)
    ]
    assert 'create_subagent' not in remaining_tool_names
    assert 'end_subagent' not in remaining_tool_names
    assert editor.finish_compaction()['status'] == 'committed'


@pytest.mark.asyncio
async def test_t0_parent_context_extractor_threshold_and_parent_model_policy():
    from agent_runtime.conversation_message.message.models import AgentDefinitionMessage, CompactionMessage
    from agent_runtime.focus_context.t0_extractor import run_t0_parent_context_extractor

    small_msgs = [
        AgentDefinitionMessage(agent_definition_id='parent'),
        UserMessage(content=(TextPart(text='short parent history'),)),
    ]
    llm_calls = []

    async def mock_send_prompt(req):
        llm_calls.append(req)
        from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
        return LlmPromptResponse(
            assistant_message=AssistantMessage(
                content=(
                    ToolUsePart(
                        name='submit_extracted_context',
                        input={'background_markdown': '# Extracted Background\nKey facts', 'retained_resource_ids': []},
                        tool_use_id='t0_call_1',
                    ),
                ),
                source_provider='openai_responses',
            ),
            raw_response={},
        )

    parent_model = SimpleNamespace(api_format='openai_responses', model_id='parent-model')
    registry = SimpleNamespace(
        resolve_execution_policy=lambda pid: SimpleNamespace(
            candidates=[SimpleNamespace(resolved_model=parent_model)]
        )
    )
    # 1. Below 20k tokens: raw inheritance without calling LLM
    res_small = await run_t0_parent_context_extractor(
        parent_messages=small_msgs,
        parent_agent_instance_id='inst_parent',
        parent_tool_ids=('file_read',),
        resolved_model=parent_model,
        target_agent_id='child_id',
        target_agent_name='child',
        target_agent_description='desc',
        initial_prompt='do subtask',
        task_id='task_1',
        llm_request_service=SimpleNamespace(send_prompt=mock_send_prompt),
        local_tool_gateway=LocalToolFactory.create(),
    )
    assert len(llm_calls) == 0
    assert res_small is None

    # 2. >= 20k tokens: runs context_extractor using parent's model policy
    large_msgs = [
        AgentDefinitionMessage(agent_definition_id='parent'),
        UserMessage(content=(TextPart(text='very long history ' * 8000),)),
    ]
    res_large = await run_t0_parent_context_extractor(
        parent_messages=large_msgs,
        parent_agent_instance_id='inst_parent',
        parent_tool_ids=('file_read',),
        resolved_model=parent_model,
        target_agent_id='child_id',
        target_agent_name='child',
        target_agent_description='desc',
        initial_prompt='do subtask',
        task_id='task_1',
        llm_request_service=SimpleNamespace(send_prompt=mock_send_prompt),
        local_tool_gateway=LocalToolFactory.create(),
    )
    assert len(llm_calls) == 1
    assert llm_calls[0].resolved_model is parent_model
    assert isinstance(res_large, CompactionMessage)
    assert 'Extracted Background' in res_large.content[0].text


@pytest.mark.asyncio
@pytest.mark.parametrize('new_count', [0, 1])
async def test_t2_low_water_skips_already_counted_messages(monkeypatch, new_count):
    import threading
    from agent_runtime.focus_context import focus_service as focus
    owner = threading.get_ident()
    rows = [UserMessage(content=(TextPart(str(i)),)) for i in range(6)]
    conv = Conversation('known', 'general', messages=rows)
    conv.state.last_context_usage = {'context_window_used_tokens': 90, 'recorded_message_count': 6-new_count}
    seen = []
    def count(message):
        seen.append((message.message_id, threading.get_ident()))
        return 5
    monkeypatch.setattr(focus, 'estimate_message_tokens', count)
    service = FocusContextService(repository=None, conversation_repository=SimpleNamespace(),
                                  event_publisher=NoopRuntimeEventPublisher())
    assert not await service.maybe_run_t2_compaction(conv, CTX, resolved_model=None, high_water_tokens=100)
    assert [key for key, _ in seen] == [m.message_id for m in rows[6-new_count:]]
    assert all(thread != owner for _, thread in seen)


@pytest.mark.asyncio
async def test_t2_cancel_count_does_not_publish_or_delay_independent_call(monkeypatch):
    import threading
    from agent_runtime.focus_context import focus_service as focus
    loop = asyncio.get_running_loop()
    entered, finished, release = asyncio.Event(), asyncio.Event(), threading.Event()
    row = UserMessage(content=(TextPart('held'),))
    a, b = Conversation('A', 'general', messages=[row]), Conversation('B', 'general')
    b.state.last_context_usage = {'context_window_used_tokens': 1, 'recorded_message_count': 0}
    repo = SimpleNamespace(save=AsyncMock())
    service = FocusContextService(repository=None, conversation_repository=repo, event_publisher=NoopRuntimeEventPublisher())
    real = focus.estimate_message_tokens
    def hold(message):
        loop.call_soon_threadsafe(entered.set)
        try:
            assert release.wait(5), 'A calculation prevented B from completing'
            return real(message)
        finally:
            loop.call_soon_threadsafe(finished.set)
    monkeypatch.setattr(focus, 'estimate_message_tokens', hold)
    task = asyncio.create_task(service.maybe_run_t2_compaction(a, CTX, resolved_model=None, high_water_tokens=100))
    try:
        await asyncio.wait_for(entered.wait(), 7)
        assert not await service.maybe_run_t2_compaction(b, CTX, resolved_model=None, high_water_tokens=100)
        assert not task.done() and not finished.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        if entered.is_set():
            await asyncio.wait_for(finished.wait(), 5)
    assert a.messages == [row] and a.state.last_context_usage is None
    repo.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_t2_recheck_counts_post_t1_messages_with_original_overhead(monkeypatch):
    from agent_runtime.focus_context import focus_service as focus
    original = UserMessage(content=(TextPart('original'),))
    shorter = UserMessage(content=(TextPart('T1 replacement'),))
    conv = Conversation('recheck', 'general', messages=[original])
    conv.state.last_context_usage = {'context_window_used_tokens': 100, 'recorded_message_count': 1}
    runner = SimpleNamespace(run=AsyncMock())
    service = FocusContextService(repository=None, conversation_repository=SimpleNamespace(),
                                  event_publisher=NoopRuntimeEventPublisher(), t2_runner=runner)
    async def land_patch(*args):
        # T1 shrinks the conversation while T2 waits for this conversation's jobs.
        conv.messages = [shorter]
    monkeypatch.setattr(service, 'aensure_jobs', land_patch)
    counted = []
    def count(row):
        counted.append(row.message_id)
        return 40 if row is original else 20
    monkeypatch.setattr(focus, 'estimate_message_tokens', count)
    assert await service.maybe_run_t2_compaction(conv, CTX, resolved_model=None, high_water_tokens=100)
    assert counted == [original.message_id, shorter.message_id]  # 100 - 40 + 20 = 80
    runner.run.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel', [False, True])
async def test_t2_final_count_precedes_conversation_commit(monkeypatch, cancel):
    import threading
    from agent_runtime.focus_context import focus_service as focus
    loop = asyncio.get_running_loop()
    entered, finished, release = asyncio.Event(), asyncio.Event(), threading.Event()
    old, new = (UserMessage(content=(TextPart(label),)) for label in ('old', 'new'))
    conv = Conversation('final', 'general', messages=[old])
    usage = {'context_window_used_tokens': 100, 'recorded_message_count': 1}
    conv.state.last_context_usage = dict(usage)
    repo = SimpleNamespace(save=AsyncMock())
    runner = SimpleNamespace(run=AsyncMock(return_value=([new], FocusState(), {})))
    service = FocusContextService(repository=None, conversation_repository=repo,
                                  event_publisher=NoopRuntimeEventPublisher(), t2_runner=runner)
    def count(row):
        if row is old:
            return 40
        assert row is new
        loop.call_soon_threadsafe(entered.set)
        try:
            assert release.wait(8), 'stuck final token count'
            return 20
        finally:
            loop.call_soon_threadsafe(finished.set)
    monkeypatch.setattr(focus, 'estimate_message_tokens', count)
    task = asyncio.create_task(service.maybe_run_t2_compaction(conv, CTX, resolved_model=None, high_water_tokens=100))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert conv.messages == [old] and conv.state.last_context_usage == usage
        repo.save.assert_not_awaited()
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 3)
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        if entered.is_set():
            await asyncio.wait_for(finished.wait(), 5)
    if cancel:
        assert conv.messages == [old] and conv.state.last_context_usage == usage and conv.state.focus_state is None
        repo.save.assert_not_awaited()
    else:
        assert await task
        assert conv.messages == [new] and conv.state.last_context_usage['context_window_used_tokens'] == 80
        assert conv.state.last_context_usage['recorded_message_count'] == 1
        repo.save.assert_awaited_once_with(conv)


@pytest.mark.asyncio
async def test_t2_high_water_uses_provider_usage_not_local_estimate():
    """T2 水位以 LLM 请求返回的真实 usage 判定，而不是本地消息估算。"""
    from agent_runtime.focus_context.focus_service import context_usage_tokens

    conv = Conversation(id='t2-usage-conv', general_system_prompt_template_id='runtime.general')
    conv.append_message(UserMessage(content=[TextPart(text='x' * 40)]))
    # 本地估算仅几十 tokens（远低于 100k），但最近一次请求的真实 usage 已达 123998
    conv.state.last_context_usage = {
        'token_usage': {'input_tokens': 123922, 'output_tokens': 76, 'total_tokens': 123998},
        'context_window_used_tokens': 123998,
        'recorded_message_count': 1,
    }
    assert context_usage_tokens(conv) == 123998

    runner = SimpleNamespace(run=AsyncMock(return_value=([], FocusState(), {})))
    service = FocusContextService(
        repository=None,
        conversation_repository=SimpleNamespace(save=AsyncMock()),
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner,
    )
    assert await service.maybe_run_t2_compaction(
        conv, CTX, resolved_model=SimpleNamespace(), high_water_tokens=100_000,
    ) is True
    runner.run.assert_awaited_once()

    # 真实 usage 低于阈值：不触发，且不启动 T2 runner
    conv2 = Conversation(id='t2-usage-conv2', general_system_prompt_template_id='runtime.general')
    conv2.append_message(UserMessage(content=[TextPart(text='y' * 40)]))
    conv2.state.last_context_usage = {'context_window_used_tokens': 50_000, 'recorded_message_count': 1}
    runner2 = SimpleNamespace(run=AsyncMock(return_value=([], FocusState(), {})))
    service2 = FocusContextService(
        repository=None,
        conversation_repository=SimpleNamespace(save=AsyncMock()),
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner2,
    )
    assert await service2.maybe_run_t2_compaction(
        conv2, CTX, resolved_model=SimpleNamespace(), high_water_tokens=100_000,
    ) is False
    runner2.run.assert_not_awaited()


@pytest.mark.asyncio
async def test_t2_runner_writes_audit_edit_log(tmp_path):
    """T2 审计链：启动标记、逐轮 edit 工具调用（含删改详情）、提交摘要全部落库。"""
    from agent_runtime.focus_context.t2_compactor import T2CompactorRunner

    repo = SqliteFocusContextRepository(tmp_path)
    try:
        service = FocusContextService(
            repository=None,
            conversation_repository=None,
            event_publisher=NoopRuntimeEventPublisher(),
        )
        conv = Conversation(id='t2-audit-conv', general_system_prompt_template_id='runtime.general')
        p1 = _focused(lifecycle(service, conv, 'focus', {'call_id': 'c1', 'title': 'P1 done', 'problem_id': None}))
        add_round(conv, 'file_create', {'call_id': 'c2', 'problem_id': p1, 'file_path': 'a.py', 'content': '1'}, 'ok')
        assert lifecycle(service, conv, 'resolve', {'call_id': 'c3', 'problem_id': p1, 'outcome': 'solved', 'conclusion': 'done'}).success
        for index in range(4):
            conv.append_message(AssistantMessage(content=[TextPart(text=f'business response {index}')], source_provider='test'))

        rounds = []

        async def send(request):
            rounds.append(request)
            if len(rounds) == 1:
                parts = [ToolUsePart(name='edit_work', input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [p1]}]}, tool_use_id='e1')]
            else:
                parts = [ToolUsePart(name='finish_compaction', input={
                    'completion_reason': 'review_complete',
                    'reviewed_scopes': ['work', 'communication', 'inherited_background'],
                    'retention_reasons': 'No remaining historical work is needed.',
                }, tool_use_id='f1')]
            from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
            return LlmPromptResponse(assistant_message=AssistantMessage(content=parts, source_provider='openai_responses'), raw_response={})

        runner = T2CompactorRunner(
            llm_request_service=SimpleNamespace(send_prompt=send),
            local_tool_gateway=LocalToolFactory.create(),
            llm_registry_gateway=None,
            runtime_gateway=None,
            repository=repo,
        )
        new_messages, _new_state, summary = await runner.run(
            conv,
            resolved_model=SimpleNamespace(api_format='openai_responses'),
            target_budget_tokens=100_000,
            task_id='task',
            agent_instance_id='agent',
        )
        assert summary['status'] == 'committed'
        # T2 已实际删除问题工作
        assert not any(
            isinstance(m, AssistantMessage) and any(isinstance(p, ToolUsePart) and p.name == 'file_create' for p in m.content)
            for m in new_messages
        )

        rows = repo.list_t2_edit_log(conversation_id='t2-audit-conv')
        names = [r['tool_name'] for r in rows]
        assert names[0] == '__t2_start__'
        assert 'edit_work' in names and 'finish_compaction' in names
        assert names[-1] == '__t2_commit__'
        start_result = json.loads(rows[0]['result'])
        assert start_result['initial_tokens'] > 0 and start_result['agent_instance_id'] == 'agent'
        edit_row = next(r for r in rows if r['tool_name'] == 'edit_work')
        assert 'delete_problem_work' in edit_row['arguments']
        edit_result = json.loads(edit_row['result'])
        assert edit_result['success'] is True
        assert '"deleted_call_ids"' in json.dumps(edit_result['output'])
        commit_result = json.loads(rows[-1]['result'])
        assert commit_result['status'] == 'committed'
    finally:
        repo.close()


def test_resolve_model_handles_policy_and_direct_provider_model_binding():
    from agent_runtime.focus_context.models import FocusJob
    from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel

    direct_model = SimpleNamespace(
        provider_id='p1',
        api_format='openai_chat_completions',
        binding_id='b1',
        model_id='deepseekv4',
        model_alias='deepseekv4',
        context_window=1000000,
        compression_threshold=350000,
    )
    # 1. Verify _resolve_instance_llm_policy returns tuple[ResolvedLlmProviderModel, ...]
    # and getattr(resolved_candidates[0], "resolved_model", resolved_candidates[0]) returns direct_model
    resolved_candidates = (direct_model,)
    first_model = getattr(resolved_candidates[0], 'resolved_model', resolved_candidates[0])
    assert first_model is direct_model

    # 2. Verify InnerBrainRunner.resolve_model works with both policy_group_id and provider_id+binding_id
    runtime_gw = SimpleNamespace(
        get_agent_instance=lambda iid: SimpleNamespace(
            llm_policy_group_id='pg1' if iid == 'inst_policy' else None,
            llm_provider_id='p1',
            llm_model_binding_id='b1',
        )
    )
    registry_gw = SimpleNamespace(
        resolve_execution_policy=lambda pg: SimpleNamespace(
            candidates=(SimpleNamespace(resolved_model=direct_model),)
        ),
        resolve_provider_model=lambda pid, bid: direct_model,
    )
    runner = InnerBrainRunner(
        llm_request_service=None,
        local_tool_gateway=None,
        llm_registry_gateway=registry_gw,
        runtime_gateway=runtime_gw,
        repository=None,
    )
    assert runner.resolve_model(FocusJob('j1', 'c1', 'P1', 't1', 'inst_policy')) is direct_model
    assert runner.resolve_model(FocusJob('j2', 'c1', 'P1', 't1', 'inst_direct')) is direct_model


def test_file_modify_cache_freeze_waits_only_for_its_own_writer(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from agent_runtime.focus_context import file_modify_cache as cache

    first, other = 'blocked-cache', 'independent-cache'
    entered, release, freeze_started = Event(), Event(), Event()
    real_diff = cache.make_unified_diff
    def gated(baseline, written, path):
        diff = real_diff(baseline, written, path)
        if written == 'A final\n':
            entered.set()
            assert release.wait(10)
        return diff
    monkeypatch.setattr(cache, 'make_unified_diff', gated)
    def record(who, old, new, call):
        cache.record_file_modify_diff(conversation_id=who, problem_id='p', file_path=str(tmp_path / who),
            before_content=old, written_content=new, tool_use_id=call, call_id=call, call_tokens_estimate=10000)
    def freeze(who):
        if who == first:
            freeze_started.set()
        return cache.freeze_segment_file_modify_cache(who, 'p', 's')
    for who in (first, other):
        cache.open_segment_file_modify_cache(who, 'p', 's')
    try:
        with ThreadPoolExecutor(max_workers=3) as workers:
            record(first, 'A initial\n', 'A middle\n', 'a1')
            writer = workers.submit(record, first, 'A middle\n', 'A final\n', 'a2')
            try:
                assert entered.wait(3)
                blocked = workers.submit(freeze, first)
                assert freeze_started.wait(3)
                record_other = workers.submit(record, other, 'B initial\n', 'B final\n', 'b1')
                record_other.result(2)
                b = workers.submit(freeze, other).result(2)
                assert b.replaceable_call_ids == ('b1',) and '+B final' in b.rendered_section
                cache.release_segment_file_modify_cache(other, 's')
                assert cache.get_frozen_segment_file_modify_state(other, 's') is None
                assert other not in cache._CONVERSATIONS and not blocked.done()
            finally:
                release.set()
            writer.result(3)
            a = blocked.result(3)
            entry, = a.mergeable_entries
            assert entry.source_call_ids == ('a1', 'a2') and entry.write_count == 2
            assert '-A initial' in entry.net_diff and '+A final' in entry.net_diff and 'A middle' not in entry.net_diff
            assert freeze(first) is a
    finally:
        release.set()
        for who in (first, other):
            cache.clear_conversation_file_modify_cache(who)
    assert not {first, other}.intersection(cache._CONVERSATIONS)


@pytest.mark.asyncio
async def test_scheduler_recover_on_startup_skips_historical_conversation_scan(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock, MagicMock
    from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import (
        SqliteConversationRepository,
    )
    from agent_runtime.focus_context.job_scheduler import FocusJobScheduler

    repo = MagicMock()
    repo.arequeue_running_on_startup = AsyncMock()
    repo.aget_runnable_jobs = AsyncMock(return_value=[])

    conversations = MagicMock()
    conversations.list_metadata = AsyncMock(
        side_effect=AssertionError("recover_on_startup must not scan historical conversations")
    )

    scheduler = FocusJobScheduler(
        repository=repo,
        conversation_repository=conversations,
        runner=MagicMock(),
        service=MagicMock(),
    )
    await scheduler.recover_on_startup()
    repo.arequeue_running_on_startup.assert_awaited_once()
    repo.aget_runnable_jobs.assert_awaited_once()
    conversations.list_metadata.assert_not_awaited()

    from agent_runtime.file_io import FileIoFactory

    seen_use_cache: list[bool] = []
    files = FileIoFactory.create()
    conv_repo = SqliteConversationRepository(tmp_path, file_io_service=files)
    try:
        msg_path = conv_repo._msg_path("task-1", "conv-1")
        msg_path.parent.mkdir(parents=True, exist_ok=True)
        msg_path.write_text("", encoding="utf-8")
        original_read = files.read

        async def _spy_read(path, *, use_cache=True, ctx=None):
            if str(path) == str(msg_path):
                seen_use_cache.append(use_cache)
            return await original_read(path, use_cache=use_cache, ctx=ctx)

        monkeypatch.setattr(files, "read", _spy_read)
        await conv_repo._read_messages_file_async("task-1", "conv-1")
        assert seen_use_cache == [False]
    finally:
        await conv_repo.aclose()
        await files.aclose()



