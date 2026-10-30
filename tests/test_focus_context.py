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
            if name=='resolve': assert params['properties']['problem_id']['description'].startswith('要结束')
            else: assert 'problem_id' not in params.get('properties',{}), (name, api_format)
    for name in RETENTION_TABLE: assert gateway.get_tool(name).tool_name==name
    assert resolve_retention('unregistered',{})=='call_locked'
    assert resolve_retention('mcp_call_tool',{'service_id':'lacp','tool_name':'lacp_send_message'})=='locked'

def _focused(result):
    """从 focus 的成功结果里取出分配的问题 ID（UUID）。"""
    assert result.success and result.output.startswith('已设定焦点 ')
    pid = result.output.split(' ', 1)[1]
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
    assert lifecycle(service,child,'focus',{'title':'x','parent_id':inherited}).error_code=='FOCUS_PARENT_NOT_OPEN'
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
    assert '先用 focus' in closed.error_message
    assert service.validate_problem_reference(conv,_ref_call('pause_task',{'reason':'wait'})) is None
    assert service.validate_problem_reference(conv,_ref_call('resolve',{'problem_id':pid,'outcome':'solved'})) is None

def test_problem_ids_are_unique_uuids_unaffected_by_conversation_content():
    service=FocusContextService(repository=None,conversation_repository=None,event_publisher=NoopRuntimeEventPublisher())
    conv=Conversation(id='ids', general_system_prompt_template_id='runtime.general')
    first=_focused(lifecycle(service,conv,'focus',{'title':'first'}))
    add_round(conv,'file_read',{'problem_id':first,'files':[]},'listen on P8080; latency P99 ok')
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
        if mode!='plain' and n==1: parts=[ToolUsePart(name='write_digest',input={'digest':'found'},tool_use_id='digest')]
        elif mode=='commit' and n==2: parts=[ToolUsePart(name='commit',input={},tool_use_id='commit')]
        else: parts=[TextPart(text='no tools')]
        from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
        assistant=AssistantMessage(content=parts, source_provider='openai_responses')
        return LlmPromptResponse(assistant_message=assistant, raw_response={})
    model=SimpleNamespace(api_format='openai_responses')
    runner=InnerBrainRunner(llm_request_service=SimpleNamespace(send_prompt=send),local_tool_gateway=LocalToolFactory.create(),llm_registry_gateway=None,runtime_gateway=None,settings_repository=None,repository=repo)
    try:
        if mode=='plain':
            with pytest.raises(InnerBrainAborted): await runner.run(job,snapshot,model)
        else: assert (await runner.run(job,snapshot,model)).units
        assert len(calls)==(2 if mode=='commit' else 30)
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
