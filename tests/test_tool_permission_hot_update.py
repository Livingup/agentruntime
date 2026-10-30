"""M14/M27: visible tools do not bypass current runtime authorization."""
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine, _AgentExecutionInterruptState
from agent_runtime.agent.tool_dispatch.tool_dispatcher import AgentToolDispatcher
from agent_runtime.agent_definition.agent_definition import AgentDefinition, McpToolBinding
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext
from agent_runtime.conversation_message.message.models import AssistantMessage, Conversation, ToolUsePart
from agent_runtime.tool.tool_execution_models import BaseToolResult
from agent_runtime.subagent.subagent_runtime import SubagentRuntime


def setup(tool, *, category='business', mcp=()):
    current = [AgentDefinition(agent_id='worker', tool_ids=(tool,), mcp_tools=mcp)]
    definitions = SimpleNamespace(get_agent_definition=lambda _: current[0])
    local = SimpleNamespace(
        get_tool=lambda _: SimpleNamespace(category=category, always_enabled=category!='business', group='test'),
        execute_tool=AsyncMock(return_value=BaseToolResult(output='executed')),
    )
    events=SimpleNamespace(publish=AsyncMock())
    dispatcher=AgentToolDispatcher(local_tool_gateway=local, agent_definition_gateway=definitions, event_publisher=events)
    engine=object.__new__(AgentExecutionEngine)
    engine._agent_definition_gateway=definitions
    engine._local_tool_gateway=local
    engine._tool_dispatcher=dispatcher
    engine._event_publisher=events
    engine._execution_progress={}
    engine._focus_service=None
    return current, local, events, engine


async def execute(engine, definition, call, *, diagnostics=None):
    owner=AssistantMessage(source_provider='openai_responses', content=(call,))
    conv=Conversation(id='permission', general_system_prompt_template_id='general', tool_ids=(call.name,), messages=[owner])
    if diagnostics:
        conv.provider_state['normalization_diagnostics']={owner.message_id: diagnostics}
    return await engine._execute_tool_uses(
        definition,[call],RuntimeCommunicationContext(stream_id='stream',metadata={}),
        conversation=conv, interrupt_state=_AgentExecutionInterruptState(),
    )


@pytest.mark.asyncio
async def test_in_flight_revoke_returns_paired_error_without_execution():
    current,local,events,engine=setup('write')
    request_definition=current[0]
    current[0]=replace(current[0],tool_ids=())
    message,results=await execute(engine,request_definition,ToolUsePart('call','write',{}))
    assert message.results[0].tool_use_id=='call' and message.results[0].is_error
    assert results[0].error_code=='PermissionError'
    local.execute_tool.assert_not_called()
    current[0]=request_definition
    message,results=await execute(engine,request_definition,ToolUsePart('next','write',{}))
    assert not message.results[0].is_error
    local.execute_tool.assert_awaited_once()


@pytest.mark.asyncio
async def test_revocation_while_dispatch_started_event_is_awaited():
    current,local,events,engine=setup('write')
    async def publish(context,event,*args,**kwargs):
        if event=='tool.call.started':
            current[0]=replace(current[0],tool_ids=())
    events.publish.side_effect=publish
    message,_=await execute(engine,current[0],ToolUsePart('call','write',{}))
    assert message.results[0].is_error
    local.execute_tool.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('tool',['focus','resolve','pause_task','end_task','fail_task'])
async def test_disabled_definition_blocks_direct_and_dispatched_lifecycle(tool):
    current,local,events,engine=setup(tool,category='lifecycle')
    old=current[0]; current[0]=replace(old,disabled=True)
    focus=SimpleNamespace(handle_lifecycle_call=AsyncMock())
    engine._focus_service=focus
    message,_=await execute(engine,old,ToolUsePart('call',tool,{}))
    assert message.results[0].is_error
    local.execute_tool.assert_not_called()
    focus.handle_lifecycle_call.assert_not_called()


@pytest.mark.asyncio
async def test_invalid_arguments_diagnostic_not_a_business_key_heuristic():
    current,local,events,engine=setup('read')
    call=ToolUsePart('call','read',{'_raw_arguments':'business'})
    message,_=await execute(engine,current[0],call)
    assert not message.results[0].is_error
    local.execute_tool.reset_mock()
    message,_=await execute(engine,current[0],call,diagnostics={'call':'invalid JSON'})
    assert message.results[0].is_error
    local.execute_tool.assert_not_called()


@pytest.mark.asyncio
async def test_latest_mcp_scope_blocks_revoked_remote_tool():
    current,local,events,engine=setup('mcp_call_tool',category='system',mcp=(McpToolBinding('service',('search',)),))
    old=current[0]; current[0]=replace(old,mcp_tools=(McpToolBinding('service',('other',)),))
    message,_=await execute(engine,old,ToolUsePart('call','mcp_call_tool',{'service_id':'service','tool_name':'search','arguments':'{}'}))
    assert message.results[0].is_error
    local.execute_tool.assert_not_called()


@pytest.mark.asyncio
async def test_child_creation_rechecks_permission_after_async_fork():
    parent_def=AgentDefinition(agent_id='parent',available_sub_agent_ids=('child',))
    definitions={'parent':parent_def,'child':AgentDefinition(agent_id='child')}
    parent=SimpleNamespace(instance_id='parent-i',task_id='task',agent_definition_id='parent',
                           llm_provider_id='p',llm_model_binding_id='b',llm_policy_group_id=None,current_working_directory='G:/test')
    gateway=SimpleNamespace(get_agent_instance=lambda _:parent,get_task=lambda _:SimpleNamespace(is_terminal=False,task_id='task'),
                            create_child_agent_instance=AsyncMock())
    runtime=SubagentRuntime(runtime_gateway=gateway,agent_definition_gateway=SimpleNamespace(get_agent_definition=lambda aid:definitions[aid]),
                            llm_registry_gateway=None,execution_engine=None,event_publisher=None,conversation_repository=None)
    async def fork(**kwargs):
        definitions['parent']=replace(parent_def,available_sub_agent_ids=())
        return None
    runtime._seed_child_conversation_from_parent_prefix=fork
    with pytest.raises(PermissionError,match='authorization changed'):
        await runtime.create_subagent(parent_instance_id='parent-i',agent_definition_id='child')
    gateway.create_child_agent_instance.assert_not_called()
