"""Business-loop lifecycle and patch application; workers only update the job ledger."""
from __future__ import annotations
from dataclasses import replace, asdict
import json
import logging
import re
import uuid
from .models import FocusState, Problem
from .focus_tools import FocusRequest, ResolveRequest
from .unit_slicer import arguments, output_text
from .patch_applier import apply
from agent_runtime.conversation_message.message.models import ToolUsePart, ToolResultPart, AgentDefinitionMessage, SystemMessage
from agent_runtime.tool.tool_execution_models import BaseToolResult, build_tool_error_result
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext

logger = logging.getLogger(__name__)

# focus 成功结果的固定前缀；问题 ID 为 UUID，兼容旧会话中已有的 P 号。
_FOCUS_RESULT = re.compile(r'已设定焦点 (\S+)')

def new_problem_id() -> str:
    """问题 ID：UUID，不依赖会话内容推算，继承段与本会话天然不冲突。"""
    return str(uuid.uuid4())

def reconcile_state(conversation) -> FocusState:
    previous = FocusState.from_dict(conversation.state.focus_state)
    old = {p.problem_id: p for p in previous.problems}
    problems: dict[str, Problem] = dict(old)
    boundary = previous.inherited_until_message_id
    active = boundary is None
    messages = conversation.messages
    for index, message in enumerate(messages):
        if not active:
            if message.message_id == boundary:
                active = True
            continue
        if message.TYPE != 'assistant' or index+1 >= len(messages) or messages[index+1].TYPE != 'tool':
            continue
        calls = [p for p in message.content if isinstance(p, ToolUsePart)]
        if len(calls) != 1:
            continue
        call = calls[0]
        results = [p for p in messages[index+1].results if isinstance(p, ToolResultPart) and p.tool_use_id == (call.tool_use_id)]
        if len(results) != 1 or results[0].is_error:
            continue
        params = arguments(call.input)
        if call.name == 'focus':
            match = _FOCUS_RESULT.match(output_text(results[0].output) or '')
            if not match:
                continue
            pid = match.group(1)
            p = old.get(pid, Problem(pid, str(params.get('title', '')), params.get('parent_id')))
            problems[pid] = replace(p, title=str(params.get('title', '')), parent_id=params.get('parent_id'), state='open', outcome=None, focus_message_id=message.message_id, resolve_message_id=None)
        elif call.name == 'resolve' and params.get('problem_id') in problems:
            pid = params['problem_id']
            p = problems[pid]
            compaction_val = 'none' if old.get(pid) and old[pid].compaction == 'none' else (old[pid].compaction if pid in old else 'pending')
            problems[pid] = replace(p, state='closed', outcome=params['outcome'], resolve_message_id=message.message_id, compaction=compaction_val)
    return replace(previous, problems=tuple(problems.values()))

class FocusContextService:
    def __init__(self, *, repository, conversation_repository, event_publisher, scheduler=None, statistics_refresher=None):
        self.repository = repository
        self.conversations = conversation_repository
        self.events = event_publisher
        self.scheduler = scheduler
        self.statistics_refresher = statistics_refresher

    def reconcile(self, conversation):
        state = reconcile_state(conversation)
        conversation.state.focus_state = state.to_dict()
        return state

    def handle_lifecycle_call(self, conversation, tool_use, is_cloud_compact: bool = False) -> BaseToolResult:
        state = FocusState.from_dict(conversation.state.focus_state)
        by_id = {p.problem_id: p for p in state.problems}
        try:
            message_id = next(m.message_id for m in reversed(conversation.messages) if any(p is tool_use or (isinstance(p, ToolUsePart) and p.tool_use_id == tool_use.tool_use_id and p.name == tool_use.name) for p in m.content))
            if tool_use.name == 'focus':
                request = FocusRequest.model_validate(arguments(tool_use.input))
                if request.parent_id and (request.parent_id not in by_id or by_id[request.parent_id].state != 'open'):
                    return build_tool_error_result(error_code='FOCUS_PARENT_NOT_OPEN', error_message='FOCUS_PARENT_NOT_OPEN')
                pid = new_problem_id()
                state = replace(state, problems=(*state.problems, Problem(pid, request.title, request.parent_id, focus_message_id=message_id)), session_version=state.session_version+1)
                text = f'已设定焦点 {pid}'
            else:
                request = ResolveRequest.model_validate(arguments(tool_use.input))
                p = by_id.get(request.problem_id)
                if p is None:
                    return build_tool_error_result(error_code='FOCUS_PROBLEM_NOT_FOUND', error_message='FOCUS_PROBLEM_NOT_FOUND')
                if p.state == 'closed':
                    return build_tool_error_result(error_code='FOCUS_PROBLEM_ALREADY_CLOSED', error_message='FOCUS_PROBLEM_ALREADY_CLOSED')
                compaction_val = 'none' if is_cloud_compact else 'pending'
                state = replace(state, problems=tuple(replace(item, state='closed', outcome=request.outcome, compaction=compaction_val, resolve_message_id=message_id) if item.problem_id == p.problem_id else item for item in state.problems), session_version=state.session_version+1)
                text = f'{p.problem_id} 已结束'
            conversation.state.focus_state = state.to_dict()
            return BaseToolResult(output=text)
        except Exception as exc:
            return build_tool_error_result(error_code='ValidationError', error_message=str(exc))

    def validate_problem_reference(self, conversation, tool_use) -> BaseToolResult | None:
        """校验工具调用的 problem_id 必须是本会话中进行中的问题；不通过则返回参数校验失败结果。

        只校验带 problem_id 的调用（字段缺失由请求模型自身的必填校验拦截）；focus/resolve 由生命周期处理。
        """
        if tool_use.name in {'focus', 'resolve'}:
            return None
        params = arguments(tool_use.input)
        if 'problem_id' not in params:
            return None
        problem_id = params.get('problem_id')
        state = FocusState.from_dict(conversation.state.focus_state)
        by_id = {p.problem_id: p for p in state.problems}
        open_ids = [p.problem_id for p in state.problems if p.state == 'open']
        hint = f"当前进行中的问题：{'、'.join(open_ids)}。" if open_ids else '当前没有进行中的问题，请先用 focus 声明问题。'
        problem = by_id.get(problem_id) if isinstance(problem_id, str) else None
        if problem is None:
            reason = f'problem_id={problem_id!r} 不存在。'
        elif problem.state != 'open':
            reason = f'problem_id={problem_id!r} 已结束，不能再用于工具调用。'
        else:
            return None
        return build_tool_error_result(
            error_code='ValidationError',
            error_message=f"本地工具 '{tool_use.name}' 参数校验不通过，未执行：{reason}{hint}",
        )

    def ensure_jobs(self, conversation, ctx):
        state = FocusState.from_dict(conversation.state.focus_state)
        for p in state.problems:
            if p.state == 'closed' and p.compaction in {'none', 'pending', 'running'}:
                self.repository.create_job(conversation_id=conversation.id, problem_id=p.problem_id, task_id=ctx.metadata['task_id'], agent_instance_id=ctx.metadata['agent_instance_id'], scene_id=ctx.metadata.get('scene_id'))

    async def on_batch_saved(self, conversation, ctx, *, skip_inner_brain_jobs: bool = False):
        if not skip_inner_brain_jobs:
            self.ensure_jobs(conversation, ctx)
        state = FocusState.from_dict(conversation.state.focus_state)
        if len(conversation.messages) >= 2:
            last = conversation.messages[-2]
            for p in state.problems:
                change = 'focused' if p.focus_message_id == last.message_id else 'resolved' if p.resolve_message_id == last.message_id else None
                if change:
                    await self.publish(ctx, conversation.id, p.problem_id, state.session_version, change)
        if not skip_inner_brain_jobs and self.scheduler:
            await self.scheduler.kick()

    async def apply_ready_patches(self, conversation, ctx):
        pending_check = getattr(self.conversations, 'has_pending_tool_results', None)
        if pending_check and await pending_check(conversation.id):
            return
        old_state = FocusState.from_dict(conversation.state.focus_state)
        jobs = {j.problem_id: j for j in self.repository.list_jobs(conversation.id)}
        problems = []
        for p in old_state.problems:
            job = jobs.get(p.problem_id)
            if job and p.compaction != 'applied':
                compaction = {'queued':'pending', 'running':'running', 'ready':'running', 'failed':'failed', 'aborted':'failed', 'applied':'applied'}[job.status]
                p = replace(p, compaction=compaction, error=job.error)
            problems.append(p)
        state = replace(old_state, problems=tuple(problems))
        patches = self.repository.list_ready_patches(conversation.id)
        result = apply(conversation.messages, patches, state, {m.message_id for m in conversation.messages if isinstance(m, (AgentDefinitionMessage, SystemMessage))})
        if result.applied or result.failed or result.state != old_state:
            from copy import deepcopy
            old_messages, old_conversation_state = conversation.messages, deepcopy(conversation.state)
            conversation.messages = result.messages
            conversation.state.focus_state = result.state.to_dict()
            try:
                if self.statistics_refresher is not None:
                    await self.statistics_refresher(conversation)
                await self.conversations.save(conversation)
            except BaseException:
                conversation.messages, conversation.state = old_messages, old_conversation_state
                raise
        self.repository.mark_applied(result.applied)
        for patch, error in result.failed:
            self.repository.update_job(patch.job_id, 'failed', error)
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_failed')
        for patch in result.applied:
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_applied')
        self.ensure_jobs(conversation, ctx)
        if self.scheduler:
            await self.scheduler.kick()

    async def publish(self, ctx, conversation_id, problem_id, version, change):
        metadata = ctx.metadata
        scene_id = metadata.get('scene_id')
        target = RuntimeCommunicationContext(stream_id=f'stream-scene-{scene_id}' if scene_id else f'stream-agent-task-{metadata["task_id"]}', metadata=dict(metadata))
        try:
            await self.events.publish(target, 'agent.focus.updated', {'task_id':metadata['task_id'], 'agent_instance_id':metadata['agent_instance_id'], 'conversation_id':conversation_id, 'problem_id':problem_id, 'session_version':version, 'change':change}, source='focus_context')
        except Exception:
            logger.exception('Failed publishing focus-context invalidation')

    async def get_view(self, *, task_id, agent_instance_id, conversation_id, offset=0, limit=200):
        if not conversation_id:
            return dict(task_id=task_id, agent_instance_id=agent_instance_id, conversation_id=None, session_version=0, total=0, problems=[])
        conv = await self.conversations.get(conversation_id)
        state = reconcile_state(conv)
        jobs = {j.problem_id:j for j in self.repository.list_jobs(conversation_id)}
        items = []
        for p in state.problems:
            item = asdict(p)
            for key in ('focus_message_id', 'resolve_message_id'):
                item.pop(key)
            job = jobs.get(p.problem_id)
            if job and p.compaction != 'applied':
                item['compaction'] = {'queued':'pending','running':'running','ready':'running','applied':'applied','failed':'failed','aborted':'failed'}[job.status]
                item['error'] = job.error
            elif not job and p.compaction == 'pending':
                item['compaction'] = 'none'
            items.append(item)
        return dict(task_id=task_id, agent_instance_id=agent_instance_id, conversation_id=conversation_id, session_version=state.session_version, total=len(items), problems=items[offset:offset+limit])
