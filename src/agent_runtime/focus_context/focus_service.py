"""Business-loop lifecycle, guardrails, T1 patch application, and T2 coordination."""
from __future__ import annotations
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import asdict, replace
import logging
import re
import uuid

from .file_modify_cache import (
    freeze_segment_file_modify_cache,
    open_segment_file_modify_cache,
    release_segment_file_modify_cache,
)
from .focus_tools import FocusRequest, ResolveRequest
from .models import FocusState, Problem, ProblemSegment
from .patch_applier import apply
from .retention_policy import (
    SOLO_LIFECYCLE_TOOLS,
    get_part_call_id,
    resolve_tool_call_type,
)
from .unit_slicer import arguments, output_text
from agent_runtime.communication.runtime_event_publisher import (
    RuntimeCommunicationContext,
)
from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_part_tokens,
    estimate_message_tokens,
)
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    HostedToolPart,
    SystemMessage,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
)
from agent_runtime.tool.tool_execution_models import (
    BaseToolResult,
    build_tool_error_result,
)

logger = logging.getLogger(__name__)

# focus 成功结果的固定前缀；问题 ID 为 UUID，兼容旧会话中已有的 P 号。
_FOCUS_RESULT = re.compile(r'已设定焦点 (\S+)')

ACTIVE_SEGMENT_READ_BLOAT_TOKENS = 70_000
TOTAL_CONTEXT_NEAR_BLOAT_TOKENS = 300_000
ACTIVE_SEGMENT_READ_NEAR_BLOAT_TOKENS = 30_000
DEFAULT_T2_HIGH_WATER_TOKENS = 350_000
DEFAULT_T2_TARGET_BUDGET_TOKENS = 200_000


def new_problem_id() -> str:
    """问题 ID：UUID，不依赖会话内容推算，继承段与本会话天然不冲突。"""
    return str(uuid.uuid4())


def new_segment_id() -> str:
    return 'seg_' + uuid.uuid4().hex[:12]


def reconcile_state(conversation) -> FocusState:
    previous = FocusState.from_dict(conversation.state.focus_state)
    old = {p.problem_id: p for p in previous.problems}
    problems: dict[str, Problem] = dict(old)
    old_seg_by_focus = {s.focus_message_id: s for s in previous.segments if s.focus_message_id}
    segments_list: list[ProblemSegment] = []
    open_seg_idx_by_pid: dict[str, int] = {}
    shelved_problems: dict[str, dict] = dict(previous.shelved_problems)
    current_problem_id: str | None = previous.current_problem_id

    boundary = previous.inherited_until_message_id
    active = boundary is None
    messages = conversation.messages
    for index, message in enumerate(messages):
        if not active:
            if message.message_id == boundary:
                active = True
            continue
        if message.TYPE != 'assistant' or index + 1 >= len(messages) or messages[index + 1].TYPE != 'tool':
            continue
        calls = [p for p in message.content if isinstance(p, ToolUsePart)]
        if len(calls) != 1:
            continue
        call = calls[0]
        results = [
            p
            for p in messages[index + 1].results
            if isinstance(p, ToolResultPart) and p.tool_use_id == call.tool_use_id
        ]
        if len(results) != 1 or results[0].is_error:
            continue
        params = arguments(call.input)
        if call.name == 'focus':
            match = _FOCUS_RESULT.match(output_text(results[0].output) or '')
            if not match:
                continue
            pid = match.group(1)
            existing = problems.get(pid) or old.get(pid)
            title = str(params.get('title') or (existing.title if existing else ''))
            parent_id = params.get('parent_id') if 'parent_id' in params else (existing.parent_id if existing else None)
            old_seg = old_seg_by_focus.get(message.message_id)
            seg_id = old_seg.segment_id if old_seg is not None else f'seg_{message.message_id}'
            seg = ProblemSegment(
                segment_id=seg_id,
                problem_id=pid,
                focus_message_id=message.message_id,
                focus_call_id=get_part_call_id(call),
                compaction=old_seg.compaction if old_seg else 'none',
                compaction_message_id=old_seg.compaction_message_id if old_seg else None,
                replaced_read_call_ids=old_seg.replaced_read_call_ids if old_seg else (),
                replaced_write_call_ids=old_seg.replaced_write_call_ids if old_seg else (),
                tokens_before=old_seg.tokens_before if old_seg else None,
                tokens_after=old_seg.tokens_after if old_seg else None,
                error=old_seg.error if old_seg else None,
            )
            open_seg_idx_by_pid[pid] = len(segments_list)
            segments_list.append(seg)
            prev_seg_ids = existing.segment_ids if existing else ()
            if seg_id not in prev_seg_ids:
                prev_seg_ids = (*prev_seg_ids, seg_id)
            p = existing or Problem(pid, title, parent_id)
            problems[pid] = replace(
                p,
                title=title,
                parent_id=parent_id,
                state='open',
                outcome=None,
                focus_message_id=message.message_id,
                resolve_message_id=None,
                segment_ids=prev_seg_ids,
            )
            current_problem_id = pid
        elif call.name == 'resolve' and params.get('problem_id') in problems:
            pid = params['problem_id']
            p = problems[pid]
            outcome = params['outcome']
            conclusion = str(params.get('conclusion') or '') or p.conclusion
            new_state = 'shelved' if outcome == 'shelved' else 'closed'
            compaction_val = (
                'none'
                if old.get(pid) and old[pid].compaction == 'none'
                else (old[pid].compaction if pid in old else 'pending')
            )
            if pid in open_seg_idx_by_pid:
                s_idx = open_seg_idx_by_pid.pop(pid)
                old_s = segments_list[s_idx]
                old_recorded = old_seg_by_focus.get(old_s.focus_message_id)
                seg_compaction = (
                    old_recorded.compaction
                    if old_recorded and old_recorded.compaction != 'none'
                    else compaction_val
                )
                segments_list[s_idx] = replace(
                    old_s,
                    resolve_message_id=message.message_id,
                    resolve_call_id=get_part_call_id(call),
                    outcome=outcome,
                    conclusion=conclusion,
                    compaction=seg_compaction,
                )
            problems[pid] = replace(
                p,
                state=new_state,
                outcome=outcome,
                conclusion=conclusion,
                resolve_message_id=message.message_id,
                compaction=compaction_val,
            )
            if outcome == 'shelved':
                shelved_problems[pid] = {
                    'problem_id': pid,
                    'title': problems[pid].title,
                    'last_conclusion': conclusion or '',
                }
            else:
                shelved_problems.pop(pid, None)
            if current_problem_id == pid:
                current_problem_id = next(
                    (item.problem_id for item in reversed(list(problems.values())) if item.state == 'open'),
                    None,
                )

    final_segments = tuple(segments_list) if segments_list else previous.segments
    return replace(
        previous,
        problems=tuple(problems.values()),
        segments=final_segments,
        current_problem_id=current_problem_id,
        shelved_problems=shelved_problems,
    )


class FocusContextService:
    def __init__(
        self,
        *,
        repository,
        conversation_repository,
        event_publisher,
        scheduler=None,
        statistics_refresher=None,
        t2_runner=None,
    ):
        self.repository = repository
        self.conversations = conversation_repository
        self.events = event_publisher
        self.scheduler = scheduler
        self.statistics_refresher = statistics_refresher
        self.t2_runner = t2_runner

    def reconcile(self, conversation):
        state = reconcile_state(conversation)
        conversation.state.focus_state = state.to_dict()
        return state

    def handle_lifecycle_call(
        self,
        conversation,
        tool_use,
        is_cloud_compact: bool = False,
    ) -> BaseToolResult:
        state = FocusState.from_dict(conversation.state.focus_state)
        by_id = {p.problem_id: p for p in state.problems}
        try:
            message_id = next(
                m.message_id
                for m in reversed(conversation.messages)
                if any(
                    p is tool_use
                    or (
                        isinstance(p, ToolUsePart)
                        and p.tool_use_id == tool_use.tool_use_id
                        and p.name == tool_use.name
                    )
                    for p in m.content
                )
            )
            if tool_use.name == 'focus':
                request = FocusRequest.model_validate(arguments(tool_use.input))
                if bool(request.title) == bool(request.problem_id):
                    return build_tool_error_result(
                        error_code='ValidationError',
                        error_message='focus 必须且只能提供 title（开启新问题）或 problem_id（恢复已挂起问题）其中之一。',
                    )
                open_problems = [p for p in state.problems if p.state == 'open']
                if state.current_problem_id is not None or open_problems:
                    active_pid = state.current_problem_id or open_problems[0].problem_id
                    return build_tool_error_result(
                        error_code='FOCUS_ALREADY_OPEN',
                        error_message=f'当前焦点问题 {active_pid} 尚未结束，禁止重复调用 focus。请先调用 resolve 挂起或关闭当前问题。',
                    )
                for _unused_parent in ():
                    pass
                if request.problem_id:
                    # Resume a shelved problem
                    p = by_id.get(request.problem_id)
                    if p is None:
                        return build_tool_error_result(
                            error_code='FOCUS_PROBLEM_NOT_FOUND',
                            error_message='FOCUS_PROBLEM_NOT_FOUND',
                        )
                    if p.state == 'closed':
                        return build_tool_error_result(
                            error_code='FOCUS_PROBLEM_ALREADY_CLOSED',
                            error_message='FOCUS_PROBLEM_ALREADY_CLOSED',
                        )
                    if p.state != 'shelved':
                        return build_tool_error_result(
                            error_code='FOCUS_PROBLEM_NOT_SHELVED',
                            error_message='FOCUS_PROBLEM_NOT_SHELVED',
                        )
                    pid = p.problem_id
                    seg_id = new_segment_id()
                    seg = ProblemSegment(
                        segment_id=seg_id,
                        problem_id=pid,
                        focus_message_id=message_id,
                        focus_call_id=request.call_id,
                    )
                    open_segment_file_modify_cache(conversation.id, pid, seg_id)
                    updated_problems = tuple(
                        replace(
                            item,
                            state='open',
                            outcome=None,
                            focus_message_id=message_id,
                            resolve_message_id=None,
                            segment_ids=(*item.segment_ids, seg_id),
                        )
                        if item.problem_id == pid
                        else item
                        for item in state.problems
                    )
                    state = replace(
                        state,
                        current_problem_id=pid,
                        problems=updated_problems,
                        segments=(*state.segments, seg),
                        session_version=state.session_version + 1,
                    )
                    text = f'已设定焦点 {pid}'
                else:
                    pid = new_problem_id()
                    seg_id = new_segment_id()
                    seg = ProblemSegment(
                        segment_id=seg_id,
                        problem_id=pid,
                        focus_message_id=message_id,
                        focus_call_id=request.call_id,
                    )
                    open_segment_file_modify_cache(conversation.id, pid, seg_id)
                    new_prob = Problem(
                        pid,
                        request.title or '',
                        None,
                        focus_message_id=message_id,
                        segment_ids=(seg_id,),
                    )
                    state = replace(
                        state,
                        current_problem_id=pid,
                        problems=(*state.problems, new_prob),
                        segments=(*state.segments, seg),
                        session_version=state.session_version + 1,
                    )
                    text = f'已设定焦点 {pid}'
            else:
                request = ResolveRequest.model_validate(arguments(tool_use.input))
                p = by_id.get(request.problem_id)
                if p is None:
                    return build_tool_error_result(
                        error_code='FOCUS_PROBLEM_NOT_FOUND',
                        error_message='FOCUS_PROBLEM_NOT_FOUND',
                    )
                if p.state == 'closed':
                    return build_tool_error_result(
                        error_code='FOCUS_PROBLEM_ALREADY_CLOSED',
                        error_message='FOCUS_PROBLEM_ALREADY_CLOSED',
                    )
                if p.state == 'shelved':
                    return build_tool_error_result(
                        error_code='FOCUS_PROBLEM_NOT_ACTIVE',
                        error_message='问题当前处于已挂起状态，请先调用 focus(problem_id=...) 恢复焦点后再调用 resolve。',
                    )
                compaction_val = 'none' if is_cloud_compact else 'pending'
                new_problem_state = 'shelved' if request.outcome == 'shelved' else 'closed'

                active_seg = next(
                    (
                        s
                        for s in reversed(state.segments)
                        if s.problem_id == p.problem_id and s.resolve_message_id is None
                    ),
                    None,
                )
                seg_id = active_seg.segment_id if active_seg is not None else f'seg_{p.problem_id}'
                freeze_segment_file_modify_cache(
                    conversation.id,
                    p.problem_id,
                    seg_id,
                    list(conversation.messages),
                )

                if active_seg is not None:
                    updated_segments = tuple(
                        replace(
                            s,
                            resolve_message_id=message_id,
                            resolve_call_id=request.call_id,
                            outcome=request.outcome,
                            conclusion=request.conclusion,
                            compaction=compaction_val,
                        )
                        if s.segment_id == active_seg.segment_id
                        else s
                        for s in state.segments
                    )
                else:
                    updated_segments = (
                        *state.segments,
                        ProblemSegment(
                            segment_id=seg_id,
                            problem_id=p.problem_id,
                            focus_message_id=p.focus_message_id,
                            resolve_message_id=message_id,
                            resolve_call_id=request.call_id,
                            outcome=request.outcome,
                            conclusion=request.conclusion,
                            compaction=compaction_val,
                        ),
                    )

                updated_problems = tuple(
                    replace(
                        item,
                        state=new_problem_state,
                        outcome=request.outcome,
                        conclusion=request.conclusion,
                        compaction=compaction_val,
                        resolve_message_id=message_id,
                    )
                    if item.problem_id == p.problem_id
                    else item
                    for item in state.problems
                )
                new_shelved = dict(state.shelved_problems)
                if request.outcome == 'shelved':
                    new_shelved[p.problem_id] = {
                        'problem_id': p.problem_id,
                        'title': p.title,
                        'last_conclusion': request.conclusion,
                    }
                else:
                    new_shelved.pop(p.problem_id, None)

                next_open_pid = next(
                    (item.problem_id for item in reversed(updated_problems) if item.state == 'open'),
                    None,
                )
                state = replace(
                    state,
                    current_problem_id=next_open_pid,
                    shelved_problems=new_shelved,
                    problems=updated_problems,
                    segments=updated_segments,
                    session_version=state.session_version + 1,
                )
                text = f'{p.problem_id} 已结束'
            conversation.state.focus_state = state.to_dict()
            return BaseToolResult(output=text)
        except Exception as exc:
            return build_tool_error_result(error_code='ValidationError', error_message=str(exc))

    def validate_turn_exclusivity(
        self,
        tool_uses: Sequence[ToolUsePart],
    ) -> BaseToolResult | None:
        """Enforce solo-call exclusivity for focus, resolve, message_user, pause_task, end_task, fail_task."""
        if len(tool_uses) <= 1:
            return None
        solo_calls = [c.name for c in tool_uses if c.name in SOLO_LIFECYCLE_TOOLS]
        if not solo_calls:
            return None
        solo_str = '、'.join(dict.fromkeys(solo_calls))
        return build_tool_error_result(
            error_code='ValidationError',
            error_message=f"本地工具调用协议校验不通过：工具 '{solo_str}' 必须独占单次响应单独调用，禁止与其它工具并发调用。",
        )

    def validate_problem_reference(self, conversation, tool_use) -> BaseToolResult | None:
        """校验工具调用的 problem_id 必须是本会话中当前进行中的问题；不通过则返回参数校验失败结果。"""
        if tool_use.name in {'focus', 'resolve'}:
            return None
        params = arguments(tool_use.input)
        if 'problem_id' not in params:
            return None
        problem_id = params.get('problem_id')
        state = FocusState.from_dict(conversation.state.focus_state)
        by_id = {p.problem_id: p for p in state.problems}
        open_ids = [p.problem_id for p in state.problems if p.state == 'open']
        hint = (
            f"当前进行中的问题：{'、'.join(open_ids)}。"
            if open_ids
            else '当前没有进行中的问题，请先用 focus 声明或恢复问题。'
        )
        problem = by_id.get(problem_id) if isinstance(problem_id, str) else None
        if problem is None:
            reason = f'problem_id={problem_id!r} 不存在。'
        elif problem.state == 'shelved':
            reason = f'problem_id={problem_id!r} 当前处于已挂起(shelved)状态，请先用 focus(problem_id={problem_id!r}) 恢复焦点。'
        elif problem.state != 'open':
            reason = f'problem_id={problem_id!r} 已结束，不能再用于工具调用。'
        elif state.current_problem_id and problem_id != state.current_problem_id and len(open_ids) == 1:
            reason = f'problem_id={problem_id!r} 不是当前活动焦点问题 ({state.current_problem_id})。'
        else:
            return None
        return build_tool_error_result(
            error_code='ValidationError',
            error_message=f"本地工具 '{tool_use.name}' 参数校验不通过，未执行：{reason}{hint}",
        )

    def check_and_append_active_segment_bloat_reminder(self, conversation) -> bool:
        """If active segment's read results exceed bloat threshold, append a one-time reminder SystemMessage."""
        state = FocusState.from_dict(conversation.state.focus_state)
        active_pid = state.current_problem_id
        if not active_pid:
            open_probs = [p.problem_id for p in state.problems if p.state == 'open']
            if len(open_probs) == 1:
                active_pid = open_probs[0]
        if not active_pid:
            return False

        active_seg = next(
            (s for s in reversed(state.segments) if s.problem_id == active_pid and s.resolve_message_id is None),
            None,
        )
        seg_id = active_seg.segment_id if active_seg is not None else f'seg_{active_pid}'
        if seg_id in state.bloat_reminded_segment_ids:
            return False

        focus_msg_id = active_seg.focus_message_id if active_seg is not None else next(
            (p.focus_message_id for p in state.problems if p.problem_id == active_pid),
            '',
        )
        start_idx = next(
            (i for i, m in enumerate(conversation.messages) if m.message_id == focus_msg_id),
            -1,
        )
        if start_idx < 0:
            return False

        read_tokens = 0
        msgs = conversation.messages[start_idx:]
        for i, m in enumerate(msgs):
            if isinstance(m, AssistantMessage):
                read_tuids: set[str] = set()
                for part in m.content:
                    if isinstance(part, ToolUsePart):
                        if resolve_tool_call_type(part.name, part.input) == 'read':
                            read_tuids.add(part.tool_use_id)
                    elif isinstance(part, HostedToolPart):
                        read_tokens += _estimate_part_tokens(part)
                if read_tuids and i + 1 < len(msgs) and isinstance(msgs[i + 1], ToolMessage):
                    for res in msgs[i + 1].results:
                        if isinstance(res, ToolResultPart) and res.tool_use_id in read_tuids:
                            read_tokens += _estimate_part_tokens(res)

        total_tokens = sum(estimate_message_tokens(m) for m in conversation.messages)
        should_remind = (
            read_tokens >= ACTIVE_SEGMENT_READ_BLOAT_TOKENS
            or (
                total_tokens >= TOTAL_CONTEXT_NEAR_BLOAT_TOKENS
                and read_tokens >= ACTIVE_SEGMENT_READ_NEAR_BLOAT_TOKENS
            )
        )
        if not should_remind:
            return False

        reminder_text = (
            f'[系统上下文提醒] 当前焦点问题 (problem_id={active_pid}) 的单段未压缩读取结果已累计约 '
            f'{read_tokens} tokens（当前总上下文约 {total_tokens} tokens）。'
            f'为避免单段上下文过度膨胀，建议在完成当前阶段局部读取确认后，先调用 '
            f'resolve(problem_id="{active_pid}", outcome="shelved", conclusion="...") '
            f'将阶段性结论挂起以触发本段 T1 读结果压缩，随后如仍需继续处理该问题再调用 '
            f'focus(problem_id="{active_pid}") 恢复焦点。'
        )
        conversation.append_message(SystemMessage(content=[TextPart(text=reminder_text)]))
        new_state = replace(
            state,
            bloat_reminded_segment_ids=(*state.bloat_reminded_segment_ids, seg_id),
        )
        conversation.state.focus_state = new_state.to_dict()
        return True

    def ensure_jobs(self, conversation, ctx):
        if self.repository is None:
            return
        state = FocusState.from_dict(conversation.state.focus_state)
        if state.segments:
            for seg in state.segments:
                if seg.resolve_message_id and seg.compaction in {'none', 'pending', 'running'}:
                    self.repository.create_job(
                        conversation_id=conversation.id,
                        problem_id=seg.problem_id,
                        segment_id=seg.segment_id,
                        task_id=ctx.metadata['task_id'],
                        agent_instance_id=ctx.metadata['agent_instance_id'],
                        scene_id=ctx.metadata.get('scene_id'),
                    )
        else:
            for p in state.problems:
                if p.state in {'closed', 'shelved'} and p.compaction in {'none', 'pending', 'running'}:
                    self.repository.create_job(
                        conversation_id=conversation.id,
                        problem_id=p.problem_id,
                        task_id=ctx.metadata['task_id'],
                        agent_instance_id=ctx.metadata['agent_instance_id'],
                        scene_id=ctx.metadata.get('scene_id'),
                    )

    async def on_batch_saved(self, conversation, ctx, *, skip_inner_brain_jobs: bool = False):
        if not skip_inner_brain_jobs:
            self.ensure_jobs(conversation, ctx)
        state = FocusState.from_dict(conversation.state.focus_state)
        if len(conversation.messages) >= 2:
            last = conversation.messages[-2]
            for p in state.problems:
                change = (
                    'focused'
                    if p.focus_message_id == last.message_id
                    else 'resolved'
                    if p.resolve_message_id == last.message_id
                    else None
                )
                if change:
                    await self.publish(ctx, conversation.id, p.problem_id, state.session_version, change)
        if not skip_inner_brain_jobs and self.scheduler:
            await self.scheduler.kick()

    async def apply_ready_patches(
        self,
        conversation,
        ctx,
        *,
        allow_last_assistant: bool = False,
    ):
        if self.repository is None:
            return
        pending_check = getattr(self.conversations, 'has_pending_tool_results', None)
        if pending_check and await pending_check(conversation.id):
            return
        old_state = FocusState.from_dict(conversation.state.focus_state)
        all_jobs = self.repository.list_jobs(conversation.id)
        jobs_by_problem = {j.problem_id: j for j in all_jobs}
        jobs_by_segment = {j.segment_id: j for j in all_jobs if j.segment_id}

        status_map = {
            'queued': 'pending',
            'running': 'running',
            'ready': 'running',
            'failed': 'failed',
            'aborted': 'failed',
            'applied': 'applied',
        }
        problems = []
        for p in old_state.problems:
            job = jobs_by_problem.get(p.problem_id)
            if job and p.compaction != 'applied':
                compaction = status_map[job.status]
                p = replace(p, compaction=compaction, error=job.error)
            problems.append(p)
        segments = []
        for s in old_state.segments:
            job = jobs_by_segment.get(s.segment_id) or jobs_by_problem.get(s.problem_id)
            if job and s.compaction != 'applied':
                compaction = status_map[job.status]
                s = replace(s, compaction=compaction, error=job.error)
            segments.append(s)

        state = replace(old_state, problems=tuple(problems), segments=tuple(segments))
        patches = self.repository.list_ready_patches(conversation.id)
        result = apply(
            conversation.messages,
            patches,
            state,
            {
                m.message_id
                for m in conversation.messages
                if isinstance(m, (AgentDefinitionMessage, SystemMessage))
            },
            allow_last_assistant=allow_last_assistant,
        )
        if result.applied or result.failed or result.state != old_state:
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
        for patch in result.applied:
            if patch.segment_id:
                release_segment_file_modify_cache(conversation.id, patch.segment_id)
        for patch, error in result.failed:
            self.repository.update_job(patch.job_id, 'failed', error)
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_failed')
        for patch in result.applied:
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_applied')
        self.ensure_jobs(conversation, ctx)
        if self.scheduler:
            await self.scheduler.kick()

    async def maybe_run_t2_compaction(
        self,
        conversation,
        ctx,
        *,
        resolved_model,
        high_water_tokens: int = DEFAULT_T2_HIGH_WATER_TOKENS,
        target_budget_tokens: int = DEFAULT_T2_TARGET_BUDGET_TOKENS,
    ) -> bool:
        """Synchronize pending T1 jobs and run synchronous T2 context_compactor if still >= high_water_tokens."""
        await self.apply_ready_patches(conversation, ctx, allow_last_assistant=True)
        total_tokens = sum(estimate_message_tokens(m) for m in conversation.messages)
        if total_tokens < high_water_tokens:
            return False

        # Wait for all pending/running T1 jobs of this conversation to complete and apply them first
        self.ensure_jobs(conversation, ctx)
        if self.scheduler is not None:
            await self.scheduler.kick()
            if hasattr(self.scheduler, 'wait_for_conversation_jobs'):
                await self.scheduler.wait_for_conversation_jobs(conversation.id)
        await self.apply_ready_patches(conversation, ctx, allow_last_assistant=True)

        total_tokens = sum(estimate_message_tokens(m) for m in conversation.messages)
        if total_tokens < high_water_tokens:
            return True

        if self.t2_runner is None:
            return False

        new_messages, new_state, _ = await self.t2_runner.run(
            conversation,
            resolved_model=resolved_model,
            target_budget_tokens=target_budget_tokens,
            task_id=ctx.metadata.get('task_id'),
            agent_instance_id=ctx.metadata.get('agent_instance_id'),
        )
        if new_messages != list(conversation.messages) or new_state != FocusState.from_dict(conversation.state.focus_state):
            old_messages, old_conversation_state = conversation.messages, deepcopy(conversation.state)
            updated_state = replace(new_state, session_version=new_state.session_version + 1)
            conversation.messages = new_messages
            conversation.state.focus_state = updated_state.to_dict()
            try:
                if self.statistics_refresher is not None:
                    await self.statistics_refresher(conversation)
                await self.conversations.save(conversation)
            except BaseException:
                conversation.messages, conversation.state = old_messages, old_conversation_state
                raise
            await self.publish(
                ctx,
                conversation.id,
                updated_state.current_problem_id or 't2_global',
                updated_state.session_version,
                'compaction_applied',
            )
        return True

    async def publish(self, ctx, conversation_id, problem_id, version, change):
        metadata = ctx.metadata
        scene_id = metadata.get('scene_id')
        target = RuntimeCommunicationContext(
            stream_id=f'stream-scene-{scene_id}' if scene_id else f'stream-agent-task-{metadata["task_id"]}',
            metadata=dict(metadata),
        )
        try:
            await self.events.publish(
                target,
                'agent.focus.updated',
                {
                    'task_id': metadata['task_id'],
                    'agent_instance_id': metadata['agent_instance_id'],
                    'conversation_id': conversation_id,
                    'problem_id': problem_id,
                    'session_version': version,
                    'change': change,
                },
                source='focus_context',
            )
        except Exception:
            logger.exception('Failed publishing focus-context invalidation')

    async def get_view(self, *, task_id, agent_instance_id, conversation_id, offset=0, limit=200):
        if not conversation_id:
            return dict(
                task_id=task_id,
                agent_instance_id=agent_instance_id,
                conversation_id=None,
                session_version=0,
                total=0,
                problems=[],
            )
        conv = await self.conversations.get(conversation_id)
        state = reconcile_state(conv)
        jobs = {j.problem_id: j for j in self.repository.list_jobs(conversation_id)} if self.repository else {}
        items = []
        for p in state.problems:
            item = asdict(p)
            for key in ('focus_message_id', 'resolve_message_id'):
                item.pop(key, None)
            job = jobs.get(p.problem_id)
            if job and p.compaction != 'applied':
                item['compaction'] = {
                    'queued': 'pending',
                    'running': 'running',
                    'ready': 'running',
                    'applied': 'applied',
                    'failed': 'failed',
                    'aborted': 'failed',
                }[job.status]
                item['error'] = job.error
            elif not job and p.compaction == 'pending':
                item['compaction'] = 'none'
            items.append(item)
        return dict(
            task_id=task_id,
            agent_instance_id=agent_instance_id,
            conversation_id=conversation_id,
            session_version=state.session_version,
            total=len(items),
            problems=items[offset : offset + limit],
        )
