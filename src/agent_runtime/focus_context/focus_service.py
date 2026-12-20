"""Business-loop lifecycle, guardrails, T1 patch application, and T2 coordination."""
from __future__ import annotations
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import asdict, replace
import hashlib
import inspect
import json
import logging
import re
import uuid
from typing import Any

from .file_modify_cache import (
    freeze_segment_file_modify_cache,
    open_segment_file_modify_cache,
    reconcile_file_modify_cache_after_t2,
    release_segment_file_modify_cache,
)
from .focus_tools import FocusRequest, ResolveRequest
from .models import FocusState, Problem, ProblemSegment
from .patch_applier import ApplyResult, apply
from .retention_policy import (
    SOLO_LIFECYCLE_TOOLS,
    get_part_call_id,
    resolve_tool_call_type,
)
from .unit_slicer import arguments, output_text, unit_hash
from .inner_brain_prompt import PROMPT_VERSION
from agent_runtime.communication.runtime_event_publisher import (
    RuntimeCommunicationContext,
)
from agent_runtime.llm_client.llm_protocol_clients import LlmRequestCancelled
from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_part_tokens,
    estimate_message_tokens,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    Conversation,
    HostedToolPart,
    MessageHistory,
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
DEFAULT_T2_TARGET_BUDGET_TOKENS = 180_000


def new_problem_id() -> str:
    """问题 ID：UUID，不依赖会话内容推算，继承段与本会话天然不冲突。"""
    return str(uuid.uuid4())


def new_segment_id() -> str:
    return 'seg_' + uuid.uuid4().hex[:12]


def _shelved_pool_summary(shelved_problems: dict) -> str:
    """resolve 与校验提示附带的轻量挂起问题索引（不重复回吐长篇结论；恢复时由 focus 按需回灌）。"""
    items = [
        {
            'problem_id': str(pid),
            'title': str((rec or {}).get('title') or ''),
        }
        for pid, rec in shelved_problems.items()
    ]
    return json.dumps(items, ensure_ascii=False)


def _usage_baseline(conversation) -> tuple[int | None, int]:
    """Provider usage and the first message not covered by it (no tokenization)."""
    usage = getattr(getattr(conversation, 'state', None), 'last_context_usage', None)
    if not isinstance(usage, dict):
        return None, 0
    used = usage.get('context_window_used_tokens')
    if not isinstance(used, int) or used <= 0:
        token_usage = usage.get('token_usage') or {}
        if isinstance(token_usage, dict):
            input_tokens = token_usage.get('input_tokens')
            if isinstance(input_tokens, int) and input_tokens > 0:
                used = input_tokens + int(token_usage.get('output_tokens') or 0)
    if not isinstance(used, int) or used <= 0:
        return None, 0
    recorded = usage.get('recorded_message_count')
    size = len(getattr(conversation, 'messages', ()))
    return used, recorded if isinstance(recorded, int) and 0 <= recorded < size else size


def _message_tokens(messages) -> int:
    return sum(estimate_message_tokens(m) for m in messages)


def context_usage_tokens(conversation) -> int | None:
    """Provider usage plus a local estimate of messages added since it was recorded."""
    used, recorded = _usage_baseline(conversation)
    if used is None:
        return None
    return used + _message_tokens(getattr(conversation, 'messages', ())[recorded:])


def _t2_overhead(messages, used, recorded, high_water) -> int | None:
    """None means below threshold; otherwise return the calibration for the post-T1 recheck."""
    if used is None:
        return 0 if _message_tokens(messages) >= high_water else None
    tail_tokens = _message_tokens(messages[recorded:])
    current = used + tail_tokens
    if current < high_water:
        return None
    local_tokens = _message_tokens(messages[:recorded]) + tail_tokens
    return max(0, current - local_tokens)


async def _t2_count(messages) -> int:
    if not messages:
        return 0
    return await monitored_to_thread(
        _message_tokens, tuple(messages), caller='focus_context',
        operation='focus.t2.recount', pool=BlockingPool.CPU_RENDER,
    )


def _focus_message_key(message):
    if isinstance(message, AssistantMessage) and any(isinstance(p, ToolUsePart) and p.name in {'focus', 'resolve'}
                                                      for p in message.content):
        return (message.message_id,)
    return ()


def _history_version(messages):
    return (messages.prefix_token, len(messages)) if isinstance(messages, MessageHistory) else tuple(messages)


def _detached_focus_state(state):
    # The frozen records/tuples can be shared; these two JSON mappings cannot.
    return replace(state, shelved_problems=deepcopy(state.shelved_problems),
                   compaction_sources=deepcopy(state.compaction_sources))


def _apply_snapshot(messages, patches, state, allow_last_assistant):
    anchors = {m.message_id for m in messages if isinstance(m, (AgentDefinitionMessage, SystemMessage))}
    return apply(messages, patches, state, anchors, allow_last_assistant=allow_last_assistant)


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
    if isinstance(messages, MessageHistory):
        start = conversation.message_position(boundary) if boundary is not None else -1
        candidates = messages.indexed_values(_focus_message_key).values()
        entries = ((i, messages[i]) for i in candidates if i > start and (boundary is None or start >= 0))
        active = True
    else:
        entries = enumerate(messages)
    for index, message in entries:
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
            raw_title = params.get('title')
            if isinstance(raw_title, str) and raw_title.strip().lower() in ('null', 'none', 'undefined', ''):
                raw_title = None
            title = str(raw_title or (existing.title if existing else ''))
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


def _t2_snapshot_id(messages, state: FocusState, collaboration, target_budget: int) -> str:
    semantic_state = state.to_dict()
    semantic_state.pop('session_version', None)
    semantic_state.pop('t2_no_safe_snapshot_id', None)
    semantic_state.pop('active_t2_conversation_id', None)
    semantic_state.pop('active_t2_until_message_id', None)
    payload = [unit_hash(messages), semantic_state, collaboration, target_budget, PROMPT_VERSION]
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode('utf-8')).hexdigest()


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
                    active_prob = by_id.get(active_pid)
                    active_title = active_prob.title if active_prob is not None else ''
                    return build_tool_error_result(
                        error_code='FOCUS_ALREADY_OPEN',
                        error_message=(
                            f"拦截执行：当前正在推进问题 '{active_pid}'（{active_title}）。"
                            f"如需切换到其他问题或开启前置问题，请先单独调用 "
                            f"resolve(problem_id='{active_pid}', outcome='shelved', conclusion=...) "
                            f"将当前问题段闭合挂起后，再调用 focus。"
                        ),
                    )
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
                    last_conclusion = str(
                        (state.shelved_problems.get(pid) or {}).get('last_conclusion')
                        or p.conclusion
                        or ''
                    ).strip()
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
                    text = f'已设定焦点 {pid}\n上次挂起结论：{last_conclusion}' if last_conclusion else f'已设定焦点 {pid}'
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
                # 设计：resolve 返回轻量确认和 shelved_problems 作为工作记忆，不重复回显结论
                shelved_json = _shelved_pool_summary(new_shelved) if new_shelved else '[]'
                text = (
                    f'{p.problem_id} 已结束（outcome={request.outcome}）。'
                    f'当前挂起未完结问题池：{shelved_json}'
                )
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
            error_message=(
                f"拦截执行：生命周期工具 '{solo_str}' 必须单独调用，"
                f"严禁与其他工具在同一轮回复中并发调用。请单独调用该工具。"
            ),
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
        shelved_json = _shelved_pool_summary(state.shelved_problems) if state.shelved_problems else '[]'
        if open_ids:
            hint = f"当前进行中的问题：{'、'.join(open_ids)}。"
        else:
            hint = (
                '当前没有进行中的问题。请先单独调用 focus(title=..., problem_id=null) 开启新问题，'
                f'或调用 focus(title=null, problem_id=...) 恢复已挂起问题。当前挂起未完结问题池：{shelved_json}。'
            )
        problem = by_id.get(problem_id) if isinstance(problem_id, str) else None
        if problem is None:
            if isinstance(problem_id, str) and re.fullmatch(r'[PAECFR]\d+', problem_id.strip()):
                reason = (
                    f'problem_id={problem_id!r} 不存在（看起来像是 task_orchestration 宏观白板短号，'
                    '宏观节点请填在 node_id 等业务参数中，顶层 problem_id 必须填写当前 focus 焦点 ID）。'
                )
            else:
                reason = f'problem_id={problem_id!r} 不存在。'
        elif problem.state == 'shelved':
            reason = f'problem_id={problem_id!r} 当前处于已挂起(shelved)状态，请先用 focus(problem_id={problem_id!r}) 恢复焦点。'
        elif problem.state != 'open':
            reason = f'problem_id={problem_id!r} 已结束，不能再用于工具调用。'
        elif state.current_problem_id and problem_id != state.current_problem_id and len(open_ids) == 1:
            current_prob = by_id.get(state.current_problem_id)
            current_title = current_prob.title if current_prob is not None else ''
            reason = (
                f"你传入的 problem_id={problem_id!r} 与当前正在聚焦的问题 "
                f"'{state.current_problem_id}'（{current_title}）不一致。"
                f"请传入当前聚焦的 '{state.current_problem_id}'。"
            )
        else:
            return None
        return build_tool_error_result(
            error_code='ValidationError',
            error_message=f"拦截执行：本地工具 '{tool_use.name}' 参数校验不通过，未执行：{reason}{hint}",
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
        msgs = conversation.messages
        tracked = isinstance(msgs, MessageHistory)
        start_idx = (conversation.message_position(focus_msg_id) if tracked else
                     next((i for i, m in enumerate(msgs) if m.message_id == focus_msg_id), -1))
        if start_idx < 0:
            return False
        cached = msgs.bloat_checkpoint if tracked else None
        prior, read_tokens = (cached[1:3] if cached and cached[0] == focus_msg_id else (start_idx, 0))
        for i in range(prior, len(msgs)):
            m = msgs[i]
            if isinstance(m, AssistantMessage):
                read_tokens += sum(_estimate_part_tokens(p) for p in m.content if isinstance(p, HostedToolPart))
            elif isinstance(m, ToolMessage) and i > start_idx and isinstance(msgs[i - 1], AssistantMessage):
                reads = {p.tool_use_id for p in msgs[i - 1].content if isinstance(p, ToolUsePart)
                         and resolve_tool_call_type(p.name, p.input) == 'read'}
                read_tokens += sum(_estimate_part_tokens(r) for r in m.results if r.tool_use_id in reads)

        used, recorded = _usage_baseline(conversation)
        # Current usage may be replaced independently of history; cache only the token suffix.
        base = recorded if used is not None else 0
        token_start, tokens = (cached[1], cached[4]) if cached and cached[3] == base else (base, 0)
        tokens += _message_tokens(msgs[token_start:])
        total_tokens = (used or 0) + tokens
        if tracked:
            msgs.bloat_checkpoint = focus_msg_id, len(msgs), read_tokens, base, tokens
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

    @staticmethod
    def _collect_pending_job_specs(conversation, ctx) -> list[dict[str, Any]]:
        state = FocusState.from_dict(conversation.state.focus_state)
        specs: list[dict[str, Any]] = []
        if state.segments:
            for seg in state.segments:
                if seg.resolve_message_id and seg.compaction in {'none', 'pending', 'running'}:
                    specs.append(
                        {
                            'conversation_id': conversation.id,
                            'problem_id': seg.problem_id,
                            'segment_id': seg.segment_id,
                            'task_id': ctx.metadata['task_id'],
                            'agent_instance_id': ctx.metadata['agent_instance_id'],
                            'scene_id': ctx.metadata.get('scene_id'),
                        }
                    )
        else:
            for p in state.problems:
                if p.state in {'closed', 'shelved'} and p.compaction in {'none', 'pending', 'running'}:
                    specs.append(
                        {
                            'conversation_id': conversation.id,
                            'problem_id': p.problem_id,
                            'segment_id': '',
                            'task_id': ctx.metadata['task_id'],
                            'agent_instance_id': ctx.metadata['agent_instance_id'],
                            'scene_id': ctx.metadata.get('scene_id'),
                        }
                    )
        return specs

    def ensure_jobs(self, conversation, ctx):
        if self.repository is None:
            return
        for spec in self._collect_pending_job_specs(conversation, ctx):
            self.repository.create_job(**spec)

    async def aensure_jobs(self, conversation, ctx):
        if self.repository is None:
            return
        for spec in self._collect_pending_job_specs(conversation, ctx):
            await self.repository.acreate_job(**spec)

    async def on_batch_saved(self, conversation, ctx, *, skip_inner_brain_jobs: bool = False):
        if not skip_inner_brain_jobs:
            await self.aensure_jobs(conversation, ctx)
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
        all_jobs = await self.repository.alist_jobs(conversation.id)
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
        patches = await self.repository.alist_ready_patches(conversation.id)
        if FocusState.from_dict(conversation.state.focus_state) != old_state:
            return  # State advanced during the repository read; retry at the next safe boundary.
        if not patches or all(p.patch_id in state.applied_patches for p in patches):
            result = ApplyResult(conversation.messages, state, list(patches), [])
        else:
            version = _history_version(conversation.messages)
            old_state = _detached_focus_state(old_state)
            state = replace(old_state, problems=state.problems, segments=state.segments)
            result = await monitored_to_thread(
                _apply_snapshot, tuple(conversation.messages), tuple(patches), state, allow_last_assistant,
                operation='focus.t1.apply', caller='focus_context', pool=BlockingPool.CPU_RENDER,
            )
            if (_history_version(conversation.messages) != version or
                    FocusState.from_dict(conversation.state.focus_state) != old_state):
                return  # Leave patches ready: never publish or acknowledge a stale worker result.
        if result.applied or result.failed or result.state != old_state:
            old_messages, old_conversation_state = conversation.messages, deepcopy(conversation.state)
            messages_changed = result.messages is not old_messages
            if messages_changed:
                conversation.messages = result.messages
            conversation.state.focus_state = result.state.to_dict()
            try:
                if messages_changed and self.statistics_refresher is not None:
                    await self.statistics_refresher(conversation)
                await self.conversations.save(conversation)
            except BaseException:
                conversation.messages, conversation.state = old_messages, old_conversation_state
                raise
        await self.repository.amark_applied(result.applied)
        for patch in result.applied:
            if patch.segment_id:
                release_segment_file_modify_cache(conversation.id, patch.segment_id)
        for patch, error in result.failed:
            await self.repository.aupdate_job(patch.job_id, 'failed', error)
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_failed')
        for patch in result.applied:
            await self.publish(ctx, conversation.id, patch.problem_id, result.state.session_version, 'compaction_applied')
        await self.aensure_jobs(conversation, ctx)
        if self.scheduler:
            await self.scheduler.kick()

    async def maybe_run_t2_compaction(
        self,
        conversation,
        ctx,
        *,
        resolved_model,
        high_water_tokens: int = DEFAULT_T2_HIGH_WATER_TOKENS,
        target_budget_tokens: int | None = None,
        cancellation_checker=None,
    ) -> bool:
        """T2 水位以最近一次 LLM 请求返回的真实 usage 判定（与前端上下文窗口显示一致）。

        启动前优先检查是否存在未完结的持久化 T2 会话断点（active_t2_conversation_id）：
        存在即按范围锚点（active_t2_until_message_id）无缝恢复续压，并将重启后新增消息保留在尾部；
        否则按高水位判定并先等在途 T1 落地，验收通过后原子替换主会话前缀并清理临时 T2 会话。
        """
        if target_budget_tokens is None:
            target_budget_tokens = min(
                DEFAULT_T2_TARGET_BUDGET_TOKENS,
                max(1, int(high_water_tokens * 0.5)),
            )
        pending_check = getattr(self.conversations, 'has_pending_tool_results', None)
        if pending_check and await pending_check(conversation.id):
            return False

        entry_state = _detached_focus_state(FocusState.from_dict(conversation.state.focus_state))
        resuming_t2_id: str | None = None
        until_message_id: str | None = None
        prefix_messages = list(conversation.messages)
        new_tail: list[Any] = []
        t2_pointer_persisted = False

        if entry_state.active_t2_conversation_id:
            can_read_repo = (
                self.conversations is not None
                and hasattr(self.conversations, 'get')
                and hasattr(self.conversations, 'save')
            )
            anchor_id = entry_state.active_t2_until_message_id
            anchor_idx = (
                conversation.message_position(anchor_id)
                if anchor_id and hasattr(conversation, 'message_position')
                else next((i for i, m in enumerate(conversation.messages) if m.message_id == anchor_id), -1)
                if anchor_id
                else -1
            )
            valid_resume = False
            if can_read_repo and anchor_idx >= 0:
                try:
                    await self.conversations.get(entry_state.active_t2_conversation_id)
                    valid_resume = True
                except Exception:
                    valid_resume = False
            if valid_resume:
                resuming_t2_id = entry_state.active_t2_conversation_id
                until_message_id = anchor_id
                prefix_messages = list(conversation.messages[: anchor_idx + 1])
                new_tail = list(conversation.messages[anchor_idx + 1 :])
                t2_pointer_persisted = True
            else:
                # 断点会话已丢失或范围锚点失效：清理无效指针并回退到正常水位判定
                cleaned_state = replace(
                    entry_state,
                    active_t2_conversation_id=None,
                    active_t2_until_message_id=None,
                )
                conversation.state.focus_state = cleaned_state.to_dict()
                if self.conversations is not None and hasattr(self.conversations, 'save'):
                    await self.conversations.save(conversation)
                entry_state = cleaned_state

        overhead = 0
        if resuming_t2_id is None:
            await self.apply_ready_patches(conversation, ctx, allow_last_assistant=True)
            used, recorded = _usage_baseline(conversation)
            if used is not None and recorded == len(conversation.messages) and used < high_water_tokens:
                return False
            overhead = await monitored_to_thread(
                _t2_overhead, tuple(conversation.messages), used, recorded, high_water_tokens,
                caller='focus_context', operation='focus.t2.watermark', pool=BlockingPool.CPU_RENDER,
            )
            if overhead is None:
                return False

            # Wait for all pending/running T1 jobs of this conversation to complete and apply them first
            await self.aensure_jobs(conversation, ctx)
            if self.scheduler is not None:
                await self.scheduler.kick()
                if hasattr(self.scheduler, 'wait_for_conversation_jobs'):
                    await self.scheduler.wait_for_conversation_jobs(conversation.id)
            await self.apply_ready_patches(conversation, ctx, allow_last_assistant=True)

            # T1 落地后复核：usage 已过期（反映压缩前上下文），用「本地消息估算 + 已校准开销」投影当前水位
            projected_tokens = await _t2_count(conversation.messages) + overhead
            if projected_tokens < high_water_tokens:
                return True
            prefix_messages = list(conversation.messages)
            new_tail = []
            until_message_id = prefix_messages[-1].message_id if prefix_messages else None
        else:
            used, recorded = _usage_baseline(conversation)
            if used is not None:
                local_all = await _t2_count(conversation.messages)
                tail_est = await _t2_count(conversation.messages[recorded:])
                overhead = max(0, (used + tail_est) - local_all)

        if self.t2_runner is None:
            return False

        current_state = _detached_focus_state(FocusState.from_dict(conversation.state.focus_state))
        version = _history_version(conversation.messages)

        def _strip_t2_pointers(st: FocusState) -> FocusState:
            return replace(st, active_t2_conversation_id=None, active_t2_until_message_id=None)

        baseline_semantic = _strip_t2_pointers(current_state)

        def still_current():
            if _history_version(conversation.messages) != version:
                return False
            live_state = FocusState.from_dict(conversation.state.focus_state)
            return _strip_t2_pointers(live_state) == baseline_semantic

        instance_id = ctx.metadata.get('agent_instance_id')
        reader = getattr(self.t2_runner, 'acollaboration_snapshot', None)
        if callable(reader):
            collaboration = await reader(instance_id)
        else:
            reader = getattr(self.t2_runner, 'collaboration_snapshot', None)
            collaboration = (await monitored_to_thread(reader, instance_id, operation='focus.t2.collaboration',
                                                       caller='focus_context', pool=BlockingPool.DB_CORE)
                             if callable(reader) else {})

        if resuming_t2_id is None:
            signature = await monitored_to_thread(
                _t2_snapshot_id, tuple(conversation.messages), current_state, collaboration, target_budget_tokens,
                operation='focus.t2.signature', caller='focus_context', pool=BlockingPool.CPU_RENDER,
            )
            if not still_current():
                return False
            if current_state.t2_no_safe_snapshot_id == signature:
                return False

        await self.publish(
            ctx,
            conversation.id,
            current_state.current_problem_id or 't2_global',
            current_state.session_version,
            'compaction_started',
        )

        async def _persist_t2_pointer(t2_conv_id: str) -> None:
            nonlocal t2_pointer_persisted
            if self.conversations is None or not hasattr(self.conversations, 'save'):
                return
            live = FocusState.from_dict(conversation.state.focus_state)
            conversation.state.focus_state = replace(
                live,
                active_t2_conversation_id=t2_conv_id,
                active_t2_until_message_id=until_message_id,
            ).to_dict()
            await self.conversations.save(conversation)
            t2_pointer_persisted = True

        scope_conv = Conversation(
            id=conversation.id,
            general_system_prompt_template_id=getattr(conversation, 'general_system_prompt_template_id', 'runtime.general'),
            tool_ids=tuple(getattr(conversation, 'tool_ids', ()) or ()),
            messages=prefix_messages,
            provider_state=deepcopy(getattr(conversation, 'provider_state', {}) or {}),
        )
        scope_conv.state.focus_state = current_state.to_dict()

        run_kwargs: dict[str, Any] = {
            'resolved_model': resolved_model,
            'target_budget_tokens': target_budget_tokens,
            'high_water_tokens': high_water_tokens,
            'task_id': ctx.metadata.get('task_id'),
            'agent_instance_id': ctx.metadata.get('agent_instance_id'),
            'communication_context': ctx,
            'resume_t2_conversation_id': resuming_t2_id,
            'until_message_id': until_message_id,
            'tail_messages_after_anchor': tuple(new_tail),
            'fallback_overhead_tokens': overhead,
            'cancellation_checker': cancellation_checker,
            'on_t2_conversation_created': _persist_t2_pointer,
        }
        try:
            sig = inspect.signature(self.t2_runner.run)
            accepts_var_kw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
            if not accepts_var_kw:
                run_kwargs = {k: v for k, v in run_kwargs.items() if k in sig.parameters}
        except (TypeError, ValueError):
            pass

        try:
            run_target = conversation if resuming_t2_id is None and not new_tail and not t2_pointer_persisted and isinstance(self.t2_runner, object) and 'resume_t2_conversation_id' not in run_kwargs else scope_conv
            with observe_stage(ResourceStage.AGENT_COMPACTION_T2):
                compressed_prefix, new_state, summary = await self.t2_runner.run(
                    run_target,
                    **run_kwargs,
                )
        except LlmRequestCancelled:
            raise
        except Exception:
            await self.publish(
                ctx,
                conversation.id,
                current_state.current_problem_id or 't2_global',
                current_state.session_version,
                'compaction_failed',
            )
            raise

        final_messages = [*compressed_prefix, *new_tail]
        if new_tail:
            merged_conv = Conversation(
                id=conversation.id,
                general_system_prompt_template_id=getattr(conversation, 'general_system_prompt_template_id', 'runtime.general'),
                tool_ids=tuple(getattr(conversation, 'tool_ids', ()) or ()),
                messages=final_messages,
            )
            merged_conv.state.focus_state = new_state.to_dict()
            new_state = reconcile_state(merged_conv)

        no_safe_id = (
            await monitored_to_thread(
                _t2_snapshot_id, tuple(final_messages), new_state, collaboration, target_budget_tokens,
                operation='focus.t2.signature', caller='focus_context', pool=BlockingPool.CPU_RENDER,
            )
            if summary.get('completion_reason') == 'no_safe_candidates' and summary.get('review_completed')
            else None
        )
        new_state = replace(
            new_state,
            t2_no_safe_snapshot_id=no_safe_id,
            active_t2_conversation_id=None,
            active_t2_until_message_id=None,
        )
        if not still_current():
            return False

        messages_changed = final_messages != conversation.messages
        state_changed = new_state != _strip_t2_pointers(current_state) or t2_pointer_persisted
        t2_conv_id = summary.get('t2_conversation_id') or resuming_t2_id

        if messages_changed or state_changed:
            # 在发布新消息/状态前完成估算：优先采用线上计数 API 测得的真实 Token，未提供时再跑本地估算
            real_input_tokens = summary.get('real_input_tokens')
            if isinstance(real_input_tokens, int) and real_input_tokens > 0:
                projected_used = real_input_tokens
            else:
                projected_used = await _t2_count(final_messages) + overhead
            if not still_current():
                return False
            old_messages, old_conversation_state = conversation.messages, deepcopy(conversation.state)
            updated_state = replace(new_state, session_version=new_state.session_version + 1)
            conversation.messages = final_messages
            conversation.state.focus_state = updated_state.to_dict()
            # 新 usage 与压缩后的消息集匹配，避免重试时重复触发。
            previous_usage = old_conversation_state.last_context_usage or {}
            conversation.state.last_context_usage = {
                'token_usage': {'total_tokens': int(projected_used)},
                'context_window_used_tokens': int(projected_used),
                'context_window_max': previous_usage.get('context_window_max'),
                'provider_id': previous_usage.get('provider_id'),
                'binding_id': previous_usage.get('binding_id'),
                'model_id': previous_usage.get('model_id'),
                'model_alias': previous_usage.get('model_alias'),
                'recorded_message_count': len(final_messages),
            }
            try:
                if self.statistics_refresher is not None:
                    await self.statistics_refresher(conversation)
                await self.conversations.save(conversation)
            except BaseException:
                conversation.messages, conversation.state = old_messages, old_conversation_state
                raise
            reconcile_file_modify_cache_after_t2(conversation.id, final_messages)
            if t2_conv_id and self.conversations is not None and hasattr(self.conversations, 'delete'):
                try:
                    await self.conversations.delete(t2_conv_id)
                except Exception:
                    logger.warning('清理临时 T2 会话失败: t2_conversation_id=%s', t2_conv_id, exc_info=True)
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
        jobs = {j.problem_id: j for j in await self.repository.alist_jobs(conversation_id)} if self.repository else {}
        items = []
        for p in state.problems:
            item = asdict(p)
            for key in ('focus_message_id', 'resolve_message_id'):
                item.pop(key, None)
            resolved_segments = [
                segment
                for segment in state.segments
                if segment.problem_id == p.problem_id and segment.resolve_message_id and segment.conclusion
            ]
            item['conclusion_history'] = [
                {
                    'segment_id': segment.segment_id,
                    'outcome': segment.outcome,
                    'conclusion': segment.conclusion,
                }
                for segment in reversed(resolved_segments[:-1])
            ]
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
