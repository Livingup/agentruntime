"""T2 (context_compactor) global context compaction staging editor and runner."""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
import json
import logging
import re
import time
import uuid
from typing import Any

from .inner_brain_binding import current_t2_compactor_editor
from .inner_brain_prompt import render_prompt_template, select_context_compactor_prompt
from .inner_brain_tools import (
    COMPACTION_HELPER_TOOL_NAMES,
    FinishCompactionRequest,
    T2_HELPER_TOOL_NAMES,
)
from .models import FocusState, Problem, ProblemSegment
from .protocol_check import check_messages
from .t2_protection import T2Protection, build_t2_protection
from .retention_policy import (
    apply_unified_assistant_message_rule_to_message,
    get_part_call_id,
    is_communication_or_topology_call,
    is_lacp_send_message_call,
)
from .unit_slicer import arguments, output_text, unit_hash
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    call_runtime_gateway_async,
)
from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_part_tokens,
    estimate_message_tokens,
)
from agent_runtime.conversation_message.message.message_codec import (
    message_from_dict,
    message_to_dict,
)
from agent_runtime.conversation_message.message.projection import supports_developer
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    AudioPart,
    CompactionMessage,
    Conversation,
    HostedToolPart,
    ImagePart,
    LocalAgentMessage,
    Message,
    PdfPart,
    RemoteAgentMessage,
    SystemMessage,
    TextPart,
    ThinkingPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
    VideoPart,
    message_parts,
    replace_message,
)
from agent_runtime.conversation_message.message.tool_result_output import (
    normalize_tool_result_output,
)
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext
from agent_runtime.llm_client.llm_protocol_clients import LlmRequestCancelled
from agent_runtime.llm_client.llm_request_models import (
    LlmPromptRequest,
    LlmTokenCountRequest,
)
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
from agent_runtime.prompt_template.runtime_templates import (
    GENERAL_TEMPLATE_ID as DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
)
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

_MEDIA_PART_TYPES = (ImagePart, PdfPart, AudioPart, VideoPart)

logger = logging.getLogger(__name__)

# 前端 LLM TimeLine 依据该 purpose 将 T2 压缩轮次渲染为独立的压缩样式块。
T2_LLM_PURPOSE = 't2_context_compaction'
T2_MAX_REQUEST_ROUNDS = 50
T2_MAX_FINISH_REJECTS = 2
_ANTI_NOOP_MIN_SOURCE_TOKENS = 16


def _non_media_message_tokens(message: Message) -> int:
    total = estimate_message_tokens(message)
    media = 0
    for part in message_parts(message):
        if isinstance(part, _MEDIA_PART_TYPES):
            media += _estimate_part_tokens(part)
        elif isinstance(part, ToolResultPart):
            for item in part.output:
                if isinstance(item, _MEDIA_PART_TYPES):
                    media += _estimate_part_tokens(item)
    return max(0, total - media)


def _text_token_estimate(text: str) -> int:
    if not text:
        return 0
    return _estimate_part_tokens(TextPart(text=text))


def _preview_text(value: Any, limit: int = 2000) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    return text if len(text) <= limit else f'{text[:limit]}…'
_FOCUS_RE = re.compile(r'已设定焦点 (\S+)')
_AGENT_ID_RE = re.compile(r'"agent_id"\s*:\s*"([^"]+)"|agent_id[=\s:]+([A-Za-z0-9_-]+)')
_T1_HEADER_RE = re.compile(r'problem_id=([^\s|\]]+)')
_COMM_SUMMARY_PEER_RE = re.compile(r'\[通信记录摘要\s*\|[^|\]]*\|\s*对象=([^\s|\]]+)\]')


@dataclass
class _OpReject:
    reason: str
    offending_ids: list[dict[str, str]] | None = None
    detail: str | None = None


@dataclass
class _CallLocation:
    call_id: str
    tool_use_id: str | None
    is_hosted: bool
    tool_name: str
    params: dict[str, Any]
    assistant_index: int
    assistant_message_id: str
    tool_message_index: int | None
    problem_id: str | None
    segment_id: str | None
    in_inherited_prefix: bool
    in_active_segment: bool


@dataclass
class _MessageOwnership:
    message_id: str
    index: int
    problem_id: str | None
    segment_id: str | None
    in_inherited_prefix: bool
    in_active_segment: bool
    is_boundary: bool


def _media_resource_id(item: Any) -> str | None:
    if isinstance(item, _MEDIA_PART_TYPES):
        return getattr(item, 'resource_id', None)
    return None


def _extract_media_parts(parts: Sequence[Any]) -> list[Any]:
    """保留全部媒体块并按 resource_id 去重；replace 默认原样保留全部附件，不增加资源选择参数。"""
    found = []
    seen: set[str] = set()
    for item in parts:
        rid = _media_resource_id(item)
        if rid and rid not in seen:
            found.append(deepcopy(item))
            seen.add(rid)
    return found


def _extract_subagent_id_from_create(params: dict[str, Any], result_part: ToolResultPart | None) -> str | None:
    if result_part is not None and not result_part.is_error:
        text = output_text(result_part.output) or ''
        try:
            data = json.loads(text)
            if isinstance(data, dict):
                aid = data.get('agent_instance_id') or data.get('agent_id') or data.get('subagent_id') or data.get('id')
                if isinstance(aid, str) and aid.strip():
                    return aid.strip()
        except Exception:
            pass
        match = _AGENT_ID_RE.search(text)
        if match:
            return (match.group(1) or match.group(2) or '').strip() or None
    if isinstance(params.get('agent_instance_id'), str) and params['agent_instance_id'].strip():
        return params['agent_instance_id'].strip()
    if isinstance(params.get('agent_id'), str) and params['agent_id'].strip():
        return params['agent_id'].strip()
    return None


class T2StagingEditor:
    """In-memory transactional staging editor for T2 context_compactor."""

    def __init__(
        self,
        conversation: Conversation,
        *,
        target_budget_tokens: int = 180_000,
        high_water_tokens: int = 350_000,
        job_id: str | None = None,
        collaboration_context: dict[str, Any] | None = None,
        require_review: bool = False,
        finish_reject_count: int = 0,
        protection_override: T2Protection | None = None,
        initial_tokens_override: int | None = None,
        rounds: int = 0,
        revision: int = 0,
        calibration_fixed_tokens: int = 0,
        calibration_message_scale: float = 1.0,
    ) -> None:
        self.conversation_id = conversation.id
        self.job_id = job_id or ('t2_' + uuid.uuid4().hex)
        self.target_budget_tokens = max(1, int(target_budget_tokens))
        self.high_water_tokens = max(1, int(high_water_tokens))
        self.calibration_fixed_tokens = max(0, int(calibration_fixed_tokens))
        self.calibration_message_scale = max(0.01, float(calibration_message_scale))
        self.staging_messages: list[Message] = deepcopy(list(conversation.messages))
        self._protected_agent_definitions = tuple(
            m for m in self.staging_messages if isinstance(m, AgentDefinitionMessage)
        )
        self.state: FocusState = FocusState.from_dict(deepcopy(conversation.state.focus_state))
        self.collaboration_context = deepcopy(collaboration_context or {})
        self.live_agent_ids = {
            str(item['instance_id']) for item in self.collaboration_context.get('unreleased_agents', ())
        }
        if protection_override is not None:
            self.protection = protection_override
        else:
            relationship_ids: list[str] = []
            results = {r.tool_use_id: r for m in self.staging_messages if isinstance(m, ToolMessage) for r in m.results}
            for message in self.staging_messages:
                if not isinstance(message, AssistantMessage):
                    continue
                for part in message.content:
                    if isinstance(part, ToolUsePart) and part.name == 'create_subagent':
                        aid = _extract_subagent_id_from_create(arguments(part.input), results.get(part.tool_use_id))
                        if aid in self.live_agent_ids:
                            relationship_ids.append(message.message_id)
            self.protection = build_t2_protection(
                self.staging_messages, self.state, relationship_message_ids=relationship_ids,
            )
        self.require_review = require_review
        self.finish_reject_count = max(0, int(finish_reject_count))
        self.finish_summary: dict[str, Any] | None = None
        self.initial_tokens: int = (
            int(initial_tokens_override)
            if initial_tokens_override is not None
            else self._estimate_tokens(self.staging_messages)
        )
        self.finished: bool = False
        self.rounds: int = max(0, int(rounds))
        self.revision: int = max(0, int(revision))

    def export_checkpoint(self, *, source_conversation_id: str, until_message_id: str | None) -> dict[str, Any]:
        return {
            't2_job_id': self.job_id,
            'source_conversation_id': source_conversation_id,
            'until_message_id': until_message_id,
            'high_water_tokens': self.high_water_tokens,
            'target_tokens': self.target_budget_tokens,
            'initial_tokens': self.initial_tokens,
            'calibration_fixed_tokens': self.calibration_fixed_tokens,
            'calibration_message_scale': self.calibration_message_scale,
            'rounds_used': self.rounds,
            'revision': self.revision,
            'finish_reject_count': self.finish_reject_count,
            'staging_focus_state': self.state.to_dict(),
            'staging_messages': [message_to_dict(m) for m in self.staging_messages],
            'protection': self.protection.to_checkpoint_dict(),
        }

    @classmethod
    def from_checkpoint(
        cls,
        checkpoint: dict[str, Any],
        *,
        collaboration_context: dict[str, Any] | None = None,
        require_review: bool = True,
    ) -> T2StagingEditor:
        source_cid = str(checkpoint.get('source_conversation_id') or 'conv_resumed')
        staging_msgs = [message_from_dict(item) for item in (checkpoint.get('staging_messages') or ())]
        temp_conv = Conversation(
            id=source_cid,
            general_system_prompt_template_id='runtime.general',
            messages=staging_msgs,
        )
        temp_conv.state.focus_state = deepcopy(checkpoint.get('staging_focus_state') or {})
        protection = T2Protection.from_checkpoint_dict(checkpoint.get('protection') or {})
        return cls(
            temp_conv,
            target_budget_tokens=int(checkpoint.get('target_tokens', 180_000)),
            high_water_tokens=int(checkpoint.get('high_water_tokens', 350_000)),
            job_id=checkpoint.get('t2_job_id'),
            collaboration_context=collaboration_context,
            require_review=require_review,
            finish_reject_count=int(checkpoint.get('finish_reject_count', 0)),
            protection_override=protection,
            initial_tokens_override=int(checkpoint.get('initial_tokens', 0)),
            rounds=int(checkpoint.get('rounds_used', 0)),
            revision=int(checkpoint.get('revision', 0)),
            calibration_fixed_tokens=int(checkpoint.get('calibration_fixed_tokens', 0)),
            calibration_message_scale=float(checkpoint.get('calibration_message_scale', 1.0)),
        )

    @staticmethod
    def _estimate_tokens(messages: Sequence[Message]) -> int:
        return sum(estimate_message_tokens(m) for m in messages)

    def current_tokens(self) -> int:
        return self._estimate_tokens(self.staging_messages)

    def estimated_total_tokens(self, local_msg_tokens: int | None = None) -> int:
        base = self.current_tokens() if local_msg_tokens is None else int(local_msg_tokens)
        return max(0, int(self.calibration_fixed_tokens) + round(base * float(self.calibration_message_scale)))

    def _staging_errors(self) -> list[str]:
        errors = list(check_messages(self.staging_messages))
        current_definitions = tuple(
            m for m in self.staging_messages if isinstance(m, AgentDefinitionMessage)
        )
        if current_definitions != self._protected_agent_definitions:
            errors.append('agent definition messages are immutable')
        errors.extend(self.protection.errors(self.staging_messages))
        return errors

    def _call_is_protected(self, loc: _CallLocation) -> bool:
        if loc.assistant_message_id in self.protection.reasons:
            return True
        return (
            loc.tool_message_index is not None
            and self.staging_messages[loc.tool_message_index].message_id in self.protection.reasons
        )

    def _boundary_index(self) -> int:
        boundary_id = self.state.inherited_until_message_id
        if not boundary_id:
            return -1
        return next(
            (i for i, m in enumerate(self.staging_messages) if m.message_id == boundary_id),
            -1,
        )

    def _all_media_resource_ids(self) -> set[str]:
        ids: set[str] = set()
        for m in self.staging_messages:
            for part in message_parts(m):
                rid = _media_resource_id(part)
                if rid:
                    ids.add(rid)
                elif isinstance(part, ToolResultPart):
                    for item in part.output:
                        item_rid = _media_resource_id(item)
                        if item_rid:
                            ids.add(item_rid)
        return ids

    def _remove_compaction_sources(self, message_ids) -> None:
        removed = set(message_ids)
        if not removed:
            return
        sources = {
            key: value for key, value in self.state.compaction_sources.items()
            if key not in removed
        }
        if len(sources) != len(self.state.compaction_sources):
            self.state = replace(self.state, compaction_sources=sources)

    def _prune_removed_segments(self, removed_segment_ids: set[str] | None = None) -> None:
        """同步移除已无 focus/resolve 消息保留的闭合分段记录（始终完整保留 state.problems 与 shelved_problems）。"""
        present_ids = {m.message_id for m in self.staging_messages}
        explicit_removed = set(removed_segment_ids or ())
        kept: list[ProblemSegment] = []
        changed = False
        for seg in self.state.segments:
            if seg.resolve_message_id is None:
                kept.append(seg)
                continue
            if seg.segment_id in explicit_removed:
                changed = True
                continue
            focus_gone = bool(seg.focus_message_id) and seg.focus_message_id not in present_ids
            resolve_gone = bool(seg.resolve_message_id) and seg.resolve_message_id not in present_ids
            if focus_gone and resolve_gone:
                changed = True
                continue
            kept.append(seg)
        if changed:
            self.state = replace(self.state, segments=tuple(kept))

    def _build_index(self) -> tuple[
        dict[str, _CallLocation],
        dict[str, _MessageOwnership],
        dict[str, Problem],
        dict[str, list[tuple[str | None, str | None]]],
    ]:
        """Scan staging_messages to map every call_id and message_id to its ownership."""
        boundary_idx = self._boundary_index()
        problems_by_id: dict[str, Problem] = {p.problem_id: p for p in self.state.problems}
        segments_by_focus: dict[str, ProblemSegment] = {
            s.focus_message_id: s for s in self.state.segments if s.focus_message_id
        }
        segments_by_resolve: dict[str, ProblemSegment] = {
            s.resolve_message_id: s for s in self.state.segments if s.resolve_message_id
        }
        focus_by_msg: dict[str, str] = {
            p.focus_message_id: p.problem_id for p in self.state.problems if p.focus_message_id
        }
        for s in self.state.segments:
            if s.focus_message_id:
                focus_by_msg[s.focus_message_id] = s.problem_id

        active_problem_id: str | None = self.state.current_problem_id
        if active_problem_id is None:
            open_probs = [p.problem_id for p in self.state.problems if p.state == 'open']
            if len(open_probs) == 1:
                active_problem_id = open_probs[0]

        call_locations: dict[str, _CallLocation] = {}
        msg_ownership: dict[str, _MessageOwnership] = {}
        # segment_key -> list of (focus_call_id, resolve_call_id)
        segment_focus_resolve_pairs: dict[str, list[tuple[str | None, str | None]]] = {}

        current_open_problem: str | None = None
        current_open_segment: str | None = None
        active_focus_call_id: str | None = None

        i = 0
        n = len(self.staging_messages)
        while i < n:
            msg = self.staging_messages[i]
            in_inherited = boundary_idx >= 0 and i <= boundary_idx
            is_boundary = boundary_idx >= 0 and i == boundary_idx

            if in_inherited:
                msg_ownership[msg.message_id] = _MessageOwnership(
                    message_id=msg.message_id,
                    index=i,
                    problem_id=None,
                    segment_id=None,
                    in_inherited_prefix=True,
                    in_active_segment=False,
                    is_boundary=is_boundary,
                )
                if isinstance(msg, AssistantMessage):
                    tool_idx = i + 1 if i + 1 < n and isinstance(self.staging_messages[i + 1], ToolMessage) else None
                    for part in msg.content:
                        if isinstance(part, ToolUsePart):
                            cid = get_part_call_id(part)
                            call_locations[cid] = _CallLocation(
                                call_id=cid,
                                tool_use_id=part.tool_use_id,
                                is_hosted=False,
                                tool_name=part.name,
                                params=arguments(part.input),
                                assistant_index=i,
                                assistant_message_id=msg.message_id,
                                tool_message_index=tool_idx,
                                problem_id=None,
                                segment_id=None,
                                in_inherited_prefix=True,
                                in_active_segment=False,
                            )
                        elif isinstance(part, HostedToolPart):
                            cid = get_part_call_id(part)
                            call_locations[cid] = _CallLocation(
                                call_id=cid,
                                tool_use_id=None,
                                is_hosted=True,
                                tool_name=getattr(part, 'name', '') or getattr(part, 'tool_name', ''),
                                params={},
                                assistant_index=i,
                                assistant_message_id=msg.message_id,
                                tool_message_index=None,
                                problem_id=None,
                                segment_id=None,
                                in_inherited_prefix=True,
                                in_active_segment=False,
                            )
                i += 1
                continue

            if isinstance(msg, AssistantMessage):
                tool_idx = (
                    i + 1
                    if i + 1 < n and isinstance(self.staging_messages[i + 1], ToolMessage)
                    else None
                )
                tool_msg = self.staging_messages[tool_idx] if tool_idx is not None else None
                result_map = (
                    {r.tool_use_id: r for r in tool_msg.results if isinstance(r, ToolResultPart)}
                    if isinstance(tool_msg, ToolMessage)
                    else {}
                )

                round_pid = current_open_problem
                round_seg_id = current_open_segment
                resolved_at_end_of_round = False

                for part in msg.content:
                    if isinstance(part, ToolUsePart):
                        params = arguments(part.input)
                        cid = get_part_call_id(part)
                        res_part = result_map.get(part.tool_use_id)
                        succeeded = res_part is not None and not res_part.is_error
                        if part.name == 'focus' and succeeded:
                            pid = focus_by_msg.get(msg.message_id) or params.get('problem_id')
                            if not pid and res_part is not None:
                                m = _FOCUS_RE.match(output_text(res_part.output) or '')
                                if m:
                                    pid = m.group(1)
                            if pid:
                                current_open_problem = pid
                                seg_obj = segments_by_focus.get(msg.message_id)
                                current_open_segment = (
                                    seg_obj.segment_id if seg_obj is not None else f'seg_{msg.message_id}'
                                )
                                round_pid = current_open_problem
                                round_seg_id = current_open_segment
                                active_focus_call_id = cid
                        elif part.name == 'resolve' and succeeded:
                            pid = params.get('problem_id') or current_open_problem
                            seg_obj = segments_by_resolve.get(msg.message_id)
                            seg_key = (
                                seg_obj.segment_id
                                if seg_obj is not None
                                else (current_open_segment or f'seg_{pid}')
                            )
                            round_pid = pid
                            round_seg_id = seg_key
                            segment_focus_resolve_pairs.setdefault(pid or '', []).append(
                                (active_focus_call_id, cid)
                            )
                            resolved_at_end_of_round = True
                        else:
                            pid = params.get('problem_id') or current_open_problem
                            if pid and round_pid is None:
                                round_pid = pid
                            if round_seg_id is None and current_open_segment:
                                round_seg_id = current_open_segment

                        in_active = self._is_segment_active(round_pid, round_seg_id, active_problem_id)
                        call_locations[cid] = _CallLocation(
                            call_id=cid,
                            tool_use_id=part.tool_use_id,
                            is_hosted=False,
                            tool_name=part.name,
                            params=params,
                            assistant_index=i,
                            assistant_message_id=msg.message_id,
                            tool_message_index=tool_idx,
                            problem_id=round_pid,
                            segment_id=round_seg_id,
                            in_inherited_prefix=False,
                            in_active_segment=in_active,
                        )
                    elif isinstance(part, HostedToolPart):
                        cid = get_part_call_id(part)
                        in_active = self._is_segment_active(round_pid, round_seg_id, active_problem_id)
                        call_locations[cid] = _CallLocation(
                            call_id=cid,
                            tool_use_id=None,
                            is_hosted=True,
                            tool_name=getattr(part, 'name', '') or getattr(part, 'tool_name', ''),
                            params={},
                            assistant_index=i,
                            assistant_message_id=msg.message_id,
                            tool_message_index=None,
                            problem_id=round_pid,
                            segment_id=round_seg_id,
                            in_inherited_prefix=False,
                            in_active_segment=in_active,
                        )

                in_active = self._is_segment_active(round_pid, round_seg_id, active_problem_id)
                msg_ownership[msg.message_id] = _MessageOwnership(
                    message_id=msg.message_id,
                    index=i,
                    problem_id=round_pid,
                    segment_id=round_seg_id,
                    in_inherited_prefix=False,
                    in_active_segment=in_active,
                    is_boundary=False,
                )
                if tool_msg is not None:
                    msg_ownership[tool_msg.message_id] = _MessageOwnership(
                        message_id=tool_msg.message_id,
                        index=tool_idx,
                        problem_id=round_pid,
                        segment_id=round_seg_id,
                        in_inherited_prefix=False,
                        in_active_segment=in_active,
                        is_boundary=False,
                    )
                if resolved_at_end_of_round:
                    current_open_problem = None
                    current_open_segment = None
                    active_focus_call_id = None
                i += 2 if tool_msg is not None else 1
                continue

            # Non-assistant message (CompactionMessage, SystemMessage, UserMessage, LocalAgentMessage, RemoteAgentMessage)
            pid = current_open_problem
            seg_id = current_open_segment
            if isinstance(msg, CompactionMessage):
                src = self.state.compaction_sources.get(msg.message_id)
                if isinstance(src, dict):
                    pid = src.get('problem_id') or pid
                    seg_id = src.get('segment_id') or seg_id
                else:
                    text = output_text(msg.content) or ''
                    m = _T1_HEADER_RE.search(text)
                    if m:
                        pid = m.group(1)
            in_active = self._is_segment_active(pid, seg_id, active_problem_id)
            msg_ownership[msg.message_id] = _MessageOwnership(
                message_id=msg.message_id,
                index=i,
                problem_id=pid,
                segment_id=seg_id,
                in_inherited_prefix=False,
                in_active_segment=in_active,
                is_boundary=False,
            )
            i += 1

        return call_locations, msg_ownership, problems_by_id, segment_focus_resolve_pairs

    def _is_segment_active(
        self,
        problem_id: str | None,
        segment_id: str | None,
        active_problem_id: str | None,
    ) -> bool:
        if not problem_id:
            return False
        if segment_id:
            seg = next((s for s in self.state.segments if s.segment_id == segment_id), None)
            if seg is not None:
                return seg.resolve_message_id is None
        if active_problem_id and problem_id == active_problem_id:
            prob = next((p for p in self.state.problems if p.problem_id == problem_id), None)
            if prob is not None and prob.state == 'open':
                return True
        return False

    def _is_problem_terminal(self, problem_id: str | None, problems_by_id: dict[str, Problem]) -> bool:
        if not problem_id or problem_id not in problems_by_id:
            return False
        p = problems_by_id[problem_id]
        return p.state == 'closed' and p.outcome in {'solved', 'unsolvable', 'obsolete'}

    def _delete_call_ids_from_messages(
        self,
        call_ids_to_delete: set[str],
        call_locations: dict[str, _CallLocation],
    ) -> dict[str, Any]:
        """删除所选调用及配对结果，返回 deleted_call_ids / deleted_message_ids / message_id_map。"""
        if not call_ids_to_delete:
            return {'deleted_call_ids': [], 'deleted_message_ids': [], 'message_id_map': {}}
        deleted_tool_use_ids: set[str] = set()
        deleted_hosted_call_ids: set[str] = set()
        affected_assistant_ids: set[str] = set()
        deleted_call_ids: list[str] = []
        message_id_map: dict[str, str] = {}
        deleted_message_ids: list[str] = []

        for cid in call_ids_to_delete:
            loc = call_locations.get(cid)
            if loc is None:
                continue
            deleted_call_ids.append(cid)
            affected_assistant_ids.add(loc.assistant_message_id)
            if loc.is_hosted:
                deleted_hosted_call_ids.add(cid)
            elif loc.tool_use_id:
                deleted_tool_use_ids.add(loc.tool_use_id)

        new_messages: list[Message] = []
        i = 0
        n = len(self.staging_messages)
        while i < n:
            msg = self.staging_messages[i]
            if isinstance(msg, AssistantMessage) and msg.message_id in affected_assistant_ids:
                has_tool_msg = i + 1 < n and isinstance(self.staging_messages[i + 1], ToolMessage)
                tool_msg = self.staging_messages[i + 1] if has_tool_msg else None
                new_asst = apply_unified_assistant_message_rule_to_message(
                    msg,
                    deleted_tool_use_ids=deleted_tool_use_ids,
                    deleted_hosted_call_ids=deleted_hosted_call_ids,
                )
                if new_asst is not None:
                    if new_asst != msg:
                        new_asst = self._reid_message(new_asst)
                        message_id_map[msg.message_id] = new_asst.message_id
                    new_messages.append(new_asst)
                    if isinstance(tool_msg, ToolMessage):
                        rem_results = tuple(
                            r for r in tool_msg.results if r.tool_use_id not in deleted_tool_use_ids
                        )
                        if rem_results:
                            if rem_results != tool_msg.results:
                                new_tool = self._reid_message(replace(tool_msg, results=rem_results))
                                message_id_map[tool_msg.message_id] = new_tool.message_id
                                new_messages.append(new_tool)
                            else:
                                new_messages.append(tool_msg)
                        else:
                            deleted_message_ids.append(tool_msg.message_id)
                else:
                    deleted_message_ids.append(msg.message_id)
                    if isinstance(tool_msg, ToolMessage):
                        deleted_message_ids.append(tool_msg.message_id)
                i += 2 if has_tool_msg else 1
                continue
            new_messages.append(msg)
            i += 1
        self.staging_messages = new_messages
        return {
            'deleted_call_ids': deleted_call_ids,
            'deleted_message_ids': deleted_message_ids,
            'message_id_map': message_id_map,
        }

    def _reid_message(self, message: Message) -> Message:
        digest = unit_hash((message,))
        new_id = 'msg_' + uuid.uuid5(
            uuid.NAMESPACE_URL, f'{self.job_id}:{message.message_id}:{digest}'
        ).hex
        return replace(message, message_id=new_id)

    def _cleanup_released_subagents_with_no_communications(self) -> None:
        """已释放子 Agent 的全部沟通都被删除时，成对自动清理其 create_subagent 与 end_subagent。

        一次释放调用涉及多个 Agent 时，只要其中任一子 Agent 仍有保留沟通，整个释放调用保留。
        """
        call_locations, _, _, _ = self._build_index()
        create_by_agent: dict[str, str] = {}
        end_call_agents: dict[str, set[str]] = {}

        # Map tool_use_id -> ToolResultPart
        result_by_tuid: dict[str, ToolResultPart] = {}
        for m in self.staging_messages:
            if isinstance(m, ToolMessage):
                for r in m.results:
                    if isinstance(r, ToolResultPart):
                        result_by_tuid[r.tool_use_id] = r

        for cid, loc in call_locations.items():
            if loc.in_inherited_prefix:
                continue
            res_part = result_by_tuid.get(loc.tool_use_id or '')
            if loc.tool_name == 'create_subagent':
                aid = _extract_subagent_id_from_create(loc.params, res_part)
                if aid:
                    create_by_agent[aid] = cid
            elif loc.tool_name == 'end_subagent' and res_part is not None and not res_part.is_error:
                raw_ids = loc.params.get('child_agent_instance_ids') or ([loc.params.get('agent_id')] if loc.params.get('agent_id') else [])
                for raw_id in (raw_ids if isinstance(raw_ids, list) else [raw_ids]):
                    aid = str(raw_id or '').strip()
                    if aid:
                        end_call_agents.setdefault(cid, set()).add(aid)

        released_agents = (set(create_by_agent) & {
            aid for aids in end_call_agents.values() for aid in aids
        }) - self.live_agent_ids
        if not released_agents:
            return

        agents_with_comm: set[str] = set()
        for cid, loc in call_locations.items():
            if loc.tool_name == 'send_agent_message':
                recipient = str(loc.params.get('to_agent_instance_id') or loc.params.get('recipient') or loc.params.get('agent_id') or '').strip()
                if recipient in released_agents:
                    agents_with_comm.add(recipient)
        for m in self.staging_messages:
            if isinstance(m, LocalAgentMessage):
                sender = (getattr(m, 'sender_instance_id', '') or getattr(m, 'sender_id', '') or m.sender_name or '').strip()
                if sender in released_agents:
                    agents_with_comm.add(sender)
            elif isinstance(m, CompactionMessage):
                text = output_text(m.content) or ''
                match = _COMM_SUMMARY_PEER_RE.search(text)
                if match and match.group(1) in released_agents:
                    agents_with_comm.add(match.group(1))

        # Retained ordinary text may still refer to an agent after its structured
        # communications were removed. Never orphan that exact identity reference.
        topology_result_ids = {
            loc.tool_use_id for loc in call_locations.values()
            if loc.tool_name in {'create_subagent', 'end_subagent'}
        }
        for message in self.staging_messages:
            retained_parts = [
                p for p in message_parts(message)
                if not (isinstance(p, ToolUsePart) and p.name in {'create_subagent', 'end_subagent'})
                and not (isinstance(p, ToolResultPart) and p.tool_use_id in topology_result_ids)
            ]
            text = str(retained_parts)
            agents_with_comm.update(aid for aid in released_agents if aid in text)

        to_delete: set[str] = set()
        for end_cid, aids in end_call_agents.items():
            released_by_call = aids & released_agents
            if aids & self.live_agent_ids or not released_by_call:
                continue
            if any(aid in agents_with_comm for aid in released_by_call):
                # 任一子 Agent 仍有保留沟通：整个释放调用保留
                continue
            if (
                self._call_is_protected(call_locations[end_cid])
                or any(self._call_is_protected(call_locations[create_by_agent[aid]]) for aid in released_by_call)
            ):
                continue
            to_delete.add(end_cid)
            for aid in released_by_call:
                to_delete.add(create_by_agent[aid])

        if to_delete:
            self._delete_call_ids_from_messages(to_delete, call_locations)

    def _rollback_guard(self) -> tuple[list[Message], FocusState]:
        return deepcopy(self.staging_messages), deepcopy(self.state)

    def _format_reject_entry(
        self,
        *,
        op_index: int,
        op_type: str,
        raw_op: dict[str, Any],
        rejection: _OpReject | str,
    ) -> dict[str, Any]:
        target = (
            raw_op.get('problem_ids')
            or raw_op.get('problem_id')
            or raw_op.get('segment_ids')
            or raw_op.get('segment_id')
            or raw_op.get('call_ids')
            or raw_op.get('message_id')
            or raw_op.get('call_id')
        )
        if isinstance(rejection, _OpReject):
            entry: dict[str, Any] = {
                'op_index': op_index,
                'op': op_type,
                'target': target,
                'reason': rejection.reason,
            }
            if rejection.offending_ids:
                entry['offending_ids'] = rejection.offending_ids
            if rejection.detail:
                entry['detail'] = rejection.detail
            return entry
        return {
            'op_index': op_index,
            'op': op_type,
            'target': target,
            'reason': rejection,
        }

    def edit_work(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        if self.finished:
            raise ValueError('Compaction already finished')
        tokens_before = self.current_tokens()
        applied: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        batch_has_delete_message = any(
            str(item.get('op') or '').strip() == 'delete_message'
            for item in (operations or ())
            if isinstance(item, dict)
        )

        for op_index, raw_op in enumerate(operations or ()):
            op_type = str(raw_op.get('op') or '').strip()
            snapshot_msgs, snapshot_state = self._rollback_guard()
            try:
                delta = self._apply_single_work_op(
                    op_type,
                    raw_op,
                    batch_has_delete_message=batch_has_delete_message,
                )
                if isinstance(delta, (str, _OpReject)):
                    self.staging_messages, self.state = snapshot_msgs, snapshot_state
                    rejected.append(
                        self._format_reject_entry(
                            op_index=op_index, op_type=op_type, raw_op=raw_op, rejection=delta,
                        )
                    )
                else:
                    errors = self._staging_errors()
                    if errors:
                        protected_violation = bool(self.protection.errors(self.staging_messages))
                        self.staging_messages, self.state = snapshot_msgs, snapshot_state
                        rejected.append(
                            {
                                'op_index': op_index,
                                'op': op_type,
                                'target': raw_op.get('problem_ids') or raw_op.get('problem_id') or raw_op.get('segment_ids') or raw_op.get('segment_id') or raw_op.get('call_ids') or raw_op.get('message_id'),
                                'reason': 'protected_target' if protected_violation else 'protocol_violation',
                                'details': errors,
                            }
                        )
                    else:
                        self.revision += 1
                        applied.append({'op_index': op_index, 'op': op_type, 'staging_revision': self.revision, **delta})
            except Exception:
                self.staging_messages, self.state = snapshot_msgs, snapshot_state
                rejected.append(
                    {
                        'op_index': op_index,
                        'op': op_type,
                        'target': raw_op.get('problem_ids') or raw_op.get('problem_id') or raw_op.get('segment_ids') or raw_op.get('segment_id') or raw_op.get('call_ids') or raw_op.get('message_id'),
                        'reason': 'invalid_arguments',
                    }
                )

        tokens_after = self.current_tokens()
        est_total_before = self.estimated_total_tokens(tokens_before)
        est_total_after = self.estimated_total_tokens(tokens_after)
        return {
            'applied': applied,
            'rejected': rejected,
            'staging_revision': self.revision,
            'tokens_before': tokens_before,
            'tokens_after': tokens_after,
            'estimated_total_tokens_before': est_total_before,
            'estimated_total_tokens_after': est_total_after,
            'delta_to_target': est_total_after - self.target_budget_tokens,
            'calibration_fixed_tokens': self.calibration_fixed_tokens,
            'calibration_message_scale': self.calibration_message_scale,
            'target_token_budget': self.target_budget_tokens,
            'budget_met': est_total_after <= self.target_budget_tokens,
        }

    def _collect_media_for_work(
        self, calls_to_delete: set[str], work_msg_ids: set[str], call_locations: dict[str, _CallLocation],
    ) -> dict[str, Any]:
        result_by_tuid: dict[str, ToolResultPart] = {}
        for m in self.staging_messages:
            if isinstance(m, ToolMessage):
                for r in m.results:
                    if isinstance(r, ToolResultPart):
                        result_by_tuid[r.tool_use_id] = r
        candidate_media: dict[str, Any] = {}
        for cid in calls_to_delete:
            loc = call_locations[cid]
            asst = self.staging_messages[loc.assistant_index]
            for item in _extract_media_parts(asst.content):
                rid = _media_resource_id(item)
                if rid and rid not in candidate_media:
                    candidate_media[rid] = item
            res = result_by_tuid.get(loc.tool_use_id or '')
            if res is not None:
                for item in res.output:
                    rid = _media_resource_id(item)
                    if rid and rid not in candidate_media:
                        candidate_media[rid] = item
        for m in self.staging_messages:
            if m.message_id in work_msg_ids:
                for item in _extract_media_parts(message_parts(m)):
                    rid = _media_resource_id(item)
                    if rid and rid not in candidate_media:
                        candidate_media[rid] = item
        return candidate_media

    def _is_removable_work_message(self, m: Message) -> bool:
        if isinstance(m, CompactionMessage) and m.raw is None:
            text = output_text(m.content) or ''
            return not text.startswith('[通信记录摘要')
        if isinstance(m, SystemMessage):
            return True
        if isinstance(m, AssistantMessage) and not any(
            isinstance(p, (ToolUsePart, HostedToolPart)) for p in m.content
        ):
            return True
        return False

    def _apply_single_work_op(
        self,
        op_type: str,
        op: dict[str, Any],
        *,
        batch_has_delete_message: bool = False,
    ) -> dict[str, Any] | _OpReject | str:
        call_locations, msg_ownership, problems_by_id, seg_pairs = self._build_index()

        if op_type == 'compact_problem_work':
            pid = str(op.get('problem_id') or '').strip()
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not pid or not replacement_content:
                return 'invalid_arguments'
            if pid not in problems_by_id:
                return 'target_not_found'
            prob = problems_by_id[pid]
            if prob.state == 'open' or pid == self.state.current_problem_id:
                return 'active_problem_protected'

            calls_to_delete: set[str] = set()
            protected_offenders: list[dict[str, str]] = []
            for cid, loc in call_locations.items():
                if loc.problem_id != pid or loc.in_inherited_prefix or loc.in_active_segment:
                    continue
                if is_communication_or_topology_call(loc.tool_name, loc.params):
                    continue
                if self._call_is_protected(loc):
                    protected_offenders.append({'call_id': cid, 'reason': 'protected_target'})
                    continue
                calls_to_delete.add(cid)

            work_msg_ids: set[str] = set()
            for m in self.staging_messages:
                own = msg_ownership.get(m.message_id)
                if own is None or own.problem_id != pid or own.in_inherited_prefix or own.in_active_segment:
                    continue
                if self._is_removable_work_message(m) and not own.is_boundary:
                    if m.message_id in self.protection.reasons:
                        protected_offenders.append({'message_id': m.message_id, 'reason': 'protected_target'})
                        continue
                    work_msg_ids.add(m.message_id)

            if protected_offenders:
                return _OpReject(
                    reason='protected_target',
                    offending_ids=protected_offenders[:20],
                    detail='problem contains protected work items inside recent window or protection zone',
                )
            if not calls_to_delete and not work_msg_ids:
                return _OpReject(
                    reason='already_empty',
                    detail=f'problem {pid} has no remaining editable work items',
                )

            candidate_media = self._collect_media_for_work(calls_to_delete, work_msg_ids, call_locations)
            affected_msg_indices: list[int] = [
                call_locations[cid].assistant_index for cid in calls_to_delete
            ] + [
                call_locations[cid].tool_message_index
                for cid in calls_to_delete
                if call_locations[cid].tool_message_index is not None
            ] + [
                msg_ownership[mid].index for mid in work_msg_ids
            ]
            first_work_idx = min(affected_msg_indices)

            before_total_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            pre_delete_snapshot = list(self.staging_messages)
            delta = self._delete_call_ids_from_messages(calls_to_delete, call_locations)
            deleted_id_set = set(delta['deleted_message_ids']) | work_msg_ids

            next_surviving_id: str | None = None
            for idx in range(first_work_idx, len(pre_delete_snapshot)):
                orig_mid = pre_delete_snapshot[idx].message_id
                if orig_mid in deleted_id_set:
                    continue
                next_surviving_id = delta['message_id_map'].get(orig_mid, orig_mid)
                break

            self.staging_messages = [m for m in self.staging_messages if m.message_id not in work_msg_ids]
            self._remove_compaction_sources(work_msg_ids)

            after_delete_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            original_work_non_media = max(0, before_total_non_media - after_delete_non_media)
            new_text_tokens = _text_token_estimate(replacement_content)
            if (
                original_work_non_media >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and new_text_tokens >= original_work_non_media
            ):
                return 'no_token_reduction'

            existing_ids = self._all_media_resource_ids()
            orphan_media = [
                deepcopy(item)
                for rid, item in candidate_media.items()
                if rid not in existing_ids
            ]
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *orphan_media),
            )
            self.state = replace(
                self.state,
                compaction_sources={
                    **self.state.compaction_sources,
                    comp_msg.message_id: {
                        'tier': 't2',
                        'problem_id': pid,
                        'segment_id': None,
                        'source_call_ids': sorted(calls_to_delete),
                    },
                },
            )
            if next_surviving_id is not None:
                insert_pos = next(
                    (i for i, m in enumerate(self.staging_messages) if m.message_id == next_surviving_id),
                    len(self.staging_messages),
                )
                self.staging_messages.insert(insert_pos, comp_msg)
            else:
                self.staging_messages.append(comp_msg)

            self._prune_removed_segments()
            delta['deleted_message_ids'] = list(delta['deleted_message_ids']) + sorted(work_msg_ids)
            delta['created_messages'] = [
                {
                    'message_id': comp_msg.message_id,
                    'content': replacement_content,
                    'problem_id': pid,
                    'source_call_ids': sorted(calls_to_delete),
                    'attachments': [rid for rid in candidate_media if rid not in existing_ids],
                }
            ]
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('updated_records', [])
            return delta

        if op_type == 'compact_segment_work':
            sid = str(op.get('segment_id') or '').strip()
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not sid or not replacement_content:
                return 'invalid_arguments'
            seg = next((s for s in self.state.segments if s.segment_id == sid), None)
            if seg is None:
                return 'target_not_found'
            if seg.resolve_message_id is None:
                return _OpReject(
                    reason='active_segment_protected',
                    offending_ids=[{'segment_id': sid, 'reason': 'active_segment_protected'}],
                    detail='cannot compact an unclosed active segment as a whole',
                )
            calls_to_delete: set[str] = set()
            protected_offenders: list[dict[str, str]] = []
            for cid, loc in call_locations.items():
                if loc.segment_id != sid or loc.in_inherited_prefix or loc.in_active_segment:
                    continue
                if is_communication_or_topology_call(loc.tool_name, loc.params):
                    continue
                if self._call_is_protected(loc):
                    protected_offenders.append({'call_id': cid, 'reason': 'protected_target'})
                    continue
                calls_to_delete.add(cid)
            work_msg_ids: set[str] = set()
            for m in self.staging_messages:
                own = msg_ownership.get(m.message_id)
                if own is None or own.segment_id != sid or own.in_inherited_prefix or own.in_active_segment:
                    continue
                if self._is_removable_work_message(m) and not own.is_boundary:
                    if m.message_id in self.protection.reasons:
                        protected_offenders.append({'message_id': m.message_id, 'reason': 'protected_target'})
                        continue
                    work_msg_ids.add(m.message_id)
            if protected_offenders:
                return _OpReject(
                    reason='protected_target',
                    offending_ids=protected_offenders[:20],
                    detail=f'segment {sid} touches protected items',
                )
            if not calls_to_delete and not work_msg_ids:
                return _OpReject(
                    reason='already_empty',
                    detail=f'segment {sid} has no remaining editable work items',
                )

            candidate_media = self._collect_media_for_work(calls_to_delete, work_msg_ids, call_locations)
            affected_indices = (
                [call_locations[cid].assistant_index for cid in calls_to_delete]
                + [
                    call_locations[cid].tool_message_index
                    for cid in calls_to_delete
                    if call_locations[cid].tool_message_index is not None
                ]
                + [msg_ownership[mid].index for mid in work_msg_ids]
            )
            first_work_idx = min(affected_indices)
            before_total_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            pre_delete_snapshot = list(self.staging_messages)
            delta = self._delete_call_ids_from_messages(calls_to_delete, call_locations)
            deleted_id_set = set(delta['deleted_message_ids']) | work_msg_ids
            next_surviving_id: str | None = None
            for idx in range(first_work_idx, len(pre_delete_snapshot)):
                orig_mid = pre_delete_snapshot[idx].message_id
                if orig_mid in deleted_id_set:
                    continue
                next_surviving_id = delta['message_id_map'].get(orig_mid, orig_mid)
                break
            self.staging_messages = [m for m in self.staging_messages if m.message_id not in work_msg_ids]
            self._remove_compaction_sources(work_msg_ids)

            after_delete_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            original_work_non_media = max(0, before_total_non_media - after_delete_non_media)
            if (
                original_work_non_media >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and _text_token_estimate(replacement_content) >= original_work_non_media
            ):
                return 'no_token_reduction'

            existing_ids = self._all_media_resource_ids()
            orphan_media = [
                deepcopy(item) for rid, item in candidate_media.items() if rid not in existing_ids
            ]
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *orphan_media),
            )
            self.state = replace(
                self.state,
                compaction_sources={
                    **self.state.compaction_sources,
                    comp_msg.message_id: {
                        'tier': 't2',
                        'problem_id': seg.problem_id,
                        'segment_id': sid,
                        'source_call_ids': sorted(calls_to_delete),
                    },
                },
            )
            if next_surviving_id is not None:
                insert_pos = next(
                    (i for i, m in enumerate(self.staging_messages) if m.message_id == next_surviving_id),
                    len(self.staging_messages),
                )
                self.staging_messages.insert(insert_pos, comp_msg)
            else:
                self.staging_messages.append(comp_msg)

            self._prune_removed_segments({sid})
            delta['deleted_message_ids'] = list(delta['deleted_message_ids']) + sorted(work_msg_ids)
            delta['created_messages'] = [
                {
                    'message_id': comp_msg.message_id,
                    'content': replacement_content,
                    'problem_id': seg.problem_id,
                    'segment_id': sid,
                    'source_call_ids': sorted(calls_to_delete),
                    'attachments': [rid for rid in candidate_media if rid not in existing_ids],
                }
            ]
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('updated_records', [])
            return delta

        if op_type == 'delete_segment_work':
            raw_sids = op.get('segment_ids') or ([op.get('segment_id')] if op.get('segment_id') else [])
            sids = [str(s).strip() for s in (raw_sids if isinstance(raw_sids, list) else [raw_sids]) if str(s).strip()]
            if not sids:
                return 'invalid_arguments'
            seg_by_id = {s.segment_id: s for s in self.state.segments}
            valid_sids: set[str] = set()
            rejected_items: list[dict[str, str]] = []
            calls_to_delete: set[str] = set()
            for sid in sids:
                seg = seg_by_id.get(sid)
                if seg is None:
                    rejected_items.append({'segment_id': sid, 'reason': 'target_not_found'})
                    continue
                if seg.resolve_message_id is None:
                    rejected_items.append({'segment_id': sid, 'reason': 'active_segment_protected'})
                    continue
                seg_calls: set[str] = set()
                seg_prot: str | None = None
                for cid, loc in call_locations.items():
                    if loc.segment_id != sid or loc.in_inherited_prefix or loc.in_active_segment:
                        continue
                    if is_communication_or_topology_call(loc.tool_name, loc.params):
                        continue
                    if self._call_is_protected(loc):
                        seg_prot = f'call {cid} protected'
                        break
                    seg_calls.add(cid)
                if seg_prot is None:
                    for m in self.staging_messages:
                        own = msg_ownership.get(m.message_id)
                        if own and own.segment_id == sid and not own.in_inherited_prefix and not own.in_active_segment:
                            if self._is_removable_work_message(m) and not own.is_boundary and m.message_id in self.protection.reasons:
                                seg_prot = f'message {m.message_id} protected'
                                break
                if seg_prot is not None:
                    rejected_items.append({'segment_id': sid, 'reason': 'protected_target', 'detail': seg_prot})
                    continue
                valid_sids.add(sid)
                calls_to_delete.update(seg_calls)

            if not valid_sids:
                return _OpReject(
                    reason=rejected_items[0]['reason'],
                    offending_ids=rejected_items[:20],
                    detail='none of the requested segments could be deleted',
                )

            delta = self._delete_call_ids_from_messages(calls_to_delete, call_locations)
            filtered_msgs: list[Message] = []
            removed_ids: list[str] = []
            for m in self.staging_messages:
                own = msg_ownership.get(m.message_id)
                if own and own.segment_id in valid_sids and not own.in_inherited_prefix and not own.in_active_segment:
                    if isinstance(m, CompactionMessage) and m.raw is not None:
                        filtered_msgs.append(m)
                        continue
                    if self._is_removable_work_message(m) and not own.is_boundary:
                        removed_ids.append(m.message_id)
                        continue
                filtered_msgs.append(m)
            self.staging_messages = filtered_msgs
            self._remove_compaction_sources(removed_ids)
            self._prune_removed_segments(valid_sids)
            self._cleanup_released_subagents_with_no_communications()
            delta['deleted_message_ids'] = list(delta['deleted_message_ids']) + removed_ids
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('message_id_map', {})
            delta.setdefault('created_messages', [])
            delta.setdefault('updated_records', [])
            if rejected_items:
                delta['rejected_items'] = rejected_items
            return delta

        if op_type == 'delete_problem_work':
            raw_pids = op.get('problem_ids') or ([op.get('problem_id')] if op.get('problem_id') else [])
            pids = [str(p).strip() for p in (raw_pids if isinstance(raw_pids, list) else [raw_pids]) if str(p).strip()]
            if not pids:
                return 'target_not_found'
            valid_pids: set[str] = set()
            rejected_items: list[dict[str, str]] = []
            for pid in pids:
                if pid not in problems_by_id:
                    rejected_items.append({'problem_id': pid, 'reason': 'target_not_found'})
                    continue
                prob = problems_by_id[pid]
                if prob.state == 'open' or pid == self.state.current_problem_id:
                    rejected_items.append({'problem_id': pid, 'reason': 'active_problem_protected'})
                    continue
                if prob.state == 'shelved' or prob.outcome == 'shelved' or not self._is_problem_terminal(pid, problems_by_id):
                    rejected_items.append({'problem_id': pid, 'reason': 'problem_not_terminal'})
                    continue
                prot_hit: str | None = None
                for cid, loc in call_locations.items():
                    if loc.problem_id == pid and not loc.in_inherited_prefix and not loc.in_active_segment:
                        if not is_communication_or_topology_call(loc.tool_name, loc.params) and self._call_is_protected(loc):
                            prot_hit = f'call {cid} protected'
                            break
                if prot_hit is None:
                    for m in self.staging_messages:
                        own = msg_ownership.get(m.message_id)
                        if own and own.problem_id == pid and not own.in_inherited_prefix and not own.in_active_segment:
                            if self._is_removable_work_message(m) and not own.is_boundary and m.message_id in self.protection.reasons:
                                prot_hit = f'message {m.message_id} protected'
                                break
                if prot_hit is not None:
                    rejected_items.append({'problem_id': pid, 'reason': 'protected_target', 'detail': prot_hit})
                    continue
                valid_pids.add(pid)

            if not valid_pids:
                return _OpReject(
                    reason=rejected_items[0]['reason'],
                    offending_ids=rejected_items[:20],
                    detail='none of the requested problems could be deleted',
                )

            calls_to_delete: set[str] = set()
            for cid, loc in call_locations.items():
                if loc.problem_id in valid_pids and not loc.in_inherited_prefix and not loc.in_active_segment:
                    if not is_communication_or_topology_call(loc.tool_name, loc.params):
                        calls_to_delete.add(cid)

            delta = self._delete_call_ids_from_messages(calls_to_delete, call_locations)
            filtered_msgs: list[Message] = []
            removed_ids: list[str] = []
            for m in self.staging_messages:
                own = msg_ownership.get(m.message_id)
                if own and own.problem_id in valid_pids and not own.in_inherited_prefix and not own.in_active_segment:
                    if isinstance(m, CompactionMessage) and m.raw is not None:
                        filtered_msgs.append(m)
                        continue
                    if isinstance(m, CompactionMessage):
                        text = output_text(m.content) or ''
                        if not text.startswith('[通信记录摘要'):
                            removed_ids.append(m.message_id)
                            continue
                    elif isinstance(m, SystemMessage) and not own.is_boundary:
                        removed_ids.append(m.message_id)
                        continue
                    elif isinstance(m, AssistantMessage):
                        if not any(isinstance(p, (ToolUsePart, HostedToolPart)) for p in m.content):
                            removed_ids.append(m.message_id)
                            continue
                filtered_msgs.append(m)
            self.staging_messages = filtered_msgs
            self._remove_compaction_sources(removed_ids)
            self._prune_removed_segments()
            self._cleanup_released_subagents_with_no_communications()
            delta['deleted_message_ids'] = list(delta['deleted_message_ids']) + removed_ids
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('message_id_map', {})
            delta.setdefault('created_messages', [])
            delta.setdefault('updated_records', [])
            if rejected_items:
                delta['rejected_items'] = rejected_items
            return delta

        if op_type == 'delete_calls':
            raw_cids = op.get('call_ids')
            if not isinstance(raw_cids, list) or not raw_cids:
                return 'invalid_arguments'
            cids = [str(c).strip() for c in raw_cids if str(c).strip()]
            if not cids:
                return 'invalid_arguments'
            expanded_cids: set[str] = set()
            expanded_extra: set[str] = set()
            rejected_items: list[dict[str, str]] = []
            for cid in cids:
                loc = call_locations.get(cid)
                if loc is None:
                    rejected_items.append({'call_id': cid, 'reason': 'target_not_found'})
                    continue
                if loc.in_inherited_prefix:
                    rejected_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'in_inherited_prefix'})
                    continue
                if self._call_is_protected(loc):
                    rejected_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'in_protection_zone'})
                    continue
                if is_communication_or_topology_call(loc.tool_name, loc.params):
                    rejected_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'communication_or_topology_call'})
                    continue
                if loc.tool_name in {'focus', 'resolve'}:
                    if loc.in_active_segment:
                        rejected_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'active_segment_anchor'})
                        continue
                    pair_cids: set[str] = {cid}
                    for f_cid, r_cid in seg_pairs.get(loc.problem_id or '', ()):
                        if cid in {f_cid, r_cid}:
                            if f_cid:
                                pair_cids.add(f_cid)
                            if r_cid:
                                pair_cids.add(r_cid)
                    pair_protected = any(
                        (pair_loc := call_locations.get(pcid)) is not None and self._call_is_protected(pair_loc)
                        for pcid in pair_cids
                    )
                    if pair_protected:
                        rejected_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'paired_anchor_protected'})
                        continue
                    for pcid in pair_cids:
                        expanded_cids.add(pcid)
                        if pcid != cid:
                            expanded_extra.add(pcid)
                else:
                    expanded_cids.add(cid)
            if not expanded_cids:
                return _OpReject(
                    reason=rejected_items[0]['reason'],
                    offending_ids=rejected_items[:25],
                    detail='none of the requested call_ids could be deleted',
                )
            delta = self._delete_call_ids_from_messages(expanded_cids, call_locations)
            self._prune_removed_segments()
            delta['expanded_call_ids'] = sorted(expanded_extra)
            delta.setdefault('created_messages', [])
            delta.setdefault('updated_records', [])
            if rejected_items:
                delta['rejected_items'] = rejected_items
            return delta

        if op_type == 'compact_calls':
            raw_cids = op.get('call_ids')
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not isinstance(raw_cids, list) or not raw_cids or not replacement_content:
                return 'invalid_arguments'
            cids = [str(c).strip() for c in raw_cids if str(c).strip()]
            if not cids:
                return 'invalid_arguments'

            locs: list[_CallLocation] = []
            bad_items: list[dict[str, str]] = []
            for cid in cids:
                loc = call_locations.get(cid)
                if loc is None:
                    bad_items.append({'call_id': cid, 'reason': 'target_not_found'})
                elif loc.in_inherited_prefix:
                    bad_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'in_inherited_prefix'})
                elif self._call_is_protected(loc):
                    bad_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': 'in_protection_zone'})
                elif not loc.problem_id or (not loc.segment_id and not self._is_problem_terminal(loc.problem_id, problems_by_id)):
                    bad_items.append({'call_id': cid, 'reason': 'closed_segment_required'})
                elif loc.tool_name in {'focus', 'resolve'} or is_communication_or_topology_call(loc.tool_name, loc.params):
                    bad_items.append({'call_id': cid, 'reason': 'protected_target', 'detail': f'protected_tool:{loc.tool_name}'})
                else:
                    locs.append(loc)
            if bad_items:
                return _OpReject(
                    reason=bad_items[0]['reason'],
                    offending_ids=bad_items[:25],
                    detail='compact_calls failed validation on one or more call_ids',
                )

            seg_keys = {(l.problem_id, l.segment_id) for l in locs}
            if len(seg_keys) > 1:
                return _OpReject(
                    reason='cross_segment_not_allowed',
                    offending_ids=[
                        {'call_id': l.call_id, 'segment_id': str(l.segment_id or ''), 'problem_id': str(l.problem_id or '')}
                        for l in locs[:20]
                    ],
                )

            selected_cids = set(cids)
            first_assistant = min(l.assistant_index for l in locs)
            last_assistant = max(l.assistant_index for l in locs)
            gap_cids: list[dict[str, str]] = []
            for cid, other in call_locations.items():
                if (
                    cid not in selected_cids
                    and first_assistant <= other.assistant_index <= last_assistant
                    and not is_communication_or_topology_call(other.tool_name, other.params)
                ):
                    gap_cids.append({'call_id': cid, 'reason': 'skipped_call_in_span'})
            if gap_cids:
                return _OpReject(
                    reason='non_contiguous_calls_not_allowed',
                    offending_ids=gap_cids[:20],
                    detail='compact_calls must cover all non-communication calls between first and last selected call',
                )
            for index in range(first_assistant, last_assistant + 1):
                message = self.staging_messages[index]
                if type(message) is UserMessage or isinstance(message, (LocalAgentMessage, RemoteAgentMessage)):
                    continue
                if not isinstance(message, (AssistantMessage, ToolMessage)):
                    return 'non_contiguous_calls_not_allowed'
                if isinstance(message, AssistantMessage) and not any(
                    isinstance(part, (ToolUsePart, HostedToolPart))
                    for part in message.content
                ):
                    return 'non_contiguous_calls_not_allowed'

            # 被替换片段末端：最后一个目标调用所在轮次之后的合法轮次边界
            last_loc = max(
                locs,
                key=lambda l: (l.assistant_index, l.tool_message_index or l.assistant_index),
            )
            insert_pos = (
                last_loc.tool_message_index if last_loc.tool_message_index is not None else last_loc.assistant_index
            ) + 1
            next_anchor_id = (
                self.staging_messages[insert_pos].message_id
                if insert_pos < len(self.staging_messages)
                else None
            )

            # 删除前捕获目标结果中的候选媒体，删除后仅自动保留失去引用的（去重挂载，不增加资源选择参数）
            candidate_media: dict[str, Any] = {}
            result_by_tuid: dict[str, ToolResultPart] = {}
            for m in self.staging_messages:
                if isinstance(m, ToolMessage):
                    for r in m.results:
                        if isinstance(r, ToolResultPart):
                            result_by_tuid[r.tool_use_id] = r
            for loc in locs:
                res = result_by_tuid.get(loc.tool_use_id or '')
                if res is not None:
                    for item in res.output:
                        rid = _media_resource_id(item)
                        if rid and rid not in candidate_media:
                            candidate_media[rid] = item

            before_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            delta = self._delete_call_ids_from_messages(set(cids), call_locations)
            after_delete_non_media = sum(_non_media_message_tokens(m) for m in self.staging_messages)
            original_calls_non_media = max(0, before_non_media - after_delete_non_media)
            if (
                original_calls_non_media >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and _text_token_estimate(replacement_content) >= original_calls_non_media
            ):
                return 'no_token_reduction'
            existing_ids = self._all_media_resource_ids()
            orphan_media = [
                deepcopy(item)
                for rid, item in candidate_media.items()
                if rid not in existing_ids
            ]

            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *orphan_media),
            )
            self.state = replace(
                self.state,
                compaction_sources={
                    **self.state.compaction_sources,
                    comp_msg.message_id: {
                        'tier': 't2',
                        'problem_id': locs[0].problem_id,
                        'segment_id': locs[0].segment_id,
                        'source_call_ids': list(cids),
                    },
                },
            )
            if next_anchor_id is not None:
                anchor_pos = next(
                    (i for i, m in enumerate(self.staging_messages) if m.message_id == next_anchor_id),
                    len(self.staging_messages),
                )
                self.staging_messages.insert(anchor_pos, comp_msg)
            else:
                self.staging_messages.append(comp_msg)

            delta['created_messages'] = [
                {
                    'message_id': comp_msg.message_id,
                    'content': replacement_content,
                    'source_call_ids': list(cids),
                    'attachments': [rid for rid in candidate_media if rid not in existing_ids],
                }
            ]
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('updated_records', [])
            return delta

        if op_type in {'delete_message', 'replace_message'}:
            mid = str(op.get('message_id') or '').strip()
            if not mid or mid not in msg_ownership:
                return 'target_not_found'
            own = msg_ownership[mid]
            if own.in_inherited_prefix or own.is_boundary:
                return 'protected_target'
            if mid in self.protection.reasons:
                return 'protected_target'
            if own.problem_id and not own.segment_id and not self._is_problem_terminal(own.problem_id, problems_by_id):
                return 'closed_segment_required'
            target_msg = self.staging_messages[own.index]
            pure_assistant = isinstance(target_msg, AssistantMessage) and not any(
                isinstance(p, (ToolUsePart, HostedToolPart)) for p in target_msg.content
            )
            if isinstance(target_msg, AgentDefinitionMessage) or not (
                isinstance(target_msg, (CompactionMessage, SystemMessage)) or pure_assistant
            ):
                return 'protected_target'
            if isinstance(target_msg, CompactionMessage) and target_msg.raw is not None:
                # 平台密文摘要不在编辑范围
                return 'protected_target'
            if op_type == 'delete_message':
                self.staging_messages.pop(own.index)
                self._remove_compaction_sources([mid])
                return {
                    'deleted_call_ids': [],
                    'deleted_message_ids': [mid],
                    'expanded_call_ids': [],
                    'message_id_map': {},
                    'created_messages': [],
                    'updated_records': [],
                }
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not replacement_content:
                return 'invalid_arguments'
            if not batch_has_delete_message:
                original_non_media = _non_media_message_tokens(target_msg)
                if (
                    original_non_media >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                    and _text_token_estimate(replacement_content) >= original_non_media
                ):
                    return 'no_token_reduction'
            # 同类型原位替换；全部附件默认原样保留（不增加资源选择参数）
            retained_media = _extract_media_parts(target_msg.content)
            new_msg = replace_message(
                target_msg, content=(TextPart(text=replacement_content), *retained_media),
            )
            self.staging_messages[own.index] = new_msg
            if isinstance(target_msg, CompactionMessage):
                sources = dict(self.state.compaction_sources)
                sources[new_msg.message_id] = sources.pop(mid, {
                    'tier': 't2',
                    'problem_id': own.problem_id,
                    'segment_id': own.segment_id,
                })
                self.state = replace(self.state, compaction_sources=sources)
            return {
                'deleted_call_ids': [],
                'deleted_message_ids': [],
                'expanded_call_ids': [],
                'message_id_map': {mid: new_msg.message_id},
                'created_messages': [
                    {
                        'message_id': new_msg.message_id,
                        'content': replacement_content,
                        'attachments': [rid for rid in (_media_resource_id(p) for p in retained_media) if rid],
                    }
                ],
                'updated_records': [],
            }

        if op_type == 'replace_inherited_background':
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not replacement_content:
                return 'invalid_arguments'
            boundary_idx = self._boundary_index()
            if boundary_idx < 0:
                return 'no_inherited_background'
            interval = self.staging_messages[:boundary_idx]
            preserved_definitions = [
                m for m in interval if isinstance(m, AgentDefinitionMessage)
            ]
            removed_interval = [
                m for m in interval if not isinstance(m, AgentDefinitionMessage)
            ]
            original_non_media = sum(_non_media_message_tokens(m) for m in removed_interval)
            if (
                original_non_media >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and _text_token_estimate(replacement_content) >= original_non_media
            ):
                return 'no_token_reduction'
            # 保留区间内失去引用的原多模态并去重挂载
            retained_media = _extract_media_parts(
                [p for m in removed_interval for p in message_parts(m)]
                + [
                    item
                    for m in removed_interval
                    if isinstance(m, ToolMessage)
                    for r in m.results
                    if isinstance(r, ToolResultPart)
                    for item in r.output
                ]
            )
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *retained_media),
            )
            # 所有 Agent 定义原样保留；接力边界及其后内容也全部保留。
            self.staging_messages = [
                *preserved_definitions, comp_msg, *self.staging_messages[boundary_idx:]
            ]
            self._remove_compaction_sources(m.message_id for m in removed_interval)
            return {
                'deleted_call_ids': [],
                'deleted_message_ids': [m.message_id for m in removed_interval],
                'expanded_call_ids': [],
                'message_id_map': {},
                'created_messages': [
                    {
                        'message_id': comp_msg.message_id,
                        'content': replacement_content,
                        'attachments': [rid for rid in (_media_resource_id(p) for p in retained_media) if rid],
                    }
                ],
                'updated_records': [],
            }

        if op_type == 'delete_inherited_background':
            boundary_idx = self._boundary_index()
            if boundary_idx < 0:
                return 'no_inherited_background'
            inherited_with_boundary = self.staging_messages[: boundary_idx + 1]
            preserved_definitions = [
                m for m in inherited_with_boundary if isinstance(m, AgentDefinitionMessage)
            ]
            removed_ids = [
                m.message_id
                for m in inherited_with_boundary
                if not isinstance(m, AgentDefinitionMessage)
            ]
            self.staging_messages = [
                *preserved_definitions, *self.staging_messages[boundary_idx + 1 :]
            ]
            self._remove_compaction_sources(removed_ids)
            self.state = replace(self.state, inherited_until_message_id=None)
            return {
                'deleted_call_ids': [],
                'deleted_message_ids': removed_ids,
                'expanded_call_ids': [],
                'message_id_map': {},
                'created_messages': [],
                'updated_records': [],
            }

        return 'invalid_arguments'

    def edit_communication(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        if self.finished:
            raise ValueError('Compaction already finished')
        tokens_before = self.current_tokens()
        applied: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []

        for op_index, raw_op in enumerate(operations or ()):
            op_type = str(raw_op.get('op') or '').strip()
            snapshot_msgs, snapshot_state = self._rollback_guard()
            try:
                delta = self._apply_single_comm_op(op_type, raw_op)
                if isinstance(delta, (str, _OpReject)):
                    self.staging_messages, self.state = snapshot_msgs, snapshot_state
                    rejected.append(
                        self._format_reject_entry(
                            op_index=op_index, op_type=op_type, raw_op=raw_op, rejection=delta,
                        )
                    )
                else:
                    errors = self._staging_errors()
                    if errors:
                        protected_violation = bool(self.protection.errors(self.staging_messages))
                        self.staging_messages, self.state = snapshot_msgs, snapshot_state
                        rejected.append(
                            {
                                'op_index': op_index,
                                'op': op_type,
                                'target': raw_op.get('message_id') or raw_op.get('call_id'),
                                'reason': 'protected_target' if protected_violation else 'protocol_violation',
                                'details': errors,
                            }
                        )
                    else:
                        self.revision += 1
                        applied.append({'op_index': op_index, 'op': op_type, 'staging_revision': self.revision, **delta})
            except Exception:
                self.staging_messages, self.state = snapshot_msgs, snapshot_state
                rejected.append(
                    {
                        'op_index': op_index,
                        'op': op_type,
                        'target': raw_op.get('message_id') or raw_op.get('call_id'),
                        'reason': 'invalid_arguments',
                    }
                )

        tokens_after = self.current_tokens()
        est_total_before = self.estimated_total_tokens(tokens_before)
        est_total_after = self.estimated_total_tokens(tokens_after)
        return {
            'applied': applied,
            'rejected': rejected,
            'staging_revision': self.revision,
            'tokens_before': tokens_before,
            'tokens_after': tokens_after,
            'estimated_total_tokens_before': est_total_before,
            'estimated_total_tokens_after': est_total_after,
            'delta_to_target': est_total_after - self.target_budget_tokens,
            'calibration_fixed_tokens': self.calibration_fixed_tokens,
            'calibration_message_scale': self.calibration_message_scale,
            'target_token_budget': self.target_budget_tokens,
            'budget_met': est_total_after <= self.target_budget_tokens,
        }

    @staticmethod
    def _replace_message_content_preserving_attachments(message: Message, new_content: str) -> Message:
        """同类型原位替换：新正文放原首个文本块位置，保留全部非文本附件及相对顺序、通信双方与原事件时刻。"""
        content = list(message.content)
        first_text_idx = next(
            (i for i, p in enumerate(content) if isinstance(p, TextPart)),
            None,
        )
        if first_text_idx is None:
            new_parts = (TextPart(text=new_content),) + tuple(
                p for p in content if not isinstance(p, TextPart)
            )
        else:
            new_parts = (
                tuple(p for p in content[:first_text_idx] if not isinstance(p, TextPart))
                + (TextPart(text=new_content),)
                + tuple(p for p in content[first_text_idx:] if not isinstance(p, TextPart))
            )
        return replace_message(message, content=tuple(new_parts))

    def _apply_single_comm_op(self, op_type: str, op: dict[str, Any]) -> dict[str, Any] | _OpReject | str:
        if op_type not in {'delete', 'replace'}:
            return 'invalid_arguments'
        mid = str(op.get('message_id') or '').strip()
        cid = str(op.get('call_id') or '').strip()
        if bool(mid) == bool(cid):
            return 'invalid_arguments'

        call_locations, msg_ownership, _, _ = self._build_index()
        replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
        if op_type == 'replace' and not replacement_content:
            return 'invalid_arguments'

        if mid:
            if mid not in msg_ownership:
                if mid in call_locations:
                    return _OpReject(
                        reason='id_type_mismatch',
                        detail=f'{mid} is a call_id, not a message_id; pass call_id={mid!r} instead',
                    )
                return 'target_not_found'
            own = msg_ownership[mid]
            if own.in_inherited_prefix or own.is_boundary:
                return 'protected_target'
            if mid in self.protection.reasons:
                return 'protected_target'
            target_msg = self.staging_messages[own.index]
            is_plain_user = type(target_msg) is UserMessage
            is_agent_incoming = isinstance(target_msg, (LocalAgentMessage, RemoteAgentMessage))
            if not (is_plain_user or is_agent_incoming):
                return 'protected_target'

            if op_type == 'delete':
                self.staging_messages.pop(own.index)
                delta = {
                    'deleted_call_ids': [],
                    'deleted_message_ids': [mid],
                    'expanded_call_ids': [],
                    'message_id_map': {},
                    'created_messages': [],
                    'updated_records': [],
                }
            else:
                old_text = '\n'.join(
                    p.text for p in target_msg.content if isinstance(p, TextPart) and p.text
                )
                old_body_tokens = _text_token_estimate(old_text)
                if (
                    old_body_tokens >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                    and _text_token_estimate(replacement_content) >= old_body_tokens
                ):
                    return 'no_token_reduction'
                # 同类型原位替换，保留身份、通信双方、原事件时刻与全部附件
                new_msg = self._replace_message_content_preserving_attachments(target_msg, replacement_content)
                self.staging_messages[own.index] = new_msg
                delta = {
                    'deleted_call_ids': [],
                    'deleted_message_ids': [],
                    'expanded_call_ids': [],
                    'message_id_map': {mid: new_msg.message_id},
                    'created_messages': [],
                    'updated_records': [
                        {
                            'message_id': new_msg.message_id,
                            'content': replacement_content,
                        }
                    ],
                }
            self._cleanup_released_subagents_with_no_communications()
            return delta

        # Target is a call_id
        loc = call_locations.get(cid)
        if loc is None:
            if cid in msg_ownership:
                return _OpReject(
                    reason='id_type_mismatch',
                    detail=f'{cid} is a message_id, not a call_id; pass message_id={cid!r} instead',
                )
            return 'target_not_found'
        if loc.in_inherited_prefix:
            return 'protected_target'
        if self._call_is_protected(loc):
            return 'protected_target'
        # create_subagent and end_subagent are automatically managed, never directly edited
        if loc.tool_name in {'create_subagent', 'end_subagent'}:
            return 'protected_target'
        is_comm_call = (
            loc.tool_name in {'message_user', 'send_agent_message'}
            or is_lacp_send_message_call(loc.tool_name, loc.params)
        )
        if not is_comm_call:
            return 'protected_target'

        if op_type == 'delete':
            delta = self._delete_call_ids_from_messages({cid}, call_locations)
            self._cleanup_released_subagents_with_no_communications()
            delta.setdefault('expanded_call_ids', [])
            delta.setdefault('created_messages', [])
            delta.setdefault('updated_records', [])
            return delta

        # replace：仅原位改写发信正文参数，保留调用、全部附件、工具选项与原执行结果，call_id 不变
        if loc.tool_name == 'message_user':
            body_field = 'message'
        elif loc.tool_name == 'send_agent_message':
            body_field = 'content'
        else:
            body_field = None

        new_params = dict(loc.params)
        if body_field is not None:
            old_body_tokens = _text_token_estimate(str(loc.params.get(body_field) or ''))
            if (
                old_body_tokens >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and _text_token_estimate(replacement_content) >= old_body_tokens
            ):
                return 'no_token_reduction'
            new_params[body_field] = replacement_content
        else:
            # mcp_call_tool 包装的 LACP 发信：保持 MCP 包装，仅改 arguments 解析对象中的 content
            raw_args = loc.params.get('arguments')
            try:
                parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args or {})
            except (TypeError, ValueError):
                return 'invalid_arguments'
            if not isinstance(parsed_args, dict):
                return 'invalid_arguments'
            old_body_tokens = _text_token_estimate(str(parsed_args.get('content') or ''))
            if (
                old_body_tokens >= _ANTI_NOOP_MIN_SOURCE_TOKENS
                and _text_token_estimate(replacement_content) >= old_body_tokens
            ):
                return 'no_token_reduction'
            parsed_args['content'] = replacement_content
            new_params['arguments'] = json.dumps(parsed_args, ensure_ascii=False)
        if not str(new_params.get(body_field) if body_field else new_params.get('arguments') or '').strip():
            return 'invalid_arguments'

        assistant = self.staging_messages[loc.assistant_index]
        new_parts = []
        for part in assistant.content:
            if isinstance(part, (TextPart, ThinkingPart)):
                # 调用被修改：删除直接文本/思考，保留媒体与剩余调用
                continue
            if isinstance(part, ToolUsePart) and part.tool_use_id == (loc.tool_use_id or ''):
                new_parts.append(ToolUsePart(tool_use_id=part.tool_use_id, name=part.name, input=new_params))
            else:
                new_parts.append(part)
        if not any(isinstance(p, (ToolUsePart, HostedToolPart)) for p in new_parts):
            return 'protected_target'
        new_asst = replace_message(assistant, content=tuple(new_parts))
        self.staging_messages[loc.assistant_index] = new_asst
        self._cleanup_released_subagents_with_no_communications()
        return {
            'deleted_call_ids': [],
            'deleted_message_ids': [],
            'expanded_call_ids': [],
            'message_id_map': {assistant.message_id: new_asst.message_id},
            'created_messages': [],
            'updated_records': [
                {
                    'call_id': cid,
                    'message_id': new_asst.message_id,
                    'content': replacement_content,
                }
            ],
        }

    def token_metrics(self) -> dict[str, Any]:
        current = self.current_tokens()
        protected = self.protection.metrics()
        calls, ownership, _, _ = self._build_index()
        candidates: set[str] = set()
        for loc in calls.values():
            if loc.in_inherited_prefix or self._call_is_protected(loc):
                continue
            if loc.tool_name in {'create_subagent', 'end_subagent', 'focus', 'resolve'}:
                continue
            candidates.add(loc.assistant_message_id)
            if loc.tool_message_index is not None:
                candidates.add(self.staging_messages[loc.tool_message_index].message_id)
        for message in self.staging_messages:
            own = ownership.get(message.message_id)
            if own is None or own.in_inherited_prefix or own.is_boundary or message.message_id in self.protection.reasons:
                continue
            if type(message) is UserMessage or isinstance(message, (LocalAgentMessage, RemoteAgentMessage)):
                candidates.add(message.message_id)
            elif (
                isinstance(message, (SystemMessage, CompactionMessage))
                or isinstance(message, AssistantMessage) and not any(
                    isinstance(p, (ToolUsePart, HostedToolPart)) for p in message.content
                )
            ):
                candidates.add(message.message_id)
        boundary = self._boundary_index()
        inherited = [m for m in self.staging_messages[:max(0, boundary)] if not isinstance(m, AgentDefinitionMessage)]
        if inherited and not any(m.message_id in self.protection.reasons for m in inherited):
            candidates.update(m.message_id for m in inherited)
        est_total = self.estimated_total_tokens(current)
        return {
            **protected,
            'editable_candidate_tokens': sum(estimate_message_tokens(m) for m in self.staging_messages if m.message_id in candidates),
            'candidate_note': 'structural eligibility only; semantic value still needs review',
            'tokens_before': self.initial_tokens,
            'tokens_after': current,
            'saved_tokens': self.initial_tokens - current,
            'estimated_total_tokens_before': self.estimated_total_tokens(self.initial_tokens),
            'estimated_total_tokens_after': est_total,
            'delta_to_target': est_total - self.target_budget_tokens,
            'calibration_fixed_tokens': self.calibration_fixed_tokens,
            'calibration_message_scale': self.calibration_message_scale,
            'unprotected_tokens': max(0, current - protected['protected_tokens']),
            'target_token_budget': self.target_budget_tokens,
            'budget_met': est_total <= self.target_budget_tokens,
            'token_measurement': 'calibrated_full_estimate' if self.calibration_fixed_tokens or self.calibration_message_scale != 1.0 else 'message_estimate_excluding_prompt_and_tool_schema',
        }

    def finish_compaction(
        self, review: dict[str, Any] | None = None, *, limit_reached: bool = False,
    ) -> dict[str, Any]:
        if self.finished and self.finish_summary is not None:
            return deepcopy(self.finish_summary)
        errors = self._staging_errors()
        if errors:
            raise ValueError('; '.join(errors))
        review = dict(review or {})
        if not limit_reached and (self.require_review or review):
            scopes = review.get('reviewed_scopes') or []
            if (len(scopes) != 3 or set(scopes) != {'work', 'communication', 'inherited_background'}
                    or review.get('completion_reason') not in {'review_complete', 'no_safe_candidates'}
                    or not str(review.get('retention_reasons') or '').strip()):
                raise ValueError('Finish requires all review scopes, a completion reason and retention reasons')
        reason = 'request_limit' if limit_reached else review.get('completion_reason', 'unreviewed')
        self.finish_summary = {
            'status': 'committed',
            'completion_reason': reason,
            'review_completed': bool(review) and not limit_reached,
            'model_review': review if not limit_reached else None,
            'staging_revision': self.revision,
            'request_rounds': self.rounds,
            **self.token_metrics(),
        }
        self.finished = True
        return deepcopy(self.finish_summary)


def render_t2_compactor_index(
    editor: T2StagingEditor, *, developer_supported: bool = True,
) -> str:
    """Render the structured T2 compaction index using only LLM-visible concepts."""
    call_locations, msg_ownership, problems_by_id, seg_pairs = editor._build_index()
    boundary_idx = editor._boundary_index()

    # 预先计算与工具执行同源的合法可编辑集合，保证“索引列出来的 100% 合法可编辑”。
    editable_msg_ids: set[str] = set()
    for m in editor.staging_messages:
        own = msg_ownership.get(m.message_id)
        if own is None or own.in_inherited_prefix or own.is_boundary or m.message_id in editor.protection.reasons:
            continue
        if editor._is_removable_work_message(m):
            editable_msg_ids.add(m.message_id)

    editable_call_ids: set[str] = set()
    for cid, loc in call_locations.items():
        if loc.in_inherited_prefix or editor._call_is_protected(loc):
            continue
        if is_communication_or_topology_call(loc.tool_name, loc.params):
            continue
        if loc.tool_name in {'focus', 'resolve'} and loc.in_active_segment:
            continue
        editable_call_ids.add(cid)

    # 按 problem_id / segment_id 汇总剩余可编辑工作项和保护命中情况，供 §2 与 §3 使用
    problem_work_counts: dict[str, int] = {}
    segment_stats: dict[str, dict[str, Any]] = {}
    for seg in editor.state.segments:
        segment_stats[seg.segment_id] = {
            'segment': seg,
            'editable_calls': 0,
            'editable_msgs': 0,
            'tokens': 0,
            'protected_hit': False,
            'focus_call_id': seg.focus_call_id,
            'resolve_call_id': seg.resolve_call_id,
        }
    for cid, loc in call_locations.items():
        if loc.in_inherited_prefix or is_communication_or_topology_call(loc.tool_name, loc.params):
            continue
        is_prot = editor._call_is_protected(loc)
        if cid in editable_call_ids and loc.problem_id and not loc.in_active_segment:
            problem_work_counts[loc.problem_id] = problem_work_counts.get(loc.problem_id, 0) + 1
        if loc.segment_id and loc.segment_id in segment_stats and not loc.in_active_segment:
            st = segment_stats[loc.segment_id]
            if is_prot:
                st['protected_hit'] = True
            elif cid in editable_call_ids:
                st['editable_calls'] += 1
                st['tokens'] += estimate_message_tokens(editor.staging_messages[loc.assistant_index])
                if loc.tool_message_index is not None:
                    st['tokens'] += estimate_message_tokens(editor.staging_messages[loc.tool_message_index])
    for m in editor.staging_messages:
        own = msg_ownership.get(m.message_id)
        if own is None or own.in_inherited_prefix or own.is_boundary or own.in_active_segment:
            continue
        if not editor._is_removable_work_message(m):
            continue
        is_prot = m.message_id in editor.protection.reasons
        if m.message_id in editable_msg_ids and own.problem_id:
            problem_work_counts[own.problem_id] = problem_work_counts.get(own.problem_id, 0) + 1
        if own.segment_id and own.segment_id in segment_stats:
            st = segment_stats[own.segment_id]
            if is_prot:
                st['protected_hit'] = True
            elif m.message_id in editable_msg_ids:
                st['editable_msgs'] += 1
                st['tokens'] += estimate_message_tokens(m)

    lines = [
        'T2价值分层审阅索引：删除无用信息，仅需结论则摘要，仍需细节则忠实精简；参考预算以目标模型真实请求为验收标准。',
        f'- 当前暂存版本: {editor.revision}；最新ID以此索引和编辑结果为准。',
        f'- 实际消息与完整上下文估算统计: {json.dumps(editor.token_metrics(), ensure_ascii=False)}',
        f'- 当前进行中的焦点问题 (保护区之外可精确编辑): {editor.state.current_problem_id or "(无)"}',
        '',
    ]

    if boundary_idx >= 0:
        inherited_tokens = sum(
            estimate_message_tokens(m) for m in editor.staging_messages[: boundary_idx + 1]
        )
        lines.extend(
            [
                '## 1. 继承背景段 (Inherited Background)',
                f'- 状态: 存在继承背景 (至边界消息 {editor.state.inherited_until_message_id}，约 {inherited_tokens} tokens)',
                '- 可用操作: edit_work 的 replace_inherited_background 或 delete_inherited_background（禁止对继承段内单条消息或调用做单点编辑）',
                '',
            ]
        )
    else:
        lines.extend(
            [
                '## 1. 继承背景段 (Inherited Background)',
                '- 状态: 无继承背景 (当前为根会话或继承背景已删除)',
                '',
            ]
        )

    lines.append('## 2. 问题索引表 (Problems)')
    if not editor.state.problems:
        lines.append('- (暂无已记录的问题)')
    else:
        for p in editor.state.problems:
            rem = problem_work_counts.get(p.problem_id, 0)
            can_delete_whole = p.state == 'closed' and p.outcome in {'solved', 'unsolvable', 'obsolete'} and rem > 0
            can_compact_whole = p.state in {'closed', 'shelved'} and rem > 0
            empty_note = ' | 已无剩余可压工作' if (p.state != 'open' and rem == 0) else f' | 剩余可编工作项={rem}'
            lines.append(
                f'- problem_id={p.problem_id} | title="{p.title}" | state={p.state} | outcome={p.outcome} '
                f'| conclusion="{p.conclusion or ""}"{empty_note}'
                f' | 整题删除资格={can_delete_whole} | 整题工作压缩资格={can_compact_whole}'
            )
    lines.append('')

    lines.append('## 3. 工作分段与保护边界（已闭合段可一键 compact_segment_work / delete_segment_work）')
    for segment in editor.state.segments:
        if segment.resolve_message_id is None:
            lines.append(f'- [活跃未闭合段 · 受保护] segment_id={segment.segment_id} | problem_id={segment.problem_id} | focus call_id={segment.focus_call_id}')
    closed_segs_shown = False
    for segment in editor.state.segments:
        if segment.resolve_message_id is None:
            continue
        closed_segs_shown = True
        st = segment_stats.get(segment.segment_id, {})
        prob = problems_by_id.get(segment.problem_id)
        state_note = f'state={prob.state} outcome={prob.outcome}' if prob else 'state=未知'
        total_items = int(st.get('editable_calls', 0)) + int(st.get('editable_msgs', 0))
        seg_tokens = int(st.get('tokens', 0))
        if st.get('protected_hit'):
            eligibility = '触及保护区(不可整段编辑)'
        elif total_items == 0:
            eligibility = '已无剩余可压工作'
        else:
            eligibility = f'可一键 compact_segment_work/delete_segment_work (含{total_items}项工作, 约{seg_tokens} tokens)'
        lines.append(
            f'- segment_id={segment.segment_id} | problem_id={segment.problem_id} ({state_note}) '
            f'| focus={segment.focus_call_id or "(未知)"} | resolve={segment.resolve_call_id or "(未知)"} | {eligibility}'
        )
    if not closed_segs_shown:
        lines.append('- (暂无已闭合分段)')
    lines.append('')

    lines.append('## 4. 保护区之外的工作候选（100% 在保护区外，可直接删/压/改）')
    work_items_shown = False
    for m in editor.staging_messages:
        if m.message_id not in editable_msg_ids:
            continue
        own = msg_ownership[m.message_id]
        pid_label = own.problem_id or '(段外)'
        seg_label = own.segment_id or '(段外)'
        if isinstance(m, CompactionMessage):
            work_items_shown = True
            tokens = estimate_message_tokens(m)
            lines.append(
                f'- [user｜@上下文压缩] message_id={m.message_id} | problem_id={pid_label} | segment_id={seg_label} | tokens≈{tokens}'
            )
        elif isinstance(m, SystemMessage):
            work_items_shown = True
            tokens = estimate_message_tokens(m)
            lines.append(
                f'- [user｜@系统] message_id={m.message_id} | problem_id={pid_label} | segment_id={seg_label} | tokens≈{tokens}'
            )
        elif isinstance(m, AssistantMessage):
            work_items_shown = True
            lines.append(f'- [assistant 纯工作消息] message_id={m.message_id} | problem_id={pid_label} | segment_id={seg_label}')
    for cid, loc in call_locations.items():
        if cid not in editable_call_ids:
            continue
        work_items_shown = True
        lines.append(
            f'- [assistant 工作工具调用 + 配对 tool 结果] call_id={cid} | tool={loc.tool_name} | problem_id={loc.problem_id or "(段外)"} | segment_id={loc.segment_id or "(段外)"}'
        )
    if not work_items_shown:
        lines.append('- (无保护区之外的工作候选)')
    lines.append('')

    lines.append('## 5. 历史通信记录 (可通过 edit_communication 编辑)')
    comm_shown = False
    for m in editor.staging_messages:
        own = msg_ownership.get(m.message_id)
        if own is None or own.in_inherited_prefix or m.message_id in editor.protection.reasons:
            continue
        if type(m) is UserMessage:
            incoming_kind = '@用户'
        elif isinstance(m, RemoteAgentMessage):
            incoming_kind = '@外部Agent'
        elif isinstance(m, LocalAgentMessage):
            incoming_kind = '@本地Agent'
        else:
            continue
        comm_shown = True
        tokens = estimate_message_tokens(m)
        lines.append(
            f'- [user｜{incoming_kind}] message_id={m.message_id} | problem_id={own.problem_id} | tokens≈{tokens}'
        )
    for cid, loc in call_locations.items():
        if loc.in_inherited_prefix or editor._call_is_protected(loc):
            continue
        if loc.tool_name in {'message_user', 'send_agent_message'} or is_lacp_send_message_call(loc.tool_name, loc.params):
            comm_shown = True
            lines.append(
                f'- [assistant 发信工具调用 + 配对 tool 结果] call_id={cid} | tool={loc.tool_name} | problem_id={loc.problem_id}'
            )
    if not comm_shown:
        lines.append('- (无历史可编辑通信记录)')
    lines.append('')

    definition_ids = [
        m.message_id for m in editor.staging_messages if isinstance(m, AgentDefinitionMessage)
    ]
    lines.append('## 6. 保护记录 (禁止编辑；含对应 call_ids 防止误触)')
    if developer_supported:
        lines.append(
            '- 所有 Agent 定义（developer 消息，无可用编辑目标）：不可删除、替换或通过整体操作连带移除'
        )
    else:
        lines.append(
            f'- 所有 Agent 定义（【@Agent定义】user 消息，message_ids={definition_ids}）：不可删除、替换或通过整体操作连带移除'
        )
    if boundary_idx >= 0:
        lines.append(
            f'- 接力边界【@系统】user 消息: message_id={editor.state.inherited_until_message_id}（继承背景整体操作的锚点，不可单条编辑）'
        )
    calls_by_msg_id: dict[str, list[str]] = {}
    for cid, loc in call_locations.items():
        calls_by_msg_id.setdefault(loc.assistant_message_id, []).append(cid)
        if loc.tool_message_index is not None:
            tmid = editor.staging_messages[loc.tool_message_index].message_id
            calls_by_msg_id.setdefault(tmid, []).append(cid)
    for message in editor.protection.records:
        if not isinstance(message, AgentDefinitionMessage):
            msg_cids = calls_by_msg_id.get(message.message_id, [])
            cid_note = f' | call_ids={msg_cids}' if msg_cids else ''
            lines.append(f'- message_id={message.message_id} | reasons={list(editor.protection.reasons[message.message_id])}{cid_note}')
    lines.append('- 平台原生密文压缩项：不可按明文工作消息单条编辑；整题删除时保留')
    lines.append('- 活跃未闭合段（open segment）focus 锚点与未释放子 Agent 的 create_subagent：硬保护；历史已闭合段全部在保护区外')

    lines.append(
        '\n请联合审查工作与沟通依赖，对上述候选按三层价值处理；'
        '当前、挂起、已终结问题、已闭合分段和继承背景均应审阅，完成后提交finish_compaction审核说明。'
        '工具结果会返回实际删除的 call_id/message_id、成对扩展的 expanded_call_ids、部分未通过的 rejected_items、'
        '校准后总 Token 估算与目标差额、新消息的 message_id_map 与 created_messages；后续编辑必须使用工具返回的最新 ID。'
    )
    return '\n'.join(lines)


class T2CompactorRunner:
    """Persistent-conversation runner for T2 context_compactor on a bounded source prefix."""

    def __init__(
        self,
        *,
        llm_request_service,
        local_tool_gateway,
        llm_registry_gateway,
        runtime_gateway,
        repository=None,
        conversation_repository=None,
        event_publisher=None,
    ) -> None:
        self.llm = llm_request_service
        self.tools = local_tool_gateway
        self.registry = llm_registry_gateway
        self.runtime = runtime_gateway
        self.repository = repository
        self.conversations = conversation_repository
        self.event_publisher = event_publisher

    async def _publish_tool_event(
        self,
        context: RuntimeCommunicationContext | None,
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        if self.event_publisher is None or context is None:
            return
        try:
            await self.event_publisher.publish(
                context,
                event_type,
                payload,
                source='t2_compactor',
                correlation_id=payload.get('tool_call_id'),
            )
        except Exception:
            logger.debug('T2 压缩工具事件发布失败: %s', event_type, exc_info=True)

    def _all_tool_ids(self) -> tuple[str, ...]:
        if self.tools is not None and hasattr(self.tools, 'list_tools'):
            # 全集工具（含 public=False 的压缩辅助工具），与主会话顶层 tools 保持一致
            return tuple(
                sorted(
                    item.tool_name
                    for item in self.tools.list_tools(public_only=False, group_by=False)
                )
            )
        return tuple(sorted(COMPACTION_HELPER_TOOL_NAMES))

    def _target_agent_name(self, agent_instance_id: str | None) -> str:
        if not agent_instance_id or self.runtime is None:
            return agent_instance_id or '(未知)'
        try:
            instance = self.runtime.get_agent_instance(agent_instance_id)
        except Exception:
            instance = None
        if instance is None:
            return agent_instance_id
        return getattr(instance, 'agent_definition_id', None) or agent_instance_id

    async def _atarget_agent_name(self, agent_instance_id: str | None) -> str:
        if not agent_instance_id or self.runtime is None:
            return agent_instance_id or '(未知)'
        try:
            instance = await call_runtime_gateway_async(
                self.runtime,
                'aget_agent_instance',
                'get_agent_instance',
                agent_instance_id,
            )
        except Exception:
            instance = None
        if instance is None:
            return agent_instance_id
        return getattr(instance, 'agent_definition_id', None) or agent_instance_id

    def collaboration_snapshot(self, agent_instance_id: str | None) -> dict[str, Any]:
        """Read-only runtime facts; a live lease is not proof of an outstanding task."""
        facts: dict[str, Any] = {
            'unreleased_agents': [],
            'pending_results': 'not_tracked; infer obligations from communication history',
            'availability': 'unknown',
        }
        if self.runtime is None or not agent_instance_id:
            return facts
        try:
            children = self.runtime.list_unreleased_child_agent_instances(agent_instance_id)
            facts['unreleased_agents'] = [
                {'instance_id': child.instance_id, 'definition_id': child.agent_definition_id,
                 'runtime_status': child.status, 'relation': 'child'} for child in children
            ]
            facts['availability'] = 'available'
        except Exception:
            logger.debug('T2 child-lease snapshot unavailable', exc_info=True)
        try:
            parent = self.runtime.get_parent_agent_instance(agent_instance_id)
            if parent is not None:
                facts['unreleased_agents'].append({
                    'instance_id': parent.instance_id, 'definition_id': parent.agent_definition_id,
                    'runtime_status': parent.status, 'relation': 'parent',
                })
        except Exception:
            facts['parent_availability'] = 'unknown'
        try:
            instance = self.runtime.get_agent_instance(agent_instance_id)
            facts['pending_incoming_count'] = len(instance.pending_user_messages)
        except Exception:
            facts['pending_incoming_count'] = None
        facts['unreleased_agents'].sort(key=lambda item: item['instance_id'])
        return facts

    async def acollaboration_snapshot(self, agent_instance_id: str | None) -> dict[str, Any]:
        """Async read-only runtime facts off synchronous SQLite."""
        instance_override = self.__dict__.get('collaboration_snapshot')
        if callable(instance_override):
            return instance_override(agent_instance_id)
        if type(self).collaboration_snapshot is not T2CompactorRunner.collaboration_snapshot:
            return self.collaboration_snapshot(agent_instance_id)
        facts: dict[str, Any] = {
            'unreleased_agents': [],
            'pending_results': 'not_tracked; infer obligations from communication history',
            'availability': 'unknown',
        }
        if self.runtime is None or not agent_instance_id:
            return facts
        try:
            children = await call_runtime_gateway_async(
                self.runtime,
                'alist_unreleased_child_agent_instances',
                'list_unreleased_child_agent_instances',
                agent_instance_id,
            )
            facts['unreleased_agents'] = [
                {'instance_id': child.instance_id, 'definition_id': child.agent_definition_id,
                 'runtime_status': child.status, 'relation': 'child'} for child in children
            ]
            facts['availability'] = 'available'
        except Exception:
            logger.debug('T2 child-lease snapshot unavailable', exc_info=True)
        try:
            parent = await call_runtime_gateway_async(
                self.runtime,
                'aget_parent_agent_instance',
                'get_parent_agent_instance',
                agent_instance_id,
            )
            if parent is not None:
                facts['unreleased_agents'].append({
                    'instance_id': parent.instance_id, 'definition_id': parent.agent_definition_id,
                    'runtime_status': parent.status, 'relation': 'parent',
                })
        except Exception:
            facts['parent_availability'] = 'unknown'
        try:
            instance = await call_runtime_gateway_async(
                self.runtime,
                'aget_agent_instance',
                'get_agent_instance',
                agent_instance_id,
            )
            facts['pending_incoming_count'] = len(instance.pending_user_messages)
        except Exception:
            facts['pending_incoming_count'] = None
        facts['unreleased_agents'].sort(key=lambda item: item['instance_id'])
        return facts

    def _render_system_prompt(
        self,
        editor: T2StagingEditor,
        *,
        agent_instance_id: str | None,
        developer_supported: bool,
    ) -> str:
        """注入目标身份、真实协作状态与索引；问题、保护和统计统一由索引提供。"""
        return render_prompt_template(
            select_context_compactor_prompt(developer_supported=developer_supported),
            {
                'target_agent_name': self._target_agent_name(agent_instance_id),
                'target_instance_id': agent_instance_id or '(未知)',
                'pending_work_and_agents_table': json.dumps(editor.collaboration_context, ensure_ascii=False),
                'history_index': render_t2_compactor_index(editor, developer_supported=developer_supported),
            },
        )

    async def _arender_system_prompt(
        self,
        editor: T2StagingEditor,
        *,
        agent_instance_id: str | None,
        developer_supported: bool,
    ) -> str:
        return render_prompt_template(
            select_context_compactor_prompt(developer_supported=developer_supported),
            {
                'target_agent_name': await self._atarget_agent_name(agent_instance_id),
                'target_instance_id': agent_instance_id or '(未知)',
                'pending_work_and_agents_table': json.dumps(editor.collaboration_context, ensure_ascii=False),
                'history_index': render_t2_compactor_index(editor, developer_supported=developer_supported),
            },
        )

    def _can_persist_t2_conversation(self) -> bool:
        return (
            self.conversations is not None
            and hasattr(self.conversations, 'create')
            and hasattr(self.conversations, 'get')
            and hasattr(self.conversations, 'save')
        )

    async def _repair_interrupted_t2_turn(self, t2_conv: Conversation) -> bool:
        """若上次进程强杀在 AssistantMessage 已落盘但 ToolMessage 未写入时发生，补齐中断结果以恢复会话。"""
        if not t2_conv.messages:
            return False
        last_msg = t2_conv.messages[-1]
        if not isinstance(last_msg, AssistantMessage):
            return False
        tool_uses = [p for p in last_msg.content if isinstance(p, ToolUsePart)]
        if not tool_uses:
            return False
        repaired_results = [
            ToolResultPart(
                tool_use_id=call.tool_use_id,
                is_error=True,
                output=normalize_tool_result_output(
                    '上次压缩进程意外中断，该工具调用未完成执行。请基于当前暂存索引继续检查并编辑。'
                ),
            )
            for call in tool_uses
        ]
        t2_conv.append_message(ToolMessage(results=repaired_results))
        if self._can_persist_t2_conversation():
            await self.conversations.save(t2_conv)
        return True

    async def _evaluate_finish_compaction(
        self,
        editor: T2StagingEditor,
        review_args: dict[str, Any],
        *,
        source_conversation: Conversation,
        tail_messages_after_anchor: Sequence[Message],
        resolved_model: Any,
        fallback_overhead_tokens: int,
        cancellation_checker: Callable[[], bool] | None,
    ) -> tuple[bool, Any]:
        """校验结构与审阅字段，并在异步循环调用线上精确计数 API 验收目标线。"""
        validated = FinishCompactionRequest.model_validate(review_args).model_dump(mode='json')
        errors = editor._staging_errors()
        if errors:
            raise ValueError('; '.join(errors))

        preview_conv = Conversation(
            id=source_conversation.id,
            general_system_prompt_template_id=(
                source_conversation.general_system_prompt_template_id
                or DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID
            ),
            tool_ids=tuple(source_conversation.tool_ids) if source_conversation.tool_ids else self._all_tool_ids(),
            messages=[*editor.staging_messages, *tail_messages_after_anchor],
            provider_state=deepcopy(getattr(source_conversation, 'provider_state', {}) or {}),
        )
        count_fn = getattr(self.llm, 'count_tokens', None)
        has_live_counter = callable(count_fn)
        if has_live_counter:
            count_res = await count_fn(
                LlmTokenCountRequest(
                    conversation=preview_conv,
                    resolved_model=resolved_model,
                    cancellation_checker=cancellation_checker,
                    fallback_overhead_tokens=fallback_overhead_tokens,
                    fallback_fixed_tokens=editor.calibration_fixed_tokens,
                    fallback_message_scale=editor.calibration_message_scale,
                )
            )
            real_tokens = int(count_res.input_tokens)
            measurement_source = str(count_res.measurement_source)
            fallback_reason = count_res.fallback_reason
        else:
            msg_est = sum(estimate_message_tokens(m) for m in preview_conv.messages)
            real_tokens = editor.estimated_total_tokens(msg_est)
            measurement_source = 'calibrated_local_estimate'
            fallback_reason = None

        target = editor.target_budget_tokens
        if has_live_counter and real_tokens > target and editor.finish_reject_count < T2_MAX_FINISH_REJECTS:
            editor.finish_reject_count += 1
            metrics = editor.token_metrics()
            diagnostic = {
                'status': 'rejected_over_target',
                'reason': 'context_above_target_budget',
                'real_input_tokens': real_tokens,
                'target_token_budget': target,
                'measurement_source': measurement_source,
                'fallback_reason': fallback_reason,
                'reject_attempt': editor.finish_reject_count,
                'max_reject_attempts': T2_MAX_FINISH_REJECTS,
                'protected_tokens': metrics['protected_tokens'],
                'editable_candidate_tokens': metrics['editable_candidate_tokens'],
                'message': (
                    f'上下文压缩尚不充分：经 {measurement_source} 测算目标会话完整输入仍为 '
                    f'{real_tokens} tokens，超出目标线 {target} tokens'
                    f'（可编辑候选估算仍占 {metrics["editable_candidate_tokens"]} tokens；'
                    f'第 {editor.finish_reject_count}/{T2_MAX_FINISH_REJECTS} 次打回）。'
                    '请重点复核原样保留的片段：把“有用但掺杂大量过程噪声/无关源码/重复输出”的内容'
                    '使用 compact_segment_work / compact_problem_work / compact_calls / replace_message / edit_communication(replace) '
                    '提纯压缩，并彻底删除已无关内容后，再次调用 finish_compaction。严禁删掉硬约束或精确锚点来凑数。'
                ),
            }
            return False, diagnostic

        if real_tokens <= target:
            quality_status = 'target_met'
        elif real_tokens < editor.high_water_tokens:
            quality_status = 'over_target_below_high_water'
        else:
            quality_status = 'over_high_water_exhausted'

        summary = editor.finish_compaction(review=validated)
        summary['real_input_tokens'] = real_tokens
        summary['measurement_source'] = measurement_source
        summary['fallback_reason'] = fallback_reason
        summary['quality_status'] = quality_status
        summary['finish_reject_count'] = editor.finish_reject_count
        editor.finish_summary = deepcopy(summary)
        return True, deepcopy(summary)

    async def _estimate_entry_calibration(
        self,
        conversation: Conversation,
        resolved_model: Any,
        *,
        initial_local_tokens: int,
        fallback_overhead_tokens: int,
    ) -> tuple[int, float]:
        """计算比例校准参数 (fixed_tokens, message_scale)，确保删除消息时校准总估算等比例下降。"""
        est_fixed_fn = getattr(self.llm, 'estimate_fixed_tokens', None)
        fixed_est: int | None = None
        if callable(est_fixed_fn) and resolved_model is not None:
            try:
                val = await est_fixed_fn(
                    LlmPromptRequest(
                        conversation=conversation,
                        resolved_model=resolved_model,
                    )
                )
                if isinstance(val, int) and val >= 0:
                    fixed_est = val
            except Exception:
                fixed_est = None

        if fixed_est is not None:
            if fallback_overhead_tokens > 0 and initial_local_tokens > 0:
                usage_at_entry = initial_local_tokens + fallback_overhead_tokens
                raw_scale = (usage_at_entry - fixed_est) / initial_local_tokens
                scale = max(0.75, min(2.50, raw_scale))
                fixed_tokens = max(0, min(fixed_est, usage_at_entry))
                return fixed_tokens, round(scale, 4)
            return fixed_est, 1.0
        return max(0, int(fallback_overhead_tokens)), 1.0

    async def run(
        self,
        conversation: Conversation,
        *,
        resolved_model,
        target_budget_tokens: int = 180_000,
        high_water_tokens: int = 350_000,
        task_id: str | None = None,
        agent_instance_id: str | None = None,
        communication_context: RuntimeCommunicationContext | None = None,
        resume_t2_conversation_id: str | None = None,
        until_message_id: str | None = None,
        tail_messages_after_anchor: Sequence[Message] = (),
        fallback_overhead_tokens: int = 0,
        cancellation_checker: Callable[[], bool] | None = None,
        on_t2_conversation_created: Callable[[str], Awaitable[None]] | None = None,
    ) -> tuple[list[Message], FocusState, dict[str, Any]]:
        developer_supported = supports_developer(
            str(getattr(resolved_model, 'api_format', '')), {},
        )
        can_persist = self._can_persist_t2_conversation()
        anchor_id = until_message_id or (conversation.messages[-1].message_id if conversation.messages else None)
        collaboration = await self.acollaboration_snapshot(agent_instance_id)

        if resume_t2_conversation_id and can_persist:
            forked = await self.conversations.get(resume_t2_conversation_id)
            checkpoint = dict(getattr(forked.state, 'focus_state', None) or {})
            editor = T2StagingEditor.from_checkpoint(
                checkpoint,
                collaboration_context=collaboration,
                require_review=True,
            )
            await self._repair_interrupted_t2_turn(forked)
            start_round = editor.rounds + 1
            if self.repository is not None:
                await self.repository.aappend_t2_edit_log(
                    t2_id=editor.job_id,
                    conversation_id=conversation.id,
                    request_round=editor.rounds,
                    tool_name='__t2_resume__',
                    tool_arguments={'t2_conversation_id': forked.id},
                    result={
                        'resumed_at_round': start_round,
                        'staging_revision': editor.revision,
                        'current_tokens': editor.current_tokens(),
                        'finish_reject_count': editor.finish_reject_count,
                    },
                )
        else:
            initial_local = T2StagingEditor._estimate_tokens(conversation.messages)
            cal_fixed, cal_scale = await self._estimate_entry_calibration(
                conversation,
                resolved_model,
                initial_local_tokens=initial_local,
                fallback_overhead_tokens=fallback_overhead_tokens,
            )
            editor = T2StagingEditor(
                conversation,
                target_budget_tokens=target_budget_tokens,
                high_water_tokens=high_water_tokens,
                collaboration_context=collaboration,
                require_review=True,
                calibration_fixed_tokens=cal_fixed,
                calibration_message_scale=cal_scale,
            )
            if self.repository is not None:
                # 审计链：T2 启动标记（含初始水位与预算，便于事后追溯触发条件）
                await self.repository.aappend_t2_edit_log(
                    t2_id=editor.job_id,
                    conversation_id=conversation.id,
                    request_round=0,
                    tool_name='__t2_start__',
                    tool_arguments={},
                    result={
                        'initial_tokens': editor.initial_tokens,
                        'target_token_budget': editor.target_budget_tokens,
                        'high_water_tokens': editor.high_water_tokens,
                        'task_id': task_id,
                        'agent_instance_id': agent_instance_id,
                        'message_count': len(editor.staging_messages),
                    },
                )
            forked = Conversation(
                id='conv_t2_' + uuid.uuid4().hex,
                general_system_prompt_template_id=(
                    conversation.general_system_prompt_template_id
                    or DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID
                ),
                tool_ids=(
                    tuple(dict.fromkeys((*conversation.tool_ids, *T2_HELPER_TOOL_NAMES)))
                    if conversation.tool_ids else self._all_tool_ids()
                ),
            )
            for message in deepcopy(conversation.messages):
                forked.append_message(message)

            forked.append_message(
                AgentDefinitionMessage(agent_definition_id='context_compactor')
            )
            forked.append_message(
                UserMessage(
                    content=[TextPart(text=render_t2_compactor_index(
                        editor, developer_supported=developer_supported,
                    ))]
                )
            )
            forked.state.focus_state = editor.export_checkpoint(
                source_conversation_id=conversation.id,
                until_message_id=anchor_id,
            )
            if can_persist:
                await self.conversations.create(
                    forked,
                    task_id=task_id or conversation.id,
                    thread_id=f't2:{conversation.id}',
                    agent_id='context_compactor',
                    agent_instance_id=f't2:{agent_instance_id or conversation.id}',
                )
                if on_t2_conversation_created is not None:
                    await on_t2_conversation_created(forked.id)
            start_round = 1

        token = current_t2_compactor_editor.set(editor)
        try:
            for request_round in range(max(1, start_round), T2_MAX_REQUEST_ROUNDS + 1):
                if cancellation_checker is not None and cancellation_checker():
                    raise LlmRequestCancelled('T2 compaction cancelled.')
                editor.rounds = request_round
                render_opts: dict[str, object] = {
                    'helper_agent_definitions': {
                        'context_compactor': {
                            'id': 'context_compactor',
                            'name': 'context_compactor',
                            'description': 'T2 全局上下文压缩器',
                            'system_prompt': await self._arender_system_prompt(
                                editor,
                                agent_instance_id=agent_instance_id,
                                developer_supported=developer_supported,
                            ),
                            'allowed_tools': ('edit_work', 'edit_communication', 'finish_compaction'),
                        }
                    }
                }
                if task_id:
                    render_opts['prompt_cache_key'] = task_id

                llm_call_id = f'llm-call-{uuid.uuid4().hex}'
                response = await self.llm.send_prompt(
                    LlmPromptRequest(
                        conversation=forked,
                        resolved_model=resolved_model,
                        render_options=render_opts,
                        communication_context=communication_context,
                        purpose=T2_LLM_PURPOSE,
                        llm_call_id=llm_call_id,
                        cancellation_checker=cancellation_checker,
                    )
                )
                assistant = response.assistant_message
                accept_prompt_response(forked, response)
                if can_persist:
                    forked.state.focus_state = editor.export_checkpoint(
                        source_conversation_id=conversation.id,
                        until_message_id=anchor_id,
                    )
                    await self.conversations.save(forked)

                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    forked.append_message(
                        UserMessage(
                            content=[
                                TextPart(
                                    text=f'请使用 edit_work / edit_communication 压缩上下文后调用 finish_compaction。剩余 {T2_MAX_REQUEST_ROUNDS - request_round} 次请求。'
                                )
                            ]
                        )
                    )
                    if can_persist:
                        forked.state.focus_state = editor.export_checkpoint(
                            source_conversation_id=conversation.id,
                            until_message_id=anchor_id,
                        )
                        await self.conversations.save(forked)
                    continue

                results = []
                for call in calls:
                    tool_params = arguments(call.input)
                    await self._publish_tool_event(
                        communication_context,
                        'tool.call.started',
                        {
                            'tool_call_id': call.tool_use_id,
                            'tool_name': call.name,
                            'title': call.name,
                            'source': 'local',
                            'tool_source': 'local',
                            'input': tool_params,
                            'llm_call_id': llm_call_id,
                            'llm_request_id': response.llm_request_id,
                        },
                    )
                    tool_started_at = time.perf_counter()
                    try:
                        invalid = (
                            forked.provider_state.get('normalization_diagnostics', {})
                            .get(assistant.message_id, {})
                        )
                        if call.tool_use_id in invalid:
                            raise ValueError(invalid[call.tool_use_id])
                        if len(calls) != 1:
                            raise ValueError('T2 tools must be called one at a time')
                        if call.name not in T2_HELPER_TOOL_NAMES:
                            raise PermissionError('Only context_compactor tools are allowed')
                        if editor.finished:
                            raise ValueError('Compaction already finished')
                        if call.name == 'finish_compaction':
                            success, output = await self._evaluate_finish_compaction(
                                editor,
                                tool_params,
                                source_conversation=conversation,
                                tail_messages_after_anchor=tail_messages_after_anchor,
                                resolved_model=resolved_model,
                                fallback_overhead_tokens=fallback_overhead_tokens,
                                cancellation_checker=cancellation_checker,
                            )
                        else:
                            result = await self.tools.execute_tool(
                                ToolExecuteRequest(
                                    tool_name=call.name,
                                    params=tool_params,
                                    request_id=call.tool_use_id,
                                    task_id=task_id or '',
                                    agent_instance_id=agent_instance_id or '',
                                    conversation_id=forked.id,
                                )
                            )
                            output = result.output if result.success else result.error_message
                            success = result.success
                    except LlmRequestCancelled:
                        raise
                    except Exception as exc:
                        output, success = str(exc), False
                        await self._publish_tool_event(
                            communication_context,
                            'tool.call.failed',
                            {
                                'tool_call_id': call.tool_use_id,
                                'tool_name': call.name,
                                'source': 'local',
                                'tool_source': 'local',
                                'error_type': exc.__class__.__name__,
                                'error_message': str(exc),
                                'duration_ms': int((time.perf_counter() - tool_started_at) * 1000),
                                'llm_call_id': llm_call_id,
                                'llm_request_id': response.llm_request_id,
                            },
                        )
                    else:
                        await self._publish_tool_event(
                            communication_context,
                            'tool.call.completed',
                            {
                                'tool_call_id': call.tool_use_id,
                                'tool_name': call.name,
                                'source': 'local',
                                'tool_source': 'local',
                                'success': success,
                                'duration_ms': int((time.perf_counter() - tool_started_at) * 1000),
                                'result_preview': {'output': _preview_text(output)},
                                'error_message': None if success else _preview_text(output, 500),
                                'llm_call_id': llm_call_id,
                                'llm_request_id': response.llm_request_id,
                            },
                        )
                    if self.repository is not None:
                        # 审计链：逐轮记录 T2 编辑工具的请求与结果（含 created_messages 的来源 call_ids）
                        await self.repository.aappend_t2_edit_log(
                            t2_id=editor.job_id,
                            conversation_id=conversation.id,
                            request_round=request_round,
                            tool_name=call.name,
                            tool_arguments=arguments(call.input),
                            result={'success': success, 'output': output},
                        )
                    results.append(
                        ToolResultPart(
                            tool_use_id=call.tool_use_id,
                            is_error=not success,
                            output=normalize_tool_result_output(output),
                        )
                    )
                forked.append_message(ToolMessage(results=results))
                if can_persist:
                    forked.state.focus_state = editor.export_checkpoint(
                        source_conversation_id=conversation.id,
                        until_message_id=anchor_id,
                    )
                    await self.conversations.save(forked)
                if editor.finished:
                    summary = editor.finish_compaction()
                    if can_persist:
                        summary['t2_conversation_id'] = forked.id
                    if self.repository is not None:
                        # 审计链：提交摘要（token 前后值、staging 版本、budget_met、real_input_tokens）
                        await self.repository.aappend_t2_edit_log(
                            t2_id=editor.job_id,
                            conversation_id=conversation.id,
                            request_round=request_round,
                            tool_name='__t2_commit__',
                            tool_arguments={},
                            result=summary,
                        )
                    return editor.staging_messages, editor.state, summary

            # Safety exit, not a successful semantic review.
            summary = editor.finish_compaction(limit_reached=True)
            if can_persist:
                summary['t2_conversation_id'] = forked.id
            if self.repository is not None:
                await self.repository.aappend_t2_edit_log(
                    t2_id=editor.job_id,
                    conversation_id=conversation.id,
                    request_round=T2_MAX_REQUEST_ROUNDS,
                    tool_name='__t2_commit__',
                    tool_arguments={},
                    result={**summary, 'note': 'timeout_fallback_without_explicit_finish'},
                )
            return editor.staging_messages, editor.state, summary
        finally:
            current_t2_compactor_editor.reset(token)
