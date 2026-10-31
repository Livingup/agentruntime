"""T2 (context_compactor) global context compaction staging editor and runner."""
from __future__ import annotations

from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
import json
import re
import uuid
from typing import Any

from .inner_brain_binding import current_t2_compactor_editor
from .inner_brain_prompt import CONTEXT_COMPACTOR_PROMPT
from .inner_brain_tools import COMPACTION_HELPER_TOOL_NAMES, T2_HELPER_TOOL_NAMES
from .models import FocusState, Problem, ProblemSegment
from .protocol_check import check_messages
from .retention_policy import (
    apply_unified_assistant_message_rule_to_message,
    get_part_call_id,
    is_communication_or_topology_call,
    is_lacp_send_message_call,
)
from .unit_slicer import arguments, output_text, unit_hash
from agent_runtime.conversation_message.message.context_token_estimator import (
    estimate_message_tokens,
)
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
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
    VideoPart,
)
from agent_runtime.conversation_message.message.tool_result_output import (
    normalize_tool_result_output,
)
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
from agent_runtime.prompt_template.runtime_templates import (
    GENERAL_TEMPLATE_ID as DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
)
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

_MEDIA_PART_TYPES = (ImagePart, PdfPart, AudioPart, VideoPart)
_FOCUS_RE = re.compile(r'已设定焦点 (\S+)')
_AGENT_ID_RE = re.compile(r'"agent_id"\s*:\s*"([^"]+)"|agent_id[=\s:]+([A-Za-z0-9_-]+)')
_T1_HEADER_RE = re.compile(r'problem_id=([^\s|\]]+)')
_COMM_SUMMARY_PEER_RE = re.compile(r'\[通信记录摘要\s*\|[^|\]]*\|\s*对象=([^\s|\]]+)\]')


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


def _extract_media_parts(parts: Sequence[Any], retain_ids: set[str]) -> list[Any]:
    if not retain_ids:
        return []
    found = []
    seen: set[str] = set()
    for item in parts:
        res_id = getattr(item, 'resource_id', None)
        if isinstance(item, _MEDIA_PART_TYPES) and res_id in retain_ids and res_id not in seen:
            found.append(deepcopy(item))
            seen.add(res_id)
    return found


def _extract_subagent_id_from_create(params: dict[str, Any], result_part: ToolResultPart | None) -> str | None:
    if False:
        return params['agent_id'].strip()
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
        target_budget_tokens: int = 200_000,
        job_id: str | None = None,
    ) -> None:
        self.conversation_id = conversation.id
        self.job_id = job_id or ('t2_' + uuid.uuid4().hex)
        self.target_budget_tokens = max(1, int(target_budget_tokens))
        self.staging_messages: list[Message] = deepcopy(list(conversation.messages))
        self.state: FocusState = FocusState.from_dict(deepcopy(conversation.state.focus_state))
        self.initial_tokens: int = self._estimate_tokens(self.staging_messages)
        self.finished: bool = False
        self.rounds: int = 0

    @staticmethod
    def _estimate_tokens(messages: Sequence[Message]) -> int:
        return sum(estimate_message_tokens(m) for m in messages)

    def current_tokens(self) -> int:
        return self._estimate_tokens(self.staging_messages)

    def _boundary_index(self) -> int:
        boundary_id = self.state.inherited_until_message_id
        if not boundary_id:
            return -1
        return next(
            (i for i, m in enumerate(self.staging_messages) if m.message_id == boundary_id),
            -1,
        )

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
    ) -> None:
        if not call_ids_to_delete:
            return
        deleted_tool_use_ids: set[str] = set()
        deleted_hosted_call_ids: set[str] = set()
        affected_assistant_ids: set[str] = set()

        for cid in call_ids_to_delete:
            loc = call_locations.get(cid)
            if loc is None:
                continue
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
                    new_messages.append(new_asst)
                    if isinstance(tool_msg, ToolMessage):
                        rem_results = tuple(
                            r for r in tool_msg.results if r.tool_use_id not in deleted_tool_use_ids
                        )
                        if rem_results:
                            if rem_results != tool_msg.results:
                                tool_msg = self._reid_message(replace(tool_msg, results=rem_results))
                            new_messages.append(tool_msg)
                i += 2 if has_tool_msg else 1
                continue
            new_messages.append(msg)
            i += 1
        self.staging_messages = new_messages

    def _reid_message(self, message: Message) -> Message:
        digest = unit_hash((message,))
        new_id = 'msg_' + uuid.uuid5(
            uuid.NAMESPACE_URL, f'{self.job_id}:{message.message_id}:{digest}'
        ).hex
        return replace(message, message_id=new_id)

    def _cleanup_released_subagents_with_no_communications(self) -> None:
        """Auto-delete create_subagent + end_subagent for released subagents with 0 remaining communications."""
        call_locations, _, _, _ = self._build_index()
        create_by_agent: dict[str, str] = {}
        end_by_agent: dict[str, str] = {}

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
                        end_by_agent[aid] = cid
                aid = ''
                if aid:
                    end_by_agent[aid] = cid

        released_agents = set(create_by_agent) & set(end_by_agent)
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

        to_delete: set[str] = set()
        for aid in released_agents - agents_with_comm:
            create_cid = create_by_agent[aid]
            end_cid = end_by_agent[aid]
            if not call_locations[create_cid].in_active_segment and not call_locations[end_cid].in_active_segment:
                to_delete.add(create_cid)
                to_delete.add(end_cid)

        if to_delete:
            self._delete_call_ids_from_messages(to_delete, call_locations)

    def edit_work(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        if self.finished:
            raise ValueError('Compaction already finished')
        tokens_before = self.current_tokens()
        applied: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []

        for op_index, raw_op in enumerate(operations or ()):
            op_type = str(raw_op.get('op') or '').strip()
            snapshot_msgs = deepcopy(self.staging_messages)
            snapshot_state = deepcopy(self.state)
            try:
                reason = self._apply_single_work_op(op_type, raw_op)
                if reason is not None:
                    self.staging_messages = snapshot_msgs
                    self.state = snapshot_state
                    rejected.append(
                        {
                            'op_index': op_index,
                            'op': op_type,
                            'target': raw_op.get('problem_ids') or raw_op.get('problem_id') or raw_op.get('call_ids') or raw_op.get('message_id'),
                            'reason': reason,
                        }
                    )
                else:
                    errors = check_messages(self.staging_messages)
                    if errors:
                        self.staging_messages = snapshot_msgs
                        self.state = snapshot_state
                        rejected.append(
                            {
                                'op_index': op_index,
                                'op': op_type,
                                'target': raw_op.get('problem_ids') or raw_op.get('problem_id') or raw_op.get('call_ids') or raw_op.get('message_id'),
                                'reason': 'protocol_violation',
                            }
                        )
                    else:
                        applied.append({'op_index': op_index, 'op': op_type})
            except Exception:
                self.staging_messages = snapshot_msgs
                self.state = snapshot_state
                rejected.append(
                    {
                        'op_index': op_index,
                        'op': op_type,
                        'target': raw_op.get('problem_ids') or raw_op.get('problem_id') or raw_op.get('call_ids') or raw_op.get('message_id'),
                        'reason': 'invalid_arguments',
                    }
                )

        tokens_after = self.current_tokens()
        return {
            'applied': applied,
            'rejected': rejected,
            'tokens_before': tokens_before,
            'tokens_after': tokens_after,
            'target_budget_tokens': self.target_budget_tokens,
            'budget_met': tokens_after <= self.target_budget_tokens,
        }

    def _apply_single_work_op(self, op_type: str, op: dict[str, Any]) -> str | None:
        call_locations, msg_ownership, problems_by_id, seg_pairs = self._build_index()

        if op_type == 'delete_problem_work':
            raw_pids = op.get('problem_ids') or ([op.get('problem_id')] if op.get('problem_id') else [])
            pids = [str(p).strip() for p in (raw_pids if isinstance(raw_pids, list) else [raw_pids]) if str(p).strip()]
            if not pids:
                return 'target_not_found'
            for pid in pids:
                if pid not in problems_by_id:
                    return 'target_not_found'
                prob = problems_by_id[pid]
                if prob.state == 'open' or pid == self.state.current_problem_id:
                    return 'active_problem_protected'
                if prob.state == 'shelved' or prob.outcome == 'shelved':
                    return 'problem_not_terminal'
                if not self._is_problem_terminal(pid, problems_by_id):
                    return 'problem_not_terminal'
            pid_set = set(pids)
            for _unused_check in ():
                return 'target_not_found'

            # Collect all read/write/focus/resolve call_ids for this problem
            calls_to_delete: set[str] = set()
            for cid, loc in call_locations.items():
                if loc.problem_id in pid_set and not loc.in_inherited_prefix and not loc.in_active_segment:
                    if not is_communication_or_topology_call(loc.tool_name, loc.params):
                        calls_to_delete.add(cid)

            self._delete_call_ids_from_messages(calls_to_delete, call_locations)
            # Also delete T1/T2 work CompactionMessages, non-boundary SystemMessages, and pure-text AssistantMessages for pid
            _, msg_ownership_after, _, _ = self._build_index()
            filtered_msgs: list[Message] = []
            for m in self.staging_messages:
                own = msg_ownership_after.get(m.message_id)
                if own and own.problem_id in pid_set and not own.in_inherited_prefix and not own.in_active_segment:
                    if isinstance(m, CompactionMessage):
                        text = output_text(m.content) or ''
                        if not text.startswith('[通信记录摘要'):
                            continue
                    elif isinstance(m, SystemMessage) and not own.is_boundary:
                        continue
                    elif isinstance(m, AssistantMessage):
                        if not any(isinstance(p, (ToolUsePart, HostedToolPart)) for p in m.content):
                            continue
                filtered_msgs.append(m)
            self.staging_messages = filtered_msgs
            self._cleanup_released_subagents_with_no_communications()
            return None

        if op_type == 'delete_calls':
            raw_cids = op.get('call_ids')
            if not isinstance(raw_cids, list) or not raw_cids:
                return 'invalid_arguments'
            cids = [str(c).strip() for c in raw_cids if str(c).strip()]
            if not cids:
                return 'invalid_arguments'
            expanded_cids: set[str] = set()
            for cid in cids:
                loc = call_locations.get(cid)
                if loc is None:
                    return 'target_not_found'
                if loc.in_inherited_prefix:
                    return 'protected_target'
                if loc.in_active_segment:
                    return 'active_problem_protected'
                if is_communication_or_topology_call(loc.tool_name, loc.params):
                    return 'protected_target'
                if loc.tool_name in {'focus', 'resolve'}:
                    if not self._is_problem_terminal(loc.problem_id, problems_by_id):
                        return 'protected_target'
                    # Paired expansion for focus/resolve of the same segment
                    for f_cid, r_cid in seg_pairs.get(loc.problem_id or '', ()):
                        if cid in {f_cid, r_cid}:
                            if f_cid:
                                expanded_cids.add(f_cid)
                            if r_cid:
                                expanded_cids.add(r_cid)
                expanded_cids.add(cid)
            self._delete_call_ids_from_messages(expanded_cids, call_locations)
            return None

        if op_type == 'compact_calls':
            raw_cids = op.get('call_ids')
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            retain_ids = {str(r).strip() for r in (op.get('retain_resource_ids') or ()) if str(r).strip()}
            if not isinstance(raw_cids, list) or not raw_cids or not replacement_content:
                return 'invalid_arguments'
            cids = [str(c).strip() for c in raw_cids if str(c).strip()]
            if not cids:
                return 'invalid_arguments'

            locs: list[_CallLocation] = []
            for cid in cids:
                loc = call_locations.get(cid)
                if loc is None:
                    return 'target_not_found'
                if loc.in_inherited_prefix:
                    return 'protected_target'
                if loc.in_active_segment:
                    return 'active_problem_protected'
                if loc.tool_name in {'focus', 'resolve'} or is_communication_or_topology_call(loc.tool_name, loc.params):
                    return 'protected_target'
                locs.append(loc)

            # Must belong to the same closed problem/segment
            seg_keys = {(l.problem_id, l.segment_id) for l in locs}
            if len(seg_keys) > 1:
                return 'cross_segment_not_allowed'

            # Extract retained media from the target tool results
            retained_media = []
            target_tuids = {l.tool_use_id for l in locs if l.tool_use_id}
            if retain_ids and target_tuids:
                for m in self.staging_messages:
                    if isinstance(m, ToolMessage):
                        for r in m.results:
                            if r.tool_use_id in target_tuids:
                                retained_media.extend(_extract_media_parts(r.output, retain_ids))

            first_loc = min(locs, key=lambda l: l.assistant_index)
            anchor_asst_id = first_loc.assistant_message_id
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *retained_media),
            )
            # Insert compaction message right before the first target assistant message, then delete the target calls
            idx = next(
                (i for i, m in enumerate(self.staging_messages) if m.message_id == anchor_asst_id),
                None,
            )
            if idx is None:
                return 'target_not_found'
            self.staging_messages.insert(idx, comp_msg)
            call_locations_updated, _, _, _ = self._build_index()
            self._delete_call_ids_from_messages(set(cids), call_locations_updated)
            return None

        if op_type in {'delete_message', 'replace_message'}:
            mid = str(op.get('message_id') or '').strip()
            if not mid or mid not in msg_ownership:
                return 'target_not_found'
            own = msg_ownership[mid]
            if own.in_inherited_prefix or own.is_boundary:
                return 'protected_target'
            if own.in_active_segment:
                return 'active_problem_protected'
            target_msg = self.staging_messages[own.index]
            if not isinstance(target_msg, (CompactionMessage, SystemMessage)):
                return 'protected_target'
            if op_type == 'delete_message':
                self.staging_messages.pop(own.index)
                return None
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not replacement_content:
                return 'invalid_arguments'
            retain_ids = {str(r).strip() for r in (op.get('retain_resource_ids') or ()) if str(r).strip()}
            retained_media = _extract_media_parts(target_msg.content, retain_ids)
            self.staging_messages[own.index] = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content), *retained_media),
            )
            return None

        if op_type == 'replace_inherited_background':
            replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
            if not replacement_content:
                return 'invalid_arguments'
            boundary_idx = self._boundary_index()
            if boundary_idx < 0:
                return 'no_inherited_background'
            prefix_head: list[Message] = []
            if boundary_idx > 0 and isinstance(self.staging_messages[0], AgentDefinitionMessage):
                prefix_head.append(self.staging_messages[0])
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=replacement_content),),
            )
            self.staging_messages = [
                *prefix_head,
                comp_msg,
                *self.staging_messages[boundary_idx:],
            ]
            return None

        if op_type == 'delete_inherited_background':
            boundary_idx = self._boundary_index()
            if boundary_idx < 0:
                return 'no_inherited_background'
            self.staging_messages = self.staging_messages[boundary_idx + 1 :]
            self.state = replace(self.state, inherited_until_message_id=None)
            return None

        return 'invalid_arguments'

    def edit_communication(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        if self.finished:
            raise ValueError('Compaction already finished')
        tokens_before = self.current_tokens()
        applied: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []

        for op_index, raw_op in enumerate(operations or ()):
            op_type = str(raw_op.get('op') or '').strip()
            snapshot_msgs = deepcopy(self.staging_messages)
            snapshot_state = deepcopy(self.state)
            try:
                reason = self._apply_single_comm_op(op_type, raw_op)
                if reason is not None:
                    self.staging_messages = snapshot_msgs
                    self.state = snapshot_state
                    rejected.append(
                        {
                            'op_index': op_index,
                            'op': op_type,
                            'target': raw_op.get('message_id') or raw_op.get('call_id'),
                            'reason': reason,
                        }
                    )
                else:
                    errors = check_messages(self.staging_messages)
                    if errors:
                        self.staging_messages = snapshot_msgs
                        self.state = snapshot_state
                        rejected.append(
                            {
                                'op_index': op_index,
                                'op': op_type,
                                'target': raw_op.get('message_id') or raw_op.get('call_id'),
                                'reason': 'protocol_violation',
                            }
                        )
                    else:
                        applied.append({'op_index': op_index, 'op': op_type})
            except Exception:
                self.staging_messages = snapshot_msgs
                self.state = snapshot_state
                rejected.append(
                    {
                        'op_index': op_index,
                        'op': op_type,
                        'target': raw_op.get('message_id') or raw_op.get('call_id'),
                        'reason': 'invalid_arguments',
                    }
                )

        tokens_after = self.current_tokens()
        return {
            'applied': applied,
            'rejected': rejected,
            'tokens_before': tokens_before,
            'tokens_after': tokens_after,
            'target_budget_tokens': self.target_budget_tokens,
            'budget_met': tokens_after <= self.target_budget_tokens,
        }

    def _apply_single_comm_op(self, op_type: str, op: dict[str, Any]) -> str | None:
        if op_type not in {'delete', 'replace'}:
            return 'invalid_arguments'
        mid = str(op.get('message_id') or '').strip()
        cid = str(op.get('call_id') or '').strip()
        if bool(mid) == bool(cid):
            return 'invalid_arguments'

        call_locations, msg_ownership, _, _ = self._build_index()
        retain_ids = {str(r).strip() for r in (op.get('retain_resource_ids') or ()) if str(r).strip()}
        replacement_content = str(op.get('replacement_content') or op.get('new_content') or '').strip()
        if op_type == 'replace' and not replacement_content:
            return 'invalid_arguments'

        if mid:
            if mid not in msg_ownership:
                return 'target_not_found'
            own = msg_ownership[mid]
            if own.in_inherited_prefix or own.is_boundary:
                return 'protected_target'
            if own.in_active_segment:
                return 'active_problem_protected'
            target_msg = self.staging_messages[own.index]
            if not isinstance(target_msg, (UserMessage, LocalAgentMessage, RemoteAgentMessage)):
                return 'protected_target'

            if op_type == 'delete':
                self.staging_messages.pop(own.index)
            else:
                orig_type = target_msg.TYPE
                peer = 'user'
                if isinstance(target_msg, (LocalAgentMessage, RemoteAgentMessage)):
                    peer = (getattr(target_msg, 'sender_instance_id', '') or getattr(target_msg, 'sender_id', '') or target_msg.sender_name or 'agent').strip()
                retained_media = _extract_media_parts(target_msg.content, retain_ids)
                summary_text = f'[通信记录摘要 | 原类型={orig_type} | 对象={peer}]\n{replacement_content}'
                self.staging_messages[own.index] = CompactionMessage(
                    message_id='msg_' + uuid.uuid4().hex,
                    content=(TextPart(text=summary_text), *retained_media),
                )
            self._cleanup_released_subagents_with_no_communications()
            return None

        # Target is a call_id
        loc = call_locations.get(cid)
        if loc is None:
            return 'target_not_found'
        if loc.in_inherited_prefix:
            return 'protected_target'
        if loc.in_active_segment:
            return 'active_problem_protected'
        # create_subagent and end_subagent are automatically managed, never directly edited
        if loc.tool_name in {'create_subagent', 'end_subagent'}:
            return 'protected_target'
        is_comm_call = (
            loc.tool_name in {'message_user', 'send_agent_message'}
            or is_lacp_send_message_call(loc.tool_name, loc.params)
        )
        if not is_comm_call:
            return 'protected_target'

        if op_type == 'replace':
            peer = 'user'
            orig_type = loc.tool_name
            if loc.tool_name == 'send_agent_message':
                peer = str(loc.params.get('to_agent_instance_id') or loc.params.get('recipient') or loc.params.get('agent_id') or 'subagent').strip()
            elif is_lacp_send_message_call(loc.tool_name, loc.params):
                orig_type = 'lacp_send_message'
                peer = str(loc.params.get('target_agent_id') or loc.params.get('recipient') or 'remote_agent').strip()

            retained_media = []
            if retain_ids and loc.tool_message_index is not None:
                tmsg = self.staging_messages[loc.tool_message_index]
                if isinstance(tmsg, ToolMessage):
                    for r in tmsg.results:
                        if r.tool_use_id == loc.tool_use_id:
                            retained_media.extend(_extract_media_parts(r.output, retain_ids))

            summary_text = f'[通信记录摘要 | 原类型={orig_type} | 对象={peer}]\n{replacement_content}'
            comp_msg = CompactionMessage(
                message_id='msg_' + uuid.uuid4().hex,
                content=(TextPart(text=summary_text), *retained_media),
            )
            self.staging_messages.insert(loc.assistant_index, comp_msg)
            call_locations, _, _, _ = self._build_index()

        self._delete_call_ids_from_messages({cid}, call_locations)
        self._cleanup_released_subagents_with_no_communications()
        return None

    def finish_compaction(self) -> dict[str, Any]:
        errors = check_messages(self.staging_messages)
        if errors:
            raise ValueError('; '.join(errors))
        self.finished = True
        tokens_after = self.current_tokens()
        return {
            'status': 'committed',
            'tokens_before': self.initial_tokens,
            'tokens_after': tokens_after,
            'target_budget_tokens': self.target_budget_tokens,
            'budget_met': tokens_after <= self.target_budget_tokens,
        }


def render_t2_compactor_index(editor: T2StagingEditor) -> str:
    """Render the structured T2 compaction index and instructions for context_compactor."""
    call_locations, msg_ownership, problems_by_id, _ = editor._build_index()
    boundary_idx = editor._boundary_index()

    lines = [
        '当前会话上下文已达到高水位阈值，请使用 T2 全局上下文压缩工具（edit_work、edit_communication、finish_compaction）将上下文压缩至目标预算以下。',
        f'- 当前上下文 Tokens: {editor.initial_tokens}',
        f'- 目标预算 Tokens (target_budget_tokens): {editor.target_budget_tokens}',
        f'- 当前进行中的焦点问题 (完全受保护，禁止修改): {editor.state.current_problem_id or "(无)"}',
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
            can_delete_whole = p.state == 'closed' and p.outcome in {'solved', 'unsolvable', 'obsolete'}
            lines.append(
                f'- problem_id={p.problem_id} | title="{p.title}" | state={p.state} | outcome={p.outcome} '
                f'| conclusion="{p.conclusion or ""}" | 允许 delete_problem_work={can_delete_whole}'
            )
    lines.append('')

    lines.append('## 3. 已闭合问题段内的可编辑工作项')
    work_items_shown = False
    for m in editor.staging_messages:
        own = msg_ownership.get(m.message_id)
        if own is None or own.in_inherited_prefix or own.in_active_segment or own.is_boundary:
            continue
        if isinstance(m, CompactionMessage):
            work_items_shown = True
            tokens = estimate_message_tokens(m)
            lines.append(
                f'- [CompactionMessage] message_id={m.message_id} | problem_id={own.problem_id} | tokens≈{tokens}'
            )
        elif isinstance(m, SystemMessage):
            work_items_shown = True
            tokens = estimate_message_tokens(m)
            lines.append(
                f'- [SystemMessage] message_id={m.message_id} | problem_id={own.problem_id} | tokens≈{tokens}'
            )
    for cid, loc in call_locations.items():
        if loc.in_inherited_prefix or loc.in_active_segment:
            continue
        if is_communication_or_topology_call(loc.tool_name, loc.params):
            continue
        work_items_shown = True
        lines.append(
            f'- [ToolCall] call_id={cid} | tool={loc.tool_name} | problem_id={loc.problem_id}'
        )
    if not work_items_shown:
        lines.append('- (无已闭合问题段工作项)')
    lines.append('')

    lines.append('## 4. 历史通信记录 (可通过 edit_communication 编辑)')
    comm_shown = False
    for m in editor.staging_messages:
        own = msg_ownership.get(m.message_id)
        if own is None or own.in_inherited_prefix or own.in_active_segment:
            continue
        if isinstance(m, (UserMessage, LocalAgentMessage, RemoteAgentMessage)):
            comm_shown = True
            tokens = estimate_message_tokens(m)
            lines.append(
                f'- [{m.TYPE}] message_id={m.message_id} | problem_id={own.problem_id} | tokens≈{tokens}'
            )
    for cid, loc in call_locations.items():
        if loc.in_inherited_prefix or loc.in_active_segment:
            continue
        if loc.tool_name in {'message_user', 'send_agent_message'} or is_lacp_send_message_call(loc.tool_name, loc.params):
            comm_shown = True
            lines.append(
                f'- [CommToolCall] call_id={cid} | tool={loc.tool_name} | problem_id={loc.problem_id}'
            )
    if not comm_shown:
        lines.append('- (无历史可编辑通信记录)')

    lines.append(
        '\n请通过 edit_work 和/或 edit_communication 批量清理不再需要的已终结问题工作过程、进一步浓缩已挂起/已终结问题的 T1 摘要或历史通信，完成后调用 finish_compaction 提交。'
    )
    return '\n'.join(lines)


class T2CompactorRunner:
    """Synchronous-blocking runner for T2 context_compactor on a forked prefix."""

    def __init__(
        self,
        *,
        llm_request_service,
        local_tool_gateway,
        llm_registry_gateway,
        runtime_gateway,
    ) -> None:
        self.llm = llm_request_service
        self.tools = local_tool_gateway
        self.registry = llm_registry_gateway
        self.runtime = runtime_gateway

    def _all_tool_ids(self) -> tuple[str, ...]:
        if self.tools is not None and hasattr(self.tools, 'list_tools'):
            return tuple(sorted(item.tool_name for item in self.tools.list_tools()))
        return tuple(sorted(COMPACTION_HELPER_TOOL_NAMES))

    async def run(
        self,
        conversation: Conversation,
        *,
        resolved_model,
        target_budget_tokens: int = 200_000,
        task_id: str | None = None,
        agent_instance_id: str | None = None,
    ) -> tuple[list[Message], FocusState, dict[str, Any]]:
        editor = T2StagingEditor(
            conversation,
            target_budget_tokens=target_budget_tokens,
        )
        forked = Conversation(
            id='conv_t2_' + uuid.uuid4().hex,
            general_system_prompt_template_id=DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
            tool_ids=conversation.tool_ids or self._all_tool_ids(),
        )
        for message in deepcopy(conversation.messages):
            forked.append_message(message)

        forked.append_message(
            AgentDefinitionMessage(agent_definition_id='context_compactor')
        )
        forked.append_message(
            UserMessage(
                content=[TextPart(text=render_t2_compactor_index(editor))]
            )
        )

        token = current_t2_compactor_editor.set(editor)
        try:
            for request_round in range(1, 31):
                editor.rounds = request_round
                render_opts: dict[str, object] = {
                    'helper_agent_definitions': {
                        'context_compactor': {
                            'id': 'context_compactor',
                            'name': 'context_compactor',
                            'description': 'T2 全局上下文压缩器',
                            'system_prompt': CONTEXT_COMPACTOR_PROMPT,
                            'allowed_tools': ('edit_work', 'edit_communication', 'finish_compaction'),
                        }
                    }
                }
                if task_id:
                    render_opts['prompt_cache_key'] = task_id

                response = await self.llm.send_prompt(
                    LlmPromptRequest(
                        conversation=forked,
                        resolved_model=resolved_model,
                        render_options=render_opts,
                    )
                )
                assistant = response.assistant_message
                accept_prompt_response(forked, response)
                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    forked.append_message(
                        UserMessage(
                            content=[
                                TextPart(
                                    text=f'请使用 edit_work / edit_communication 压缩上下文后调用 finish_compaction。剩余 {30 - request_round} 次请求。'
                                )
                            ]
                        )
                    )
                    continue

                results = []
                for call in calls:
                    try:
                        invalid = (
                            forked.provider_state.get('normalization_diagnostics', {})
                            .get(assistant.message_id, {})
                        )
                        if call.tool_use_id in invalid:
                            raise ValueError(invalid[call.tool_use_id])
                        if call.name not in T2_HELPER_TOOL_NAMES:
                            raise PermissionError('Only context_compactor tools are allowed')
                        if editor.finished:
                            raise ValueError('Compaction already finished')
                        result = await self.tools.execute_tool(
                            ToolExecuteRequest(
                                tool_name=call.name,
                                params=arguments(call.input),
                                request_id=call.tool_use_id,
                                task_id=task_id or '',
                                agent_instance_id=agent_instance_id or '',
                                conversation_id=forked.id,
                            )
                        )
                        output = result.output if result.success else result.error_message
                        success = result.success
                    except Exception as exc:
                        output, success = str(exc), False
                    results.append(
                        ToolResultPart(
                            tool_use_id=call.tool_use_id,
                            is_error=not success,
                            output=normalize_tool_result_output(output),
                        )
                    )
                forked.append_message(ToolMessage(results=results))
                if editor.finished:
                    summary = editor.finish_compaction()
                    return editor.staging_messages, editor.state, summary

            # If 30 rounds elapsed without explicit finish_compaction, commit any valid staged edits
            summary = editor.finish_compaction()
            return editor.staging_messages, editor.state, summary
        finally:
            current_t2_compactor_editor.reset(token)
