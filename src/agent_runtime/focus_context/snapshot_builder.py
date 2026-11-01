"""Immutable, detached inputs for one T1 (context_read_extractor) job."""
from __future__ import annotations
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import replace
from html import escape
import json
import uuid

from .file_modify_cache import (
    build_t1_compaction_text,
    freeze_segment_file_modify_cache,
    get_frozen_segment_file_modify_state,
)
from .inner_brain_prompt import PROMPT_VERSION
from .models import FocusState, Patch, ProblemSegment, Snapshot
from .protocol_check import check_messages
from .retention_policy import (
    apply_unified_assistant_message_rule_to_message,
    get_part_call_id,
    is_communication_or_topology_call,
    resolve_tool_call_type,
)
from .unit_slicer import (
    arguments,
    output_text,
    problem_units_until_resolve,
    slice_units,
    unit_hash,
)
from agent_runtime.conversation_message.message.context_token_estimator import (
    estimate_message_tokens,
)
from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    AudioPart,
    CompactionMessage,
    Conversation,
    HostedToolPart,
    ImagePart,
    PdfPart,
    SystemMessage,
    TextPart,
    ThinkingPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    VideoPart,
    message_parts,
    replace_message,
)

_MEDIA_PART_TYPES = (ImagePart, PdfPart, AudioPart, VideoPart)


def _find_target_segment(
    state: FocusState,
    problem_id: str,
    segment_id: str | None = None,
) -> ProblemSegment | None:
    if segment_id:
        for seg in state.segments:
            if seg.segment_id == segment_id and seg.problem_id == problem_id:
                return seg
    closed_for_problem = [
        seg for seg in state.segments
        if seg.problem_id == problem_id and seg.resolve_message_id is not None
    ]
    if closed_for_problem:
        # Prefer the first unapplied closed segment, or the latest closed segment
        unapplied = [seg for seg in closed_for_problem if seg.compaction != 'applied']
        return unapplied[0] if unapplied else closed_for_problem[-1]
    return None


def build_snapshot(
    conversation: Conversation,
    problem_id: str,
    *,
    segment_id: str | None = None,
) -> Snapshot:
    state = FocusState.from_dict(conversation.state.focus_state)
    problem = next((p for p in state.problems if p.problem_id == problem_id), None)
    if problem is None:
        raise ValueError(f'Unknown problem: {problem_id}')

    target_seg = _find_target_segment(state, problem_id, segment_id)
    if target_seg is not None:
        if not target_seg.resolve_message_id:
            raise ValueError('Only a resolved problem segment can be compacted')
        seg_id = target_seg.segment_id
        focus_msg_id = target_seg.focus_message_id
        resolve_msg_id = target_seg.resolve_message_id
        seg_conclusion = target_seg.conclusion or problem.conclusion
        seg_outcome = target_seg.outcome or problem.outcome
        problem_for_snapshot = replace(
            problem,
            state='closed' if seg_outcome in {'solved', 'unsolvable', 'obsolete'} else problem.state,
            outcome=seg_outcome,
            conclusion=seg_conclusion,
            focus_message_id=focus_msg_id,
            resolve_message_id=resolve_msg_id,
        )
    else:
        if problem.state not in {'closed', 'shelved'} or not problem.resolve_message_id:
            raise ValueError('Only a resolved problem can be compacted')
        seg_id = f'seg_{problem.problem_id}'
        focus_msg_id = problem.focus_message_id
        resolve_msg_id = problem.resolve_message_id
        seg_conclusion = problem.conclusion
        problem_for_snapshot = problem

    units = slice_units(
        conversation.messages,
        state.problems,
        state.inherited_until_message_id,
        state.segments,
    )
    selected = problem_units_until_resolve(
        units,
        problem_id,
        segment_id=target_seg.segment_id if target_seg is not None else None,
        focus_message_id=focus_msg_id or None,
        resolve_message_id=resolve_msg_id or None,
    )
    selected_ids = {u.unit_id for u in selected}
    end = next(i for i, u in enumerate(units) if u.unit_id == selected[-1].unit_id)

    target = []
    prefix = []
    anchors = {
        m.message_id
        for m in conversation.messages
        if isinstance(m, (AgentDefinitionMessage, SystemMessage))
    }
    anchored = []

    read_tool_use_ids: list[str] = []
    hosted_call_ids: list[str] = []
    resolved_conclusion = seg_conclusion

    for unit in units[: end + 1]:
        # Fork prefix includes the exact conversation messages up to the segment's resolve unit
        for msg in deepcopy(unit.messages):
            prefix.append(msg)

        if unit.unit_id in selected_ids:
            label = f'm{len(target) + 1}'
            blocks = tuple(
                replace(b, label=label + '.' + b.label.split('.', 1)[1])
                for b in unit.blocks
            )
            cloned_unit = deepcopy(replace(unit, blocks=blocks))
            target.append(cloned_unit)
            if any(m.message_id in anchors for m in unit.messages):
                anchored.append(unit.unit_id)

            if cloned_unit.messages and isinstance(cloned_unit.messages[0], AssistantMessage):
                asst = cloned_unit.messages[0]
                result_ids = (
                    {
                        r.tool_use_id
                        for r in cloned_unit.messages[1].results
                        if isinstance(r, ToolResultPart)
                    }
                    if len(cloned_unit.messages) > 1 and isinstance(cloned_unit.messages[1], ToolMessage)
                    else set()
                )
                for part in asst.content:
                    if isinstance(part, ToolUsePart):
                        params = arguments(part.input)
                        if part.name == 'resolve' and not resolved_conclusion:
                            resolved_conclusion = str(params.get('conclusion') or '') or None
                        if part.name in {'focus', 'resolve'} or is_communication_or_topology_call(part.name, params):
                            continue
                        if resolve_tool_call_type(part.name, params) == 'read' and part.tool_use_id in result_ids:
                            read_tool_use_ids.append(part.tool_use_id)
                    elif isinstance(part, HostedToolPart):
                        cid = get_part_call_id(part)
                        if cid:
                            hosted_call_ids.append(cid)

    seg_messages = [m for u in target for m in u.messages]
    frozen_write = get_frozen_segment_file_modify_state(conversation.id, seg_id)
    if frozen_write is None:
        frozen_write = freeze_segment_file_modify_cache(
            conversation.id,
            problem_id,
            seg_id,
            seg_messages,
        )

    return Snapshot(
        problem=problem_for_snapshot,
        units=tuple(target),
        prefix=tuple(prefix),
        unit_hashes={u.unit_id: unit_hash(u.messages) for u in target},
        anchored_unit_ids=tuple(anchored),
        prompt_version=PROMPT_VERSION,
        segment_id=seg_id,
        focus_call_id=target_seg.focus_call_id if target_seg is not None else '',
        resolve_call_id=(target_seg.resolve_call_id or '') if target_seg is not None else '',
        conclusion=resolved_conclusion,
        file_net_diff_section=frozen_write.rendered_section if frozen_write.has_replaceable_writes else '',
        replaced_read_tool_use_ids=tuple(read_tool_use_ids),
        replaced_hosted_call_ids=tuple(hosted_call_ids),
        replaced_write_tool_use_ids=frozen_write.replaceable_tool_use_ids if frozen_write.has_replaceable_writes else (),
        retained_write_resource_ids=(),
    )


def render_snapshot(snapshot: Snapshot) -> str:
    p = snapshot.problem
    lines = [
        f'<target problem="{escape(p.problem_id, quote=True)}" '
        f'segment="{escape(snapshot.segment_id or p.problem_id, quote=True)}" '
        f'title="{escape(p.title, quote=True)}" '
        f'outcome="{p.outcome}" '
        f'conclusion="{escape(snapshot.conclusion or p.conclusion or "", quote=True)}" '
        f'parent="{escape(p.parent_id or "", quote=True)}">'
    ]
    for n, unit in enumerate(snapshot.units, 1):
        lines.append(f'[m{n} {"锁定 用户消息" if unit.kind == "user" else "单元"}]')
        if unit.kind == 'user':
            lines.extend(output_text(m.content) or '[非文本用户消息]' for m in unit.messages)
            continue
        block_by_index = {b.part_index: b for b in unit.blocks}
        for index, part in enumerate(unit.messages[0].content):
            if isinstance(part, ThinkingPart):
                lines.append(f'  [思考] {part.text or ""}')
            elif index in block_by_index:
                b = block_by_index[index]
                if b.kind == 'text':
                    lines.append(f'  {b.label} 文本：{part.text}')
                else:
                    tags = [b.retention] if b.retention != 'free' else []
                    if part.name == 'resolve':
                        tags.append('resolve')
                    if b.referenced:
                        tags.append('referenced')
                    lines.append(
                        f'  {b.label} [{", ".join(tags)}] {part.name} '
                        f'{json.dumps(thaw_json(part.input), ensure_ascii=False)}'
                    )
                    text = (
                        output_text(unit.messages[1].results[b.result_index].output)
                        if b.result_index is not None and len(unit.messages) > 1
                        else None
                    )
                    lines.append('  → 结果')
                    if text is not None:
                        lines.extend(f'    {i}| {line}' for i, line in enumerate(text.splitlines(), 1))
                    else:
                        lines.append('    [非文本结果，只能保留或成对删除]')
    lines.append('</target>')
    return '\n'.join(lines)


def build_t1_read_records_index(snapshot: Snapshot) -> str:
    """候选读记录索引（含来源位置与结果媒体 resource_id），注入 T1 定义提示词。"""
    read_set = set(snapshot.replaced_read_tool_use_ids)
    hosted_set = set(snapshot.replaced_hosted_call_ids)
    read_items: list[str] = []

    for unit in snapshot.units:
        if not unit.messages or not isinstance(unit.messages[0], AssistantMessage):
            continue
        asst = unit.messages[0]
        result_map = (
            {
                r.tool_use_id: r
                for r in unit.messages[1].results
                if isinstance(r, ToolResultPart)
            }
            if len(unit.messages) > 1 and isinstance(unit.messages[1], ToolMessage)
            else {}
        )
        for part in asst.content:
            if isinstance(part, ToolUsePart) and part.tool_use_id in read_set:
                cid = get_part_call_id(part)
                res = result_map.get(part.tool_use_id)
                res_ids = []
                if res is not None:
                    for item in res.output:
                        if isinstance(item, _MEDIA_PART_TYPES) and getattr(item, 'resource_id', None):
                            res_ids.append(item.resource_id)
                res_tag = f' (media resource_ids={res_ids})' if res_ids else ''
                read_items.append(f'- {unit.unit_id} | call_id={cid} | tool={part.name}{res_tag}')
            elif isinstance(part, HostedToolPart) and get_part_call_id(part) in hosted_set:
                cid = get_part_call_id(part)
                read_items.append(f'- {unit.unit_id} | call_id={cid} | hosted_tool={part.tool_name}')
    return '\n'.join(read_items) if read_items else '- (无候选读调用)'


def _t1_available_media_entries(snapshot: Snapshot) -> list[tuple[str, str]]:
    """候选读/写删除后会失去引用的媒体（resource_id, 来源）有序去重列表。"""
    read_set = set(snapshot.replaced_read_tool_use_ids)
    hosted_set = set(snapshot.replaced_hosted_call_ids)
    write_set = set(snapshot.replaced_write_tool_use_ids)
    entries: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _add(rid: str, source: str) -> None:
        if rid and rid not in seen:
            seen.add(rid)
            entries.append((rid, source))

    for unit in snapshot.units:
        if not unit.messages or not isinstance(unit.messages[0], AssistantMessage):
            continue
        asst = unit.messages[0]
        result_map = (
            {
                r.tool_use_id: r
                for r in unit.messages[1].results
                if isinstance(r, ToolResultPart)
            }
            if len(unit.messages) > 1 and isinstance(unit.messages[1], ToolMessage)
            else {}
        )
        candidate_tuids = {
            part.tool_use_id
            for part in asst.content
            if isinstance(part, ToolUsePart) and part.tool_use_id in (read_set | write_set)
        }
        has_candidate = bool(candidate_tuids) or any(
            isinstance(part, HostedToolPart) and get_part_call_id(part) in hosted_set
            for part in asst.content
        )
        if has_candidate:
            # 整条助手消息删除时会失去引用的直接媒体块
            for part in asst.content:
                rid = getattr(part, 'resource_id', None)
                if isinstance(part, _MEDIA_PART_TYPES) and rid:
                    _add(rid, f'{unit.unit_id} 直接内容块')
        for tuid, res in result_map.items():
            if tuid in candidate_tuids:
                for item in res.output:
                    rid = getattr(item, 'resource_id', None)
                    if isinstance(item, _MEDIA_PART_TYPES) and rid:
                        _add(rid, f'{unit.unit_id} 工具结果')
    return entries


def collect_t1_available_resource_ids(snapshot: Snapshot) -> set[str]:
    """T1 可保留媒体的 resource_id 全集（采集器用于校验 retained_resource_ids 不得幻觉）。"""
    return {rid for rid, _source in _t1_available_media_entries(snapshot)}


def build_t1_available_resources_table(snapshot: Snapshot) -> str:
    """可保留的原始多模态资源清单，注入 T1 定义提示词。"""
    entries = _t1_available_media_entries(snapshot)
    if not entries:
        return '- (无可用多模态资源)'
    return '\n'.join(f'- resource_id={rid} | 来源: {source}' for rid, source in entries)


def render_t1_extractor_instruction(snapshot: Snapshot) -> str:
    """T1 旁路尾部指令 UserMessage 正文（含目标段结构化视图）。"""
    return (
        '请处理下方目标问题段的结构化视图（原始记录在上方历史中，候选读记录索引见你的运行上下文）。'
        '按你的定义提示词要求，单独调用 submit_read_extraction 提交 skip 或 replace 决策；'
        'replace 时 read_summary 必须覆盖全部候选读记录的核心信息。\n\n'
        + render_snapshot(snapshot)
    )


def _changed_unit_message(message, job_id: str, **changes):
    candidate = replace(message, **changes)
    digest = unit_hash((candidate,))
    return replace(
        candidate,
        message_id='msg_' + uuid.uuid5(uuid.NAMESPACE_URL, f'{job_id}:{message.message_id}:{digest}').hex,
    )


def build_t1_patch_from_extraction(
    snapshot: Snapshot,
    job_id: str,
    *,
    action: str,
    extracted_content: str = '',
    retained_resource_ids: Sequence[str] = (),
) -> Patch:
    """Build a crash-safe T1 Patch from a context_read_extractor submission (or write-only bypass)."""
    normalized_action = 'skip' if action == 'skip' else 'replace'
    has_candidate_reads = bool(snapshot.replaced_read_tool_use_ids or snapshot.replaced_hosted_call_ids)
    has_read_replacement = (
        normalized_action == 'replace'
        and has_candidate_reads
        and bool((extracted_content or '').strip())
    )
    has_write_replacement = bool(
        (snapshot.file_net_diff_section or '').strip()
        and snapshot.replaced_write_tool_use_ids
    )

    deleted_tool_use_ids: set[str] = set(snapshot.replaced_write_tool_use_ids)
    deleted_hosted_call_ids: set[str] = set()
    if normalized_action == 'replace' and has_candidate_reads:
        deleted_tool_use_ids.update(snapshot.replaced_read_tool_use_ids)
        deleted_hosted_call_ids.update(snapshot.replaced_hosted_call_ids)

    retain_set = set(retained_resource_ids or ()) | set(snapshot.retained_write_resource_ids or ())
    retained_media_parts: list = []
    seen_res_ids: set[str] = set()
    if retain_set:
        for unit in snapshot.units:
            if len(unit.messages) > 1 and isinstance(unit.messages[1], ToolMessage):
                for res in unit.messages[1].results:
                    if res.tool_use_id in deleted_tool_use_ids:
                        for item in res.output:
                            res_id = getattr(item, 'resource_id', None)
                            if isinstance(item, _MEDIA_PART_TYPES) and res_id in retain_set and res_id not in seen_res_ids:
                                retained_media_parts.append(deepcopy(item))
                                seen_res_ids.add(res_id)

    rebuilt: dict[str, tuple | None] = {}
    replaced_read_cids: list[str] = []
    replaced_write_cids: list[str] = []

    read_tids = set(snapshot.replaced_read_tool_use_ids)
    write_tids = set(snapshot.replaced_write_tool_use_ids)

    for idx, unit in enumerate(snapshot.units):
        messages = list(unit.messages)
        if idx == 0:
            # Segment head (`focus` unit)；压缩消息在重建完成后统一插入
            rebuilt[unit.unit_id] = tuple(messages)
            continue

        if messages and isinstance(messages[0], AssistantMessage):
            asst = messages[0]
            for part in asst.content:
                if isinstance(part, ToolUsePart):
                    if normalized_action == 'replace' and part.tool_use_id in read_tids:
                        replaced_read_cids.append(get_part_call_id(part))
                    elif part.tool_use_id in write_tids:
                        replaced_write_cids.append(get_part_call_id(part))
                elif isinstance(part, HostedToolPart) and normalized_action == 'replace':
                    cid = get_part_call_id(part)
                    if cid in deleted_hosted_call_ids:
                        replaced_read_cids.append(cid)

            new_asst = apply_unified_assistant_message_rule_to_message(
                asst,
                deleted_tool_use_ids=deleted_tool_use_ids,
                deleted_hosted_call_ids=deleted_hosted_call_ids,
            )
            if new_asst is None:
                if unit.unit_id in snapshot.anchored_unit_ids:
                    rebuilt[unit.unit_id] = tuple(messages)
                else:
                    rebuilt[unit.unit_id] = None
                continue

            if new_asst != asst:
                messages[0] = _changed_unit_message(
                    asst,
                    job_id,
                    content=new_asst.content,
                    raw=None,
                )
            if len(messages) > 1 and isinstance(messages[1], ToolMessage):
                remaining_results = tuple(
                    r for r in messages[1].results
                    if r.tool_use_id not in deleted_tool_use_ids
                )
                if not remaining_results:
                    messages = [messages[0]]
                elif remaining_results != messages[1].results:
                    messages[1] = _changed_unit_message(
                        messages[1],
                        job_id,
                        results=remaining_results,
                    )

            errors = check_messages(messages)
            if errors:
                raise ValueError('; '.join(errors))
            rebuilt[unit.unit_id] = tuple(messages)
        else:
            rebuilt[unit.unit_id] = tuple(messages)

    # 自动保留孤儿媒体：被删除结果中携带、重建后不再被任何保留消息引用的媒体块（去重后随统一消息挂载）
    if has_read_replacement or has_write_replacement:
        existing_res_ids: set[str] = set()
        for value in rebuilt.values():
            if not value:
                continue
            for m in value:
                for part in message_parts(m):
                    rid = getattr(part, 'resource_id', None)
                    if isinstance(part, _MEDIA_PART_TYPES) and rid:
                        existing_res_ids.add(rid)
                    elif isinstance(part, ToolResultPart):
                        for item in part.output:
                            item_rid = getattr(item, 'resource_id', None)
                            if isinstance(item, _MEDIA_PART_TYPES) and item_rid:
                                existing_res_ids.add(item_rid)
        for unit in snapshot.units:
            if len(unit.messages) > 1 and isinstance(unit.messages[1], ToolMessage):
                for res in unit.messages[1].results:
                    if res.tool_use_id in deleted_tool_use_ids:
                        for item in res.output:
                            res_id = getattr(item, 'resource_id', None)
                            if (
                                isinstance(item, _MEDIA_PART_TYPES)
                                and res_id
                                and res_id not in existing_res_ids
                                and res_id not in seen_res_ids
                            ):
                                retained_media_parts.append(deepcopy(item))
                                seen_res_ids.add(res_id)

    compaction_msg: CompactionMessage | None = None
    compaction_msg_id: str | None = None
    if has_read_replacement or has_write_replacement:
        compaction_body = build_t1_compaction_text(
            extracted_content if has_read_replacement else '',
            snapshot.file_net_diff_section if has_write_replacement else '',
        )
        if compaction_body.strip() or retained_media_parts:
            seg_label = snapshot.segment_id or snapshot.problem.problem_id
            compaction_msg_id = 'msg_' + uuid.uuid5(
                uuid.NAMESPACE_URL,
                f'{job_id}:t1_compaction:{snapshot.problem.problem_id}:{seg_label}',
            ).hex
            content_parts = []
            if compaction_body.strip():
                content_parts.append(TextPart(text=compaction_body.strip()))
            content_parts.extend(retained_media_parts)
            compaction_msg = CompactionMessage(
                message_id=compaction_msg_id,
                content=tuple(content_parts),
            )
            # 插入位置固定：目标段 focus 调用及配对结果之后
            first_unit_id = snapshot.units[0].unit_id if snapshot.units else None
            if first_unit_id is not None and rebuilt.get(first_unit_id) is not None:
                rebuilt[first_unit_id] = (*rebuilt[first_unit_id], compaction_msg)

    changes = {
        key: value
        for key, value in rebuilt.items()
        if value is None or unit_hash(value) != snapshot.unit_hashes[key]
    }
    tokens_before = sum(estimate_message_tokens(m) for u in snapshot.units for m in u.messages)
    tokens_after = sum(estimate_message_tokens(m) for value in rebuilt.values() if value for m in value)
    message_id_map: dict[str, str] = {}
    for unit in snapshot.units:
        new_msgs = rebuilt.get(unit.unit_id) or ()
        for old_m, new_m in zip(unit.messages, new_msgs):
            if old_m.message_id != new_m.message_id:
                message_id_map[old_m.message_id] = new_m.message_id

    return Patch(
        patch_id='patch_' + uuid.uuid4().hex,
        job_id=job_id,
        problem_id=snapshot.problem.problem_id,
        units=changes,
        unit_hashes=dict(snapshot.unit_hashes),
        result_hashes={
            key: unit_hash(value) if value is not None else 'drop'
            for key, value in changes.items()
        },
        tokens_before=tokens_before,
        tokens_after=tokens_after,
        message_id_map=message_id_map,
        segment_id=snapshot.segment_id or snapshot.problem.problem_id,
        compaction_message_id=compaction_msg_id,
        read_action=normalized_action,
        retained_resource_ids=tuple(seen_res_ids),
        replaced_read_call_ids=tuple(replaced_read_cids),
        replaced_write_call_ids=tuple(replaced_write_cids),
    )
