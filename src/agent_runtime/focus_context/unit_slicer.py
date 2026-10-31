"""Whole-round units and deterministic ownership; no live message mutation."""
from __future__ import annotations
import hashlib
import json
import re
from collections.abc import Sequence, Mapping
from typing import Any
from agent_runtime.conversation_message.message.json_value import thaw_json
from .models import Block, Problem, ProblemSegment, Unit
from .retention_policy import resolve_retention
from agent_runtime.conversation_message.message.models import (
    HostedToolPart,
    Message,
    TextPart,
    ThinkingPart,
    ToolUsePart,
    ToolResultPart,
)
from agent_runtime.conversation_message.message.message_codec import message_to_dict

_FOCUS_OUTPUT_RE = re.compile(r'已设定焦点 (\S+)')


def arguments(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return thaw_json(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def output_text(output: Any) -> str | None:
    if isinstance(output, str):
        return output
    if isinstance(output, (list, tuple)):
        texts = []
        for item in output:
            if isinstance(item, TextPart):
                texts.append(item.text)
            elif isinstance(item, dict) and item.get('kind', item.get('type')) == 'text':
                texts.append(str(item.get('text', '')))
            else:
                return None
        return '\n'.join(texts)
    if isinstance(output, dict):
        if output.get('kind', output.get('type')) in {'image', 'pdf', 'image_url'}:
            return None
        return json.dumps(output, ensure_ascii=False, sort_keys=True)
    return None


def unit_hash(messages: Sequence[Message]) -> str:
    encoded = json.dumps([message_to_dict(m) for m in messages], ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(encoded.encode('utf-8')).hexdigest()


def important_tokens(text: str) -> set[str]:
    return {word for word in re.findall(r'[\w./\\:@-]+', text) if len(word) >= 6 and (re.search(r'[/\\._:\d]', word))}


def slice_units(
    messages: Sequence[Message],
    problems: Sequence[Problem],
    inherited_until_message_id: str | None = None,
    segments: Sequence[ProblemSegment] = (),
) -> list[Unit]:
    by_id = {p.problem_id: p for p in problems}
    focus_by_message = {p.focus_message_id: p.problem_id for p in problems if p.focus_message_id}
    segment_by_focus_msg: dict[str, ProblemSegment] = {}
    segment_by_resolve_msg: dict[str, ProblemSegment] = {}
    for seg in segments:
        if seg.focus_message_id:
            focus_by_message[seg.focus_message_id] = seg.problem_id
            segment_by_focus_msg[seg.focus_message_id] = seg
        if seg.resolve_message_id:
            segment_by_resolve_msg[seg.resolve_message_id] = seg

    inherited_end = next((i for i, m in enumerate(messages) if m.message_id == inherited_until_message_id), -1)
    # A missing recorded boundary is not permission to compact the inherited prefix.
    if inherited_until_message_id and inherited_end < 0:
        inherited_end = len(messages) - 1

    opened: set[str] = set()
    active_segment_by_problem: dict[str, str] = {}
    last_call_problem: str | None = None
    previous_round_problem: str | None = None
    units: list[Unit] = []
    i = 0
    while i < len(messages):
        message = messages[i]
        calls = [p for p in message.content if isinstance(p, ToolUsePart)]
        grouped = [message]
        owner = None
        owner_segment_id: str | None = None
        kind = 'text' if message.TYPE in {'assistant', 'tool'} else 'user'
        blocks: list[Block] = []
        if message.TYPE == 'assistant' and calls:
            kind = 'round'
            if i + 1 < len(messages) and messages[i + 1].TYPE == 'tool':
                grouped.append(messages[i + 1])
            result_parts = grouped[1].results if len(grouped) > 1 else []
            owners = []
            c = t = 0
            for index, part in enumerate(message.content):
                label = f'm{len(units)+1}'
                if isinstance(part, ToolUsePart):
                    c += 1
                    params = arguments(part.input)
                    ref = part.tool_use_id
                    result_index = next((j for j, p in enumerate(result_parts) if isinstance(p, ToolResultPart) and p.tool_use_id == ref), None)
                    if part.name == 'focus':
                        pid = focus_by_message.get(message.message_id) or params.get('problem_id')
                        if not pid and result_index is not None and not result_parts[result_index].is_error:
                            match = _FOCUS_OUTPUT_RE.match(output_text(result_parts[result_index].output) or '')
                            if match:
                                pid = match.group(1)
                    else:
                        pid = params.get('problem_id')
                    if pid not in by_id or i <= inherited_end:
                        pid = None
                    owners.append(pid)
                    if part.name == 'focus' and pid:
                        opened.add(pid)
                        seg = segment_by_focus_msg.get(message.message_id)
                        if seg is not None:
                            active_segment_by_problem[pid] = seg.segment_id
                    if part.name == 'resolve' and pid:
                        seg = segment_by_resolve_msg.get(message.message_id)
                        if seg is not None:
                            owner_segment_id = seg.segment_id
                        elif pid in active_segment_by_problem:
                            owner_segment_id = active_segment_by_problem.get(pid)
                        if message.message_id == by_id[pid].resolve_message_id or message.message_id in segment_by_resolve_msg:
                            opened.discard(pid)
                            active_segment_by_problem.pop(pid, None)
                    last_call_problem = pid
                    text = output_text(result_parts[result_index].output) if result_index is not None else None
                    later = ' '.join(str(getattr(p, 'text', '') or getattr(p, 'input', '')) for m in messages[i+len(grouped):] if m.TYPE == 'assistant' for p in m.content)
                    referenced = bool(text and any(token in later for token in important_tokens(text)))
                    blocks.append(Block(f'{label}.{c}', 'call', index, result_index, resolve_retention(part.name, params), referenced))
                elif isinstance(part, TextPart):
                    t += 1
                    blocks.append(Block(f'{label}.t{t}', 'text', index))
            if owners and owners[0] is not None and len(set(owners)) == 1:
                owner = owners[0]
            if owner and owner_segment_id is None:
                owner_segment_id = active_segment_by_problem.get(owner)
            previous_round_problem = owner
        elif message.TYPE in {'user', 'local_agent', 'remote_agent', 'system', 'compaction'}:
            owner = next(iter(opened)) if len(opened) == 1 else (last_call_problem if last_call_problem in opened else None)
            if owner:
                owner_segment_id = active_segment_by_problem.get(owner)
        elif message.TYPE == 'assistant':
            owner = previous_round_problem if previous_round_problem in opened else (next(iter(opened)) if len(opened) == 1 else previous_round_problem)
            if owner:
                owner_segment_id = active_segment_by_problem.get(owner)
            for index, part in enumerate(message.content):
                if isinstance(part, TextPart):
                    blocks.append(Block(f'm{len(units)+1}.t{len(blocks)+1}', 'text', index))
        if i <= inherited_end:
            owner = None
            owner_segment_id = None
        units.append(Unit(message.message_id, tuple(grouped), owner, kind, tuple(blocks), owner_segment_id))
        i += len(grouped)
    return units


def problem_units_until_resolve(
    units: Sequence[Unit],
    problem_id: str,
    *,
    segment_id: str | None = None,
    focus_message_id: str | None = None,
    resolve_message_id: str | None = None,
) -> list[Unit]:
    """The single range definition for snapshots, validation, recovery and nesting."""
    result = []
    started = focus_message_id is None and segment_id is None
    for unit in units:
        if not started:
            if (segment_id and unit.segment_id == segment_id) or (focus_message_id and unit.unit_id == focus_message_id):
                started = True
            else:
                continue
        if segment_id:
            if unit.segment_id != segment_id and unit.problem_id != problem_id:
                continue
        elif unit.problem_id != problem_id:
            continue
        result.append(unit)
        if resolve_message_id and unit.unit_id == resolve_message_id:
            return result
        if any(
            isinstance(part, ToolUsePart) and part.name == 'resolve'
            and arguments(part.input).get('problem_id') == problem_id
            and len(unit.messages) == 2 and any(
                isinstance(output, ToolResultPart) and not output.is_error
                and output.tool_use_id == (part.tool_use_id)
                for output in unit.messages[1].results
            )
            for part in unit.messages[0].content
        ):
            if resolve_message_id is None or unit.unit_id == resolve_message_id:
                return result
    raise ValueError(f'Missing successful resolve unit for {problem_id}')
