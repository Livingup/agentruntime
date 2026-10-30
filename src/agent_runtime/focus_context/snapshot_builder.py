"""Immutable, detached inputs for one inner-brain job."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import replace
from html import escape
import json
from .inner_brain_prompt import PROMPT_VERSION
from .models import FocusState, Snapshot
from agent_runtime.conversation_message.message.json_value import thaw_json
from .unit_slicer import slice_units, unit_hash, output_text, problem_units_until_resolve
from agent_runtime.conversation_message.message.models import Conversation, TextPart, ThinkingPart, ToolUsePart, AssistantMessage, AgentDefinitionMessage, SystemMessage, replace_message

def build_snapshot(conversation: Conversation, problem_id: str) -> Snapshot:
    state = FocusState.from_dict(conversation.state.focus_state)
    problem = next(p for p in state.problems if p.problem_id == problem_id)
    if problem.state != 'closed' or not problem.resolve_message_id:
        raise ValueError('Only a resolved problem can be compacted')
    units = slice_units(conversation.messages, state.problems, state.inherited_until_message_id)
    selected = problem_units_until_resolve(units, problem_id)
    selected_ids = {u.unit_id for u in selected}
    end = next(i for i, u in enumerate(units) if u.unit_id == selected[-1].unit_id)
    target = []
    prefix = []
    anchors = {m.message_id for m in conversation.messages if isinstance(m, (AgentDefinitionMessage, SystemMessage))}
    anchored = []
    for unit in units[:end+1]:
        if unit.unit_id in selected_ids:
            label = f'm{len(target)+1}'
            blocks = tuple(replace(b, label=label + '.' + b.label.split('.', 1)[1]) for b in unit.blocks)
            target.append(deepcopy(replace(unit, blocks=blocks)))
            if any(m.message_id in anchors for m in unit.messages):
                anchored.append(unit.unit_id)
        else:
            for msg in deepcopy(unit.messages):
                if isinstance(msg, AssistantMessage):
                    content = tuple(p for p in msg.content if not isinstance(p, ThinkingPart))
                    msg = replace_message(msg, content=content or (TextPart('[Thinking omitted]'),))
                prefix.append(msg)
    return Snapshot(problem, tuple(target), tuple(prefix), {u.unit_id: unit_hash(u.messages) for u in target}, tuple(anchored), PROMPT_VERSION)

def render_snapshot(snapshot: Snapshot) -> str:
    p = snapshot.problem
    lines = [f'<target problem="{escape(p.problem_id, quote=True)}" title="{escape(p.title, quote=True)}" outcome="{p.outcome}" parent="{escape(p.parent_id or "", quote=True)}">']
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
                    lines.append(f'  {b.label} [{", ".join(tags)}] {part.name} {json.dumps(thaw_json(part.input), ensure_ascii=False)}')
                    text = output_text(unit.messages[1].results[b.result_index].output) if b.result_index is not None else None
                    lines.append('  → 结果')
                    lines.extend(f'    {i}| {line}' for i, line in enumerate(text.splitlines(), 1)) if text is not None else lines.append('    [非文本结果，只能保留或成对删除]')
    lines.append('</target>')
    return '\n'.join(lines)
