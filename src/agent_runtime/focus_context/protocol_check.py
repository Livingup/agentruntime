"""Validate common-message tool pairs; references are scoped to one round."""
from __future__ import annotations
from collections import Counter
from collections.abc import Sequence
from agent_runtime.conversation_message.message.models import UniMessage, ToolUsePart, ToolResultPart

def check_messages(messages: Sequence[UniMessage]) -> list[str]:
    errors: list[str] = []
    ids = [m.message_id for m in messages]
    if len(set(ids)) != len(ids):
        errors.append('duplicate message_id')
    pending: list[str] | None = None
    for message in messages:
        if not message.content:
            errors.append(f'{message.message_id}: empty content')
        calls = [p for p in message.content if isinstance(p, ToolUsePart)]
        results = [p for p in message.content if isinstance(p, ToolResultPart)]
        if pending is not None:
            refs = [p.tool_use_ref for p in results]
            if message.role != 'tool' or Counter(refs) != Counter(pending) or len(set(refs)) != len(refs):
                errors.append(f'{message.message_id}: missing, duplicate or mismatched tool results')
            pending = None
        elif results or message.role == 'tool':
            errors.append(f'{message.message_id}: orphan tool result')
        if calls:
            if message.role != 'assistant':
                errors.append(f'{message.message_id}: tool call outside assistant')
            refs = [p.tool_use_id or p.name for p in calls]
            if len(set(refs)) != len(refs):
                errors.append(f'{message.message_id}: duplicate tool reference in round')
            pending = refs
    if pending is not None:
        errors.append('trailing tool call without results')
    return errors
