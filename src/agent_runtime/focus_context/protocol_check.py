"""Validate common-message tool pairs; references are scoped to one round."""
from __future__ import annotations
from collections import Counter
from collections.abc import Sequence
from agent_runtime.conversation_message.message.models import Message, ToolUsePart, ToolResultPart, ToolMessage, AgentDefinitionMessage, CompactionMessage, message_parts

def check_messages(messages: Sequence[Message]) -> list[str]:
    errors: list[str] = []
    ids = [m.message_id for m in messages]
    if len(set(ids)) != len(ids):
        errors.append('duplicate message_id')
    pending: list[str] | None = None
    for message in messages:
        if not message_parts(message) and not isinstance(message, (AgentDefinitionMessage, CompactionMessage)):
            errors.append(f'{message.message_id}: empty content')
        calls = [p for p in message.content if isinstance(p, ToolUsePart)]
        results = [p for p in message_parts(message) if isinstance(p, ToolResultPart)]
        if pending is not None:
            refs = [p.tool_use_id for p in results]
            if message.TYPE != 'tool' or Counter(refs) != Counter(pending) or len(set(refs)) != len(refs):
                errors.append(f'{message.message_id}: missing, duplicate or mismatched tool results')
            pending = None
        elif results or message.TYPE == 'tool':
            errors.append(f'{message.message_id}: orphan tool result')
        if calls:
            if message.TYPE != 'assistant':
                errors.append(f'{message.message_id}: tool call outside assistant')
            refs = [p.tool_use_id for p in calls]
            if len(set(refs)) != len(refs):
                errors.append(f'{message.message_id}: duplicate tool reference in round')
            pending = refs
    if pending is not None:
        errors.append('trailing tool call without results')
    return errors
