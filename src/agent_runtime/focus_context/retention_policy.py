"""Tool classification, retention policy, enqueuing normalization, and unified AssistantMessage rule."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
import json
import uuid
from typing import Any, Literal

from agent_runtime.conversation_message.message.models import MessageHistory
from agent_runtime.conversation_message.message.models import (
    AssistantMessage,
    HostedToolPart,
    Message,
    TextPart,
    ThinkingPart,
    ToolUsePart,
    replace_message,
)

Retention = Literal['locked', 'call_locked', 'free']

FIXED_READ_TOOLS = frozenset({
    'file_read',
    'file_read_line_slice',
    'context_document_discover',
    'directory_explore',
    'file_name_search',
    'text_search',
    'image_read',
    'get_agent_status',
    'list_subagents',
    'terminal_read_output',
    'terminal_list',
    'mcp_get_service_detail',
    'mcp_list_resources',
    'mcp_read_resource',
    'mcp_get_tool_detail',
    'frontend_debug_open',
    'web_search',
    'read_url_context',
    'orchestration_get_digest', 'orchestration_search',
})

FIXED_WRITE_TOOLS = frozenset({
    'file_create',
    'file_modify',
    'file_delete',
    'file_move',
    'image_save',
    'generate_image',
    'terminal_create',
    'orchestration_manage_charter', 'orchestration_mutate_plan',
    'orchestration_bind_assignment', 'orchestration_adjudicate',
})

DUAL_NATURE_TOOLS = frozenset({
    'terminal_execute_command',
    'terminal_write_input',
    'mcp_call_tool',
})

TOPOLOGY_COMMUNICATION_TOOLS = frozenset({
    'message_user',
    'create_subagent',
    'send_agent_message',
    'end_subagent',
})

SOLO_LIFECYCLE_TOOLS = frozenset({
    'focus',
    'resolve',
    'message_user',
    'pause_task',
    'end_task',
    'fail_task',
})

PROBLEM_SCOPED_TOOLS = (
    FIXED_READ_TOOLS
    | FIXED_WRITE_TOOLS
    | DUAL_NATURE_TOOLS
    | TOPOLOGY_COMMUNICATION_TOOLS
)

CALL_ID_REQUIRED_TOOLS = PROBLEM_SCOPED_TOOLS | frozenset({'focus', 'resolve'})

LOCKED = frozenset({
    'message_user', 'send_agent_message', 'create_subagent', 'end_subagent',
    'file_create', 'file_modify', 'file_delete', 'file_move', 'generate_image',
    'image_save', 'focus', 'end_task', 'fail_task', 'pause_task',
    'orchestration_manage_charter', 'orchestration_mutate_plan',
    'orchestration_bind_assignment', 'orchestration_adjudicate',
})
FREE = frozenset({
    'file_read', 'file_read_line_slice', 'text_search', 'file_name_search',
    'directory_explore', 'web_search', 'read_url_context', 'image_read',
    'terminal_read_output', 'terminal_list', 'get_agent_status', 'list_subagents',
    'mcp_get_service_detail', 'mcp_get_tool_detail', 'mcp_list_resources', 'mcp_read_resource',
    'context_document_discover', 'frontend_debug_open', 'orchestration_get_digest', 'orchestration_search',
})
RETENTION_TABLE: dict[str, Retention] = {
    **dict.fromkeys(LOCKED, 'locked'),
    **dict.fromkeys(FREE, 'free'),
}


def _parse_input_dict(value: Any) -> Mapping[str, Any]:
    if isinstance(value, Mapping):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return dict(parsed) if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def is_lacp_send_message_call(tool_name: str, inputs: Any) -> bool:
    """LACP 实际发信的权威判定：仅按 service_id+tool_name（或原生 LACP 工具名），不按 type 字段猜测。"""
    if tool_name == 'mcp__lacp__lacp_send_message':
        return True
    if tool_name == 'mcp_call_tool':
        params = _parse_input_dict(inputs)
        if params.get('service_id') == 'lacp' and params.get('tool_name') == 'lacp_send_message':
            return True
    return False


def is_communication_or_topology_call(tool_name: str, inputs: Any) -> bool:
    if tool_name in TOPOLOGY_COMMUNICATION_TOOLS:
        return True
    return is_lacp_send_message_call(tool_name, inputs)


def resolve_tool_call_type(tool_name: str, inputs: Any) -> str | None:
    """Return normalized tool call type ('read', 'write', 'lacp_send_message', or None)."""
    if tool_name in FIXED_READ_TOOLS:
        return 'read'
    if tool_name in FIXED_WRITE_TOOLS:
        return 'write'
    params = _parse_input_dict(inputs)
    if tool_name == 'mcp_call_tool':
        if params.get('service_id') == 'lacp' and params.get('tool_name') == 'lacp_send_message':
            return 'lacp_send_message'
        declared = params.get('type')
        if declared in {'read', 'write'}:
            return str(declared)
        # 非法/缺失默认按 read 归类；非 LACP 误填 lacp_send_message 属无效声明（执行层拒绝），不猜测其性质
        return 'read' if declared != 'lacp_send_message' else None
    if tool_name in {'terminal_execute_command', 'terminal_write_input'}:
        declared = params.get('type')
        if declared in {'read', 'write'}:
            return str(declared)
        return 'write'
    return None


def resolve_retention(name: str, inputs: Any) -> Retention:
    if is_lacp_send_message_call(name, inputs):
        return 'locked'
    if name in DUAL_NATURE_TOOLS:
        call_type = resolve_tool_call_type(name, inputs)
        if call_type == 'read':
            return 'free'
    return RETENTION_TABLE.get(name, 'call_locked')


def get_part_call_id(part: ToolUsePart | HostedToolPart) -> str:
    """Extract logical call_id from a ToolUsePart or HostedToolPart."""
    if isinstance(part, HostedToolPart):
        return str(part.call_id or '').strip()
    params = _parse_input_dict(part.input)
    call_id = str(params.get('call_id') or '').strip()
    return call_id or part.tool_use_id


def _message_call_ids(message):
    if isinstance(message, AssistantMessage):
        for part in message.content:
            if isinstance(part, (ToolUsePart, HostedToolPart)):
                cid = get_part_call_id(part)
                if cid:
                    yield cid


def collect_used_call_ids(messages: Sequence[Message]) -> set[str]:
    if isinstance(messages, MessageHistory):
        return set(messages.indexed_values(_message_call_ids))
    return {cid for message in messages for cid in _message_call_ids(message)}


def normalize_assistant_message_for_enqueue(
    assistant_message: AssistantMessage,
    existing_messages: Sequence[Message] = (),
    invalid_tool_use_ids: Any = (),
) -> AssistantMessage:
    """Enforce deterministic type and globally unique call_id at enqueue time.

    Only rebuilds AssistantMessage with raw=None when a field actually had to be
    repaired or disambiguated, preserving provider raw payload on compliant outputs.
    """
    historical_ids = (existing_messages.indexed_values(_message_call_ids) if isinstance(existing_messages, MessageHistory)
                      else collect_used_call_ids(existing_messages))
    used_call_ids: set[str] = set()
    new_content = []
    modified = False

    invalid_set = set(invalid_tool_use_ids or ())
    for part in assistant_message.content:
        if isinstance(part, ToolUsePart):
            if part.tool_use_id in invalid_set:
                new_content.append(part)
                continue
            params = dict(_parse_input_dict(part.input))
            part_modified = False

            # 1. Normalize deterministic `type`
            if part.name in FIXED_READ_TOOLS:
                if params.get('type') != 'read':
                    params['type'] = 'read'
                    part_modified = True
            elif part.name in FIXED_WRITE_TOOLS:
                if params.get('type') != 'write':
                    params['type'] = 'write'
                    part_modified = True
            elif part.name == 'mcp_call_tool':
                if params.get('service_id') == 'lacp' and params.get('tool_name') == 'lacp_send_message':
                    if params.get('type') != 'lacp_send_message':
                        params['type'] = 'lacp_send_message'
                        part_modified = True
                elif params.get('type') == 'lacp_send_message':
                    # 非 LACP 工具误用专用枚举：保留原值交由执行层拒绝并要求改为 read/write，不静默猜测性质
                    pass
                elif params.get('type') not in {'read', 'write'}:
                    params['type'] = 'read'
                    part_modified = True
            elif part.name in {'terminal_execute_command', 'terminal_write_input'}:
                if params.get('type') not in {'read', 'write'}:
                    params['type'] = 'write'
                    part_modified = True

            # 2. Normalize `call_id` and enforce uniqueness
            if part.name in CALL_ID_REQUIRED_TOOLS or 'call_id' in params:
                raw_cid = str(params.get('call_id') or '').strip()
                base_cid = raw_cid or part.tool_use_id or f'call_{uuid.uuid4().hex[:8]}'
                candidate = base_cid
                suffix = 2
                while candidate in historical_ids or candidate in used_call_ids:
                    candidate = f'{base_cid}_{suffix}'
                    suffix += 1
                used_call_ids.add(candidate)
                if params.get('call_id') != candidate:
                    params['call_id'] = candidate
                    part_modified = True

            if part_modified:
                part = ToolUsePart(tool_use_id=part.tool_use_id, name=part.name, input=params)
                modified = True
            new_content.append(part)

        elif isinstance(part, HostedToolPart):
            raw_cid = str(part.call_id or '').strip()
            base_cid = raw_cid or f'hosted_{getattr(part, "name", "") or getattr(part, "tool_name", "")}_{uuid.uuid4().hex[:8]}'
            candidate = base_cid
            suffix = 2
            while candidate in historical_ids or candidate in used_call_ids:
                candidate = f'{base_cid}_{suffix}'
                suffix += 1
            used_call_ids.add(candidate)
            if part.call_id != candidate:
                part = replace(part, call_id=candidate)
                modified = True
            new_content.append(part)

        else:
            new_content.append(part)

    if not modified:
        return assistant_message
    return replace(assistant_message, content=tuple(new_content), raw=None)


def apply_unified_assistant_message_rule_to_message(
    message: AssistantMessage,
    *,
    deleted_tool_use_ids: set[str],
    deleted_hosted_call_ids: set[str],
    modified_tool_use_ids: set[str] | None = None,
) -> AssistantMessage | None:
    """Apply the unified AssistantMessage rule (compaction-final-design.md §1.5) to a single AssistantMessage.

    Returns:
      - None if the AssistantMessage should be deleted (pure-text/thinking without tool calls,
        or all tool calls in the message were deleted).
      - Rebuilt AssistantMessage (with TextPart/ThinkingPart stripped and raw=None) if at least
        one tool call was deleted/modified and at least one tool call remains.
      - The original AssistantMessage untouched if it had tool calls and none were deleted/modified.
    """
    modified_ids = modified_tool_use_ids or set()
    original_tool_parts = [
        p for p in message.content if isinstance(p, (ToolUsePart, HostedToolPart))
    ]
    if not original_tool_parts:
        # Pure-text / pure-thinking AssistantMessage without any tool calls is deleted.
        return None

    any_deleted_or_modified = False
    remaining_tool_count = 0
    for part in original_tool_parts:
        if isinstance(part, ToolUsePart):
            if part.tool_use_id in deleted_tool_use_ids:
                any_deleted_or_modified = True
            else:
                remaining_tool_count += 1
                if part.tool_use_id in modified_ids:
                    any_deleted_or_modified = True
        elif isinstance(part, HostedToolPart):
            cid = get_part_call_id(part)
            if cid in deleted_hosted_call_ids:
                any_deleted_or_modified = True
            else:
                remaining_tool_count += 1

    if remaining_tool_count == 0:
        return None

    if not any_deleted_or_modified:
        return message

    new_content = []
    for part in message.content:
        if isinstance(part, (TextPart, ThinkingPart)):
            continue
        if isinstance(part, ToolUsePart):
            if part.tool_use_id in deleted_tool_use_ids:
                continue
            new_content.append(part)
        elif isinstance(part, HostedToolPart):
            if get_part_call_id(part) in deleted_hosted_call_ids:
                continue
            new_content.append(part)
        else:
            # Keep direct multimodal parts (ImagePart, PdfPart, AudioPart, VideoPart)
            new_content.append(part)

    if not new_content:
        return None
    return replace_message(message, content=tuple(new_content), raw=None)
