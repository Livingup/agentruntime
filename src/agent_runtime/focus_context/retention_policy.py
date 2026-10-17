"""Conservative retention policy for business tool history."""
from __future__ import annotations
from typing import Any, Literal

Retention = Literal['locked', 'call_locked', 'free']
LOCKED = frozenset({
    'message_user', 'send_agent_message', 'create_subagent', 'end_subagent',
    'file_create', 'file_modify', 'file_delete', 'file_move', 'generate_image',
    'image_save', 'focus', 'end_task', 'fail_task', 'pause_task',
})
FREE = frozenset({
    'file_read', 'file_read_line_slice', 'text_search', 'file_name_search',
    'directory_explore', 'web_search', 'read_url_context', 'image_read',
    'terminal_read_output', 'terminal_list', 'get_agent_status', 'list_subagents',
    'mcp_get_service_detail', 'mcp_get_tool_detail', 'mcp_list_resources', 'mcp_read_resource',
})
RETENTION_TABLE: dict[str, Retention] = {**dict.fromkeys(LOCKED, 'locked'), **dict.fromkeys(FREE, 'free')}

def resolve_retention(name: str, inputs: Any) -> Retention:
    if name == 'mcp_call_tool' and isinstance(inputs, dict):
        if inputs.get('service_id') == 'lacp' and inputs.get('tool_name') == 'lacp_send_message':
            return 'locked'
    if name == 'mcp__lacp__lacp_send_message':
        return 'locked'
    return RETENTION_TABLE.get(name, 'call_locked')
