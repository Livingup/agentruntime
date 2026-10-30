"""Immutable runtime facts, separate from dynamically resolved role definitions."""
from __future__ import annotations

import platform

from agent_runtime.conversation_message.message.models import SystemMessage, TextPart


def runtime_context_message(*, instance_id: str, working_directory: str, parent_instance_id: str | None = None) -> SystemMessage:
    lines = [
        '# Runtime instance context',
        f'Agent instance ID: {instance_id}',
        f'Current working directory: {working_directory}',
        f'Operating system: {platform.system()}',
        f'OS release: {platform.release()}',
        f'OS version: {platform.version()}',
        f'Machine: {platform.machine()}',
    ]
    if parent_instance_id:
        lines.append(f'Parent Agent instance ID: {parent_instance_id}')
    return SystemMessage(content=(TextPart('\n'.join(lines)),))
