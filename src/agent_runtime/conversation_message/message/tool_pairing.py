"""Complete-turn pairing and deterministic target protocol call identifiers."""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from .models import AssistantMessage, Message, ToolMessage, ToolUsePart


@dataclass(frozen=True, slots=True)
class ToolBinding:
    owner: AssistantMessage
    call: ToolUsePart


class ToolPairIndex:
    def __init__(self, messages: list[Message]) -> None:
        self.results: dict[tuple[str, str], ToolBinding] = {}
        pending: dict[str, ToolBinding] = {}
        for message in messages:
            if isinstance(message, AssistantMessage):
                if pending:
                    raise ValueError("Unclosed tool batch before assistant message")
                for call in message.content:
                    if isinstance(call, ToolUsePart):
                        pending[call.tool_use_id] = ToolBinding(message, call)
            elif isinstance(message, ToolMessage):
                for result in message.results:
                    binding = pending.pop(result.tool_use_id, None)
                    if binding is None:
                        raise ValueError(f"Orphan or duplicate tool result: {result.tool_use_id}")
                    self.results[(message.message_id, result.tool_use_id)] = binding
            elif pending:
                raise ValueError("Message interrupts an unclosed tool batch")
        if pending:
            raise ValueError(f"Missing tool results: {tuple(pending)}")


class ToolIdMapper:
    def __init__(self, target: str) -> None:
        self.target = target
        self._values: dict[tuple[str, str], str] = {}
        self._owners: dict[str, tuple[str, str]] = {}

    def get(self, owner: AssistantMessage, call: ToolUsePart) -> str:
        key = (owner.message_id, call.tool_use_id)
        if key in self._values:
            return self._values[key]
        value = call.tool_use_id
        if self.target == "anthropic_messages" and not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", value):
            if owner.source_provider == self.target and owner.raw is not None:
                raise ValueError("Native raw contains an invalid Anthropic tool ID")
            value = "call_" + hashlib.sha256(value.encode()).hexdigest()[:48]
        # IDs reused across separate native turns remain native; regenerated IDs are namespaced.
        if value in self._owners and self._owners[value] != key:
            if owner.source_provider != self.target or owner.raw is None:
                value = "call_" + hashlib.sha256((owner.message_id + ':' + call.tool_use_id).encode()).hexdigest()[:48]
        self._owners[value] = key
        self._values[key] = value
        return value
