"""Frozen T2 edit boundaries: recent complete business rounds and structural anchors."""
from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from agent_runtime.conversation_message.message.context_token_estimator import estimate_message_tokens
from agent_runtime.conversation_message.message.message_codec import message_from_dict, message_to_dict
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage, AssistantMessage, CompactionMessage, LocalAgentMessage,
    Message, RemoteAgentMessage, ToolMessage, ToolUsePart, UserMessage,
)
from .models import FocusState

T2_MAX_PRESERVED_LLM_REQUESTS = 4
T2_MAX_PRESERVED_TOKENS = 20_000


def _complete_round(messages: Sequence[Message], index: int) -> bool:
    calls = [p.tool_use_id for p in messages[index].content if isinstance(p, ToolUsePart)]
    if not calls:
        return True
    if index + 1 >= len(messages) or not isinstance(messages[index + 1], ToolMessage):
        return False
    results = [p.tool_use_id for p in messages[index + 1].results]
    return Counter(calls) == Counter(results) and len(set(results)) == len(results)


@dataclass(frozen=True)
class T2Protection:
    """Captured once per source snapshot; editing never moves the protected tail backwards."""

    records: tuple[Message, ...]
    reasons: dict[str, tuple[str, ...]]
    recent_message_ids: frozenset[str]
    recent_rounds: int
    recent_tokens: int

    def errors(self, messages: Sequence[Message]) -> list[str]:
        current = tuple(m for m in messages if m.message_id in self.reasons)
        if current != self.records:
            return ['protected records are immutable and must retain their relative order']
        return []

    def metrics(self) -> dict[str, int]:
        return {
            'protected_tokens': sum(estimate_message_tokens(m) for m in self.records),
            'protected_message_count': len(self.records),
            'recent_preserved_rounds': self.recent_rounds,
            'recent_preserved_tokens': self.recent_tokens,
        }

    def to_checkpoint_dict(self) -> dict[str, Any]:
        return {
            'records': [message_to_dict(m) for m in self.records],
            'reasons': {mid: list(items) for mid, items in self.reasons.items()},
            'recent_message_ids': sorted(self.recent_message_ids),
            'recent_rounds': int(self.recent_rounds),
            'recent_tokens': int(self.recent_tokens),
        }

    @classmethod
    def from_checkpoint_dict(cls, data: dict[str, Any]) -> T2Protection:
        raw_reasons = data.get('reasons') or {}
        return cls(
            records=tuple(message_from_dict(item) for item in (data.get('records') or ())),
            reasons={str(mid): tuple(str(r) for r in (items or ())) for mid, items in raw_reasons.items()},
            recent_message_ids=frozenset(str(mid) for mid in (data.get('recent_message_ids') or ())),
            recent_rounds=int(data.get('recent_rounds', 0)),
            recent_tokens=int(data.get('recent_tokens', 0)),
        )


def build_t2_protection(
    messages: Sequence[Message], state: FocusState, *, relationship_message_ids: Sequence[str] = (),
) -> T2Protection:
    """Full history remains visible; only this snapshot's selected records are immutable.

    A response plus adjacent tool results forms a business round. The preserved suffix
    includes intervening communications and must satisfy both the 4-round and 20k caps.
    An oversized final round leaves the recent window empty, not the other safeguards.
    """
    messages = list(messages)
    reasons: dict[str, list[str]] = {}

    def protect(index: int, reason: str, *, paired: bool = False) -> None:
        if not 0 <= index < len(messages):
            return
        mid = messages[index].message_id
        if reason not in reasons.setdefault(mid, []):
            reasons[mid].append(reason)
        if paired and index + 1 < len(messages) and isinstance(messages[index + 1], ToolMessage):
            protect(index + 1, reason)

    assistant_indices = [i for i, m in enumerate(messages) if isinstance(m, AssistantMessage)]
    suffix_tokens = [0] * (len(messages) + 1)
    for i in range(len(messages) - 1, -1, -1):
        suffix_tokens[i] = suffix_tokens[i + 1] + estimate_message_tokens(messages[i])
    recent_start = len(messages)
    recent_rounds = 0
    for index in reversed(assistant_indices[-T2_MAX_PRESERVED_LLM_REQUESTS:]):
        if not _complete_round(messages, index) or suffix_tokens[index] > T2_MAX_PRESERVED_TOKENS:
            break
        recent_start = index
        recent_rounds += 1
    for i in range(recent_start, len(messages)):
        protect(i, 'recent_window')

    nonterminal = {p.problem_id for p in state.problems if p.state != 'closed'}
    if state.current_problem_id:
        nonterminal.add(state.current_problem_id)
    anchors = {
        mid
        for segment in state.segments
        if segment.problem_id in nonterminal or segment.resolve_message_id is None
        for mid in (segment.focus_message_id, segment.resolve_message_id)
        if mid
    }
    anchors.update(
        mid for p in state.problems if p.problem_id in nonterminal
        for mid in (p.focus_message_id, p.resolve_message_id) if mid
    )
    boundary_index = next(
        (i for i, m in enumerate(messages) if m.message_id == state.inherited_until_message_id), -1,
    )
    last_assistant = assistant_indices[-1] if assistant_indices else -1
    unprocessed_after = max(last_assistant, boundary_index)
    for i, message in enumerate(messages):
        if isinstance(message, AgentDefinitionMessage):
            protect(i, 'agent_definition')
        elif isinstance(message, CompactionMessage) and message.raw is not None:
            protect(i, 'native_compaction')
        if message.message_id in anchors:
            protect(i, 'problem_state_anchor', paired=True)
        if message.message_id in relationship_message_ids:
            protect(i, 'live_relationship', paired=True)
        if i > unprocessed_after and (
            type(message) is UserMessage or isinstance(message, (LocalAgentMessage, RemoteAgentMessage))
        ):
            protect(i, 'unprocessed_communication')
        if isinstance(message, AssistantMessage) and not _complete_round(messages, i):
            protect(i, 'incomplete_tool_round', paired=True)

    return T2Protection(
        records=tuple(m for m in messages if m.message_id in reasons),
        reasons={mid: tuple(items) for mid, items in reasons.items()},
        recent_message_ids=frozenset(m.message_id for m in messages[recent_start:]),
        recent_rounds=recent_rounds,
        recent_tokens=suffix_tokens[recent_start],
    )
