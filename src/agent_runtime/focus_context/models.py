"""Serializable focus-context records. Jobs never own the live business conversation."""
from __future__ import annotations
from dataclasses import asdict, dataclass, field
from typing import Any, Literal
from agent_runtime.conversation_message.message.models import Message
from agent_runtime.conversation_message.message.message_codec import message_to_dict, message_from_dict

ProblemState = Literal['open', 'closed']
Outcome = Literal['solved', 'unsolvable', 'obsolete']
Compaction = Literal['none', 'pending', 'running', 'applied', 'failed']
JobStatus = Literal['queued', 'running', 'ready', 'applied', 'failed', 'aborted']
TERMINAL_JOB_STATUSES = frozenset({'applied', 'failed', 'aborted'})

@dataclass(frozen=True)
class Problem:
    problem_id: str
    title: str
    parent_id: str | None = None
    state: ProblemState = 'open'
    outcome: Outcome | None = None
    compaction: Compaction = 'none'
    focus_message_id: str = ''
    resolve_message_id: str | None = None
    tokens_before: int | None = None
    tokens_after: int | None = None
    error: str | None = None

@dataclass(frozen=True)
class FocusState:
    problems: tuple[Problem, ...] = ()
    applied_patches: tuple[str, ...] = ()
    session_version: int = 0
    inherited_until_message_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> FocusState:
        data = raw or {}
        return cls(
            problems=tuple(Problem(**{k: v for k, v in p.items() if k in Problem.__dataclass_fields__}) for p in data.get('problems', ())),
            applied_patches=tuple(data.get('applied_patches', ())),
            session_version=int(data.get('session_version', 0)),
            inherited_until_message_id=data.get('inherited_until_message_id'),
        )

@dataclass(frozen=True)
class Block:
    label: str
    kind: str
    part_index: int
    result_index: int | None = None
    retention: str = 'free'
    referenced: bool = False

@dataclass(frozen=True)
class Unit:
    unit_id: str
    messages: tuple[Message, ...]
    problem_id: str | None
    kind: str
    blocks: tuple[Block, ...] = ()

@dataclass(frozen=True)
class Snapshot:
    problem: Problem
    units: tuple[Unit, ...]
    prefix: tuple[Message, ...]
    unit_hashes: dict[str, str]
    anchored_unit_ids: tuple[str, ...] = ()
    prompt_version: str = ''

@dataclass(frozen=True)
class Patch:
    patch_id: str
    job_id: str
    problem_id: str
    units: dict[str, tuple[Message, ...] | None]
    unit_hashes: dict[str, str]
    result_hashes: dict[str, str]
    tokens_before: int
    tokens_after: int
    message_id_map: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            'patch_id': self.patch_id, 'job_id': self.job_id, 'problem_id': self.problem_id,
            'units': {key: [message_to_dict(m) for m in value] if value is not None else None for key, value in self.units.items()},
            'unit_hashes': self.unit_hashes, 'result_hashes': self.result_hashes,
            'tokens_before': self.tokens_before, 'tokens_after': self.tokens_after,
            'message_id_map': dict(self.message_id_map),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Patch:
        return cls(**{**data, 'units': {key: tuple(message_from_dict(m) for m in value) if value is not None else None for key, value in data['units'].items()}})

@dataclass(frozen=True)
class FocusJob:
    job_id: str
    conversation_id: str
    problem_id: str
    task_id: str
    agent_instance_id: str
    scene_id: str | None = None
    status: JobStatus = 'queued'
    attempt: int = 0
    error: str | None = None
    created_order: int = 0
