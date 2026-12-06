"""Serializable focus-context records. Jobs never own the live business conversation."""
from __future__ import annotations
from dataclasses import asdict, dataclass, field
from typing import Any, Literal
from agent_runtime.conversation_message.message.models import Message
from agent_runtime.conversation_message.message.message_codec import message_to_dict, message_from_dict

ProblemState = Literal['open', 'shelved', 'closed']
Outcome = Literal['solved', 'unsolvable', 'obsolete', 'shelved']
Compaction = Literal['none', 'pending', 'running', 'applied', 'failed']
JobStatus = Literal['queued', 'running', 'ready', 'applied', 'failed', 'aborted']
TERMINAL_JOB_STATUSES = frozenset({'applied', 'failed', 'aborted'})


@dataclass(frozen=True)
class ProblemSegment:
    segment_id: str
    problem_id: str
    focus_message_id: str
    focus_call_id: str = ''
    resolve_message_id: str | None = None
    resolve_call_id: str | None = None
    outcome: Outcome | None = None
    conclusion: str | None = None
    compaction: Compaction = 'none'
    compaction_message_id: str | None = None
    replaced_read_call_ids: tuple[str, ...] = ()
    replaced_write_call_ids: tuple[str, ...] = ()
    tokens_before: int | None = None
    tokens_after: int | None = None
    error: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ProblemSegment:
        filtered = {k: v for k, v in raw.items() if k in cls.__dataclass_fields__}
        if 'replaced_read_call_ids' in filtered:
            filtered['replaced_read_call_ids'] = tuple(filtered['replaced_read_call_ids'] or ())
        if 'replaced_write_call_ids' in filtered:
            filtered['replaced_write_call_ids'] = tuple(filtered['replaced_write_call_ids'] or ())
        return cls(**filtered)


@dataclass(frozen=True)
class Problem:
    problem_id: str
    title: str
    parent_id: str | None = None
    state: ProblemState = 'open'
    outcome: Outcome | None = None
    conclusion: str | None = None
    compaction: Compaction = 'none'
    focus_message_id: str = ''
    resolve_message_id: str | None = None
    segment_ids: tuple[str, ...] = ()
    tokens_before: int | None = None
    tokens_after: int | None = None
    error: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Problem:
        filtered = {k: v for k, v in raw.items() if k in cls.__dataclass_fields__}
        if 'segment_ids' in filtered:
            filtered['segment_ids'] = tuple(filtered['segment_ids'] or ())
        return cls(**filtered)


@dataclass(frozen=True)
class FocusState:
    problems: tuple[Problem, ...] = ()
    applied_patches: tuple[str, ...] = ()
    session_version: int = 0
    inherited_until_message_id: str | None = None
    current_problem_id: str | None = None
    shelved_problems: dict[str, dict[str, Any]] = field(default_factory=dict)
    segments: tuple[ProblemSegment, ...] = ()
    compaction_sources: dict[str, dict[str, Any]] = field(default_factory=dict)
    bloat_reminded_segment_ids: tuple[str, ...] = ()
    t2_no_safe_snapshot_id: str | None = None
    active_t2_conversation_id: str | None = None
    active_t2_until_message_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> FocusState:
        data = raw or {}
        problems = tuple(Problem.from_dict(p) for p in data.get('problems', ()))
        segments = tuple(ProblemSegment.from_dict(s) for s in data.get('segments', ()))
        shelved_raw = data.get('shelved_problems')
        shelved_problems = dict(shelved_raw) if isinstance(shelved_raw, dict) else {}
        sources_raw = data.get('compaction_sources')
        compaction_sources = dict(sources_raw) if isinstance(sources_raw, dict) else {}
        return cls(
            problems=problems,
            applied_patches=tuple(data.get('applied_patches', ())),
            session_version=int(data.get('session_version', 0)),
            inherited_until_message_id=data.get('inherited_until_message_id'),
            current_problem_id=data.get('current_problem_id'),
            shelved_problems=shelved_problems,
            segments=segments,
            compaction_sources=compaction_sources,
            bloat_reminded_segment_ids=tuple(data.get('bloat_reminded_segment_ids', ())),
            t2_no_safe_snapshot_id=data.get('t2_no_safe_snapshot_id'),
            active_t2_conversation_id=data.get('active_t2_conversation_id'),
            active_t2_until_message_id=data.get('active_t2_until_message_id'),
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
    segment_id: str | None = None


@dataclass(frozen=True)
class Snapshot:
    problem: Problem
    units: tuple[Unit, ...]
    prefix: tuple[Message, ...]
    unit_hashes: dict[str, str]
    anchored_unit_ids: tuple[str, ...] = ()
    prompt_version: str = ''
    segment_id: str = ''
    focus_call_id: str = ''
    resolve_call_id: str = ''
    conclusion: str | None = None
    file_net_diff_section: str = ''
    replaced_read_tool_use_ids: tuple[str, ...] = ()
    replaced_hosted_call_ids: tuple[str, ...] = ()
    replaced_write_tool_use_ids: tuple[str, ...] = ()
    retained_write_resource_ids: tuple[str, ...] = ()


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
    segment_id: str = ''
    compaction_message_id: str | None = None
    read_action: str = 'replace'
    retained_resource_ids: tuple[str, ...] = ()
    replaced_read_call_ids: tuple[str, ...] = ()
    replaced_write_call_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            'patch_id': self.patch_id,
            'job_id': self.job_id,
            'problem_id': self.problem_id,
            'units': {
                key: [message_to_dict(m) for m in value] if value is not None else None
                for key, value in self.units.items()
            },
            'unit_hashes': self.unit_hashes,
            'result_hashes': self.result_hashes,
            'tokens_before': self.tokens_before,
            'tokens_after': self.tokens_after,
            'message_id_map': dict(self.message_id_map),
            'segment_id': self.segment_id,
            'compaction_message_id': self.compaction_message_id,
            'read_action': self.read_action,
            'retained_resource_ids': list(self.retained_resource_ids),
            'replaced_read_call_ids': list(self.replaced_read_call_ids),
            'replaced_write_call_ids': list(self.replaced_write_call_ids),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Patch:
        filtered = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        filtered['units'] = {
            key: tuple(message_from_dict(m) for m in value) if value is not None else None
            for key, value in data['units'].items()
        }
        for key in ('retained_resource_ids', 'replaced_read_call_ids', 'replaced_write_call_ids'):
            if key in filtered:
                filtered[key] = tuple(filtered[key] or ())
        return cls(**filtered)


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
    segment_id: str = ''
