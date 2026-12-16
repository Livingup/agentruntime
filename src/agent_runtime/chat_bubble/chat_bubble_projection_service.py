# -*- coding: utf-8 -*-
"""Backend authoritative Chat Bubble & LLM TimeLine projection service."""
from __future__ import annotations

import asyncio
import logging
from collections import Counter, OrderedDict
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from agent_runtime.infrastructure.projection_fact import ProjectionFact
from weakref import WeakValueDictionary

from agent_runtime.chat_bubble.chat_bubble_message import (
    CHAT_BUBBLE_INTERACTION_STATE_ANSWERED,
    CHAT_BUBBLE_ROLE_AGENT,
    ChatBubbleMessage,
)
from agent_runtime.chat_bubble.chat_bubble_service import ChatBubbleService
from agent_runtime.chat_bubble.execution_process_projector import (
    MILESTONE_EXECUTION_EVENT_TYPES,
    build_accepted_user_bubble,
    build_assistant_conversation_bubble,
    build_execution_interrupted_bubble,
    build_interaction_requested_bubble,
    build_lifecycle_conversation_bubble,
    build_task_boundary_bubble,
    build_user_visible_tool_conversation_bubble,
    execution_process_event_llm_id,
    execution_process_status,
    execution_process_text,
    finalize_superseded_execution_process,
    is_execution_process_event,
    is_superseded_execution_process,
    is_task_boundary_event,
    recover_streaming_execution_process_metadata,
    reduce_execution_process_metadata,
    serialize_chat_bubble_dto,
    strip_user_visible_tool_previews_from_metadata,
)
from agent_runtime.communication.communication_message import CommunicationMessage
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
    PublishCommunicationMessageRequest,
)
from agent_runtime.communication.runtime_event_publisher import RuntimeEventNotAccepted
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

logger = logging.getLogger(__name__)

_DEFAULT_STREAM_FLUSH_DELAY_SECONDS = 1.0
_MAX_SCOPES = 256
_MAX_PENDING_BYTES = 16 << 20
_MAX_SCOPE_BYTES = 2 << 20
_MAX_NOTICE_BYTES = 8 << 20
_MAX_SCENE_NOTICE_BYTES = 2 << 20
_MAX_SCENE_NOTICES = 64
_MAX_NOTICES = 256
_MAX_SENDERS = 8


def _weight(value: Any, budget: int, depth: int = 0) -> int:
    """Conservative retained bytes for bounded JSON-like payloads. Stop at the cap."""
    if depth > 32 or budget < 0:
        return max(0, budget + 1)
    if isinstance(value, str):
        return 80 + 4 * len(value)
    if isinstance(value, (bytes, bytearray)):
        return 80 + len(value)
    if not isinstance(value, (dict, tuple, list)):
        return 64
    mapping = isinstance(value, dict)
    size = 128 + (96 if mapping else 16) * len(value)
    if size > budget:
        return size
    for key in value:
        if mapping:
            size += _weight(key, budget - size, depth + 1)
        size += _weight(value[key] if mapping else key, budget - size, depth + 1)
        if size > budget:
            break
    return size


@dataclass(slots=True)
class _Notice:
    scene: str
    owner: str
    key: str
    size: int
    bubble: ChatBubbleMessage | None
_MAX_TOOL_INPUT_CACHE = 64
_MAX_RESOLVED_INTERACTION_CACHE = 64
_STREAM_SCENE_PREFIX = "stream-scene-"


def _non_blank(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _scene_id_for_message(message: CommunicationMessage) -> str | None:
    meta = message.metadata or {}
    payload = message.payload if isinstance(message.payload, dict) else {}
    scene_id = _non_blank(meta.get("scene_id")) or _non_blank(payload.get("scene_id"))
    if scene_id:
        return scene_id
    if isinstance(message.stream_id, str) and message.stream_id.startswith(_STREAM_SCENE_PREFIX):
        return _non_blank(message.stream_id[len(_STREAM_SCENE_PREFIX):])
    return None


def _agent_instance_id_for_message(message: CommunicationMessage) -> str | None:
    payload = message.payload if isinstance(message.payload, dict) else {}
    meta = message.metadata or {}
    owner = _non_blank(meta.get('agent_instance_id'))
    return owner if _non_blank(payload.get('agent_instance_id')) in (None, owner) else None


def _bounded_set(mapping: OrderedDict[str, Any], key: str, value: Any, limit: int) -> None:
    if key in mapping:
        mapping.move_to_end(key)
    mapping[key] = value
    while len(mapping) > limit:
        mapping.popitem(last=False)


@dataclass(slots=True)
class _ScopeProjectionState:
    active_execution: dict[str, Any] | None = None
    active_bubble_id: str | None = None
    active_created_at: str | None = None
    active_task_id: str | None = None
    active_conversation_id: str | None = None
    active_last_message_id: str | None = None
    dirty: bool = False
    flush_task: asyncio.Task[None] | None = None
    round_initialized: bool = False
    last_execution_round: int = 0
    tool_inputs_by_call_id: OrderedDict[str, dict[str, Any]] = field(default_factory=OrderedDict)
    last_resolved_interactions: OrderedDict[str, str] = field(default_factory=OrderedDict)
    early_resolutions: OrderedDict[str, CommunicationMessage] = field(default_factory=OrderedDict)
    last_execution_seq: int = 0
    execution_boot: str | None = None
    task_id: str | None = None
    run_id: str | None = None
    retired_tasks: OrderedDict[str, bool] = field(default_factory=OrderedDict)
    retired_runs: OrderedDict[str, bool] = field(default_factory=OrderedDict)

    def clear_active_execution(self) -> None:
        self.active_execution = None
        self.active_bubble_id = None
        self.active_created_at = None
        self.active_task_id = None
        self.active_conversation_id = None
        self.active_last_message_id = None
        self.dirty = False

    def cancel_flush_task(self) -> None:
        task = self.flush_task
        self.flush_task = None
        if task is not None and not task.done():
            get_runtime_task_registry().cancel(
                task,
                message="chat bubble projection flush cancelled",
                diagnostic_context={"component": "chat_bubble_projection"},
            )


class ChatBubbleProjectionService:
    """Projects runtime communication events directly into chat_bubbles.db."""

    def __init__(
        self,
        *,
        chat_bubble_service: ChatBubbleService,
        communication_gateway: CommunicationGateway,
        flush_delay_seconds: float = _DEFAULT_STREAM_FLUSH_DELAY_SECONDS,
    ) -> None:
        self._chat_bubble_service = chat_bubble_service
        self._communication_gateway = communication_gateway
        self._flush_delay_seconds = max(0.0, float(flush_delay_seconds))
        self._scene_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._scopes: OrderedDict[tuple[str, str], _ScopeProjectionState] = OrderedDict()
        self._closing = False
        self._pending = 0
        self._pending_bytes = 0
        self._drained = asyncio.Event()
        self._drained.set()
        self._notices: dict[str, OrderedDict[str, _Notice]] = {}
        self._ready: OrderedDict[str, None] = OrderedDict()
        self._busy: set[str] = set()
        self._notifiers: set[asyncio.Task] = set()
        self._notice_bytes: Counter[str] = Counter()
        self._total_notice_bytes = 0
        self._notice_count = 0
        self._stats: Counter[str] = Counter()

    def perf_snapshot(self) -> dict[str, int]:
        return {**self._stats, 'pending': self._pending, 'pending_bytes': self._pending_bytes,
                'notices': self._notice_count, 'notice_bytes': self._total_notice_bytes,
                'senders': len(self._busy), 'scopes': len(self._scopes)}

    @staticmethod
    def _worker(coro, name: str) -> asyncio.Task:
        try:
            return get_runtime_task_registry().create_task(
                coro, task_name=name, owner_type='chat_bubble_projection', owner_id='runtime', task_class=name,
            )
        except BaseException:
            coro.close()
            raise

    async def _write(self, operation, **kwargs):
        # Retry only the identical write, never re-run a partially folded event.
        for attempt in range(3):
            try:
                clock = asyncio.get_running_loop().time
                started = clock()
                result = await operation(**kwargs)
                self._stats['commit_us'] += int((clock() - started) * 1_000_000)
                self._stats['commits'] += 1
                return result
            except (ValueError, TypeError, KeyError):
                raise
            except Exception:
                if attempt == 2:
                    raise
                self._stats['retries'] += 1
                await asyncio.sleep(0.05 * (attempt + 1))

    async def adrain(self) -> None:
        await self._drained.wait()
        if self._stats['failed'] or self._stats['rejected']:
            raise RuntimeError('ChatBubble projection incomplete; check projection diagnostics')

    def _lock_for_scene(self, scene_id: str) -> asyncio.Lock:
        lock = self._scene_locks.get(scene_id)
        if lock is None:
            lock = asyncio.Lock()
            self._scene_locks[scene_id] = lock
        return lock

    def _scope_state(self, scene_id: str, agent_instance_id: str) -> _ScopeProjectionState:
        key = (scene_id, agent_instance_id)
        state = self._scopes.get(key)
        if state is not None:
            self._scopes.move_to_end(key)
            return state
        if len(self._scopes) >= _MAX_SCOPES:
            for old, cached in self._scopes.items():
                lock = self._scene_locks.get(old[0])
                if (cached.dirty or cached.flush_task or cached.early_resolutions
                        or (lock is not None and lock.locked() and old[0] != scene_id)
                        or (cached.active_execution and cached.active_execution.get('process_status') == 'streaming')):
                    continue
                del self._scopes[old]
                self._stats['evicted'] += 1
                break
            else:
                self._stats['rejected'] += 1
                raise RuntimeEventNotAccepted('ChatBubble active scope capacity exhausted')
        state = _ScopeProjectionState()
        self._scopes[key] = state
        return state

    async def on_runtime_progress(self, message: CommunicationMessage) -> None:
        # These events have no other business transaction. Admission remains
        # synchronous before transport, including atomic visible tool results.
        if is_execution_process_event(message.type) or message.type == 'agent.lifecycle.message':
            await self.on_communication_message(message)

    @staticmethod
    def _settles_active(fact: ProjectionFact, scope: _ScopeProjectionState) -> bool:
        active = scope.active_execution
        if not active or scope.active_task_id != fact.task_id:
            return False
        if is_task_boundary_event(fact.event):
            return True
        lease = _int_or_none(active.get('execution_version'))
        version = _int_or_none(fact.payload.get('execution_version'))
        if fact.event == 'agent.execution.interrupted':
            if version is None:
                # Both live failure and startup repair use the pre-transition version.
                prefix = f'{fact.event}:{fact.task_id}:{fact.owner}:'
                suffix = fact.key.removeprefix(prefix)
                if fact.key.startswith(prefix) and suffix.isascii() and suffix.isdecimal() and len(suffix) <= 19:
                    version = int(suffix)
            return lease is not None and lease == version
        if fact.event != 'user.message.accepted' or lease is None or version is None:
            return False
        incoming_turn = _int_or_none(fact.payload.get('execution_turn'))
        current_turn = _int_or_none(active.get('execution_turn'))
        return lease < version or (lease == version and incoming_turn is not None
                                   and current_turn is not None and current_turn < incoming_turn)

    async def project_fact(self, fact: ProjectionFact) -> None:
        scene, owner, event = fact.scene_id, fact.owner, fact.event
        if self._closing:
            raise RuntimeEventNotAccepted('Projection closed')
        settlement = event == 'agent.instance.status_changed'
        payload = fact.payload['request'] if settlement else fact.payload
        resolution = fact.payload['interaction_resolution'] if settlement else None
        if (payload.get('agent_instance_id', owner) != owner or payload.get('scene_id', scene) != scene
                or payload.get('task_id', fact.task_id) != fact.task_id):
            raise ValueError('Mismatched fact owner')
        message = CommunicationMessage(
            message_id=fact.key, stream_id=_STREAM_SCENE_PREFIX + scene, seq=0, topic='runtime',
            type=event, actor_id=owner, created_at=datetime.fromisoformat(fact.created_at), payload=payload,
            metadata=dict(scene_id=scene, agent_instance_id=owner, task_id=fact.task_id,
                          root_agent_instance_id=fact.root_id, conversation_id=fact.conversation_id),
        )
        boundary = is_task_boundary_event(event)
        builder = build_task_boundary_bubble if boundary else {
            'user.message.accepted': build_accepted_user_bubble,
            'user.message.undelivered': build_accepted_user_bubble,
            'agent.assistant.message.received': build_assistant_conversation_bubble,
            'agent.execution.interrupted': build_execution_interrupted_bubble,
            'agent.interaction.requested': build_interaction_requested_bubble,
            'agent.instance.status_changed': build_interaction_requested_bubble,
            'agent.lifecycle.message': build_lifecycle_conversation_bubble,
        }[event]
        spec = builder(scene, message)
        if spec is None:
            raise ValueError('Unprojectable durable fact')
        if event == 'user.message.undelivered':
            spec['status'] = 'failed'
            spec['metadata']['undelivered'] = True
        clock = asyncio.get_running_loop().time
        started = clock()
        async with self._lock_for_scene(scene):
            self._stats['lock_wait_us'] += int((clock() - started) * 1_000_000)
            scope = self._scopes.get((scene, owner))
            same_task = scope is not None and scope.task_id == fact.task_id
            saved = await self._write(self._chat_bubble_service.acommit_fact, spec=spec,
                                      resolution=resolution, legacy_root=fact.root_id == owner)
            if saved is None:
                return
            if same_task and self._settles_active(fact, scope):
                await self._finalize_open_execution(scene, owner, scope, fact.created_at,
                                                    recover_open=event == 'agent.execution.interrupted')
            if same_task and boundary and fact.task_id not in scope.retired_tasks:
                _bounded_set(scope.retired_tasks, fact.task_id, True, 64)
                scope.run_id = None
                scope.last_execution_round = 0
                scope.tool_inputs_by_call_id.clear()
            self._stats['facts'] += 1
        if saved is not None:
            await self._broadcast_bubble(saved)

    async def on_communication_message(self, message: CommunicationMessage) -> None:
        """Return after the scene's milestone commits; only replaceable deltas may be dirty."""
        if message.type == 'agent.instance.status_changed' and not message.payload.get('interaction_resolution'):
            return
        if not (is_execution_process_event(message.type) or is_task_boundary_event(message.type)
                or message.type in {'user.message.accepted', 'agent.assistant.message.received',
                                    'agent.interaction.requested', 'agent.lifecycle.message',
                                    'agent.execution.interrupted', 'agent.instance.status_changed'}):
            return
        scene = _scene_id_for_message(message)
        if not scene or not _agent_instance_id_for_message(message):
            return
        if message.stream_id != _STREAM_SCENE_PREFIX + scene:
            return
        if _non_blank(message.payload.get('scene_id')) not in (None, scene):
            return
        owner = _agent_instance_id_for_message(message)
        if not owner:
            return
        size = _weight((message.payload, message.metadata), _MAX_PENDING_BYTES)
        if self._closing or self._pending >= 512 or self._pending_bytes + size > _MAX_PENDING_BYTES:
            self._stats['rejected'] += 1
            raise RuntimeEventNotAccepted('ChatBubble projection closed or saturated')
        self._pending += 1
        self._pending_bytes += size
        self._drained.clear()
        try:
            clock = asyncio.get_running_loop().time
            waiting = clock()
            async with self._lock_for_scene(scene):
                self._stats['lock_wait_us'] += int((clock() - waiting) * 1_000_000)
                await self._handle_message_locked(scene, owner, message)
            self._stats['processed'] += 1
        except RuntimeEventNotAccepted:
            raise
        except Exception as exc:
            self._stats['failed'] += 1
            logger.exception('chat_bubble.projection_failed type=%s', message.type)
            raise RuntimeEventNotAccepted('ChatBubble projection did not commit') from exc
        finally:
            self._pending -= 1
            self._pending_bytes -= size
            if not self._pending:
                self._drained.set()

    async def _handle_message_locked(
        self,
        scene_id: str,
        agent_instance_id: str,
        message: CommunicationMessage,
    ) -> None:
        scope = self._scope_state(scene_id, agent_instance_id)
        event_type = message.type
        task = _non_blank(message.metadata.get('task_id'))
        run = _non_blank(message.metadata.get('run_id'))
        if event_type == 'agent.instance.status_changed':
            await self._handle_status_changed(scene_id, agent_instance_id, scope, message)
            return
        if run and run in scope.retired_runs:
            self._stats['stale_run'] += 1
            return
        if not scope.round_initialized:
            await self._ensure_round_initialized(scene_id, agent_instance_id, scope)
        if task and task in scope.retired_tasks:
            self._stats['stale_task'] += 1
            return
        if scope.active_execution and task == scope.active_task_id and is_execution_process_event(event_type):
            lease = _int_or_none(scope.active_execution.get('execution_version'))
            version = _int_or_none(message.metadata.get('execution_version'))
            turn = _int_or_none(scope.active_execution.get('execution_turn'))
            incoming_turn = _int_or_none(message.metadata.get('execution_turn'))
            if lease is not None and version is not None:
                if version < lease or (version == lease and turn is not None
                                       and incoming_turn is not None and incoming_turn < turn):
                    self._stats['stale_run'] += 1
                    return
                if version > lease:
                    await self._finalize_open_execution(
                        scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=True,
                    )
        if task and scope.task_id and task != scope.task_id:
            if is_task_boundary_event(event_type) or event_type == 'agent.execution.interrupted':
                self._stats['stale_task'] += 1
                return
            await self._finalize_open_execution(
                scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=True,
            )
            _bounded_set(scope.retired_tasks, scope.task_id, True, 64)
            if scope.run_id:
                _bounded_set(scope.retired_runs, scope.run_id, True, 64)
            scope.last_execution_seq = 0
            scope.tool_inputs_by_call_id.clear()
            scope.last_execution_round = 0
            scope.round_initialized = True
            scope.run_id = None
        if task:
            scope.task_id = task
        if run and not is_task_boundary_event(event_type):
            if run in scope.retired_runs:
                self._stats['stale_run'] += 1
                return
            if scope.run_id and scope.run_id != run:
                if event_type not in {'user.message.accepted', 'llm.request.started'}:
                    self._stats['stale_run'] += 1
                    return
                _bounded_set(scope.retired_runs, scope.run_id, True, 64)
                scope.tool_inputs_by_call_id.clear()
            scope.run_id = run

        if event_type == 'user.message.accepted':
            spec = build_accepted_user_bubble(scene_id, message)
            if spec is None:
                return
            if scope.active_execution and await self._chat_bubble_service.aget_scoped_message(
                scene_id, agent_instance_id, spec['bubble_id'],
            ) is not None:
                return
            await self._finalize_open_execution(
                scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=False,
            )
            await self._persist_and_broadcast(spec)
            return

        if event_type == "agent.assistant.message.received":
            spec = build_assistant_conversation_bubble(scene_id, message)
            if spec is not None:
                await self._persist_and_broadcast(spec)
            return

        if event_type == "agent.lifecycle.message":
            spec = build_lifecycle_conversation_bubble(scene_id, message)
            if spec is not None:
                await self._persist_and_broadcast(spec)
            return

        if event_type == "agent.interaction.requested":
            spec = build_interaction_requested_bubble(scene_id, message)
            if spec is not None:
                bubble_id = spec['bubble_id']
                early = scope.early_resolutions.get(bubble_id)
                if early is not None:
                    resolution = early.payload['interaction_resolution']
                    if (early.metadata.get('task_id') != spec.get('task_id')
                            or resolution.get('interaction_id') != spec['metadata']['interaction_id']):
                        return
                    kind = resolution['kind']
                    spec['interaction_state'] = 'answered' if kind == 'answered' else 'none'
                    spec['selected_option_id'] = resolution.get('selected_option_id')
                    spec['metadata'].update(interaction_resolution=kind, interaction_state=spec['interaction_state'])
                await self._persist_and_broadcast(spec)
                scope.early_resolutions.pop(bubble_id, None)
            return

        if event_type == "agent.execution.interrupted":
            await self._finalize_open_execution(
                scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=True,
            )
            spec = build_execution_interrupted_bubble(scene_id, message)
            if spec is not None:
                await self._persist_and_broadcast(spec)
            return

        if is_task_boundary_event(event_type):
            await self._finalize_open_execution(
                scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=False,
            )
            spec = build_task_boundary_bubble(scene_id, message)
            if spec is not None:
                await self._persist_and_broadcast(spec)
            if task:
                _bounded_set(scope.retired_tasks, task, True, 64)
            scope.run_id = None
            scope.tool_inputs_by_call_id.clear()
            scope.last_execution_round = 0
            scope.round_initialized = True
            return

        if is_execution_process_event(event_type):
            await self._handle_execution_event(scene_id, agent_instance_id, scope, message)

    async def _handle_status_changed(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
        message: CommunicationMessage,
    ) -> None:
        payload = message.payload if isinstance(message.payload, dict) else {}
        resolution = payload.get("interaction_resolution")
        if not isinstance(resolution, dict):
            return
        bubble_id = _non_blank(resolution.get("bubble_id"))
        kind = _non_blank(resolution.get("kind"))
        if not bubble_id or kind not in {"answered", "superseded"}:
            return
        selected_option_id = _non_blank(resolution.get("selected_option_id"))
        interaction_id = _non_blank(resolution.get("interaction_id"))
        resolution_key = f"{kind}:{selected_option_id or ''}:{interaction_id or ''}"
        if scope.last_resolved_interactions.get(bubble_id) == resolution_key:
            return
        updated = await self._write(
            self._chat_bubble_service.apatch_interaction_resolution,
            scene_id=scene_id,
            agent_instance_id=agent_instance_id, task_id=message.metadata.get('task_id'),
            legacy_root=agent_instance_id == message.metadata.get('root_agent_instance_id'),
            bubble_id=bubble_id,
            resolution_kind=kind,  # type: ignore[arg-type]
            selected_option_id=selected_option_id,
            interaction_id=interaction_id,
            communication_seq=message.seq,
        )
        if updated is None:
            if (bubble_id not in scope.early_resolutions and len(scope.early_resolutions) >= _MAX_RESOLVED_INTERACTION_CACHE
                    or _weight(resolution, 8192) > 8192):
                self._stats['rejected'] += 1
                raise RuntimeEventNotAccepted('ChatBubble unmatched resolution capacity exhausted')
            scope.early_resolutions[bubble_id] = replace(
                message, payload={'interaction_resolution': resolution},
                metadata={'task_id': message.metadata.get('task_id')},
            )
            return
        _bounded_set(scope.last_resolved_interactions, bubble_id, resolution_key, _MAX_RESOLVED_INTERACTION_CACHE)
        if kind == "superseded" and updated.interaction_state == CHAT_BUBBLE_INTERACTION_STATE_ANSWERED:
            return
        if updated.agent_instance_id == agent_instance_id:
            await self._broadcast_bubble(updated)

    async def _ensure_round_initialized(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
    ) -> None:
        if scope.round_initialized:
            return
        anchor = await self._chat_bubble_service.afind_latest_timeline_anchor(scene_id, agent_instance_id)
        if anchor and anchor.task_id:
            if anchor.metadata.get('bubble_kind') == 'task_boundary':
                _bounded_set(scope.retired_tasks, anchor.task_id, True, 64)
            else:
                scope.task_id = anchor.task_id
                scope.execution_boot = _non_blank(anchor.metadata.get('projection_boot'))
                scope.last_execution_seq = _int_or_none(anchor.metadata.get('projection_seq')) or 0
        if (anchor is None or anchor.metadata.get('bubble_kind') == 'task_boundary'
                or (scope.task_id and anchor.task_id and scope.task_id != anchor.task_id)):
            scope.last_execution_round = 0
        else:
            meta = anchor.metadata
            stored_end = _int_or_none(meta.get("execution_round_end"))
            stored_round = _int_or_none(meta.get("execution_round"))
            iterations = meta.get("iterations")
            iter_count = len(iterations) if isinstance(iterations, list) and len(iterations) > 0 else 1
            if stored_end is not None and stored_end > 0:
                scope.last_execution_round = stored_end
            elif stored_round is not None and stored_round > 0:
                scope.last_execution_round = stored_round + iter_count - 1
            else:
                scope.last_execution_round = 0
        scope.round_initialized = True

    async def _handle_execution_event(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
        message: CommunicationMessage,
    ) -> None:
        payload = message.payload if isinstance(message.payload, dict) else {}
        source_seq = _int_or_none(message.metadata.get('projection_seq')) or message.seq
        boot = _non_blank(message.metadata.get('projection_boot'))
        if boot == scope.execution_boot and 0 < source_seq <= scope.last_execution_seq:
            return
        if message.type == "tool.call.started":
            tool_call_id = _non_blank(payload.get("tool_call_id"))
            if tool_call_id:
                raw_args = payload.get("arguments_preview")
                if not isinstance(raw_args, dict):
                    raw_input = payload.get("input")
                    raw_args = raw_input if isinstance(raw_input, dict) else ({} if raw_input is None else {"input": raw_input})
                if _weight(raw_args, 8192) <= 8192:
                    _bounded_set(scope.tool_inputs_by_call_id, tool_call_id, dict(raw_args), _MAX_TOOL_INPUT_CACHE)

        started_new_bubble = False
        if message.type == "llm.request.started" and scope.active_execution is not None:
            incoming_llm_id = execution_process_event_llm_id(message)
            if is_superseded_execution_process(scope.active_execution, incoming_llm_id):
                await self._finalize_open_execution(
                    scene_id, agent_instance_id, scope, message.created_at.isoformat(), recover_open=False,
                )

        current = scope
        # Reduce into a candidate; an unsuccessful write must leave the old snapshot retryable.
        scope = replace(current, flush_task=None)
        if scope.active_execution is None:
            next_round = scope.last_execution_round + 1
            bubble_id = f"execution-process-{message.message_id}"
            created_at = message.created_at.isoformat()
            scope.active_bubble_id = bubble_id
            scope.active_created_at = created_at
            scope.active_execution = {
                "bubble_kind": "execution_process",
                "bubble_id": bubble_id,
                "process_status": "streaming",
                "execution_round": next_round,
                "execution_round_end": next_round,
                "agent_instance_id": agent_instance_id,
                "iterations": [],
            }
            started_new_bubble = True

        reduced = reduce_execution_process_metadata(scope.active_execution, message)
        iterations = reduced.get("iterations") or []
        round_start = _int_or_none(reduced.get("execution_round")) or (scope.last_execution_round + 1)
        round_end = round_start + max(1, len(iterations)) - 1
        proc_status = execution_process_status(reduced)
        reduced["execution_round"] = round_start
        reduced["execution_round_end"] = round_end
        reduced["process_status"] = proc_status
        reduced["communication_message_id"] = message.message_id
        reduced['communication_seq'] = message.seq
        reduced['projection_seq'] = source_seq
        reduced['projection_boot'] = message.metadata.get('projection_boot')
        reduced['run_id'] = scope.run_id
        for key in ('execution_version', 'execution_turn'):
            value = _int_or_none(message.metadata.get(key))
            if value is not None:
                reduced[key] = value
        reduced["updated_at"] = message.created_at.isoformat()
        reduced["agent_instance_id"] = agent_instance_id
        reduced["bubble_id"] = scope.active_bubble_id

        scope.active_execution = reduced
        scope.last_execution_round = max(scope.last_execution_round, round_end)
        scope.active_last_message_id = message.message_id

        meta = message.metadata or {}
        if _non_blank(meta.get("task_id")):
            scope.active_task_id = _non_blank(meta.get("task_id"))
        if _non_blank(meta.get("conversation_id")):
            scope.active_conversation_id = _non_blank(meta.get("conversation_id"))

        user_visible_spec: dict[str, Any] | None = None
        if message.type == "tool.call.completed":
            tool_call_id = _non_blank(payload.get("tool_call_id"))
            tool_args = scope.tool_inputs_by_call_id.get(tool_call_id) if tool_call_id else None
            if tool_args is None and tool_call_id:
                tool_args = self._find_tool_arguments(reduced, tool_call_id)
            user_visible_spec = build_user_visible_tool_conversation_bubble(
                scene_id, message, tool_arguments=tool_args,
            )

        if user_visible_spec is not None:
            scope.active_execution = strip_user_visible_tool_previews_from_metadata(reduced)
        if message.type.startswith('tool.call.') or message.type.startswith('llm.tool_call.') or len(iterations) > 1:
            if _weight(scope.active_execution, _MAX_SCOPE_BYTES) > _MAX_SCOPE_BYTES:
                self._stats['rejected'] += 1
                raise RuntimeEventNotAccepted('ChatBubble execution snapshot exceeds scope budget')
        is_terminal = proc_status in {"completed", "failed"}
        is_milestone = (
            started_new_bubble
            or message.type in MILESTONE_EXECUTION_EVENT_TYPES
            or is_terminal
            or user_visible_spec is not None
        )

        scope.dirty = True
        if is_milestone:
            await self._flush_active_execution(scene_id, agent_instance_id, scope, result=user_visible_spec)
            current.cancel_flush_task()
        current.active_execution = scope.active_execution
        current.active_bubble_id = scope.active_bubble_id
        current.active_created_at = scope.active_created_at
        current.active_task_id = scope.active_task_id
        current.active_conversation_id = scope.active_conversation_id
        current.active_last_message_id = scope.active_last_message_id
        current.last_execution_round = scope.last_execution_round
        current.dirty = scope.dirty
        current.execution_boot = boot
        current.last_execution_seq = source_seq
        if not is_milestone:
            self._schedule_flush(scene_id, agent_instance_id, current)

    @staticmethod
    def _find_tool_arguments(metadata: dict[str, Any], tool_call_id: str) -> dict[str, Any] | None:
        for iteration in metadata.get("iterations") or ():
            if not isinstance(iteration, dict):
                continue
            for tool in iteration.get("tools") or ():
                if isinstance(tool, dict) and tool.get("tool_call_id") == tool_call_id:
                    args = tool.get("arguments_preview")
                    return args if isinstance(args, dict) else None
        return None

    async def _finalize_open_execution(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
        completed_at: str,
        *,
        recover_open: bool,
    ) -> None:
        scope.cancel_flush_task()
        if scope.active_execution is None or (
            not scope.dirty and scope.active_execution.get('process_status') in {'completed', 'failed'}
        ):
            scope.clear_active_execution()
            return
        finalized = (
            recover_streaming_execution_process_metadata(scope.active_execution, completed_at)
            if recover_open
            else finalize_superseded_execution_process(scope.active_execution, completed_at)
        )
        iterations = finalized.get("iterations") or []
        round_start = _int_or_none(finalized.get("execution_round")) or (scope.last_execution_round + 1)
        round_end = round_start + max(1, len(iterations)) - 1
        finalized["execution_round"] = round_start
        finalized["execution_round_end"] = round_end
        finalized["process_status"] = execution_process_status(finalized)
        scope.last_execution_round = max(scope.last_execution_round, round_end)
        scope.active_execution = finalized
        scope.dirty = True
        await self._flush_active_execution(scene_id, agent_instance_id, scope)
        scope.clear_active_execution()

    def _schedule_flush(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
    ) -> None:
        if self._closing:
            return
        if scope.flush_task is not None and not scope.flush_task.done():
            return

        async def _delayed_flush() -> None:
            try:
                if self._flush_delay_seconds > 0:
                    await asyncio.sleep(self._flush_delay_seconds)
                if self._closing:
                    return
                async with self._lock_for_scene(scene_id):
                    current = self._scopes.get((scene_id, agent_instance_id))
                    if current is not scope:
                        return
                    scope.flush_task = None
                    if not self._closing and scope.dirty and scope.active_execution is not None:
                        await self._flush_active_execution(scene_id, agent_instance_id, scope)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "ChatBubble throttled flush failed: scene_id=%s agent_instance_id=%s",
                    scene_id,
                    agent_instance_id,
                )

        scope.flush_task = get_runtime_task_registry().create_task(
            _delayed_flush(),
            task_name=f"chat-bubble-flush-{scene_id}-{agent_instance_id}",
            owner_type="chat_bubble_projection",
            owner_id=f"{scene_id}:{agent_instance_id}",
            task_class="chat_bubble_projection_flush",
            diagnostic_context={"scene_id": scene_id, "agent_instance_id": agent_instance_id},
        )

    async def _flush_active_execution(
        self,
        scene_id: str,
        agent_instance_id: str,
        scope: _ScopeProjectionState,
        *,
        result: dict[str, Any] | None = None,
    ) -> None:
        active = scope.active_execution
        bubble_id = scope.active_bubble_id
        if active is None or not bubble_id:
            scope.dirty = False
            return
        persisted_meta = dict(active)
        proc_status = execution_process_status(persisted_meta)
        persisted_meta["process_status"] = proc_status
        spec = {
            "bubble_id": bubble_id,
            "scene_id": scene_id,
            "agent_instance_id": agent_instance_id,
            "task_id": scope.active_task_id,
            "conversation_id": scope.active_conversation_id,
            "role": CHAT_BUBBLE_ROLE_AGENT,
            "status": proc_status,
            "text": execution_process_text(persisted_meta),
            "text_format": "plain_text",
            "channel": "tool",
            "client_message_id": None,
            "backend_message_id": scope.active_last_message_id,
            "pending_message_id": None,
            "interaction_options": (),
            "interaction_state": "none",
            "selected_option_id": None,
            "metadata": persisted_meta,
        }
        if result is None:
            await self._persist_and_broadcast(spec)
        else:
            saved = await self._write(
                self._chat_bubble_service.acommit_execution_result, execution=spec, result=result,
            )
            for bubble in saved:
                await self._broadcast_bubble(bubble)
        scope.dirty = False

    async def _persist_and_broadcast(self, spec: dict[str, Any]) -> None:
        saved = await self._write(self._chat_bubble_service.acreate_message,
            scene_id=spec["scene_id"],
            bubble_id=spec["bubble_id"],
            agent_instance_id=spec["agent_instance_id"],
            task_id=spec.get("task_id"),
            conversation_id=spec.get("conversation_id"),
            role=spec["role"],
            status=spec["status"],
            text=spec["text"],
            text_format=spec["text_format"],
            channel=spec.get("channel"),
            client_message_id=spec.get("client_message_id"),
            backend_message_id=spec.get("backend_message_id"),
            pending_message_id=spec.get("pending_message_id"),
            interaction_options=spec.get("interaction_options") or (),
            interaction_state=spec["interaction_state"],
            selected_option_id=spec.get("selected_option_id"),
            metadata=spec.get("metadata") or {},
        )
        await self._broadcast_bubble(saved)

    async def _broadcast_bubble(self, bubble: ChatBubbleMessage) -> None:
        if self._closing or not bubble.agent_instance_id:
            return
        # The durable commit has already succeeded. Nothing below may fail the command.
        try:
            scene, key = bubble.scene_id, bubble.bubble_id
            queue = self._notices.get(scene)
            if queue is not None and key in queue:
                self._release_notice(queue.pop(key))
                self._stats['notice_coalesced'] += 1
            size = 1024 + _weight((bubble.text, bubble.metadata,
                [(o.option_id, o.label, o.description) for o in bubble.interaction_options]), _MAX_SCENE_NOTICE_BYTES)
            available = min(_MAX_SCENE_NOTICE_BYTES - self._notice_bytes[scene],
                            _MAX_NOTICE_BYTES - self._total_notice_bytes)
            notice = _Notice(scene, bubble.agent_instance_id, key, size, bubble)
            if size > available:
                notice.size = 512 + _weight((scene, key, notice.owner), available)
                notice.bubble = None
            if (self._notice_count >= _MAX_NOTICES or notice.size > available
                    or (queue is not None and len(queue) >= _MAX_SCENE_NOTICES)):
                self._stats['notice_overflow'] += 1
                return
            self._notices.setdefault(scene, OrderedDict())[key] = notice
            self._notice_count += 1
            self._notice_bytes[scene] += notice.size
            self._total_notice_bytes += notice.size
            if scene not in self._busy:
                self._ready[scene] = None
            if len(self._notifiers) < min(_MAX_SENDERS, len(self._ready) + len(self._busy)):
                task = self._worker(self._notify(), 'chat_bubble_notifier')
                self._notifiers.add(task)
        except Exception:
            self._stats['notice_failed'] += 1
            logger.exception('chat_bubble.notice_not_queued')

    def _release_notice(self, item: _Notice) -> None:
        self._notice_count -= 1
        self._total_notice_bytes -= item.size
        self._notice_bytes[item.scene] -= item.size
        if not self._notice_bytes[item.scene]:
            del self._notice_bytes[item.scene]

    async def _notify(self) -> None:
        try:
            while self._ready:
                scene, _ = self._ready.popitem(last=False)
                self._busy.add(scene)
                _, item = self._notices[scene].popitem(last=False)
                try:
                    await self._deliver(item)
                except Exception:
                    self._stats['notice_failed'] += 1
                    logger.warning('chat_bubble.notice_failed')
                finally:
                    self._release_notice(item)
                    self._busy.remove(scene)
                    if self._notices[scene]:
                        self._ready[scene] = None
                    else:
                        del self._notices[scene]
        finally:
            self._notifiers.discard(asyncio.current_task())

    async def _deliver(self, item: _Notice) -> None:
        if item.bubble is not None:
            for attempt in range(3):
                try:
                    async with asyncio.timeout(1):
                        await self._send_notice(item.bubble)
                    return
                except Exception:
                    self._stats['notice_retries'] += 1
                    await asyncio.sleep(0.05 * (attempt + 1))
        self._stats['resync'] += 1
        async with asyncio.timeout(1):
            await self._communication_gateway.publish_message(PublishCommunicationMessageRequest(
                stream_id=f'{_STREAM_SCENE_PREFIX}{item.scene}',
                message_type='chat.bubble.resync', source='chat_bubble_projection',
                payload={'bubble_id': item.key}, actor_id=item.owner,
                metadata={'scene_id': item.scene, 'agent_instance_id': item.owner},
            ))

    async def _send_notice(self, bubble: ChatBubbleMessage) -> None:
        agent_instance_id = bubble.agent_instance_id
        if not agent_instance_id:
            return
        metadata: dict[str, Any] = {
            "scene_id": bubble.scene_id,
            "agent_instance_id": agent_instance_id,
            "bubble_id": bubble.bubble_id,
            "sort_order": bubble.sort_order,
        }
        if bubble.task_id:
            metadata["task_id"] = bubble.task_id
        if bubble.conversation_id:
            metadata["conversation_id"] = bubble.conversation_id

        await self._communication_gateway.publish_message(
            PublishCommunicationMessageRequest(
                stream_id=f"{_STREAM_SCENE_PREFIX}{bubble.scene_id}",
                message_type="chat.bubble.upserted",
                payload={"bubble": serialize_chat_bubble_dto(bubble)},
                source="chat_bubble_projection",
                actor_id=agent_instance_id,
                metadata=metadata,
            )
        )

    async def aevict_scene_state(self, scene_id: str) -> None:
        """Flush dirty execution buffers and evict in-memory projection state for an idle scene."""
        normalized = _non_blank(scene_id)
        if not normalized:
            return
        async with self._lock_for_scene(normalized):
            keys = [key for key in self._scopes if key[0] == normalized]
            for key in keys:
                scope = self._scopes[key]
                scope.cancel_flush_task()
                if scope.dirty:
                    await self._flush_active_execution(key[0], key[1], scope)
                self._scopes.pop(key, None)

    async def aclose(self) -> None:
        """Drain timers and flush any dirty execution snapshots before SQLite shutdown."""
        self._closing = True
        await self._drained.wait()
        timers = [s.flush_task for s in self._scopes.values() if s.flush_task is not None]
        for scene in {key[0] for key in self._scopes}:
            try:
                await self.aevict_scene_state(scene)
            except Exception:
                self._stats['failed'] += 1
                logger.exception('chat_bubble.shutdown_flush_failed')
        await asyncio.gather(*timers, return_exceptions=True)
        if self._notifiers:
            _, pending = await asyncio.wait(tuple(self._notifiers), timeout=1)
            for task in pending:
                get_runtime_task_registry().cancel(task, message='chat bubble shutdown')
            await asyncio.gather(*pending, return_exceptions=True)
        self._stats['shutdown_reconcile'] += self._notice_count
        self._ready.clear()
        self._notices.clear()
        self._notice_bytes.clear()
        self._total_notice_bytes = self._notice_count = 0
        await self.adrain()
