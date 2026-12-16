# -*- coding: utf-8 -*-
"""Chat Bubble 前端消息气泡领域服务。"""
from __future__ import annotations

import inspect
import json
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from threading import RLock
from typing import Any, Literal
from uuid import uuid4

from agent_runtime.chat_bubble.chat_bubble_message import (
    CHAT_BUBBLE_INTERACTION_STATE_ANSWERED,
    CHAT_BUBBLE_INTERACTION_STATE_NONE,
    CHAT_BUBBLE_INTERACTION_STATE_PENDING,
    CHAT_BUBBLE_STATUS_COMPLETED,
    ChatBubbleInteractionOption,
    ChatBubbleInteractionState,
    ChatBubbleMessage,
    ChatBubbleRole,
    ChatBubbleStatus,
    ChatBubbleTextFormat,
)
from agent_runtime.chat_bubble.chat_bubble_repository import ChatBubbleRepository, ChatBubbleTx
from agent_runtime.chat_bubble.execution_process_projector import (
    execution_process_status,
    execution_process_text,
    recover_streaming_execution_process_metadata,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread


def _new_bubble_id() -> str:
    """生成带业务前缀的前端消息气泡 ID，方便排障时识别对象类型。"""
    return f"chat-bubble-{uuid4().hex}"


def _require_non_blank(value: str, field_name: str) -> None:
    """校验 Chat Bubble 业务字段不能为空。"""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} 不能为空。")
    if value != value.strip():
        raise ValueError(f"{field_name} 不能包含首尾空白字符。")


def _create_candidate(
    *,
    scene_id: str,
    actual_bubble_id: str,
    role: ChatBubbleRole,
    text: str,
    agent_instance_id: str | None,
    task_id: str | None,
    conversation_id: str | None,
    status: ChatBubbleStatus,
    text_format: ChatBubbleTextFormat,
    channel: str | None,
    client_message_id: str | None,
    backend_message_id: str | None,
    pending_message_id: str | None,
    interaction_options: tuple[ChatBubbleInteractionOption, ...],
    interaction_state: ChatBubbleInteractionState,
    selected_option_id: str | None,
    sort_order: int | None,
    metadata: dict[str, Any] | None,
) -> ChatBubbleMessage:
    actual_interaction_state = interaction_state
    if selected_option_id is not None and actual_interaction_state == CHAT_BUBBLE_INTERACTION_STATE_PENDING:
        actual_interaction_state = CHAT_BUBBLE_INTERACTION_STATE_ANSWERED

    return ChatBubbleMessage(
        bubble_id=actual_bubble_id,
        scene_id=scene_id,
        agent_instance_id=agent_instance_id,
        task_id=task_id,
        conversation_id=conversation_id,
        role=role,
        status=status,
        text=text,
        text_format=text_format,
        channel=channel,
        client_message_id=client_message_id,
        backend_message_id=backend_message_id,
        pending_message_id=pending_message_id,
        interaction_options=interaction_options,
        interaction_state=actual_interaction_state,
        selected_option_id=selected_option_id,
        sort_order=max(sort_order or 0, 0),
        metadata=metadata or {},
    )


def _versioned(message: ChatBubbleMessage, previous: ChatBubbleMessage | None) -> ChatBubbleMessage:
    revision = previous.metadata.get('bubble_revision') if previous else None
    revision = revision if type(revision) is int and revision > 0 else 0
    return replace(message, metadata={**message.metadata, 'bubble_revision': revision + 1})


def _create_message_in_tx(tx: ChatBubbleRepository | ChatBubbleTx, candidate: ChatBubbleMessage) -> ChatBubbleMessage:
    identity = getattr(tx, 'get_create_identity', tx.get_message)(candidate.bubble_id)
    current = None
    if identity is None:
        message = replace(candidate, sort_order=candidate.sort_order or tx.next_sort_order(candidate.scene_id))
    else:
        if identity.scene_id != candidate.scene_id:
            raise ValueError("Chat 气泡已存在且不属于指定 Scene。")
        current = tx.get_message(candidate.bubble_id)
        if current is None or current.agent_instance_id != candidate.agent_instance_id:
            raise ValueError('气泡实例身份已变化。')
        if current.task_id and candidate.task_id and current.task_id != candidate.task_id:
            raise ValueError('气泡所属任务已变化。')
        if (current.interaction_state == CHAT_BUBBLE_INTERACTION_STATE_ANSWERED or current.selected_option_id
                or current.metadata.get('interaction_resolution') == 'superseded'):
            return current
        if current.pending_message_id and current.pending_message_id == candidate.pending_message_id and current.status == 'accepted':
            return current
        if current.metadata.get('bubble_kind') == 'task_boundary':
            return current
        if current.metadata.get('bubble_kind') == 'execution_process' and (
            current.status in {'completed', 'failed', 'cancelled'} and candidate.status == 'streaming'
            and current.metadata.get('projection_boot') != candidate.metadata.get('projection_boot')
        ):
            return current
        if current.metadata.get('projection_boot') and (
            current.metadata['projection_boot'] == candidate.metadata.get('projection_boot')
        ):
            old = current.metadata.get('projection_seq')
            new = candidate.metadata.get('projection_seq')
            if isinstance(old, int) and isinstance(new, int) and (
                old > new or (old == new and current.status != 'streaming' and candidate.status == 'streaming')
            ):
                return current
        if 'bubble_revision' in current.metadata:
            candidate = replace(candidate, metadata={**candidate.metadata, 'bubble_revision': current.metadata['bubble_revision']})
        match = getattr(tx, 'find_unchanged_create', None)
        if callable(match):
            unchanged = match(candidate)
            if unchanged is not None:
                return unchanged
        message = replace(candidate, sort_order=identity.sort_order,
                          created_at=identity.created_at,
                          selected_option_id=candidate.selected_option_id or identity.selected_option_id)
    return tx.save_message(_versioned(message, current))


def _patched_message(
    current: ChatBubbleMessage | None,
    *,
    scene_id: str,
    bubble_id: str,
    status: ChatBubbleStatus | None,
    text: str | None,
    text_format: ChatBubbleTextFormat | None,
    channel: str | None,
    backend_message_id: str | None,
    pending_message_id: str | None,
    interaction_options: tuple[ChatBubbleInteractionOption, ...] | None,
    interaction_state: ChatBubbleInteractionState | None,
    selected_option_id: str | None,
    metadata: dict[str, Any] | None,
) -> ChatBubbleMessage:
    if current is None:
        raise KeyError(f"Chat 气泡不存在: {bubble_id}")
    if current.scene_id != scene_id:
        raise ValueError("Chat 气泡不属于指定 Scene。")
    if current.interaction_state == CHAT_BUBBLE_INTERACTION_STATE_ANSWERED or current.selected_option_id:
        interaction_state = CHAT_BUBBLE_INTERACTION_STATE_ANSWERED
        selected_option_id = current.selected_option_id
        interaction_options = current.interaction_options
    actual_interaction_state = interaction_state
    if (
        actual_interaction_state is None
        and selected_option_id is not None
        and current.interaction_state == CHAT_BUBBLE_INTERACTION_STATE_PENDING
    ):
        actual_interaction_state = CHAT_BUBBLE_INTERACTION_STATE_ANSWERED

    updated = current.with_patch(
        status=status,
        text=text,
        text_format=text_format,
        channel=channel,
        backend_message_id=backend_message_id,
        pending_message_id=pending_message_id,
        interaction_options=interaction_options,
        interaction_state=actual_interaction_state,
        selected_option_id=selected_option_id,
        metadata=metadata,
    )
    if replace(updated, updated_at=current.updated_at) == current and (
        metadata is None or json.dumps(metadata, sort_keys=True) == json.dumps(current.metadata, sort_keys=True)
    ):
        return current
    return updated


def _patch_message_in_tx(tx: ChatBubbleRepository | ChatBubbleTx, **patch: Any) -> ChatBubbleMessage:
    current = tx.get_message(patch['bubble_id'])
    updated = _patched_message(current, **patch)
    return updated if updated is current else tx.save_message(_versioned(updated, current))


def _delete_message_in_tx(
    tx: ChatBubbleRepository | ChatBubbleTx,
    *,
    scene_id: str,
    bubble_id: str,
) -> bool:
    current = tx.get_message(bubble_id)
    if current is None:
        return False
    if current.scene_id != scene_id:
        raise ValueError("Chat 气泡不属于指定 Scene。")
    return tx.delete_message(bubble_id)


def _patch_interaction_resolution_in_tx(
    tx: ChatBubbleRepository | ChatBubbleTx,
    *,
    scene_id: str,
    bubble_id: str,
    resolution_kind: Literal["answered", "superseded"],
    selected_option_id: str | None = None,
    interaction_id: str | None = None,
    communication_seq: int | None = None,
    agent_instance_id: str,
    task_id: str | None,
    legacy_root: bool,
) -> ChatBubbleMessage | None:
    current = tx.get_message(bubble_id)
    if current is None:
        return None
    if current.scene_id != scene_id or (current.task_id and current.task_id != task_id):
        raise ValueError('交互气泡不属于当前场景和任务。')
    if current.agent_instance_id != agent_instance_id:
        if not legacy_root or current.agent_instance_id is not None:
            raise ValueError('交互气泡不属于当前实例。')
        current = replace(current, agent_instance_id=agent_instance_id)
    if not interaction_id or current.metadata.get('interaction_id') not in (None, interaction_id):
        raise ValueError('交互请求身份已变化。')
    if current.interaction_state != CHAT_BUBBLE_INTERACTION_STATE_PENDING or current.selected_option_id:
        return current
    if selected_option_id and not any(o.option_id == selected_option_id for o in current.interaction_options):
        raise ValueError('选项不属于当前问题。')
    raw_seq = current.metadata.get("communication_seq")
    old_seq = raw_seq if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) else 0
    next_seq = max(old_seq, int(communication_seq)) if communication_seq is not None else old_seq
    if resolution_kind == "answered":
        next_meta = {
            **current.metadata,
            "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_ANSWERED,
            "interaction_resolution": "answered",
        }
        if interaction_id:
            next_meta["interaction_id"] = interaction_id
        if next_seq > 0:
            next_meta["communication_seq"] = next_seq
        updated = current.with_patch(
            interaction_state=CHAT_BUBBLE_INTERACTION_STATE_ANSWERED,
            selected_option_id=selected_option_id,
            metadata=next_meta,
        )
        return tx.save_message(_versioned(updated, current))
    if current.interaction_state != CHAT_BUBBLE_INTERACTION_STATE_PENDING:
        return current
    next_meta = {
        **current.metadata,
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "interaction_resolution": "superseded",
    }
    if interaction_id:
        next_meta["interaction_id"] = interaction_id
    if next_seq > 0:
        next_meta["communication_seq"] = next_seq
    updated = current.with_patch(
        interaction_state=CHAT_BUBBLE_INTERACTION_STATE_NONE,
        metadata=next_meta,
    )
    return tx.save_message(_versioned(updated, current))


def _recover_streaming_execution_bubbles_in_tx(tx: ChatBubbleRepository | ChatBubbleTx) -> int:
    list_fn = getattr(tx, "list_streaming_execution_bubbles", None)
    if not callable(list_fn):
        return 0
    bubbles = list_fn()
    if not bubbles:
        return 0
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    count = 0
    for bubble in bubbles:
        next_meta = recover_streaming_execution_process_metadata(bubble.metadata, now_iso)
        next_status = execution_process_status(next_meta)
        next_meta["process_status"] = next_status
        updated = bubble.with_patch(
            status=next_status,
            text=execution_process_text(next_meta),
            metadata=next_meta,
            at=now,
        )
        tx.save_message(_versioned(updated, bubble))
        count += 1
    return count


class ChatBubbleService:
    """前端消息气泡应用/领域服务。

    该服务只维护 Chat UI 的展示气泡状态，不从 Communication Event Log 回放 UI，
    也不把 LLM Conversation 当作前端历史消息。运行端独占创建、更新与交互结算，
    服务负责 ID、排序号、Scene 边界和仓储持久化编排。
    """

    def __init__(self, repository: ChatBubbleRepository) -> None:
        # Chat Bubble 仓储。具体 SQLite 文件和索引由基础设施实现负责。
        self._repository = repository

        # 服务级锁用于保证同一进程内同步路径下 scene sort_order 分配和保存的顺序性。
        self._lock = RLock()

    def create_message(
        self,
        *,
        scene_id: str,
        role: ChatBubbleRole,
        text: str,
        agent_instance_id: str | None = None,
        task_id: str | None = None,
        conversation_id: str | None = None,
        status: ChatBubbleStatus = CHAT_BUBBLE_STATUS_COMPLETED,
        text_format: ChatBubbleTextFormat = "markdown",
        channel: str | None = "web",
        bubble_id: str | None = None,
        client_message_id: str | None = None,
        backend_message_id: str | None = None,
        pending_message_id: str | None = None,
        interaction_options: tuple[ChatBubbleInteractionOption, ...] = (),
        interaction_state: ChatBubbleInteractionState = CHAT_BUBBLE_INTERACTION_STATE_NONE,
        selected_option_id: str | None = None,
        sort_order: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ChatBubbleMessage:
        """创建并持久化一条前端消息气泡。"""
        _require_non_blank(scene_id, "scene_id")
        actual_bubble_id = bubble_id or _new_bubble_id()
        run_tx = getattr(self._repository, 'run_tx', None)
        with nullcontext() if callable(run_tx) else self._lock:
            candidate = _create_candidate(
                scene_id=scene_id,
                actual_bubble_id=actual_bubble_id,
                role=role,
                text=text,
                agent_instance_id=agent_instance_id,
                task_id=task_id,
                conversation_id=conversation_id,
                status=status,
                text_format=text_format,
                channel=channel,
                client_message_id=client_message_id,
                backend_message_id=backend_message_id,
                pending_message_id=pending_message_id,
                interaction_options=interaction_options,
                interaction_state=interaction_state,
                selected_option_id=selected_option_id,
                sort_order=sort_order,
                metadata=metadata,
            )
            match = getattr(self._repository, 'find_unchanged_create', None)
            if bubble_id and callable(match):
                unchanged = match(candidate)
                if unchanged is not None:
                    return unchanged
            if callable(run_tx):
                return run_tx('create_message', lambda tx: _create_message_in_tx(tx, candidate))
            return _create_message_in_tx(self._repository, candidate)

    async def acreate_message(
        self,
        *,
        scene_id: str,
        role: ChatBubbleRole,
        text: str,
        agent_instance_id: str | None = None,
        task_id: str | None = None,
        conversation_id: str | None = None,
        status: ChatBubbleStatus = CHAT_BUBBLE_STATUS_COMPLETED,
        text_format: ChatBubbleTextFormat = "markdown",
        channel: str | None = "web",
        bubble_id: str | None = None,
        client_message_id: str | None = None,
        backend_message_id: str | None = None,
        pending_message_id: str | None = None,
        interaction_options: tuple[ChatBubbleInteractionOption, ...] = (),
        interaction_state: ChatBubbleInteractionState = CHAT_BUBBLE_INTERACTION_STATE_NONE,
        selected_option_id: str | None = None,
        sort_order: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ChatBubbleMessage:
        """异步创建并持久化一条前端消息气泡（单事务原子分配 sort_order）。"""
        _require_non_blank(scene_id, "scene_id")
        actual_bubble_id = bubble_id or _new_bubble_id()
        arun_tx = getattr(self._repository, "arun_tx", None)
        if inspect.iscoroutinefunction(arun_tx):
            candidate = _create_candidate(
                scene_id=scene_id, actual_bubble_id=actual_bubble_id, role=role, text=text,
                agent_instance_id=agent_instance_id, task_id=task_id, conversation_id=conversation_id,
                status=status, text_format=text_format, channel=channel, client_message_id=client_message_id,
                backend_message_id=backend_message_id, pending_message_id=pending_message_id,
                interaction_options=interaction_options, interaction_state=interaction_state,
                selected_option_id=selected_option_id, sort_order=sort_order, metadata=metadata,
            )
            match = getattr(self._repository, 'afind_unchanged_create', None)
            if bubble_id and inspect.iscoroutinefunction(match):
                unchanged = await match(candidate)
                if unchanged is not None:
                    return unchanged
            return await arun_tx('create_message', lambda tx: _create_message_in_tx(tx, candidate))
        return await monitored_to_thread(
            self.create_message,
            scene_id=scene_id,
            role=role,
            text=text,
            agent_instance_id=agent_instance_id,
            task_id=task_id,
            conversation_id=conversation_id,
            status=status,
            text_format=text_format,
            channel=channel,
            bubble_id=actual_bubble_id,
            client_message_id=client_message_id,
            backend_message_id=backend_message_id,
            pending_message_id=pending_message_id,
            interaction_options=interaction_options,
            interaction_state=interaction_state,
            selected_option_id=selected_option_id,
            sort_order=sort_order,
            metadata=metadata,
            operation="chat_bubble_service.create_message",
            caller="ChatBubbleService.acreate_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id, "bubble_id": actual_bubble_id},
        )

    async def acommit_fact(
        self, *, spec: dict[str, Any], resolution: dict[str, Any] | None = None, legacy_root: bool = False,
    ) -> ChatBubbleMessage | None:
        values = dict(spec)
        bubble_id = values.pop('bubble_id')
        candidate = _create_candidate(actual_bubble_id=bubble_id, sort_order=None, **values)
        if not candidate.agent_instance_id or not candidate.task_id:
            raise ValueError('Missing projection owner')
        if resolution is not None:
            if (resolution.get('bubble_id') != bubble_id
                    or resolution.get('interaction_id') != candidate.metadata.get('interaction_id')
                    or resolution.get('kind') not in ('answered', 'superseded')
                    or resolution.get('task_id') not in (None, candidate.task_id)):
                raise ValueError('Invalid interaction settlement')

        def commit(tx: ChatBubbleTx) -> ChatBubbleMessage | None:
            current = tx.get_message(bubble_id)
            if current is None:
                if tx.was_deleted(candidate.scene_id, bubble_id):
                    return None
                current = _create_message_in_tx(tx, candidate)
            elif (current.scene_id != candidate.scene_id
                  or current.task_id not in (candidate.task_id, None)
                  or (current.agent_instance_id != candidate.agent_instance_id
                      and not (legacy_root and current.agent_instance_id is None))):
                raise ValueError('Projection identity conflict')
            if resolution is not None:
                return _patch_interaction_resolution_in_tx(
                    tx, scene_id=candidate.scene_id, bubble_id=bubble_id,
                    resolution_kind=resolution['kind'], selected_option_id=resolution.get('selected_option_id'),
                    interaction_id=resolution['interaction_id'], agent_instance_id=candidate.agent_instance_id,
                    task_id=candidate.task_id, legacy_root=legacy_root,
                )
            if current.pending_message_id and current.pending_message_id == candidate.pending_message_id:
                # Terminal cleanup can race a FIFO acknowledgement. Delivery wins.
                if candidate.status == 'accepted' and current.status == 'failed':
                    return _create_message_in_tx(tx, candidate)
                if current.status == 'accepted' and candidate.status == 'failed':
                    return current
            if (current.role != candidate.role or current.text != candidate.text
                    or current.metadata.get('interaction_id') != candidate.metadata.get('interaction_id')
                    or current.metadata.get('task_status') != candidate.metadata.get('task_status')):
                raise ValueError('Conflicting durable projection')
            return current

        return await self._repository.arun_tx('commit_projection_fact', commit)

    async def achange_cursor(self, scene_id: str) -> int:
        _require_non_blank(scene_id, 'scene_id')
        return await self._repository.achange_cursor(scene_id)

    async def achange_page(self, scene_id: str, after: int, limit: int = 64):
        _require_non_blank(scene_id, 'scene_id')
        if not 0 <= after < 2**63 or not 1 <= limit <= 100:
            raise ValueError('Invalid chat change page')
        return await self._repository.achange_page(scene_id, after, limit)

    async def acommit_execution_result(
        self, *, execution: dict[str, Any], result: dict[str, Any],
    ) -> tuple[ChatBubbleMessage, ChatBubbleMessage]:
        """Commit both views of a visible tool completion or neither."""
        if (not execution.get('agent_instance_id') or not execution.get('scene_id')
                or any(execution.get(key) != result.get(key) for key in ('scene_id', 'agent_instance_id', 'task_id'))
                or execution['bubble_id'] == result['bubble_id']
                or execution['metadata'].get('bubble_kind') != 'execution_process'):
            raise ValueError('工具结果与执行气泡归属或身份不匹配。')

        def candidate(spec: dict[str, Any]) -> ChatBubbleMessage:
            return _create_candidate(
                scene_id=spec['scene_id'], actual_bubble_id=spec['bubble_id'], role=spec['role'],
                text=spec['text'], agent_instance_id=spec['agent_instance_id'], task_id=spec.get('task_id'),
                conversation_id=spec.get('conversation_id'), status=spec['status'], text_format=spec['text_format'],
                channel=spec.get('channel'), client_message_id=spec.get('client_message_id'),
                backend_message_id=spec.get('backend_message_id'), pending_message_id=spec.get('pending_message_id'),
                interaction_options=spec.get('interaction_options') or (), interaction_state=spec['interaction_state'],
                selected_option_id=spec.get('selected_option_id'), sort_order=None, metadata=spec.get('metadata'),
            )

        process, visible = candidate(execution), candidate(result)

        def commit(tx: ChatBubbleTx) -> tuple[ChatBubbleMessage, ChatBubbleMessage]:
            return _create_message_in_tx(tx, process), _create_message_in_tx(tx, visible)

        return await self._repository.arun_tx('commit_execution_result', commit)

    async def aget_scoped_message(
        self, scene_id: str, instance_id: str, bubble_id: str, *, legacy_root: bool = False,
    ) -> ChatBubbleMessage | None:
        _require_non_blank(bubble_id, 'bubble_id')
        read = getattr(self._repository, 'aget_message', None)
        if inspect.iscoroutinefunction(read):
            message = await read(bubble_id)
        else:
            message = await monitored_to_thread(
                self._repository.get_message, bubble_id, operation='chat_bubble_service.get_message',
                caller='ChatBubbleService.aget_scoped_message', pool=BlockingPool.DB_TRACE_LOG,
            )
        if message is not None and (message.scene_id != scene_id or (
            message.agent_instance_id != instance_id and not (legacy_root and message.agent_instance_id is None)
        )):
            raise ValueError('气泡不属于指定实例。')
        return message

    async def alegacy_interaction(
        self, scene_id: str, instance_id: str, task_id: str, conversation_id: str | None,
        task_created_at: str, is_root: bool,
    ) -> dict[str, Any] | None:
        """仅供运行库旧绑定升级。最新可见后继优先于任何更早的未答卡。"""
        message = await self._repository.alast_visible_message(
            scene_id, instance_id, task_id, conversation_id, task_created_at, is_root,
        )
        if (not message or message.role not in {'agent', 'assistant'} or message.selected_option_id
                or message.interaction_state != CHAT_BUBBLE_INTERACTION_STATE_PENDING or not message.text.strip()):
            return None
        return {
            'task_id': task_id, 'conversation_id': conversation_id, 'bubble_id': message.bubble_id,
            'interaction_id': message.metadata.get('interaction_id') or f'legacy:{message.bubble_id}',
            'question': {'text': message.text, 'text_format': message.text_format},
            'options': [option.to_json() for option in message.interaction_options],
            'allow_free_text': message.metadata.get('allow_free_text', True),
            'created_at': message.created_at.isoformat(),
        }

    def list_scene_messages(
        self,
        scene_id: str,
        *,
        limit: int = 100,
        before_sort_order: int | None = None,
        agent_instance_id: str | None = None,
    ) -> list[ChatBubbleMessage]:
        """读取 Scene 下前端历史消息气泡，供前端打开 Scene 时恢复 Chat UI。"""
        _require_non_blank(scene_id, "scene_id")
        actual_limit = max(1, min(int(limit), 500))
        if before_sort_order is not None and before_sort_order < 0:
            raise ValueError("before_sort_order 不能小于 0。")
        return self._repository.list_scene_messages(
            scene_id,
            limit=actual_limit,
            before_sort_order=before_sort_order,
            agent_instance_id=agent_instance_id,
        )

    async def alist_scene_messages(
        self,
        scene_id: str,
        *,
        limit: int = 100,
        before_sort_order: int | None = None,
        agent_instance_id: str | None = None,
    ) -> list[ChatBubbleMessage]:
        """异步读取 Scene 下前端历史消息气泡。"""
        _require_non_blank(scene_id, "scene_id")
        actual_limit = max(1, min(int(limit), 500))
        if before_sort_order is not None and before_sort_order < 0:
            raise ValueError("before_sort_order 不能小于 0。")
        alist_fn = getattr(self._repository, "alist_scene_messages", None)
        if inspect.iscoroutinefunction(alist_fn):
            return await alist_fn(
                scene_id,
                limit=actual_limit,
                before_sort_order=before_sort_order,
                agent_instance_id=agent_instance_id,
            )
        return await monitored_to_thread(
            self._repository.list_scene_messages,
            scene_id,
            limit=actual_limit,
            before_sort_order=before_sort_order,
            agent_instance_id=agent_instance_id,
            operation="chat_bubble_service.list_scene_messages",
            caller="ChatBubbleService.alist_scene_messages",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id},
        )

    def patch_message(
        self,
        *,
        scene_id: str,
        bubble_id: str,
        status: ChatBubbleStatus | None = None,
        text: str | None = None,
        text_format: ChatBubbleTextFormat | None = None,
        channel: str | None = None,
        backend_message_id: str | None = None,
        pending_message_id: str | None = None,
        interaction_options: tuple[ChatBubbleInteractionOption, ...] | None = None,
        interaction_state: ChatBubbleInteractionState | None = None,
        selected_option_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ChatBubbleMessage:
        """更新一条消息气泡的前端展示状态。"""
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(bubble_id, "bubble_id")
        run_tx = getattr(self._repository, 'run_tx', None)
        with nullcontext() if callable(run_tx) else self._lock:
            patch = dict(
                scene_id=scene_id,
                bubble_id=bubble_id,
                status=status,
                text=text,
                text_format=text_format,
                channel=channel,
                backend_message_id=backend_message_id,
                pending_message_id=pending_message_id,
                interaction_options=interaction_options,
                interaction_state=interaction_state,
                selected_option_id=selected_option_id,
                metadata=metadata,
            )
            probe = getattr(self._repository, 'find_patch_candidate', None)
            if callable(probe):
                current = probe(**patch)
                if current is not None and _patched_message(current, **patch) is current:
                    return current
            if callable(run_tx):
                return run_tx('patch_message', lambda tx: _patch_message_in_tx(tx, **patch))
            return _patch_message_in_tx(self._repository, **patch)

    async def apatch_message(
        self,
        *,
        scene_id: str,
        bubble_id: str,
        status: ChatBubbleStatus | None = None,
        text: str | None = None,
        text_format: ChatBubbleTextFormat | None = None,
        channel: str | None = None,
        backend_message_id: str | None = None,
        pending_message_id: str | None = None,
        interaction_options: tuple[ChatBubbleInteractionOption, ...] | None = None,
        interaction_state: ChatBubbleInteractionState | None = None,
        selected_option_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ChatBubbleMessage:
        """异步原子更新一条消息气泡的前端展示状态。"""
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(bubble_id, "bubble_id")
        arun_tx = getattr(self._repository, "arun_tx", None)
        if inspect.iscoroutinefunction(arun_tx):
            patch = dict(scene_id=scene_id, bubble_id=bubble_id, status=status, text=text, text_format=text_format,
                         channel=channel, backend_message_id=backend_message_id, pending_message_id=pending_message_id,
                         interaction_options=interaction_options, interaction_state=interaction_state,
                         selected_option_id=selected_option_id, metadata=metadata)
            probe = getattr(self._repository, 'afind_patch_candidate', None)
            if inspect.iscoroutinefunction(probe):
                current = await probe(**patch)
                if current is not None and _patched_message(current, **patch) is current:
                    return current
            return await arun_tx('patch_message', lambda tx: _patch_message_in_tx(tx, **patch))
        return await monitored_to_thread(
            self.patch_message,
            scene_id=scene_id,
            bubble_id=bubble_id,
            status=status,
            text=text,
            text_format=text_format,
            channel=channel,
            backend_message_id=backend_message_id,
            pending_message_id=pending_message_id,
            interaction_options=interaction_options,
            interaction_state=interaction_state,
            selected_option_id=selected_option_id,
            metadata=metadata,
            operation="chat_bubble_service.patch_message",
            caller="ChatBubbleService.apatch_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id, "bubble_id": bubble_id},
        )

    def delete_message(self, *, scene_id: str, bubble_id: str) -> bool:
        """删除一条前端消息气泡。"""
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(bubble_id, "bubble_id")
        with self._lock:
            return _delete_message_in_tx(
                self._repository,
                scene_id=scene_id,
                bubble_id=bubble_id,
            )

    async def adelete_message(self, *, scene_id: str, bubble_id: str) -> bool:
        """异步原子删除一条前端消息气泡。"""
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(bubble_id, "bubble_id")
        arun_tx = getattr(self._repository, "arun_tx", None)
        if inspect.iscoroutinefunction(arun_tx):
            return await arun_tx(
                "delete_message",
                lambda tx: _delete_message_in_tx(
                    tx,
                    scene_id=scene_id,
                    bubble_id=bubble_id,
                ),
            )
        return await monitored_to_thread(
            self.delete_message,
            scene_id=scene_id,
            bubble_id=bubble_id,
            operation="chat_bubble_service.delete_message",
            caller="ChatBubbleService.adelete_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id, "bubble_id": bubble_id},
        )

    async def afind_latest_timeline_anchor(
        self,
        scene_id: str,
        agent_instance_id: str,
    ) -> ChatBubbleMessage | None:
        """查询该 Agent 最近一条 execution_process 或 task_boundary 气泡，用于恢复轮次编号。"""
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(agent_instance_id, "agent_instance_id")
        afind_fn = getattr(self._repository, "afind_latest_timeline_anchor", None)
        if inspect.iscoroutinefunction(afind_fn):
            return await afind_fn(scene_id, agent_instance_id)
        find_fn = getattr(self._repository, "find_latest_timeline_anchor", None)
        if callable(find_fn):
            return await monitored_to_thread(
                find_fn,
                scene_id,
                agent_instance_id,
                operation="chat_bubble_service.find_latest_timeline_anchor",
                caller="ChatBubbleService.afind_latest_timeline_anchor",
                pool=BlockingPool.DB_TRACE_LOG,
                diagnostic_context={"scene_id": scene_id, "agent_instance_id": agent_instance_id},
            )
        messages = await self.alist_scene_messages(
            scene_id,
            limit=30,
            agent_instance_id=agent_instance_id,
        )
        for message in reversed(messages):
            if message.metadata.get("bubble_kind") in {"execution_process", "task_boundary"}:
                return message
        return None

    async def apatch_interaction_resolution(
        self,
        *,
        scene_id: str,
        bubble_id: str,
        resolution_kind: Literal["answered", "superseded"],
        selected_option_id: str | None = None,
        interaction_id: str | None = None,
        communication_seq: int | None = None,
        agent_instance_id: str,
        task_id: str | None,
        legacy_root: bool = False,
    ) -> ChatBubbleMessage | None:
        """原子结算交互气泡状态（answered 不可回退，superseded 仅作用于 pending）。"""
        _require_non_blank(agent_instance_id, 'agent_instance_id')
        _require_non_blank(scene_id, "scene_id")
        _require_non_blank(bubble_id, "bubble_id")
        arun_tx = getattr(self._repository, "arun_tx", None)
        if inspect.iscoroutinefunction(arun_tx):
            return await arun_tx(
                "patch_interaction_resolution",
                lambda tx: _patch_interaction_resolution_in_tx(
                    tx, agent_instance_id=agent_instance_id, task_id=task_id, legacy_root=legacy_root,
                    scene_id=scene_id,
                    bubble_id=bubble_id,
                    resolution_kind=resolution_kind,
                    selected_option_id=selected_option_id,
                    interaction_id=interaction_id,
                    communication_seq=communication_seq,
                ),
            )

        def _sync_patch() -> ChatBubbleMessage | None:
            with self._lock:
                return _patch_interaction_resolution_in_tx(
                    self._repository, agent_instance_id=agent_instance_id, task_id=task_id, legacy_root=legacy_root,
                    scene_id=scene_id,
                    bubble_id=bubble_id,
                    resolution_kind=resolution_kind,
                    selected_option_id=selected_option_id,
                    interaction_id=interaction_id,
                    communication_seq=communication_seq,
                )

        return await monitored_to_thread(
            _sync_patch,
            operation="chat_bubble_service.patch_interaction_resolution",
            caller="ChatBubbleService.apatch_interaction_resolution",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id, "bubble_id": bubble_id},
        )

    async def arecover_streaming_execution_bubbles(self) -> int:
        """启动恢复时将残余 streaming 状态的 execution_process 气泡收敛为终态。"""
        arun_tx = getattr(self._repository, "arun_tx", None)
        if inspect.iscoroutinefunction(arun_tx):
            return await arun_tx(
                "recover_streaming_execution_bubbles",
                _recover_streaming_execution_bubbles_in_tx,
            )

        def _sync_recover() -> int:
            with self._lock:
                return _recover_streaming_execution_bubbles_in_tx(self._repository)

        return await monitored_to_thread(
            _sync_recover,
            operation="chat_bubble_service.recover_streaming_execution_bubbles",
            caller="ChatBubbleService.arecover_streaming_execution_bubbles",
            pool=BlockingPool.DB_TRACE_LOG,
        )
