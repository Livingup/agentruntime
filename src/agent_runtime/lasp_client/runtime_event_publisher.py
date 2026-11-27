# -*- coding: utf-8 -*-
"""LASP Runtime 事件过滤转发器（仅监听 LASP 显式托管会话，严格隔离 LACP 与非人类消息）。"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def _extract_runtime_instance_id(
    context: RuntimeCommunicationContext | None,
    payload: dict[str, Any],
    metadata: dict[str, Any],
) -> str | None:
    for value in (
        metadata.get("agent_instance_id"),
        payload.get("agent_instance_id"),
        payload.get("instance_id"),
        context.actor_id if context is not None and context.actor_type == "agent_instance" else None,
    ):
        text = _optional_text(value)
        if text:
            return text
    return None


class LaspFilteringRuntimeEventPublisher:
    """将执行引擎与 LLM 事件按会话绑定路由给 LaspClient（非 LASP 实例 O(1) 快速跳过）。"""

    def __init__(self, client_accessor: Callable[[], Any | None]) -> None:
        self._client_accessor = client_accessor

    async def publish(
        self,
        context: RuntimeCommunicationContext | None,
        event_type: str,
        payload: dict[str, Any] | None = None,
        *,
        source: str | None = None,
        correlation_id: str | None = None,
        parent_message_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        del source, parent_message_id
        client = self._client_accessor()
        if client is None or context is None:
            return
        safe_payload = payload or {}
        safe_meta = metadata or {}
        runtime_instance_id = _extract_runtime_instance_id(context, safe_payload, safe_meta)
        if not runtime_instance_id or not client.tracks_runtime_instance(runtime_instance_id):
            return
        await client.handle_runtime_event(
            runtime_instance_id=runtime_instance_id,
            event_type=event_type,
            payload=safe_payload,
            correlation_id=correlation_id,
        )
