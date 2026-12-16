# -*- coding: utf-8 -*-
"""通用通信模块北向网关实现。"""
from __future__ import annotations

from collections.abc import Collection
from typing import AsyncIterator

from agent_runtime.communication.communication_message import CommunicationMessage
from agent_runtime.communication.communication_service import CommunicationService
from agent_runtime.communication.communication_stream import CommunicationStream
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
    CreateCommunicationStreamRequest,
    PublishCommunicationMessageRequest,
)


class CommunicationGatewayImpl(CommunicationGateway):
    """通用通信模块北向网关实现。

    外部调用方通过该网关访问通信流、消息发布、历史读取和实时订阅能力，避免直接依赖仓储、
    消息总线或 SSE 等基础设施细节。
    """

    def __init__(self, service: CommunicationService) -> None:
        # 通用通信领域服务。
        self._service = service

    @property
    def runtime_boot_id(self) -> str:
        return self._service.runtime_boot_id

    def create_stream(self, request: CreateCommunicationStreamRequest) -> CommunicationStream:
        """创建可订阅的逻辑通信流。"""
        return self._service.create_stream(
            stream_id=request.stream_id,
            topic=request.topic,
            owner_id=request.owner_id,
            metadata=request.metadata,
        )

    async def acreate_stream(self, request: CreateCommunicationStreamRequest) -> CommunicationStream:
        """异步创建可订阅的逻辑通信流。"""
        return await self._service.acreate_stream(
            stream_id=request.stream_id,
            topic=request.topic,
            owner_id=request.owner_id,
            metadata=request.metadata,
        )

    def ensure_stream(self, request: CreateCommunicationStreamRequest) -> CommunicationStream:
        """幂等获取或创建指定 ID 的逻辑通信流。"""
        if not request.stream_id:
            return self.create_stream(request)
        return self._service.ensure_stream(
            stream_id=request.stream_id,
            topic=request.topic,
            owner_id=request.owner_id,
            metadata=request.metadata,
        )

    async def aensure_stream(self, request: CreateCommunicationStreamRequest) -> CommunicationStream:
        """异步幂等获取或创建指定 ID 的逻辑通信流。"""
        if not request.stream_id:
            return await self.acreate_stream(request)
        return await self._service.aensure_stream(
            stream_id=request.stream_id,
            topic=request.topic,
            owner_id=request.owner_id,
            metadata=request.metadata,
        )

    def get_stream(self, stream_id: str) -> CommunicationStream:
        """按 stream_id 获取通信流。"""
        return self._service.get_stream(stream_id)

    async def aget_stream(self, stream_id: str) -> CommunicationStream:
        """异步按 stream_id 获取通信流。"""
        return await self._service.aget_stream(stream_id)

    def close_stream(self, stream_id: str) -> CommunicationStream:
        """关闭通信流。"""
        return self._service.close_stream(stream_id)

    async def aclose_stream(self, stream_id: str) -> CommunicationStream:
        """异步关闭通信流。"""
        return await self._service.aclose_stream(stream_id)

    async def publish_message(
        self,
        request: PublishCommunicationMessageRequest,
    ) -> CommunicationMessage:
        """发布通信消息。"""
        return await self._service.publish_message(
            stream_id=request.stream_id,
            message_type=request.message_type,
            payload=request.payload,
            topic=request.topic,
            source=request.source,
            actor_id=request.actor_id,
            correlation_id=request.correlation_id,
            parent_message_id=request.parent_message_id,
            metadata=request.metadata,
            message_id=request.message_id,
        )

    def list_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """读取某条通信流的历史消息。"""
        return self._service.list_messages(stream_id, after_seq=after_seq, limit=limit)

    async def alist_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """异步读取某条通信流的历史消息。"""
        return await self._service.alist_messages(stream_id, after_seq=after_seq, limit=limit)

    def list_latest_messages(
        self,
        stream_id: str,
        *,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """读取某条通信流最新一段历史消息，并按 seq 升序返回。"""
        return self._service.list_latest_messages(stream_id, limit=limit)

    async def alist_latest_messages(
        self,
        stream_id: str,
        *,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """异步读取某条通信流最新一段历史消息，并按 seq 升序返回。"""
        return await self._service.alist_latest_messages(stream_id, limit=limit)

    def get_stream_diagnostics(self, stream_id: str) -> dict[str, object]:
        """读取通信流只读诊断快照。"""
        return self._service.get_stream_diagnostics(stream_id)

    async def aget_stream_diagnostics(self, stream_id: str) -> dict[str, object]:
        """异步读取通信流只读诊断快照。"""
        return await self._service.aget_stream_diagnostics(stream_id)

    def event_hub_snapshot(self) -> dict[str, object]:
        """读取全局 SSE 事件推送背压快照。"""
        return self._service.event_hub_snapshot()

    async def subscribe_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
    ) -> AsyncIterator[CommunicationMessage]:
        """订阅某条通信流的新消息。"""
        async for message in self._service.subscribe_messages(stream_id, after_seq=after_seq):
            yield message

    def broadcast_ephemeral(
        self,
        *,
        event_type: str,
        payload: dict[str, object] | None = None,
        stream_ids: Collection[str] | None = None,
    ) -> int:
        """向活跃订阅者（或指定的 stream_ids）广播不占业务 seq 的瞬态通知帧。"""
        return self._service.broadcast_ephemeral(
            event_type=event_type,
            payload=payload,
            stream_ids=stream_ids,
        )

    def reclaim_idle_stream(self, stream_id: str) -> int:
        """在无活跃订阅者时收缩指定流内存 ring 缓冲，不关闭流且不回退 seq。"""
        return self._service.reclaim_idle_stream(stream_id)
