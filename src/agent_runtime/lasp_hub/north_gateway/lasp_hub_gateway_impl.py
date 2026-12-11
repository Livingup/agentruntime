# -*- coding: utf-8 -*-
"""LASP 注册中心北向网关实现。"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from agent_runtime.lasp_hub.lasp_hub_service import LaspHubService
from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubGroupMessage,
    ManagedLaspInstance,
)


class LaspHubGatewayImpl:
    def __init__(self, service: LaspHubService) -> None:
        self._service = service

    def is_runtime_ready(self) -> bool:
        return self._service.is_runtime_ready()

    async def get_discovery_descriptor(self, *, client_host: str | None = None) -> dict[str, Any]:
        return await self._service.get_discovery_descriptor(client_host=client_host)

    async def verify_api_key(
        self, authorization_header: str | None, *, client_host: str | None = None,
    ) -> bool:
        return await self._service.verify_api_key(authorization_header, client_host=client_host)

    async def handle_ws_connection(self, websocket: Any) -> None:
        await self._service.handle_ws_connection(websocket)

    async def get_snapshot(self, *, instance_id: str | None = None, limit: int = 50) -> dict[str, Any]:
        return await self._service.get_snapshot(instance_id=instance_id, limit=limit)

    async def list_group_messages_page(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 50,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> dict[str, Any]:
        page = await self._service.list_group_messages_page(
            instance_id=instance_id,
            limit=limit,
            before_order_ns=before_order_ns,
            before_entry_id=before_entry_id,
        )
        return page.to_dict()

    async def get_settings(self, *, expose_secret: bool = False) -> dict[str, Any]:
        return await self._service.get_settings_public(expose_secret=expose_secret)

    async def update_settings(
        self,
        *,
        router_llm_policy_group_id: str | None = None,
        require_api_key_on_loopback: bool | None = None,
        rotate_api_key: bool = False,
    ) -> dict[str, Any]:
        return await self._service.update_settings(
            router_llm_policy_group_id=router_llm_policy_group_id,
            require_api_key_on_loopback=require_api_key_on_loopback,
            rotate_api_key=rotate_api_key,
        )

    async def create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
        task_summary: str | None = None,
    ) -> ManagedLaspInstance:
        return await self._service.create_instance(
            client_id=client_id,
            agent_id=agent_id,
            workspace_path=workspace_path,
            nickname=nickname,
            task_summary=task_summary,
        )

    async def reset_instance(
        self,
        instance_id: str,
        *,
        force_abort: bool = False,
        request_id: str | None = None,
    ) -> ManagedLaspInstance:
        return await self._service.reset_instance(
            instance_id, force_abort=force_abort, request_id=request_id,
        )

    async def delete_instance(self, instance_id: str) -> ManagedLaspInstance | None:
        return await self._service.delete_instance(instance_id)

    async def interrupt_instance(self, instance_id: str) -> ManagedLaspInstance:
        return await self._service.interrupt_instance(instance_id)

    async def submit_composer_message(
        self,
        *,
        content: str,
        router_instruction: str | None = None,
        target_instance_id: str | None = None,
        attachment_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        return await self._service.submit_composer_message(
            content=content,
            router_instruction=router_instruction,
            target_instance_id=target_instance_id,
            attachment_ids=attachment_ids,
        )

    async def retry_dispatch(self, dispatch_id: str) -> dict[str, Any]:
        return await self._service.retry_dispatch(dispatch_id)

    async def submit_dispatch_clarification(
        self,
        dispatch_id: str,
        *,
        action: str,
        clarification_id: str | None = None,
        target_instance_id: str | None = None,
        client_id: str | None = None,
        agent_id: str | None = None,
        workspace_path: str | None = None,
        nickname: str | None = None,
        rejection_reason: str | None = None,
    ) -> dict[str, Any]:
        return await self._service.submit_dispatch_clarification(
            dispatch_id,
            action=action,
            clarification_id=clarification_id,
            target_instance_id=target_instance_id,
            client_id=client_id,
            agent_id=agent_id,
            workspace_path=workspace_path,
            nickname=nickname,
            rejection_reason=rejection_reason,
        )

    async def cancel_dispatch(
        self, dispatch_id: str, *, keep_attachments: bool = False,
    ) -> dict[str, Any]:
        return await self._service.cancel_dispatch(dispatch_id, keep_attachments=keep_attachments)

    async def respond_interaction(
        self,
        *,
        instance_id: str,
        interaction_id: str,
        action: str = "submit",
        answers: Sequence[dict[str, Any]] = (),
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return await self._service.respond_interaction(
            instance_id=instance_id,
            interaction_id=interaction_id,
            action=action,
            answers=answers,
            request_id=request_id,
        )

    async def upload_attachment(
        self,
        *,
        kind: str | None = None,
        name: str,
        content_bytes: bytes,
        mime_type: str | None = None,
        instance_id: str | None = None,
        epoch: int | None = None,
    ) -> HubAttachmentRecord:
        return await self._service.save_uploaded_attachment(
            kind=kind,
            name=name,
            content_bytes=content_bytes,
            mime_type=mime_type,
            instance_id=instance_id,
            epoch=epoch,
        )

    async def read_attachment_content(
        self,
        attachment_id: str,
        *,
        token: str | None = None,
        require_token: bool = True,
    ) -> tuple[HubAttachmentRecord, bytes] | None:
        return await self._service.read_attachment_content(
            attachment_id,
            token=token,
            require_token=require_token,
        )
