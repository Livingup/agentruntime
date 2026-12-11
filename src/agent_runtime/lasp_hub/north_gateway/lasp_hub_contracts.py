# -*- coding: utf-8 -*-
"""LASP 注册中心北向契约。"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubGroupMessage,
    ManagedLaspInstance,
)


class LaspHubGateway(Protocol):
    async def get_discovery_descriptor(self, *, client_host: str | None = None) -> dict[str, Any]: ...
    async def verify_api_key(
        self, authorization_header: str | None, *, client_host: str | None = None,
    ) -> bool: ...
    async def handle_ws_connection(self, websocket: Any) -> None: ...
    def is_runtime_ready(self) -> bool: ...

    async def get_snapshot(self, *, instance_id: str | None = None, limit: int = 50) -> dict[str, Any]: ...
    async def list_group_messages_page(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 50,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> dict[str, Any]: ...
    async def get_settings(self, *, expose_secret: bool = False) -> dict[str, Any]: ...
    async def update_settings(
        self,
        *,
        router_llm_policy_group_id: str | None = None,
        require_api_key_on_loopback: bool | None = None,
        rotate_api_key: bool = False,
    ) -> dict[str, Any]: ...

    async def create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
        task_summary: str | None = None,
    ) -> ManagedLaspInstance: ...
    async def reset_instance(
        self,
        instance_id: str,
        *,
        force_abort: bool = False,
        request_id: str | None = None,
    ) -> ManagedLaspInstance: ...
    async def delete_instance(self, instance_id: str) -> ManagedLaspInstance | None: ...
    async def interrupt_instance(self, instance_id: str) -> ManagedLaspInstance: ...

    async def submit_composer_message(
        self,
        *,
        content: str,
        router_instruction: str | None = None,
        target_instance_id: str | None = None,
        attachment_ids: Sequence[str] = (),
    ) -> dict[str, Any]: ...
    async def retry_dispatch(self, dispatch_id: str) -> dict[str, Any]: ...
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
    ) -> dict[str, Any]: ...
    async def cancel_dispatch(
        self, dispatch_id: str, *, keep_attachments: bool = False,
    ) -> dict[str, Any]: ...
    async def respond_interaction(
        self,
        *,
        instance_id: str,
        interaction_id: str,
        action: str = "submit",
        answers: Sequence[dict[str, Any]] = (),
        request_id: str | None = None,
    ) -> dict[str, Any]: ...

    async def upload_attachment(
        self,
        *,
        kind: str | None = None,
        name: str,
        content_bytes: bytes,
        mime_type: str | None = None,
        instance_id: str | None = None,
        epoch: int | None = None,
    ) -> HubAttachmentRecord: ...
    async def read_attachment_content(
        self,
        attachment_id: str,
        *,
        token: str | None = None,
        require_token: bool = True,
    ) -> tuple[HubAttachmentRecord, bytes] | None: ...
