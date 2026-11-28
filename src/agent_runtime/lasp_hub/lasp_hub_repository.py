# -*- coding: utf-8 -*-
"""LASP 注册中心存储仓储协议。"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubGroupMessage,
    HubMessagePageResult,
    HubPendingDispatch,
    LaspHubSettings,
    ManagedLaspInstance,
    RegisteredLaspClient,
)


class LaspHubSettingsRepository(Protocol):
    def get_settings(self) -> LaspHubSettings: ...
    def save_settings(self, settings: LaspHubSettings) -> LaspHubSettings: ...


class LaspHubStoreRepository(Protocol):
    def upsert_client(self, client: RegisteredLaspClient) -> None: ...
    def mark_all_clients_offline_on_startup(self, updated_at: str) -> None: ...
    def list_clients(self) -> list[RegisteredLaspClient]: ...
    def get_client(self, client_id: str) -> RegisteredLaspClient | None: ...

    def upsert_instance(self, instance: ManagedLaspInstance) -> None: ...
    def list_instances(self, *, include_deleted: bool = False) -> list[ManagedLaspInstance]: ...
    def get_instance(self, instance_id: str) -> ManagedLaspInstance | None: ...

    def append_group_message(self, entry: HubGroupMessage) -> bool: ...
    def list_active_group_messages(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 200,
    ) -> list[HubGroupMessage]: ...
    def list_active_group_messages_page(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 50,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult: ...
    def list_instance_epoch_messages(
        self,
        instance_id: str,
        epoch: int,
        *,
        limit: int = 50,
        before_seq: int | None = None,
    ) -> list[HubGroupMessage]: ...
    def list_instance_epoch_messages_page(
        self,
        instance_id: str,
        epoch: int,
        *,
        limit: int = 20,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult: ...
    def list_recent_active_instance_messages(
        self,
        instances: Sequence[ManagedLaspInstance],
        *,
        top_instances: int = 5,
        per_instance_limit: int = 6,
    ) -> list[tuple[ManagedLaspInstance, list[HubGroupMessage]]]: ...
    def count_active_instance_messages(
        self,
        instances: Sequence[ManagedLaspInstance],
    ) -> dict[str, int]: ...
    def find_interaction_message(
        self,
        instance_id: str,
        epoch: int,
        interaction_id: str,
    ) -> HubGroupMessage | None: ...
    def mark_interaction_resolved(
        self,
        instance_id: str,
        epoch: int,
        interaction_id: str,
        *,
        resolution: str | None = None,
        resolved_summary: str | None = None,
        answers: Sequence[dict[str, Any]] = (),
    ) -> dict[str, Any] | None: ...

    def append_router_message(self, message_json: str, created_at: str) -> None: ...
    def list_recent_router_messages(self, *, limit: int = 24) -> list[dict]: ...

    def save_attachment(self, record: HubAttachmentRecord) -> None: ...
    def get_attachment(self, attachment_id: str) -> HubAttachmentRecord | None: ...
    def list_attachments_for_instance_epoch(self, instance_id: str, epoch: int) -> list[HubAttachmentRecord]: ...
    def bind_attachments_to_instance_epoch(
        self, attachment_ids: Sequence[str], instance_id: str, epoch: int,
    ) -> None: ...
    def delete_orphaned_attachments(self, attachment_ids: Sequence[str]) -> list[str]: ...

    def enqueue_dispatch(self, dispatch: HubPendingDispatch) -> HubPendingDispatch: ...
    def save_dispatch(self, dispatch: HubPendingDispatch) -> None: ...
    def replace_dispatch_batch(
        self, primary: HubPendingDispatch, derived: Sequence[HubPendingDispatch],
    ) -> None: ...
    def list_pending_dispatches(self) -> list[HubPendingDispatch]: ...
    def get_dispatch(self, dispatch_id: str) -> HubPendingDispatch | None: ...
    def delete_dispatch(self, dispatch_id: str) -> HubPendingDispatch | None: ...
    def recover_pending_dispatches_on_startup(self, updated_at: str) -> list[HubPendingDispatch]: ...

    def prune_if_needed(self) -> int: ...
    def close(self) -> None: ...
