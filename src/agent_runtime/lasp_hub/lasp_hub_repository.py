# -*- coding: utf-8 -*-
"""LASP 注册中心存储仓储协议。"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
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


PENDING_STATES = (
    "queued", "routing", "waiting_clarification", "routing_failed",
    "queued_send", "sending", "send_failed",
)
DISPATCH_CAPACITY_CODE = "DISPATCH_QUEUE_FULL"


class DispatchCapacityError(RuntimeError):
    """拒绝净新增派单；不分配序号、不运行模型或投递。"""


@dataclass(frozen=True, slots=True)
class DispatchBatchResult:
    # Empty children means the parent now holds a durable capacity failure.
    parent: HubPendingDispatch
    children: tuple[HubPendingDispatch, ...]


@dataclass(frozen=True, slots=True)
class DispatchQueueSnapshot:
    # Only committed observations; never expose IDs or grow with the target count.
    revision: int = -1
    capacity: int | None = None
    states: tuple[tuple[str, int, str | None], ...] = tuple((s, 0, None) for s in PENDING_STATES)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ready": self.revision >= 0, "capacity": self.capacity,
            "depth": sum(n for _, n, _ in self.states),
            "states": {s: {"depth": n, "head_created_at": head} for s, n, head in self.states},
        }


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
    def save_dispatch(self, dispatch: HubPendingDispatch, *, expected_state: str | None = None) -> bool: ...
    def claim_routing_dispatch(
        self, *, updated_at: str, active_dispatch_id: str | None = None,
    ) -> tuple[HubPendingDispatch | None, bool]: ...
    def claim_delivery_dispatch(self, target_instance_id: str, *, updated_at: str) -> HubPendingDispatch | None: ...
    def get_delivery_head(self, target_instance_id: str) -> HubPendingDispatch | None: ...
    def replace_dispatch_batch(
        self, primary: HubPendingDispatch, derived: Sequence[HubPendingDispatch],
    ) -> DispatchBatchResult | None: ...
    def retry_prepared_dispatch(self, dispatch_id: str, *, updated_at: str) -> DispatchBatchResult | None: ...
    def dispatch_queue_snapshot(self) -> DispatchQueueSnapshot: ...
    def list_pending_dispatches(self) -> list[HubPendingDispatch]: ...
    def get_dispatch(self, dispatch_id: str) -> HubPendingDispatch | None: ...
    def delete_dispatch(self, dispatch_id: str, *, expected_state: str | None = None) -> HubPendingDispatch | None: ...
    def delete_bound_dispatches_for_instance(self, instance_id: str) -> list[HubPendingDispatch]: ...
    def recover_pending_dispatches_on_startup(self, updated_at: str) -> list[HubPendingDispatch]: ...

    def prune_if_needed(self) -> int: ...
    def close(self) -> None: ...
