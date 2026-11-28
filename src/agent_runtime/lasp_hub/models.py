# -*- coding: utf-8 -*-
"""LASP 注册中心与全局聚合面板领域模型。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

LaspInstanceState = Literal[
    "idle_empty",
    "executing",
    "waiting_input",
    "waiting_interaction",
    "disconnected",
]

HubTextFormat = Literal["plain_text", "markdown", "html"]

_HUB_TEXT_FORMAT_ALIASES: dict[str, HubTextFormat] = {
    "html": "html",
    "htm": "html",
    "markdown": "markdown",
    "md": "markdown",
    "plain_text": "plain_text",
    "plaintext": "plain_text",
    "plain": "plain_text",
    "txt": "plain_text",
    "text": "plain_text",
}


def normalize_hub_text_format(
    value: Any,
    *,
    default: HubTextFormat = "markdown",
) -> HubTextFormat:
    """将上行或历史消息文本格式声明归一为 html / markdown / plain_text 三态。"""
    if not isinstance(value, str):
        return default
    cleaned = value.strip().lower()
    if not cleaned:
        return default
    return _HUB_TEXT_FORMAT_ALIASES.get(cleaned, default)

VALID_LASP_INSTANCE_STATES: frozenset[str] = frozenset({
    "idle_empty",
    "executing",
    "waiting_input",
    "waiting_interaction",
    "disconnected",
})

LASP_STANDARD_ERROR_CODES: frozenset[str] = frozenset({
    "INVALID_PAYLOAD",
    "UNSUPPORTED_CAPABILITY",
    "AGENT_NOT_FOUND",
    "WORKSPACE_NOT_FOUND",
    "INSTANCE_NOT_FOUND",
    "INSTANCE_ALREADY_EXISTS",
    "EPOCH_MISMATCH",
    "INSTANCE_BUSY",
    "INTERACTION_PENDING",
    "NATIVE_DRAFT_CONFLICT",
    "HOST_DISCONNECTED",
    "DELIVERY_UNCERTAIN",
})


@dataclass(frozen=True, slots=True)
class LaspHubSettings:
    """LASP 注册中心本机持久化设置。"""

    router_llm_policy_group_id: str | None = None
    api_key: str = ""
    require_api_key_on_loopback: bool = False
    updated_at: str | None = None

    def to_public_dict(self, *, expose_secret: bool = False) -> dict[str, Any]:
        preview = (
            f"{self.api_key[:8]}...{self.api_key[-4:]}"
            if len(self.api_key) >= 14
            else ("已配置" if self.api_key else "")
        )
        return {
            "router_llm_policy_group_id": self.router_llm_policy_group_id,
            "api_key_configured": bool(self.api_key),
            "api_key_preview": preview,
            "api_key": self.api_key if expose_secret else None,
            "require_api_key_on_loopback": self.require_api_key_on_loopback,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class LaspAgentDescriptor:
    agent_id: str
    name: str
    description: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"agent_id": self.agent_id, "name": self.name}
        if self.description is not None:
            data["description"] = self.description
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LaspAgentDescriptor:
        agent_id = str(data.get("agent_id") or "").strip()
        if not agent_id:
            raise ValueError("agent_id 不能为空。")
        name = str(data.get("name") or agent_id).strip() or agent_id
        raw_desc = data.get("description")
        desc = str(raw_desc).strip() if isinstance(raw_desc, str) and raw_desc.strip() else None
        return cls(agent_id=agent_id, name=name, description=desc)


@dataclass(frozen=True, slots=True)
class RegisteredLaspClient:
    client_id: str
    client_type: str
    capabilities: dict[str, Any] = field(default_factory=dict)
    agents: tuple[LaspAgentDescriptor, ...] = field(default_factory=tuple)
    online: bool = False
    connected_at: str | None = None
    updated_at: str | None = None
    last_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "client_id": self.client_id,
            "client_type": self.client_type,
            "capabilities": dict(self.capabilities),
            "agents": [item.to_dict() for item in self.agents],
            "online": self.online,
            "connected_at": self.connected_at,
            "updated_at": self.updated_at,
            "last_error": self.last_error,
        }


@dataclass(frozen=True, slots=True)
class ManagedLaspInstance:
    instance_id: str
    client_id: str
    client_type: str
    agent_id: str
    agent_name: str
    workspace_path: str
    nickname: str | None = None
    task_summary: str | None = None
    active_epoch: int = 1
    acked_seq: int = 0
    state: LaspInstanceState = "idle_empty"
    deleted: bool = False
    created_at: str | None = None
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "instance_id": self.instance_id,
            "client_id": self.client_id,
            "client_type": self.client_type,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "workspace_path": self.workspace_path,
            "nickname": self.nickname,
            "task_summary": self.task_summary,
            "active_epoch": self.active_epoch,
            "acked_seq": self.acked_seq,
            "state": self.state,
            "deleted": self.deleted,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class HubMessagePageResult:
    messages: list[HubGroupMessage]
    has_more: bool = False
    next_before_order_ns: int | None = None
    next_before_entry_id: str | None = None


@dataclass(frozen=True, slots=True)
class HubAttachmentRef:
    kind: Literal["image", "pdf"]
    url: str
    name: str | None = None
    mime_type: str | None = None
    attachment_id: str | None = None
    size_bytes: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"kind": self.kind, "url": self.url}
        if self.name is not None:
            data["name"] = self.name
        if self.mime_type is not None:
            data["mime_type"] = self.mime_type
        if self.attachment_id is not None:
            data["attachment_id"] = self.attachment_id
        if self.size_bytes is not None:
            data["size_bytes"] = self.size_bytes
        return data

    def to_protocol_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"kind": self.kind, "url": self.url}
        if self.name is not None:
            data["name"] = self.name
        if self.mime_type is not None:
            data["mime_type"] = self.mime_type
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubAttachmentRef:
        kind = str(data.get("kind") or "").strip().lower()
        if kind not in ("image", "pdf"):
            raise ValueError(f"不支持的附件类型: {kind}")
        url = str(data.get("url") or "").strip()
        if not url:
            raise ValueError("附件 url 不能为空。")
        raw_size = data.get("size_bytes")
        return cls(
            kind=kind,  # type: ignore[arg-type]
            url=url,
            name=str(data["name"]).strip() if isinstance(data.get("name"), str) and data["name"].strip() else None,
            mime_type=str(data["mime_type"]).strip() if isinstance(data.get("mime_type"), str) and data["mime_type"].strip() else None,
            attachment_id=str(data["attachment_id"]).strip() if isinstance(data.get("attachment_id"), str) and data["attachment_id"].strip() else None,
            size_bytes=int(raw_size) if raw_size is not None else None,
        )


@dataclass(frozen=True, slots=True)
class HubGroupMessage:
    entry_id: str
    role: Literal["user", "assistant", "router", "interaction", "system"]
    kind: str
    source: str
    content: str
    created_at: str
    instance_id: str | None = None
    client_id: str | None = None
    client_type: str | None = None
    workspace_path: str | None = None
    agent_name: str | None = None
    nickname: str | None = None
    epoch: int | None = None
    seq: int | None = None
    attachments: tuple[HubAttachmentRef, ...] = field(default_factory=tuple)
    interaction_id: str | None = None
    interaction_subtype: str | None = None
    interaction_options: tuple[str, ...] = field(default_factory=tuple)
    interaction_resolved: bool = False
    target_instance_id: str | None = None
    routed_by_steward: bool = False
    routing_summary: str | None = None
    text_format: HubTextFormat = "markdown"

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "role": self.role,
            "kind": self.kind,
            "source": self.source,
            "content": self.content,
            "created_at": self.created_at,
            "instance_id": self.instance_id,
            "client_id": self.client_id,
            "client_type": self.client_type,
            "workspace_path": self.workspace_path,
            "agent_name": self.agent_name,
            "nickname": self.nickname,
            "epoch": self.epoch,
            "seq": self.seq,
            "attachments": [att.to_dict() for att in self.attachments],
            "interaction_id": self.interaction_id,
            "interaction_subtype": self.interaction_subtype,
            "interaction_options": list(self.interaction_options),
            "interaction_resolved": self.interaction_resolved,
            "target_instance_id": self.target_instance_id,
            "routed_by_steward": self.routed_by_steward,
            "routing_summary": self.routing_summary,
            "text_format": self.text_format,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubGroupMessage:
        role = str(data["role"])
        default_fmt: HubTextFormat = "plain_text" if role == "user" else "markdown"
        return cls(
            entry_id=str(data["entry_id"]),
            role=role,  # type: ignore[arg-type]
            kind=str(data["kind"]),
            source=str(data["source"]),
            content=str(data.get("content") or ""),
            created_at=str(data["created_at"]),
            instance_id=data.get("instance_id"),
            client_id=data.get("client_id"),
            client_type=data.get("client_type"),
            workspace_path=data.get("workspace_path"),
            agent_name=data.get("agent_name"),
            nickname=data.get("nickname"),
            epoch=int(data["epoch"]) if data.get("epoch") is not None else None,
            seq=int(data["seq"]) if data.get("seq") is not None else None,
            attachments=tuple(HubAttachmentRef.from_dict(a) for a in (data.get("attachments") or ())),
            interaction_id=data.get("interaction_id"),
            interaction_subtype=data.get("interaction_subtype"),
            interaction_options=tuple(str(o) for o in (data.get("interaction_options") or ())),
            interaction_resolved=bool(data.get("interaction_resolved", False)),
            target_instance_id=data.get("target_instance_id"),
            routed_by_steward=bool(data.get("routed_by_steward", False)),
            routing_summary=data.get("routing_summary"),
            text_format=normalize_hub_text_format(data.get("text_format"), default=default_fmt),
        )


@dataclass(frozen=True, slots=True)
class HubAttachmentRecord:
    attachment_id: str
    access_token: str
    kind: Literal["image", "pdf"]
    name: str
    mime_type: str
    size_bytes: int
    rel_path: str
    instance_id: str | None
    epoch: int | None
    created_at: str


HubDispatchMode = Literal["router", "direct"]
HubDispatchState = Literal[
    "queued",
    "routing",
    "queued_send",
    "sending",
    "send_failed",
    "routing_failed",
]
HubDispatchBindType = Literal["verbatim", "adjusted"]


@dataclass(frozen=True, slots=True)
class HubPendingDispatch:
    """持久化待处理与未送达出站队列项（COLD 状态表 lasp_pending_dispatches）。"""

    dispatch_id: str
    seq_no: int
    sub_index: int = 0
    mode: HubDispatchMode = "router"
    state: HubDispatchState = "queued"
    client_msg_id: str = ""
    raw_content: str = ""
    attachments: tuple[HubAttachmentRef, ...] = field(default_factory=tuple)
    target_instance_id: str | None = None
    target_client_id: str | None = None
    target_client_type: str | None = None
    target_workspace_path: str | None = None
    target_agent_name: str | None = None
    target_nickname: str | None = None
    bind_type: HubDispatchBindType | None = None
    resolved_content: str | None = None
    pending_task_summary: str | None = None
    pending_nickname: str | None = None
    include_attachments: bool = True
    error_code: str | None = None
    error_message: str | None = None
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "dispatch_id": self.dispatch_id,
            "seq_no": self.seq_no,
            "sub_index": self.sub_index,
            "mode": self.mode,
            "state": self.state,
            "client_msg_id": self.client_msg_id,
            "raw_content": self.raw_content,
            "attachments": [att.to_dict() for att in self.attachments],
            "target_instance_id": self.target_instance_id,
            "target_client_id": self.target_client_id,
            "target_client_type": self.target_client_type,
            "target_workspace_path": self.target_workspace_path,
            "target_agent_name": self.target_agent_name,
            "target_nickname": self.target_nickname,
            "bind_type": self.bind_type,
            "resolved_content": self.resolved_content,
            "pending_task_summary": self.pending_task_summary,
            "pending_nickname": self.pending_nickname,
            "include_attachments": self.include_attachments,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubPendingDispatch:
        raw_bind = data.get("bind_type")
        bind_type: HubDispatchBindType | None = (
            raw_bind if raw_bind in ("verbatim", "adjusted") else None  # type: ignore[assignment]
        )
        return cls(
            dispatch_id=str(data["dispatch_id"]),
            seq_no=int(data["seq_no"]),
            sub_index=int(data.get("sub_index", 0)),
            mode=str(data.get("mode") or "router"),  # type: ignore[arg-type]
            state=str(data.get("state") or "queued"),  # type: ignore[arg-type]
            client_msg_id=str(data.get("client_msg_id") or ""),
            raw_content=str(data.get("raw_content") or ""),
            attachments=tuple(
                HubAttachmentRef.from_dict(a) for a in (data.get("attachments") or ())
            ),
            target_instance_id=data.get("target_instance_id"),
            target_client_id=data.get("target_client_id"),
            target_client_type=data.get("target_client_type"),
            target_workspace_path=data.get("target_workspace_path"),
            target_agent_name=data.get("target_agent_name"),
            target_nickname=data.get("target_nickname"),
            bind_type=bind_type,
            resolved_content=data.get("resolved_content"),
            pending_task_summary=data.get("pending_task_summary"),
            pending_nickname=data.get("pending_nickname"),
            include_attachments=bool(data.get("include_attachments", True)),
            error_code=data.get("error_code"),
            error_message=data.get("error_message"),
            created_at=str(data.get("created_at") or ""),
            updated_at=str(data.get("updated_at") or ""),
        )
