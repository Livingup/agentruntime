# -*- coding: utf-8 -*-
"""LASP Client 领域模型与运行态状态结构。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class LaspClientSettings:
    enabled: bool = True
    use_local_hub: bool = True
    registry_url: str = ""
    api_key: str = ""
    client_id: str = ""
    updated_at: str | None = None

    def to_dict(self, *, expose_secret: bool = False) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "use_local_hub": self.use_local_hub,
            "registry_url": self.registry_url,
            "api_key_configured": bool(self.api_key),
            "api_key": self.api_key if expose_secret else None,
            "client_id": self.client_id,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class ManagedClientSessionRecord:
    """客户端显式托管的单个 LASP 受管实例与底层 Scene/Instance 映射。"""

    lasp_instance_id: str
    scene_id: str
    runtime_instance_id: str
    project_id: str
    workspace_path: str
    agent_id: str
    agent_name: str
    nickname: str | None = None
    epoch: int = 1
    seq: int = 0
    state: str = "idle_empty"
    deleted: bool = False
    created_at: str | None = None
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "lasp_instance_id": self.lasp_instance_id,
            "scene_id": self.scene_id,
            "runtime_instance_id": self.runtime_instance_id,
            "project_id": self.project_id,
            "workspace_path": self.workspace_path,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "nickname": self.nickname,
            "epoch": self.epoch,
            "seq": self.seq,
            "state": self.state,
            "deleted": self.deleted,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ManagedClientSessionRecord:
        return cls(
            lasp_instance_id=str(data["lasp_instance_id"]),
            scene_id=str(data["scene_id"]),
            runtime_instance_id=str(data["runtime_instance_id"]),
            project_id=str(data["project_id"]),
            workspace_path=str(data["workspace_path"]),
            agent_id=str(data["agent_id"]),
            agent_name=str(data["agent_name"]),
            nickname=str(data["nickname"]) if data.get("nickname") else None,
            epoch=int(data.get("epoch") or 1),
            seq=int(data.get("seq") or 0),
            state=str(data.get("state") or "idle_empty"),
            deleted=bool(data.get("deleted", False)),
            created_at=str(data["created_at"]) if data.get("created_at") else None,
            updated_at=str(data["updated_at"]) if data.get("updated_at") else None,
        )


@dataclass(frozen=True, slots=True)
class LaspClientStatus:
    enabled: bool
    use_local_hub: bool
    running: bool
    connected: bool
    client_id: str
    registry_url: str
    ws_endpoint: str | None = None
    last_error: str | None = None
    last_connected_at: str | None = None
    last_disconnected_at: str | None = None
    reconnect_attempt: int = 0
    managed_count: int = 0
    exposed_agent_count: int = 0
    desktop_connected: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "use_local_hub": self.use_local_hub,
            "running": self.running,
            "connected": self.connected,
            "client_id": self.client_id,
            "registry_url": self.registry_url,
            "ws_endpoint": self.ws_endpoint,
            "last_error": self.last_error,
            "last_connected_at": self.last_connected_at,
            "last_disconnected_at": self.last_disconnected_at,
            "reconnect_attempt": self.reconnect_attempt,
            "managed_count": self.managed_count,
            "exposed_agent_count": self.exposed_agent_count,
            "desktop_connected": self.desktop_connected,
        }
