# -*- coding: utf-8 -*-
"""局域网访问开关的领域服务。

开关值投影到运行时主配置 YAML 的 agent_runtime_service.service_host：开启写
0.0.0.0，关闭写 127.0.0.1。监听地址只在 Runtime 进程启动时绑定一次，所以
保存后必须重启 Runtime 才生效；本服务只负责把待生效值写对，并如实报告
"需要重启"，不制造"已生效"的错觉。

本服务**不推断**局域网访问用的 IP：host 与端口是我们自己 bind 的事实，而
"哪张网卡对端设备可达"取决于客户端网段、NAT 与路由器策略，进程无法确认，
因此只输出端口，由用户自行确认 IP。
"""
from __future__ import annotations

from agent_runtime.auth.runtime_access_policy import host_exposes_remote_clients
from agent_runtime.machine_network.infrastructure.runtime_yaml_service_host_repository import (
    RuntimeYamlHostEntry,
    RuntimeYamlServiceHostRepository,
    read_updated_at,
    resolve_service_host_token,
    resolve_service_port_token,
)
from agent_runtime.machine_network.lan_access_definition import (
    LAN_ACCESS_DISABLED_HOST,
    LAN_ACCESS_ENABLED_HOST,
    LanAccessSettings,
)


class LanAccessService:
    """读取与保存局域网访问开关，并给出待生效/已生效的差异。"""

    def __init__(
        self,
        *,
        active_bind_host: str,
        fallback_service_port: int,
        repository: RuntimeYamlServiceHostRepository,
    ) -> None:
        self._active_bind_host = active_bind_host
        self._fallback_service_port = fallback_service_port
        self._repository = repository

    def get_settings(self) -> LanAccessSettings:
        return self._build_settings(
            self._repository.read_entry(),
            updated_at=read_updated_at(self._repository.config_path()),
        )

    async def aget_settings(self) -> LanAccessSettings:
        entry = await self._repository.aread_entry()
        updated_at = await self._repository.aread_updated_at()
        return self._build_settings(entry, updated_at=updated_at)

    def set_enabled(self, enabled: bool) -> LanAccessSettings:
        target_host = LAN_ACCESS_ENABLED_HOST if enabled else LAN_ACCESS_DISABLED_HOST
        entry = self._repository.write_host(target_host)
        return self._build_settings(entry, updated_at=read_updated_at(self._repository.config_path()))

    async def aset_enabled(self, enabled: bool) -> LanAccessSettings:
        target_host = LAN_ACCESS_ENABLED_HOST if enabled else LAN_ACCESS_DISABLED_HOST
        entry = await self._repository.awrite_host(target_host)
        updated_at = await self._repository.aread_updated_at()
        return self._build_settings(entry, updated_at=updated_at)

    def _build_settings(self, entry: RuntimeYamlHostEntry, *, updated_at: str | None) -> LanAccessSettings:
        config_path = self._repository.config_path()
        configured_host = resolve_service_host_token(entry.host_token) or self._active_bind_host
        service_port = resolve_service_port_token(entry.port_token) or self._fallback_service_port
        enabled = host_exposes_remote_clients(configured_host)
        restart_required = _normalize_host(configured_host) != _normalize_host(self._active_bind_host)
        return LanAccessSettings(
            enabled=enabled,
            configured_host=configured_host,
            configured_host_token=entry.host_token,
            active_host=self._active_bind_host,
            service_port=service_port,
            config_path=str(config_path),
            restart_required=restart_required,
            updated_at=updated_at,
        )


def _normalize_host(host: str) -> str:
    value = (host or '').strip().lower()
    if value.startswith('[') and value.endswith(']'):
        value = value[1:-1]
    return value
