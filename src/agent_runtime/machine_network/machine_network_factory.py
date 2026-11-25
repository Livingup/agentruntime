# -*- coding: utf-8 -*-
"""machine_network 模块组合根。"""
from __future__ import annotations

from typing import Any

from agent_runtime.machine_network.infrastructure.runtime_yaml_service_host_repository import (
    RuntimeYamlServiceHostRepository,
)
from agent_runtime.machine_network.lan_access_service import LanAccessService


class MachineNetworkFactory:
    """装配本机网络设置模块的领域服务。"""

    @staticmethod
    def create_lan_access_service(
        *,
        active_bind_host: str,
        fallback_service_port: int,
        file_io_service: Any | None = None,
    ) -> LanAccessService:
        from agent_runtime.config import ConfigRegistry

        repository = RuntimeYamlServiceHostRepository(
            config_path_accessor=lambda: ConfigRegistry.instance().snapshot().yaml_path,
            file_io_service=file_io_service,
        )
        return LanAccessService(
            active_bind_host=active_bind_host,
            fallback_service_port=fallback_service_port,
            repository=repository,
        )
