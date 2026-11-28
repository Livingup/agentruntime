# -*- coding: utf-8 -*-
"""LASP Client 组合根工厂。"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine
from agent_runtime.agent.north_gateway.agent_runtime_contracts import AgentRuntimeGateway
from agent_runtime.agent_definition.north_gateway.agent_definition_contracts import (
    AgentDefinitionNorthGateway,
)
from agent_runtime.lasp_client.bridge import AgentRuntimeLaspBridge
from agent_runtime.lasp_client.client import LaspClient
from agent_runtime.lasp_client.config import LaspClientConfig
from agent_runtime.lasp_client.infrastructure.managed_session_store import ManagedLaspSessionStore
from agent_runtime.lasp_client.infrastructure.sqlite_lasp_client_settings_repository import (
    SqliteLaspClientSettingsRepository,
)
from agent_runtime.lasp_client.lasp_client_repository import (
    LaspClientSettingsRepository,
    ManagedLaspSessionRepository,
)
from agent_runtime.lasp_client.north_gateway.lasp_client_gateway_impl import LaspClientGatewayImpl
from agent_runtime.lasp_hub.lasp_hub_repository import LaspHubSettingsRepository
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmModelRegistryGateway,
)
from agent_runtime.scene.north_gateway.scene_contracts import SceneGateway


class LaspClientFactory:
    @staticmethod
    def _default_data_dir() -> str:
        from agent_runtime.config import ConfigRegistry

        return ConfigRegistry.instance().lasp_client.data_dir

    @staticmethod
    def _default_config() -> LaspClientConfig:
        from agent_runtime.config import ConfigRegistry

        return ConfigRegistry.instance().lasp_client

    @classmethod
    def create_settings_repository(
        cls,
        *,
        data_dir_accessor: Callable[[], str] | None = None,
        config_accessor: Callable[[], LaspClientConfig] | None = None,
        sqlite_engine: Any | None = None,
    ) -> LaspClientSettingsRepository:
        return SqliteLaspClientSettingsRepository(
            data_dir_accessor or cls._default_data_dir,
            config_accessor=config_accessor or cls._default_config,
            sqlite_engine=sqlite_engine,
        )

    @classmethod
    def create_session_store(
        cls,
        *,
        data_dir_accessor: Callable[[], str] | None = None,
        file_io_service: Any | None = None,
    ) -> ManagedLaspSessionRepository:
        return ManagedLaspSessionStore(
            data_dir_accessor or cls._default_data_dir,
            file_io_service=file_io_service,
        )

    @classmethod
    def create_client(
        cls,
        *,
        runtime_gateway: AgentRuntimeGateway | None = None,
        scene_gateway: SceneGateway | None = None,
        agent_definition_gateway: AgentDefinitionNorthGateway | None = None,
        llm_model_registry_gateway: LlmModelRegistryGateway | None = None,
        execution_engine: AgentExecutionEngine | None = None,
        file_resource_service_getter: Callable[[], Any] | None = None,
        settings_repository: LaspClientSettingsRepository | None = None,
        session_store: ManagedLaspSessionRepository | None = None,
        sqlite_engine: Any | None = None,
        file_io_service: Any | None = None,
        data_dir_accessor: Callable[[], str] | None = None,
        config_accessor: Callable[[], LaspClientConfig] | None = None,
        local_port_accessor: Callable[[], int] | None = None,
        local_hub_settings_repository: LaspHubSettingsRepository | None = None,
    ) -> LaspClient:
        dir_fn = data_dir_accessor or cls._default_data_dir
        cfg_fn = config_accessor or cls._default_config
        resolved_settings = settings_repository or cls.create_settings_repository(
            data_dir_accessor=dir_fn,
            config_accessor=cfg_fn,
            sqlite_engine=sqlite_engine,
        )
        resolved_store = session_store or cls.create_session_store(
            data_dir_accessor=dir_fn,
            file_io_service=file_io_service,
        )
        bridge = AgentRuntimeLaspBridge(
            runtime_gateway=runtime_gateway,
            scene_gateway=scene_gateway,
            agent_definition_gateway=agent_definition_gateway,
            llm_model_registry_gateway=llm_model_registry_gateway,
            execution_engine=execution_engine,
            file_resource_service_getter=file_resource_service_getter,
        )
        return LaspClient(
            settings_repository=resolved_settings,
            session_store=resolved_store,
            bridge=bridge,
            config_accessor=cfg_fn,
            local_port_accessor=local_port_accessor,
            local_hub_settings_repository=local_hub_settings_repository,
        )

    @staticmethod
    def create_gateway(client: LaspClient) -> LaspClientGatewayImpl:
        return LaspClientGatewayImpl(client)
