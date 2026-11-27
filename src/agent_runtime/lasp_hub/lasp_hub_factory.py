# -*- coding: utf-8 -*-
"""LASP 注册中心组合根工厂。"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_runtime.communication.north_gateway.communication_contracts import CommunicationGateway
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.attachment_storage import LaspHubAttachmentStorage
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_settings_repository import (
    SqliteLaspHubSettingsRepository,
)
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_store_repository import (
    SqliteLaspHubStoreRepository,
)
from agent_runtime.lasp_hub.lasp_hub_repository import (
    LaspHubSettingsRepository,
    LaspHubStoreRepository,
)
from agent_runtime.lasp_hub.lasp_hub_service import LaspHubService
from agent_runtime.lasp_hub.north_gateway.lasp_hub_gateway_impl import LaspHubGatewayImpl
from agent_runtime.lasp_hub.router_agent import RouterAgentRunner
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmModelRegistryGateway,
)


class LaspHubFactory:
    @staticmethod
    def _default_data_dir() -> str:
        from agent_runtime.config import ConfigRegistry

        return ConfigRegistry.instance().lasp_hub.data_dir

    @staticmethod
    def _default_config() -> LaspHubConfig:
        from agent_runtime.config import ConfigRegistry

        return ConfigRegistry.instance().lasp_hub

    @classmethod
    def create_settings_repository(
        cls,
        *,
        data_dir_accessor: Callable[[], str] | None = None,
        sqlite_engine: Any | None = None,
    ) -> LaspHubSettingsRepository:
        return SqliteLaspHubSettingsRepository(
            data_dir_accessor or cls._default_data_dir,
            sqlite_engine=sqlite_engine,
        )

    @classmethod
    def create_store_repository(
        cls,
        *,
        data_dir_accessor: Callable[[], str] | None = None,
        config_accessor: Callable[[], LaspHubConfig] | None = None,
        sqlite_engine: Any | None = None,
    ) -> LaspHubStoreRepository:
        return SqliteLaspHubStoreRepository(
            data_dir_accessor or cls._default_data_dir,
            config_accessor=config_accessor or cls._default_config,
            sqlite_engine=sqlite_engine,
        )

    @classmethod
    def create_service(
        cls,
        *,
        settings_repository: LaspHubSettingsRepository | None = None,
        store_repository: LaspHubStoreRepository | None = None,
        communication_gateway: CommunicationGateway | None = None,
        llm_model_registry_gateway: LlmModelRegistryGateway | None = None,
        llm_request_service: LlmRequestService | None = None,
        sqlite_engine: Any | None = None,
        file_io_service: Any | None = None,
        data_dir_accessor: Callable[[], str] | None = None,
        config_accessor: Callable[[], LaspHubConfig] | None = None,
        effective_bind_host_accessor: Callable[[], str] | None = None,
        effective_port_accessor: Callable[[], int] | None = None,
        runtime_ready_checker: Callable[[], bool] | None = None,
    ) -> LaspHubService:
        dir_fn = data_dir_accessor or cls._default_data_dir
        cfg_fn = config_accessor or cls._default_config
        resolved_settings = settings_repository or cls.create_settings_repository(
            data_dir_accessor=dir_fn,
            sqlite_engine=sqlite_engine,
        )
        resolved_store = store_repository or cls.create_store_repository(
            data_dir_accessor=dir_fn,
            config_accessor=cfg_fn,
            sqlite_engine=sqlite_engine,
        )
        attachment_storage = LaspHubAttachmentStorage(
            dir_fn,
            file_io_service=file_io_service,
        )
        router_runner = RouterAgentRunner(
            llm_model_registry_gateway=llm_model_registry_gateway,
            llm_request_service=llm_request_service,
            max_tool_rounds=cfg_fn().router_max_tool_rounds,
        )
        return LaspHubService(
            settings_repository=resolved_settings,
            store_repository=resolved_store,
            attachment_storage=attachment_storage,
            communication_gateway=communication_gateway,
            router_runner=router_runner,
            config_accessor=cfg_fn,
            effective_bind_host_accessor=effective_bind_host_accessor,
            effective_port_accessor=effective_port_accessor,
            runtime_ready_checker=runtime_ready_checker,
        )

    @staticmethod
    def create_gateway(service: LaspHubService) -> LaspHubGatewayImpl:
        return LaspHubGatewayImpl(service)
