# -*- coding: utf-8 -*-
"""LLM 服务商与模型注册服务依赖装配。"""
from __future__ import annotations

from typing import Any

from agent_runtime.llm_model_registry.infrastructure.sqlite_llm_model_registry_repository import (
    SqliteLlmModelRegistryRepository,
)
from agent_runtime.llm_model_registry.builtin_models import (
    builtin_image_generation_model_metadata,
    builtin_llm_model_metadata,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    LlmModelRegistryService,
)
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_gateway_impl import (
    LlmModelRegistryGatewayImpl,
)


class LlmModelRegistryFactory:
    """LLM 服务商与模型注册服务工厂。

    工厂是唯一知道具体仓储实现和 ConfigRegistry 的装配位置。
    领域层只依赖 Callable 配置访问器和仓储接口，不感知全局配置注册中心。
    """

    @staticmethod
    def _create_repository(
        *,
        db_filename: str | None = None,
        namespace_prefix: str = "",
        sqlite_engine: Any | None = None,
    ):
        from agent_runtime.config import ConfigRegistry

        if ConfigRegistry.instance().cloud_user_config_database.is_postgresql_enabled:
            from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
            from agent_runtime.llm_model_registry.infrastructure.postgres_llm_model_registry_repository import (
                PostgresLlmModelRegistryRepository,
            )

            config_accessor = lambda: ConfigRegistry.instance().cloud_user_config_database
            store = (
                PostgresUserConfigStore(config_accessor, sqlite_engine=sqlite_engine)
                if sqlite_engine is not None
                else PostgresUserConfigStore(config_accessor)
            )
            return PostgresLlmModelRegistryRepository(
                lambda: store,
                namespace_prefix=namespace_prefix,
            )

        kwargs: dict[str, Any] = {}
        if db_filename is not None:
            kwargs["db_filename"] = db_filename
        if sqlite_engine is not None:
            kwargs["sqlite_engine"] = sqlite_engine
        return SqliteLlmModelRegistryRepository(
            registry_dir_accessor=(
                lambda: ConfigRegistry.instance().llm_model_registry.registry_dir
            ),
            **kwargs,
        )

    @staticmethod
    def create(*, sqlite_engine: Any | None = None) -> LlmModelRegistryGatewayImpl:
        """创建 LLM 注册模块北向网关实例。

        配置通过访问器从 ConfigRegistry 实时读取，不存储配置副本。
        装配链路：SQLite 仓储 → 领域服务 → 北向网关。
        """
        repository = LlmModelRegistryFactory._create_repository(sqlite_engine=sqlite_engine)
        service = LlmModelRegistryService(
            repository,
            builtin_model_metadata=builtin_llm_model_metadata(),
        )
        return LlmModelRegistryGatewayImpl(service)

    @staticmethod
    def create_image_generation_registry(*, sqlite_engine: Any | None = None):
        from agent_runtime.image_generation.llm_registry_gateway import (
            ImageGenerationLlmRegistryGateway,
            is_openai_responses_model_id,
        )

        llm_registry_gateway = LlmModelRegistryFactory.create(sqlite_engine=sqlite_engine)
        image_model_metadata = builtin_image_generation_model_metadata()

        def external_model_metadata_resolver(model_id: str):
            if not is_openai_responses_model_id(model_id):
                return None
            try:
                return llm_registry_gateway.get_model_metadata(model_id)
            except KeyError:
                return None

        repository = LlmModelRegistryFactory._create_repository(
            db_filename="image_generation_llm_registry.sqlite3",
            namespace_prefix="image_generation_",
            sqlite_engine=sqlite_engine,
        )
        service = LlmModelRegistryService(
            repository,
            external_model_metadata_resolver=external_model_metadata_resolver,
            builtin_model_metadata=image_model_metadata,
        )
        return ImageGenerationLlmRegistryGateway(
            image_registry_gateway=LlmModelRegistryGatewayImpl(service),
            llm_registry_gateway=llm_registry_gateway,
        )
