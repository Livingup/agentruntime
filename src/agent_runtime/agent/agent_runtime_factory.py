# -*- coding: utf-8 -*-
"""Agent 运行时任务与实例管理模块工厂。"""
from __future__ import annotations

import logging
from collections.abc import Awaitable
from threading import RLock
from typing import Any, Callable

from agent_runtime.agent.agent_runtime_config import (
    AGENT_RUNTIME_REPOSITORY_MEMORY,
    AGENT_RUNTIME_REPOSITORY_SQLITE,
    AgentRuntimeStateConfig,
)
from agent_runtime.agent.agent_runtime_repository import AgentRuntimeRepository
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.infrastructure.in_memory_agent_runtime_repository import (
    InMemoryAgentRuntimeRepository,
)
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import (
    SqliteAgentRuntimeRepository,
)
from agent_runtime.agent.north_gateway.agent_runtime_gateway_impl import (
    AgentRuntimeGatewayImpl,
)
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
)
from agent_runtime.scene.north_gateway.scene_contracts import SceneGateway

logger = logging.getLogger(__name__)


class AgentRuntimeFactory:
    """Agent 运行时模块工厂。

    工厂是 Agent 运行态管理模块的组合根：根据 ConfigRegistry 中的 agent_runtime 配置，
    装配进程内内存仓储或 SQLite 共享仓储，并返回进程内共享的北向网关实例。
    当 repository_type=sqlite 时，多个 FastAPI worker / Python 进程可以通过同一个 SQLite
    数据库共享 task、Agent 实例和父子关系树运行态。

    可选传入 scene_gateway：传入后网关支持 attach_scene 编排（前端进入 scene 的统一入口）。
    """

    _lock = RLock()
    _gateway: AgentRuntimeGatewayImpl | None = None
    _repository_signature: tuple[str, str] | None = None
    _sqlite_engine: Any | None = None

    @classmethod
    def create(
        cls,
        scene_gateway: SceneGateway | None = None,
        communication_gateway: CommunicationGateway | None = None,
        sqlite_engine: Any | None = None,
        *,
        file_resource_service_getter: Callable[[], Any] | None = None,
        after_status_publish: Callable[[Any], Awaitable[None]] | None = None,
    ) -> AgentRuntimeGatewayImpl:
        """创建或返回进程内共享的 Agent 运行时北向网关。

        scene_gateway 注入仅在首次创建网关或仓储签名变更时生效；后续调用会复用已缓存
        的网关。组合根 (server.py) 应在首次调用时传入 scene_gateway 与 sqlite_engine。
        """
        with cls._lock:
            config = cls._read_config()
            signature = (config.repository_type, config.data_dir)
            engine_closed = bool(
                cls._sqlite_engine is not None and getattr(cls._sqlite_engine, "is_closed", False)
            )
            if (
                cls._gateway is None
                or cls._repository_signature != signature
                or (sqlite_engine is not None and sqlite_engine is not cls._sqlite_engine)
                or engine_closed
            ):
                repository = cls._create_repository(config, sqlite_engine=sqlite_engine)
                service = AgentRuntimeService(repository)
                cls._gateway = AgentRuntimeGatewayImpl(
                    service,
                    scene_gateway=scene_gateway,
                    communication_gateway=communication_gateway,
                    file_resource_service_getter=file_resource_service_getter,
                    after_status_publish=after_status_publish,
                )
                cls._repository_signature = signature
                cls._sqlite_engine = sqlite_engine
            else:
                if file_resource_service_getter is not None:
                    cls._gateway.set_file_resource_service_getter(file_resource_service_getter)
                if after_status_publish is not None:
                    cls._gateway.set_after_status_publish(after_status_publish)
            return cls._gateway

    @classmethod
    def reset(cls) -> None:
        """重置进程内缓存网关，关闭非托管 SQLite 连接（供测试与生命周期切换调用）。"""
        with cls._lock:
            gateway = cls._gateway
            cls._gateway = None
            cls._repository_signature = None
            cls._sqlite_engine = None
            if gateway is not None:
                repo = getattr(getattr(gateway, "_service", None), "_repository", None)
                close_fn = getattr(repo, "close", None)
                if callable(close_fn):
                    close_fn()

    @staticmethod
    def _read_config() -> AgentRuntimeStateConfig:
        """读取 Agent 运行态配置；ConfigRegistry 未初始化时使用 SQLite 默认配置。"""
        try:
            from agent_runtime.config import ConfigRegistry

            return ConfigRegistry.instance().agent_runtime
        except RuntimeError:
            return AgentRuntimeStateConfig()

    @staticmethod
    def _create_repository(
        config: AgentRuntimeStateConfig,
        *,
        sqlite_engine: Any | None = None,
    ) -> AgentRuntimeRepository:
        """根据运行态配置创建具体仓储实现。"""
        if config.repository_type == AGENT_RUNTIME_REPOSITORY_MEMORY:
            return InMemoryAgentRuntimeRepository()
        if config.repository_type == AGENT_RUNTIME_REPOSITORY_SQLITE:
            return SqliteAgentRuntimeRepository(config.data_dir, sqlite_engine=sqlite_engine)
        raise ValueError(f"不支持的 Agent 运行态仓储类型: {config.repository_type}")