# -*- coding: utf-8 -*-
"""通用通信模块工厂。"""
from __future__ import annotations

import logging
from threading import RLock
from typing import Any

from agent_runtime.communication.communication_config import CommunicationConfig
from agent_runtime.communication.communication_service import CommunicationService
from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
from agent_runtime.communication.infrastructure.sqlite_communication_repository import (
    SqliteCommunicationRepository,
)
from agent_runtime.communication.north_gateway.communication_gateway_impl import (
    CommunicationGatewayImpl,
)

logger = logging.getLogger(__name__)


class CommunicationFactory:
    """通用通信模块工厂。

    工厂是通信模块组合根，负责装配消息仓储、进程内 ring/bus、领域服务和北向网关。
    """

    _lock = RLock()
    _gateway: CommunicationGatewayImpl | None = None
    _config_signature: tuple[Any, ...] | None = None
    _event_hub: InMemoryCommunicationEventHub | None = None
    _sqlite_engine: Any | None = None

    @classmethod
    def create(cls, *, sqlite_engine: Any | None = None) -> CommunicationGatewayImpl:
        """创建或返回进程内共享的通用通信北向网关。"""
        with cls._lock:
            config = cls._read_config()
            signature = (
                config.storage_mode,
                config.data_dir,
                config.replay_buffer_size,
                config.subscriber_queue_size,
                config.memory_ring_max_events,
                config.memory_ring_max_bytes,
                config.memory_ring_main_min_events,
                config.memory_ring_terminal_max_events,
                config.global_memory_ring_max_bytes,
                config.stream_idle_reclaim_minutes,
                config.stream_idle_shrink_events,
                config.idle_scan_interval_seconds,
            )
            engine_closed = bool(
                cls._sqlite_engine is not None and getattr(cls._sqlite_engine, "is_closed", False)
            )
            if (
                cls._gateway is None
                or cls._config_signature != signature
                or (sqlite_engine is not None and sqlite_engine is not cls._sqlite_engine)
                or engine_closed
            ):
                if config.storage_mode == "sqlite":
                    logger.warning(
                        "communication.storage_mode=sqlite is deprecated; "
                        "default and recommended mode is memory. sqlite is retained only as a temporary rollback path.",
                    )
                if cls._event_hub is not None:
                    cls._event_hub.close()
                if cls._gateway is not None:
                    old_repo = getattr(getattr(cls._gateway, "_service", None), "_repository", None)
                    close_fn = getattr(old_repo, "close", None)
                    if callable(close_fn):
                        close_fn()
                data_dir_accessor = cls._build_data_dir_accessor(config)
                repository = SqliteCommunicationRepository(
                    data_dir_accessor=data_dir_accessor,
                    sqlite_engine=sqlite_engine,
                )
                event_hub = InMemoryCommunicationEventHub(
                    replay_buffer_size=config.memory_ring_max_events or config.replay_buffer_size,
                    subscriber_queue_size=config.subscriber_queue_size,
                    memory_ring_max_events=config.memory_ring_max_events,
                    memory_ring_max_bytes=config.memory_ring_max_bytes,
                    memory_ring_main_min_events=config.memory_ring_main_min_events,
                    memory_ring_terminal_max_events=config.memory_ring_terminal_max_events,
                    global_memory_ring_max_bytes=config.global_memory_ring_max_bytes,
                    stream_idle_reclaim_minutes=config.stream_idle_reclaim_minutes,
                    stream_idle_shrink_events=config.stream_idle_shrink_events,
                    idle_scan_interval_seconds=config.idle_scan_interval_seconds,
                )
                service = CommunicationService(
                    repository,
                    event_hub,
                    storage_mode=config.storage_mode,
                )
                cls._event_hub = event_hub
                cls._gateway = CommunicationGatewayImpl(service)
                cls._config_signature = signature
                cls._sqlite_engine = sqlite_engine
            return cls._gateway

    @classmethod
    def reset(cls) -> None:
        """重置进程内缓存网关与事件 Hub（供测试与生命周期切换调用）。"""
        with cls._lock:
            gateway = cls._gateway
            event_hub = cls._event_hub
            cls._gateway = None
            cls._config_signature = None
            cls._event_hub = None
            cls._sqlite_engine = None
            if event_hub is not None:
                event_hub.close()
            if gateway is not None:
                repo = getattr(getattr(gateway, "_service", None), "_repository", None)
                close_fn = getattr(repo, "close", None)
                if callable(close_fn):
                    close_fn()

    @staticmethod
    def _read_config() -> CommunicationConfig:
        """读取通信模块配置；ConfigRegistry 未初始化时使用默认配置。"""
        try:
            from agent_runtime.config import ConfigRegistry

            return ConfigRegistry.instance().communication
        except RuntimeError:
            return CommunicationConfig()

    @staticmethod
    def _build_data_dir_accessor(config: CommunicationConfig):
        """构建通信数据目录访问器；ConfigRegistry 未初始化时回退到当前默认配置。"""
        try:
            from agent_runtime.config import ConfigRegistry

            ConfigRegistry.instance()
        except RuntimeError:
            return lambda: config.data_dir
        return lambda: ConfigRegistry.instance().communication.data_dir

