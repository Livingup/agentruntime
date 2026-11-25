# -*- coding: utf-8 -*-
"""Chat Bubble 前端消息气泡模块工厂。"""
from __future__ import annotations

from threading import RLock
from typing import Any

from agent_runtime.agent.agent_runtime_config import AgentRuntimeStateConfig
from agent_runtime.chat_bubble.chat_bubble_service import ChatBubbleService
from agent_runtime.chat_bubble.infrastructure.sqlite_chat_bubble_repository import (
    SqliteChatBubbleRepository,
)


class ChatBubbleFactory:
    """Chat Bubble 模块组合根。

    工厂负责读取 AgentRuntime 运行态数据目录，装配 SQLite Chat Bubble 仓储和
    ChatBubbleService。Chat Bubble 是前端 UI 展示状态，生命周期由前端 REST API 驱动，
    但它需要与 AgentRuntime 的 scene/root instance 使用同一运行态数据目录，便于服务
    重启后恢复同一个 Scene 的历史消息气泡和 pending 用户消息浮层。
    """

    _lock = RLock()
    _service: ChatBubbleService | None = None
    _config_signature: tuple[str] | None = None
    _sqlite_engine: Any | None = None

    @classmethod
    def create(cls, *, sqlite_engine: Any | None = None) -> ChatBubbleService:
        """创建或返回进程内共享的 Chat Bubble 服务。"""
        with cls._lock:
            config = cls._read_config()
            signature = (config.data_dir,)
            engine_closed = bool(
                cls._sqlite_engine is not None and getattr(cls._sqlite_engine, "is_closed", False)
            )
            if (
                cls._service is None
                or cls._config_signature != signature
                or (sqlite_engine is not None and sqlite_engine is not cls._sqlite_engine)
                or engine_closed
            ):
                if cls._service is not None:
                    repo = getattr(cls._service, "_repository", None)
                    close_fn = getattr(repo, "close", None)
                    if callable(close_fn):
                        close_fn()
                data_dir_accessor = cls._build_data_dir_accessor(config)
                repository = SqliteChatBubbleRepository(
                    data_dir_accessor=data_dir_accessor,
                    sqlite_engine=sqlite_engine,
                )
                cls._service = ChatBubbleService(repository)
                cls._config_signature = signature
                cls._sqlite_engine = sqlite_engine
            return cls._service

    @classmethod
    def reset(cls) -> None:
        """重置进程内缓存服务，关闭非托管 SQLite 连接（供测试与生命周期切换调用）。"""
        with cls._lock:
            service = cls._service
            cls._service = None
            cls._config_signature = None
            cls._sqlite_engine = None
            if service is not None:
                repo = getattr(service, "_repository", None)
                close_fn = getattr(repo, "close", None)
                if callable(close_fn):
                    close_fn()

    @staticmethod
    def _read_config() -> AgentRuntimeStateConfig:
        """读取 AgentRuntime 运行态配置；ConfigRegistry 未初始化时使用默认配置。"""
        try:
            from agent_runtime.config import ConfigRegistry

            return ConfigRegistry.instance().agent_runtime
        except RuntimeError:
            return AgentRuntimeStateConfig()

    @staticmethod
    def _build_data_dir_accessor(config: AgentRuntimeStateConfig):
        """构建运行态数据目录访问器，支持 ConfigRegistry 热更新后切换目录。"""
        try:
            from agent_runtime.config import ConfigRegistry

            ConfigRegistry.instance()
        except RuntimeError:
            return lambda: config.data_dir
        return lambda: ConfigRegistry.instance().agent_runtime.data_dir
