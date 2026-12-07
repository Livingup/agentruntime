from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.agent.agent_runtime_factory import AgentRuntimeFactory
from agent_runtime.communication.communication_factory import CommunicationFactory
from agent_runtime.terminal.infrastructure.pty_terminal_process import PtyTerminalProcessManager
from agent_runtime.terminal.infrastructure.sqlite_terminal_repository import SqliteTerminalRepository
from agent_runtime.terminal.north_gateway.terminal_gateway_impl import TerminalGatewayImpl
from agent_runtime.terminal.terminal_config import TerminalConfig
from agent_runtime.terminal.terminal_service import TerminalRuntimeScopeResolver, TerminalService


class TerminalFactory:
    _lock = RLock()
    _gateway: TerminalGatewayImpl | None = None
    _config_signature: TerminalConfig | None = None
    _agent_runtime_gateway: Any | None = None
    _sqlite_engine: Any | None = None

    @classmethod
    def create(
        cls,
        *,
        agent_runtime_gateway: Any | None = None,
        sqlite_engine: Any | None = None,
        host_data_dir: str | None = None,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
        on_terminal_deleted: Callable[[str], None] | None = None,
    ) -> TerminalGatewayImpl:
        with cls._lock:
            if cls._gateway is not None and cls._sqlite_engine is not None:
                same_engine = sqlite_engine is None or sqlite_engine is cls._sqlite_engine
                same_runtime = agent_runtime_gateway is None or agent_runtime_gateway is cls._agent_runtime_gateway
                if cls._gateway.lifecycle == 'open' and not cls._sqlite_engine.is_closed and same_engine and same_runtime:
                    # Tools, REST, diagnostics and task cleanup must address the same live PTYs.
                    return cls._gateway
                if sqlite_engine is None:
                    raise RuntimeError('终端宿主不可借用，不能回退到独立 SQLite。')
                if cls._gateway.lifecycle != 'closed':
                    raise RuntimeError('旧终端宿主尚未关闭，不能换绑。')
            if sqlite_engine is not None and sqlite_engine.is_closed:
                raise RuntimeError('不能用已关闭的 SQLite 引擎装配终端。')
            config = cls._read_config()
            if (
                cls._gateway is None
                or cls._config_signature != config
                or (
                    agent_runtime_gateway is not None
                    and agent_runtime_gateway is not cls._agent_runtime_gateway
                )
                or (sqlite_engine is not None and sqlite_engine is not cls._sqlite_engine)
                or cls._gateway.lifecycle == 'closed'
            ):
                if cls._gateway is not None and cls._gateway.lifecycle != 'closed':
                    service = getattr(cls._gateway, "_service", None)
                    repo = getattr(service, "_repo", None) if service is not None else None
                    close_fn = getattr(repo, "close", None)
                    if callable(close_fn):
                        close_fn()
                communication_gateway = CommunicationFactory.create()
                resolved_runtime_gateway = agent_runtime_gateway or AgentRuntimeFactory.create(
                    communication_gateway=communication_gateway,
                )
                repository = SqliteTerminalRepository(
                    data_dir_accessor=(lambda: host_data_dir or config.data_dir) if sqlite_engine is not None
                    else cls._build_data_dir_accessor(config),
                    sqlite_engine=sqlite_engine,
                )
                repository.reset_runtime_state()
                process_manager = PtyTerminalProcessManager()
                scope_resolver = TerminalRuntimeScopeResolver(
                    agent_runtime_gateway=resolved_runtime_gateway,
                    communication_gateway=communication_gateway,
                )
                service = TerminalService(
                    repository=repository,
                    process_manager=process_manager,
                    scope_resolver=scope_resolver,
                    communication_gateway=communication_gateway,
                    config_accessor=cls._read_config if sqlite_engine is not None else lambda: config,
                    on_workspace_mutated=on_workspace_mutated,
                    on_terminal_deleted=on_terminal_deleted,
                )
                cls._gateway = TerminalGatewayImpl(service)
                cls._config_signature = config
                cls._agent_runtime_gateway = agent_runtime_gateway
                cls._sqlite_engine = sqlite_engine
            return cls._gateway

    @classmethod
    def reset(cls) -> None:
        with cls._lock:
            gateway = cls._gateway
            cls._gateway = None
            cls._config_signature = None
            cls._agent_runtime_gateway = None
            cls._sqlite_engine = None
            if gateway is not None:
                service = getattr(gateway, "_service", None)
                repo = getattr(service, "_repo", None) if service is not None else None
                close_fn = getattr(repo, "close", None)
                if callable(close_fn):
                    close_fn()

    @staticmethod
    def _read_config() -> TerminalConfig:
        try:
            from agent_runtime.config import ConfigRegistry

            return ConfigRegistry.instance().terminal
        except RuntimeError:
            return TerminalConfig()

    @staticmethod
    def _build_data_dir_accessor(config: TerminalConfig):
        try:
            from agent_runtime.config import ConfigRegistry

            ConfigRegistry.instance()
        except RuntimeError:
            return lambda: config.data_dir
        return lambda: ConfigRegistry.instance().terminal.data_dir
