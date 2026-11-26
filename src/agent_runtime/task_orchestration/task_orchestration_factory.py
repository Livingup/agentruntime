"""Composition root. Constructing services never resolves configuration or opens SQLite."""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from agent_runtime.agent.north_gateway.agent_runtime_contracts import AgentRuntimeGateway
from agent_runtime.sqlite_engine import SqliteEngineService

from .infrastructure.sqlite_task_orchestration_repository import SqliteTaskOrchestrationRepository
from .task_orchestration_service import TaskOrchestrationService


def _data_dir() -> str:
    from agent_runtime.config import ConfigRegistry
    return ConfigRegistry.instance().agent_runtime.data_dir


class TaskOrchestrationFactory:
    @staticmethod
    def create(*, sqlite_engine: SqliteEngineService | None = None, runtime_gateway: AgentRuntimeGateway | None = None,
               data_dir_accessor: Callable[[], str | Path] = _data_dir) -> TaskOrchestrationService:
        repository = SqliteTaskOrchestrationRepository(data_dir_accessor, sqlite_engine=sqlite_engine)
        return TaskOrchestrationService(repository, runtime_gateway)
