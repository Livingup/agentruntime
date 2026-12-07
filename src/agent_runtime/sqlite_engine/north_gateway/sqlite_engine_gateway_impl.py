"""Thin northbound gateway delegating strictly to SqliteEngineService."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from agent_runtime.sqlite_engine.north_gateway.sqlite_engine_contracts import (
    DatabaseContract,
    SealedReaderContract,
    SqliteTelemetryGatewayContract,
)
from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile
from agent_runtime.sqlite_engine.sqlite_engine_models import WalStatusSnapshot
from agent_runtime.sqlite_engine.sqlite_engine_service import SqliteEngineService


class SqliteEngineGatewayImpl:
    """Thin gateway adapter exposing SqliteEngineService via stable contracts."""

    def __init__(self, service: SqliteEngineService) -> None:
        self._service = service

    @property
    def telemetry(self) -> SqliteTelemetryGatewayContract:
        return self._service.telemetry

    def register_database(self, profile: DatabaseProfile) -> DatabaseContract:
        return self._service.register_database(profile)

    async def register_sealed_reader(self, db_id: str, path: Path | str) -> SealedReaderContract:
        return await self._service.register_sealed_reader(db_id, path)

    def register_sealed_reader_sync(self, db_id: str, path: Path | str) -> SealedReaderContract:
        return self._service.register_sealed_reader_sync(db_id, path)

    def get_database(self, db_id: str) -> DatabaseContract:
        return self._service.get_database(db_id)

    def find_database_by_path(self, path: Path | str) -> DatabaseContract | None:
        return self._service.find_database_by_path(path)

    def list_databases(self) -> tuple[str, ...]:
        return self._service.list_databases()

    async def checkpoint_now(self, db_id: str, *, mode: str = "PASSIVE") -> WalStatusSnapshot:
        return await self._service.checkpoint_now(db_id, mode=mode)

    async def aclose(self) -> None:
        await self._service.aclose()

    async def __aenter__(self) -> SqliteEngineGatewayImpl:
        self._service.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()
