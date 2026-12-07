"""Stable northbound contracts exposed by LocalSqliteEngine SDK to external callers."""
from __future__ import annotations

import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol, TypeVar, runtime_checkable

from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    CallContext,
    DatabaseMetricsSnapshot,
    InFlightSqlSnapshot,
    QueryResult,
    ReadLane,
    SlowSqlRecord,
    SqliteEngineMetricsSnapshot,
    SqliteTelemetryObserver,
    WalAlertRecord,
    WalStatusSnapshot,
    WriteEnqueueAck,
    WriteReceipt,
)

_T = TypeVar("_T")


@runtime_checkable
class DatabaseContract(Protocol):
    @property
    def db_id(self) -> str: ...

    @property
    def profile(self) -> DatabaseProfile: ...

    async def ensure_initialized(self) -> None: ...

    async def execute_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> WriteReceipt: ...

    async def write_transaction(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        ctx: CallContext | None = None,
        deadline_ms: int | None = None,
    ) -> tuple[_T, WriteReceipt]: ...

    async def enqueue_write(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        ctx: CallContext | None = None,
    ) -> WriteEnqueueAck: ...

    async def flush(self, *, timeout_ms: int | None = None) -> int: ...

    async def wait_visible(self, target_epoch: int, *, timeout_ms: int | None = None) -> None: ...

    async def query_all(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult: ...

    async def query_one(
        self,
        sql: str,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        min_write_epoch: int | None = None,
        singleflight_key: str | None = None,
        deadline_ms: int | None = None,
        ctx: CallContext | None = None,
    ) -> QueryResult: ...

    async def checkpoint_now(self, *, mode: str = "PASSIVE") -> WalStatusSnapshot: ...

    def metrics_snapshot(self) -> DatabaseMetricsSnapshot: ...


@runtime_checkable
class SealedReaderContract(Protocol):
    @property
    def db_id(self) -> str: ...

    async def query_all(
        self, sql: str, params: tuple[Any, ...] | list[Any] | dict[str, Any] = (), *,
        lane: ReadLane = ReadLane.FAST, deadline_ms: int | None = None, ctx: CallContext | None = None,
    ) -> QueryResult: ...

    async def query_one(
        self, sql: str, params: tuple[Any, ...] | list[Any] | dict[str, Any] = (), *,
        lane: ReadLane = ReadLane.FAST, deadline_ms: int | None = None, ctx: CallContext | None = None,
    ) -> QueryResult: ...

    async def aclose(self) -> bool: ...

    def close_sync(self) -> bool: ...


@runtime_checkable
class SqliteTelemetryGatewayContract(Protocol):
    def snapshot(self) -> SqliteEngineMetricsSnapshot: ...

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightSqlSnapshot]: ...

    def recent_slow_operations(self, limit: int = 50) -> list[SlowSqlRecord]: ...

    def recent_wal_alerts(self, limit: int = 20) -> list[WalAlertRecord]: ...

    def register_observer(self, observer: SqliteTelemetryObserver) -> None: ...

    def unregister_observer(self, observer: SqliteTelemetryObserver) -> None: ...

    def prometheus_metrics(self) -> str: ...


@runtime_checkable
class SqliteEngineGateway(Protocol):
    """Unified pure-async LocalSqliteEngine SDK gateway contract."""

    @property
    def telemetry(self) -> SqliteTelemetryGatewayContract: ...

    def register_database(self, profile: DatabaseProfile) -> DatabaseContract: ...

    async def register_sealed_reader(self, db_id: str, path: Path | str) -> SealedReaderContract: ...

    def register_sealed_reader_sync(self, db_id: str, path: Path | str) -> SealedReaderContract: ...

    def get_database(self, db_id: str) -> DatabaseContract: ...

    def find_database_by_path(self, path: Path | str) -> DatabaseContract | None: ...

    def list_databases(self) -> tuple[str, ...]: ...

    async def checkpoint_now(self, db_id: str, *, mode: str = "PASSIVE") -> WalStatusSnapshot: ...

    async def aclose(self) -> None: ...
