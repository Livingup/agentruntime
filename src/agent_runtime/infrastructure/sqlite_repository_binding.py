"""Per-repository lazy binding to an explicitly supplied SQLite engine."""
from __future__ import annotations

import asyncio
import hashlib
import os
import sqlite3
import threading
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, TypeVar

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    QueryResult,
    ReadLane,
    SqliteEngineClosedError,
    SqliteEngineService,
    WriteReceipt,
)

_T = TypeVar("_T")


class LazyDatabaseBinding:
    """Bind at first real operation, on the engine's application loop.

    The path accessor and DatabaseProfile's filesystem resolution run on a worker once
    per binding. Registration itself is in-memory, on the loop, with no await between
    lookup and register. Reconstructing a repository for a new configuration must not
    create a second writer for the same physical file or accidentally reuse the old DB.
    This object never initializes a DB, closes the engine, or acquires a maintenance lease.
    """

    def __init__(
        self, engine: SqliteEngineService, *, name: str, path: Callable[[], str | Path],
        tier: DatabaseTier, schema: Callable[[sqlite3.Connection], None], foreign_keys: bool = True,
    ) -> None:
        self._engine = engine
        self._name = name
        self._path = path
        self._tier = tier
        self._schema = schema
        self._foreign_keys = foreign_keys
        self._lock = asyncio.Lock()
        self._handle: DatabaseHandle | None = None

    async def get(self) -> DatabaseHandle:
        if self._handle is not None:
            return self._handle
        async with self._lock:
            if self._handle is not None:
                return self._handle
            profile = await monitored_to_thread(
                self._make_profile, caller=self._name, operation='sqlite.resolve_profile',
                pool=BlockingPool.DB_CORE,
            )
            if profile.db_id in self._engine.list_databases():
                existing = self._engine.get_profile(profile.db_id)
                if existing.resolved_path != profile.resolved_path:
                    # Secondary keys are stable across factory rebuilds, not random UUIDs.
                    key = hashlib.sha256(os.fsencode(os.path.normcase(str(profile.resolved_path)))).hexdigest()[:16]
                    profile = await monitored_to_thread(
                        replace, profile, db_id=f'{self._name}:{key}', caller=self._name,
                        operation='sqlite.resolve_profile', pool=BlockingPool.DB_CORE,
                    )
            if profile.db_id in self._engine.list_databases():
                existing = self._engine.get_profile(profile.db_id)
                if (existing.resolved_path != profile.resolved_path or existing.tier != profile.tier
                        or existing.foreign_keys != profile.foreign_keys
                        or existing.schema_initializer != profile.schema_initializer):
                    raise ValueError(f'Incompatible database registration: {profile.db_id}')
                self._handle = self._engine.get_database(profile.db_id)
            else:
                self._handle = self._engine.register_database(profile)
            return self._handle

    def _make_profile(self) -> DatabaseProfile:
        return DatabaseProfile(db_id=self._name, path=self._path(), tier=self._tier,
                               schema_initializer=self._schema, foreign_keys=self._foreign_keys)


class ColdDatabaseSyncBridge:
    """Thread-safe synchronous facade over a borrowed SqliteEngineService COLD handle.

    Resolves DatabaseProfile strictly on the calling worker thread (never hopping onto
    BlockingPool.DB_CORE) so callers already inside DB_CORE or other pools cannot
    deadlock against executor capacity, then dispatches DualReadPool / ColdWritePool
    work via SqliteEngineService.run_on_loop_sync().
    """

    def __init__(
        self,
        engine: SqliteEngineService,
        *,
        name: str,
        schema: Callable[[sqlite3.Connection], None],
        foreign_keys: bool = True,
        tier: DatabaseTier = DatabaseTier.COLD,
    ) -> None:
        self._engine = engine
        self._name = name
        self._schema = schema
        self._foreign_keys = foreign_keys
        self._tier = tier
        self._lock = threading.Lock()
        self._profile_cache: dict[str, tuple[DatabaseProfile, DatabaseProfile]] = {}

    def is_available(self) -> bool:
        if self._engine.is_closed:
            raise SqliteEngineClosedError("SqliteEngineService is closed.")
        return self._engine.has_running_loop

    def _prepare_profiles(self, path: str | Path) -> tuple[DatabaseProfile, DatabaseProfile]:
        raw_key = os.fspath(path)
        with self._lock:
            cached = self._profile_cache.get(raw_key)
            if cached is not None:
                return cached
        primary = DatabaseProfile(
            db_id=self._name,
            path=path,
            tier=self._tier,
            schema_initializer=self._schema,
            foreign_keys=self._foreign_keys,
        )
        digest = hashlib.sha256(os.fsencode(os.path.normcase(str(primary.resolved_path)))).hexdigest()[:16]
        secondary = DatabaseProfile(
            db_id=f"{self._name}:{digest}",
            path=primary.resolved_path,
            tier=self._tier,
            schema_initializer=self._schema,
            foreign_keys=self._foreign_keys,
        )
        pair = (primary, secondary)
        with self._lock:
            return self._profile_cache.setdefault(raw_key, pair)

    def _bind_on_loop(self, primary: DatabaseProfile, secondary: DatabaseProfile) -> DatabaseHandle:
        registered = self._engine.list_databases()
        profile = primary
        if primary.db_id in registered:
            existing = self._engine.get_profile(primary.db_id)
            if existing.resolved_path != primary.resolved_path:
                profile = secondary
                registered = self._engine.list_databases()
        if profile.db_id in registered:
            existing = self._engine.get_profile(profile.db_id)
            if (
                existing.resolved_path != profile.resolved_path
                or existing.tier != profile.tier
                or existing.foreign_keys != profile.foreign_keys
                or existing.schema_initializer != profile.schema_initializer
            ):
                raise ValueError(f"Incompatible database registration: {profile.db_id}")
            return self._engine.get_database(profile.db_id)
        return self._engine.register_database(profile)

    def _context(self, operation: str, caller_id: str | None) -> CallContext:
        return CallContext(caller_id=caller_id or self._name, operation_name=operation)

    def query_one(
        self,
        path: str | Path,
        sql: str,
        params: tuple[Any, ...] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        operation: str,
        caller_id: str | None = None,
        timeout_seconds: float | None = 30.0,
    ) -> QueryResult:
        primary, secondary = self._prepare_profiles(path)
        ctx = self._context(operation, caller_id)

        async def _run() -> QueryResult:
            db = self._bind_on_loop(primary, secondary)
            return await db.query_one(sql, params, lane=lane, ctx=ctx)

        return self._engine.run_on_loop_sync(_run, timeout_seconds=timeout_seconds)

    def query_all(
        self,
        path: str | Path,
        sql: str,
        params: tuple[Any, ...] = (),
        *,
        lane: ReadLane = ReadLane.FAST,
        operation: str,
        caller_id: str | None = None,
        timeout_seconds: float | None = 30.0,
    ) -> QueryResult:
        primary, secondary = self._prepare_profiles(path)
        ctx = self._context(operation, caller_id)

        async def _run() -> QueryResult:
            db = self._bind_on_loop(primary, secondary)
            return await db.query_all(sql, params, lane=lane, ctx=ctx)

        return self._engine.run_on_loop_sync(_run, timeout_seconds=timeout_seconds)

    def query_many(
        self,
        path: str | Path,
        queries: Sequence[tuple[str, tuple[Any, ...]]],
        *,
        lane: ReadLane = ReadLane.FAST,
        operation: str,
        caller_id: str | None = None,
        timeout_seconds: float | None = 30.0,
    ) -> list[QueryResult]:
        primary, secondary = self._prepare_profiles(path)
        ctx = self._context(operation, caller_id)

        async def _run() -> list[QueryResult]:
            db = self._bind_on_loop(primary, secondary)
            await db.ensure_initialized()
            return list(await asyncio.gather(*(db.query_all(sql, params, lane=lane, ctx=ctx) for sql, params in queries)))

        return self._engine.run_on_loop_sync(_run, timeout_seconds=timeout_seconds)

    def execute_write(
        self,
        path: str | Path,
        sql: str,
        params: tuple[Any, ...] = (),
        *,
        operation: str,
        caller_id: str | None = None,
        timeout_seconds: float | None = 30.0,
    ) -> WriteReceipt:
        primary, secondary = self._prepare_profiles(path)
        ctx = self._context(operation, caller_id)

        async def _run() -> WriteReceipt:
            db = self._bind_on_loop(primary, secondary)
            return await db.execute_write(sql, params, ctx=ctx)

        return self._engine.run_on_loop_sync(_run, timeout_seconds=timeout_seconds)

    def write_transaction(
        self,
        path: str | Path,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        operation: str,
        caller_id: str | None = None,
        timeout_seconds: float | None = 30.0,
    ) -> tuple[_T, WriteReceipt]:
        primary, secondary = self._prepare_profiles(path)
        ctx = self._context(operation, caller_id)

        async def _run() -> tuple[_T, WriteReceipt]:
            db = self._bind_on_loop(primary, secondary)
            return await db.write_transaction(fn, ctx=ctx)

        return self._engine.run_on_loop_sync(_run, timeout_seconds=timeout_seconds)
