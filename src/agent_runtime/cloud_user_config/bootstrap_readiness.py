"""Read the host's activation decision or diagnostic view from one committed SQLite snapshot."""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeVar

from agent_runtime.cloud_user_config.bootstrap_settings import (
    BOOTSTRAP_SETTINGS_COLUMNS,
    CloudUserConfigBootstrapSettings,
)
from agent_runtime.cloud_user_config.config import CloudUserConfigDatabaseConfig
from agent_runtime.cloud_user_config.local_state import (
    BootstrapDatabaseBinding,
    CloudUserConfigBootstrapState,
    CloudUserConfigLocalReadiness,
    CloudUserConfigLocalSnapshot,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.sqlite_engine import CallContext, ReadLane, SqliteEngineService

logger = logging.getLogger(__name__)

_Result = TypeVar('_Result')
_CREDENTIAL_COLUMNS = ', '.join('credentials.' + name.strip() for name in BOOTSTRAP_SETTINGS_COLUMNS.split(','))
_COLUMNS = f"""SELECT state.object_storage_decision, state.completed_at, state.updated_at,
       snap.config_key_json, snap.revision, snap.items_json, snap.updated_at, {_CREDENTIAL_COLUMNS}"""

# Activation can reject incomplete state in SQL. Diagnostics must retain partially saved rows.
_READ_DECISION = _COLUMNS + """
FROM cloud_user_config_bootstrap_settings AS credentials
JOIN cloud_user_config_bootstrap_state AS state ON state.id = 1
JOIN cloud_user_config_shared_snapshot AS snap ON snap.id = 1
WHERE credentials.id = 1 AND state.completed_at IS NOT NULL AND state.completed_at <> ''"""
_READ_DIAGNOSTICS = _COLUMNS + """
FROM (SELECT 1 AS id) AS singleton
LEFT JOIN cloud_user_config_bootstrap_settings AS credentials ON credentials.id = singleton.id
LEFT JOIN cloud_user_config_bootstrap_state AS state ON state.id = singleton.id
LEFT JOIN cloud_user_config_shared_snapshot AS snap ON snap.id = credentials.id"""


@dataclass(frozen=True, slots=True, repr=False)
class BootstrapDiagnosticView:
    """Request-local records; only the caller's redacted projection leaves the decoding worker."""

    db_path: str
    settings: CloudUserConfigBootstrapSettings | None
    readiness: CloudUserConfigLocalReadiness
    snapshot: CloudUserConfigLocalSnapshot | None


def _diagnostic_view(row: tuple, db_path: str) -> BootstrapDiagnosticView:
    try:
        # enabled is NOT NULL. A disabled saved row is distinct from a missing singleton.
        settings = CloudUserConfigBootstrapSettings.from_row(row[7:]) if row[7] is not None else None
    except (ValueError, TypeError, OverflowError, RecursionError):
        raise ValueError('本机数据库连接记录格式无效。') from None
    saved = bool(settings and settings.configured)
    state = CloudUserConfigBootstrapState.from_row(row[:3])
    snapshot = None
    error = None
    if saved and settings is not None and row[3] is not None:
        key = (settings.host, settings.port, settings.database, settings.username, settings.sslmode)
        try:
            snapshot = CloudUserConfigLocalSnapshot.from_row(row[3:7], expected_config_key=key)
        except (ValueError, TypeError, OverflowError, RecursionError) as exc:
            # Legacy status fails closed on invalid snapshot data. Do not echo a value from the DB.
            logger.warning('Invalid bootstrap snapshot: %s', type(exc).__name__)
            state = CloudUserConfigBootstrapState.from_row((None, None, None))
            error = '本机共享配置快照格式无效。'
    readiness = CloudUserConfigLocalReadiness.evaluate(saved, state, snapshot, error_message=error)
    return BootstrapDiagnosticView(db_path, settings, readiness, snapshot)


def _decode(row: tuple, base: CloudUserConfigDatabaseConfig) -> CloudUserConfigDatabaseConfig | None:
    try:
        state = CloudUserConfigBootstrapState.from_row(row[:3])
        if not state.object_storage_configured_or_skipped or not state.completed_at:
            return None
        settings = CloudUserConfigBootstrapSettings.from_row(row[7:])
        if not settings.configured:
            return None
        key = (settings.host, settings.port, settings.database, settings.username, settings.sslmode)
        snapshot = CloudUserConfigLocalSnapshot.from_row(row[3:7], expected_config_key=key)
        return settings.to_database_config(base) if snapshot is not None else None
    except (ValueError, TypeError, OverflowError, RecursionError) as exc:
        # Conversion errors can quote the stored value. Never forward it to API or task diagnostics.
        logger.warning("Bootstrap readiness data is invalid: %s", type(exc).__name__)
        return None


class BootstrapReadinessReader:
    """App-scoped, borrows the engine. Neither caches readiness nor opens PostgreSQL."""

    def __init__(self, engine: SqliteEngineService) -> None:
        self._database = BootstrapDatabaseBinding(engine)

    async def read_diagnostics(
        self, directory: str, project: Callable[[BootstrapDiagnosticView], _Result],
    ) -> _Result:
        db = await self._database.get(directory)
        result = await db.query_one(
            _READ_DIAGNOSTICS, lane=ReadLane.HEAVY, ctx=CallContext('runtime_bootstrap', 'bootstrap.diagnostics'),
        )
        # The seed in the LEFT JOIN always provides one row, even on first use.
        row, = result.rows
        return await monitored_to_thread(
            lambda: project(_diagnostic_view(row, str(db.profile.resolved_path))), caller='runtime_bootstrap',
            operation='bootstrap.project_diagnostics', pool=BlockingPool.CPU_RENDER,
        )

    async def read_config(self, base: CloudUserConfigDatabaseConfig) -> CloudUserConfigDatabaseConfig | None:
        db = await self._database.get(base.bootstrap_data_dir)
        result = await db.query_one(
            _READ_DECISION, lane=ReadLane.HEAVY, ctx=CallContext("runtime_bootstrap", "bootstrap.readiness"),
        )
        if not result.rows:
            return None
        # One row can contain the entire shared settings snapshot. Decode it off the ASGI loop.
        return await monitored_to_thread(
            lambda: _decode(result.rows[0], base), caller="runtime_bootstrap",
            operation="bootstrap.decode_snapshot", pool=BlockingPool.CPU_RENDER,
        )
