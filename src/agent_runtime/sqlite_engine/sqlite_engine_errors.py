"""Structured error hierarchy for LocalSqliteEngine SDK."""
from __future__ import annotations


class SqliteEngineError(RuntimeError):
    """Base error for all LocalSqliteEngine SDK failures."""

    code: str = "sqlite_engine_error"

    def __init__(self, message: str, *, code: str = "sqlite_engine_error") -> None:
        self.code = code
        super().__init__(message)


class SqliteEngineClosedError(SqliteEngineError):
    """Raised when an operation targets a closed engine or database handle."""

    def __init__(self, message: str = "SqliteEngine is closed.") -> None:
        super().__init__(message, code="sqlite_engine_closed")


class DatabaseAlreadyRegisteredError(ValueError, SqliteEngineError):
    """Raised when registering a db_id that is already present."""

    def __init__(self, db_id: str) -> None:
        self.db_id = db_id
        self.code = "db_already_registered"
        super().__init__(f"Database '{db_id}' is already registered.")


class DatabaseNotRegisteredError(KeyError, SqliteEngineError):
    """Raised when looking up an unknown db_id."""

    def __init__(self, db_id: str) -> None:
        self.db_id = db_id
        self.code = "db_not_registered"
        super().__init__(f"Database '{db_id}' is not registered.")


class SqliteBusyTimeoutError(TimeoutError, SqliteEngineError):
    """Raised when SQLite lock acquisition exceeds busy_timeout."""

    def __init__(self, db_id: str, message: str) -> None:
        self.db_id = db_id
        self.code = "sqlite_busy_timeout"
        super().__init__(f"SQLite busy timeout on '{db_id}': {message}")


class SqliteBackpressureRejectedError(SqliteEngineError):
    """Raised when a bounded write or pool queue rejects new work under backpressure."""

    def __init__(
        self,
        target_id: str,
        *,
        policy: str,
        pending: int,
        max_pending: int,
        message: str | None = None,
    ) -> None:
        self.target_id = target_id
        self.policy = policy
        self.pending = pending
        self.max_pending = max_pending
        super().__init__(
            message
            or f"SQLite backpressure rejected for '{target_id}' (policy={policy}, pending={pending}/{max_pending})",
            code="sqlite_backpressure_rejected",
        )


class SqliteBackpressureTimeoutError(TimeoutError, SqliteEngineError):
    """Raised when waiting for queue admission or path/db lock exceeds the configured deadline."""

    def __init__(self, target_id: str, timeout_ms: int) -> None:
        self.target_id = target_id
        self.timeout_ms = timeout_ms
        self.code = "sqlite_backpressure_timeout"
        super().__init__(f"SQLite backpressure wait timed out for '{target_id}' after {timeout_ms}ms")


class SqliteReadOnlyViolationError(SqliteEngineError):
    """Raised when write SQL is executed on a query_only read connection."""

    def __init__(self, db_id: str, detail: str) -> None:
        self.db_id = db_id
        self.detail = detail
        super().__init__(
            f"Read-only violation on '{db_id}': {detail}",
            code="sqlite_readonly_violation",
        )


class SqliteSealedFileError(SqliteEngineError):
    """A path cannot be treated as a standalone, immutable SQLite file."""

    def __init__(self, db_id: str, reason: str, detail: str) -> None:
        self.db_id = db_id
        self.reason = reason
        super().__init__(f"Unsafe sealed database '{db_id}': {detail}", code="sqlite_sealed_file")


class SqliteMaintenanceBlockedError(SqliteEngineError):
    """Raised when maintenance / checkpoint cannot proceed due to lock contention."""

    def __init__(self, db_id: str, detail: str) -> None:
        self.db_id = db_id
        self.detail = detail
        super().__init__(
            f"SQLite maintenance blocked on '{db_id}': {detail}",
            code="sqlite_maintenance_blocked",
        )


class SqliteSchemaInitError(SqliteEngineError):
    """Raised when database schema initialization fails."""

    def __init__(self, db_id: str, cause: BaseException) -> None:
        self.db_id = db_id
        self.cause = cause
        super().__init__(
            f"SQLite schema initialization failed for '{db_id}': {cause}",
            code="sqlite_schema_init_error",
        )


class SqliteQueryInterruptedError(TimeoutError, SqliteEngineError):
    """Raised when an in-flight read query is interrupted via conn.interrupt() due to timeout or cancellation."""

    def __init__(self, db_id: str, detail: str = "query interrupted") -> None:
        self.db_id = db_id
        self.detail = detail
        self.code = "sqlite_query_interrupted"
        super().__init__(f"SQLite query interrupted on '{db_id}': {detail}")
