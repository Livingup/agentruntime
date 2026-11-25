"""Unified error hierarchy for the LocalFileIO SDK."""
from __future__ import annotations


class FileIoError(RuntimeError):
    """Base error for all LocalFileIO SDK failures."""


class FileIoClosedError(FileIoError):
    """Raised when an operation is attempted on a closed SDK service or channel."""


class NotRegularFileError(FileIoError):
    """A scan requires a seekable regular file, not a directory, pipe or device."""

    def __init__(self, path: str) -> None:
        self.path = path
        super().__init__(f"Not a regular file: {path}")


class PathPolicyViolationError(ValueError, FileIoError):
    """Raised when a target path violates the configured PathPolicy."""

    def __init__(self, path: str, reason: str) -> None:
        self.path = path
        self.reason = reason
        super().__init__(f"Path policy violation for '{path}': {reason}")


class ConcurrencyConflictError(FileIoError):
    """Raised when an optimistic CAS precondition (sha256 / mtime_ns) fails."""

    def __init__(
        self,
        path: str,
        *,
        expected_sha256: str | None = None,
        actual_sha256: str | None = None,
        expected_mtime_ns: int | None = None,
        actual_mtime_ns: int | None = None,
        message: str | None = None,
    ) -> None:
        self.path = path
        self.expected_sha256 = expected_sha256
        self.actual_sha256 = actual_sha256
        self.expected_mtime_ns = expected_mtime_ns
        self.actual_mtime_ns = actual_mtime_ns
        detail = message or (
            f"Concurrency conflict for '{path}': "
            f"expected_sha256={expected_sha256}, actual_sha256={actual_sha256}, "
            f"expected_mtime_ns={expected_mtime_ns}, actual_mtime_ns={actual_mtime_ns}"
        )
        super().__init__(detail)


class BackpressureRejectedError(FileIoError):
    """Raised when bounded queues reject new work under backpressure."""

    def __init__(
        self,
        channel_id: str,
        *,
        policy: str,
        pending_buffers: int,
        max_pending_buffers: int,
        message: str | None = None,
    ) -> None:
        self.channel_id = channel_id
        self.policy = policy
        self.pending_buffers = pending_buffers
        self.max_pending_buffers = max_pending_buffers
        super().__init__(
            message
            or f"Backpressure rejected for '{channel_id}' (policy={policy}, pending={pending_buffers}/{max_pending_buffers})"
        )


class BackpressureTimeoutError(TimeoutError, FileIoError):
    """Raised when waiting for queue admission exceeds the configured deadline."""

    def __init__(self, channel_id: str, timeout_ms: int) -> None:
        self.channel_id = channel_id
        self.timeout_ms = timeout_ms
        super().__init__(f"Backpressure wait timed out for '{channel_id}' after {timeout_ms}ms")


class PathLockTimeoutError(TimeoutError, FileIoError):
    """Raised when acquiring canonical path locks exceeds the configured budget."""

    def __init__(self, paths: tuple[str, ...], timeout_ms: int) -> None:
        self.paths = paths
        self.timeout_ms = timeout_ms
        super().__init__(f"Path lock acquisition timed out after {timeout_ms}ms for {paths}")


class PlatformSharingViolationError(FileIoError):
    """Raised when platform file sharing locks (e.g. Windows ERROR_SHARING_VIOLATION) persist after retries."""

    def __init__(self, path: str, *, attempts: int, last_os_error: OSError) -> None:
        self.path = path
        self.attempts = attempts
        self.last_os_error = last_os_error
        super().__init__(
            f"Platform sharing violation on '{path}' after {attempts} attempt(s): {last_os_error}"
        )


class DiskSpaceInsufficientError(FileIoError):
    """Raised when free disk space drops below the configured safety threshold."""

    def __init__(self, path: str, *, required_bytes: int, available_bytes: int) -> None:
        self.path = path
        self.required_bytes = required_bytes
        self.available_bytes = available_bytes
        super().__init__(
            f"Insufficient disk space for '{path}': required>={required_bytes} bytes, available={available_bytes} bytes"
        )
