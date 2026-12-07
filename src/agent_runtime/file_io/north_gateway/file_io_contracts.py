"""Stable northbound contracts exposed by LocalFileIO SDK to external callers."""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from typing import IO, Any, Protocol, TypeVar, runtime_checkable

from agent_runtime.file_io.file_io_config import AppendChannelConfig
from agent_runtime.file_io.file_io_models import (
    AppendAck,
    AppendChannelMetricsSnapshot,
    AppendReceipt,
    AtomicWriteOptions,
    CallContext,
    CopyResult,
    DeleteResult,
    DirEntryInfo,
    Durability,
    FileIoMetricsSnapshot,
    FileStat,
    FileUpdatePlan,
    InFlightOperationSnapshot,
    ReadResult,
    SlowIoRecord,
    TelemetryObserver,
    VersionedDeleteOptions,
    VersionedMoveOptions,
    VersionedMoveResult,
    WriteResult,
)


_T = TypeVar("_T")


@runtime_checkable
class AppendChannelContract(Protocol):
    @property
    def channel_id(self) -> str: ...

    @property
    def path(self) -> Path: ...

    def metrics_snapshot(self) -> AppendChannelMetricsSnapshot: ...

    def try_append(
        self,
        payload: bytes | Callable[[], bytes],
        *,
        ctx: CallContext | None = None,
    ) -> AppendAck: ...

    async def append(
        self,
        payload: bytes | Callable[[], bytes],
        *,
        durability_override: Durability | None = None,
        ctx: CallContext | None = None,
    ) -> AppendReceipt: ...

    async def flush(self) -> None: ...

    def flush_sync(self, *, sync: bool = True, timeout_seconds: float = 5.0) -> bool: ...

    def close_sync(self) -> None: ...

    async def aclose(self) -> None: ...


@runtime_checkable
class TelemetryGatewayContract(Protocol):
    def snapshot(self) -> FileIoMetricsSnapshot: ...

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightOperationSnapshot]: ...

    def recent_slow_operations(self, limit: int = 50) -> list[SlowIoRecord]: ...

    def register_observer(self, observer: TelemetryObserver) -> None: ...

    def unregister_observer(self, observer: TelemetryObserver) -> None: ...

    def prometheus_metrics(self) -> str: ...


@runtime_checkable
class FileIoGateway(Protocol):
    """Unified pure-async LocalFileIO SDK gateway contract."""

    @property
    def telemetry(self) -> TelemetryGatewayContract: ...

    async def open_append_channel(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelContract: ...

    def open_append_channel_sync(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelContract: ...

    async def close_append_channel(self, channel_id: str) -> None: ...

    def close_append_channel_sync(self, channel_id: str) -> None: ...

    async def stat(self, path: str | Path, *, ctx: CallContext | None = None) -> FileStat: ...

    async def read_bounded(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes: ...

    async def read_decoded(self, path: str | Path, decode: Callable[[bytes], _T], *, ctx: CallContext | None = None) -> _T: ...

    async def probe_path(
        self, path: str | Path, probe: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T: ...

    async def inspect_move_targets(
        self, src: str | Path, dst: str | Path, inspect: Callable[[Path, Path], _T], *,
        relative_to: str | Path | None = None, ctx: CallContext | None = None,
    ) -> _T: ...

    async def move_versioned(
        self, src: str | Path, dst: str | Path, options: VersionedMoveOptions, *, ctx: CallContext | None = None,
    ) -> VersionedMoveResult: ...

    async def inspect_write_target(
        self, path: str | Path, inspect: Callable[[Path], _T], *,
        relative_to: str | Path | None = None, for_delete: bool = False, ctx: CallContext | None = None,
    ) -> _T: ...

    async def read(
        self,
        path: str | Path,
        *,
        offset: int = 0,
        length: int | None = None,
        use_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> ReadResult: ...

    async def atomic_write(
        self,
        path: str | Path,
        data: bytes | bytearray | memoryview,
        *,
        expected_sha256: str | None = None,
        expected_mtime_ns: int | None = None,
        durability: Durability = Durability.STRICT_ATOMIC,
        create_parents: bool = True,
        options: AtomicWriteOptions | None = None,
        ctx: CallContext | None = None,
    ) -> WriteResult: ...

    async def append_bytes(
        self,
        path: str | Path,
        data: bytes | bytearray | memoryview,
        *,
        durability: Durability = Durability.BUFFERED,
        create_parents: bool = True,
        compute_hash: bool = True,
        ctx: CallContext | None = None,
    ) -> WriteResult: ...

    async def atomic_move(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        overwrite: bool = False,
        create_parents: bool = True,
        compute_hash: bool = True,
        ctx: CallContext | None = None,
    ) -> WriteResult: ...

    async def atomic_update_bytes(
        self, path: str | Path, transform: Callable[[bytes | None], FileUpdatePlan[_T]], *,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T: ...

    async def atomic_update(
        self, path: str | Path, transform: Callable[[Path, IO[bytes]], FileUpdatePlan[_T]], *,
        validate_target: Callable[[Path], None] | None = None, bounded_transform: bool = False,
        on_missing: Callable[[Path], FileUpdatePlan[_T]] | None = None, replace_entry: bool = False,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T: ...

    async def atomic_delete(
        self,
        path: str | Path,
        *,
        expected_sha256: str | None = None,
        options: VersionedDeleteOptions | None = None,
        ctx: CallContext | None = None,
    ) -> DeleteResult: ...

    async def remove_empty_dir(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> bool: ...

    async def scan_path(
        self, path: str | Path, consume: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T: ...

    async def scan_file(
        self, path: str | Path, consume: Callable[[Path, IO[bytes]], _T], *, ctx: CallContext | None = None,
    ) -> _T: ...

    def iter_dir(
        self,
        root: str | Path,
        *,
        predicate: Callable[[DirEntryInfo], bool] | None = None,
        prune_dir_names: frozenset[str] = frozenset(),
        max_depth: int | None = None,
        batch_size: int = 256,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[list[DirEntryInfo]]: ...

    def stream_read(
        self,
        path: str | Path,
        *,
        chunk_size: int = 256 * 1024,
        dont_need_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[memoryview]: ...

    def open_readonly_mmap(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> AbstractAsyncContextManager[Any]: ...

    async def fast_copy(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        prefer_cow_clone: bool = True,
        create_parents: bool = True,
        ctx: CallContext | None = None,
    ) -> CopyResult: ...

    async def send_to_socket(
        self,
        path: str | Path,
        sock: Any,
        *,
        offset: int = 0,
        length: int | None = None,
        ctx: CallContext | None = None,
    ) -> int: ...

    def snapshot_epoch(self) -> int | None: ...

    async def wait_visible(self, epoch: int, *, timeout_ms: int | None = None) -> None: ...

    async def aclose(self) -> None: ...
