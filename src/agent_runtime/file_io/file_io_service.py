"""Domain facade orchestrating tri-track LocalFileIO engines and lifecycle."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
import threading
from typing import IO, Any, Protocol, TypeVar, runtime_checkable

from agent_runtime.file_io.file_io_config import AppendChannelConfig, FileIoConfig
from agent_runtime.file_io.file_io_errors import FileIoClosedError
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
    render_prometheus_metrics,
)
from agent_runtime.file_io.path_policy import PathPolicy, resolve_path

_T = TypeVar("_T")


@runtime_checkable
class AppendChannelPort(Protocol):
    @property
    def channel_id(self) -> str: ...

    @property
    def path(self) -> Path: ...

    @property
    def config(self) -> AppendChannelConfig: ...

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


class _DriverPort(Protocol):
    async def submit(self, pool: Any, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any: ...

    async def aclose(self) -> None: ...


class _PointStorePort(Protocol):
    async def stat(self, path: str | Path, *, ctx: CallContext | None = None) -> FileStat: ...

    async def read_small(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes | None: ...

    async def decode_small(self, path: str | Path, max_bytes: int, decode: Callable[[bytes], _T],
                           *, ctx: CallContext | None = None) -> tuple[_T] | None: ...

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


class _BulkScannerPort(Protocol):
    async def read_decoded(self, path: str | Path, decode: Callable[[bytes], _T], *, ctx: CallContext | None = None) -> _T: ...

    async def read_bounded(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes: ...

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

    def open_readonly_mmap(self, path: str | Path, *, ctx: CallContext | None = None) -> Any: ...


class _ZeroCopyOpsPort(Protocol):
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


class _VisibilityBarrierPort(Protocol):
    def snapshot_epoch(self) -> int | None: ...

    async def wait_visible(self, epoch: int, *, timeout_ms: int | None = None) -> None: ...


class _SingleflightPort(Protocol):
    async def aclose(self) -> None: ...


class _TelemetryPort(Protocol):
    def snapshot(self) -> FileIoMetricsSnapshot: ...

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightOperationSnapshot]: ...

    def recent_slow_operations(self, limit: int = 50) -> list[SlowIoRecord]: ...

    def register_observer(self, observer: TelemetryObserver) -> None: ...

    def unregister_observer(self, observer: TelemetryObserver) -> None: ...

    def start_push_loop(self) -> None: ...

    async def stop_push_loop(self) -> None: ...


class TelemetryFacade:
    """Public read-only & observer registration facade exposed via ``service.telemetry``."""

    def __init__(self, registry: _TelemetryPort) -> None:
        self._registry = registry

    def snapshot(self) -> FileIoMetricsSnapshot:
        return self._registry.snapshot()

    def list_stuck_operations(self, min_elapsed_ms: float = 1000.0) -> list[InFlightOperationSnapshot]:
        return self._registry.list_stuck_operations(min_elapsed_ms)

    def recent_slow_operations(self, limit: int = 50) -> list[SlowIoRecord]:
        return self._registry.recent_slow_operations(limit)

    def register_observer(self, observer: TelemetryObserver) -> None:
        self._registry.register_observer(observer)

    def unregister_observer(self, observer: TelemetryObserver) -> None:
        self._registry.unregister_observer(observer)

    def prometheus_metrics(self) -> str:
        return render_prometheus_metrics(self._registry.snapshot())


class FileIoService:
    """Business-agnostic async facade for LocalFileIO SDK."""

    def __init__(
        self,
        *,
        config: FileIoConfig,
        path_policy: PathPolicy,
        driver: _DriverPort,
        point_store: _PointStorePort,
        bulk_scanner: _BulkScannerPort,
        zerocopy_ops: _ZeroCopyOpsPort,
        visibility_barrier: _VisibilityBarrierPort,
        singleflight: _SingleflightPort,
        telemetry: _TelemetryPort,
        append_channel_factory: Callable[[Path, AppendChannelConfig], AppendChannelPort],
    ) -> None:
        self._config = config
        self._path_policy = path_policy
        self._driver = driver
        self._point_store = point_store
        self._bulk_scanner = bulk_scanner
        self._zerocopy_ops = zerocopy_ops
        self._visibility_barrier = visibility_barrier
        self._singleflight = singleflight
        self._telemetry = telemetry
        self._append_channel_factory = append_channel_factory
        self._telemetry_facade = TelemetryFacade(telemetry)
        self._append_channels: dict[str, AppendChannelPort] = {}
        self._channels_lock = threading.RLock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False

    @property
    def config(self) -> FileIoConfig:
        return self._config

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def has_running_loop(self) -> bool:
        loop = self._loop
        return not self._closed and loop is not None and not loop.is_closed() and loop.is_running()

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Bind the owning asyncio event loop used by synchronous worker bridges."""
        if not self._closed and not loop.is_closed():
            self._loop = loop

    def _capture_running_loop(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if not loop.is_closed():
            self._loop = loop

    def run_on_loop_sync(
        self,
        coro_factory: Callable[[], Awaitable[_T]],
        *,
        timeout_seconds: float | None = 30.0,
    ) -> _T:
        """Execute a FileIoService coroutine from a worker thread via the owning event loop."""
        self._ensure_open()
        loop = self._loop
        if loop is None or loop.is_closed() or not loop.is_running():
            raise RuntimeError("FileIoService event loop is not running.")
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            raise RuntimeError(
                "Cannot call run_on_loop_sync from the FileIoService event loop thread; "
                "await async methods instead."
            )
        future = asyncio.run_coroutine_threadsafe(coro_factory(), loop)
        return future.result(timeout=timeout_seconds)

    @property
    def telemetry(self) -> TelemetryFacade:
        return self._telemetry_facade

    def start(self) -> None:
        """Optionally start background telemetry push loop when an event loop is running."""
        if not self._closed:
            self._capture_running_loop()
            self._telemetry.start_push_loop()

    async def __aenter__(self) -> FileIoService:
        self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def _ensure_open(self) -> None:
        if self._closed:
            raise FileIoClosedError("FileIoService is closed.")

    def _prepare_append_channel_path(self, path: str | Path, config: AppendChannelConfig) -> Path:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "open_append_channel")
        if config.create_parents:
            resolved.parent.mkdir(parents=True, exist_ok=True)
        return resolved

    def _register_append_channel(self, resolved_path: Path, config: AppendChannelConfig) -> AppendChannelPort:
        with self._channels_lock:
            self._ensure_open()
            if config.channel_id and config.channel_id in self._append_channels:
                raise ValueError(f"AppendChannel '{config.channel_id}' is already open.")
            channel = self._append_channel_factory(resolved_path, config)
            self._append_channels[channel.channel_id] = channel
            return channel

    async def open_append_channel(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelPort:
        self._ensure_open()
        self._capture_running_loop()
        effective_cfg = config or AppendChannelConfig()

        res = await self._driver.submit("fast", self._prepare_append_channel_path, path, effective_cfg)
        resolved_path: Path = res.value
        return self._register_append_channel(resolved_path, effective_cfg)

    def open_append_channel_sync(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelPort:
        """Synchronously open and register an append channel (for sync adapters such as logging)."""
        self._ensure_open()
        effective_cfg = config or AppendChannelConfig()
        resolved_path = self._prepare_append_channel_path(path, effective_cfg)
        return self._register_append_channel(resolved_path, effective_cfg)

    def get_append_channel(self, channel_id: str) -> AppendChannelPort | None:
        with self._channels_lock:
            return self._append_channels.get(channel_id)

    def list_append_channels(self) -> tuple[str, ...]:
        with self._channels_lock:
            return tuple(self._append_channels.keys())

    async def close_append_channel(self, channel_id: str) -> None:
        with self._channels_lock:
            channel = self._append_channels.pop(channel_id, None)
        if channel is not None:
            await channel.aclose()

    def close_append_channel_sync(self, channel_id: str) -> None:
        """Synchronously close and unregister an open append channel."""
        with self._channels_lock:
            channel = self._append_channels.pop(channel_id, None)
        if channel is not None:
            channel.close_sync()

    async def stat(self, path: str | Path, *, ctx: CallContext | None = None) -> FileStat:
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.stat(path, ctx=ctx)

    async def read_bounded(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes:
        """Return one whole regular-file version within a byte ceiling, or raise EFBIG.

        A short attempt releases its worker before a large version is reopened on
        the scan pool; partial data is never concatenated across handles. Both use
        the read policy, not the caller's ability to scan directories.
        """
        self._ensure_open()
        self._capture_running_loop()
        if max_bytes < 0:
            raise ValueError('max_bytes must not be negative')
        small = await self._point_store.read_small(path, max_bytes, ctx=ctx)
        if small is not None:
            return small
        return await self._bulk_scanner.read_bounded(path, max_bytes, ctx=ctx)

    async def read_decoded(self, path: str | Path, decode: Callable[[bytes], _T], *, ctx: CallContext | None = None) -> _T:
        """Decode one whole version on a worker. The trusted decoder must be bounded on small inputs.

        This is intentionally not a size-limited API; callers handling arbitrary uploads
        should use read_bounded or stream them instead. No cache or path lease is needed.
        """
        self._ensure_open()
        self._capture_running_loop()
        small = await self._point_store.decode_small(path, 4096, decode, ctx=ctx)
        if small is not None:
            return small[0]
        return await self._bulk_scanner.read_decoded(path, decode, ctx=ctx)

    async def probe_path(
        self, path: str | Path, probe: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        """Run a bounded metadata-only callback with the same path policy as scan_path.

        Validate additional paths before use. Bound enumeration before materializing or
        sorting it. No content reads, subprocesses, lock waits, or nested SDK operations.
        Return a detached outcome and request full scans only after releasing this worker.
        """
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.probe_path(path, probe, ctx=ctx)

    async def inspect_move_targets(
        self, src: str | Path, dst: str | Path, inspect: Callable[[Path, Path], _T], *,
        relative_to: str | Path | None = None, ctx: CallContext | None = None,
    ) -> _T:
        """Authorize both move names before a bounded metadata callback; reserve neither."""
        self._ensure_open()
        return await self._point_store.inspect_move_targets(src, dst, inspect, relative_to=relative_to, ctx=ctx)

    async def move_versioned(
        self, src: str | Path, dst: str | Path, options: VersionedMoveOptions, *, ctx: CallContext | None = None,
    ) -> VersionedMoveResult:
        """Verify both names under ordered leases. Preview never creates directories or moves files."""
        self._ensure_open()
        return await self._point_store.move_versioned(src, dst, options, ctx=ctx)

    async def inspect_write_target(
        self, path: str | Path, inspect: Callable[[Path], _T], *,
        relative_to: str | Path | None = None, for_delete: bool = False, ctx: CallContext | None = None,
    ) -> _T:
        """Check one write target, then run a trusted read-only metadata callback on a fast worker.

        No file-content scan, mutation or lock waiting is permitted inside the callback.
        The result reserves neither a workspace path nor a committed version.
        """
        self._ensure_open()
        return await self._point_store.inspect_write_target(path, inspect, relative_to=relative_to, for_delete=for_delete, ctx=ctx)

    async def read(
        self,
        path: str | Path,
        *,
        offset: int = 0,
        length: int | None = None,
        use_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> ReadResult:
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.read(
            path,
            offset=offset,
            length=length,
            use_cache=use_cache,
            ctx=ctx,
        )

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
    ) -> WriteResult:
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.atomic_write(
            path,
            data,
            expected_sha256=expected_sha256,
            expected_mtime_ns=expected_mtime_ns,
            durability=durability,
            create_parents=create_parents,
            options=options,
            ctx=ctx,
        )

    async def append_bytes(
        self,
        path: str | Path,
        data: bytes | bytearray | memoryview,
        *,
        durability: Durability = Durability.BUFFERED,
        create_parents: bool = True,
        compute_hash: bool = True,
        ctx: CallContext | None = None,
    ) -> WriteResult:
        self._ensure_open()
        return await self._point_store.append_bytes(
            path,
            data,
            durability=durability,
            create_parents=create_parents,
            compute_hash=compute_hash,
            ctx=ctx,
        )

    async def atomic_move(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        overwrite: bool = False,
        create_parents: bool = True,
        compute_hash: bool = True,
        ctx: CallContext | None = None,
    ) -> WriteResult:
        self._ensure_open()
        return await self._point_store.atomic_move(
            src,
            dst,
            overwrite=overwrite,
            create_parents=create_parents,
            compute_hash=compute_hash,
            ctx=ctx,
        )

    async def atomic_update(
        self, path: str | Path, transform: Callable[[Path, IO[bytes]], FileUpdatePlan[_T]], *,
        validate_target: Callable[[Path], None] | None = None, bounded_transform: bool = False,
        on_missing: Callable[[Path], FileUpdatePlan[_T]] | None = None, replace_entry: bool = False,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T:
        """Read one regular-file version, transform it and optionally publish under its lock.

        The trusted transformer must not submit work or wait for another worker. Opt
        into the fast attempt only for bounded transformation and replacement sizes.
        The borrowed stream is valid only during transformation. validate_target is
        repeatable and never substitutes for the SDK read and atomic_write policies.
        on_missing, if provided, plans a create (or a no-op) inside the same lease.
        replace_entry reads through a leaf link but publishes over the named directory
        entry, never its referent. Physical parent aliases queue before worker admission.
        """
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.atomic_update(path, transform, validate_target=validate_target,
            bounded_transform=bounded_transform, on_missing=on_missing, replace_entry=replace_entry, options=options, ctx=ctx)

    async def atomic_update_bytes(
        self, path: str | Path, transform: Callable[[bytes | None], FileUpdatePlan[_T]], *,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T:
        """Transform one whole file under the existing update lease; None means absent, b'' means empty.

        Intended for whole-file formats. A transformer exception leaves the original file untouched.
        """
        return await self.atomic_update(path, lambda _, source: transform(source.read()),
                                        on_missing=lambda _: transform(None), options=options, ctx=ctx)

    async def atomic_delete(
        self,
        path: str | Path,
        *,
        expected_sha256: str | None = None,
        options: VersionedDeleteOptions | None = None,
        ctx: CallContext | None = None,
    ) -> DeleteResult:
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.atomic_delete(
            path,
            expected_sha256=expected_sha256,
            options=options,
            ctx=ctx,
        )

    async def remove_empty_dir(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> bool:
        self._ensure_open()
        self._capture_running_loop()
        return await self._point_store.remove_empty_dir(path, ctx=ctx)

    async def scan_file(
        self, path: str | Path, consume: Callable[[Path, IO[bytes]], _T], *, ctx: CallContext | None = None,
    ) -> _T:
        """Run a synchronous consumer with a resolved path and one read-only handle on a scan worker.

        Return a detached result: do not retain the stream, defer its use, or wait on this SDK
        inside the callback. Cancellation after dispatch waits for its physical completion.
        """
        self._ensure_open()
        return await self._bulk_scanner.scan_file(path, consume, ctx=ctx)

    async def scan_path(
        self, path: str | Path, consume: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        """Run a synchronous file/tree consumer on a fair scan worker, not a point-I/O worker.

        The root is policy-checked. If given a child validator, a trusted consumer must
        validate before accessing additional paths, not delegate unchecked traversal to a
        child process. Return detached results; do not submit nested scans or retain the slot.
        """
        self._ensure_open()
        self._capture_running_loop()
        return await self._bulk_scanner.scan_path(path, consume, ctx=ctx)

    async def iter_dir(
        self,
        root: str | Path,
        *,
        predicate: Callable[[DirEntryInfo], bool] | None = None,
        prune_dir_names: frozenset[str] = frozenset(),
        max_depth: int | None = None,
        batch_size: int = 256,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[list[DirEntryInfo]]:
        self._ensure_open()
        self._capture_running_loop()
        async for batch in self._bulk_scanner.iter_dir(
            root,
            predicate=predicate,
            prune_dir_names=prune_dir_names,
            max_depth=max_depth,
            batch_size=batch_size,
            ctx=ctx,
        ):
            yield batch

    async def stream_read(
        self,
        path: str | Path,
        *,
        chunk_size: int = 256 * 1024,
        dont_need_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[memoryview]:
        self._ensure_open()
        async for chunk in self._bulk_scanner.stream_read(
            path,
            chunk_size=chunk_size,
            dont_need_cache=dont_need_cache,
            ctx=ctx,
        ):
            yield chunk

    @asynccontextmanager
    async def open_readonly_mmap(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[Any]:
        self._ensure_open()
        async with self._bulk_scanner.open_readonly_mmap(path, ctx=ctx) as handle:
            yield handle

    async def fast_copy(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        prefer_cow_clone: bool = True,
        create_parents: bool = True,
        ctx: CallContext | None = None,
    ) -> CopyResult:
        self._ensure_open()
        return await self._zerocopy_ops.fast_copy(
            src,
            dst,
            prefer_cow_clone=prefer_cow_clone,
            create_parents=create_parents,
            ctx=ctx,
        )

    async def send_to_socket(
        self,
        path: str | Path,
        sock: Any,
        *,
        offset: int = 0,
        length: int | None = None,
        ctx: CallContext | None = None,
    ) -> int:
        self._ensure_open()
        return await self._zerocopy_ops.send_to_socket(
            path,
            sock,
            offset=offset,
            length=length,
            ctx=ctx,
        )

    def snapshot_epoch(self) -> int | None:
        return self._visibility_barrier.snapshot_epoch()

    async def wait_visible(self, epoch: int, *, timeout_ms: int | None = None) -> None:
        self._ensure_open()
        await self._visibility_barrier.wait_visible(epoch, timeout_ms=timeout_ms)

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._loop = None
        await self._telemetry.stop_push_loop()
        await self._singleflight.aclose()
        with self._channels_lock:
            channels = list(self._append_channels.values())
            self._append_channels.clear()
        for channel in channels:
            await channel.aclose()
        await self._driver.aclose()
