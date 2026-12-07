"""Thin northbound gateway delegating strictly to FileIoService."""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from typing import IO, Any, TypeVar

from agent_runtime.file_io.file_io_config import AppendChannelConfig
from agent_runtime.file_io.file_io_models import (
    AtomicWriteOptions,
    CallContext,
    CopyResult,
    DeleteResult,
    DirEntryInfo,
    Durability,
    FileStat,
    FileUpdatePlan,
    ReadResult,
    VersionedDeleteOptions,
    VersionedMoveOptions,
    VersionedMoveResult,
    WriteResult,
)
from agent_runtime.file_io.file_io_service import FileIoService, TelemetryFacade
from agent_runtime.file_io.north_gateway.file_io_contracts import AppendChannelContract

_T = TypeVar("_T")


class FileIoGatewayImpl:
    """Thin gateway adapter exposing FileIoService via stable contracts."""

    def __init__(self, service: FileIoService) -> None:
        self._service = service

    @property
    def telemetry(self) -> TelemetryFacade:
        return self._service.telemetry

    async def open_append_channel(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelContract:
        return await self._service.open_append_channel(path, config=config)

    def open_append_channel_sync(
        self,
        path: str | Path,
        config: AppendChannelConfig | None = None,
    ) -> AppendChannelContract:
        return self._service.open_append_channel_sync(path, config=config)

    async def close_append_channel(self, channel_id: str) -> None:
        await self._service.close_append_channel(channel_id)

    def close_append_channel_sync(self, channel_id: str) -> None:
        self._service.close_append_channel_sync(channel_id)

    async def stat(self, path: str | Path, *, ctx: CallContext | None = None) -> FileStat:
        return await self._service.stat(path, ctx=ctx)

    async def read_bounded(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes:
        return await self._service.read_bounded(path, max_bytes, ctx=ctx)

    async def read_decoded(self, path: str | Path, decode: Callable[[bytes], _T], *, ctx: CallContext | None = None) -> _T:
        return await self._service.read_decoded(path, decode, ctx=ctx)

    async def probe_path(
        self, path: str | Path, probe: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.probe_path(path, probe, ctx=ctx)

    async def inspect_move_targets(
        self, src: str | Path, dst: str | Path, inspect: Callable[[Path, Path], _T], *,
        relative_to: str | Path | None = None, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.inspect_move_targets(src, dst, inspect, relative_to=relative_to, ctx=ctx)

    async def move_versioned(
        self, src: str | Path, dst: str | Path, options: VersionedMoveOptions, *, ctx: CallContext | None = None,
    ) -> VersionedMoveResult:
        return await self._service.move_versioned(src, dst, options, ctx=ctx)

    async def inspect_write_target(
        self, path: str | Path, inspect: Callable[[Path], _T], *,
        relative_to: str | Path | None = None, for_delete: bool = False, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.inspect_write_target(path, inspect, relative_to=relative_to, for_delete=for_delete, ctx=ctx)

    async def read(
        self,
        path: str | Path,
        *,
        offset: int = 0,
        length: int | None = None,
        use_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> ReadResult:
        return await self._service.read(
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
        return await self._service.atomic_write(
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
        return await self._service.append_bytes(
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
        return await self._service.atomic_move(
            src,
            dst,
            overwrite=overwrite,
            create_parents=create_parents,
            compute_hash=compute_hash,
            ctx=ctx,
        )

    async def atomic_update_bytes(
        self, path: str | Path, transform: Callable[[bytes | None], FileUpdatePlan[_T]], *,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.atomic_update_bytes(path, transform, options=options, ctx=ctx)

    async def atomic_update(
        self, path: str | Path, transform: Callable[[Path, IO[bytes]], FileUpdatePlan[_T]], *,
        validate_target: Callable[[Path], None] | None = None, bounded_transform: bool = False,
        on_missing: Callable[[Path], FileUpdatePlan[_T]] | None = None, replace_entry: bool = False,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.atomic_update(path, transform, validate_target=validate_target,
            bounded_transform=bounded_transform, on_missing=on_missing, replace_entry=replace_entry, options=options, ctx=ctx)

    async def atomic_delete(
        self,
        path: str | Path,
        *,
        expected_sha256: str | None = None,
        options: VersionedDeleteOptions | None = None,
        ctx: CallContext | None = None,
    ) -> DeleteResult:
        return await self._service.atomic_delete(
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
        return await self._service.remove_empty_dir(path, ctx=ctx)

    async def scan_path(
        self, path: str | Path, consume: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.scan_path(path, consume, ctx=ctx)

    async def scan_file(
        self, path: str | Path, consume: Callable[[Path, IO[bytes]], _T], *, ctx: CallContext | None = None,
    ) -> _T:
        return await self._service.scan_file(path, consume, ctx=ctx)

    def iter_dir(
        self,
        root: str | Path,
        *,
        predicate: Callable[[DirEntryInfo], bool] | None = None,
        prune_dir_names: frozenset[str] = frozenset(),
        max_depth: int | None = None,
        batch_size: int = 256,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[list[DirEntryInfo]]:
        return self._service.iter_dir(
            root,
            predicate=predicate,
            prune_dir_names=prune_dir_names,
            max_depth=max_depth,
            batch_size=batch_size,
            ctx=ctx,
        )

    def stream_read(
        self,
        path: str | Path,
        *,
        chunk_size: int = 256 * 1024,
        dont_need_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[memoryview]:
        return self._service.stream_read(
            path,
            chunk_size=chunk_size,
            dont_need_cache=dont_need_cache,
            ctx=ctx,
        )

    def open_readonly_mmap(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> AbstractAsyncContextManager[Any]:
        return self._service.open_readonly_mmap(path, ctx=ctx)

    async def fast_copy(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        prefer_cow_clone: bool = True,
        create_parents: bool = True,
        ctx: CallContext | None = None,
    ) -> CopyResult:
        return await self._service.fast_copy(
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
        return await self._service.send_to_socket(
            path,
            sock,
            offset=offset,
            length=length,
            ctx=ctx,
        )

    def snapshot_epoch(self) -> int | None:
        return self._service.snapshot_epoch()

    async def wait_visible(self, epoch: int, *, timeout_ms: int | None = None) -> None:
        await self._service.wait_visible(epoch, timeout_ms=timeout_ms)

    async def aclose(self) -> None:
        await self._service.aclose()

    async def __aenter__(self) -> FileIoGatewayImpl:
        self._service.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()
