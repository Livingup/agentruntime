"""Track B: Point I/O, CoW atomic replace, CAS validation, and Windows sharing adaptation."""
from __future__ import annotations

import asyncio
import errno
import hashlib
import io
import os
import shutil
import stat
import sys
import time
from collections.abc import Callable
from concurrent.futures import Future
from contextlib import nullcontext, suppress
from functools import partial
from pathlib import Path
from typing import IO, Any, TypeVar
from uuid import uuid4

from agent_runtime.file_io.file_io_config import FileIoConfig
from agent_runtime.file_io.file_io_errors import (
    ConcurrencyConflictError,
    DiskSpaceInsufficientError,
    NotRegularFileError,
    PathPolicyViolationError,
    PlatformSharingViolationError,
)
from agent_runtime.file_io.file_io_models import (
    AtomicWriteOptions,
    CallContext,
    DeleteResult,
    Durability,
    FileStat,
    FileUpdatePlan,
    ReadResult,
    VersionedDeleteOptions,
    VersionedMoveOptions,
    VersionedMoveResult,
    WriteResult,
)
from agent_runtime.file_io.infrastructure.driver import FileIoDriver, PoolKind
from agent_runtime.file_io.infrastructure.fair_scheduler import FairScheduler
from agent_runtime.file_io.infrastructure.path_locks import (
    CanonicalPathLockRegistry,
    PathLockLeaseInfo,
    VisibilityBarrier,
)
from agent_runtime.file_io.infrastructure.read_accelerator import (
    BufferPool,
    FingerprintLruCache,
    SingleflightGroup,
)
from agent_runtime.file_io.infrastructure.shared_files import open_shared_reader as _open_read_shared, rename_absent, replace_file
from agent_runtime.file_io.infrastructure.telemetry import TelemetryRegistry
from agent_runtime.file_io.path_policy import PathPolicy, consume_checked_path, resolve_path, sanitize_path_hint


_T = TypeVar('_T')
_MUTATION_FAST_BYTES = 4096


def _update_entry_path(raw: Path) -> Path:
    name = raw.expanduser().absolute()
    return resolve_path(name.parent) / name.name


def _version(st: os.stat_result) -> tuple[int, int, int, int, int]:
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _small_version(path: Path, st: os.stat_result, limit: int = _MUTATION_FAST_BYTES) -> bytes | None:
    if st.st_size > limit:
        return None
    with _open_read_shared(path, regular_only=True, prior_stat=st) as stream:
        data = stream.read(limit + 1)
    return data if len(data) <= limit else None


def _sync_fd(fd: int) -> None:
    if hasattr(os, "fdatasync"):
        os.fdatasync(fd)
    else:
        os.fsync(fd)


def _stat_from_os(path: Path, st: os.stat_result, *, is_symlink: bool = False) -> FileStat:
    import stat as stat_mod

    mode = st.st_mode
    return FileStat(
        path=str(path),
        size=int(st.st_size),
        mtime_ns=int(st.st_mtime_ns),
        ctime_ns=int(st.st_ctime_ns),
        dev=int(st.st_dev),
        ino=int(st.st_ino),
        is_file=stat_mod.S_ISREG(mode),
        is_dir=stat_mod.S_ISDIR(mode),
        is_symlink=is_symlink or stat_mod.S_ISLNK(mode),
    )


def _read_stream_with_pool(
    stream: IO[bytes],
    *,
    offset: int,
    length: int | None,
    file_size: int,
    buffer_pool: BufferPool,
) -> bytes:
    if offset > 0:
        stream.seek(offset)
    if length is not None:
        if length == 0:
            return b""
        buf = buffer_pool.acquire(min(length, 1048576))
        try:
            chunks: list[bytes] = []
            remaining = length
            while remaining > 0:
                view = memoryview(buf)[: min(len(buf), remaining)]
                n = stream.readinto(view)  # type: ignore[attr-defined]
                if not n:
                    break
                chunks.append(bytes(view[:n]))
                remaining -= n
            return chunks[0] if len(chunks) == 1 else b"".join(chunks)
        finally:
            buffer_pool.release(buf)

    expected = max(1, file_size - offset)
    buf = buffer_pool.acquire(min(expected, 1048576))
    try:
        chunks = []
        while True:
            n = stream.readinto(buf)  # type: ignore[attr-defined]
            if not n:
                break
            chunks.append(bytes(memoryview(buf)[:n]))
        if not chunks:
            return b""
        return chunks[0] if len(chunks) == 1 else b"".join(chunks)
    finally:
        buffer_pool.release(buf)


def _compute_file_sha256(path: Path, file_size: int, buffer_pool: BufferPool, *, regular_only: bool = False) -> str:
    hasher = hashlib.sha256()
    with (_open_read_shared(path, regular_only=True) if regular_only else _open_read_shared(path)) as stream:
        buf = buffer_pool.acquire(min(max(file_size, 4096), 1048576))
        try:
            while True:
                n = stream.readinto(buf)  # type: ignore[attr-defined]
                if not n:
                    break
                hasher.update(memoryview(buf)[:n])
        finally:
            buffer_pool.release(buf)
    return hasher.hexdigest()


def _is_windows_sharing_error(exc: OSError) -> bool:
    if not sys.platform.startswith("win"):
        return False
    winerr = getattr(exc, "winerror", None)
    if winerr in (5, 32, 33):
        return True
    return winerr is None and isinstance(exc, PermissionError)


def _replace_with_windows_retry(
    src: Path,
    dst: Path,
    retry_delays_ms: tuple[int, ...],
) -> int:
    retries = 0
    delays = retry_delays_ms if sys.platform.startswith("win") else ()
    attempts = len(delays) + 1
    for attempt in range(attempts):
        try:
            replace_file(src, dst)
            return retries
        except PermissionError as exc:
            if not _is_windows_sharing_error(exc):
                raise
            if attempt >= len(delays):
                raise PlatformSharingViolationError(
                    str(dst),
                    attempts=attempt + 1,
                    last_os_error=exc,
                ) from exc
            retries += 1
            time.sleep(delays[attempt] / 1000.0)
        except OSError as exc:
            if not _is_windows_sharing_error(exc):
                raise
            if attempt >= len(delays):
                raise PlatformSharingViolationError(
                    str(dst),
                    attempts=attempt + 1,
                    last_os_error=exc,
                ) from exc
            retries += 1
            time.sleep(delays[attempt] / 1000.0)
    return retries


def _unlink_with_windows_retry(path: Path, retry_delays_ms: tuple[int, ...]) -> int:
    retries = 0
    delays = retry_delays_ms if sys.platform.startswith("win") else ()
    attempts = len(delays) + 1
    for attempt in range(attempts):
        try:
            os.unlink(os.fspath(path))
            return retries
        except FileNotFoundError:
            raise
        except OSError as exc:
            if not _is_windows_sharing_error(exc):
                raise
            if attempt >= len(delays):
                raise PlatformSharingViolationError(
                    str(path),
                    attempts=attempt + 1,
                    last_os_error=exc,
                ) from exc
            retries += 1
            time.sleep(delays[attempt] / 1000.0)
    return retries


def _open_append_with_windows_retry(
    path: Path,
    flags: int,
    retry_delays_ms: tuple[int, ...],
) -> tuple[int, int]:
    retries = 0
    delays = retry_delays_ms if sys.platform.startswith("win") else ()
    attempts = len(delays) + 1
    for attempt in range(attempts):
        try:
            fd = os.open(os.fspath(path), flags, 0o644)
            return fd, retries
        except OSError as exc:
            if not _is_windows_sharing_error(exc):
                raise
            if attempt >= len(delays):
                raise PlatformSharingViolationError(
                    str(path),
                    attempts=attempt + 1,
                    last_os_error=exc,
                ) from exc
            retries += 1
            time.sleep(delays[attempt] / 1000.0)
    raise AssertionError("unreachable")


def _canonical_key_from_resolved(resolved: Path) -> str:
    return os.path.normcase(os.path.abspath(os.fspath(resolved)))


def _singleflight_read_key(path: str | Path, offset: int, length: int | None, use_cache: bool) -> tuple[Any, ...]:
    expanded = os.path.abspath(os.fspath(Path(path).expanduser()))
    return ("read", os.path.normcase(expanded), offset, length, use_cache)


class PointStore:
    """Track B engine for low-latency point/range reads and CoW atomic mutations."""

    def __init__(
        self,
        *,
        config: FileIoConfig,
        path_policy: PathPolicy,
        driver: FileIoDriver,
        scheduler: FairScheduler,
        scan_scheduler: FairScheduler,
        path_locks: CanonicalPathLockRegistry,
        visibility_barrier: VisibilityBarrier,
        read_cache: FingerprintLruCache,
        singleflight: SingleflightGroup,
        buffer_pool: BufferPool,
        telemetry: TelemetryRegistry,
    ) -> None:
        self._config = config
        self._path_policy = path_policy
        self._driver = driver
        self._scheduler = scheduler
        self._scan_scheduler = scan_scheduler
        self._path_locks = path_locks
        self._visibility_barrier = visibility_barrier
        self._read_cache = read_cache
        self._singleflight = singleflight
        self._buffer_pool = buffer_pool
        self._telemetry = telemetry

    async def stat(self, path: str | Path, *, ctx: CallContext | None = None) -> FileStat:
        return await self._point_metadata(path, 'point.stat', partial(self._stat_sync, path), ctx)

    async def read_small(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes | None:
        result = await self.decode_small(path, max_bytes, lambda data: data, ctx=ctx)
        return None if result is None else result[0]

    async def decode_small(self, path: str | Path, max_bytes: int, decode: Callable[[bytes], _T],
                           *, ctx: CallContext | None = None) -> tuple[_T] | None:
        def attempt() -> tuple[_T] | None:
            raw = Path(path)
            resolved = resolve_path(raw)
            self._path_policy.validate_path(raw, resolved, 'read')
            observed = resolved.stat()
            if not stat.S_ISREG(observed.st_mode):
                raise NotRegularFileError(str(resolved))
            data = _small_version(resolved, observed, min(max_bytes, _MUTATION_FAST_BYTES))
            return None if data is None else (decode(data),)

        return await self._point_metadata(path, 'point.read_small', attempt, ctx)

    async def probe_path(
        self, path: str | Path, probe: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        return await self._point_metadata(path, 'point.probe_path',
                                          partial(consume_checked_path, self._path_policy, path, probe), ctx)

    async def inspect_move_targets(
        self, src: str | Path, dst: str | Path, inspect: Callable[[Path, Path], _T], *,
        relative_to: str | Path | None = None, ctx: CallContext | None = None,
    ) -> _T:
        def inspect_sync() -> _T:
            base = resolve_path(relative_to) if relative_to is not None else Path()
            raw_src, raw_dst = base / Path(src).expanduser(), base / Path(dst).expanduser()
            source, target = resolve_path(raw_src), resolve_path(raw_dst)
            self._path_policy.validate_path(raw_src, source, 'atomic_move_src')
            self._path_policy.validate_path(raw_dst, target, 'atomic_move_dst')
            return inspect(source, target)

        return await self._point_metadata(dst, 'point.inspect_move_targets', inspect_sync, ctx)

    async def inspect_write_target(
        self, path: str | Path, inspect: Callable[[Path], _T], *,
        relative_to: str | Path | None = None, for_delete: bool = False, ctx: CallContext | None = None,
    ) -> _T:
        """Read-only preparation for one prospective write. Never a write authorization or lock."""
        def inspect_sync() -> _T:
            raw = Path(path).expanduser()
            if relative_to is not None and not raw.is_absolute():
                raw = resolve_path(relative_to) / raw
            resolved = resolve_path(raw)
            self._path_policy.validate_path(raw, resolved, 'atomic_delete' if for_delete else 'atomic_write')
            return inspect(resolved)

        return await self._point_metadata(path, 'point.inspect_write_target', inspect_sync, ctx)

    async def _point_metadata(self, path: str | Path, operation: str,
                              inspect: Callable[[], _T], ctx: CallContext | None) -> _T:
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="point_stat",
            operation=operation,
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        exec_ms = 0.0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                fair_wait_ms = fw
                self._telemetry.inflight.update(op_id, phase="pool_wait")
                res = await self._driver.submit(
                    "fast", inspect,
                    on_started=lambda thr: self._telemetry.inflight.update(
                        op_id, phase="executing", worker_thread=thr
                    ),
                )
                pool_wait_ms = res.pool_queue_wait_ms
                exec_ms = res.os_syscall_exec_ms
                return res.value
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_stat",
                operation=operation,
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=0,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_ms,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-fast",
            )

    def _stat_sync(self, path: str | Path) -> FileStat:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "stat")
        lstat_sym = Path(os.path.abspath(os.fspath(raw.expanduser()))).is_symlink()
        st = os.stat(os.fspath(resolved))
        return _stat_from_os(resolved, st, is_symlink=lstat_sym)

    async def read(
        self,
        path: str | Path,
        *,
        offset: int = 0,
        length: int | None = None,
        use_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> ReadResult:
        if offset < 0:
            raise ValueError("offset must be >= 0")
        if length is not None and length < 0:
            raise ValueError("length must be >= 0")
        context = ctx or CallContext()
        sf_key = _singleflight_read_key(path, offset, length, use_cache)
        result, coalesced = await self._singleflight.do(
            sf_key,
            lambda: self._read_single_flight(
                path=path,
                offset=offset,
                length=length,
                use_cache=use_cache,
                context=context,
            ),
        )
        if coalesced:
            self._telemetry.record_singleflight_saved()
            return ReadResult(
                data=result.data,
                stat=result.stat,
                sha256=result.sha256,
                cache_hit=result.cache_hit,
                coalesced=True,
                offset=result.offset,
                length=result.length,
            )
        return result

    async def _read_single_flight(
        self,
        *,
        path: str | Path,
        offset: int,
        length: int | None,
        use_cache: bool,
        context: CallContext,
    ) -> ReadResult:
        op_id = self._telemetry.inflight.start(
            track="point_read",
            operation="point.read",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        exec_ms = 0.0
        size_bytes = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                fair_wait_ms = fw
                self._telemetry.inflight.update(op_id, phase="pool_wait")
                driver_res = await self._driver.submit(
                    "fast",
                    self._read_sync,
                    path,
                    offset,
                    length,
                    use_cache,
                    on_started=lambda thr: self._telemetry.inflight.update(
                        op_id, phase="executing", worker_thread=thr
                    ),
                )
                pool_wait_ms = driver_res.pool_queue_wait_ms
                exec_ms = driver_res.os_syscall_exec_ms
                read_result: ReadResult = driver_res.value
                size_bytes = len(read_result.data)
                return read_result
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_read",
                operation="point.read",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=size_bytes,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_ms,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-fast",
            )

    def _read_sync(
        self,
        path: str | Path,
        offset: int,
        length: int | None,
        use_cache: bool,
    ) -> ReadResult:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "read")
        canon_key = _canonical_key_from_resolved(resolved)

        st = os.stat(os.fspath(resolved))
        lstat_sym = Path(os.path.abspath(os.fspath(raw.expanduser()))).is_symlink()
        file_stat = _stat_from_os(resolved, st, is_symlink=lstat_sym)
        if not file_stat.is_file:
            raise IsADirectoryError(f"Target path is not a regular file: {resolved}")

        now_ns = time.time_ns()
        if use_cache:
            cached = self._read_cache.get_if_fresh(canon_key, file_stat, now_ns)
            if cached is not None:
                self._telemetry.record_cache_hit()
                if offset == 0 and length is None:
                    return ReadResult(
                        data=cached.data,
                        stat=file_stat,
                        sha256=cached.sha256,
                        cache_hit=True,
                        coalesced=False,
                        offset=0,
                        length=len(cached.data),
                    )
                sliced = cached.data[offset : (offset + length if length is not None else None)]
                return ReadResult(
                    data=sliced,
                    stat=file_stat,
                    sha256=hashlib.sha256(sliced).hexdigest(),
                    cache_hit=True,
                    coalesced=False,
                    offset=offset,
                    length=len(sliced),
                )
            self._telemetry.record_cache_miss()

        with _open_read_shared(resolved) as stream:
            opened_st = os.fstat(stream.fileno())
            opened_stat = _stat_from_os(resolved, opened_st, is_symlink=lstat_sym)
            data = _read_stream_with_pool(
                stream,
                offset=offset,
                length=length,
                file_size=opened_stat.size,
                buffer_pool=self._buffer_pool,
            )
            post_st = os.fstat(stream.fileno())
        digest = hashlib.sha256(data).hexdigest()
        stable_read = (
            opened_st.st_dev == post_st.st_dev
            and opened_st.st_ino == post_st.st_ino
            and opened_st.st_mtime_ns == post_st.st_mtime_ns
            and opened_st.st_size == post_st.st_size
            and len(data) == post_st.st_size
        )
        if use_cache and offset == 0 and length is None and stable_read:
            self._read_cache.put(canon_key, data, opened_stat, digest, now_ns=now_ns)
        return ReadResult(
            data=data,
            stat=opened_stat,
            sha256=digest,
            cache_hit=False,
            coalesced=False,
            offset=offset,
            length=len(data),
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
        if options and options.require_absent and (expected_sha256 is not None or expected_mtime_ns is not None):
            raise ValueError('require_absent cannot be combined with an expected version')
        raw_bytes = bytes(data)
        context = ctx or CallContext()
        if options is not None and options.route_by_payload:
            # A hash precondition can scan the entire previous version regardless of payload size.
            pool: PoolKind = 'scan' if len(raw_bytes) > _MUTATION_FAST_BYTES or expected_sha256 is not None else 'fast'

            def commit(handoff: Future[None], op_id: str, _pool: PoolKind):
                if not handoff.set_running_or_notify_cancel():
                    raise asyncio.CancelledError
                return self._atomic_write_sync(path, raw_bytes, expected_sha256, expected_mtime_ns,
                                               durability, create_parents, op_id, options)

            return await self._guarded_mutation(path, 'point.atomic_write', context, commit, pool,
                                                payload_bytes=len(raw_bytes))
        pool = "scan" if len(raw_bytes) > self._config.large_write_route_threshold_bytes else "fast"
        scheduler = self._scheduler if pool == "fast" else self._scan_scheduler
        op_id = self._telemetry.inflight.start(
            track="point_write",
            operation="point.atomic_write",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="path_lock_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        lock_wait_ms = 0.0
        async_lock_wait_ms = 0.0
        exec_ms = 0.0
        retries = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._path_locks.async_lease(
                path,
                timeout_ms=self._config.path_lock_timeout_ms,
            ) as async_lock_info:
                async_lock_wait_ms = async_lock_info.lock_wait_ms
                self._telemetry.inflight.update(op_id, phase="fair_wait")
                async with scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                    fair_wait_ms = fw
                    self._telemetry.inflight.update(op_id, phase="pool_wait")
                    driver_res = await self._driver.submit(
                        pool,
                        self._atomic_write_sync,
                        path,
                        raw_bytes,
                        expected_sha256,
                        expected_mtime_ns,
                        durability,
                        create_parents,
                        op_id,
                        options,
                        on_started=lambda thr: self._telemetry.inflight.update(
                            op_id, phase="path_lock_wait", worker_thread=thr
                        ),
                    )
                    pool_wait_ms = driver_res.pool_queue_wait_ms
                    write_res, sync_lock_wait_ms, retries, syscall_ms = driver_res.value
                    lock_wait_ms = async_lock_wait_ms + sync_lock_wait_ms
                    exec_ms = syscall_ms
                    return write_res
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            if lock_wait_ms == 0.0:
                lock_wait_ms = async_lock_wait_ms
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_write",
                operation="point.atomic_write",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=len(raw_bytes),
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=lock_wait_ms,
                os_syscall_exec_ms=exec_ms,
                win_retry_count=retries,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name=f"file-{pool}",
            )

    def _ensure_min_free_disk_bytes(self, resolved: Path, payload_len: int) -> None:
        if self._config.min_free_disk_bytes <= 0:
            return
        probe_dir = resolved.parent
        while not probe_dir.exists() and probe_dir.parent != probe_dir:
            probe_dir = probe_dir.parent
        if probe_dir.exists():
            avail = shutil.disk_usage(probe_dir).free
            required = self._config.min_free_disk_bytes + payload_len
            if avail < required:
                raise DiskSpaceInsufficientError(
                    str(resolved),
                    required_bytes=required,
                    available_bytes=avail,
                )

    def _atomic_write_sync(
        self,
        path: str | Path,
        data: bytes,
        expected_sha256: str | None,
        expected_mtime_ns: int | None,
        durability: Durability,
        create_parents: bool,
        op_id: str,
        options: AtomicWriteOptions | None = None,
    ) -> tuple[WriteResult, float, int, float]:
        raw = Path(path)
        require_absent = bool(options and options.require_absent)
        if require_absent:
            # Validate the exact directory entry that will be published, not a leaf symlink's referent.
            lexical = raw.expanduser().absolute()
            resolved = resolve_path(lexical.parent) / lexical.name
        else:
            resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, 'atomic_write')
        scope = options.worker_scope(resolved) if options and options.worker_scope else nullcontext()
        with scope:
            self._ensure_min_free_disk_bytes(resolved, len(data))
            def verify_publish() -> None:
                self._path_policy.validate_path(raw, resolved, 'atomic_write')
                if options and options.validate_before_publish:
                    options.validate_before_publish(resolved)

            receipt, wait_ms, retries, ms = self._commit_resolved_write(
                resolved, data, expected_sha256, expected_mtime_ns, durability, create_parents,
                op_id, options.mode if options is not None else 0o644, require_absent,
                before_publish=verify_publish if options and options.validate_before_publish else None,
                count_parents=bool(options and options.route_by_payload),
            )
            assert receipt is not None
            return receipt, wait_ms, retries, ms

    def _commit_resolved_write(
        self, resolved: Path, data: bytes, expected_sha256: str | None,
        expected_mtime_ns: int | None, durability: Durability, create_parents: bool,
        op_id: str, mode: int, require_absent: bool = False, *, held_lock: PathLockLeaseInfo | None = None,
        before_publish: Callable[[], None] | None = None, count_parents: bool = False, need_receipt: bool = True,
    ) -> tuple[WriteResult | None, float, int, float]:
        canon_key = _canonical_key_from_resolved(resolved)
        retries = 0
        if held_lock is not None and canon_key not in held_lock.keys:
            raise ValueError('Publication requires the target path lease')
        lease = (nullcontext(held_lock) if held_lock is not None else
                 self._path_locks.lease(canon_key, timeout_ms=self._config.path_lock_timeout_ms))
        with lease as lock_info:
            self._telemetry.inflight.update(op_id, phase="executing")
            syscall_t0 = time.perf_counter()
            epoch = self._visibility_barrier.begin_write()
            tmp_path: Path | None = None
            try:
                if require_absent and os.path.lexists(resolved):
                    raise FileExistsError(f'Destination already exists: {resolved}')
                self._verify_cas_locked(
                    resolved,
                    expected_sha256=expected_sha256,
                    expected_mtime_ns=expected_mtime_ns,
                )
                parent_count = 0
                if create_parents and count_parents:
                    missing = []
                    parent = resolved.parent
                    while not parent.exists() and parent != parent.parent:
                        missing.append(parent)
                        parent = parent.parent
                    for directory in reversed(missing):
                        try:
                            directory.mkdir()
                            parent_count += 1
                        except FileExistsError:
                            if not directory.is_dir():
                                raise
                elif create_parents:
                    resolved.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = resolved.parent / f".{resolved.name}.fio.{uuid4().hex[:10]}.tmp"
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                fd = os.open(os.fspath(tmp_path), flags, mode)
                try:
                    view = memoryview(data)
                    pos = 0
                    while pos < len(view):
                        written = os.write(fd, view[pos:])
                        if written <= 0:
                            raise OSError("os.write wrote 0 bytes")
                        pos += written
                    if durability == Durability.STRICT_ATOMIC:
                        _sync_fd(fd)
                finally:
                    os.close(fd)

                if before_publish is not None:
                    before_publish()
                if require_absent:
                    if os.name == 'nt':
                        os.rename(tmp_path, resolved)  # Windows rename does not replace an existing name.
                    else:
                        os.link(tmp_path, resolved)  # Atomic publish; existing destination raises EEXIST.
                        tmp_path.unlink()
                else:
                    retries = _replace_with_windows_retry(
                        tmp_path, resolved, self._config.windows_replace_retry_delays_ms,
                    )
                tmp_path = None
                if retries > 0:
                    self._telemetry.record_win_retry(retries)

                if (
                    durability == Durability.STRICT_ATOMIC
                    and self._config.fsync_parent_dir
                    and not sys.platform.startswith("win")
                ):
                    dir_fd = os.open(os.fspath(resolved.parent), os.O_RDONLY)
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)

                self._read_cache.invalidate(canon_key)
                receipt = None
                if need_receipt:
                    receipt = WriteResult(
                        path=str(resolved), stat=_stat_from_os(resolved, os.stat(resolved)),
                        sha256=hashlib.sha256(data).hexdigest(), bytes_written=len(data), write_epoch=epoch,
                        retries=retries, created_parent_directory_count=parent_count,
                    )
                return receipt, lock_info.lock_wait_ms, retries, (time.perf_counter() - syscall_t0) * 1000.0
            finally:
                if tmp_path is not None:
                    with suppress(OSError):
                        tmp_path.unlink(missing_ok=True)
                self._visibility_barrier.end_write(epoch)

    def _verify_cas_locked(
        self,
        resolved: Path,
        *,
        expected_sha256: str | None,
        expected_mtime_ns: int | None,
    ) -> None:
        if expected_sha256 is None and expected_mtime_ns is None:
            return
        try:
            st = os.stat(os.fspath(resolved))
        except FileNotFoundError as exc:
            self._telemetry.record_cas_conflict()
            raise ConcurrencyConflictError(
                str(resolved),
                expected_sha256=expected_sha256,
                actual_sha256=None,
                expected_mtime_ns=expected_mtime_ns,
                actual_mtime_ns=None,
            ) from exc

        actual_mtime_ns = int(st.st_mtime_ns)
        if expected_mtime_ns is not None and actual_mtime_ns != expected_mtime_ns:
            self._telemetry.record_cas_conflict()
            raise ConcurrencyConflictError(
                str(resolved),
                expected_sha256=expected_sha256,
                expected_mtime_ns=expected_mtime_ns,
                actual_mtime_ns=actual_mtime_ns,
            )
        if expected_sha256 is not None:
            actual_sha256 = _compute_file_sha256(resolved, int(st.st_size), self._buffer_pool)
            if actual_sha256 != expected_sha256:
                self._telemetry.record_cas_conflict()
                raise ConcurrencyConflictError(
                    str(resolved),
                    expected_sha256=expected_sha256,
                    actual_sha256=actual_sha256,
                    expected_mtime_ns=expected_mtime_ns,
                    actual_mtime_ns=actual_mtime_ns,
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
        context = ctx or CallContext()
        work = partial(self._atomic_move_sync, src, dst, overwrite, create_parents, compute_hash)
        return await self._routed_mutation(
            dst,
            "point.atomic_move",
            context,
            work,
            "fast",
            other_paths=(src,),
        )

    def _atomic_move_sync(
        self,
        src: str | Path,
        dst: str | Path,
        overwrite: bool,
        create_parents: bool,
        compute_hash: bool,
        op_id: str,
        pool: PoolKind,
    ) -> tuple[WriteResult, float, int, float] | None:
        raw_src = Path(src)
        raw_dst = Path(dst)
        res_src = resolve_path(raw_src)
        res_dst = resolve_path(raw_dst)
        self._path_policy.validate_path(raw_src, res_src, "atomic_move_src")
        self._path_policy.validate_path(raw_dst, res_dst, "atomic_move_dst")
        src_key = _canonical_key_from_resolved(res_src)
        dst_key = _canonical_key_from_resolved(res_dst)

        with self._path_locks.lease(src_key, dst_key, timeout_ms=self._config.path_lock_timeout_ms) as lock_info:
            self._telemetry.inflight.update(op_id, phase="executing")
            syscall_t0 = time.perf_counter()
            if not res_src.exists():
                raise FileNotFoundError(f"Source file does not exist: {res_src}")
            if not overwrite and res_dst.exists() and src_key != dst_key:
                self._telemetry.record_cas_conflict()
                raise ConcurrencyConflictError(
                    str(res_dst),
                    message=f"Destination already exists and overwrite=False: {res_dst}",
                )
            if compute_hash and pool == "fast":
                src_size = int(os.stat(os.fspath(res_src)).st_size)
                if src_size > self._config.large_write_route_threshold_bytes:
                    return None
            epoch = self._visibility_barrier.begin_write()
            try:
                if create_parents:
                    res_dst.parent.mkdir(parents=True, exist_ok=True)
                retries = _replace_with_windows_retry(
                    res_src,
                    res_dst,
                    self._config.windows_replace_retry_delays_ms,
                )
                if retries > 0:
                    self._telemetry.record_win_retry(retries)
                self._read_cache.invalidate(src_key)
                self._read_cache.invalidate(dst_key)
                st = os.stat(os.fspath(res_dst))
                file_stat = _stat_from_os(res_dst, st)
                digest = (
                    _compute_file_sha256(res_dst, file_stat.size, self._buffer_pool)
                    if compute_hash
                    else ""
                )
                syscall_ms = (time.perf_counter() - syscall_t0) * 1000.0
                return (
                    WriteResult(
                        path=str(res_dst),
                        stat=file_stat,
                        sha256=digest,
                        bytes_written=file_stat.size,
                        write_epoch=epoch,
                        retries=retries,
                    ),
                    lock_info.lock_wait_ms,
                    retries,
                    syscall_ms,
                )
            finally:
                self._visibility_barrier.end_write(epoch)

    async def move_versioned(
        self, src: str | Path, dst: str | Path, options: VersionedMoveOptions, *, ctx: CallContext | None = None,
    ) -> VersionedMoveResult:
        work = partial(self._versioned_move_sync, Path(src), Path(dst), options)
        return await self._guarded_mutation(dst, 'point.move_versioned', ctx or CallContext(), work, 'fast',
                                            other_paths=(src,))

    def _versioned_move_sync(
        self, raw_src: Path, raw_dst: Path, options: VersionedMoveOptions,
        handoff: Future[None], op_id: str, pool: PoolKind,
    ) -> tuple[VersionedMoveResult, float, int, float] | None:
        src, dst = resolve_path(raw_src), resolve_path(raw_dst)
        src_key, dst_key = _canonical_key_from_resolved(src), _canonical_key_from_resolved(dst)
        src_want, dst_want = options.expected_source_sha256, options.expected_target_sha256

        def conflict(path: Path, expected: str | None, actual: str | None = None) -> None:
            self._telemetry.record_cas_conflict()
            raise ConcurrencyConflictError(str(path), expected_sha256=expected, actual_sha256=actual)

        def check_paths() -> None:
            for raw, resolved, op, expected in ((raw_src, src, 'atomic_move_src', src_want),
                                                (raw_dst, dst, 'atomic_move_dst', dst_want)):
                if resolve_path(raw) != resolved:
                    conflict(raw, expected)
                self._path_policy.validate_path(raw, resolved, op)
            if options.validate_targets:
                options.validate_targets(src, dst)
            self._path_policy.validate_path(raw_src, src, 'read')
            if dst_want is not None:
                self._path_policy.validate_path(raw_dst, dst, 'read')

        with self._path_locks.lease(src_key, dst_key, timeout_ms=self._config.path_lock_timeout_ms) as lock:
            self._telemetry.inflight.update(op_id, phase='executing')
            started = time.perf_counter()
            check_paths()
            if src_key == dst_key:
                raise ValueError('Source and destination must be distinct')
            src_st = src.stat()
            try:
                dst_st = dst.stat()
            except FileNotFoundError:
                dst_st = None
            if dst_st is not None and dst_want is None:
                raise FileExistsError(str(dst))
            if dst_st is None and dst_want is not None:
                conflict(dst, dst_want)
            if not stat.S_ISREG(src_st.st_mode):
                raise NotRegularFileError(str(src))
            if dst_st is not None and not stat.S_ISREG(dst_st.st_mode):
                raise NotRegularFileError(str(dst))
            if dst_st is not None and src_st.st_ino and os.path.samestat(src_st, dst_st):
                raise ValueError('Source and destination refer to the same file')

            versions = [(src, src_st, src_want)]
            if dst_st is not None:
                versions.append((dst, dst_st, dst_want))
            small: list[bytes] = []
            if pool == 'fast':
                remaining = _MUTATION_FAST_BYTES
                if sum(st.st_size for _, st, _ in versions) > remaining:
                    return None
                for path, st, _ in versions:
                    data = _small_version(path, st, remaining)
                    if data is None:
                        return None
                    small.append(data)
                    remaining -= len(data)

            def verify_versions() -> None:
                check_paths()
                for path, st, expected in versions:
                    try:
                        current = path.stat()
                    except FileNotFoundError:
                        conflict(path, expected)
                    if _version(st) != _version(current):
                        conflict(path, expected)
                if dst_st is None and os.path.lexists(dst):
                    raise FileExistsError(str(dst))

            if not handoff.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            with options.worker_scope() if options.worker_scope else nullcontext():
                digests = []
                for i, (path, st, expected) in enumerate(versions):
                    digest = (hashlib.sha256(small[i]).hexdigest() if pool == 'fast' else
                              _compute_file_sha256(path, st.st_size, self._buffer_pool, regular_only=True))
                    if expected is not None and digest != expected:
                        conflict(path, expected, digest)
                    digests.append(digest)
                verify_versions()
                missing: list[Path] = []
                parent = dst.parent
                while not parent.exists() and parent != parent.parent:
                    missing.append(parent)
                    parent = parent.parent
                if not parent.is_dir():
                    raise NotADirectoryError(str(parent))
                if missing and not options.create_parents:
                    raise FileNotFoundError(str(dst.parent))
                count = len(missing)
                epoch = 0
                if not options.preview:
                    epoch = self._visibility_barrier.begin_write()
                    try:
                        count = 0
                        for directory in reversed(missing):
                            try:
                                directory.mkdir()
                                count += 1
                            except FileExistsError:
                                if not directory.is_dir():
                                    raise
                        verify_versions()
                        if dst_st is None:
                            rename_absent(src, dst)
                        else:
                            replace_file(src, dst)
                        self._read_cache.invalidate(src_key)
                        self._read_cache.invalidate(dst_key)
                    finally:
                        self._visibility_barrier.end_write(epoch)
                result = VersionedMoveResult(digests[0], digests[1] if dst_st is not None else None,
                                             count, not options.preview, epoch)
                return result, lock.lock_wait_ms, 0, (time.perf_counter() - started) * 1000

    async def atomic_update(
        self, path: str | Path, transform: Callable[[Path, IO[bytes]], FileUpdatePlan[_T]], *,
        validate_target: Callable[[Path], None] | None = None, bounded_transform: bool = False,
        on_missing: Callable[[Path], FileUpdatePlan[_T]] | None = None, replace_entry: bool = False,
        options: AtomicWriteOptions | None = None, ctx: CallContext | None = None,
    ) -> _T:
        opts = options or AtomicWriteOptions()
        if opts.require_absent:
            raise ValueError('require_absent is for atomic_write, not a read-modify-write operation')
        context = ctx or CallContext()
        entry = None
        if replace_entry:
            raw = Path(path)
            # Share only the lookup, never a transform or its receipt. Keep raw spellings
            # distinct (particularly '..' after a link), and revalidate on the writing worker.
            entry, _ = await self._singleflight.do(
                ('resolve-entry', asyncio.get_running_loop(), str(raw), context),
                lambda: self._point_metadata(raw, 'point.resolve_update_entry', partial(_update_entry_path, raw), context),
            )
        work = partial(self._update_sync, path, transform, validate_target, opts, on_missing, entry)
        return await self._guarded_mutation(entry or path, 'point.atomic_update', context, work,
                                            'fast' if bounded_transform else 'scan')

    def _update_sync(
        self, path: str | Path, transform: Callable[[Path, IO[bytes]], FileUpdatePlan[_T]],
        validate_target: Callable[[Path], None] | None, options: AtomicWriteOptions,
        on_missing: Callable[[Path], FileUpdatePlan[_T]] | None, entry: Path | None,
        handoff: Future[None], op_id: str, pool: PoolKind,
    ) -> tuple[_T, float, int, float] | None:
        raw = Path(path)
        destination = entry if entry is not None else resolve_path(raw)
        key = _canonical_key_from_resolved(destination)
        with self._path_locks.lease(key, timeout_ms=self._config.path_lock_timeout_ms) as lock:
            self._telemetry.inflight.update(op_id, phase='executing')
            started = time.perf_counter()

            def checked_source() -> Path:
                if entry is not None and _update_entry_path(raw) != entry:
                    raise ConcurrencyConflictError(str(raw), message='Update directory entry changed while waiting')
                current = resolve_path(raw)
                if entry is None and current != destination:
                    raise ConcurrencyConflictError(str(raw), message='Update path changed while waiting')
                self._path_policy.validate_path(raw, destination, 'atomic_write')
                self._path_policy.validate_path(raw, current, 'read')
                if validate_target is not None:
                    validate_target(destination)
                return current

            resolved = checked_source()
            try:
                before = resolved.stat()
            except FileNotFoundError:
                if on_missing is None:
                    raise
                before = None
            if before is not None and not stat.S_ISREG(before.st_mode):
                raise NotRegularFileError(str(resolved))

            def verify_version() -> None:
                if checked_source() != resolved:
                    raise ConcurrencyConflictError(str(raw), message='Update source changed during transformation')
                try:
                    current = _version(resolved.stat())
                except FileNotFoundError:
                    current = None
                if current != (_version(before) if before is not None else None):
                    self._telemetry.record_cas_conflict()
                    raise ConcurrencyConflictError(str(resolved), message='Update target changed during transformation')

            data = _small_version(resolved, before) if pool == 'fast' and before is not None else None
            if pool == 'fast' and before is not None and data is None:
                return None
            if not handoff.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            scope = options.worker_scope(destination) if options.worker_scope else nullcontext()
            with scope:
                if before is None:
                    assert on_missing is not None
                    plan = on_missing(destination)
                else:
                    with (io.BytesIO(data) if data is not None else
                          _open_read_shared(resolved, regular_only=True, prior_stat=before)) as source:
                        plan = transform(resolved, source)
                retries = 0
                if plan.replacement is None:
                    verify_version()
                else:
                    self._ensure_min_free_disk_bytes(destination, len(plan.replacement))
                    if before is None:
                        verify_version()  # do not create directories for a path that changed in the callback

                    def verify_publication() -> None:
                        if options.validate_before_publish is not None:
                            options.validate_before_publish(destination)
                        verify_version()

                    _, _, retries, _ = self._commit_resolved_write(destination, plan.replacement, None, None,
                        Durability.STRICT_ATOMIC, before is None, op_id, options.mode,
                        require_absent=before is None and destination == resolved,
                        held_lock=lock, before_publish=verify_publication, need_receipt=False)
                    if plan.on_committed is not None:
                        plan.on_committed()
                return plan.result, lock.lock_wait_ms, retries, (time.perf_counter() - started) * 1000

    async def atomic_delete(
        self,
        path: str | Path,
        *,
        expected_sha256: str | None = None,
        options: VersionedDeleteOptions | None = None,
        ctx: CallContext | None = None,
    ) -> DeleteResult:
        context = ctx or CallContext()
        if options is None:
            return await self._routed_mutation(path, 'point.atomic_delete', context,
                lambda op_id, pool: self._atomic_delete_sync(path, expected_sha256, op_id), 'fast')

        def attempt(handoff: Future[None], op_id: str, pool: PoolKind):
            return self._versioned_delete_sync(path, expected_sha256, op_id, options, handoff, pool)

        return await self._guarded_mutation(path, 'point.atomic_delete', context, attempt, 'fast')

    async def _guarded_mutation(
        self, path: str | Path, operation: str, context: CallContext,
        work: Callable[[Future[None], str, PoolKind], tuple[_T, float, int, float] | None], pool: PoolKind,
        *, other_paths: tuple[str | Path, ...] = (), payload_bytes: int = 0,
    ) -> _T:
        # A claimed worker owns its slot and path locks even after caller cancellation.
        handoff: Future[None] = Future()
        job = asyncio.create_task(self._routed_mutation(path, operation, context, partial(work, handoff), pool,
                                                        other_paths=other_paths, payload_bytes=payload_bytes))
        try:
            return await asyncio.shield(job)
        except asyncio.CancelledError:
            if handoff.cancel():
                job.cancel()
            job.add_done_callback(lambda task: None if task.cancelled() else task.exception())
            raise

    async def _routed_mutation(
        self, path: str | Path, operation: str, context: CallContext,
        attempt: Callable[[str, PoolKind], tuple[_T, float, int, float] | None], pool: PoolKind,
        *, other_paths: tuple[str | Path, ...] = (), payload_bytes: int = 0,
    ) -> _T:
        op_id = self._telemetry.inflight.start(
            track="point_write",
            operation=operation,
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="path_lock_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        lock_wait_ms = 0.0
        async_lock_wait_ms = 0.0
        exec_ms = 0.0
        retries = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._path_locks.async_lease(
                path, *other_paths,
                timeout_ms=self._config.path_lock_timeout_ms,
            ) as async_lock_info:
                async_lock_wait_ms = async_lock_info.lock_wait_ms
                while True:
                    self._telemetry.inflight.update(op_id, phase='fair_wait')
                    scheduler = self._scheduler if pool == 'fast' else self._scan_scheduler
                    async with scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                        fair_wait_ms += fw
                        self._telemetry.inflight.update(op_id, phase='pool_wait')
                        result = await self._driver.submit(pool, partial(attempt, op_id, pool), on_started=lambda thr:
                            self._telemetry.inflight.update(op_id, phase='path_lock_wait', worker_thread=thr))
                    pool_wait_ms += result.pool_queue_wait_ms
                    if result.value is not None:
                        receipt, sync_wait, retries, duration = result.value
                        lock_wait_ms = async_lock_wait_ms + sync_wait
                        exec_ms += duration
                        return receipt
                    # A bounded attempt can request exactly one scan, never a retry loop.
                    if pool != 'fast':
                        raise RuntimeError('Unbounded mutation did not return a result')
                    exec_ms += result.os_syscall_exec_ms
                    pool = 'scan'
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            if lock_wait_ms == 0.0:
                lock_wait_ms = async_lock_wait_ms
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_write",
                operation=operation,
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=payload_bytes,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=lock_wait_ms,
                os_syscall_exec_ms=exec_ms,
                win_retry_count=retries,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name=f'file-{pool}',
            )

    def _versioned_delete_sync(
        self, path: str | Path, expected: str | None, op_id: str, options: VersionedDeleteOptions,
        handoff: Future[None] | None, pool: PoolKind,
    ) -> tuple[DeleteResult, float, int, float] | None:
        raw = Path(path)
        resolved = resolve_path(raw)
        key = _canonical_key_from_resolved(resolved)
        with self._path_locks.lease(key, timeout_ms=self._config.path_lock_timeout_ms) as lock:
            self._telemetry.inflight.update(op_id, phase='executing')
            started = time.perf_counter()
            def check() -> None:
                self._path_policy.validate_path(raw, resolved, 'atomic_delete')
                if options.validate_target:
                    options.validate_target(resolved)
            check()
            before = resolved.stat()
            small = _small_version(resolved, before) if pool == 'fast' else None
            if pool == 'fast' and small is None:
                return None
            if handoff is None or not handoff.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            with options.worker_scope(resolved) if options.worker_scope else nullcontext():
                digest = (hashlib.sha256(small).hexdigest() if small is not None else
                          _compute_file_sha256(resolved, before.st_size, self._buffer_pool, regular_only=True))
                check()
                after = resolved.stat()
                if _version(before) != _version(after):
                    self._telemetry.record_cas_conflict()
                    raise ConcurrencyConflictError(str(resolved), expected_sha256=expected,
                                                   message='Delete target changed during digest')
                if expected is not None and digest != expected:
                    self._telemetry.record_cas_conflict()
                    raise ConcurrencyConflictError(str(resolved), expected_sha256=expected, actual_sha256=digest)
                epoch = retries = 0
                if not options.preview:
                    epoch = self._visibility_barrier.begin_write()
                    try:
                        retries = _unlink_with_windows_retry(resolved, self._config.windows_replace_retry_delays_ms)
                        self._read_cache.invalidate(key)
                        if retries:
                            self._telemetry.record_win_retry(retries)
                    finally:
                        self._visibility_barrier.end_write(epoch)
                receipt = DeleteResult(str(resolved), not options.preview, epoch, digest)
                return receipt, lock.lock_wait_ms, retries, (time.perf_counter() - started) * 1000

    def _atomic_delete_sync(
        self,
        path: str | Path,
        expected_sha256: str | None,
        op_id: str,
    ) -> tuple[DeleteResult, float, int, float]:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "atomic_delete")
        canon_key = _canonical_key_from_resolved(resolved)

        with self._path_locks.lease(canon_key, timeout_ms=self._config.path_lock_timeout_ms) as lock_info:
            self._telemetry.inflight.update(op_id, phase="executing")
            syscall_t0 = time.perf_counter()
            epoch = self._visibility_barrier.begin_write()
            try:
                self._verify_cas_locked(
                    resolved,
                    expected_sha256=expected_sha256,
                    expected_mtime_ns=None,
                )
                retries = 0
                deleted = True
                try:
                    retries = _unlink_with_windows_retry(
                        resolved,
                        self._config.windows_replace_retry_delays_ms,
                    )
                except FileNotFoundError:
                    deleted = False
                if retries > 0:
                    self._telemetry.record_win_retry(retries)
                self._read_cache.invalidate(canon_key)
                syscall_ms = (time.perf_counter() - syscall_t0) * 1000.0
                return (
                    DeleteResult(path=str(resolved), deleted=deleted, write_epoch=epoch),
                    lock_info.lock_wait_ms,
                    retries,
                    syscall_ms,
                )
            finally:
                self._visibility_barrier.end_write(epoch)

    async def remove_empty_dir(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> bool:
        """Remove an empty non-symlink directory under PathPolicy and FairScheduler."""
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="point_write",
            operation="point.remove_empty_dir",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        exec_ms = 0.0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                fair_wait_ms = fw
                self._telemetry.inflight.update(op_id, phase="pool_wait")
                driver_res = await self._driver.submit(
                    "fast",
                    self._remove_empty_dir_sync,
                    path,
                    op_id,
                    on_started=lambda thr: self._telemetry.inflight.update(
                        op_id, phase="executing", worker_thread=thr
                    ),
                )
                pool_wait_ms = driver_res.pool_queue_wait_ms
                removed, syscall_ms = driver_res.value
                exec_ms = syscall_ms
                return removed
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_write",
                operation="point.remove_empty_dir",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=0,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_ms,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-fast",
            )

    def _remove_empty_dir_sync(self, path: str | Path, op_id: str) -> tuple[bool, float]:
        self._telemetry.inflight.update(op_id, phase="executing")
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "delete")
        expanded = raw.expanduser()
        if os.path.islink(os.fspath(expanded)):
            raise PathPolicyViolationError(str(raw), "Refusing to remove symlink directory")
        t0 = time.perf_counter()
        if not os.path.lexists(os.fspath(resolved)):
            return False, (time.perf_counter() - t0) * 1000.0
        if not os.path.isdir(os.fspath(resolved)):
            raise NotADirectoryError(f"Target path is not a directory: {resolved}")
        try:
            os.rmdir(os.fspath(resolved))
            removed = True
        except FileNotFoundError:
            removed = False
        except OSError as exc:
            if exc.errno in (errno.ENOTEMPTY, errno.EEXIST) or getattr(exc, "winerror", None) == 145:
                removed = False
            else:
                raise
        return removed, (time.perf_counter() - t0) * 1000.0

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
        """Append raw bytes to a file under canonical path lock and visibility barrier."""
        raw_bytes = bytes(data)
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="point_write",
            operation="point.append_bytes",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="path_lock_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        lock_wait_ms = 0.0
        async_lock_wait_ms = 0.0
        exec_ms = 0.0
        retries = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._path_locks.async_lease(
                path,
                timeout_ms=self._config.path_lock_timeout_ms,
            ) as async_lock_info:
                async_lock_wait_ms = async_lock_info.lock_wait_ms
                self._telemetry.inflight.update(op_id, phase="fair_wait")
                async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                    fair_wait_ms = fw
                    self._telemetry.inflight.update(op_id, phase="pool_wait")
                    driver_res = await self._driver.submit(
                        "fast",
                        self._append_bytes_sync,
                        path,
                        raw_bytes,
                        durability,
                        create_parents,
                        compute_hash,
                        op_id,
                        on_started=lambda thr: self._telemetry.inflight.update(
                            op_id, phase="path_lock_wait", worker_thread=thr
                        ),
                    )
                    pool_wait_ms = driver_res.pool_queue_wait_ms
                    write_res, sync_lock_wait_ms, retries, syscall_ms = driver_res.value
                    lock_wait_ms = async_lock_wait_ms + sync_lock_wait_ms
                    exec_ms = syscall_ms
                    return write_res
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            if lock_wait_ms == 0.0:
                lock_wait_ms = async_lock_wait_ms
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="point_write",
                operation="point.append_bytes",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=len(raw_bytes),
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=lock_wait_ms,
                os_syscall_exec_ms=exec_ms,
                win_retry_count=retries,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-fast",
            )

    def _append_bytes_sync(
        self,
        path: str | Path,
        data: bytes,
        durability: Durability,
        create_parents: bool,
        compute_hash: bool,
        op_id: str,
    ) -> tuple[WriteResult, float, int, float]:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "append_bytes")
        canon_key = _canonical_key_from_resolved(resolved)
        self._ensure_min_free_disk_bytes(resolved, len(data))

        retries = 0
        with self._path_locks.lease(canon_key, timeout_ms=self._config.path_lock_timeout_ms) as lock_info:
            self._telemetry.inflight.update(op_id, phase="executing")
            syscall_t0 = time.perf_counter()
            epoch = self._visibility_barrier.begin_write()
            try:
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0)
                try:
                    fd, retries = _open_append_with_windows_retry(
                        resolved,
                        flags,
                        self._config.windows_replace_retry_delays_ms,
                    )
                except FileNotFoundError:
                    if not create_parents:
                        raise
                    resolved.parent.mkdir(parents=True, exist_ok=True)
                    fd, retries = _open_append_with_windows_retry(
                        resolved,
                        flags,
                        self._config.windows_replace_retry_delays_ms,
                    )
                if retries > 0:
                    self._telemetry.record_win_retry(retries)
                try:
                    if data:
                        view = memoryview(data)
                        pos = 0
                        while pos < len(view):
                            written = os.write(fd, view[pos:])
                            if written <= 0:
                                raise OSError("os.write wrote 0 bytes")
                            pos += written
                    if durability in (Durability.STRICT_ATOMIC, Durability.GROUP_SYNC):
                        _sync_fd(fd)
                    st = os.fstat(fd)
                finally:
                    os.close(fd)

                if (
                    durability == Durability.STRICT_ATOMIC
                    and self._config.fsync_parent_dir
                    and not sys.platform.startswith("win")
                ):
                    dir_fd = os.open(os.fspath(resolved.parent), os.O_RDONLY)
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)

                self._read_cache.invalidate(canon_key)
                file_stat = _stat_from_os(resolved, st)
                digest = hashlib.sha256(data).hexdigest() if compute_hash else ""
                syscall_ms = (time.perf_counter() - syscall_t0) * 1000.0
                return (
                    WriteResult(
                        path=str(resolved),
                        stat=file_stat,
                        sha256=digest,
                        bytes_written=len(data),
                        write_epoch=epoch,
                        retries=retries,
                    ),
                    lock_info.lock_wait_ms,
                    retries,
                    syscall_ms,
                )
            finally:
                self._visibility_barrier.end_write(epoch)
