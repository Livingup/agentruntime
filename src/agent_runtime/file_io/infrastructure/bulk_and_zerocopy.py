"""Track C: Bulk directory scanning, cache-friendly streaming, controlled mmap, and zero-copy transfers."""
from __future__ import annotations

import asyncio
import errno
import mmap
import os
import stat
import sys
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import IO, Any, Literal, TypeVar
from uuid import uuid4

from agent_runtime.file_io.file_io_config import FileIoConfig
from agent_runtime.file_io.file_io_models import CallContext, CopyResult, DirEntryInfo
from agent_runtime.file_io.infrastructure.driver import FileIoDriver
from agent_runtime.file_io.infrastructure.fair_scheduler import FairScheduler
from agent_runtime.file_io.infrastructure.path_locks import (
    CanonicalPathLockRegistry,
    VisibilityBarrier,
)
from agent_runtime.file_io.infrastructure.point_store import (
    _canonical_key_from_resolved,
    _open_read_shared,
    _replace_with_windows_retry,
    _sync_fd,
)
from agent_runtime.file_io.infrastructure.read_accelerator import (
    BufferPool,
    FingerprintLruCache,
)
from agent_runtime.file_io.infrastructure.telemetry import TelemetryRegistry
from agent_runtime.file_io.path_policy import PathPolicy, consume_checked_path, resolve_path, sanitize_path_hint

_T = TypeVar("_T")


def _posix_fadvise_dontneed(fd: int, offset: int = 0, length: int = 0) -> None:
    fadvise = getattr(os, "posix_fadvise", None)
    dontneed = getattr(os, "POSIX_FADV_DONTNEED", None)
    if fadvise is not None and dontneed is not None:
        with suppress(OSError):
            fadvise(fd, offset, length, dontneed)


def _try_reflink_clone(src: Path, dst_tmp: Path) -> bool:
    if sys.platform == "darwin":
        try:
            import ctypes

            libc = ctypes.CDLL("libc.dylib", use_errno=True)
            clonefile = getattr(libc, "clonefile", None)
            if clonefile is not None:
                clonefile.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
                clonefile.restype = ctypes.c_int
                rc = clonefile(os.fsencode(src), os.fsencode(dst_tmp), 0)
                if rc == 0:
                    return True
        except Exception:
            return False
    elif sys.platform.startswith("linux"):
        try:
            import fcntl

            _FICLONE = 0x40049409
            src_fd = os.open(os.fspath(src), os.O_RDONLY)
            try:
                dst_fd = os.open(os.fspath(dst_tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
                try:
                    fcntl.ioctl(dst_fd, _FICLONE, src_fd)
                    return True
                except OSError:
                    with suppress(OSError):
                        os.unlink(os.fspath(dst_tmp))
                finally:
                    os.close(dst_fd)
            finally:
                os.close(src_fd)
        except Exception:
            return False
    return False


def _try_copy_file_range(src_fd: int, dst_fd: int, total_size: int) -> int | None:
    copy_range = getattr(os, "copy_file_range", None)
    if copy_range is None:
        return None
    copied = 0
    try:
        while copied < total_size:
            n = copy_range(src_fd, dst_fd, min(total_size - copied, 16 * 1024 * 1024))
            if n == 0:
                break
            copied += n
        return copied
    except OSError:
        return None


class ReadOnlyMmapHandle:
    """Worker-thread-confined read-only mmap accessor for immutable large files.

    All mapped memory page accesses run inside the ``file-scan`` worker pool so
    major page faults can never stall the main event loop.
    """

    def __init__(
        self,
        *,
        resolved_path: Path,
        stream: IO[bytes],
        mm: mmap.mmap,
        size: int,
        driver: FileIoDriver,
        scheduler: FairScheduler,
        telemetry: TelemetryRegistry,
        ctx: CallContext,
    ) -> None:
        self._path = resolved_path
        self._stream = stream
        self._mmap = mm
        self._size = size
        self._driver = driver
        self._scheduler = scheduler
        self._telemetry = telemetry
        self._ctx = ctx
        self._closed = False

    @property
    def size(self) -> int:
        return self._size

    @property
    def path(self) -> str:
        return str(self._path)

    async def read_slice(self, offset: int, length: int) -> bytes:
        if self._closed:
            raise RuntimeError("ReadOnlyMmapHandle is closed.")
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be >= 0")

        def _slice_sync() -> bytes:
            end = min(self._size, offset + length)
            if offset >= end:
                return b""
            return bytes(self._mmap[offset:end])

        async with self._scheduler.acquire(self._ctx.caller_id, deadline_ms=self._ctx.deadline_ms):
            res = await self._driver.submit("scan", _slice_sync)
            return res.value

    async def find(self, sub: bytes, start: int = 0) -> int:
        if self._closed:
            raise RuntimeError("ReadOnlyMmapHandle is closed.")

        def _find_sync() -> int:
            return self._mmap.find(sub, start)

        async with self._scheduler.acquire(self._ctx.caller_id, deadline_ms=self._ctx.deadline_ms):
            res = await self._driver.submit("scan", _find_sync)
            return res.value

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True

        def _close_sync() -> None:
            with suppress(Exception):
                self._mmap.close()
            with suppress(Exception):
                self._stream.close()

        await self._driver.submit("scan", _close_sync)


def _is_entry_symlink_or_junction(entry: os.DirEntry[str]) -> bool:
    if entry.is_symlink():
        return True
    if os.name == "nt":
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            return True
        return getattr(st, "st_reparse_tag", 0) in (
            getattr(stat, "IO_REPARSE_TAG_SYMLINK", 0xA000000C),
            getattr(stat, "IO_REPARSE_TAG_MOUNT_POINT", 0xA0000003),
        )
    return False


class BulkScanner:
    """Track C bulk directory traversal, streaming reads, and controlled readonly mmap."""

    def __init__(
        self,
        *,
        path_policy: PathPolicy,
        driver: FileIoDriver,
        scheduler: FairScheduler,
        buffer_pool: BufferPool,
        telemetry: TelemetryRegistry,
    ) -> None:
        self._path_policy = path_policy
        self._driver = driver
        self._scheduler = scheduler
        self._buffer_pool = buffer_pool
        self._telemetry = telemetry

    async def read_bounded(self, path: str | Path, max_bytes: int, *, ctx: CallContext | None = None) -> bytes:
        return await self._run_scan(path, 'bulk.read_bounded',
                                    lambda: self._read_bounded_sync(path, max_bytes), ctx)

    async def read_decoded(self, path: str | Path, decode: Callable[[bytes], _T], *, ctx: CallContext | None = None) -> _T:
        return await self._run_scan(path, 'bulk.read_decoded',
                                    lambda: decode(self._read_bounded_sync(path, None)), ctx)

    def _read_bounded_sync(self, path: str | Path, max_bytes: int | None) -> bytes:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, 'read')
        with _open_read_shared(resolved, regular_only=True) as source:
            if max_bytes is None:
                return source.read()
            size = os.fstat(source.fileno()).st_size
            if size > max_bytes:
                raise OSError(errno.EFBIG, 'File exceeds requested byte limit', str(resolved))
            # Allocate for the observed file, not the caller's (possibly much larger) cap.
            first = source.read(size)
            extra = source.read(1)
            if not extra:
                return first
            parts = [first, extra]
            total = len(first) + 1
            while total <= max_bytes:
                chunk = source.read(min(64 * 1024, max_bytes - total + 1))
                if not chunk:
                    return b''.join(parts)
                parts.append(chunk)
                total += len(chunk)
            raise OSError(errno.EFBIG, 'File grew past requested byte limit', str(resolved))

    async def scan_file(
        self, path: str | Path, consume: Callable[[Path, IO[bytes]], _T], *, ctx: CallContext | None = None,
    ) -> _T:
        """Process one regular file on a scan worker, with one seekable handle across rewinds."""
        def scan() -> _T:
            raw = Path(path)
            resolved = resolve_path(raw)
            self._path_policy.validate_path(raw, resolved, 'scan_file')
            with _open_read_shared(resolved, regular_only=True) as stream:
                return consume(resolved, stream)

        return await self._run_scan(path, 'bulk.scan_file', scan, ctx)

    async def scan_path(
        self, path: str | Path, consume: Callable[[Path, Callable[[Path], Path] | None], _T],
        *, ctx: CallContext | None = None,
    ) -> _T:
        """Run a trusted path scanner; restricted policies require validation of each further path."""
        def scan() -> _T:
            return consume_checked_path(self._path_policy, path, consume)

        return await self._run_scan(path, 'bulk.scan_path', scan, ctx)

    async def _run_scan(
        self, path: str | Path, operation: str, scan: Callable[[], _T], ctx: CallContext | None,
    ) -> _T:
        context = ctx or CallContext()
        t0 = time.perf_counter()
        op_id = self._telemetry.inflight.start(
            track="bulk_scan", operation=operation, caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path), phase="fair_wait", trace_id=context.trace_id,
        )
        fair_ms = pool_ms = exec_ms = 0.0
        err_code = None

        try:
            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fair_ms:
                self._telemetry.inflight.update(op_id, phase="pool_wait")
                job = asyncio.create_task(self._driver.submit(
                    "scan", scan, on_started=lambda thread: self._telemetry.inflight.update(
                        op_id, phase="executing", worker_thread=thread,
                    ),
                ))
                # wait() does not cancel the driver future. A running thread cannot be killed;
                # keep the slot and its diagnostic record until the handle has actually closed.
                cancelled = None
                while not job.done():
                    try:
                        await asyncio.wait((job,))
                    except asyncio.CancelledError as exc:
                        cancelled = exc
                try:
                    result = job.result()
                    pool_ms, exec_ms = result.pool_queue_wait_ms, result.os_syscall_exec_ms
                    return result.value
                finally:
                    if cancelled is not None:
                        raise cancelled
        except BaseException as exc:
            err_code = type(exc).__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id, track="bulk_scan", operation=operation, caller_id=context.caller_id,
                trace_id=context.trace_id, parent_span_id=context.span_id, path=str(path),
                size_bytes=0,  # opaque consumer may stop early or reread; no inferred byte count
                fair_queue_wait_ms=fair_ms, pool_queue_wait_ms=pool_ms, path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_ms, total_ms=(time.perf_counter() - t0) * 1000,
                status="error" if err_code else "ok", error_code=err_code, pool_name="file-scan",
            )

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
        if batch_size <= 0:
            raise ValueError("batch_size must be > 0")
        if max_depth is not None and max_depth < 0:
            raise ValueError("max_depth must be >= 0")
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="bulk_scan",
            operation="bulk.iter_dir",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(root),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_total = 0.0
        pool_wait_total = 0.0
        exec_total = 0.0
        total_entries = 0
        status = "ok"
        err_code: str | None = None
        pending_dirs: list[tuple[Path, int]] | None = None
        fold_prune = os.name == "nt" and bool(prune_dir_names)
        prune_folded = frozenset(name.casefold() for name in prune_dir_names) if fold_prune else prune_dir_names
        try:
            while True:
                def _scan_step(
                    dirs_state: list[tuple[Path, int]] | None,
                ) -> tuple[list[DirEntryInfo], list[tuple[Path, int]]]:
                    if dirs_state is None:
                        raw_root = Path(root)
                        resolved_root = resolve_path(raw_root)
                        self._path_policy.validate_path(raw_root, resolved_root, "iter_dir")
                        stack = [(resolved_root, 0)]
                    else:
                        stack = dirs_state  # Owned by this iterator; one worker step at a time.

                    batch: list[DirEntryInfo] = []
                    directories_left = batch_size
                    while stack and len(batch) < batch_size and directories_left:
                        current_dir, depth = stack.pop()
                        directories_left -= 1  # Sparse predicates must still return the scan lane periodically.
                        try:
                            with os.scandir(os.fspath(current_dir)) as it:
                                entries = sorted(it, key=lambda e: e.name)
                        except OSError:
                            continue
                        sub_dirs: list[tuple[Path, int]] = []
                        for entry in entries:
                            entry_path = Path(entry.path)
                            try:
                                is_sym = _is_entry_symlink_or_junction(entry)
                                is_dir = entry.is_dir(follow_symlinks=False)
                                is_file = entry.is_file(follow_symlinks=False)
                                size: int | None = None
                                mtime_ns: int | None = None
                                if is_file:
                                    st = entry.stat(follow_symlinks=False)
                                    size = int(st.st_size)
                                    mtime_ns = int(st.st_mtime_ns)
                            except OSError:
                                continue
                            info = DirEntryInfo(
                                path=str(entry_path),
                                name=entry.name,
                                is_file=is_file,
                                is_dir=is_dir,
                                is_symlink=is_sym,
                                size=size,
                                mtime_ns=mtime_ns,
                            )
                            if predicate is None or predicate(info):
                                batch.append(info)
                            pruned = (
                                entry.name.casefold() in prune_folded
                                if fold_prune
                                else entry.name in prune_dir_names
                            )
                            if (is_dir and not is_sym and not pruned
                                    and (max_depth is None or depth < max_depth)):
                                sub_dirs.append((entry_path, depth + 1))
                        # Preserve lexicographical DFS order.
                        for sub in reversed(sub_dirs):
                            stack.append(sub)
                    return batch, stack

                async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                    fair_wait_total += fw
                    self._telemetry.inflight.update(op_id, phase="pool_wait")
                    res = await self._driver.submit(
                        "scan",
                        _scan_step,
                        pending_dirs,
                        on_started=lambda thr: self._telemetry.inflight.update(
                            op_id, phase="executing", worker_thread=thr
                        ),
                    )
                    pool_wait_total += res.pool_queue_wait_ms
                    exec_total += res.os_syscall_exec_ms
                    batch, pending_dirs = res.value
                if batch:
                    total_entries += len(batch)
                    yield batch
                if not pending_dirs:
                    break
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="bulk_scan",
                operation="bulk.iter_dir",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(root),
                size_bytes=total_entries,
                fair_queue_wait_ms=fair_wait_total,
                pool_queue_wait_ms=pool_wait_total,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_total,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-scan",
            )

    async def stream_read(
        self,
        path: str | Path,
        *,
        chunk_size: int = 256 * 1024,
        dont_need_cache: bool = True,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[memoryview]:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be > 0")
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="bulk_scan",
            operation="bulk.stream_read",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_total = 0.0
        pool_wait_total = 0.0
        exec_total = 0.0
        total_bytes = 0
        status = "ok"
        err_code: str | None = None
        stream_holder: dict[str, IO[bytes] | None] = {"stream": None}
        try:
            def _open_sync() -> IO[bytes]:
                raw = Path(path)
                resolved = resolve_path(raw)
                self._path_policy.validate_path(raw, resolved, "stream_read")
                return _open_read_shared(resolved)

            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                fair_wait_total += fw
                res = await self._driver.submit("scan", _open_sync)
                pool_wait_total += res.pool_queue_wait_ms
                exec_total += res.os_syscall_exec_ms
                stream_holder["stream"] = res.value

            offset = 0
            while True:
                def _read_chunk_sync() -> bytes:
                    s = stream_holder["stream"]
                    assert s is not None
                    buf = self._buffer_pool.acquire(chunk_size)
                    try:
                        view = memoryview(buf)[:chunk_size]
                        n = s.readinto(view)  # type: ignore[attr-defined]
                        if not n:
                            return b""
                        if dont_need_cache:
                            _posix_fadvise_dontneed(s.fileno(), offset, n)
                        return bytes(view[:n])
                    finally:
                        self._buffer_pool.release(buf)

                async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                    fair_wait_total += fw
                    res = await self._driver.submit(
                        "scan",
                        _read_chunk_sync,
                        on_started=lambda thr: self._telemetry.inflight.update(
                            op_id, phase="executing", worker_thread=thr
                        ),
                    )
                    pool_wait_total += res.pool_queue_wait_ms
                    exec_total += res.os_syscall_exec_ms
                    chunk: bytes = res.value

                if not chunk:
                    break
                offset += len(chunk)
                total_bytes += len(chunk)
                yield memoryview(chunk)
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            s = stream_holder["stream"]
            if s is not None:
                def _close_sync() -> None:
                    with suppress(Exception):
                        if dont_need_cache:
                            _posix_fadvise_dontneed(s.fileno(), 0, 0)
                        s.close()

                with suppress(Exception):
                    await self._driver.submit("scan", _close_sync)
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="bulk_scan",
                operation="bulk.stream_read",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=total_bytes,
                fair_queue_wait_ms=fair_wait_total,
                pool_queue_wait_ms=pool_wait_total,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_total,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-scan",
            )

    @asynccontextmanager
    async def open_readonly_mmap(
        self,
        path: str | Path,
        *,
        ctx: CallContext | None = None,
    ) -> AsyncIterator[ReadOnlyMmapHandle]:
        context = ctx or CallContext()

        def _open_mmap_sync() -> ReadOnlyMmapHandle:
            raw = Path(path)
            resolved = resolve_path(raw)
            self._path_policy.validate_path(raw, resolved, "open_readonly_mmap")
            stream = _open_read_shared(resolved)
            try:
                size = os.fstat(stream.fileno()).st_size
                if size == 0:
                    raise ValueError(f"Cannot mmap empty file: {resolved}")
                mm = mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ)
            except BaseException:
                stream.close()
                raise
            return ReadOnlyMmapHandle(
                resolved_path=resolved,
                stream=stream,
                mm=mm,
                size=int(size),
                driver=self._driver,
                scheduler=self._scheduler,
                telemetry=self._telemetry,
                ctx=context,
            )

        async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms):
            res = await self._driver.submit("scan", _open_mmap_sync)
            handle: ReadOnlyMmapHandle = res.value
        try:
            yield handle
        finally:
            await handle.aclose()


class ZeroCopyOps:
    """Track C kernel zero-copy transfers and CoW file clones."""

    def __init__(
        self,
        *,
        config: FileIoConfig,
        path_policy: PathPolicy,
        driver: FileIoDriver,
        scheduler: FairScheduler,
        path_locks: CanonicalPathLockRegistry,
        visibility_barrier: VisibilityBarrier,
        read_cache: FingerprintLruCache,
        buffer_pool: BufferPool,
        telemetry: TelemetryRegistry,
    ) -> None:
        self._config = config
        self._path_policy = path_policy
        self._driver = driver
        self._scheduler = scheduler
        self._path_locks = path_locks
        self._visibility_barrier = visibility_barrier
        self._read_cache = read_cache
        self._buffer_pool = buffer_pool
        self._telemetry = telemetry

    async def fast_copy(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        prefer_cow_clone: bool = True,
        create_parents: bool = True,
        ctx: CallContext | None = None,
    ) -> CopyResult:
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="zerocopy",
            operation="zerocopy.fast_copy",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(dst),
            phase="path_lock_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        lock_wait_ms = 0.0
        async_lock_wait_ms = 0.0
        exec_ms = 0.0
        copied_bytes = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._path_locks.async_lease(
                dst,
                timeout_ms=self._config.path_lock_timeout_ms,
            ) as async_lock_info:
                async_lock_wait_ms = async_lock_info.lock_wait_ms
                self._telemetry.inflight.update(op_id, phase="fair_wait")
                async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                    fair_wait_ms = fw
                    self._telemetry.inflight.update(op_id, phase="pool_wait")
                    driver_res = await self._driver.submit(
                        "scan",
                        self._fast_copy_sync,
                        src,
                        dst,
                        prefer_cow_clone,
                        create_parents,
                        op_id,
                        on_started=lambda thr: self._telemetry.inflight.update(
                            op_id, phase="path_lock_wait", worker_thread=thr
                        ),
                    )
                    pool_wait_ms = driver_res.pool_queue_wait_ms
                    copy_res, sync_lock_wait_ms, exec_ms = driver_res.value
                    lock_wait_ms = async_lock_wait_ms + sync_lock_wait_ms
                    copied_bytes = copy_res.bytes_copied
                    self._telemetry.record_zerocopy_bytes(copy_res.mode, copied_bytes)
                    return copy_res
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
                track="zerocopy",
                operation="zerocopy.fast_copy",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(dst),
                size_bytes=copied_bytes,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=lock_wait_ms,
                os_syscall_exec_ms=exec_ms,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-scan",
            )

    def _fast_copy_sync(
        self,
        src: str | Path,
        dst: str | Path,
        prefer_cow_clone: bool,
        create_parents: bool,
        op_id: str,
    ) -> tuple[CopyResult, float, float]:
        raw_src = Path(src)
        raw_dst = Path(dst)
        res_src = resolve_path(raw_src)
        res_dst = resolve_path(raw_dst)
        self._path_policy.validate_path(raw_src, res_src, "fast_copy_src")
        self._path_policy.validate_path(raw_dst, res_dst, "fast_copy_dst")
        dst_key = _canonical_key_from_resolved(res_dst)

        with self._path_locks.lease(dst_key, timeout_ms=self._config.path_lock_timeout_ms) as lock_info:
            self._telemetry.inflight.update(op_id, phase="executing")
            syscall_t0 = time.perf_counter()
            epoch = self._visibility_barrier.begin_write()
            tmp_path: Path | None = None
            try:
                if create_parents:
                    res_dst.parent.mkdir(parents=True, exist_ok=True)
                src_size = int(os.stat(os.fspath(res_src)).st_size)
                tmp_path = res_dst.parent / f".{res_dst.name}.fio.{uuid4().hex[:10]}.tmp"
                mode: Literal["reflink", "copy_file_range", "buffered"] = "buffered"

                if prefer_cow_clone and _try_reflink_clone(res_src, tmp_path):
                    mode = "reflink"
                else:
                    with _open_read_shared(res_src) as src_stream:
                        src_fd = src_stream.fileno()
                        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                        dst_fd = os.open(os.fspath(tmp_path), flags, 0o644)
                        try:
                            cfr = _try_copy_file_range(src_fd, dst_fd, src_size)
                            if cfr is not None:
                                mode = "copy_file_range"
                            else:
                                buf = self._buffer_pool.acquire(min(max(src_size, 4096), 1048576))
                                try:
                                    while True:
                                        n = src_stream.readinto(buf)  # type: ignore[attr-defined]
                                        if not n:
                                            break
                                        view = memoryview(buf)[:n]
                                        pos = 0
                                        while pos < n:
                                            w = os.write(dst_fd, view[pos:])
                                            if w <= 0:
                                                raise OSError("os.write wrote 0 bytes")
                                            pos += w
                                finally:
                                    self._buffer_pool.release(buf)
                            _sync_fd(dst_fd)
                        finally:
                            os.close(dst_fd)

                retries = _replace_with_windows_retry(
                    tmp_path,
                    res_dst,
                    self._config.windows_replace_retry_delays_ms,
                )
                tmp_path = None
                if retries > 0:
                    self._telemetry.record_win_retry(retries)
                self._read_cache.invalidate(dst_key)
                syscall_ms = (time.perf_counter() - syscall_t0) * 1000.0
                return (
                    CopyResult(
                        src=str(res_src),
                        dst=str(res_dst),
                        bytes_copied=src_size,
                        mode=mode,
                    ),
                    lock_info.lock_wait_ms,
                    syscall_ms,
                )
            finally:
                if tmp_path is not None:
                    with suppress(OSError):
                        tmp_path.unlink(missing_ok=True)
                self._visibility_barrier.end_write(epoch)

    async def send_to_socket(
        self,
        path: str | Path,
        sock: Any,
        *,
        offset: int = 0,
        length: int | None = None,
        ctx: CallContext | None = None,
    ) -> int:
        if offset < 0 or (length is not None and length < 0):
            raise ValueError("offset and length must be >= 0")
        context = ctx or CallContext()
        op_id = self._telemetry.inflight.start(
            track="zerocopy",
            operation="zerocopy.send_to_socket",
            caller_id=context.caller_id,
            path_hint=sanitize_path_hint(path),
            phase="fair_wait",
            trace_id=context.trace_id,
        )
        t0 = time.perf_counter()
        fair_wait_ms = 0.0
        pool_wait_ms = 0.0
        exec_ms = 0.0
        sent_bytes = 0
        status = "ok"
        err_code: str | None = None
        try:
            async with self._scheduler.acquire(context.caller_id, deadline_ms=context.deadline_ms) as fw:
                fair_wait_ms = fw
                res = await self._driver.submit(
                    "scan",
                    self._send_to_socket_sync,
                    path,
                    sock,
                    offset,
                    length,
                    on_started=lambda thr: self._telemetry.inflight.update(
                        op_id, phase="executing", worker_thread=thr
                    ),
                )
                pool_wait_ms = res.pool_queue_wait_ms
                exec_ms = res.os_syscall_exec_ms
                sent_bytes = int(res.value)
                self._telemetry.record_zerocopy_bytes("sendfile", sent_bytes)
                return sent_bytes
        except BaseException as exc:
            status = "error"
            err_code = exc.__class__.__name__
            raise
        finally:
            self._telemetry.inflight.finish(op_id)
            self._telemetry.record_operation(
                op_id=op_id,
                track="zerocopy",
                operation="zerocopy.send_to_socket",
                caller_id=context.caller_id,
                trace_id=context.trace_id,
                parent_span_id=context.span_id,
                path=str(path),
                size_bytes=sent_bytes,
                fair_queue_wait_ms=fair_wait_ms,
                pool_queue_wait_ms=pool_wait_ms,
                path_lock_wait_ms=0.0,
                os_syscall_exec_ms=exec_ms,
                total_ms=(time.perf_counter() - t0) * 1000.0,
                status=status,
                error_code=err_code,
                pool_name="file-scan",
            )

    def _send_to_socket_sync(
        self,
        path: str | Path,
        sock: Any,
        offset: int,
        length: int | None,
    ) -> int:
        raw = Path(path)
        resolved = resolve_path(raw)
        self._path_policy.validate_path(raw, resolved, "send_to_socket")
        with _open_read_shared(resolved) as stream:
            file_size = int(os.fstat(stream.fileno()).st_size)
            remaining = max(0, file_size - offset) if length is None else min(length, max(0, file_size - offset))
            if remaining == 0:
                return 0
            sendfile = getattr(os, "sendfile", None)
            if sendfile is not None and hasattr(sock, "fileno"):
                try:
                    sent = 0
                    cur_off = offset
                    sock_fd = sock.fileno()
                    in_fd = stream.fileno()
                    while sent < remaining:
                        n = sendfile(sock_fd, in_fd, cur_off, remaining - sent)
                        if n == 0:
                            break
                        sent += n
                        cur_off += n
                    return sent
                except OSError:
                    pass
            if offset > 0:
                stream.seek(offset)
            sent = 0
            buf = self._buffer_pool.acquire(min(remaining, 262144))
            try:
                while sent < remaining:
                    view = memoryview(buf)[: min(len(buf), remaining - sent)]
                    n = stream.readinto(view)  # type: ignore[attr-defined]
                    if not n:
                        break
                    sock.sendall(view[:n])
                    sent += n
                return sent
            finally:
                self._buffer_pool.release(buf)
