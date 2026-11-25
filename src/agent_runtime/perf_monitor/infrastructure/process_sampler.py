"""Zero-third-party-dependency process resource watermark sampler and GC pause tracker."""
from __future__ import annotations

import gc
import os
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

from agent_runtime.perf_monitor.perf_monitor_models import GcPauseStats, ProcessResourceSnapshot


class GcPauseTracker:
    """Non-intrusive GC pause duration tracker backed by gc.callbacks."""

    def __init__(
        self,
        *,
        slow_pause_ms: float = 100.0,
        on_slow_gc: Callable[[float, int], None] | None = None,
    ) -> None:
        self._slow_pause_ms = float(slow_pause_ms)
        self._on_slow_gc = on_slow_gc
        # GC can interrupt this thread while it holds a monitor lock. Never run
        # arbitrary callbacks or re-enter the writer from the collector.
        self._lock = threading.RLock()
        self._pending_slow: dict[int, float] = {}
        self._in_progress: dict[tuple[int, int], float] = {}
        self._pause_count = 0
        self._pause_total_ms = 0.0
        self._pause_max_ms = 0.0
        self._last_pause_ms = 0.0
        self._installed = False
        self._callback_ref = self._handle_gc_callback

    def install(self) -> None:
        with self._lock:
            if self._installed:
                return
            if self._callback_ref not in gc.callbacks:
                gc.callbacks.append(self._callback_ref)
            self._installed = True

    def uninstall(self) -> None:
        with self._lock:
            if not self._installed:
                return
            self._installed = False
            while self._callback_ref in gc.callbacks:
                gc.callbacks.remove(self._callback_ref)
            self._in_progress.clear()
            self._pending_slow.clear()

    def _handle_gc_callback(self, phase: str, info: dict[str, Any]) -> None:
        generation = int(info.get("generation", 0))
        key = (threading.get_ident(), generation)
        now = time.perf_counter()
        if phase == "start":
            with self._lock:
                self._in_progress[key] = now
            return
        if phase == "stop":
            with self._lock:
                started = self._in_progress.pop(key, None)
                if started is None:
                    return
                elapsed_ms = max(0.0, (now - started) * 1000.0)
                self._pause_count += 1
                self._pause_total_ms += elapsed_ms
                self._last_pause_ms = elapsed_ms
                if elapsed_ms > self._pause_max_ms:
                    self._pause_max_ms = elapsed_ms
                if self._on_slow_gc is not None and elapsed_ms >= self._slow_pause_ms:
                    self._pending_slow[generation] = max(elapsed_ms, self._pending_slow.get(generation, 0.0))

    def snapshot(self) -> GcPauseStats:
        c0, c1, c2 = gc.get_count()
        with self._lock:
            pending, self._pending_slow = self._pending_slow, {}
            stats = GcPauseStats(
                gen0_count=c0,
                gen1_count=c1,
                gen2_count=c2,
                pause_count=self._pause_count,
                pause_total_ms=round(self._pause_total_ms, 3),
                pause_max_ms=round(self._pause_max_ms, 3),
                last_pause_ms=round(self._last_pause_ms, 3),
            )
        if self._on_slow_gc is not None:
            for generation, elapsed_ms in pending.items():
                try:
                    self._on_slow_gc(elapsed_ms, generation)
                except Exception:
                    pass
        return stats


class _Win32Readers:
    """Lazy initialized Win32 ctypes handles avoiding psutil requirement on Windows."""

    def __init__(self) -> None:
        import ctypes
        from ctypes import wintypes

        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        self._ctypes = ctypes
        self._wintypes = wintypes
        self._pmc_cls = PROCESS_MEMORY_COUNTERS
        self._kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self._psapi = ctypes.WinDLL("psapi", use_last_error=True)

        self._kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        self._kernel32.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        self._kernel32.GetProcessHandleCount.restype = wintypes.BOOL
        self._psapi.GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(PROCESS_MEMORY_COUNTERS),
            wintypes.DWORD,
        ]
        self._psapi.GetProcessMemoryInfo.restype = wintypes.BOOL

    def read(self) -> tuple[int | None, int | None, int | None]:
        handle = self._kernel32.GetCurrentProcess()
        rss: int | None = None
        priv: int | None = None
        handles: int | None = None

        pmc = self._pmc_cls()
        pmc.cb = self._ctypes.sizeof(self._pmc_cls)
        if self._psapi.GetProcessMemoryInfo(handle, self._ctypes.byref(pmc), pmc.cb):
            rss = int(pmc.WorkingSetSize)
            priv = int(pmc.PagefileUsage)

        hc = self._wintypes.DWORD(0)
        if self._kernel32.GetProcessHandleCount(handle, self._ctypes.byref(hc)):
            handles = int(hc.value)
        return rss, priv, handles


def _read_linux_proc() -> tuple[int | None, int | None, int | None]:
    rss: int | None = None
    priv: int | None = None
    fds: int | None = None
    try:
        with open("/proc/self/status", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        rss = int(parts[1]) * 1024
                elif line.startswith("RssAnon:") or (priv is None and line.startswith("VmData:")):
                    parts = line.split()
                    if len(parts) >= 2:
                        priv = int(parts[1]) * 1024
    except OSError:
        pass
    try:
        fds = len(os.listdir("/proc/self/fd"))
    except OSError:
        pass
    return rss, priv, fds


def _read_posix_fallback() -> tuple[int | None, int | None, int | None]:
    rss: int | None = None
    fds: int | None = None
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)
        # Linux reports KiB, macOS reports bytes.
        rss = int(usage.ru_maxrss) if sys.platform == "darwin" else int(usage.ru_maxrss) * 1024
    except Exception:
        pass
    for fd_dir in ("/dev/fd", "/proc/self/fd"):
        try:
            fds = len(os.listdir(fd_dir))
            break
        except OSError:
            continue
    return rss, None, fds


class ProcessResourceSampler:
    """Cross-platform process memory, CPU%, thread, handle/FD, and GC sampler."""

    def __init__(self, *, gc_tracker: GcPauseTracker | None = None) -> None:
        self._gc_tracker = gc_tracker
        self._lock = threading.Lock()
        self._prev_proc_time: float | None = None
        self._prev_wall_mono: float | None = None
        self._win32: _Win32Readers | None = None
        self._win32_failed = False
        self._asyncio_task_count_provider: Callable[[], int | None] | None = None

    def set_asyncio_task_count_provider(self, provider: Callable[[], int | None] | None) -> None:
        self._asyncio_task_count_provider = provider

    def sample(self) -> ProcessResourceSnapshot:
        now_epoch = time.time()
        rss, priv, handles = self._read_os_resources()
        cpu_pct = self._sample_cpu_percent()
        threads = threading.active_count()
        gc_stats = (
            self._gc_tracker.snapshot()
            if self._gc_tracker is not None
            else GcPauseStats(*gc.get_count(), 0, 0.0, 0.0, 0.0)
        )
        task_count: int | None = None
        if self._asyncio_task_count_provider is not None:
            try:
                task_count = self._asyncio_task_count_provider()
            except Exception:
                task_count = None
        return ProcessResourceSnapshot(
            pid=os.getpid(),
            rss_bytes=rss,
            private_bytes=priv,
            cpu_percent=cpu_pct,
            thread_count=threads,
            open_handles_or_fds=handles,
            gc=gc_stats,
            asyncio_task_count=task_count,
            timestamp=now_epoch,
        )

    def _sample_cpu_percent(self) -> float | None:
        now_mono = time.perf_counter()
        now_proc = time.process_time()
        with self._lock:
            prev_mono = self._prev_wall_mono
            prev_proc = self._prev_proc_time
            self._prev_wall_mono = now_mono
            self._prev_proc_time = now_proc
        if prev_mono is None or prev_proc is None:
            return None
        delta_wall = now_mono - prev_mono
        if delta_wall <= 0:
            return None
        delta_proc = max(0.0, now_proc - prev_proc)
        return round((delta_proc / delta_wall) * 100.0, 2)

    def _read_os_resources(self) -> tuple[int | None, int | None, int | None]:
        rss: int | None = None
        priv: int | None = None
        handles: int | None = None
        if sys.platform.startswith("win"):
            if not self._win32_failed:
                try:
                    if self._win32 is None:
                        self._win32 = _Win32Readers()
                    rss, priv, handles = self._win32.read()
                except Exception:
                    self._win32_failed = True
        elif sys.platform.startswith("linux"):
            rss, priv, handles = _read_linux_proc()
        else:
            rss, priv, handles = _read_posix_fallback()

        if rss is None or handles is None:
            ps_rss, ps_priv, ps_handles = self._try_psutil_fallback()
            if rss is None:
                rss = ps_rss
            if priv is None:
                priv = ps_priv
            if handles is None:
                handles = ps_handles
        return rss, priv, handles

    @staticmethod
    def _try_psutil_fallback() -> tuple[int | None, int | None, int | None]:
        try:
            import psutil

            proc = psutil.Process()
            mem = proc.memory_info()
            rss = int(getattr(mem, "rss", 0))
            priv = int(getattr(mem, "private", getattr(mem, "vms", 0))) or None
            handles: int | None = None
            num_handles = getattr(proc, "num_handles", None)
            if callable(num_handles):
                handles = int(num_handles())
            else:
                num_fds = getattr(proc, "num_fds", None)
                if callable(num_fds):
                    handles = int(num_fds())
            return rss, priv, handles
        except Exception:
            return None, None, None
