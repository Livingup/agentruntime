"""Standalone zero-backpressure JSONL writer decoupled from logging and file_io."""
from __future__ import annotations

import atexit
import json
import os
import sys
import threading
import time
import weakref
from collections import deque
from dataclasses import dataclass
from pathlib import Path

from agent_runtime.perf_monitor.perf_monitor_config import PerfWriterConfig, resolve_perf_log_path
from agent_runtime.perf_monitor.perf_monitor_models import (
    PerfRecord,
    PerfSeverity,
    PerfWriterHealthSnapshot,
    sanitize_perf_context,
)

_OPEN_FLAGS = os.O_CREAT | os.O_WRONLY | os.O_APPEND | getattr(os, "O_BINARY", 0)
_HIGH_PRIORITIES = (PerfSeverity.WARNING.value, PerfSeverity.ERROR.value)


@dataclass(slots=True)
class _QueuedEntry:
    seq: int
    record: PerfRecord


def _cleanup_writer_at_exit(ref: weakref.ref[AsyncJsonlPerfWriter]) -> None:
    writer = ref()
    if writer is not None:
        try:
            writer.close(timeout_seconds=1.5)
        except Exception:
            pass


def _write_all_fd(fd: int, data: bytes) -> None:
    view = memoryview(data)
    pos = 0
    while pos < len(view):
        written = os.write(fd, view[pos:])
        if written <= 0:
            raise OSError("os.write returned 0 bytes")
        pos += written


class AsyncJsonlPerfWriter:
    """Bounded async JSONL writer with 10MBx5 rotation, priority shedding, and zero self-backpressure.

    Uses direct POSIX/Win32 file descriptors inside a dedicated daemon writer thread so it
    never depends on the application ``logging`` framework or ``file_io`` channels.
    """

    def __init__(self, config: PerfWriterConfig) -> None:
        self._config = config
        self._enabled = bool(config.enabled)
        self._path: Path | None = (
            Path(config.log_path).expanduser().resolve()
            if config.log_path is not None
            else (resolve_perf_log_path() if self._enabled else None)
        )
        self._is_finalizing = sys.is_finalizing
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._queue: deque[_QueuedEntry] = deque()
        self._progress = threading.Condition(self._lock)

        self._enqueued_seq = 0
        self._completed_seq = 0
        self._written_records_total = 0
        self._written_batches_total = 0
        self._dropped_records_total = 0
        self._write_failures_total = 0
        self._consecutive_failures = 0
        self._rotation_count_total = 0
        self._last_flush_ms = 0.0
        self._last_error: str | None = None
        self._backoff_until_mono = 0.0

        self._fd: int | None = None
        self._current_bytes = 0
        self._closed = False
        self._stop_requested = False
        self._writer_thread: threading.Thread | None = None

        atexit.register(_cleanup_writer_at_exit, weakref.ref(self))

    @property
    def path(self) -> Path | None:
        return self._path

    def start(self) -> None:
        if not self._enabled:
            return
        with self._lock:
            if not self._closed:
                self._ensure_writer_locked()

    def _ensure_writer_locked(self) -> None:
        if self._writer_thread is not None and self._writer_thread.is_alive():
            return
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="perf-jsonl-writer",
            daemon=True,
        )
        self._writer_thread.start()

    def enqueue(self, record: PerfRecord) -> bool:
        """Non-blocking bounded enqueue; sheds low-priority INFO before WARNING/ERROR."""
        if not self._enabled or self._is_finalizing():
            return False
        should_wake = False
        with self._lock:
            if self._closed:
                return False
            self._ensure_writer_locked()
            if len(self._queue) >= self._config.max_queue_size:
                if record.severity in _HIGH_PRIORITIES and self._evict_oldest_low_priority_locked():
                    pass
                else:
                    self._dropped_records_total += 1
                    return False
            self._enqueued_seq += 1
            self._queue.append(_QueuedEntry(seq=self._enqueued_seq, record=record))
            if len(self._queue) >= self._config.batch_size:
                should_wake = True
        if should_wake:
            self._wake.set()
        return True

    def _evict_oldest_low_priority_locked(self) -> bool:
        for entry in self._queue:
            if entry.record.severity not in _HIGH_PRIORITIES:
                self._queue.remove(entry)
                self._dropped_records_total += 1
                return True
        return False

    def flush(self, *, timeout_seconds: float = 2.0) -> bool:
        if not self._enabled or self._is_finalizing():
            return True
        with self._progress:
            target = self._enqueued_seq
            if self._completed_seq < target and not self._closed:
                self._wake.set()
                self._progress.wait_for(
                    lambda: self._completed_seq >= target or self._closed,
                    timeout=max(0.0, float(timeout_seconds)),
                )
            return self._completed_seq >= target

    def close(self, *, timeout_seconds: float = 2.0) -> None:
        thread: threading.Thread | None
        with self._progress:
            self._closed = True
            self._stop_requested = True
            thread = self._writer_thread
            self._progress.notify_all()
        self._wake.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, float(timeout_seconds)))
        # Only the writer closes its descriptor, even if an OS call outlives this join.

    def health_snapshot(self) -> PerfWriterHealthSnapshot:
        with self._lock:
            return PerfWriterHealthSnapshot(
                enabled=self._enabled,
                log_path=str(self._path) if self._path is not None else None,
                queue_depth=len(self._queue),
                max_queue_size=self._config.max_queue_size,
                written_records_total=self._written_records_total,
                written_batches_total=self._written_batches_total,
                dropped_records_total=self._dropped_records_total,
                write_failures_total=self._write_failures_total,
                consecutive_failures=self._consecutive_failures,
                rotation_count_total=self._rotation_count_total,
                last_flush_ms=round(self._last_flush_ms, 3),
                last_error=self._last_error,
                closed=self._closed,
            )

    def _writer_loop(self) -> None:
        flush_interval_s = self._config.flush_interval_ms / 1000.0
        try:
            while not self._is_finalizing():
                with self._lock:
                    if self._stop_requested and (not self._queue or self._consecutive_failures):
                        break
                    backoff = self._backoff_until_mono - time.perf_counter()
                    if self._queue and backoff <= 0:
                        batch = [self._queue.popleft() for _ in range(min(len(self._queue), self._config.batch_size))]
                    else:
                        batch = []
                    wait_s = min(0.25, backoff if self._queue and backoff > 0 else flush_interval_s)
                if batch:
                    self._flush_entries(batch)
                else:
                    self._wake.wait(timeout=wait_s)
                    self._wake.clear()
        finally:
            with self._progress:
                # Unwritable diagnostics are expendable. Never retry forever during shutdown.
                self._dropped_records_total += len(self._queue)
                self._queue.clear()
                self._progress.notify_all()
            self._close_fd()

    def _flush_entries(self, entries: list[_QueuedEntry]) -> bool:
        if not entries or self._is_finalizing():
            return False
        t0 = time.perf_counter()
        lines: list[str] = []
        valid: list[_QueuedEntry] = []
        for entry in entries:
            try:
                payload = entry.record.to_dict()
                if payload.get("context") is not None:
                    payload["context"] = sanitize_perf_context(payload["context"], max_string_length=self._config.max_string_length)
                lines.append(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
                valid.append(entry)
            except Exception as exc:
                # A permanently unserializable row must not kill the worker or poison later rows.
                with self._lock:
                    self._dropped_records_total += 1
                    self._last_error = f"serialize:{type(exc).__name__}"
        raw_bytes = "".join(lines).encode("utf-8", errors="replace")

        try:
            if raw_bytes:
                self._ensure_fd_open()
                self._maybe_rotate_before_write(len(raw_bytes))
                assert self._fd is not None
                _write_all_fd(self._fd, raw_bytes)
            with self._progress:
                self._current_bytes += len(raw_bytes)
                self._written_records_total += len(valid)
                self._written_batches_total += bool(valid)
                self._consecutive_failures = 0
                self._last_flush_ms = (time.perf_counter() - t0) * 1000.0
                self._completed_seq = entries[-1].seq if self._queue else self._enqueued_seq
                self._progress.notify_all()
            return True
        except Exception as exc:
            self._close_fd()
            err_text = f"{exc.__class__.__name__}: {exc}"[:200]
            with self._lock:
                self._write_failures_total += 1
                self._consecutive_failures += 1
                self._last_error = err_text
                self._backoff_until_mono = time.perf_counter() + self._config.failure_backoff_seconds
                # Re-queue unsent records cleanly bounded by max_queue_size.
                for item in reversed(valid):
                    self._queue.appendleft(item)
                self._trim_queue_locked()
            return False

    def _trim_queue_locked(self) -> None:
        limit = self._config.max_queue_size
        while len(self._queue) > limit:
            if not self._evict_oldest_low_priority_locked():
                self._queue.popleft()
                self._dropped_records_total += 1

    def _ensure_fd_open(self) -> None:
        if self._fd is not None:
            return
        assert self._path is not None
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(os.fspath(self._path), _OPEN_FLAGS, 0o644)
        try:
            st = os.fstat(fd)
            self._current_bytes = int(st.st_size)
        except Exception:
            self._current_bytes = 0
        self._fd = fd

    def _maybe_rotate_before_write(self, incoming_bytes: int) -> None:
        assert self._path is not None
        if self._current_bytes <= 0:
            return
        if (self._current_bytes + incoming_bytes) <= self._config.max_bytes and (
            self._current_bytes < self._config.max_bytes
        ):
            return
        self._close_fd()
        backup_count = self._config.backup_count
        if backup_count == 0:
            if self._path.exists():
                os.unlink(self._path)
        else:
            for idx in range(backup_count - 1, 0, -1):
                src = Path(f"{self._path}.{idx}")
                dst = Path(f"{self._path}.{idx + 1}")
                if src.exists():
                    os.replace(src, dst)
            if self._path.exists():
                os.replace(self._path, Path(f"{self._path}.1"))
        self._current_bytes = 0
        with self._lock:
            self._rotation_count_total += 1
        self._ensure_fd_open()

    def _close_fd(self) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
