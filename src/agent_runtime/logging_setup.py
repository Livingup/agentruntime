from __future__ import annotations

import atexit
import logging
import os
from pathlib import Path
import queue
import sys
import threading
import time
from typing import Any
from uuid import uuid4
import weakref

from agent_runtime.file_io import (
    AppendChannelConfig,
    AppendChannelContract,
    BackpressurePolicy,
    Durability,
    FileIoClosedError,
    FileIoFactory,
    FileIoService,
    SizeRotationPolicy,
)

_DEFAULT_RUNTIME_LOG_LEVEL = "DEBUG"
_RUNTIME_LOG_LEVEL_ENV = "SPREAD_AI_RUNTIME_LOG_LEVEL"
_BACKEND_ERROR_LOG_ENV = "SPREAD_AI_BACKEND_ERROR_LOG"
_DESKTOP_BACKEND_ERROR_LOG_ENV = "SPREAD_AI_DESKTOP_BACKEND_ERROR_LOG"
_DESKTOP_BACKEND_STDERR_LOG_ENV = "SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG"
_DATA_ROOT_ENV = "SPREAD_AI_DATA_ROOT"

_ERROR_LOG_MAX_BYTES = 10 * 1024 * 1024  # 10 MB
_ERROR_LOG_BACKUP_COUNT = 5
_STREAM_LOG_QUEUE_MAX_SIZE = 16384
_STREAM_LOG_BATCH_SIZE = 256
_STREAM_LOG_FLUSH_INTERVAL_SECONDS = 0.015
_STREAM_LOG_IDLE_POLL_SECONDS = 0.25
_NOISY_THIRD_PARTY_LOGGERS = (
    "httpcore",
    "httpx",
    "hpack",
    "urllib3",
    "watchfiles",
    "multipart",
)

_installed_excepthooks = False
_excepthook_lock = threading.Lock()


class _FlushBarrier:
    __slots__ = ("done",)

    def __init__(self) -> None:
        self.done = threading.Event()


class _StopSentinel:
    __slots__ = ()


class _AsyncBufferedStreamHandler(logging.StreamHandler):
    """非阻塞批量缓冲标准流 Handler。

    调用线程仅向有界内存队列投递 LogRecord（不争抢底层 I/O 锁、不在事件循环做磁盘 flush），
    由独立守护线程批量格式化并调用底层流写入。显式调用 flush() / close() 时同步排空队列，
    兼具高吞吐低延迟与确定性的刷盘语义。

    解释器关闭防护：写线程每轮循环与每批落盘前检查 ``sys.is_finalizing()``，关闭期立即
    退出且绝不触碰底层流，避免守护线程在解释器 finalizing 阶段持有底层 ``BufferedWriter``
    锁触发 ``Fatal Python error: _enter_buffered_busy`` 进程崩溃；atexit 钩子在进入致命
    关闭阶段前优雅排空队列并停止写线程。
    """

    def __init__(self, stream: Any = None, *, queue_max_size: int = _STREAM_LOG_QUEUE_MAX_SIZE) -> None:
        super().__init__(stream)
        self._queue: queue.Queue[logging.LogRecord | _FlushBarrier | _StopSentinel] = queue.Queue(
            maxsize=max(int(queue_max_size), 256)
        )
        self._closed = False
        # 解释器 finalizing 期间 sys 模块属性可能被清理，实例属性捕获的底层 C 函数引用始终可用
        self._is_finalizing = sys.is_finalizing
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="runtime-stderr-log-writer",
            daemon=True,
        )
        self._writer_thread.start()
        atexit.register(self._close_on_atexit)

    def _interpreter_finalizing(self) -> bool:
        """解释器是否正在关闭（关闭期对底层流的一切触碰都必须让位）。"""
        try:
            return self._is_finalizing()
        except Exception:
            return True

    def _close_on_atexit(self) -> None:
        """解释器退出钩子：在进入致命关闭阶段前排空队列并停止写线程。"""
        try:
            self._stop_writer()
        except Exception:
            pass

    def _flush_stream_guarded(self) -> None:
        """尽力刷新底层流；解释器关闭阶段任何底层流异常都不允许向外传播。

        直接调用底层流的 flush 而不经过 StreamHandler.flush()：后者需要获取 Handler 锁，
        若调用方（如 logging.shutdown 的「持锁 flush」路径）已持有该锁，写线程的屏障
        处理会互锁到超时；写线程是底层流唯一写者，直接刷新是安全的。
        """
        if self._interpreter_finalizing():
            return
        try:
            stream = self.stream
            if stream is not None and hasattr(stream, "flush"):
                stream.flush()
        except Exception:
            pass

    def _release_pending_barriers(self) -> None:
        """写线程退出前释放所有等待中的 flush 屏障，避免调用方挂满超时。"""
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                break
            if isinstance(item, _FlushBarrier):
                item.done.set()

    def handle(self, record: logging.LogRecord) -> bool:
        if self._closed:
            return False
        if self._interpreter_finalizing():
            # 解释器关闭期：丢弃记录，绝不再入队或触碰底层流
            return False
        if not self.filter(record):
            return False
        if threading.current_thread() is self._writer_thread:
            super().handle(record)
            return True
        try:
            self._queue.put_nowait(record)
        except queue.Full:
            try:
                dropped = self._queue.get_nowait()
                if isinstance(dropped, (_FlushBarrier, _StopSentinel)):
                    self._queue.put_nowait(dropped)
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(record)
            except queue.Full:
                pass
        return True

    def _writer_loop(self) -> None:
        batch: list[logging.LogRecord] = []
        deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
        try:
            while not self._interpreter_finalizing():
                # A full queue can refuse the stop sentinel; closure itself is the stop signal.
                if self._closed:
                    self._drain_remaining_on_stop(batch)
                    return
                # 空闲时也保持有界等待：写线程必须在解释器关闭期 0.25s 内醒来退出
                timeout = max(deadline - time.monotonic(), 0.0) if batch else _STREAM_LOG_IDLE_POLL_SECONDS
                try:
                    item = self._queue.get(timeout=timeout)
                except queue.Empty:
                    self._flush_record_batch(batch)
                    batch.clear()
                    deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
                    continue

                if isinstance(item, _StopSentinel):
                    self._drain_remaining_on_stop(batch)
                    return

                if isinstance(item, _FlushBarrier):
                    while True:
                        try:
                            next_item = self._queue.get_nowait()
                        except queue.Empty:
                            break
                        if isinstance(next_item, _StopSentinel):
                            self._drain_remaining_on_stop(batch)
                            item.done.set()
                            return
                        if isinstance(next_item, _FlushBarrier):
                            self._flush_record_batch(batch)
                            batch.clear()
                            self._flush_stream_guarded()
                            next_item.done.set()
                        else:
                            batch.append(next_item)
                    self._flush_record_batch(batch)
                    batch.clear()
                    self._flush_stream_guarded()
                    item.done.set()
                    deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
                    continue

                if not batch:
                    deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
                batch.append(item)

                while len(batch) < _STREAM_LOG_BATCH_SIZE:
                    try:
                        next_item = self._queue.get_nowait()
                    except queue.Empty:
                        break
                    if isinstance(next_item, _FlushBarrier):
                        self._flush_record_batch(batch)
                        batch.clear()
                        self._flush_stream_guarded()
                        next_item.done.set()
                        deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
                        break
                    if isinstance(next_item, _StopSentinel):
                        self._drain_remaining_on_stop(batch)
                        return
                    batch.append(next_item)

                if len(batch) >= _STREAM_LOG_BATCH_SIZE:
                    self._flush_record_batch(batch)
                    batch.clear()
                    deadline = time.monotonic() + _STREAM_LOG_FLUSH_INTERVAL_SECONDS
        finally:
            # 无论因 StopSentinel 停止还是解释器关闭退出，都释放等待中的 flush 屏障
            self._release_pending_barriers()

    def _drain_remaining_on_stop(self, batch: list[logging.LogRecord]) -> None:
        barriers: list[_FlushBarrier] = []
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                break
            if isinstance(item, _FlushBarrier):
                barriers.append(item)
            elif isinstance(item, logging.LogRecord):
                batch.append(item)
        self._flush_record_batch(batch)
        batch.clear()
        self._flush_stream_guarded()
        for barrier in barriers:
            barrier.done.set()

    def _flush_record_batch(self, records: list[logging.LogRecord]) -> None:
        if not records:
            return
        if self._interpreter_finalizing():
            # 解释器关闭期绝不触碰底层流，宁可丢弃本批记录
            return
        formatted: list[str] = []
        for record in records:
            try:
                formatted.append(self.format(record) + self.terminator)
            except Exception:
                self.handleError(record)
        if not formatted:
            return
        # 写线程是底层流的唯一写者（外部线程仅入队），无需争抢 Handler 锁；
        # 若在锁内等待，logging.shutdown()「持锁调用 flush()」的 barrier 路径会互锁到超时。
        stream = self.stream
        if stream is None:
            return
        try:
            write_batch = getattr(stream, "write_batch", None)
            if callable(write_batch):
                write_batch(formatted)
            else:
                stream.write("".join(formatted))
                self.flush_stream_only()
        except Exception:
            self.handleError(records[-1])

    def flush_stream_only(self) -> None:
        if self.stream and hasattr(self.stream, "flush"):
            try:
                self.stream.flush()
            except (ValueError, OSError):
                pass

    def flush(self) -> None:
        current = threading.current_thread()
        if current is self._writer_thread:
            self._flush_stream_guarded()
            return
        if self._interpreter_finalizing():
            # 关闭期：底层流可能正被解释器 finalizing 接管，任何线程都不得再触碰
            return
        if self._closed or not self._writer_thread.is_alive():
            self._flush_stream_guarded()
            return
        barrier = _FlushBarrier()
        try:
            self._queue.put(barrier, timeout=2.0)
            barrier.done.wait(timeout=5.0)
        except queue.Full:
            self._flush_stream_guarded()

    def close(self) -> None:
        if not self._closed:
            atexit.unregister(self._close_on_atexit)
            self._stop_writer()

    def _stop_writer(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._writer_thread.is_alive() and threading.current_thread() is not self._writer_thread:
            try:
                self._queue.put_nowait(_StopSentinel())
            except queue.Full:
                pass
            self._writer_thread.join(timeout=2.0)
        self._flush_stream_guarded()
        super().close()


class _FileIoAppendErrorHandler(logging.Handler):
    """基于 file_io AppendChannel 的非阻塞、无停顿轮转错误日志 Handler。

    热路径仅将延迟格式化闭包非阻塞投递到 file_io 顺序追加双缓冲通道，
    在后台独立写线程完成格式化与写入，不争抢 Handler 锁且具备解释器退出防护。
    """

    def __init__(
        self,
        log_path: str | Path,
        *,
        max_bytes: int = _ERROR_LOG_MAX_BYTES,
        backup_count: int = _ERROR_LOG_BACKUP_COUNT,
        file_io_service: FileIoService | None = None,
    ) -> None:
        super().__init__()
        resolved_path = Path(log_path).expanduser().resolve()
        resolved_path.parent.mkdir(parents=True, exist_ok=True)
        resolved_path.touch(exist_ok=True)
        self.baseFilename = str(resolved_path)
        self._is_finalizing = sys.is_finalizing
        rotation = SizeRotationPolicy(max_bytes=max_bytes, backup_count=backup_count) if max_bytes > 0 else None
        config = AppendChannelConfig(
            channel_id=f"runtime-error-log-{uuid4().hex[:8]}",
            durability=Durability.BUFFERED,
            backpressure=BackpressurePolicy.DROP_NEWEST,
            buffer_size_bytes=64 * 1024,
            max_pending_buffers=8,
            flush_interval_ms=50,
            rotation=rotation,
            create_parents=True,
        )
        self._channel: AppendChannelContract
        if file_io_service is None:
            self._channel = FileIoFactory.create_standalone_append_channel(resolved_path, config)
            self._release_channel = weakref.finalize(self, self._channel.close_sync)
        else:
            self._channel = file_io_service.open_append_channel_sync(resolved_path, config)
            self._release_channel = weakref.finalize(
                self, file_io_service.close_append_channel_sync, self._channel.channel_id,
            )

    def _interpreter_finalizing(self) -> bool:
        try:
            return self._is_finalizing()
        except Exception:
            return True

    def handle(self, record: logging.LogRecord) -> bool:
        if self._closed or self._interpreter_finalizing():
            return False
        if not self.filter(record):
            return False
        self.emit(record)
        return True

    def emit(self, record: logging.LogRecord) -> None:
        if self._closed or self._interpreter_finalizing():
            return
        formatter = self.formatter
        try:
            def _render(_record=record, _formatter=formatter) -> bytes:
                text = (
                    _formatter.format(_record)
                    if _formatter is not None
                    else logging._defaultFormatter.format(_record)
                )
                return (text + "\n").encode("utf-8", errors="replace")

            self._channel.try_append(_render)
        except (FileIoClosedError, Exception):
            pass

    def flush(self) -> None:
        if self._closed or self._interpreter_finalizing():
            return
        try:
            self._channel.flush_sync(sync=False, timeout_seconds=5.0)
        except (FileIoClosedError, Exception):
            pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._release_channel()
        except Exception:
            pass
        super().close()


def resolve_error_log_path() -> Path:
    """解析系统错误日志（backend-error.log）的标准存储路径。

    解析优先级：
    1. SPREAD_AI_BACKEND_ERROR_LOG 或 SPREAD_AI_DESKTOP_BACKEND_ERROR_LOG 显式配置；
    2. SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG 所在目录同级的 backend-error.log；
    3. ${SPREAD_AI_DATA_ROOT:-~/.spread-ai}/logs/backend-error.log 兜底路径。
    """
    for env_var in (_BACKEND_ERROR_LOG_ENV, _DESKTOP_BACKEND_ERROR_LOG_ENV):
        val = os.getenv(env_var)
        if val and val.strip():
            return Path(val.strip()).resolve()

    stderr_env = os.getenv(_DESKTOP_BACKEND_STDERR_LOG_ENV)
    if stderr_env and stderr_env.strip():
        return (Path(stderr_env.strip()).resolve().parent / "backend-error.log").resolve()

    data_root = os.getenv(_DATA_ROOT_ENV, "~/.spread-ai")
    return (Path(data_root).expanduser().resolve() / "logs" / "backend-error.log").resolve()


def get_runtime_log_level() -> int:
    """获取后端通用运行日志级别（默认 DEBUG）。"""
    configured_level = os.getenv(_RUNTIME_LOG_LEVEL_ENV, _DEFAULT_RUNTIME_LOG_LEVEL).strip().upper()
    level = logging.getLevelName(configured_level)
    if isinstance(level, int):
        return level
    return logging.DEBUG


def install_unhandled_exception_hooks(logger: logging.Logger | None = None) -> None:
    """全局注册未捕获异常钩子，确保任意未捕获的全局崩溃或线程异常均被记录到 ERROR 日志。"""
    global _installed_excepthooks
    with _excepthook_lock:
        if _installed_excepthooks:
            return
        _installed_excepthooks = True

    target_logger = logger or logging.getLogger("agent_runtime.system")
    original_excepthook = sys.excepthook

    def _sys_excepthook(exc_type: type[BaseException], exc_value: BaseException, exc_traceback: Any) -> None:
        if issubclass(exc_type, KeyboardInterrupt):
            original_excepthook(exc_type, exc_value, exc_traceback)
            return
        target_logger.critical(
            "未捕获的系统全局异常 (sys.excepthook): %s",
            exc_value,
            exc_info=(exc_type, exc_value, exc_traceback),
        )
        original_excepthook(exc_type, exc_value, exc_traceback)

    sys.excepthook = _sys_excepthook

    if hasattr(threading, "excepthook"):
        original_thread_excepthook = threading.excepthook

        def _threading_excepthook(args: threading.ExceptHookArgs) -> None:
            if issubclass(args.exc_type, KeyboardInterrupt):
                original_thread_excepthook(args)
                return
            thread_name = args.thread.name if args.thread else "unknown"
            target_logger.critical(
                "未捕获的线程异常 (threading.excepthook: thread=%s): %s",
                thread_name,
                args.exc_value,
                exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
            )
            original_thread_excepthook(args)

        threading.excepthook = _threading_excepthook


def setup_runtime_logging(
    *,
    log_level: int | None = None,
    error_log_path: str | Path | None = None,
    max_bytes: int = _ERROR_LOG_MAX_BYTES,
    backup_count: int = _ERROR_LOG_BACKUP_COUNT,
    file_io_service: FileIoService | None = None,
) -> tuple[logging.Logger, logging.Handler]:
    """统一配置全局 Logging 系统并挂载基于 file_io AppendChannel 的专用 backend-error.log Handler。

    特性：
    1. 保留原有 stdout/stderr/控制台全量流式日志（包含 DEBUG、INFO、WARNING、ERROR）；
    2. 创建 _FileIoAppendErrorHandler（底层经 LocalFileIO AppendChannel 异步无停顿轮转写入），过滤级别严格限定为 ERROR 及以上；
    3. 专职收集全部 logger.error、logger.exception、logger.critical 与未捕获异常；
    4. 自动创建日志目录并配置 10MB / 5 个备份的日志轮转；
    5. 自动配置 uvicorn 相关 logger 确保网络层 500 异常一并汇入错误日志。
    """
    effective_log_level = log_level if log_level is not None else get_runtime_log_level()

    # 1. 基础 Logging 初始化 (全量日志输出至 stderr，采用异步批量缓冲 Handler 防止阻塞事件循环)
    stream_formatter = logging.Formatter(
        "%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    buffered_stream_handler = _AsyncBufferedStreamHandler(sys.stderr)
    buffered_stream_handler.setLevel(effective_log_level)
    buffered_stream_handler.setFormatter(stream_formatter)
    logging.basicConfig(
        level=effective_log_level,
        handlers=[buffered_stream_handler],
        force=True,
    )
    root_logger = logging.getLogger()
    root_logger.setLevel(effective_log_level)
    for handler in root_logger.handlers:
        handler.setLevel(effective_log_level)

    # 抑制第三方底层网络/文件监控库的无效高频协议帧噪音，保留 agent_runtime.* 全量 DEBUG
    third_party_floor = max(effective_log_level, logging.WARNING)
    for noisy_name in _NOISY_THIRD_PARTY_LOGGERS:
        logging.getLogger(noisy_name).setLevel(third_party_floor)

    # 2. 专用系统错误日志 Handler 初始化
    resolved_error_path = Path(error_log_path).resolve() if error_log_path else resolve_error_log_path()
    resolved_error_path.parent.mkdir(parents=True, exist_ok=True)

    # 移除可能已存在的相同文件 Handler，避免重复添加
    for existing in list(root_logger.handlers):
        existing_filename = getattr(existing, "baseFilename", None)
        if existing_filename is not None:
            try:
                if Path(existing_filename).resolve() == resolved_error_path:
                    root_logger.removeHandler(existing)
                    existing.close()
            except Exception:
                pass

    error_handler = _FileIoAppendErrorHandler(
        resolved_error_path,
        max_bytes=max_bytes,
        backup_count=backup_count,
        file_io_service=file_io_service,
    )
    error_handler.setLevel(logging.ERROR)
    error_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s [%(name)s] [pid:%(process)d] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root_logger.addHandler(error_handler)

    # 3. 联动 uvicorn 异常日志
    for uvicorn_name in ("uvicorn", "uvicorn.error"):
        uv_logger = logging.getLogger(uvicorn_name)
        uv_logger.propagate = True

    # 4. 注册未捕获全局异常钩子
    install_unhandled_exception_hooks(root_logger)

    return root_logger, error_handler
