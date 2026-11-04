from __future__ import annotations

import os
import sys
import threading
from logging.handlers import RotatingFileHandler
from pathlib import Path

import click

from agent_runtime.server import run_server


_BACKEND_STREAM_LOG_MAX_BYTES = 5 * 1024 * 1024
_BACKEND_STREAM_LOG_BACKUP_COUNT = 5
_STDOUT_FILENO = 1
_STDERR_FILENO = 2


class _RotatingTextStream:
    """Small file-like standard stream backed by RotatingFileHandler.

    Electron packaged mode starts the backend sidecar with stdout/stderr already attached to
    backend-stdout.log / backend-stderr.log through file descriptors held by the parent process.
    Replacing sys.stdout / sys.stderr with this stream keeps Python output on the same file paths
    while enforcing bounded 5MB rotation inside the backend process.
    """

    encoding = "utf-8"
    errors = "backslashreplace"

    def __init__(
        self,
        log_path: str | Path,
        *,
        max_bytes: int = _BACKEND_STREAM_LOG_MAX_BYTES,
        backup_count: int = _BACKEND_STREAM_LOG_BACKUP_COUNT,
    ) -> None:
        self.name = str(Path(log_path))
        Path(self.name).parent.mkdir(parents=True, exist_ok=True)
        self._handler = RotatingFileHandler(
            self.name,
            mode="a",
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding=self.encoding,
            delay=False,
        )
        self._lock = threading.RLock()
        self._closed = False
        self._current_bytes = 0
        with self._lock:
            self._sync_current_bytes_locked()

    @property
    def closed(self) -> bool:
        return self._closed

    def _ensure_open_stream_locked(self):
        stream = self._handler.stream
        if stream is None or getattr(stream, "closed", False):
            stream = self._handler._open()
            self._handler.stream = stream
            self._sync_current_bytes_locked()
        return stream

    def _sync_current_bytes_locked(self) -> int:
        stream = self._handler.stream
        if stream is None or getattr(stream, "closed", False):
            self._current_bytes = 0
            return 0
        try:
            stream.seek(0, os.SEEK_END)
            self._current_bytes = max(int(stream.tell()), 0)
        except (OSError, ValueError):
            try:
                self._current_bytes = max(int(Path(self.name).stat().st_size), 0)
            except OSError:
                self._current_bytes = 0
        return self._current_bytes

    def _write_chunk_locked(self, text: str) -> None:
        if not text:
            return
        stream = self._ensure_open_stream_locked()
        encoded_size = len(text.encode(self.encoding, errors="replace"))
        if self._handler.maxBytes > 0 and self._current_bytes + encoded_size >= self._handler.maxBytes:
            try:
                self._handler.doRollover()
                stream = self._ensure_open_stream_locked()
                self._current_bytes = 0
            except OSError:
                # Keep stderr usable even if the platform temporarily refuses rollover.
                stream = self._ensure_open_stream_locked()
        try:
            stream.write(text)
        except (ValueError, OSError):
            stream = self._handler._open()
            self._handler.stream = stream
            self._sync_current_bytes_locked()
            stream.write(text)
        self._current_bytes += encoded_size

    def write(self, message: str) -> int:
        if self._closed:
            raise ValueError("I/O operation on closed standard stream log.")
        if not message:
            return 0
        text = str(message)
        with self._lock:
            self._write_chunk_locked(text)
            stream = self._handler.stream
            if stream is not None and not getattr(stream, "closed", False):
                try:
                    stream.flush()
                except (ValueError, OSError):
                    pass
        return len(text)

    def write_batch(self, messages: list[str] | tuple[str, ...]) -> int:
        if self._closed:
            raise ValueError("I/O operation on closed standard stream log.")
        if not messages:
            return 0
        total_chars = 0
        with self._lock:
            for item in messages:
                if not item:
                    continue
                text = str(item)
                total_chars += len(text)
                self._write_chunk_locked(text)
            stream = self._handler.stream
            if stream is not None and not getattr(stream, "closed", False):
                try:
                    stream.flush()
                except (ValueError, OSError):
                    pass
        return total_chars

    def flush(self) -> None:
        if not self._closed:
            with self._lock:
                stream = self._handler.stream
                if stream is not None and not getattr(stream, "closed", False):
                    try:
                        self._handler.flush()
                    except (ValueError, OSError):
                        pass

    def close(self) -> None:
        if self._closed:
            return
        self._handler.close()
        self._closed = True

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        stream = self._handler.stream
        if stream is None:
            stream = self._handler._open()
            self._handler.stream = stream
        return stream.fileno()


def _open_fallback_stream(env_name: str):
    log_path = os.environ.get(env_name)
    if log_path:
        try:
            return open(log_path, "a", encoding="utf-8", buffering=1)
        except OSError:
            pass
    return open(os.devnull, "w", encoding="utf-8")


def _flush_stream_safely(stream) -> None:
    if stream is None or isinstance(stream, _RotatingTextStream):
        return
    try:
        stream.flush()
    except Exception:
        pass


def _detach_inherited_standard_handle(fileno: int) -> None:
    """把继承自 Electron 的标准流 fd 重定向到 devnull。

    父进程仍持有该日志文件的 append fd；不断开的话，OS 级裸写会绕过 Python 侧轮转直接追加到
    同一个文件，使其无上限增长。
    """
    try:
        devnull_fd = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull_fd, fileno)
        finally:
            os.close(devnull_fd)
    except OSError:
        pass


def _install_rotating_standard_stream(
    stream_name: str,
    log_path: str | Path,
    *,
    fileno: int,
    max_bytes: int = _BACKEND_STREAM_LOG_MAX_BYTES,
    backup_count: int = _BACKEND_STREAM_LOG_BACKUP_COUNT,
    detach_inherited_fd: bool = True,
) -> _RotatingTextStream:
    resolved_path = Path(log_path).resolve()
    dunder_name = f"__{stream_name}__"
    current_stream = getattr(sys, stream_name)
    if isinstance(current_stream, _RotatingTextStream) and Path(current_stream.name).resolve() == resolved_path:
        return current_stream

    rotating_stream = _RotatingTextStream(resolved_path, max_bytes=max_bytes, backup_count=backup_count)
    previous_streams = {
        id(stream): stream
        for stream in (current_stream, getattr(sys, dunder_name, None))
    }
    for stream in previous_streams.values():
        _flush_stream_safely(stream)
    setattr(sys, stream_name, rotating_stream)
    setattr(sys, dunder_name, rotating_stream)
    if detach_inherited_fd:
        _detach_inherited_standard_handle(fileno)
    return rotating_stream


def _ensure_rotating_standard_stream(stream_name: str, env_name: str, fileno: int) -> None:
    """stdout 与 stderr 必须同等对待：两者都会被 Electron 以无轮转的 append fd 持有。"""
    log_path = os.environ.get(env_name)
    if log_path:
        try:
            _install_rotating_standard_stream(stream_name, log_path, fileno=fileno)
            return
        except OSError:
            pass

    if getattr(sys, stream_name) is None:
        fallback_stream = _open_fallback_stream(env_name)
        setattr(sys, stream_name, fallback_stream)
        setattr(sys, f"__{stream_name}__", fallback_stream)


def _ensure_standard_streams() -> None:
    _ensure_rotating_standard_stream("stdout", "SPREAD_AI_DESKTOP_BACKEND_STDOUT_LOG", _STDOUT_FILENO)
    _ensure_rotating_standard_stream("stderr", "SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", _STDERR_FILENO)


_ensure_standard_streams()


@click.command()
@click.option(
    "--config-file",
    "config_file_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="正式桌面版内部后端使用的 agent_runtime.yaml 配置文件路径。",
)
@click.option(
    "--env-file",
    "env_file_path",
    default=None,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="开发/诊断场景显式传入的 env 覆盖文件；正式 release 启动不使用。",
)
@click.option(
    "--frontend-dist-dir",
    "frontend_dist_dir",
    default=None,
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="正式 release 浏览器/移动端 HTTP 前端的 Vite dist 目录；不传则只提供 Runtime API。",
)
@click.option("--host", default=None, help="开发/诊断场景监听地址覆盖；正式 release 启动不传该参数。")
@click.option("--port", default=None, type=int, help="开发/诊断场景监听端口覆盖；正式 release 启动不传该参数。")
def main(
    config_file_path: Path,
    env_file_path: Path | None,
    frontend_dist_dir: Path | None,
    host: str | None,
    port: int | None,
) -> None:
    run_server(
        config_file_path=config_file_path,
        env_file_path=env_file_path,
        host=host,
        port=port,
        watch=False,
        frontend_dist_dir=frontend_dist_dir,
    )


if __name__ == "__main__":
    main()
