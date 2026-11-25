from __future__ import annotations

import asyncio
import gc
import logging
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time
import weakref

from agent_runtime.file_io import FileIoFactory
from agent_runtime.logging_setup import (
    _AsyncBufferedStreamHandler,
    _FileIoAppendErrorHandler,
    _StopSentinel,
    install_unhandled_exception_hooks,
    resolve_error_log_path,
    setup_runtime_logging,
)


def test_resolve_error_log_path_explicit_env(monkeypatch) -> None:
    custom_path = Path("/tmp/custom_error.log").resolve()
    monkeypatch.setenv("SPREAD_AI_BACKEND_ERROR_LOG", str(custom_path))
    assert resolve_error_log_path() == custom_path


def test_resolve_error_log_path_from_stderr_env(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.delenv("SPREAD_AI_BACKEND_ERROR_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_ERROR_LOG", raising=False)
    stderr_path = tmp_path / "logs" / "backend-stderr.log"
    monkeypatch.setenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", str(stderr_path))
    assert resolve_error_log_path() == (tmp_path / "logs" / "backend-error.log").resolve()


def test_resolve_error_log_path_from_data_root(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.delenv("SPREAD_AI_BACKEND_ERROR_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_ERROR_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", raising=False)
    monkeypatch.setenv("SPREAD_AI_DATA_ROOT", str(tmp_path))
    assert resolve_error_log_path() == (tmp_path / "logs" / "backend-error.log").resolve()


def test_setup_runtime_logging_records_only_errors_and_above(tmp_path: Path) -> None:
    error_log_file = tmp_path / "backend-error.log"
    root_logger, handler = setup_runtime_logging(
        log_level=logging.DEBUG,
        error_log_path=error_log_file,
    )
    try:
        test_logger = logging.getLogger("agent_runtime.test_logger")

        # DEBUG, INFO, WARNING should not appear in error_log_file
        test_logger.debug("debug message 123")
        test_logger.info("info message 456")
        test_logger.warning("warning message 789")

        # Flush handler
        handler.flush()
        content = error_log_file.read_text(encoding="utf-8")
        assert "debug message 123" not in content
        assert "info message 456" not in content
        assert "warning message 789" not in content

        # ERROR and CRITICAL should appear
        test_logger.error("system error happened!")
        test_logger.critical("fatal crash occurred!")
        try:
            raise ValueError("explicit test exception")
        except ValueError:
            test_logger.exception("exception caught in task")

        handler.flush()
        content = error_log_file.read_text(encoding="utf-8")
        assert "ERROR [agent_runtime.test_logger]" in content
        assert "system error happened!" in content
        assert "CRITICAL [agent_runtime.test_logger]" in content
        assert "fatal crash occurred!" in content
        assert "exception caught in task" in content
        assert "ValueError: explicit test exception" in content

    finally:
        root_logger.removeHandler(handler)
        handler.close()


def test_setup_runtime_logging_avoids_duplicate_handlers(tmp_path: Path) -> None:
    error_log_file = tmp_path / "backend-error.log"
    root_logger, handler1 = setup_runtime_logging(error_log_path=error_log_file)
    root_logger, handler2 = setup_runtime_logging(error_log_path=error_log_file)

    try:
        matching = [
            h for h in root_logger.handlers
            if getattr(h, "baseFilename", None) == str(error_log_file.resolve())
        ]
        assert len(matching) == 1

        test_logger = logging.getLogger("agent_runtime.dup_test")
        test_logger.error("single error log")
        handler2.flush()

        lines = [line for line in error_log_file.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert len(lines) == 1
        assert "single error log" in lines[0]
    finally:
        root_logger.removeHandler(handler2)
        handler2.close()


def test_reconfiguring_logging_drains_errors_and_releases_retired_handlers(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "errors.log"
    retired = []
    original_threads = set(threading.enumerate())

    def no_full_service(*args, **kwargs):
        raise AssertionError("standalone logging must not acquire an asynchronous file I/O service")

    monkeypatch.setattr(FileIoFactory, "create", staticmethod(no_full_service))

    async def replace_and_close() -> None:
        root = logging.getLogger()
        try:
            # No flush: basicConfig(force=True) closes the previous pair on each replacement.
            for index in range(3):
                root, error = setup_runtime_logging(error_log_path=path)
                retired.extend(weakref.ref(h) for h in root.handlers if h is error or isinstance(h, _AsyncBufferedStreamHandler))
                root.error("close-marker-%d", index)
        finally:
            for handler in list(root.handlers):
                root.removeHandler(handler)
                handler.close()
                handler.close()

    asyncio.run(replace_and_close())
    lines = path.read_text(encoding="utf-8").splitlines()
    assert [line.split("close-marker-")[-1] for line in lines] == ["0", "1", "2"]
    gc.collect()
    assert len(retired) == 6 and all(ref() is None for ref in retired)
    assert not [t for t in set(threading.enumerate()) - original_threads
                if t.name.startswith(("fio-append-runtime-error-log-", "runtime-stderr-log-writer"))]


def test_closing_error_handler_on_running_loop_leaves_borrowed_host_usable(tmp_path: Path) -> None:
    async def check() -> None:
        files = FileIoFactory.create()
        try:
            other = files.open_append_channel_sync(tmp_path / 'other.log')
            error = _FileIoAppendErrorHandler(tmp_path / 'errors.log', file_io_service=files)
            logger = logging.Logger('borrowed')
            logger.addHandler(error)
            logger.error('before closing the sink')
            error.close()
            error.close()
            assert error.handle(_make_record('after close')) is False
            assert (tmp_path / 'errors.log').read_text(encoding='utf-8').splitlines() == ['before closing the sink']
            assert not files.is_closed and files.list_append_channels() == (other.channel_id,)
            assert other.try_append(b'sibling still works\n').accepted
            await other.flush()
            assert (tmp_path / 'other.log').read_bytes() == b'sibling still works\n'
            await files.atomic_write(tmp_path / 'after.txt', b'host still works')
            assert (tmp_path / 'after.txt').read_bytes() == b'host still works'
        finally:
            await files.aclose()

    asyncio.run(check())


def test_standalone_error_sink_accepts_last_records_before_interpreter_exit(tmp_path: Path) -> None:
    path = tmp_path / "exit-errors.log"
    root = Path(__file__).resolve().parents[1]
    script = (
        "import logging, sys\n"
        "from agent_runtime.logging_setup import setup_runtime_logging\n"
        "setup_runtime_logging(error_log_path=sys.argv[1])\n"
        "for i in range(20): logging.error('exit-marker-%s', i)\n"
    )
    env = {**os.environ, "PYTHONPATH": str(root / "src") + os.pathsep + os.environ.get("PYTHONPATH", "")}
    proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", script, str(path)],
        env=env, cwd=tmp_path, capture_output=True, timeout=20,
    )
    assert proc.returncode == 0, proc.stderr
    lines = path.read_text(encoding="utf-8").splitlines()
    assert [line.split("exit-marker-")[-1] for line in lines] == [str(i) for i in range(20)]


class _FakeStream:
    """记录全部写入与刷新调用的假底层流。"""

    def __init__(self) -> None:
        self.written: list[str] = []
        self.flush_count = 0

    def write(self, text: str) -> int:
        self.written.append(text)
        return len(text)

    def write_batch(self, messages: list[str]) -> None:
        self.written.extend(messages)

    def flush(self) -> None:
        self.flush_count += 1


def _make_record(message: str) -> logging.LogRecord:
    return logging.LogRecord(
        name="agent_runtime.regression",
        level=logging.DEBUG,
        pathname=__file__,
        lineno=1,
        msg=message,
        args=(),
        exc_info=None,
    )


def test_close_retires_stderr_writer_even_if_full_queue_rejects_stop(monkeypatch) -> None:
    in_write = threading.Event()
    release = threading.Event()
    stop_rejected = threading.Event()

    class HeldStream(_FakeStream):
        def write_batch(self, messages: list[str]) -> None:
            in_write.set()
            assert release.wait(8), "test did not release the stream"
            super().write_batch(messages)

    stream = HeldStream()
    handler = _AsyncBufferedStreamHandler(stream, queue_max_size=256)
    try:
        handler.handle(_make_record("first"))
        assert in_write.wait(3)
        for i in range(256):
            handler.handle(_make_record(str(i)))
        # Resume the actual writer only *after* the shutdown control item was refused.
        put = handler._queue.put_nowait

        def put_or_resume(item):
            try:
                return put(item)
            except queue.Full:
                if isinstance(item, _StopSentinel):
                    stop_rejected.set()
                    release.set()
                raise

        monkeypatch.setattr(handler._queue, "put_nowait", put_or_resume)
        handler.close()
        assert stop_rejected.is_set()
        assert not handler._writer_thread.is_alive()
        assert stream.written == ["first\n", *(f"{i}\n" for i in range(256))]
    finally:
        release.set()
        handler.close()
        if handler._writer_thread.is_alive():
            handler._queue.put(_StopSentinel(), timeout=3)
            handler._writer_thread.join(timeout=3)


def test_async_handler_registers_atexit_close(monkeypatch) -> None:
    """异步 Handler 必须注册 atexit 关闭钩子，保证进入解释器关闭阶段前排空写线程。"""
    import atexit
    from unittest.mock import patch

    registered: list[object] = []
    with patch.object(atexit, "register", side_effect=registered.append):
        handler = _AsyncBufferedStreamHandler(_FakeStream(), queue_max_size=256)
    try:
        assert any(callable(fn) and getattr(fn, "__name__", "") == "_close_on_atexit" for fn in registered)
    finally:
        handler.close()


def test_async_handler_drops_records_when_interpreter_finalizing(monkeypatch) -> None:
    """解释器关闭期 handle() 必须直接丢弃记录，不得入队。"""
    handler = _AsyncBufferedStreamHandler(_FakeStream(), queue_max_size=256)
    try:
        monkeypatch.setattr(handler, "_is_finalizing", lambda: True)
        assert handler.handle(_make_record("finalizing record")) is False
        assert handler._queue.empty()
    finally:
        monkeypatch.setattr(handler, "_is_finalizing", lambda: False)
        handler.close()


def test_async_handler_writer_exits_and_flushes_when_interpreter_finalizing(monkeypatch) -> None:
    """解释器关闭期：写线程立即退出，且待写批次不再触碰底层流。"""
    stream = _FakeStream()
    handler = _AsyncBufferedStreamHandler(stream, queue_max_size=256)
    try:
        # 1) 关闭期批次直接丢弃
        monkeypatch.setattr(handler, "_is_finalizing", lambda: True)
        handler._flush_record_batch([_make_record("must-not-write")])
        assert stream.written == []
        assert stream.flush_count == 0

        # 2) 写线程在关闭期自动退出
        assert handler._writer_thread.is_alive()
        deadline = time.monotonic() + 5.0
        while handler._writer_thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not handler._writer_thread.is_alive()
    finally:
        monkeypatch.setattr(handler, "_is_finalizing", lambda: False)
        handler.close()


def test_async_handler_flush_barrier_completes_without_handler_lock() -> None:
    """logging.shutdown 的「持锁 flush」路径不得互锁：写线程屏障处理无需 Handler 锁。"""
    stream = _FakeStream()
    handler = _AsyncBufferedStreamHandler(stream, queue_max_size=256)
    try:
        handler.handle(_make_record("barrier record"))
        # 模拟 logging.shutdown：持有 Handler 锁调用 flush()
        handler.acquire()
        try:
            started = time.monotonic()
            handler.flush()
            elapsed = time.monotonic() - started
        finally:
            handler.release()
        assert elapsed < 2.0, "持锁 flush 不得退化为互锁超时等待"
        assert any("barrier record" in chunk for chunk in stream.written)
    finally:
        handler.close()


def test_async_handler_survives_interpreter_shutdown_with_active_log_storm(tmp_path: Path) -> None:
    """端到端回归：退出时刻仍存在活跃日志流时，进程必须干净退出且不触发
    ``Fatal Python error: _enter_buffered_busy`` 守护线程崩溃。"""
    script = tmp_path / "shutdown_storm_probe.py"
    script.write_text(
        "\n".join(
            [
                "import logging",
                "import sys",
                "import threading",
                "import time",
                "",
                "from agent_runtime.logging_setup import _AsyncBufferedStreamHandler",
                "",
                "",
                "def log_forever() -> None:",
                "    probe = logging.getLogger('agent_runtime.probe')",
                "    i = 0",
                "    while True:",
                "        probe.debug('shutdown storm probe %d', i)",
                "        i += 1",
                "",
                "",
                "def main() -> None:",
                "    handler = _AsyncBufferedStreamHandler(sys.stderr)",
                "    root = logging.getLogger()",
                "    root.setLevel(logging.DEBUG)",
                "    root.addHandler(handler)",
                "    storm = threading.Thread(target=log_forever, daemon=True, name='log-storm')",
                "    storm.start()",
                "    time.sleep(0.2)",
                "    # 不显式 close：依赖 atexit 钩子与 finalizing 防护",
                "    sys.exit(0)",
                "",
                "",
                "if __name__ == '__main__':",
                "    main()",
            ]
        ),
        encoding="utf-8",
    )
    repo_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    result = subprocess.run(
        [sys.executable, "-X", "utf8", str(script)],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=str(repo_root),
        env=env,
    )
    combined = (result.stdout or "") + (result.stderr or "")
    assert result.returncode == 0, f"probe stderr:\n{result.stderr}"
    assert "Fatal Python error" not in combined
    assert "_enter_buffered_busy" not in combined
