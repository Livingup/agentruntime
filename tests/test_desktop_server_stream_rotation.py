from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from agent_runtime import desktop_server


def _restore(stream_name: str, original_stream, original_dunder, original_fd: int | None) -> None:
    fileno = desktop_server._STDOUT_FILENO if stream_name == "stdout" else desktop_server._STDERR_FILENO
    current = getattr(sys, stream_name)
    if isinstance(current, desktop_server._RotatingTextStream) and not current.closed:
        current.close()
    setattr(sys, stream_name, original_stream)
    if original_dunder is not None:
        setattr(sys, f"__{stream_name}__", original_dunder)
    if original_fd is not None:
        os.dup2(original_fd, fileno)
        os.close(original_fd)


@pytest.mark.parametrize("stream_name", ["stdout", "stderr"])
def test_install_rotating_standard_stream_rotates_when_size_exceeds_limit(
    tmp_path: Path, stream_name: str
) -> None:
    log_path = tmp_path / f"backend-{stream_name}.log"
    fileno = desktop_server._STDOUT_FILENO if stream_name == "stdout" else desktop_server._STDERR_FILENO
    original_stream = getattr(sys, stream_name)
    original_dunder = getattr(sys, f"__{stream_name}__", None)
    original_fd = os.dup(fileno)

    try:
        stream = desktop_server._install_rotating_standard_stream(
            stream_name,
            log_path,
            fileno=fileno,
            max_bytes=128,
            backup_count=2,
            detach_inherited_fd=False,
        )

        stream.write("a" * 120)
        stream.write("b" * 20)
        stream.write("c" * 10)
        stream.flush()

        assert getattr(sys, stream_name) is stream
        assert getattr(sys, f"__{stream_name}__") is stream
        assert log_path.exists()
        assert log_path.with_name(f"{log_path.name}.1").exists()
        assert log_path.read_text(encoding="utf-8") == "b" * 20 + "c" * 10
        assert log_path.with_name(f"{log_path.name}.1").read_text(encoding="utf-8") == "a" * 120

        stream.close()
    finally:
        _restore(stream_name, original_stream, original_dunder, original_fd)


@pytest.mark.parametrize("stream_name", ["stdout", "stderr"])
def test_write_batch_rotates_mid_batch_and_preserves_all_chunks(
    tmp_path: Path, stream_name: str
) -> None:
    """write_batch 在批次中途触发轮转时，各分片内容必须与逐条写入语义完全一致。"""
    log_path = tmp_path / f"backend-{stream_name}.log"
    fileno = desktop_server._STDOUT_FILENO if stream_name == "stdout" else desktop_server._STDERR_FILENO
    original_stream = getattr(sys, stream_name)
    original_dunder = getattr(sys, f"__{stream_name}__", None)
    original_fd = os.dup(fileno)

    try:
        stream = desktop_server._install_rotating_standard_stream(
            stream_name,
            log_path,
            fileno=fileno,
            max_bytes=128,
            backup_count=2,
            detach_inherited_fd=False,
        )

        # 批次第二块触发轮转（120 + 20 >= 128）
        written = stream.write_batch(["a" * 120, "b" * 20, "c" * 10])

        assert written == 150
        assert log_path.read_text(encoding="utf-8") == "b" * 20 + "c" * 10
        assert log_path.with_name(f"{log_path.name}.1").read_text(encoding="utf-8") == "a" * 120

        stream.close()
    finally:
        _restore(stream_name, original_stream, original_dunder, original_fd)


@pytest.mark.parametrize("stream_name", ["stdout", "stderr"])
def test_oversized_legacy_stream_file_is_rotated_on_first_write(
    tmp_path: Path, stream_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """历史无轮转时期留下的超大文件必须在首次写入时被轮转掉，而不是继续追加。"""
    monkeypatch.setattr(desktop_server, "_detach_inherited_standard_handle", lambda fileno: None)
    log_path = tmp_path / f"backend-{stream_name}.log"
    log_path.write_text("legacy-" * 100, encoding="utf-8")
    assert log_path.stat().st_size > 128

    original_stream = getattr(sys, stream_name)
    original_dunder = getattr(sys, f"__{stream_name}__", None)

    try:
        stream = desktop_server._install_rotating_standard_stream(
            stream_name,
            log_path,
            fileno=desktop_server._STDOUT_FILENO,
            max_bytes=128,
            backup_count=2,
            detach_inherited_fd=False,
        )
        stream.write("fresh")
        stream.flush()

        assert log_path.read_text(encoding="utf-8") == "fresh"
        assert log_path.with_name(f"{log_path.name}.1").read_text(encoding="utf-8") == "legacy-" * 100

        stream.close()
    finally:
        _restore(stream_name, original_stream, original_dunder, None)


def test_ensure_rotating_standard_stream_installs_rotation_when_env_present(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(desktop_server, "_detach_inherited_standard_handle", lambda fileno: None)
    log_path = tmp_path / "backend-stdout.log"
    monkeypatch.setenv("SPREAD_AI_DESKTOP_BACKEND_STDOUT_LOG", str(log_path))
    original_stream = sys.stdout
    original_dunder = getattr(sys, "__stdout__", None)

    try:
        desktop_server._ensure_rotating_standard_stream(
            "stdout",
            "SPREAD_AI_DESKTOP_BACKEND_STDOUT_LOG",
            desktop_server._STDOUT_FILENO,
        )

        assert isinstance(sys.stdout, desktop_server._RotatingTextStream)
        sys.stdout.write("payload")
        sys.stdout.flush()
        assert log_path.read_text(encoding="utf-8") == "payload"
    finally:
        _restore("stdout", original_stream, original_dunder, None)


def test_ensure_rotating_standard_stream_keeps_existing_stream_when_env_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDOUT_LOG", raising=False)
    sentinel = object()
    monkeypatch.setattr(sys, "stdout", sentinel, raising=False)

    desktop_server._ensure_rotating_standard_stream(
        "stdout",
        "SPREAD_AI_DESKTOP_BACKEND_STDOUT_LOG",
        desktop_server._STDOUT_FILENO,
    )

    assert sys.stdout is sentinel
