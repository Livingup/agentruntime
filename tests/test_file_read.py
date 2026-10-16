from __future__ import annotations

from pathlib import Path

import pytest

from agent_runtime.file_tools.file_tools import (
    FileReadFileRequest,
    FileReadRange,
    FileReadRequest,
    file_read,
)


def _write_lines(path: Path, count: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(f"line {i}\n" for i in range(1, count + 1))
    path.write_text(content, encoding="utf-8")
    return path


def test_file_read_with_standard_nested_ranges(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "ranges": [{"start_line": 3, "line_count": 4}],
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 3
    assert segment["end_line"] == 6
    assert segment["lines"] == ["line 3", "line 4", "line 5", "line 6"]


def test_file_read_with_flat_start_line_and_line_count(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "start_line": 2,
                "line_count": 3,
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 2
    assert segment["end_line"] == 4
    assert segment["lines"] == ["line 2", "line 3", "line 4"]


def test_file_read_flat_only_line_count_defaults_start_line_to_one(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "line_count": 5,
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 1
    assert segment["end_line"] == 5
    assert len(segment["lines"]) == 5


def test_file_read_flat_only_start_line_defaults_line_count_to_200(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "start_line": 4,
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 4
    assert segment["end_line"] == 10
    assert len(segment["lines"]) == 7


def test_file_read_root_level_shorthand(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "file_path": str(test_file),
        "start_line": 1,
        "line_count": 3,
    })
    res = file_read(req)
    assert res.success is True
    assert len(res.output["files"]) == 1
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 1
    assert segment["end_line"] == 3
    assert segment["lines"] == ["line 1", "line 2", "line 3"]


def test_file_read_explicit_ranges_takes_precedence(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "test.txt", 10)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "ranges": [{"start_line": 5, "line_count": 2}],
                "start_line": 1,
                "line_count": 10,
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 5
    assert segment["end_line"] == 6
    assert segment["lines"] == ["line 5", "line 6"]


def test_file_read_large_file_respects_line_count_1500(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "large.txt", 1200)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "start_line": 1,
                "line_count": 1500,
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 1
    assert segment["end_line"] == 1200
    assert len(segment["lines"]) == 1200
