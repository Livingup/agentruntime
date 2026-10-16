from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from agent_runtime.file_tools.file_tools import (
    FileReadFileRequest,
    FileReadRange,
    FileReadRequest,
    file_read,
)
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest


def _write_lines(path: Path, count: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(f"line {i}\n" for i in range(1, count + 1))
    path.write_text(content, encoding="utf-8")
    return path


def test_file_read_multi_file_multi_range(tmp_path: Path) -> None:
    file_a = _write_lines(tmp_path / "a.txt", 10)
    file_b = _write_lines(tmp_path / "b.txt", 10)

    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(file_a),
                "ranges": [
                    {"start_line": 1, "line_count": 2},
                    {"start_line": 5, "line_count": 2},
                ],
            },
            {
                "file_path": str(file_b),
                "ranges": [
                    {"start_line": 3, "line_count": 3},
                ],
            },
        ]
    })
    res = file_read(req)
    assert res.success is True
    assert len(res.output["files"]) == 2

    file_a_output = res.output["files"][0]
    assert len(file_a_output["segments"]) == 2
    assert file_a_output["segments"][0]["lines"] == ["line 1", "line 2"]
    assert file_a_output["segments"][1]["lines"] == ["line 5", "line 6"]

    file_b_output = res.output["files"][1]
    assert len(file_b_output["segments"]) == 1
    assert file_b_output["segments"][0]["lines"] == ["line 3", "line 4", "line 5"]


def test_file_read_large_file_respects_line_count_1500(tmp_path: Path) -> None:
    test_file = _write_lines(tmp_path / "large.txt", 1200)
    req = FileReadRequest.model_validate({
        "files": [
            {
                "file_path": str(test_file),
                "ranges": [
                    {
                        "start_line": 1,
                        "line_count": 1500,
                    }
                ],
            }
        ]
    })
    res = file_read(req)
    assert res.success is True
    segment = res.output["files"][0]["segments"][0]
    assert segment["start_line"] == 1
    assert segment["end_line"] == 1200
    assert len(segment["lines"]) == 1200


def test_file_read_strictly_requires_ranges() -> None:
    with pytest.raises(ValidationError) as exc_info:
        FileReadRequest.model_validate({
            "files": [
                {
                    "file_path": "test.txt",
                }
            ]
        })
    errors = exc_info.value.errors()
    assert any(err["loc"] == ("files", 0, "ranges") and err["type"] == "missing" for err in errors)


def test_file_read_strictly_forbids_extra_fields() -> None:
    with pytest.raises(ValidationError) as exc_info:
        FileReadRequest.model_validate({
            "files": [
                {
                    "file_path": "test.txt",
                    "start_line": 1,
                    "line_count": 1500,
                }
            ]
        })
    errors = exc_info.value.errors()
    # 必须报错：ranges 缺失，且 start_line 和 line_count 是多余非法字段
    assert any(err["loc"] == ("files", 0, "ranges") and err["type"] == "missing" for err in errors)
    assert any(err["loc"] == ("files", 0, "start_line") and err["type"] == "extra_forbidden" for err in errors)
    assert any(err["loc"] == ("files", 0, "line_count") and err["type"] == "extra_forbidden" for err in errors)


@pytest.mark.asyncio
async def test_execute_tool_skips_execution_on_invalid_params() -> None:
    gateway = LocalToolFactory.create()

    bad_params = {
        "files": [
            {
                "file_path": "test.md",
                "start_line": 1,
                "line_count": 1500,
            }
        ]
    }

    # 监控底层的具体函数是否被调用
    with patch("agent_runtime.file_tools.file_tools.file_read") as mock_func:
        req = ToolExecuteRequest(tool_name="file_read", params=bad_params)
        res = await gateway.execute_tool(req)

        # 核心断言：底层文件读取工具绝对不能被调用，直接在校验阶段阻断
        mock_func.assert_not_called()

        # 核心断言：返回校验失败结果给 LLM
        assert res.success is False
        assert res.error_code == "ValidationError"
        assert "请求参数结构校验失败" in res.error_message
        assert "files.0.ranges" in res.error_message
        assert "Extra inputs are not permitted" in res.error_message
