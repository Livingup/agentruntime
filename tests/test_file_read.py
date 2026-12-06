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

    req = FileReadRequest.model_validate({"problem_id": "P1", 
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
    req = FileReadRequest.model_validate({"problem_id": "P1", 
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
        FileReadRequest.model_validate({"problem_id": "P1", 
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
        FileReadRequest.model_validate({"problem_id": "P1", 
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

        # 核心断言：返回校验失败结果给 LLM（面向人类可读的中文位置与错误说明）
        assert res.success is False
        assert res.error_code == "ValidationError"
        assert "工具 file_read 的参数不合法" in res.error_message
        assert "不存在的字段" in res.error_message
        assert "files[0].ranges" in res.error_message
        assert "Extra inputs are not permitted" not in res.error_message
        assert "errors.pydantic.dev" not in res.error_message


def test_multi_tool_strict_validation_and_extra_forbidden() -> None:
    from agent_runtime.agent_lifecycle.agent_lifecycle_tool import MessageUserRequest
    from agent_runtime.file_tools.file_edit_tools import FileModifyRequest
    from agent_runtime.file_tools.image_file_tools import ImageSaveRequest
    from agent_runtime.terminal.terminal_tool import TerminalExecuteCommandToolRequest, terminal_list
    from agent_runtime.tool.infrastructure._pydantic_model_builder import build_pydantic_model
    from agent_runtime.web_tools.web_tools import WebSearchToolRequest

    # 1. Terminal: 拒绝未知多余字段与空字符串
    with pytest.raises(ValidationError) as exc:
        TerminalExecuteCommandToolRequest.model_validate({"problem_id": "P1", 
            "command_line": "ls -la",
            "terminal_id": "t-1",
            "extra_key": "bad",
        })
    assert any(err["loc"] == ("extra_key",) and err["type"] == "extra_forbidden" for err in exc.value.errors())

    with pytest.raises(ValidationError) as exc:
        TerminalExecuteCommandToolRequest.model_validate({"problem_id": "P1", 
            "command_line": "",
            "terminal_id": "t-1",
        })
    assert any(err["loc"] == ("command_line",) and err["type"] == "string_too_short" for err in exc.value.errors())

    # 2. Web: 拒绝未知多余字段与空字符串
    with pytest.raises(ValidationError) as exc:
        WebSearchToolRequest.model_validate({"problem_id": "P1", "query": "test", "bogus": 1})
    assert any(err["loc"] == ("bogus",) and err["type"] == "extra_forbidden" for err in exc.value.errors())

    # 3. MessageUser: 拒绝未知多余字段与空字符串
    with pytest.raises(ValidationError) as exc:
        MessageUserRequest.model_validate({"problem_id": "P1", "action": "notify", "message": "hi", "extra": 1})
    assert any(err["loc"] == ("extra",) and err["type"] == "extra_forbidden" for err in exc.value.errors())

    # 4. FileModify: 嵌套编辑块拒绝未知字段
    with pytest.raises(ValidationError) as exc:
        FileModifyRequest.model_validate({"problem_id": "P1", 
            "project_root": "G:/test",
            "file_path": "a.txt",
            "edits": [{"feature_desc": "fix", "search_lines": ["l1"], "bad_nested": 9}],
        })
    assert any(err["loc"] == ("edits", 0, "bad_nested") and err["type"] == "extra_forbidden" for err in exc.value.errors())

    # 5. ImageSave: 嵌套保存项拒绝未知字段
    with pytest.raises(ValidationError) as exc:
        ImageSaveRequest.model_validate({"problem_id": "P1", 
            "project_root": "G:/test",
            "items": [{"url": "http://a.com/1.png", "file_path": "1.png", "extra_opt": True}],
        })
    assert any(err["loc"] == ("items", 0, "extra_opt") and err["type"] == "extra_forbidden" for err in exc.value.errors())

    # 6. 动态无参工具模型拒绝额外入参
    dynamic_model = build_pydantic_model(terminal_list)
    assert dynamic_model.model_config.get("extra") == "forbid"
    with pytest.raises(ValidationError) as exc:
        dynamic_model.model_validate({"extra_argument": "foo"})
    assert any(err["loc"] == ("extra_argument",) and err["type"] == "extra_forbidden" for err in exc.value.errors())
