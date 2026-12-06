"""通用 JSON 参数校验模块与各业务入口接入的确定性单元测试。"""
from __future__ import annotations

import asyncio
import time
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
import pytest

from agent_runtime.conversation_message.message.normalization import (
    NormalizeContext,
    normalize_provider_response,
)
from agent_runtime.infrastructure.json_validation import (
    JsonIssueKind,
    validate_json_object,
    validate_json_text,
)
from agent_runtime.llm_model_registry.llm_registry_validation import validate_json_string
from agent_runtime.mcp.mcp_meta_tools.mcp_meta_tools import McpCallToolRequest, mcp_call_tool
from agent_runtime.terminal.terminal_tool import TerminalReadOutputToolRequest
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest


class _RangeItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start_line: int = Field(ge=1)
    line_count: int = Field(ge=1, le=500)


class _SampleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=20)
    mode: Literal["fast", "safe"] = "fast"
    retries: int | None = Field(default=None, ge=0, le=10)
    union_val: int | str = 1
    api_key: str | None = None
    ranges: list[_RangeItem] = Field(default_factory=list, max_length=3)

    @model_validator(mode="after")
    def _check_rule(self) -> "_SampleRequest":
        if self.name == "forbidden":
            raise ValueError("name 不能设置为保留词 forbidden。")
        return self


# ═══════════════════════════════════════════════════════════════
# 1. JSON 语法与闭合诊断
# ═══════════════════════════════════════════════════════════════


def test_syntax_empty_and_whitespace() -> None:
    res = validate_json_text("   \n\t ", subject="工具 demo 的参数")
    assert res.ok is False
    assert res.issues[0].kind == JsonIssueKind.EMPTY_INPUT
    assert "\n" not in res.summary
    assert "输入内容为空" in res.summary
    assert "[JSON 为空]" in res.message


def test_syntax_unclosed_nested_brackets_reports_all_open_locations() -> None:
    raw = '{"terminal_id": "term-1", "edits": [{"start_line": 10}'
    res = validate_json_text(raw, subject="工具 file_modify 的参数")
    assert res.ok is False
    issue = res.issues[0]
    assert issue.kind == JsonIssueKind.UNCLOSED_BRACKET
    assert issue.location is not None and issue.location.at_eof is True
    assert "2 层括号未闭合" in issue.detail
    assert '第 1 行第 36 列（"["）' in issue.detail
    assert '第 1 行第 1 列（"{"）' in issue.detail
    assert "^" in res.message
    assert "建议" not in res.message


def test_syntax_mismatched_bracket_points_to_both_positions() -> None:
    raw = '{"a": [1, 2}'
    res = validate_json_text(raw, subject="工具 demo 的参数")
    assert res.ok is False
    issue = res.issues[0]
    assert issue.kind == JsonIssueKind.MISMATCHED_BRACKET
    assert issue.location is not None
    assert issue.location.line == 1 and issue.location.column == 12
    assert '第 1 行第 7 列打开的 "["' in issue.detail
    assert '期望 "]"' in issue.detail


def test_syntax_extra_closing_bracket() -> None:
    res = validate_json_text('{"a": 1}}', subject="工具 demo 的参数")
    assert res.ok is False
    assert res.issues[0].kind == JsonIssueKind.MISMATCHED_BRACKET
    assert res.issues[0].location is not None
    assert res.issues[0].location.column == 9


def test_syntax_unclosed_string_at_eof_and_raw_newline() -> None:
    res_eof = validate_json_text('{"mode": "tail}', subject="工具 demo 的参数")
    assert res_eof.ok is False
    assert res_eof.issues[0].kind == JsonIssueKind.UNCLOSED_STRING
    assert res_eof.issues[0].location is not None
    assert res_eof.issues[0].location.column == 10

    res_nl = validate_json_text('{"mode": "line1\nline2"}', subject="工具 demo 的参数")
    assert res_nl.ok is False
    assert res_nl.issues[0].kind == JsonIssueKind.UNCLOSED_STRING
    assert "未转义的换行符" in res_nl.issues[0].detail


def test_syntax_trailing_comma_missing_comma_and_missing_colon() -> None:
    res_trailing = validate_json_text('{"a": 1,}', subject="工具 demo 的参数")
    assert res_trailing.ok is False
    assert res_trailing.issues[0].kind == JsonIssueKind.TRAILING_COMMA
    assert res_trailing.issues[0].location is not None
    assert res_trailing.issues[0].location.column == 8

    res_missing_comma = validate_json_text('{"a": 1 "b": 2}', subject="工具 demo 的参数")
    assert res_missing_comma.ok is False
    assert res_missing_comma.issues[0].kind == JsonIssueKind.MISSING_COMMA
    assert res_missing_comma.issues[0].location is not None
    assert res_missing_comma.issues[0].location.column == 9

    res_missing_colon = validate_json_text('{"a" 1}', subject="工具 demo 的参数")
    assert res_missing_colon.ok is False
    assert res_missing_colon.issues[0].kind == JsonIssueKind.MISSING_COLON
    assert res_missing_colon.issues[0].location is not None
    assert res_missing_colon.issues[0].location.column == 6


def test_syntax_single_quote_unquoted_key_and_invalid_constants() -> None:
    res_sq = validate_json_text("{'a': 1}", subject="工具 demo 的参数")
    assert res_sq.ok is False
    assert res_sq.issues[0].kind == JsonIssueKind.SINGLE_QUOTE

    res_uq = validate_json_text("{a: 1}", subject="工具 demo 的参数")
    assert res_uq.ok is False
    assert res_uq.issues[0].kind == JsonIssueKind.UNQUOTED_KEY

    for bad in ('{"x": NaN}', '{"x": Infinity}', '{"x": -Infinity}', '{"x": True}', '{"x": None}'):
        res_const = validate_json_text(bad, subject="工具 demo 的参数")
        assert res_const.ok is False
        assert res_const.issues[0].kind == JsonIssueKind.INVALID_CONSTANT


def test_syntax_invalid_escape_and_bad_number_and_extra_data() -> None:
    res_esc = validate_json_text(r'{"path": "G:\project\agent"}', subject="工具 demo 的参数")
    assert res_esc.ok is False
    assert res_esc.issues[0].kind == JsonIssueKind.SYNTAX_ERROR
    assert r"\p" in res_esc.issues[0].detail

    res_num = validate_json_text('{"n": 01}', subject="工具 demo 的参数")
    assert res_num.ok is False
    assert res_num.issues[0].kind == JsonIssueKind.SYNTAX_ERROR
    assert "前导零" in res_num.issues[0].detail

    res_bad_num = validate_json_text('{"n": 123abc}', subject="工具 demo 的参数")
    assert res_bad_num.ok is False
    assert res_bad_num.issues[0].kind == JsonIssueKind.SYNTAX_ERROR
    assert "123abc" in res_bad_num.issues[0].detail

    res_extra = validate_json_text('{"a": 1} {"b": 2}', subject="工具 demo 的参数")
    assert res_extra.ok is False
    assert res_extra.issues[0].kind == JsonIssueKind.SYNTAX_ERROR
    assert "多余内容" in res_extra.issues[0].detail


def test_syntax_oversized_malformed_json_stays_bounded_and_fast() -> None:
    huge_bad = '{"k": "' + ("x" * 300_000) + '", "tail": }'
    started = time.perf_counter()
    res = validate_json_text(huge_bad, subject="工具 big 的参数")
    elapsed_ms = (time.perf_counter() - started) * 1000
    assert res.ok is False
    assert res.issues[0].location is not None
    assert elapsed_ms < 200
    assert len(res.message) < 1000


def test_syntax_redacts_snippet_for_sensitive_key_value() -> None:
    res = validate_json_text('{"api_key": \'sk-secret-value-12345\'}', subject="配置项 headers")
    assert res.ok is False
    assert res.issues[0].kind == JsonIssueKind.SINGLE_QUOTE
    assert "sk-secret-value-12345" not in res.message


# ═══════════════════════════════════════════════════════════════
# 2. 顶层容器与 Pydantic v2 结构诊断
# ═══════════════════════════════════════════════════════════════


def test_root_type_error_and_non_object_opt_out() -> None:
    res_arr = validate_json_text("[1, 2, 3]", subject="工具 demo 的参数", require_object=True)
    assert res_arr.ok is False
    assert res_arr.issues[0].kind == JsonIssueKind.ROOT_TYPE_ERROR
    assert "数组" in res_arr.issues[0].detail

    res_ok = validate_json_text("[1, 2, 3]", subject="配置项 list_cfg", require_object=False)
    assert res_ok.ok is True
    assert res_ok.value == [1, 2, 3]


def test_pydantic_terminal_read_output_extra_wait_for_reproduction() -> None:
    payload = {
        "call_id": "ro96",
        "problem_id": "653b7320-844f-480f-a22a-3cbe69be7507",
        "type": "read",
        "terminal_id": "term-f11f8c88d6d94efeb1b814ac",
        "command_id": "cmd-af862b9a4fd94204aba5844d",
        "mode": "tail",
        "tail_lines": 40,
        "offset": 0,
        "limit_lines": 100,
        "limit_chars": 16000,
        "after_chunk_index": None,
        "wait_for": "0",
        "wait_timeout_ms": 35000,
        "query": None,
        "case_sensitive": False,
    }
    res = validate_json_object(
        payload,
        subject="工具 terminal_read_output 的参数",
        model=TerminalReadOutputToolRequest,
    )
    assert res.ok is False
    assert len(res.issues) == 1
    assert res.issues[0].kind == JsonIssueKind.UNKNOWN_FIELD
    assert res.issues[0].path == "wait_for"
    assert "\n" not in res.summary
    assert "字段 wait_for 不存在" in res.summary
    assert "[不存在的字段] 位置：wait_for" in res.message
    assert "wait_timeout_ms" in res.message
    # 不得泄露内部类名、框架错误码、文档外链或猜测性建议
    assert "TerminalReadOutputToolRequest" not in res.message
    assert "extra_forbidden" not in res.message
    assert "errors.pydantic.dev" not in res.message
    assert "你是不是想填" not in res.message
    assert "建议" not in res.message


def test_pydantic_nested_missing_enum_range_union_and_redaction() -> None:
    bad = {
        "mode": "turbo",
        "retries": "not-an-int",
        "union_val": {"nested": 1},
        "api_key": 123456,
        "ranges": [
            {"start_line": 0, "line_count": 10, "extra_nested": True},
        ],
    }
    res = validate_json_object(bad, subject="工具 sample 的参数", model=_SampleRequest)
    assert res.ok is False

    by_path = {(i.kind, i.path): i for i in res.issues}
    assert (JsonIssueKind.MISSING_FIELD, "name") in by_path
    assert (JsonIssueKind.UNKNOWN_FIELD, "ranges[0].extra_nested") in by_path
    assert "start_line、line_count" in by_path[(JsonIssueKind.UNKNOWN_FIELD, "ranges[0].extra_nested")].detail
    assert (JsonIssueKind.INVALID_ENUM, "mode") in by_path
    assert '"fast"' in by_path[(JsonIssueKind.INVALID_ENUM, "mode")].detail
    assert (JsonIssueKind.OUT_OF_RANGE, "ranges[0].start_line") in by_path

    # Union 归并：retries（int | None）与 union_val（int | str）各只产出一条清晰类型错，且不带 .int/.str 内部路径
    retries_issues = [i for i in res.issues if i.path == "retries"]
    assert len(retries_issues) == 1
    assert retries_issues[0].kind == JsonIssueKind.INVALID_TYPE
    assert "整数或null" in retries_issues[0].detail.replace(" ", "")

    union_issues = [i for i in res.issues if i.path == "union_val"]
    assert len(union_issues) == 1
    assert union_issues[0].kind == JsonIssueKind.INVALID_TYPE
    assert "整数" in union_issues[0].detail and "字符串" in union_issues[0].detail

    # 敏感字段 api_key 报错值已脱敏
    assert "123456" not in res.message
    assert "[已脱敏]" in res.message


def test_pydantic_model_validator_strips_value_error_prefix() -> None:
    res = validate_json_object({"name": "forbidden"}, subject="工具 sample 的参数", model=_SampleRequest)
    assert res.ok is False
    assert res.issues[0].kind == JsonIssueKind.CONSTRAINT_VIOLATION
    assert "Value error," not in res.message
    assert "name 不能设置为保留词 forbidden。" in res.message


def test_formatter_truncates_excess_issues() -> None:
    bad = {f"extra_{i}": i for i in range(12)}
    bad["name"] = "ok"
    res = validate_json_object(bad, subject="工具 sample 的参数", model=_SampleRequest, max_issues=3)
    assert res.ok is False
    assert len(res.issues) == 12
    assert "……其余 9 处错误已省略。" in res.message


# ═══════════════════════════════════════════════════════════════
# 3. JSON Schema 字典校验适配
# ═══════════════════════════════════════════════════════════════


def test_json_schema_validation_unknown_missing_type_enum_and_range() -> None:
    schema = {
        "type": "object",
        "additionalProperties": False,
        "required": ["query", "limit"],
        "properties": {
            "query": {"type": "string", "minLength": 1},
            "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            "mode": {"type": "string", "enum": ["exact", "fuzzy"]},
            "cursor": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        },
    }
    res = validate_json_text(
        '{"limit": 200, "mode": "bad", "cursor": "abc", "ghost": 1}',
        subject="MCP 工具 demo.search 的参数",
        json_schema=schema,
    )
    assert res.ok is False
    kinds_by_path = {(i.kind, i.path) for i in res.issues}
    assert (JsonIssueKind.MISSING_FIELD, "query") in kinds_by_path
    assert (JsonIssueKind.UNKNOWN_FIELD, "ghost") in kinds_by_path
    assert (JsonIssueKind.OUT_OF_RANGE, "limit") in kinds_by_path
    assert (JsonIssueKind.INVALID_ENUM, "mode") in kinds_by_path
    assert (JsonIssueKind.INVALID_TYPE, "cursor") in kinds_by_path


# ═══════════════════════════════════════════════════════════════
# 4. 四类业务入口端到端接入验证
# ═══════════════════════════════════════════════════════════════


@pytest.mark.asyncio
async def test_local_tool_service_returns_human_readable_validation_error() -> None:
    gateway = LocalToolFactory.create()
    res = await gateway.execute_tool(
        ToolExecuteRequest(
            tool_name="terminal_read_output",
            params={
                "call_id": "ro96",
                "problem_id": "p-1",
                "type": "read",
                "terminal_id": "term-1",
                "command_id": "cmd-1",
                "wait_for": "0",
                "wait_timeout_ms": 1000,
            },
        )
    )
    assert res.success is False
    assert res.error_code == "ValidationError"
    assert res.error_message is not None
    assert "字段 wait_for 不存在" in res.error_message
    assert "[不存在的字段] 位置：wait_for" in res.error_message
    assert "TerminalReadOutputToolRequest" not in res.error_message
    assert "errors.pydantic.dev" not in res.error_message


@pytest.mark.asyncio
async def test_normalization_records_human_readable_syntax_diagnostic() -> None:
    raw_resp = {
        "id": "resp-1",
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_broken",
                            "type": "function",
                            "function": {
                                "name": "terminal_read_output",
                                "arguments": '{"terminal_id": "t1", "mode": "tail"',
                            },
                        }
                    ],
                }
            }
        ],
    }
    result = await normalize_provider_response(
        "openai_chat_completions",
        raw_resp,
        NormalizeContext(vendor="opencode", request_id="req-1"),
    )
    assert "call_broken" in result.invalid_tool_calls
    diag = result.invalid_tool_calls["call_broken"]
    assert "工具 terminal_read_output 的参数 JSON 语法不合法" in diag
    assert "[括号未闭合]" in diag
    assert '第 1 行第 1 列（"{"）' in diag


@pytest.mark.asyncio
async def test_mcp_call_tool_returns_human_readable_json_error() -> None:
    req = McpCallToolRequest(
        call_id="c1",
        problem_id="p-1",
        type="read",
        service_id="demo",
        tool_name="ping",
        arguments='{"a": 1,}',
    )
    res = await mcp_call_tool(req)
    assert res.success is False
    assert res.error_code == "ValidationError"
    assert res.error_message is not None
    assert "[多余逗号]" in res.error_message
    assert "第 1 行第 8 列" in res.error_message


def test_llm_registry_validate_json_string_raises_human_readable_error() -> None:
    with pytest.raises(ValueError) as exc_info:
        validate_json_string('{"temperature": 0.5', "custom_request_params")
    msg = str(exc_info.value)
    assert "配置项 custom_request_params JSON 语法不合法" in msg
    assert "[括号未闭合]" in msg
    assert "^" in msg

    # 合法的非对象 JSON（如 tool_choice="auto"）继续通过
    validate_json_string('"auto"', "tool_choice")
    validate_json_string(None, "tool_choice")
