"""通用 JSON 参数校验模块的不可变值对象与脱敏/值预览工具。"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
from typing import Any, Generic, TypeVar

T = TypeVar("T")

MAX_VALUE_PREVIEW_CHARS = 60

_SENSITIVE_KEY_FRAGMENTS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "refresh_key",
    "authorization",
    "credential",
    "cookie",
    "private_key",
)


class JsonIssueKind(str, Enum):
    """统一的 JSON 校验错误分类（涵盖语法层与结构层）。"""

    # ── 语法层 ──
    EMPTY_INPUT = "empty_input"
    UNCLOSED_BRACKET = "unclosed_bracket"
    MISMATCHED_BRACKET = "mismatched_bracket"
    UNCLOSED_STRING = "unclosed_string"
    TRAILING_COMMA = "trailing_comma"
    MISSING_COMMA = "missing_comma"
    MISSING_COLON = "missing_colon"
    SINGLE_QUOTE = "single_quote"
    UNQUOTED_KEY = "unquoted_key"
    INVALID_CONSTANT = "invalid_constant"
    SYNTAX_ERROR = "syntax_error"

    # ── 结构层 ──
    ROOT_TYPE_ERROR = "root_type_error"
    MISSING_FIELD = "missing_field"
    UNKNOWN_FIELD = "unknown_field"
    INVALID_TYPE = "invalid_type"
    INVALID_ENUM = "invalid_enum"
    OUT_OF_RANGE = "out_of_range"
    CONSTRAINT_VIOLATION = "constraint_violation"


ISSUE_KIND_LABELS: dict[JsonIssueKind, str] = {
    JsonIssueKind.EMPTY_INPUT: "JSON 为空",
    JsonIssueKind.UNCLOSED_BRACKET: "括号未闭合",
    JsonIssueKind.MISMATCHED_BRACKET: "括号不匹配",
    JsonIssueKind.UNCLOSED_STRING: "引号未闭合",
    JsonIssueKind.TRAILING_COMMA: "多余逗号",
    JsonIssueKind.MISSING_COMMA: "缺少逗号",
    JsonIssueKind.MISSING_COLON: "缺少冒号",
    JsonIssueKind.SINGLE_QUOTE: "单引号非法",
    JsonIssueKind.UNQUOTED_KEY: "键名未加引号",
    JsonIssueKind.INVALID_CONSTANT: "非法常量",
    JsonIssueKind.SYNTAX_ERROR: "JSON 语法错误",
    JsonIssueKind.ROOT_TYPE_ERROR: "顶层结构错误",
    JsonIssueKind.MISSING_FIELD: "缺少必填字段",
    JsonIssueKind.UNKNOWN_FIELD: "不存在的字段",
    JsonIssueKind.INVALID_TYPE: "字段类型错误",
    JsonIssueKind.INVALID_ENUM: "取值不在允许范围内",
    JsonIssueKind.OUT_OF_RANGE: "数值或长度超出范围",
    JsonIssueKind.CONSTRAINT_VIOLATION: "参数规则不满足",
}

ISSUE_KIND_PRIORITY: dict[JsonIssueKind, int] = {
    JsonIssueKind.EMPTY_INPUT: 0,
    JsonIssueKind.UNCLOSED_STRING: 1,
    JsonIssueKind.MISMATCHED_BRACKET: 2,
    JsonIssueKind.UNCLOSED_BRACKET: 3,
    JsonIssueKind.TRAILING_COMMA: 4,
    JsonIssueKind.MISSING_COLON: 5,
    JsonIssueKind.MISSING_COMMA: 6,
    JsonIssueKind.SINGLE_QUOTE: 7,
    JsonIssueKind.UNQUOTED_KEY: 8,
    JsonIssueKind.INVALID_CONSTANT: 9,
    JsonIssueKind.SYNTAX_ERROR: 10,
    JsonIssueKind.ROOT_TYPE_ERROR: 20,
    JsonIssueKind.MISSING_FIELD: 30,
    JsonIssueKind.UNKNOWN_FIELD: 40,
    JsonIssueKind.INVALID_TYPE: 50,
    JsonIssueKind.INVALID_ENUM: 60,
    JsonIssueKind.OUT_OF_RANGE: 70,
    JsonIssueKind.CONSTRAINT_VIOLATION: 80,
}


@dataclass(frozen=True, slots=True)
class SyntaxLocation:
    """JSON 文本语法错误精确位置及局部片段。"""

    line: int
    column: int
    pos: int
    snippet: str = ""
    at_eof: bool = False


@dataclass(frozen=True, slots=True)
class JsonValidationIssue:
    """单条面向人类可读的 JSON 校验错误事实。"""

    kind: JsonIssueKind
    path: str
    detail: str
    allowed_fields: tuple[str, ...] = ()
    allowed_values: tuple[str, ...] = ()
    location: SyntaxLocation | None = None

    @property
    def label(self) -> str:
        return ISSUE_KIND_LABELS[self.kind]


@dataclass(frozen=True, slots=True)
class JsonValidationResult(Generic[T]):
    """统一的 JSON 校验结果。"""

    ok: bool
    value: T | None
    issues: tuple[JsonValidationIssue, ...]
    summary: str
    message: str


def is_sensitive_field_name(path_or_key: str) -> bool:
    """判断字段名或路径末段是否属于凭据类敏感字段。"""
    if not path_or_key:
        return False
    tail = path_or_key.rsplit(".", 1)[-1]
    if "[" in tail:
        tail = tail.split("[", 1)[0]
    lowered = tail.strip().lower()
    if not lowered:
        return False
    return any(fragment in lowered for fragment in _SENSITIVE_KEY_FRAGMENTS)


def describe_python_type(value: Any) -> str:
    """将 Python 值映射为面向人类的中文 JSON 类型名。"""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "布尔值"
    if isinstance(value, int):
        return "整数"
    if isinstance(value, float):
        return "数字"
    if isinstance(value, str):
        return "字符串"
    if isinstance(value, (list, tuple)):
        return "数组"
    if isinstance(value, dict):
        return "对象"
    return type(value).__name__


def format_value_preview(
    value: Any,
    *,
    field_path: str = "",
    max_chars: int = MAX_VALUE_PREVIEW_CHARS,
) -> str:
    """将输入值渲染为简短、单行、已脱敏的可读预览。"""
    if is_sensitive_field_name(field_path):
        return "[已脱敏]"
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        compact = value.replace("\r", "\\r").replace("\n", "\\n")
        if len(compact) > max_chars:
            compact = compact[: max_chars - 3] + "..."
        return json.dumps(compact, ensure_ascii=False)
    try:
        rendered = json.dumps(value, ensure_ascii=False)
    except (TypeError, ValueError):
        rendered = repr(value)
    rendered = rendered.replace("\r", "\\r").replace("\n", "\\n")
    if len(rendered) > max_chars:
        rendered = rendered[: max_chars - 3] + "..."
    return rendered
