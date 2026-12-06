"""面向人类阅读的 JSON 校验错误格式化器。

设计原则：
1. 只陈述客观事实：位置 + 错误类型 + 具体原因（不做启发式猜测，不编造修改建议）。
2. 首行 summary 必须为单行完整结论，适配前端单行截断展示。
3. 不输出 Python 内部类名、框架错误码或外部文档链接。
"""
from __future__ import annotations

from collections.abc import Sequence

from agent_runtime.infrastructure.json_validation.models import (
    ISSUE_KIND_PRIORITY,
    JsonIssueKind,
    JsonValidationIssue,
)

_SYNTAX_KINDS = frozenset(
    {
        JsonIssueKind.EMPTY_INPUT,
        JsonIssueKind.UNCLOSED_BRACKET,
        JsonIssueKind.MISMATCHED_BRACKET,
        JsonIssueKind.UNCLOSED_STRING,
        JsonIssueKind.TRAILING_COMMA,
        JsonIssueKind.MISSING_COMMA,
        JsonIssueKind.MISSING_COLON,
        JsonIssueKind.SINGLE_QUOTE,
        JsonIssueKind.UNQUOTED_KEY,
        JsonIssueKind.INVALID_CONSTANT,
        JsonIssueKind.SYNTAX_ERROR,
    }
)


def sort_issues(issues: Sequence[JsonValidationIssue]) -> tuple[JsonValidationIssue, ...]:
    """按错误严重度与原始顺序稳定排序。"""
    return tuple(sorted(issues, key=lambda item: ISSUE_KIND_PRIORITY.get(item.kind, 999)))


def render_human_validation_message(
    issues: Sequence[JsonValidationIssue],
    *,
    subject: str,
    max_issues: int = 8,
) -> tuple[str, str]:
    """渲染单行总结 summary 与完整多行人类可读 message。"""
    ordered = sort_issues(issues)
    if not ordered:
        summary = f"{subject}不合法。"
        return summary, summary

    effective_max = max(1, max_issues)
    summary = _build_summary(ordered, subject=subject)
    lines: list[str] = [summary]

    shown = ordered[:effective_max]
    for index, issue in enumerate(shown, start=1):
        position = _format_issue_position(issue)
        lines.append(f"{index}. [{issue.label}] 位置：{position}")
        lines.append(f"   说明：{issue.detail}")
        if issue.location is not None and issue.location.snippet:
            lines.append("   片段：")
            for snippet_line in issue.location.snippet.splitlines():
                lines.append(f"   {snippet_line}")

    remaining = len(ordered) - len(shown)
    if remaining > 0:
        lines.append(f"……其余 {remaining} 处错误已省略。")

    return summary, "\n".join(lines)


def _build_summary(ordered: Sequence[JsonValidationIssue], *, subject: str) -> str:
    first = ordered[0]
    if first.kind in _SYNTAX_KINDS:
        clause = _syntax_summary_clause(first)
        return f"{subject} JSON 语法不合法：{clause}。"

    clauses: list[str] = []
    for issue in ordered:
        clause = _structure_summary_clause(issue)
        if clause not in clauses:
            clauses.append(clause)
        if len(clauses) >= 2:
            break

    joined = "、".join(clauses)
    if len(ordered) > len(clauses):
        joined += "等"
    return f"{subject}不合法：{joined}（共 {len(ordered)} 处错误）。"


def _syntax_summary_clause(issue: JsonValidationIssue) -> str:
    loc = issue.location
    loc_prefix = f"第 {loc.line} 行第 {loc.column} 列" if loc is not None else ""
    if issue.kind == JsonIssueKind.EMPTY_INPUT:
        return "输入内容为空"
    if issue.kind == JsonIssueKind.UNCLOSED_BRACKET:
        return "存在未闭合的括号"
    if issue.kind == JsonIssueKind.MISMATCHED_BRACKET:
        return f"{loc_prefix}括号不匹配" if loc_prefix else "括号不匹配"
    if issue.kind == JsonIssueKind.UNCLOSED_STRING:
        return f"{loc_prefix}字符串引号未闭合" if loc_prefix else "字符串引号未闭合"
    if issue.kind == JsonIssueKind.TRAILING_COMMA:
        return f"{loc_prefix}存在多余逗号" if loc_prefix else "存在多余逗号"
    if issue.kind == JsonIssueKind.MISSING_COMMA:
        return f"{loc_prefix}缺少逗号" if loc_prefix else "缺少逗号"
    if issue.kind == JsonIssueKind.MISSING_COLON:
        return f"{loc_prefix}缺少冒号" if loc_prefix else "缺少冒号"
    if issue.kind == JsonIssueKind.SINGLE_QUOTE:
        return f"{loc_prefix}使用了非法单引号" if loc_prefix else "使用了非法单引号"
    if issue.kind == JsonIssueKind.UNQUOTED_KEY:
        return f"{loc_prefix}对象键名未加双引号" if loc_prefix else "对象键名未加双引号"
    if issue.kind == JsonIssueKind.INVALID_CONSTANT:
        return f"{loc_prefix}存在非法常量" if loc_prefix else "存在非法常量"
    return f"{loc_prefix}存在语法错误" if loc_prefix else "存在语法错误"


def _structure_summary_clause(issue: JsonValidationIssue) -> str:
    path = issue.path
    if issue.kind == JsonIssueKind.ROOT_TYPE_ERROR:
        return "顶层结构不是 JSON 对象"
    if issue.kind == JsonIssueKind.MISSING_FIELD:
        return f"缺少必填字段 {path}" if path else "缺少必填字段"
    if issue.kind == JsonIssueKind.UNKNOWN_FIELD:
        return f"字段 {path} 不存在" if path else "存在未定义字段"
    if issue.kind == JsonIssueKind.INVALID_TYPE:
        return f"字段 {path} 类型错误" if path else "数据类型错误"
    if issue.kind == JsonIssueKind.INVALID_ENUM:
        return f"字段 {path} 取值不在允许范围内" if path else "取值不在允许范围内"
    if issue.kind == JsonIssueKind.OUT_OF_RANGE:
        return f"字段 {path} 数值或长度超出范围" if path else "数值或长度超出范围"
    return f"字段 {path} 不满足校验规则" if path else "不满足校验规则"


def _format_issue_position(issue: JsonValidationIssue) -> str:
    if issue.location is not None:
        base = f"第 {issue.location.line} 行第 {issue.location.column} 列"
        return f"{base}（文本末尾）" if issue.location.at_eof else base
    return issue.path or "根节点"
