"""JSON 语法精确诊断器（单遍 FSM 词法扫描 + 括号栈 + 局部切片指针）。

设计原则：
1. 仅在标准库 json.loads 解析失败后调用，合法 JSON 路径零额外开销。
2. 严格有界（单次最多全量扫描 256 KiB、最大嵌套深度 128），无回溯正则，不阻塞事件循环。
3. 只客观报告错误位置与错误类型，不做静默自动修复，不编造修改建议。
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import unicodedata

from agent_runtime.infrastructure.json_validation.models import (
    JsonIssueKind,
    JsonValidationIssue,
    SyntaxLocation,
    is_sensitive_field_name,
)

MAX_SCAN_CHARS = 262_144
MAX_NESTING_DEPTH = 128
_SNIPPET_LEFT_CONTEXT = 40
_SNIPPET_RIGHT_CONTEXT = 30
_MAX_REPORTED_UNCLOSED = 5

_VALID_SINGLE_ESCAPES = frozenset({'"', "\\", "/", "b", "f", "n", "r", "t"})
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")
_WHITESPACE = frozenset(" \t\r\n")
_MATCHING_CLOSE = {"{": "}", "[": "]"}
_MATCHING_OPEN = {"}": "{", "]": "["}


@dataclass(slots=True)
class _ContainerFrame:
    kind: str  # "object" | "array"
    open_char: str  # "{" | "["
    line: int
    col: int
    pos: int
    state: str
    last_comma: tuple[int, int, int] | None = None
    last_key: str = ""


def reject_nonfinite_constant(token: str) -> None:
    """json.loads parse_constant 回调：拒绝 NaN / Infinity / -Infinity。"""
    raise ValueError(f"Non-standard JSON constant: {token}")


def diagnose_json_syntax(
    raw_text: str,
    decode_error: json.JSONDecodeError | ValueError | None = None,
    *,
    reject_nonfinite: bool = True,
) -> JsonValidationIssue:
    """对解析失败的 JSON 文本执行确定性语法诊断，返回带行列与局部切片的错误事实。"""
    if not raw_text or not raw_text.strip():
        return JsonValidationIssue(
            kind=JsonIssueKind.EMPTY_INPUT,
            path="",
            detail="输入内容为空，无法解析为 JSON。",
            location=SyntaxLocation(line=1, column=1, pos=0, snippet="", at_eof=True),
        )

    if len(raw_text) > MAX_SCAN_CHARS:
        return _diagnose_from_decode_error(raw_text, decode_error)

    scanned = _scan_json_syntax(raw_text, reject_nonfinite=reject_nonfinite)
    if scanned is not None:
        return scanned

    return _diagnose_from_decode_error(raw_text, decode_error)


def _scan_json_syntax(raw_text: str, *, reject_nonfinite: bool) -> JsonValidationIssue | None:
    length = len(raw_text)
    pos = 0
    line = 1
    col = 1
    stack: list[_ContainerFrame] = []
    root_state = "expect_value"  # "expect_value" | "done"

    def advance_char() -> str:
        nonlocal pos, line, col
        ch = raw_text[pos]
        pos += 1
        if ch == "\n":
            line += 1
            col = 1
        else:
            col += 1
        return ch

    def skip_ws() -> None:
        while pos < length and raw_text[pos] in _WHITESPACE:
            advance_char()

    def make_issue(
        kind: JsonIssueKind,
        detail: str,
        *,
        err_line: int,
        err_col: int,
        err_pos: int,
        at_eof: bool = False,
        redact_snippet: bool = False,
    ) -> JsonValidationIssue:
        snippet = "" if redact_snippet else _build_snippet(raw_text, err_pos)
        return JsonValidationIssue(
            kind=kind,
            path="",
            detail=detail,
            location=SyntaxLocation(
                line=err_line,
                column=err_col,
                pos=err_pos,
                snippet=snippet,
                at_eof=at_eof,
            ),
        )

    def current_key_is_sensitive() -> bool:
        return bool(stack and stack[-1].kind == "object" and is_sensitive_field_name(stack[-1].last_key))

    def expect_value_here() -> bool:
        if not stack:
            return root_state == "expect_value"
        top = stack[-1]
        if top.kind == "object":
            return top.state == "value"
        return top.state in ("value_or_end", "value_after_comma")

    def mark_value_completed() -> None:
        nonlocal root_state
        if not stack:
            root_state = "done"
            return
        stack[-1].state = "comma_or_end"
        stack[-1].last_comma = None

    def scan_string() -> tuple[str | None, JsonValidationIssue | None]:
        start_line, start_col, start_pos = line, col, pos
        redact = current_key_is_sensitive()
        advance_char()  # consume opening '"'
        chars: list[str] = []
        while pos < length:
            ch = raw_text[pos]
            if ch == '"':
                advance_char()
                return "".join(chars), None
            if ch == "\\":
                esc_line, esc_col, esc_pos = line, col, pos
                advance_char()
                if pos >= length:
                    return None, make_issue(
                        JsonIssueKind.UNCLOSED_STRING,
                        f"第 {start_line} 行第 {start_col} 列打开的双引号字符串在转义符 \"\\\" 后提前结束，未闭合。",
                        err_line=start_line,
                        err_col=start_col,
                        err_pos=start_pos,
                        at_eof=True,
                        redact_snippet=redact,
                    )
                nxt = raw_text[pos]
                if nxt in _VALID_SINGLE_ESCAPES:
                    advance_char()
                    chars.append(nxt)
                    continue
                if nxt == "u":
                    advance_char()
                    hex_chars = raw_text[pos : pos + 4]
                    if len(hex_chars) < 4 or any(h not in _HEX_DIGITS for h in hex_chars):
                        return None, make_issue(
                            JsonIssueKind.SYNTAX_ERROR,
                            "字符串中的 Unicode 转义 \\u 后必须跟 4 位十六进制字符。",
                            err_line=esc_line,
                            err_col=esc_col,
                            err_pos=esc_pos,
                            redact_snippet=redact,
                        )
                    for _ in range(4):
                        advance_char()
                    chars.append(chr(int(hex_chars, 16)))
                    continue
                return None, make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"字符串中存在非法转义序列 \"\\{nxt}\"（标准 JSON 仅支持 \\\"、\\\\、\\/、\\b、\\f、\\n、\\r、\\t 及 \\uXXXX）。",
                    err_line=esc_line,
                    err_col=esc_col,
                    err_pos=esc_pos,
                    redact_snippet=redact,
                )
            if ch in ("\n", "\r"):
                return None, make_issue(
                    JsonIssueKind.UNCLOSED_STRING,
                    f"第 {start_line} 行第 {start_col} 列打开的双引号字符串在第 {line} 行第 {col} 列遇到未转义的换行符，字符串未正常闭合。",
                    err_line=line,
                    err_col=col,
                    err_pos=pos,
                    redact_snippet=redact,
                )
            if ord(ch) < 0x20:
                return None, make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"字符串内部包含未转义的控制字符（0x{ord(ch):02x}）。",
                    err_line=line,
                    err_col=col,
                    err_pos=pos,
                    redact_snippet=redact,
                )
            chars.append(advance_char())

        return None, make_issue(
            JsonIssueKind.UNCLOSED_STRING,
            f"第 {start_line} 行第 {start_col} 列打开的双引号字符串直到文本结束仍未闭合。",
            err_line=start_line,
            err_col=start_col,
            err_pos=start_pos,
            at_eof=True,
            redact_snippet=redact,
        )

    def scan_number() -> JsonValidationIssue | None:
        start_line, start_col, start_pos = line, col, pos
        redact = current_key_is_sensitive()
        if raw_text[pos] == "-":
            advance_char()
            if pos >= length or not raw_text[pos].isdigit():
                # Could be -Infinity
                if raw_text[pos : pos + 8] == "Infinity":
                    for _ in range(8):
                        advance_char()
                    if reject_nonfinite:
                        return make_issue(
                            JsonIssueKind.INVALID_CONSTANT,
                            "存在非标准 JSON 常量 \"-Infinity\"（标准 JSON 仅支持有限数字及 true、false、null）。",
                            err_line=start_line,
                            err_col=start_col,
                            err_pos=start_pos,
                            redact_snippet=redact,
                        )
                    return None
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    "负号 \"-\" 后缺少数字。",
                    err_line=start_line,
                    err_col=start_col,
                    err_pos=start_pos,
                    redact_snippet=redact,
                )
        if raw_text[pos] == "0":
            advance_char()
            if pos < length and raw_text[pos].isdigit():
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    "标准 JSON 数字不允许存在前导零。",
                    err_line=start_line,
                    err_col=start_col,
                    err_pos=start_pos,
                    redact_snippet=redact,
                )
        else:
            while pos < length and raw_text[pos].isdigit():
                advance_char()
        if pos < length and raw_text[pos] == ".":
            advance_char()
            if pos >= length or not raw_text[pos].isdigit():
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    "小数点 \".\" 后缺少数字。",
                    err_line=start_line,
                    err_col=start_col,
                    err_pos=start_pos,
                    redact_snippet=redact,
                )
            while pos < length and raw_text[pos].isdigit():
                advance_char()
        if pos < length and raw_text[pos] in ("e", "E"):
            advance_char()
            if pos < length and raw_text[pos] in ("+", "-"):
                advance_char()
            if pos >= length or not raw_text[pos].isdigit():
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    "科学计数法指数符号后缺少数字。",
                    err_line=start_line,
                    err_col=start_col,
                    err_pos=start_pos,
                    redact_snippet=redact,
                )
            while pos < length and raw_text[pos].isdigit():
                advance_char()
        if pos < length and (raw_text[pos].isalnum() or raw_text[pos] in ("_", ".")):
            bad_end = pos
            while bad_end < length and (raw_text[bad_end].isalnum() or raw_text[bad_end] in ("_", ".")):
                bad_end += 1
            bad_token = raw_text[start_pos:bad_end]
            return make_issue(
                JsonIssueKind.SYNTAX_ERROR,
                f"非法数字格式 \"{bad_token}\"。",
                err_line=start_line,
                err_col=start_col,
                err_pos=start_pos,
                redact_snippet=redact,
            )
        return None

    def read_bare_identifier() -> tuple[str, int, int, int]:
        start_line, start_col, start_pos = line, col, pos
        while pos < length and (raw_text[pos].isalnum() or raw_text[pos] in ("_", "$")):
            advance_char()
        return raw_text[start_pos:pos], start_line, start_col, start_pos

    while True:
        skip_ws()
        if pos >= length:
            break

        ch = raw_text[pos]
        tok_line, tok_col, tok_pos = line, col, pos

        # 顶层值已经完整闭合后又出现额外 token
        if not stack and root_state == "done":
            if ch in ("}", "]"):
                return make_issue(
                    JsonIssueKind.MISMATCHED_BRACKET,
                    f"多余的闭合符号 \"{ch}\"，前面没有对应的开括号 \"{_MATCHING_OPEN[ch]}\"。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            return make_issue(
                JsonIssueKind.SYNTAX_ERROR,
                f"JSON 在此处之前已完整结束，但后面存在多余内容（以 \"{ch}\" 开头）。",
                err_line=tok_line,
                err_col=tok_col,
                err_pos=tok_pos,
            )

        # ── 处理闭合括号 } / ] ──
        if ch in ("}", "]"):
            if not stack:
                return make_issue(
                    JsonIssueKind.MISMATCHED_BRACKET,
                    f"多余的闭合符号 \"{ch}\"，前面没有对应的开括号 \"{_MATCHING_OPEN[ch]}\"。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            top = stack[-1]
            expected_close = _MATCHING_CLOSE[top.open_char]
            if ch != expected_close:
                return make_issue(
                    JsonIssueKind.MISMATCHED_BRACKET,
                    f"此处闭合符号为 \"{ch}\"，但最近未闭合的是第 {top.line} 行第 {top.col} 列打开的 \"{top.open_char}\"（期望 \"{expected_close}\"）。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            if top.state in ("key_after_comma", "value_after_comma") and top.last_comma is not None:
                c_line, c_col, c_pos = top.last_comma
                container_name = "对象" if top.kind == "object" else "数组"
                return make_issue(
                    JsonIssueKind.TRAILING_COMMA,
                    f"{container_name}最后一个元素后存在多余的逗号 \",\"。",
                    err_line=c_line,
                    err_col=c_col,
                    err_pos=c_pos,
                )
            if top.kind == "object" and top.state == "colon":
                return make_issue(
                    JsonIssueKind.MISSING_COLON,
                    f"对象键名 \"{top.last_key}\" 后缺少英文冒号 \":\" 与字段值。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            if top.kind == "object" and top.state == "value":
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"字段 \"{top.last_key}\" 的冒号 \":\" 后缺少字段值。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            advance_char()
            stack.pop()
            mark_value_completed()
            continue

        # ── 处理对象内非值状态（key / colon / comma） ──
        if stack and stack[-1].kind == "object":
            top = stack[-1]
            if top.state in ("key_or_end", "key_after_comma"):
                if ch == '"':
                    key_text, err = scan_string()
                    if err is not None:
                        return err
                    top.last_key = key_text or ""
                    top.state = "colon"
                    continue
                if ch == "'":
                    return make_issue(
                        JsonIssueKind.SINGLE_QUOTE,
                        "对象键名使用了单引号 \"'\"，标准 JSON 仅允许使用英文双引号 '\"'。",
                        err_line=tok_line,
                        err_col=tok_col,
                        err_pos=tok_pos,
                    )
                if ch == ",":
                    return make_issue(
                        JsonIssueKind.TRAILING_COMMA,
                        "对象中出现多余的逗号 \",\"。",
                        err_line=tok_line,
                        err_col=tok_col,
                        err_pos=tok_pos,
                    )
                if ch.isalpha() or ch in ("_", "$"):
                    ident, il, ic, ip = read_bare_identifier()
                    return make_issue(
                        JsonIssueKind.UNQUOTED_KEY,
                        f"对象键名 \"{ident}\" 未使用英文双引号包裹。",
                        err_line=il,
                        err_col=ic,
                        err_pos=ip,
                    )
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"此处期望用双引号包裹的对象键名，但实际遇到字符 \"{ch}\"。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )

            if top.state == "colon":
                if ch == ":":
                    advance_char()
                    top.state = "value"
                    continue
                return make_issue(
                    JsonIssueKind.MISSING_COLON,
                    f"对象键名 \"{top.last_key}\" 后缺少英文冒号 \":\"（实际遇到 \"{ch}\"）。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )

            if top.state == "comma_or_end":
                if ch == ",":
                    top.last_comma = (tok_line, tok_col, tok_pos)
                    advance_char()
                    top.state = "key_after_comma"
                    continue
                return make_issue(
                    JsonIssueKind.MISSING_COMMA,
                    f"对象相邻字段之间缺少英文逗号 \",\"（此处直接出现了 \"{ch}\"）。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )

        # ── 处理数组内逗号期待状态 ──
        if stack and stack[-1].kind == "array" and stack[-1].state == "comma_or_end":
            top = stack[-1]
            if ch == ",":
                top.last_comma = (tok_line, tok_col, tok_pos)
                advance_char()
                top.state = "value_after_comma"
                continue
            return make_issue(
                JsonIssueKind.MISSING_COMMA,
                f"数组相邻元素之间缺少英文逗号 \",\"（此处直接出现了 \"{ch}\"）。",
                err_line=tok_line,
                err_col=tok_col,
                err_pos=tok_pos,
            )

        # ── 以下均为“期望一个 JSON 值”的位置 ──
        if not expect_value_here():
            return make_issue(
                JsonIssueKind.SYNTAX_ERROR,
                f"此处出现意外字符 \"{ch}\"。",
                err_line=tok_line,
                err_col=tok_col,
                err_pos=tok_pos,
            )

        if ch == "{":
            if len(stack) >= MAX_NESTING_DEPTH:
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"JSON 嵌套层级超过最大限制（{MAX_NESTING_DEPTH} 层）。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            advance_char()
            stack.append(_ContainerFrame("object", "{", tok_line, tok_col, tok_pos, "key_or_end"))
            continue

        if ch == "[":
            if len(stack) >= MAX_NESTING_DEPTH:
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"JSON 嵌套层级超过最大限制（{MAX_NESTING_DEPTH} 层）。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            advance_char()
            stack.append(_ContainerFrame("array", "[", tok_line, tok_col, tok_pos, "value_or_end"))
            continue

        if ch == '"':
            _, err = scan_string()
            if err is not None:
                return err
            mark_value_completed()
            continue

        if ch == "'":
            return make_issue(
                JsonIssueKind.SINGLE_QUOTE,
                "字符串值使用了单引号 \"'\"，标准 JSON 仅允许使用英文双引号 '\"'。",
                err_line=tok_line,
                err_col=tok_col,
                err_pos=tok_pos,
                redact_snippet=current_key_is_sensitive(),
            )

        if ch == ",":
            if stack and stack[-1].kind == "object" and stack[-1].state == "value":
                return make_issue(
                    JsonIssueKind.SYNTAX_ERROR,
                    f"字段 \"{stack[-1].last_key}\" 的冒号 \":\" 后缺少字段值。",
                    err_line=tok_line,
                    err_col=tok_col,
                    err_pos=tok_pos,
                )
            return make_issue(
                JsonIssueKind.TRAILING_COMMA,
                "此处出现多余的逗号 \",\"（逗号前缺少元素值）。",
                err_line=tok_line,
                err_col=tok_col,
                err_pos=tok_pos,
            )

        if ch == "-" or ch.isdigit():
            err = scan_number()
            if err is not None:
                return err
            mark_value_completed()
            continue

        if ch.isalpha() or ch in ("_", "$"):
            ident, il, ic, ip = read_bare_identifier()
            if ident in ("true", "false", "null"):
                mark_value_completed()
                continue
            if ident in ("NaN", "Infinity"):
                if reject_nonfinite:
                    return make_issue(
                        JsonIssueKind.INVALID_CONSTANT,
                        f"存在非标准 JSON 常量 \"{ident}\"（标准 JSON 仅支持有限数字及 true、false、null）。",
                        err_line=il,
                        err_col=ic,
                        err_pos=ip,
                        redact_snippet=current_key_is_sensitive(),
                    )
                mark_value_completed()
                continue
            if ident in ("True", "False", "None", "undefined"):
                return make_issue(
                    JsonIssueKind.INVALID_CONSTANT,
                    f"存在非法常量 \"{ident}\"（标准 JSON 仅支持小写的 true、false、null）。",
                    err_line=il,
                    err_col=ic,
                    err_pos=ip,
                    redact_snippet=current_key_is_sensitive(),
                )
            return make_issue(
                JsonIssueKind.SYNTAX_ERROR,
                f"此处出现未加双引号的非法标识符 \"{ident}\"。",
                err_line=il,
                err_col=ic,
                err_pos=ip,
                redact_snippet=current_key_is_sensitive(),
            )

        return make_issue(
            JsonIssueKind.SYNTAX_ERROR,
            f"此处期望合法的 JSON 值，但实际遇到字符 \"{ch}\"。",
            err_line=tok_line,
            err_col=tok_col,
            err_pos=tok_pos,
            redact_snippet=current_key_is_sensitive(),
        )

    # ── EOF 阶段检查未闭合括号或悬空结构 ──
    if stack:
        top = stack[-1]
        eof_pos = length
        if top.state in ("key_after_comma", "value_after_comma") and top.last_comma is not None:
            c_line, c_col, c_pos = top.last_comma
            open_desc = _format_unclosed_stack(stack)
            return make_issue(
                JsonIssueKind.UNCLOSED_BRACKET,
                f"文本在第 {c_line} 行第 {c_col} 列的逗号 \",\" 后提前结束，且尚有 {len(stack)} 层括号未闭合，分别打开于{open_desc}。",
                err_line=line,
                err_col=col,
                err_pos=eof_pos,
                at_eof=True,
            )
        if top.kind == "object" and top.state == "value":
            open_desc = _format_unclosed_stack(stack)
            return make_issue(
                JsonIssueKind.UNCLOSED_BRACKET,
                f"字段 \"{top.last_key}\" 的冒号 \":\" 后缺少字段值且文本提前结束，尚有 {len(stack)} 层括号未闭合，打开于{open_desc}。",
                err_line=line,
                err_col=col,
                err_pos=eof_pos,
                at_eof=True,
            )
        if top.kind == "object" and top.state == "colon":
            open_desc = _format_unclosed_stack(stack)
            return make_issue(
                JsonIssueKind.UNCLOSED_BRACKET,
                f"对象键名 \"{top.last_key}\" 后缺少冒号 \":\" 与字段值且文本提前结束，尚有 {len(stack)} 层括号未闭合，打开于{open_desc}。",
                err_line=line,
                err_col=col,
                err_pos=eof_pos,
                at_eof=True,
            )
        open_desc = _format_unclosed_stack(stack)
        return make_issue(
            JsonIssueKind.UNCLOSED_BRACKET,
            f"文本结束时尚有 {len(stack)} 层括号未闭合，分别打开于{open_desc}。",
            err_line=line,
            err_col=col,
            err_pos=eof_pos,
            at_eof=True,
        )

    return None


def _format_unclosed_stack(stack: list[_ContainerFrame]) -> str:
    # 由内向外（最近打开的在前）最多列 5 层
    items = list(reversed(stack))[:_MAX_REPORTED_UNCLOSED]
    parts = [f"第 {frame.line} 行第 {frame.col} 列（\"{frame.open_char}\"）" for frame in items]
    text = "、".join(parts)
    if len(stack) > _MAX_REPORTED_UNCLOSED:
        text += f" 等共 {len(stack)} 处"
    return text


def _diagnose_from_decode_error(
    raw_text: str,
    decode_error: json.JSONDecodeError | ValueError | None,
) -> JsonValidationIssue:
    if isinstance(decode_error, json.JSONDecodeError):
        pos = max(0, min(decode_error.pos, len(raw_text)))
        at_eof = pos >= len(raw_text)
        kind, detail = _translate_stdlib_json_error(decode_error.msg)
        return JsonValidationIssue(
            kind=kind,
            path="",
            detail=detail,
            location=SyntaxLocation(
                line=decode_error.lineno,
                column=decode_error.colno,
                pos=pos,
                snippet=_build_snippet(raw_text, pos),
                at_eof=at_eof,
            ),
        )
    detail = "JSON 文本无法解析。"
    if isinstance(decode_error, ValueError):
        msg = str(decode_error)
        if "Non-standard JSON constant:" in msg:
            token = msg.split(":", 1)[1].strip()
            return JsonValidationIssue(
                kind=JsonIssueKind.INVALID_CONSTANT,
                path="",
                detail=f"存在非标准 JSON 常量 \"{token}\"（标准 JSON 仅支持有限数字及 true、false、null）。",
            )
    return JsonValidationIssue(kind=JsonIssueKind.SYNTAX_ERROR, path="", detail=detail)


def _translate_stdlib_json_error(msg: str) -> tuple[JsonIssueKind, str]:
    lowered = msg.lower()
    if "unterminated string" in lowered:
        return JsonIssueKind.UNCLOSED_STRING, "双引号字符串未闭合。"
    if "expecting property name enclosed in double quotes" in lowered:
        return JsonIssueKind.SYNTAX_ERROR, "此处期望使用英文双引号包裹的对象键名（或存在多余逗号）。"
    if "expecting ':' delimiter" in lowered:
        return JsonIssueKind.MISSING_COLON, "对象键名后缺少英文冒号 \":\"。"
    if "expecting ',' delimiter" in lowered:
        return JsonIssueKind.MISSING_COMMA, "相邻元素或字段之间缺少英文逗号 \",\"，或前面括号未闭合。"
    if "extra data" in lowered:
        return JsonIssueKind.SYNTAX_ERROR, "JSON 内容结束后存在多余文本。"
    if "invalid \\escape" in lowered or "invalid escape" in lowered:
        return JsonIssueKind.SYNTAX_ERROR, "字符串中存在非法转义字符。"
    if "invalid control character" in lowered:
        return JsonIssueKind.SYNTAX_ERROR, "字符串中存在未转义的控制字符或换行符。"
    if "expecting value" in lowered:
        return JsonIssueKind.SYNTAX_ERROR, "此处缺少合法的 JSON 值。"
    return JsonIssueKind.SYNTAX_ERROR, f"JSON 语法解析失败（{msg}）。"


def _build_snippet(raw_text: str, pos: int) -> str:
    """围绕字符偏移 pos 截取单行局部片段，并在下一行生成 ^ 精确列指针。"""
    length = len(raw_text)
    clamped = max(0, min(pos, length))

    line_start = raw_text.rfind("\n", 0, clamped) + 1
    line_end = raw_text.find("\n", clamped)
    if line_end == -1:
        line_end = length
    # 去掉行尾 \r
    if line_end > line_start and raw_text[line_end - 1] == "\r":
        line_end -= 1

    line_text = raw_text[line_start:line_end]
    rel_pos = clamped - line_start

    slice_start = max(0, rel_pos - _SNIPPET_LEFT_CONTEXT)
    slice_end = min(len(line_text), rel_pos + _SNIPPET_RIGHT_CONTEXT)

    prefix = "..." if slice_start > 0 else ""
    suffix = "..." if slice_end < len(line_text) else ""

    visible = line_text[slice_start:slice_end].replace("\t", " ")
    pointer_offset = len(prefix) + _display_width(visible[: rel_pos - slice_start])
    return f"  {prefix}{visible}{suffix}\n  {' ' * pointer_offset}^"


def _display_width(text: str) -> int:
    width = 0
    for ch in text:
        width += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return width
