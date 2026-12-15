from __future__ import annotations

import html
import re
from collections.abc import Callable
from typing import Literal

_SAFE_HREF_RE = re.compile(r"^(?:https?://|mailto:)", re.IGNORECASE)
_SAFE_IMG_SRC_RE = re.compile(r"^https?://", re.IGNORECASE)
_FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})[ \t]*([A-Za-z0-9_+-]*)[ \t]*$")
_ATX_HEADING_RE = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+(.*?))?[ \t]*$")
_HR_RE = re.compile(r"^ {0,3}(?:(?:-[ \t]*){3,}|(?:\*[ \t]*){3,}|(?:_[ \t]*){3,})$")
_BLOCKQUOTE_RE = re.compile(r"^ {0,3}> ?(.*)$")
_LIST_ITEM_RE = re.compile(r"^( *)([-*+]|(\d{1,9})[.)])[ \t]+(.*)$")
_TASK_ITEM_RE = re.compile(r"^\[([ xX])\][ \t]+(.*)$")
_TABLE_DELIM_CELL_RE = re.compile(r"^:?-{1,}:?$")
_BARE_URL_RE = re.compile(r"https?://[^\s<>\"']+")

_BOLD_ITALIC_STAR_RE = re.compile(r"(?<!\\)\*\*\*([^\n*](?:[^\n]*?[^\n*])?)\*\*\*")
_BOLD_STAR_RE = re.compile(r"(?<!\\)\*\*([^\n](?:[^\n]*?[^\n])?)\*\*")
_BOLD_UNDER_RE = re.compile(r"(?<![\w\\])__([^\n](?:[^\n]*?[^\n])?)__(?!\w)")
_STRIKE_RE = re.compile(r"(?<!\\)~~([^\n~](?:[^\n]*?[^\n~])?)~~")
_ITALIC_STAR_RE = re.compile(r"(?<!\\)\*([^\n*](?:[^\n]*?[^\n*])?)\*")
_ITALIC_UNDER_RE = re.compile(r"(?<![\w\\])_([^\n_](?:[^\n]*?[^\n_])?)_(?!\w)")


def render_markdown_blocks(text: str, *, heading_level_offset: int = 2) -> str:
    """将 Markdown 文本安全渲染为可被前端 htmlSanitizer 直接接收的语义化 HTML。"""
    normalized = _normalize_input(text)
    if not normalized.strip():
        return ""
    lines = normalized.split("\n")
    blocks: list[str] = []
    idx = 0
    total = len(lines)

    while idx < total:
        line = lines[idx]
        if not line.strip():
            idx += 1
            continue

        fence_match = _FENCE_OPEN_RE.match(line)
        if fence_match:
            block_html, idx = _parse_fenced_code(lines, idx, fence_match)
            blocks.append(block_html)
            continue

        heading_match = _ATX_HEADING_RE.match(line)
        if heading_match:
            blocks.append(_render_heading(heading_match, heading_level_offset))
            idx += 1
            continue

        if _HR_RE.match(line):
            blocks.append("<hr />")
            idx += 1
            continue

        if _BLOCKQUOTE_RE.match(line):
            block_html, idx = _parse_blockquote(lines, idx, heading_level_offset)
            blocks.append(block_html)
            continue

        table_aligns = _match_table_header(lines, idx)
        if table_aligns is not None:
            block_html, idx = _parse_table(lines, idx, table_aligns)
            blocks.append(block_html)
            continue

        list_match = _LIST_ITEM_RE.match(line)
        if list_match:
            block_html, idx = _parse_list(lines, idx, indent=len(list_match.group(1)))
            blocks.append(block_html)
            continue

        para_lines: list[str] = []
        while idx < total:
            cur = lines[idx]
            if not cur.strip() or _is_block_starter(lines, idx):
                break
            para_lines.append(cur.strip())
            idx += 1
        if para_lines:
            rendered_lines = "<br />".join(render_markdown_inline(part) for part in para_lines)
            blocks.append(f"<p>{rendered_lines}</p>")

    return "\n".join(blocks)


def render_markdown_inline(text: str) -> str:
    """将单行/行内 Markdown 安全渲染为 HTML（先转义纯文本再生成受控标签）。"""
    normalized = _normalize_input(text)
    if not normalized:
        return ""

    placeholders: list[str] = []

    def stash(html_fragment: str) -> str:
        token = f"\x00MDPH{len(placeholders)}\x00"
        placeholders.append(html_fragment)
        return token

    # 1. 行内代码 span（支持多反引号定界）
    working = _stash_code_spans(normalized, stash)

    # 2. 图片（先于链接处理，支持 [![alt](img)](url)）
    working = _stash_images(working, stash)

    # 3. 链接（支持 URL 内平衡圆括号）
    working = _stash_links(working, stash)

    # 4. 裸 URL 自动链接
    working = _stash_bare_urls(working, stash)

    # 5. 转义剩余纯文本（先保留 \x00 占位符）
    escaped = html.escape(working, quote=False)

    # 6. 粗斜体、加粗、删除线、斜体
    escaped = _BOLD_ITALIC_STAR_RE.sub(lambda m: f"<strong><em>{m.group(1)}</em></strong>", escaped)
    escaped = _BOLD_STAR_RE.sub(lambda m: f"<strong>{m.group(1)}</strong>", escaped)
    escaped = _BOLD_UNDER_RE.sub(lambda m: f"<strong>{m.group(1)}</strong>", escaped)
    escaped = _STRIKE_RE.sub(lambda m: f"<del>{m.group(1)}</del>", escaped)
    escaped = _ITALIC_STAR_RE.sub(lambda m: f"<em>{m.group(1)}</em>", escaped)
    escaped = _ITALIC_UNDER_RE.sub(lambda m: f"<em>{m.group(1)}</em>", escaped)

    # 7. 逆序还原占位符，确保嵌套占位符（如链接内的行内代码或图片）完整展开
    for index in range(len(placeholders) - 1, -1, -1):
        escaped = escaped.replace(f"\x00MDPH{index}\x00", placeholders[index])
    return escaped


def _normalize_input(text: str) -> str:
    if not text:
        return ""
    return text.replace("\x00", "").replace("\r\n", "\n").replace("\r", "\n")


def _is_block_starter(lines: list[str], idx: int) -> bool:
    line = lines[idx]
    if _FENCE_OPEN_RE.match(line):
        return True
    if _ATX_HEADING_RE.match(line):
        return True
    if _HR_RE.match(line):
        return True
    if _BLOCKQUOTE_RE.match(line):
        return True
    if _LIST_ITEM_RE.match(line):
        return True
    if _match_table_header(lines, idx) is not None:
        return True
    return False


def _render_heading(match: re.Match[str], heading_level_offset: int) -> str:
    raw_level = len(match.group(1))
    level = min(6, max(1, raw_level + heading_level_offset))
    raw_content = (match.group(2) or "").strip()
    if raw_content:
        # CommonMark 闭合 # 序列：仅剥离被空白隔开的尾部 # 或全 # 内容
        if re.fullmatch(r"#+", raw_content):
            raw_content = ""
        else:
            raw_content = re.sub(r"[ \t]+#+$", "", raw_content).strip()
    return f"<h{level}>{render_markdown_inline(raw_content)}</h{level}>"


def _parse_fenced_code(
    lines: list[str],
    start_idx: int,
    open_match: re.Match[str],
) -> tuple[str, int]:
    fence = open_match.group(1)
    fence_char = fence[0]
    fence_len = len(fence)
    lang = (open_match.group(2) or "").strip()
    close_re = re.compile(rf"^ {{0,3}}{re.escape(fence_char)}{{{fence_len},}}[ \t]*$")

    code_lines: list[str] = []
    idx = start_idx + 1
    total = len(lines)
    while idx < total:
        if close_re.match(lines[idx]):
            idx += 1
            break
        code_lines.append(lines[idx])
        idx += 1

    escaped_code = html.escape("\n".join(code_lines), quote=False)
    if lang:
        safe_lang = html.escape(lang, quote=True)
        return f'<pre><code class="language-{safe_lang}">{escaped_code}</code></pre>', idx
    return f"<pre><code>{escaped_code}</code></pre>", idx


def _parse_blockquote(
    lines: list[str],
    start_idx: int,
    heading_level_offset: int,
) -> tuple[str, int]:
    inner_lines: list[str] = []
    idx = start_idx
    total = len(lines)
    while idx < total:
        match = _BLOCKQUOTE_RE.match(lines[idx])
        if not match:
            break
        inner_lines.append(match.group(1))
        idx += 1
    inner_html = render_markdown_blocks("\n".join(inner_lines), heading_level_offset=heading_level_offset)
    return f"<blockquote>{inner_html}</blockquote>", idx


def _split_table_row(line: str) -> list[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|") and not stripped.endswith("\\|"):
        stripped = stripped[:-1]

    cells: list[str] = []
    current: list[str] = []
    in_code = False
    code_fence_len = 0
    i = 0
    length = len(stripped)
    while i < length:
        ch = stripped[i]
        if ch == "\\" and i + 1 < length and stripped[i + 1] == "|" and not in_code:
            current.append("|")
            i += 2
            continue
        if ch == "`":
            run_end = i
            while run_end < length and stripped[run_end] == "`":
                run_end += 1
            run_len = run_end - i
            if not in_code:
                in_code = True
                code_fence_len = run_len
            elif run_len == code_fence_len:
                in_code = False
                code_fence_len = 0
            current.append(stripped[i:run_end])
            i = run_end
            continue
        if ch == "|" and not in_code:
            cells.append("".join(current).strip())
            current = []
            i += 1
            continue
        current.append(ch)
        i += 1
    cells.append("".join(current).strip())
    return cells


def _match_table_header(lines: list[str], idx: int) -> list[Literal["left", "center", "right"] | None] | None:
    if idx + 1 >= len(lines):
        return None
    header_line = lines[idx]
    delim_line = lines[idx + 1]
    if "|" not in header_line or "|" not in delim_line:
        return None
    header_cells = _split_table_row(header_line)
    delim_cells = _split_table_row(delim_line)
    if not header_cells or len(header_cells) != len(delim_cells):
        return None
    aligns: list[Literal["left", "center", "right"] | None] = []
    for cell in delim_cells:
        trimmed = cell.strip()
        if not _TABLE_DELIM_CELL_RE.match(trimmed):
            return None
        left = trimmed.startswith(":")
        right = trimmed.endswith(":")
        if left and right:
            aligns.append("center")
        elif right:
            aligns.append("right")
        elif left:
            aligns.append("left")
        else:
            aligns.append(None)
    return aligns


def _parse_table(
    lines: list[str],
    start_idx: int,
    aligns: list[Literal["left", "center", "right"] | None],
) -> tuple[str, int]:
    header_cells = _split_table_row(lines[start_idx])
    col_count = len(aligns)
    th_parts: list[str] = []
    for col_idx in range(col_count):
        cell_text = header_cells[col_idx] if col_idx < len(header_cells) else ""
        align = aligns[col_idx]
        align_attr = f' align="{align}"' if align else ""
        th_parts.append(f"<th{align_attr}>{render_markdown_inline(cell_text)}</th>")

    body_rows: list[str] = []
    idx = start_idx + 2
    total = len(lines)
    while idx < total:
        line = lines[idx]
        if not line.strip() or "|" not in line:
            break
        if _FENCE_OPEN_RE.match(line) or _ATX_HEADING_RE.match(line) or _HR_RE.match(line) or _BLOCKQUOTE_RE.match(line):
            break
        row_cells = _split_table_row(line)
        td_parts: list[str] = []
        for col_idx in range(col_count):
            cell_text = row_cells[col_idx] if col_idx < len(row_cells) else ""
            align = aligns[col_idx]
            align_attr = f' align="{align}"' if align else ""
            td_parts.append(f"<td{align_attr}>{render_markdown_inline(cell_text)}</td>")
        body_rows.append("<tr>" + "".join(td_parts) + "</tr>")
        idx += 1

    thead = "<thead><tr>" + "".join(th_parts) + "</tr></thead>"
    tbody = "<tbody>" + "".join(body_rows) + "</tbody>" if body_rows else ""
    return f"<table>{thead}{tbody}</table>", idx


def _parse_list(lines: list[str], start_idx: int, *, indent: int) -> tuple[str, int]:
    first_match = _LIST_ITEM_RE.match(lines[start_idx])
    assert first_match is not None
    ordered = first_match.group(3) is not None
    start_num = int(first_match.group(3)) if ordered and first_match.group(3) is not None else 1

    items_html: list[str] = []
    idx = start_idx
    total = len(lines)

    while idx < total:
        line = lines[idx]
        if not line.strip():
            # 若空行后面紧跟同层级同类列表项，则继续保持同一列表
            lookahead = idx + 1
            while lookahead < total and not lines[lookahead].strip():
                lookahead += 1
            if lookahead < total:
                next_match = _LIST_ITEM_RE.match(lines[lookahead])
                if (
                    next_match
                    and len(next_match.group(1)) == indent
                    and (next_match.group(3) is not None) == ordered
                ):
                    idx = lookahead
                    continue
            break

        match = _LIST_ITEM_RE.match(line)
        if not match:
            break
        item_indent = len(match.group(1))
        item_ordered = match.group(3) is not None
        if item_indent < indent:
            break
        if item_indent > indent or item_ordered != ordered:
            break

        raw_item_text = match.group(4).strip()
        task_match = _TASK_ITEM_RE.match(raw_item_text)
        if task_match:
            checked = task_match.group(1).lower() == "x"
            prefix = "☑ " if checked else "☐ "
            raw_item_text = prefix + task_match.group(2).strip()

        idx += 1
        continuation_lines: list[str] = []
        nested_blocks: list[str] = []

        while idx < total:
            cur = lines[idx]
            if not cur.strip():
                lookahead = idx + 1
                while lookahead < total and not lines[lookahead].strip():
                    lookahead += 1
                if lookahead < total:
                    sub_match = _LIST_ITEM_RE.match(lines[lookahead])
                    if sub_match and len(sub_match.group(1)) > indent:
                        idx = lookahead
                        continue
                break

            sub_match = _LIST_ITEM_RE.match(cur)
            if sub_match:
                sub_indent = len(sub_match.group(1))
                if sub_indent > indent:
                    nested_html, idx = _parse_list(lines, idx, indent=sub_indent)
                    nested_blocks.append(nested_html)
                    continue
                break

            if _is_block_starter(lines, idx):
                break

            leading_spaces = len(cur) - len(cur.lstrip(" "))
            if leading_spaces >= indent + 2:
                continuation_lines.append(cur.strip())
                idx += 1
                continue
            break

        body_parts = [render_markdown_inline(raw_item_text)]
        for cont in continuation_lines:
            body_parts.append("<br />" + render_markdown_inline(cont))
        item_inner = "".join(body_parts) + "".join(nested_blocks)
        items_html.append(f"<li>{item_inner}</li>")

    if ordered:
        start_attr = f' start="{start_num}"' if start_num != 1 else ""
        return f"<ol{start_attr}>{''.join(items_html)}</ol>", idx
    return f"<ul>{''.join(items_html)}</ul>", idx


def _stash_code_spans(text: str, stash: Callable[[str], str]) -> str:
    out: list[str] = []
    i = 0
    length = len(text)
    while i < length:
        if text[i] == "`":
            tick_end = i
            while tick_end < length and text[tick_end] == "`":
                tick_end += 1
            fence_len = tick_end - i
            close_pos = _find_matching_backticks(text, tick_end, fence_len)
            if close_pos != -1:
                inner = text[tick_end:close_pos]
                if len(inner) >= 2 and inner.startswith(" ") and inner.endswith(" ") and inner.strip():
                    inner = inner[1:-1]
                out.append(stash(f"<code>{html.escape(inner, quote=False)}</code>"))
                i = close_pos + fence_len
                continue
            out.append(text[i:tick_end])
            i = tick_end
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _find_matching_backticks(text: str, start: int, fence_len: int) -> int:
    i = start
    length = len(text)
    while i < length:
        if text[i] == "`":
            end = i
            while end < length and text[end] == "`":
                end += 1
            if end - i == fence_len:
                return i
            i = end
            continue
        i += 1
    return -1


def _stash_images(text: str, stash: Callable[[str], str]) -> str:
    out: list[str] = []
    i = 0
    length = len(text)
    while i < length:
        if text[i] == "!" and i + 1 < length and text[i + 1] == "[" and (i == 0 or text[i - 1] != "\\"):
            parsed = _parse_markdown_link_or_image(text, i + 2)
            if parsed is not None:
                label, raw_url, raw_title, next_idx = parsed
                safe_url = _sanitize_url(raw_url, is_image=True)
                if safe_url:
                    alt_attr = html.escape(label, quote=True)
                    src_attr = html.escape(safe_url, quote=True)
                    title_attr = f' title="{html.escape(raw_title, quote=True)}"' if raw_title else ""
                    out.append(
                        stash(
                            f'<img src="{src_attr}" alt="{alt_attr}"{title_attr} '
                            'referrerpolicy="no-referrer" loading="lazy" />'
                        )
                    )
                else:
                    out.append(html.escape(label, quote=False))
                i = next_idx
                continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _stash_links(text: str, stash: Callable[[str], str]) -> str:
    out: list[str] = []
    i = 0
    length = len(text)
    while i < length:
        if text[i] == "[" and (i == 0 or text[i - 1] != "\\"):
            parsed = _parse_markdown_link_or_image(text, i + 1)
            if parsed is not None:
                label, raw_url, raw_title, next_idx = parsed
                safe_url = _sanitize_url(raw_url, is_image=False)
                label_html = _render_link_label_inline(label)
                if safe_url:
                    href_attr = html.escape(safe_url, quote=True)
                    title_attr = f' title="{html.escape(raw_title, quote=True)}"' if raw_title else ""
                    out.append(
                        stash(
                            f'<a href="{href_attr}" target="_blank" rel="noopener noreferrer"{title_attr}>'
                            f"{label_html}</a>"
                        )
                    )
                else:
                    out.append(label_html)
                i = next_idx
                continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _render_link_label_inline(label: str) -> str:
    escaped = html.escape(label, quote=False)
    escaped = _BOLD_ITALIC_STAR_RE.sub(lambda m: f"<strong><em>{m.group(1)}</em></strong>", escaped)
    escaped = _BOLD_STAR_RE.sub(lambda m: f"<strong>{m.group(1)}</strong>", escaped)
    escaped = _BOLD_UNDER_RE.sub(lambda m: f"<strong>{m.group(1)}</strong>", escaped)
    escaped = _STRIKE_RE.sub(lambda m: f"<del>{m.group(1)}</del>", escaped)
    escaped = _ITALIC_STAR_RE.sub(lambda m: f"<em>{m.group(1)}</em>", escaped)
    escaped = _ITALIC_UNDER_RE.sub(lambda m: f"<em>{m.group(1)}</em>", escaped)
    return escaped


def _parse_markdown_link_or_image(text: str, label_start: int) -> tuple[str, str, str | None, int] | None:
    length = len(text)
    bracket_depth = 1
    i = label_start
    while i < length and bracket_depth > 0:
        ch = text[i]
        if ch == "\\" and i + 1 < length:
            i += 2
            continue
        if ch == "[":
            bracket_depth += 1
        elif ch == "]":
            bracket_depth -= 1
            if bracket_depth == 0:
                break
        elif ch == "\n":
            return None
        i += 1
    if bracket_depth != 0 or i + 1 >= length or text[i + 1] != "(":
        return None

    label = text[label_start:i]
    pos = i + 2
    while pos < length and text[pos] in " \t":
        pos += 1
    if pos >= length:
        return None

    if text[pos] == "<":
        end_angle = text.find(">", pos + 1)
        if end_angle == -1:
            return None
        raw_url = text[pos + 1 : end_angle].strip()
        pos = end_angle + 1
    else:
        url_chars: list[str] = []
        paren_depth = 0
        while pos < length:
            ch = text[pos]
            if ch in " \t\n":
                break
            if ch == "(":
                paren_depth += 1
                url_chars.append(ch)
            elif ch == ")":
                if paren_depth == 0:
                    break
                paren_depth -= 1
                url_chars.append(ch)
            else:
                url_chars.append(ch)
            pos += 1
        raw_url = "".join(url_chars).strip()

    while pos < length and text[pos] in " \t":
        pos += 1

    raw_title: str | None = None
    if pos < length and text[pos] in ('"', "'"):
        quote_char = text[pos]
        pos += 1
        title_chars: list[str] = []
        while pos < length and text[pos] != quote_char:
            if text[pos] == "\\" and pos + 1 < length:
                title_chars.append(text[pos + 1])
                pos += 2
                continue
            title_chars.append(text[pos])
            pos += 1
        if pos >= length or text[pos] != quote_char:
            return None
        raw_title = "".join(title_chars)
        pos += 1
        while pos < length and text[pos] in " \t":
            pos += 1

    if pos >= length or text[pos] != ")":
        return None
    return label, raw_url, raw_title, pos + 1


def _stash_bare_urls(text: str, stash: Callable[[str], str]) -> str:
    def replace(match: re.Match[str]) -> str:
        raw_url = match.group(0)
        cleaned = _clean_bare_url(raw_url)
        if not cleaned:
            return raw_url
        trailing = raw_url[len(cleaned) :]
        safe_url = _sanitize_url(cleaned, is_image=False)
        if not safe_url:
            return raw_url
        escaped = html.escape(safe_url, quote=True)
        display = html.escape(safe_url, quote=False)
        return stash(f'<a href="{escaped}" target="_blank" rel="noopener noreferrer">{display}</a>') + trailing

    return _BARE_URL_RE.sub(replace, text)


def _clean_bare_url(url: str) -> str:
    while url and url[-1] in ".,;:!?'\"":
        url = url[:-1]
    while url.endswith(")") and url.count("(") < url.count(")"):
        url = url[:-1]
    return url


def _sanitize_url(raw_url: str, *, is_image: bool) -> str | None:
    cleaned = raw_url.strip()
    if not cleaned:
        return None
    if is_image:
        return cleaned if _SAFE_IMG_SRC_RE.match(cleaned) else None
    return cleaned if _SAFE_HREF_RE.match(cleaned) else None
