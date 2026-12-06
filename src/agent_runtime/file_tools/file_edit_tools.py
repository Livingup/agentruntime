"""面向 Agent 的受控文件编辑工具。

本模块承载 file_tools 业务域中的写入类工具，提供项目工作区内的文本修改、
文件创建、文件删除以及文件移动/重命名能力。写入能力必须比只读工具拥有更严格
的业务边界：所有目标路径都必须位于调用方声明的 project_root 内，并且默认拒绝
.git 目录、符号链接路径和不安全的覆盖操作。
"""
from __future__ import annotations

import difflib
import hashlib
import os
import re
import uuid
from collections.abc import Callable
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import IO, Any, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from agent_runtime.file_io import (
    AtomicWriteOptions, CallContext, ConcurrencyConflictError, FileIoError, FileIoService, FileUpdatePlan,
    NotRegularFileError, PlatformSharingViolationError, VersionedDeleteOptions, VersionedMoveOptions,
    open_shared_reader, replace_file, resolve_path,
)
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage
from agent_runtime.file_tools.file_tools import ALWAYS_EXCLUDED_NAMES, _encoding_candidates, _is_binary_file
from agent_runtime.file_tools.workspace_path_locks import WorkspacePathLease, workspace_path_lease
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.tool.tool_decorator import tool
from agent_runtime.tool.tool_execution_models import (
    BaseToolRequest,
    BaseToolResult,
    ProblemScopedToolRequest,
    ToolRuntimeContext,
    WriteProblemScopedToolRequest,
)


LineEndingName = Literal["LF", "CRLF", "CR"]


class FileModifyEdit(BaseModel):
    """单个连续行替换编辑块。

    Agent 必须提供自己已读取过的修改前原始连续代码行作为 search_lines；所有编辑块统一基于修改前原始文件快照定位（可选传 start_line 辅助局部优先检索与多处重复代码块消歧，无需计算其他编辑块引起的行号偏移），工具在每个编辑块唯一定位且区间互不重叠时一次性合成写回。
    """

    model_config = ConfigDict(extra="forbid")

    feature_desc: str = Field(min_length=1, description="本次编辑服务的业务需求或修改目的；长度必须至少 1 个字符。")
    search_lines: list[str] = Field(min_length=1, description="要精确匹配的修改前原始连续文本行；列表长度必须至少 1 行，每个元素代表一行且不包含换行符。")
    replace_lines: list[str] = Field(default_factory=list, description="替换后的完整文本行；每个元素代表一行且不包含换行符。")
    start_line: int | None = Field(
        default=None,
        ge=1,
        description="可选的修改前 1-based 大致起始行号（直接填写 file_read 或 text_search 看到的原始行号，无需计算前序 edit 引起的行号偏移）。仅用于局部优先检索与多处相同代码块的候选消歧，仍要求 search_lines 精确匹配，不会按行号盲目覆盖。",
    )


class FileModifyRequest(WriteProblemScopedToolRequest):
    """文本文件内容修改请求。

    file_modify 只负责文本内容修改，不负责创建、删除、移动文件。所有 edits 统一基于修改前原始文件快照定位、校验区间互不重叠后一次性合成并原子写回，以保证 Agent 修改具有可审计、可回放和失败可解释的边界。同一文件的多处修改请聚合在单次 file_modify 调用中。
    """

    project_root: str = Field(min_length=1, description="项目工作区根目录，所有写入目标必须位于该目录内。")
    file_path: str = Field(min_length=1, description="要修改的文本文件路径；可以是绝对路径，也可以是相对 project_root 的路径。")
    edits: list[FileModifyEdit] = Field(min_length=1, description="针对同一份修改前原始文件快照统一按原始行号定位、互不重叠并一次性合成应用的连续行替换编辑列表；列表长度必须至少 1 个编辑块。同一文件的多处修改请聚合在一次调用中，无需手工计算其他编辑块增删行数引起的行号偏移。")
    expected_content_sha256: str | None = Field(default=None, description="可选的修改前文件内容 SHA256，用于防止覆盖并行修改；空白字符串按未提供处理，非法格式会失败。")
    encoding: str | None = Field(default=None, description="可选的文件编码；为空时自动尝试常见文本编码。")
    dry_run: bool = Field(default=False, description="为 true 时只校验并计算是否可修改，不实际写入文件。")


class FileCreateRequest(WriteProblemScopedToolRequest):
    """文本文件创建请求。"""

    project_root: str = Field(min_length=1, description="项目工作区根目录，创建目标必须位于该目录内。")
    file_path: str = Field(min_length=1, description="要创建的文本文件路径；可以是绝对路径，也可以是相对 project_root 的路径。")
    content_lines: list[str] = Field(default_factory=list, description="新文件内容行；每个元素代表一行且不包含换行符。")
    encoding: str = Field(default="utf-8", description="写入文件时使用的文本编码。")
    line_ending: LineEndingName = Field(default="LF", description="写入文件时使用的换行风格；可选值仅限 LF、CRLF、CR。")
    final_newline: bool = Field(default=True, description="是否在非空内容末尾追加结尾换行。")
    overwrite: bool = Field(default=False, description="是否允许覆盖已有文件；默认禁止。覆盖时必须提供 expected_content_sha256。")
    expected_content_sha256: str | None = Field(default=None, description="覆盖已有文件时必须提供的旧文件内容 SHA256；空白字符串视为未提供，非法格式会失败。")
    create_parent_directories: bool = Field(default=True, description="父目录不存在时是否自动创建。")
    dry_run: bool = Field(default=False, description="为 true 时只校验并计算是否可创建或覆盖，不实际写入文件。")


class FileDeleteRequest(WriteProblemScopedToolRequest):
    """单文件删除请求。"""

    project_root: str = Field(min_length=1, description="项目工作区根目录，删除目标必须位于该目录内。")
    file_path: str = Field(min_length=1, description="要删除的文件路径；可以是绝对路径，也可以是相对 project_root 的路径。")
    reason: str = Field(min_length=1, description="删除文件的业务原因，用于审计和防止误删；长度必须至少 1 个字符。")
    expected_content_sha256: str | None = Field(default=None, description="可选的删除前文件内容 SHA256，用于防止删除并行修改后的文件；空白字符串按未提供处理，非法格式会失败。")
    dry_run: bool = Field(default=False, description="为 true 时只返回将要删除的文件信息，不实际删除。")


class FileMoveRequest(WriteProblemScopedToolRequest):
    """单文件移动或重命名请求。

    重命名是同目录下的移动，因此统一由 file_move 承载，避免 file_move/file_rename
    两个工具表达重复能力。
    """

    project_root: str = Field(min_length=1, description="项目工作区根目录，源路径和目标路径都必须位于该目录内。")
    source_path: str = Field(min_length=1, description="要移动或重命名的源文件路径；可以是绝对路径，也可以是相对 project_root 的路径。")
    target_path: str = Field(min_length=1, description="移动或重命名后的目标文件路径；可以是绝对路径，也可以是相对 project_root 的路径。")
    reason: str = Field(min_length=1, description="移动或重命名文件的业务原因，用于审计和防止误操作；长度必须至少 1 个字符。")
    expected_source_sha256: str | None = Field(default=None, description="可选的源文件内容 SHA256，用于防止移动并行修改后的文件；空白字符串按未提供处理，非法格式会失败。")
    overwrite: bool = Field(default=False, description="是否允许覆盖目标文件；默认禁止。覆盖时必须提供 expected_target_sha256。")
    expected_target_sha256: str | None = Field(default=None, description="覆盖目标文件时必须提供的目标文件旧内容 SHA256；空白字符串视为未提供，非法格式会失败。")
    create_parent_directories: bool = Field(default=True, description="目标父目录不存在时是否自动创建。")
    dry_run: bool = Field(default=False, description="为 true 时只返回将要移动的文件信息，不实际移动。")


@dataclass(frozen=True)
class WorkspaceTarget:
    """经过工作区安全策略校验后的文件路径。

    path 是最终用于文件系统操作的规范路径；relative_path 是面向审计和前端展示
    的项目内相对路径，避免写工具误操作项目外文件。
    """

    project_root: Path
    path: Path
    relative_path: Path


class FileEditBusinessError(Exception):
    """文件编辑工具可预期业务错误。

    这类错误会转换为 BaseToolResult 的失败结果，而不是让工具框架捕获为未知异常。
    """

    def __init__(self, error_code: str, error_message: str, output: dict[str, Any] | None = None) -> None:
        super().__init__(error_message)
        self.error_code = error_code
        self.error_message = error_message
        self.output = output or {}


def _build_failure(error: FileEditBusinessError, output_base: dict[str, Any]) -> BaseToolResult:
    """将文件编辑业务错误转换为统一工具失败结果。"""

    output = dict(output_base)
    output.update(error.output)
    return BaseToolResult(
        success=False,
        execution_status="failed",
        error_code=error.error_code,
        error_message=error.error_message,
        output=output,
    )


def _runtime_metadata(ctx: ToolRuntimeContext, tool_name: str, reason: str | None = None) -> dict[str, Any]:
    """构建写工具审计元数据，记录当前 Agent 调用链路。"""

    metadata: dict[str, Any] = {
        "tool_name": tool_name,
        "request_id": ctx.request_id,
        "task_id": ctx.task_id,
        "agent_instance_id": ctx.agent_instance_id,
        "trace_id": ctx.trace_id,
        "communication_stream_id": ctx.communication_stream_id,
    }
    if reason is not None:
        metadata["reason"] = reason
    return metadata


def _prepare_workspace_target(project_root_value: str, path_value: str, *, allow_missing: bool) -> WorkspaceTarget:
    """校验并解析项目工作区内的目标路径。

    写入类工具的核心安全规则集中在这里：路径必须位于 project_root 内，不能触碰 .git
    目录，且路径链路中的既有组件不能是符号链接，防止 Agent 通过软链越权修改项目外文件。
    """

    project_root = resolve_path(project_root_value)
    if not project_root.exists():
        raise FileEditBusinessError("ProjectRootNotFound", f"项目根目录不存在: {project_root}")
    if not project_root.is_dir():
        raise FileEditBusinessError("ProjectRootNotADirectory", f"项目根路径不是目录: {project_root}")

    raw_path = Path(path_value).expanduser()
    if not raw_path.is_absolute():
        raw_path = project_root / raw_path
    lexical_path = Path(os.path.abspath(raw_path))
    resolved_path = resolve_path(lexical_path)

    try:
        lexical_relative = lexical_path.relative_to(project_root)
        relative_path = resolved_path.relative_to(project_root)
    except ValueError as exc:
        raise FileEditBusinessError(
            "PathOutsideWorkspace",
            f"文件路径必须位于项目根目录内: path={resolved_path}, project_root={project_root}",
        ) from exc

    if any(part in ALWAYS_EXCLUDED_NAMES for part in relative_path.parts):
        raise FileEditBusinessError("GitDirectoryModificationDenied", f"禁止修改受保护目录内的文件: {resolved_path}")

    current = project_root
    for part in lexical_relative.parts:
        current = current / part
        if current.is_symlink():
            raise FileEditBusinessError("SymlinkOperationDenied", f"写入类工具默认拒绝操作符号链接路径: {current}")

    if not allow_missing and not resolved_path.exists():
        raise FileEditBusinessError("PathNotFound", f"文件不存在: {resolved_path}")

    return WorkspaceTarget(project_root=project_root, path=resolved_path, relative_path=relative_path)


def _ensure_existing_regular_file(target: WorkspaceTarget, *, directory_error_code: str) -> None:
    """确认目标是可操作的普通文件，目录类操作在第一版写工具中默认禁止。"""

    if target.path.is_dir():
        raise FileEditBusinessError(directory_error_code, f"当前工具不支持操作目录: {target.path}")
    if not target.path.is_file():
        raise FileEditBusinessError("NotAFile", f"路径不是普通文件: {target.path}")


def _ensure_parent_directory(target: WorkspaceTarget, *, create_parent_directories: bool, dry_run: bool) -> list[str]:
    """确认目标父目录存在，必要时按请求创建父目录。"""

    parent = target.path.parent
    if parent.exists():
        if not parent.is_dir():
            raise FileEditBusinessError("ParentPathNotADirectory", f"目标父路径不是目录: {parent}")
        return []

    missing_parents: list[Path] = []
    current = parent
    while not current.exists() and current != target.project_root.parent:
        missing_parents.append(current)
        current = current.parent
    missing_parents.reverse()

    if not create_parent_directories:
        raise FileEditBusinessError("ParentDirectoryNotFound", f"目标父目录不存在: {parent}")
    if not dry_run:
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except PermissionError as exc:
            raise FileEditBusinessError("WritePermissionDenied", f"没有权限创建父目录: {parent}") from exc
        except OSError as exc:
            raise FileEditBusinessError("CreateParentDirectoryFailed", f"创建父目录失败: {parent}: {exc}") from exc
    return [str(path) for path in missing_parents]


_SHA256_HEX_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def _normalize_sha256(value: str) -> str:
    """标准化调用方传入的 SHA256 字符串，兼容 sha256: 前缀。"""

    normalized = value.strip().lower()
    if normalized.startswith("sha256:"):
        normalized = normalized.removeprefix("sha256:")
    return normalized


def _parse_optional_expected_sha256(
    expected_content_sha256: str | None,
    *,
    field_name: str = "expected_content_sha256",
) -> str | None:
    """解析可选的期望 SHA256。

    None 与空白字符串统一视为未提供；非空但非法格式返回 InvalidExpectedHash。
    有效值统一规范为 64 位小写十六进制。
    """

    if expected_content_sha256 is None:
        return None
    if not expected_content_sha256.strip():
        return None

    normalized = _normalize_sha256(expected_content_sha256)
    if not _SHA256_HEX_PATTERN.fullmatch(normalized):
        raise FileEditBusinessError(
            "InvalidExpectedHash",
            f"{field_name} 必须是 64 位十六进制 SHA256（可带 sha256: 前缀）: {expected_content_sha256}",
            output={field_name: expected_content_sha256},
        )
    return normalized


def _require_expected_sha256(
    expected_content_sha256: str | None,
    *,
    field_name: str,
    error_message: str,
) -> str:
    """解析覆盖场景必需的期望 SHA256；空白视为未提供。"""

    normalized = _parse_optional_expected_sha256(expected_content_sha256, field_name=field_name)
    if normalized is None:
        raise FileEditBusinessError("ExpectedHashRequiredForOverwrite", error_message)
    return normalized


def _sha256_bytes(content: bytes) -> str:
    """计算字节内容的 SHA256。"""

    return hashlib.sha256(content).hexdigest()


def _sha256_file(path: Path) -> str:
    """以流式方式计算文件内容 SHA256，避免大文件一次性读入内存。"""

    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_expected_sha256(
    path: Path,
    expected_content_sha256: str | None,
    *,
    field_name: str = "expected_content_sha256",
) -> str:
    """校验文件当前内容是否仍是 Agent 读取时的版本。

    空白 expected 哈希按未提供处理，不触发 HashMismatch；
    非法格式返回 InvalidExpectedHash。
    """

    return _check_digest(path, _sha256_file(path), expected_content_sha256, field_name)


def _check_digest(path: Path, current_sha256: str, expected_content_sha256: str | None,
                  field_name: str = 'expected_content_sha256') -> str:
    expected = _parse_optional_expected_sha256(expected_content_sha256, field_name=field_name)
    if expected is not None and current_sha256 != expected:
        raise FileEditBusinessError(
            "HashMismatch",
            f"文件内容 SHA256 不匹配，说明文件可能已被并行修改，请重新读取后再操作: {path}",
            output={"current_content_sha256": current_sha256, field_name: expected_content_sha256},
        )
    return current_sha256


def _decode_edit_content(data: bytes, encoding: str | None) -> tuple[str, str]:
    """Retry text encodings on the very bytes hashed, without translating newlines."""
    last_error: UnicodeDecodeError | LookupError | None = None
    for candidate in _encoding_candidates(encoding):
        try:
            return data.decode(candidate, errors='strict'), candidate
        except (UnicodeDecodeError, LookupError) as exc:
            last_error = exc
    message = "文件编码无法识别。"
    if last_error is not None:
        message = f"文件编码无法识别: {last_error}"
    raise FileEditBusinessError("DecodeError", message)


def _detect_newline_info(text: str) -> dict[str, Any]:
    """识别文本换行风格和结尾换行规则。"""

    crlf_count = text.count("\r\n")
    without_crlf = text.replace("\r\n", "")
    lf_count = without_crlf.count("\n")
    cr_count = without_crlf.count("\r")
    used_styles = [name for name, count in (("CRLF", crlf_count), ("LF", lf_count), ("CR", cr_count)) if count > 0]
    if not used_styles:
        style = "NONE"
        sequence = "\n"
    elif len(used_styles) == 1:
        style = used_styles[0]
        sequence = _line_ending_sequence(style)  # type: ignore[arg-type]
    else:
        style = "MIXED"
        sequence = _line_ending_sequence(used_styles[0])  # type: ignore[arg-type]
    return {
        "newline": style,
        "newline_sequence": sequence,
        "newline_counts": {"CRLF": crlf_count, "LF": lf_count, "CR": cr_count},
        "has_final_newline": text.endswith(("\n", "\r")),
    }


def _line_ending_sequence(line_ending: LineEndingName | str) -> str:
    """将换行风格名称转换为实际换行字符。"""

    if line_ending == "CRLF":
        return "\r\n"
    if line_ending == "CR":
        return "\r"
    return "\n"


def _render_text(lines: list[str], newline_sequence: str, *, final_newline: bool) -> str:
    """按指定换行规则渲染文本行。"""

    if not lines:
        return ""
    text = newline_sequence.join(lines)
    if final_newline:
        text += newline_sequence
    return text


_START_LINE_HINT_WINDOW = 40
_DIAGNOSTIC_CONTEXT_PADDING = 2
_HINT_WINDOW_PADDING = 8
_MAX_DIAGNOSTIC_LINE_CHARS = 300
_MAX_CLOSEST_CANDIDATES = 3


def _clip_diagnostic_line(line: str) -> str:
    if len(line) <= _MAX_DIAGNOSTIC_LINE_CHARS:
        return line
    return line[:_MAX_DIAGNOSTIC_LINE_CHARS] + "..."


def _slice_context_window(lines: list[str], start_index: int, end_index: int) -> dict[str, Any]:
    total = len(lines)
    if total == 0:
        return {"start_line": 1, "end_line": 0, "lines": []}
    clamped_start = max(0, min(start_index, total - 1))
    clamped_end = max(clamped_start + 1, min(end_index, total))
    return {
        "start_line": clamped_start + 1,
        "end_line": clamped_end,
        "lines": [_clip_diagnostic_line(line) for line in lines[clamped_start:clamped_end]],
    }


def _find_block_matches(lines: list[str], search_lines: list[str], *, start_index: int = 0, end_index: int | None = None) -> list[int]:
    """查找连续行块在指定 0-based 行区间 [start_index, end_index) 内的所有起始行下标。"""

    search_size = len(search_lines)
    if search_size > len(lines):
        return []
    upper_limit = len(lines) if end_index is None else min(len(lines), end_index)
    first_start = max(0, start_index)
    last_start = upper_limit - search_size
    if last_start < first_start:
        return []
    return [index for index in range(first_start, last_start + 1) if lines[index : index + search_size] == search_lines]


def _resolve_edit_match(lines: list[str], edit: FileModifyEdit) -> list[int]:
    """基于修改前原始文件快照定位单个编辑块；start_line 优先局部检索并在重复代码块间消歧。"""
    search_size = len(edit.search_lines)
    if edit.start_line is not None:
        hint_index = max(0, edit.start_line - 1)
        window_start = max(0, hint_index - _START_LINE_HINT_WINDOW)
        window_end = min(len(lines), hint_index + search_size + _START_LINE_HINT_WINDOW)
        local_matches = _find_block_matches(lines, edit.search_lines, start_index=window_start, end_index=window_end)
        if len(local_matches) == 1:
            return local_matches
        if len(local_matches) > 1 and hint_index in local_matches:
            return [hint_index]
        if len(local_matches) > 1:
            return local_matches
    return _find_block_matches(lines, edit.search_lines)


def _find_closest_candidates(lines: list[str], search_lines: list[str]) -> list[dict[str, Any]]:
    """当未找到精确匹配时，定位最多 3 个最相似的连续行区间供 Agent 直接修正。"""
    total = len(lines)
    search_size = len(search_lines)
    if total == 0 or search_size == 0:
        return []
    window_size = min(total, search_size)
    target_first = search_lines[0].strip()
    target_text = "\n".join(search_lines)
    anchor_indices = [index for index, line in enumerate(lines) if target_first and target_first in line]
    if not anchor_indices:
        step = max(1, window_size // 2)
        anchor_indices = list(range(0, max(1, total - window_size + 1), step))[:80]
    scored: list[tuple[float, int]] = []
    seen_starts: set[int] = set()
    for anchor in anchor_indices[:80]:
        start = max(0, min(anchor, total - window_size))
        if start in seen_starts:
            continue
        seen_starts.add(start)
        candidate_text = "\n".join(lines[start : start + window_size])
        ratio = difflib.SequenceMatcher(None, target_text, candidate_text).ratio()
        if ratio >= 0.35:
            scored.append((ratio, start))
    scored.sort(key=lambda item: (-item[0], item[1]))
    results: list[dict[str, Any]] = []
    for ratio, start in scored[:_MAX_CLOSEST_CANDIDATES]:
        context = _slice_context_window(lines, start - _DIAGNOSTIC_CONTEXT_PADDING, start + window_size + _DIAGNOSTIC_CONTEXT_PADDING)
        results.append(
            {
                "start_line": start + 1,
                "end_line": start + window_size,
                "similarity": round(ratio, 3),
                "context": context,
            }
        )
    return results


def _write_text_atomically(path: Path, text: str, encoding: str) -> None:
    """同步暂存文件后原子提交，不覆盖旧读者正在使用的字节。"""

    temp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temp_path.open("w", encoding=encoding, errors="strict", newline="") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        replace_file(temp_path, path)
    except PermissionError as exc:
        raise FileEditBusinessError("WritePermissionDenied", f"没有权限写入文件: {path}") from exc
    except LookupError as exc:
        raise FileEditBusinessError("InvalidEncoding", f"无效的文件编码: {encoding}") from exc
    except OSError as exc:
        raise FileEditBusinessError("AtomicReplaceFailed", f"原子写入文件失败: {path}: {exc}") from exc
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


@dataclass(frozen=True, slots=True)
class _PreparedEdit:
    targets: tuple[WorkspaceTarget, ...]
    lease: WorkspacePathLease
    output: dict[str, Any]


_Request = TypeVar('_Request', FileCreateRequest, FileDeleteRequest, FileMoveRequest, FileModifyRequest)


def _prepare_edit(request: _Request) -> _PreparedEdit | BaseToolResult:
    # This phase resolves and validates paths in the worker but owns no lock/epoch.
    output = {'project_root': request.project_root, 'dry_run': request.dry_run}
    if isinstance(request, (FileMoveRequest, FileDeleteRequest)):
        output['reason'] = request.reason
    try:
        if isinstance(request, FileMoveRequest):
            output.update(source_path=request.source_path, target_path=request.target_path)
            source = _prepare_workspace_target(request.project_root, request.source_path, allow_missing=False)
            target = _prepare_workspace_target(request.project_root, request.target_path, allow_missing=True)
            targets = (source, target)
            output.update(project_root=str(source.project_root), source_path=str(source.path), target_path=str(target.path),
                          source_relative_path=source.relative_path.as_posix(), target_relative_path=target.relative_path.as_posix())
        else:
            output['file_path'] = request.file_path
            target = _prepare_workspace_target(request.project_root, request.file_path, allow_missing=isinstance(request, FileCreateRequest))
            targets = (target,)
            output.update(project_root=str(target.project_root), file_path=str(target.path), relative_path=target.relative_path.as_posix())
        return _PreparedEdit(targets, workspace_path_lease(*(t.path for t in targets)), output)
    except FileEditBusinessError as exc:
        return _build_failure(exc, output)


def _sync_edit(request: _Request, ctx: ToolRuntimeContext,
               apply: Callable[[_Request, ToolRuntimeContext, _PreparedEdit], BaseToolResult]) -> BaseToolResult:
    prepared = _prepare_edit(request)
    if isinstance(prepared, BaseToolResult):
        return prepared
    with prepared.lease:
        return apply(request, ctx, prepared)


async def _async_edit(request: _Request, ctx: ToolRuntimeContext, operation: str,
                      apply: Callable[[_Request, ToolRuntimeContext, _PreparedEdit], BaseToolResult]) -> BaseToolResult:
    submit = partial(monitored_to_thread, operation=operation, caller='file_tools.edit', pool=BlockingPool.FILE_RESOURCE)
    prepared = await submit(_prepare_edit, request)
    if isinstance(prepared, BaseToolResult):
        return prepared
    return await prepared.lease.run_in_worker(submit, partial(apply, request, ctx, prepared))


@tool(
    name="file_modify",
    description="在项目工作区内通过连续行精确匹配修改文本文件内容；所有 edits 统一基于修改前原始文件快照定位（可选传 start_line 辅助局部优先检索与多处重复代码块消歧，无需计算前序编辑引起的行号偏移），校验区间互不重叠后一次性原子写回。同一文件的多处修改请聚合在单次调用中。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.modify",
)
async def _afile_modify(request: FileModifyRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return await _async_edit(request, ctx, 'tool.file.modify', _modify_locked)


def file_modify(request: FileModifyRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return _sync_edit(request, ctx, _modify_locked)


def _modify_locked(request: FileModifyRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit) -> BaseToolResult:
    target, = prepared.targets
    try:
        _ensure_existing_regular_file(target, directory_error_code='DirectoryModificationDenied')
        with open_shared_reader(target.path, regular_only=True) as source:
            result = _plan_modify(request, ctx, prepared, source)
        if result.replacement is not None:
            _write_text_atomically(target.path, result.text, result.encoding)
            result.record()
        return result.receipt
    except FileEditBusinessError as exc:
        return _build_failure(exc, prepared.output)


@dataclass(frozen=True, slots=True)
class _EditPlan:
    receipt: BaseToolResult
    replacement: bytes | None
    text: str
    encoding: str
    record: Callable[[], None]


def _plan_modify(request: FileModifyRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit, source: IO[bytes]) -> _EditPlan:
    target, = prepared.targets
    if b'\0' in source.read(4096):
        raise FileEditBusinessError('BinaryFileNotEditable', f'文件可能是二进制文件，默认不修改: {target.path}')
    source.seek(0)
    data = source.read()
    old_sha256 = _check_digest(target.path, _sha256_bytes(data), request.expected_content_sha256)
    old_text, used_encoding = _decode_edit_content(data, request.encoding)
    newline_info = _detect_newline_info(old_text)
    new_text = _apply_exact_edits(request, target, old_text, old_sha256, newline_info)
    try:
        encoded = new_text.encode(used_encoding)
    except (UnicodeEncodeError, LookupError) as exc:
        raise FileEditBusinessError('InvalidEncoding', f'无法用指定编码写入文件: {used_encoding}') from exc
    modified = old_text != new_text
    written = modified and not request.dry_run
    output = {**prepared.output, 'operation': 'modify', 'old_content_sha256': old_sha256,
              'new_content_sha256': _sha256_bytes(encoded), 'modified': modified, 'written': written,
              'would_modify': modified and request.dry_run, 'edit_count': len(request.edits)}

    def record() -> None:
        from agent_runtime.focus_context.file_modify_cache import record_file_modify_diff
        record_file_modify_diff(conversation_id=ctx.conversation_id, agent_instance_id=ctx.agent_instance_id,
            problem_id=request.problem_id, normalized_file_path=target.path.as_posix(), before_content=old_text,
            written_content=new_text, tool_use_id=ctx.request_id, call_id=request.call_id)

    return _EditPlan(BaseToolResult(output=output, metadata=_runtime_metadata(ctx, 'file_modify')),
                     encoded if written else None, new_text, used_encoding, record)


def _apply_exact_edits(request: FileModifyRequest, target: WorkspaceTarget, old_text: str, old_sha256: str,
                       newline_info: dict[str, Any]) -> str:
    if newline_info['newline'] == 'MIXED':
        raise FileEditBusinessError('MixedNewlineUnsupported', f'文件存在混合换行符，拒绝自动修改以避免格式扩大化变更: {target.path}',
                                    output={'newline_counts': newline_info['newline_counts']})
    lines = old_text.splitlines()
    spans: list[tuple[int, int, int, FileModifyEdit]] = []
    for idx, edit in enumerate(request.edits):
        matches = _resolve_edit_match(lines, edit)
        if len(matches) != 1:
            details = dict(edit_index=idx, feature_desc=edit.feature_desc, start_line=edit.start_line,
                           current_content_sha256=old_sha256, total_lines=len(lines))
            if not matches:
                details.update(search_line_count=len(edit.search_lines),
                               closest_candidates=_find_closest_candidates(lines, edit.search_lines))
                if edit.start_line is not None and lines:
                    hint = max(0, min(edit.start_line - 1, len(lines) - 1))
                    details['hint_window'] = _slice_context_window(lines, hint - _HINT_WINDOW_PADDING,
                        hint + len(edit.search_lines) + _HINT_WINDOW_PADDING)
                raise FileEditBusinessError('SearchBlockNotFound', f'未找到要替换的连续行块: {edit.feature_desc}', details)
            details.update(matched_start_lines=[i + 1 for i in matches[:20]], match_count=len(matches),
                           candidate_contexts=[dict(start_line=i + 1, end_line=i + len(edit.search_lines),
                               context=_slice_context_window(lines, i - _DIAGNOSTIC_CONTEXT_PADDING,
                                   i + len(edit.search_lines) + _DIAGNOSTIC_CONTEXT_PADDING)) for i in matches[:10]])
            raise FileEditBusinessError('SearchBlockNotUnique',
                f'要替换的连续行块匹配到多处，请提供 start_line（修改前起始行号）或更长上下文: {edit.feature_desc}', details)
        start = matches[0]
        spans.append((start, start + len(edit.search_lines), idx, edit))

    spans.sort(key=lambda s: s[:3])
    for prev, curr in zip(spans, spans[1:]):
        if curr[0] < prev[1]:
            details = [dict(edit_index=idx, feature_desc=e.feature_desc, start_line=a + 1, end_line=b)
                       for a, b, idx, e in (prev, curr)]
            raise FileEditBusinessError('OverlappingEditBlocks',
                f'同一文件的多个编辑块在原始文件行区间上存在重叠: {prev[3].feature_desc} 与 {curr[3].feature_desc}',
                dict(current_content_sha256=old_sha256, total_lines=len(lines), overlapping_edits=details))

    merged: list[str] = []
    cursor = 0
    for start, end, _, edit in spans:
        merged.extend(lines[cursor:start])
        merged.extend(edit.replace_lines)
        cursor = end
    merged.extend(lines[cursor:])
    return _render_text(merged, newline_info['newline_sequence'], final_newline=newline_info['has_final_newline'])


def _bounded_edit_request(request: FileModifyRequest) -> bool:
    # Bound this check itself, including enormous lists of empty strings. Custom codecs run on scan.
    if request.encoding not in (None, '', 'utf-8') or len(request.edits) > 4:
        return False
    if len(request.expected_content_sha256 or '') > 80:
        return False
    chars = 0
    for edit in request.edits:
        if len(edit.search_lines) + len(edit.replace_lines) > 16 or len(edit.feature_desc) > 128:
            return False
        chars += sum(map(len, edit.search_lines)) + sum(map(len, edit.replace_lines))
    return chars <= 256


class HostFileModifyTool:
    def __init__(
        self,
        files: FileIoService,
        *,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> None:
        self._files = files
        self._on_workspace_mutated = on_workspace_mutated

    async def modify(self, request: FileModifyRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.modify', trace_id=ctx.trace_id)
        output = dict(project_root=request.project_root, file_path=request.file_path, dry_run=request.dry_run)

        def prepare(checked: Path) -> _PreparedEdit | BaseToolResult:
            result = _prepare_edit(request)
            if isinstance(result, _PreparedEdit) and result.targets[0].path != checked:
                raise FileEditBusinessError('WorkspacePathChanged', '修改目标在校验过程中已改变。')
            return result

        try:
            prepared = await self._files.inspect_write_target(request.file_path, prepare,
                                                              relative_to=request.project_root, ctx=context)
            if isinstance(prepared, BaseToolResult):
                return prepared
            output = prepared.output
            target, = prepared.targets

            def verify(checked: Path) -> None:
                current = _prepare_workspace_target(request.project_root, request.file_path, allow_missing=False)
                if current != target or target.path != checked:
                    raise FileEditBusinessError('WorkspacePathChanged', '修改目标在等候期间已改变，拒绝修改。')
                _ensure_existing_regular_file(current, directory_error_code='DirectoryModificationDenied')

            def plan(_: Path, source: IO[bytes]) -> FileUpdatePlan[BaseToolResult]:
                edit = _plan_modify(request, ctx, prepared, source)
                return FileUpdatePlan(edit.receipt, edit.replacement, edit.record)

            async def submit(claim):
                from agent_runtime.focus_context.file_modify_cache import has_bounded_diff_history
                owner = ctx.conversation_id or ctx.agent_instance_id or '__default__'
                bounded = (_bounded_edit_request(request) and (request.dry_run or
                    has_bounded_diff_history(owner, request.problem_id, target.path.as_posix())))
                return await self._files.atomic_update(target.path, plan, validate_target=verify,
                    bounded_transform=bounded,
                    options=AtomicWriteOptions(mode=0o666, worker_scope=lambda _: claim()), ctx=context)

            result = await prepared.lease.run_with_worker_claim(submit, work_stage=ResourceStage.WRITE_WORK)
            if result.success and not request.dry_run and self._on_workspace_mutated is not None:
                with suppress(Exception):
                    self._on_workspace_mutated(target.project_root)
            return result
        except FileEditBusinessError as exc:
            return _build_failure(exc, output)
        except ConcurrencyConflictError as exc:
            return _build_failure(FileEditBusinessError('HashMismatch', '文件版本已改变，请重新读取。',
                {'current_content_sha256': exc.actual_sha256, 'expected_content_sha256': request.expected_content_sha256}), output)
        except NotRegularFileError as exc:
            return _build_failure(FileEditBusinessError('NotAFile', str(exc)), output)
        except PlatformSharingViolationError as exc:
            code = 'WritePermissionDenied' if isinstance(exc.last_os_error, PermissionError) else 'AtomicReplaceFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)
        except FileIoError as exc:
            return _build_failure(FileEditBusinessError(type(exc).__name__, str(exc)), output)
        except OSError as exc:
            code = 'WritePermissionDenied' if isinstance(exc, PermissionError) else 'AtomicReplaceFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)


@tool(
    name="file_create",
    description="在项目工作区内创建新的文本文件；默认禁止覆盖已有文件，覆盖时必须携带旧文件 SHA256。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.create",
)
async def _afile_create(request: FileCreateRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return await _async_edit(request, ctx, 'tool.file.create', _create_locked)


def file_create(request: FileCreateRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return _sync_edit(request, ctx, _create_locked)


def _create_precondition(request: FileCreateRequest, target: WorkspaceTarget) -> str | None:
    if not target.path.exists():
        return None
    _ensure_existing_regular_file(target, directory_error_code='DirectoryOverwriteDenied')
    if not request.overwrite:
        raise FileEditBusinessError('FileAlreadyExists', f'文件已存在，默认禁止覆盖: {target.path}')
    return _require_expected_sha256(request.expected_content_sha256, field_name='expected_content_sha256',
                                    error_message=f'覆盖已有文件时必须提供 expected_content_sha256: {target.path}')


def _reject_binary_overwrite(target: WorkspaceTarget) -> None:
    if _is_binary_file(target.path):
        raise FileEditBusinessError('BinaryFileNotEditable', f'目标文件可能是二进制文件，默认不覆盖: {target.path}')


def _create_payload(request: FileCreateRequest) -> tuple[str, bytes]:
    text = _render_text(request.content_lines, _line_ending_sequence(request.line_ending), final_newline=request.final_newline)
    try:
        return text, text.encode(request.encoding)
    except (LookupError, UnicodeEncodeError) as exc:
        raise FileEditBusinessError('InvalidEncoding', f'无法用指定编码写入文件: {request.encoding}') from exc


def _create_bytes(request: FileCreateRequest) -> bytes:
    return _create_payload(request)[1]


def _is_small_utf8_create(request: FileCreateRequest) -> bool:
    # Bound both the size test and the encode: at most 64 lengths and 4 KiB of UTF-8.
    # Include a possible CRLF after every line. Unknown codecs never run on a point worker.
    lines = request.content_lines
    return (request.encoding == 'utf-8' and len(lines) <= 64
            and sum(map(len, lines)) + 2 * len(lines) <= 1024)


def _create_result(request: FileCreateRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit,
                   old: str | None, new: str, parent_count: int) -> BaseToolResult:
    overwriting = old is not None
    return BaseToolResult(output={**prepared.output, 'operation': 'create',
        'created': not overwriting and not request.dry_run, 'overwritten': overwriting and not request.dry_run,
        'would_create': not overwriting and request.dry_run, 'would_overwrite': overwriting and request.dry_run,
        'old_content_sha256': old, 'new_content_sha256': new, 'created_parent_directory_count': parent_count,
    }, metadata=_runtime_metadata(ctx, 'file_create'))


def _create_locked(request: FileCreateRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit) -> BaseToolResult:
    target, = prepared.targets
    try:
        expected = _create_precondition(request, target)
        if expected is not None:
            _reject_binary_overwrite(target)
            _validate_expected_sha256(target.path, expected)
        parents = _ensure_parent_directory(target, create_parent_directories=request.create_parent_directories, dry_run=request.dry_run)
        text, data = _create_payload(request)
        if not request.dry_run:
            if target.path.exists() and not request.overwrite:
                raise FileEditBusinessError('FileAlreadyExists', f'文件已存在，默认禁止覆盖: {target.path}')
            _write_text_atomically(target.path, text, request.encoding)
        return _create_result(request, ctx, prepared, expected, _sha256_bytes(data), len(parents))
    except FileEditBusinessError as exc:
        return _build_failure(exc, prepared.output)


class HostFileCreateTool:
    def __init__(
        self,
        files: FileIoService,
        *,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> None:
        self._files = files
        self._on_workspace_mutated = on_workspace_mutated

    async def create(self, request: FileCreateRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.create', trace_id=ctx.trace_id)
        output = {'project_root': request.project_root, 'file_path': request.file_path, 'dry_run': request.dry_run}

        def prepare(checked: Path) -> _PreparedEdit:
            target = _prepare_workspace_target(request.project_root, request.file_path, allow_missing=True)
            if target.path != checked:
                raise FileEditBusinessError('WorkspacePathChanged', '创建目标在校验过程中已改变。')
            return _PreparedEdit((target,), workspace_path_lease(target.path),
                                 {**output, 'project_root': str(target.project_root), 'file_path': str(target.path),
                                  'relative_path': target.relative_path.as_posix()})

        try:
            prepared = await self._files.inspect_write_target(request.file_path, prepare, relative_to=request.project_root, ctx=context)
            output = prepared.output
            target, = prepared.targets

            def verify(checked: Path) -> None:
                current = _prepare_workspace_target(request.project_root, request.file_path, allow_missing=True)
                if current != target or checked != target.path:
                    raise FileEditBusinessError('WorkspacePathChanged', '创建目标在等候期间已改变，拒绝写入。')

            async def submit(claim):
                if request.dry_run:
                    # A preview may hash the whole prior file; keep it off the fast worker.
                    def preview(checked, _check_child):
                        with claim():
                            verify(checked)
                            return _create_locked(request, ctx, prepared)
                    return await self._files.scan_path(target.path, preview, ctx=context)

                def inspect_version(checked: Path) -> tuple[str | None, bytes | None]:
                    verify(checked)
                    expected = _create_precondition(request, target)
                    return expected, _create_bytes(request) if _is_small_utf8_create(request) else None

                expected, data = await self._files.inspect_write_target(target.path, inspect_version, ctx=context)
                if data is None:
                    data = await monitored_to_thread(_create_bytes, request, operation='tool.file.create.encode',
                                                     caller='file_tools.create', pool=BlockingPool.CPU_RENDER)
                parent_count = 0

                @contextmanager
                def scope(checked: Path):
                    nonlocal parent_count
                    with claim():
                        verify(checked)
                        if expected is not None and target.path.is_file():
                            _reject_binary_overwrite(target)
                        parent_count = len(_ensure_parent_directory(target, create_parent_directories=request.create_parent_directories,
                                                                    dry_run=True))
                        yield

                receipt = await self._files.atomic_write(target.path, data, expected_sha256=expected,
                    create_parents=request.create_parent_directories, ctx=context,
                    options=AtomicWriteOptions(mode=0o666, worker_scope=scope, require_absent=expected is None))
                return _create_result(request, ctx, prepared, expected, receipt.sha256, parent_count)

            result = await prepared.lease.run_with_worker_claim(submit, work_stage=ResourceStage.WRITE_WORK)
            if result.success and not request.dry_run and self._on_workspace_mutated is not None:
                with suppress(Exception):
                    self._on_workspace_mutated(target.project_root)
            return result
        except FileEditBusinessError as exc:
            return _build_failure(exc, output)
        except FileExistsError as exc:
            return _build_failure(FileEditBusinessError('FileAlreadyExists', str(exc)), output)
        except ConcurrencyConflictError as exc:
            return _build_failure(FileEditBusinessError('HashMismatch', '文件版本已改变，请重新读取。',
                {'current_content_sha256': exc.actual_sha256, 'expected_content_sha256': exc.expected_sha256}), output)
        except FileIoError as exc:
            return _build_failure(FileEditBusinessError(type(exc).__name__, str(exc)), output)
        except OSError as exc:
            code = 'WritePermissionDenied' if isinstance(exc, PermissionError) else 'AtomicReplaceFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)


@tool(
    name="file_delete",
    description="在项目工作区内删除单个文件；不支持目录或递归删除，必须提供删除原因。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.delete",
)
async def _afile_delete(request: FileDeleteRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return await _async_edit(request, ctx, 'tool.file.delete', _delete_locked)


def file_delete(request: FileDeleteRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return _sync_edit(request, ctx, _delete_locked)


def _delete_result(request: FileDeleteRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit, digest: str) -> BaseToolResult:
    return BaseToolResult(output={**prepared.output, 'operation': 'delete', 'deleted': not request.dry_run,
                                  'would_delete': request.dry_run, 'old_content_sha256': digest},
                          metadata=_runtime_metadata(ctx, 'file_delete', request.reason))


class HostFileDeleteTool:
    def __init__(
        self,
        files: FileIoService,
        *,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> None:
        self._files = files
        self._on_workspace_mutated = on_workspace_mutated

    async def delete(self, request: FileDeleteRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.delete', trace_id=ctx.trace_id)
        output = dict(project_root=request.project_root, file_path=request.file_path,
                      dry_run=request.dry_run, reason=request.reason)

        def prepare(checked: Path):
            prepared = _prepare_edit(request)
            if isinstance(prepared, BaseToolResult):
                return prepared
            try:
                target, = prepared.targets
                if target.path != checked:
                    raise FileEditBusinessError('WorkspacePathChanged', '删除目标在校验过程中已改变。')
                _ensure_existing_regular_file(target, directory_error_code='DirectoryDeletionDenied')
                expected = _parse_optional_expected_sha256(request.expected_content_sha256)
                return prepared, expected
            except FileEditBusinessError as exc:
                return _build_failure(exc, prepared.output)

        try:
            inspected = await self._files.inspect_write_target(request.file_path, prepare,
                relative_to=request.project_root, for_delete=True, ctx=context)
            if isinstance(inspected, BaseToolResult):
                return inspected
            prepared, expected = inspected
            output = prepared.output
            target, = prepared.targets

            def verify(checked: Path) -> None:
                current = _prepare_workspace_target(request.project_root, request.file_path, allow_missing=True)
                if current != target or target.path != checked:
                    raise FileEditBusinessError('WorkspacePathChanged', '删除目标在等候期间已改变，拒绝删除。')
                _ensure_existing_regular_file(target, directory_error_code='DirectoryDeletionDenied')

            async def submit(claim):
                receipt = await self._files.atomic_delete(target.path, expected_sha256=expected, ctx=context,
                    options=VersionedDeleteOptions(preview=request.dry_run, validate_target=verify, worker_scope=lambda _: claim()))
                assert receipt.old_sha256 is not None
                return _delete_result(request, ctx, prepared, receipt.old_sha256)

            result = await prepared.lease.run_with_worker_claim(submit, work_stage=ResourceStage.WRITE_WORK)
            if result.success and not request.dry_run and self._on_workspace_mutated is not None:
                with suppress(Exception):
                    self._on_workspace_mutated(target.project_root)
            return result
        except FileEditBusinessError as exc:
            return _build_failure(exc, output)
        except ConcurrencyConflictError as exc:
            return _build_failure(FileEditBusinessError('HashMismatch', '文件版本已改变，请重新读取。',
                {'current_content_sha256': exc.actual_sha256, 'expected_content_sha256': request.expected_content_sha256}), output)
        except NotRegularFileError as exc:
            return _build_failure(FileEditBusinessError('NotAFile', str(exc)), output)
        except PlatformSharingViolationError as exc:
            code = 'WritePermissionDenied' if isinstance(exc.last_os_error, PermissionError) else 'FileDeleteFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)
        except FileIoError as exc:
            return _build_failure(FileEditBusinessError(type(exc).__name__, str(exc)), output)
        except OSError as exc:
            code = 'WritePermissionDenied' if isinstance(exc, PermissionError) else 'FileDeleteFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)


def _delete_locked(request: FileDeleteRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit) -> BaseToolResult:
    target, = prepared.targets
    output_base = prepared.output
    try:
        _ensure_existing_regular_file(target, directory_error_code="DirectoryDeletionDenied")
        old_sha256 = _validate_expected_sha256(target.path, request.expected_content_sha256)

        if not request.dry_run:
            try:
                target.path.unlink()
            except PermissionError as exc:
                raise FileEditBusinessError("WritePermissionDenied", f"没有权限删除文件: {target.path}") from exc
            except OSError as exc:
                raise FileEditBusinessError("FileDeleteFailed", f"删除文件失败: {target.path}: {exc}") from exc

        return _delete_result(request, ctx, prepared, old_sha256)
    except FileEditBusinessError as exc:
        return _build_failure(exc, output_base)


@tool(
    name="file_move",
    description="在项目工作区内移动或重命名单个文件；rename 作为同目录移动处理，默认禁止覆盖目标文件。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.move",
)
async def _afile_move(request: FileMoveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return await _async_edit(request, ctx, 'tool.file.move', _move_locked)


def file_move(request: FileMoveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    return _sync_edit(request, ctx, _move_locked)


def _move_result(request: FileMoveRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit,
                 source_sha: str, target_sha: str | None, parent_count: int) -> BaseToolResult:
    source, target = prepared.targets
    preview = request.dry_run
    return BaseToolResult(output={**prepared.output,
        'operation_kind': 'rename' if source.path.parent == target.path.parent else 'move',
        'moved': not preview, 'would_move': preview, 'overwritten': target_sha is not None and not preview,
        'would_overwrite': target_sha is not None and preview, 'source_content_sha256': source_sha,
        'target_old_content_sha256': target_sha, 'created_parent_directory_count': parent_count},
        metadata=_runtime_metadata(ctx, 'file_move', request.reason))


class HostFileMoveTool:
    def __init__(
        self,
        files: FileIoService,
        *,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> None:
        self._files = files
        self._on_workspace_mutated = on_workspace_mutated

    async def move(self, request: FileMoveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.move', trace_id=ctx.trace_id)
        output = dict(project_root=request.project_root, source_path=request.source_path, target_path=request.target_path,
                      dry_run=request.dry_run, reason=request.reason)

        def prepare(src: Path, dst: Path):
            prepared = _prepare_edit(request)
            if not isinstance(prepared, BaseToolResult) and (src, dst) != tuple(t.path for t in prepared.targets):
                raise FileEditBusinessError('WorkspacePathChanged', '移动路径在校验期间已改变。')
            return prepared

        try:
            prepared = await self._files.inspect_move_targets(request.source_path, request.target_path, prepare,
                relative_to=request.project_root, ctx=context)
            if isinstance(prepared, BaseToolResult):
                return prepared
            source, target = prepared.targets
            output = prepared.output
            if source.path == target.path:
                raise FileEditBusinessError('SamePath', f'源路径和目标路径相同，无需移动: {source.path}')
            src_want = _parse_optional_expected_sha256(request.expected_source_sha256, field_name='expected_source_sha256')
            dst_want = _parse_optional_expected_sha256(request.expected_target_sha256, field_name='expected_target_sha256')

            def verify(src: Path, dst: Path) -> None:
                current_src = _prepare_workspace_target(request.project_root, request.source_path, allow_missing=False)
                current_dst = _prepare_workspace_target(request.project_root, request.target_path, allow_missing=True)
                if (current_src, current_dst) != (source, target) or (src, dst) != (source.path, target.path):
                    raise FileEditBusinessError('WorkspacePathChanged', '移动路径在等候期间已改变。')
                _ensure_existing_regular_file(source, directory_error_code='DirectoryMoveDenied')
                if dst.exists():
                    _ensure_existing_regular_file(target, directory_error_code='TargetDirectoryOverwriteDenied')
                    if not request.overwrite:
                        raise FileEditBusinessError('FileAlreadyExists', f'目标文件已存在，默认禁止覆盖: {dst}')
                    if dst_want is None:
                        raise FileEditBusinessError('ExpectedHashRequiredForOverwrite', f'覆盖目标文件时必须提供 expected_target_sha256: {dst}')
                elif dst_want is not None:
                    raise FileEditBusinessError('TargetHashProvidedButMissing', f'目标文件不存在，不应提供 expected_target_sha256: {dst}')
                _ensure_parent_directory(target, create_parent_directories=request.create_parent_directories, dry_run=True)

            async def submit(claim):
                receipt = await self._files.move_versioned(source.path, target.path, VersionedMoveOptions(
                    expected_source_sha256=src_want, expected_target_sha256=dst_want, preview=request.dry_run,
                    create_parents=request.create_parent_directories, validate_targets=verify, worker_scope=claim), ctx=context)
                return _move_result(request, ctx, prepared, receipt.source_sha256, receipt.target_old_sha256,
                                    receipt.parent_directory_count)

            result = await prepared.lease.run_with_worker_claim(submit, work_stage=ResourceStage.WRITE_WORK)
            if result.success and not request.dry_run and self._on_workspace_mutated is not None:
                with suppress(Exception):
                    self._on_workspace_mutated(target.project_root)
            return result
        except FileEditBusinessError as exc:
            return _build_failure(exc, output)
        except ConcurrencyConflictError as exc:
            field, expected = (('expected_source_sha256', request.expected_source_sha256) if
                               Path(exc.path) == source.path else ('expected_target_sha256', dst_want))
            return _build_failure(FileEditBusinessError('HashMismatch', f'移动文件版本已改变，请重新读取: {exc.path}',
                {'current_content_sha256': exc.actual_sha256, field: expected}), output)
        except FileExistsError as exc:
            return _build_failure(FileEditBusinessError('FileAlreadyExists', str(exc)), output)
        except NotRegularFileError as exc:
            return _build_failure(FileEditBusinessError('NotAFile', str(exc)), output)
        except FileIoError as exc:
            return _build_failure(FileEditBusinessError(type(exc).__name__, str(exc)), output)
        except (OSError, ValueError) as exc:
            code = 'WritePermissionDenied' if isinstance(exc, PermissionError) else 'FileMoveFailed'
            return _build_failure(FileEditBusinessError(code, str(exc)), output)


def _move_locked(request: FileMoveRequest, ctx: ToolRuntimeContext, prepared: _PreparedEdit) -> BaseToolResult:
    source, target = prepared.targets
    output_base = prepared.output
    try:
        if source.path == target.path:
            raise FileEditBusinessError("SamePath", f"源路径和目标路径相同，无需移动: {source.path}")
        _ensure_existing_regular_file(source, directory_error_code="DirectoryMoveDenied")
        source_sha256 = _validate_expected_sha256(
            source.path,
            request.expected_source_sha256,
            field_name="expected_source_sha256",
        )

        target_sha256: str | None = None
        target_exists = target.path.exists()
        expected_target_hash = _parse_optional_expected_sha256(
            request.expected_target_sha256,
            field_name="expected_target_sha256",
        )
        if target_exists:
            _ensure_existing_regular_file(target, directory_error_code="TargetDirectoryOverwriteDenied")
            if not request.overwrite:
                raise FileEditBusinessError("FileAlreadyExists", f"目标文件已存在，默认禁止覆盖: {target.path}")
            if expected_target_hash is None:
                raise FileEditBusinessError(
                    "ExpectedHashRequiredForOverwrite",
                    f"覆盖目标文件时必须提供 expected_target_sha256: {target.path}",
                )
            target_sha256 = _validate_expected_sha256(
                target.path,
                expected_target_hash,
                field_name="expected_target_sha256",
            )
        elif expected_target_hash is not None:
            raise FileEditBusinessError("TargetHashProvidedButMissing", f"目标文件不存在，不应提供 expected_target_sha256: {target.path}")

        parent_directories = _ensure_parent_directory(target, create_parent_directories=request.create_parent_directories, dry_run=request.dry_run)

        if not request.dry_run:
            try:
                if request.overwrite:
                    replace_file(source.path, target.path)
                else:
                    source.path.rename(target.path)
            except PermissionError as exc:
                raise FileEditBusinessError("WritePermissionDenied", f"没有权限移动文件: {source.path} -> {target.path}") from exc
            except OSError as exc:
                raise FileEditBusinessError("FileMoveFailed", f"移动文件失败: {source.path} -> {target.path}: {exc}") from exc

        return _move_result(request, ctx, prepared, source_sha256, target_sha256, len(parent_directories))
    except FileEditBusinessError as exc:
        return _build_failure(exc, output_base)
