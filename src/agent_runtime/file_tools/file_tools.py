from __future__ import annotations
import asyncio
from dataclasses import dataclass
import fnmatch
from functools import partial
import hashlib
import io
import json
import locale
import os
import re
import shutil
import subprocess
import sys
import sysconfig
import threading
import time
from pathlib import Path
from typing import IO, Any, Callable, Iterable, Iterator, Literal, TextIO, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from agent_runtime.file_io import (
    CallContext, FileIoError, FileIoService, NotRegularFileError, PathPolicyViolationError, open_shared_reader,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.subprocess_utils import hidden_subprocess_kwargs
from agent_runtime.tool.tool_decorator import tool
from agent_runtime.tool.tool_execution_models import (
    BaseToolRequest,
    BaseToolResult,
    ProblemScopedToolRequest,
    ReadProblemScopedToolRequest,
    ToolRuntimeContext,
)


MAX_FILE_READ_LINE_COUNT = 1500
MAX_FILE_READ_FILES = 5
MAX_FILE_READ_MAX_CHARS_PER_LINE = 2000
MAX_LINE_SLICE_CHARS = 50000
MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS = 500
MAX_TEXT_SEARCH_CONTEXT_LINES = 5
TEXT_SEARCH_RIPGREP_TIMEOUT_SECONDS = 15.0
FILE_NAME_SEARCH_RIPGREP_TIMEOUT_SECONDS = 15.0
TEXT_SEARCH_LINE_NOTICE = "该行为超大行，仅展示行内匹配的片段。"
ALWAYS_EXCLUDED_NAMES = {".git"}
CONTEXT_DOCUMENT_NAME = "AGENTS.md"
EXCLUDED_REPORT_LIMIT = 50
SKIPPED_REPORT_LIMIT = 20
_DIRECTORY_PROBE_ENTRIES = 32
_GIT_IGNORE_BATCH_SIZE = 1000
_GIT_IGNORE_MAX_PROBES_PER_BATCH = 32
# Leave room for the executable, flags, query and Windows argv quoting.
_RG_BATCH_PATH_BYTES = 16_000
_RG_BATCH_FILES = 256
_RG_FILES_READ_CHUNK_BYTES = 65_536
_RG_GLOB_META_CHARS = frozenset("*?[]{}!\\/")

_T = TypeVar("_T")


class FileReadRange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start_line: int = Field(default=1, ge=1, description="1-based 起始行号；取值必须大于等于 1。")
    line_count: int = Field(default=200, ge=1, le=MAX_FILE_READ_LINE_COUNT, description=f"最多读取的行数；取值范围为 1 到 {MAX_FILE_READ_LINE_COUNT}。")


class FileReadFileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_path: str = Field(min_length=1, description="要读取的文件绝对路径或当前进程可解析的文件路径。")
    ranges: list[FileReadRange] = Field(
        min_length=1,
        description="要读取的行范围列表；每个范围独立返回结构化 lines 数组。单文件单段读取时传一个文件项和一个范围即可。例如读取 1-50 行和 100-108 行时传入包含两个范围对象的列表。",
    )
    encoding: str | None = Field(default=None, description="可选的文件编码；为空时自动尝试常见文本编码。")


class FileReadRequest(ReadProblemScopedToolRequest):
    files: list[FileReadFileRequest] = Field(
        min_length=1,
        max_length=MAX_FILE_READ_FILES,
        description=f"要读取的文件列表；一次最多 {MAX_FILE_READ_FILES} 个文件。读取单个文件时传入只包含一个元素的列表。",
    )


class FileReadLineSliceRequest(ReadProblemScopedToolRequest):
    file_path: str = Field(min_length=1, description="要读取大行内容的文件绝对路径或当前进程可解析的文件路径。")
    line_number: int = Field(ge=1, description="1-based 目标行号；取值必须大于等于 1。")
    char_start: int = Field(ge=1, description=f"1-based 行内起始字符位置；取值必须大于等于 1。每次调用由工具内部固定最多返回 {MAX_LINE_SLICE_CHARS} 个字符，不能由 Agent 调整。")
    encoding: str | None = Field(default=None, description="可选的文件编码；为空时自动尝试常见文本编码。")


class ContextDocumentDiscoverRequest(ReadProblemScopedToolRequest):
    project_root: str = Field(min_length=1, description="要查找上下文文档的项目根目录。")


class DirectoryExploreRequest(ReadProblemScopedToolRequest):
    directory_path: str = Field(min_length=1, description="要探索的目录路径。")
    depth: int = Field(default=1, ge=0, le=3, description="递归探索深度；取值范围为 0 到 3。")
    max_entries: int = Field(default=100, ge=1, le=300, description="最多返回的目录项数量；取值范围为 1 到 300。")
    include_files: bool = Field(default=True, description="是否返回文件条目。")
    include_hidden: bool = Field(default=False, description="是否包含隐藏文件或隐藏目录。")
    exclude_names: list[str] = Field(default_factory=list, description="额外排除的文件名或目录名。")
    follow_symlinks: bool = Field(default=False, description="是否跟随符号链接目录。")
    respect_gitignore: bool = Field(default=True, description="是否按项目 .gitignore 规则过滤遍历路径。")


class FileNameSearchRequest(ReadProblemScopedToolRequest):
    search_root: str = Field(min_length=1, description="文件名搜索根目录。")
    name_query: str | None = Field(default=None, description="文件名包含匹配关键词，只匹配 basename。")
    glob_pattern: str | None = Field(default=None, description="相对 search_root 的 glob 路径模式。")
    regex_pattern: str | None = Field(default=None, description="文件名正则表达式，只匹配 basename。")
    extensions: list[str] = Field(default_factory=list, description="扩展名过滤，不要求包含点号。")
    entry_type: Literal["file", "directory", "any"] = Field(default="file", description="匹配文件、目录或任意条目；可选值仅限 file、directory、any。")
    case_sensitive: bool = Field(default=False, description="是否大小写敏感。")
    max_results: int = Field(default=50, ge=1, le=200, description="本次最多返回的匹配数量；取值范围为 1 到 200。")
    offset: int = Field(default=0, ge=0, description="结果分页偏移；取值必须大于等于 0。")
    exclude_names: list[str] = Field(default_factory=list, description="额外排除的文件名或目录名。")
    include_hidden: bool = Field(default=False, description="是否包含隐藏文件或隐藏目录。")
    respect_gitignore: bool = Field(default=True, description="是否按项目 .gitignore 规则过滤遍历路径。")


class TextSearchRequest(ReadProblemScopedToolRequest):
    search_root: str = Field(min_length=1, description="文本搜索目标路径：目录或单个普通文件。")
    query: str = Field(min_length=1, description="要搜索的文本或正则表达式。")
    regex: bool = Field(default=False, description="是否按正则表达式搜索。")
    case_sensitive: bool = Field(default=False, description="是否大小写敏感。")
    extensions: list[str] = Field(default_factory=list, description="扩展名过滤，不要求包含点号。")
    path_globs: list[str] = Field(default_factory=list, description="相对 search_root 的文件路径 glob 过滤。")
    limit: int = Field(default=50, ge=1, le=200, description="本次最多返回的命中数量；取值范围为 1 到 200。")
    offset: int = Field(default=0, ge=0, description="命中结果分页偏移；取值必须大于等于 0。")
    exclude_names: list[str] = Field(default_factory=list, description="额外排除的文件名或目录名。")
    include_hidden: bool = Field(default=False, description="是否包含隐藏文件或隐藏目录。")
    respect_gitignore: bool = Field(default=True, description="是否按项目 .gitignore 规则过滤遍历路径。")
    context_lines: int = Field(default=0, ge=0, le=MAX_TEXT_SEARCH_CONTEXT_LINES, description=f"可选的命中行上下附带上下文行数（取值范围为 0 到 {MAX_TEXT_SEARCH_CONTEXT_LINES}，默认 0）。为 0 时仅返回命中行本身；大于 0 时每个命中项额外返回 context_before 与 context_after 列表。")

def _is_binary_file(path: Path) -> bool:
    with open_shared_reader(path) as stream:
        return b"\0" in stream.read(4096)


def _normalize_extensions(extensions: list[str]) -> set[str]:
    return {extension.strip().lower().lstrip(".") for extension in extensions if extension.strip()}


class GitIgnoreMatcher:
    def __init__(self, root: Path, enabled: bool) -> None:
        self.root = root
        self.enabled = enabled and self._is_inside_git_work_tree()
        self._cache: dict[str, bool] = {}

    def _is_inside_git_work_tree(self) -> bool:
        try:
            result = subprocess.run(["git", "-C", str(self.root), "rev-parse", "--is-inside-work-tree"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=5, **hidden_subprocess_kwargs())
        except (OSError, subprocess.TimeoutExpired):
            return False
        return result.returncode == 0

    def prefetch(self, paths: Iterable[Path]) -> None:
        """Prime checked siblings without spawning Git once per file."""
        if not self.enabled:
            return
        batch: list[str] = []
        for path in paths:
            try:
                name = path.relative_to(self.root).as_posix()
            except ValueError:
                continue
            if name not in self._cache:
                batch.append(name)
            if len(batch) == _GIT_IGNORE_BATCH_SIZE:
                self._prefetch_batch(batch)
                batch.clear()
        if batch:
            self._prefetch_batch(batch)

    def _prefetch_batch(self, names: list[str]) -> None:
        pending = [names]
        for _ in range(_GIT_IGNORE_MAX_PROBES_PER_BATCH):
            if not pending:
                return
            group = pending.pop()
            try:
                result = subprocess.run(
                    ['git', '-C', str(self.root), 'check-ignore', '-z', '--stdin'],
                    input=b''.join(os.fsencode(name) + b'\0' for name in group),
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False,
                    timeout=5, **hidden_subprocess_kwargs(),
                )
            except (OSError, subprocess.TimeoutExpired):
                # Like the scalar matcher when Git is unavailable, but not once per name
                # and without disabling the other batches or the workspace path policy.
                self._cache.update(dict.fromkeys(group, False))
                continue
            if result.returncode in (0, 1):
                ignored = {os.fsdecode(part) for part in result.stdout.split(b'\0') if part}
                self._cache.update((name, name in ignored) for name in group)
            elif len(group) > 1:
                # Git may already have emitted partial answers before a bad pathspec.
                mid = len(group) // 2
                pending.extend((group[mid:], group[:mid]))
            # An isolated bad path can use the original one-path check on demand.
        for group in pending:
            self._cache.update(dict.fromkeys(group, True))  # Unresolved after repeated errors: omit only these names.

    def is_ignored(self, path: Path) -> bool:
        if not self.enabled:
            return False
        try:
            relative_path = path.relative_to(self.root).as_posix()
        except ValueError:
            return False
        if not relative_path:
            return False
        cached = self._cache.get(relative_path)
        if cached is not None:
            return cached
        try:
            result = subprocess.run(["git", "-C", str(self.root), "check-ignore", "--quiet", "--", relative_path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=5, **hidden_subprocess_kwargs())
        except (OSError, subprocess.TimeoutExpired):
            # A failed name must not invalidate answers already obtained for other siblings.
            self._cache[relative_path] = False
            return False
        ignored = result.returncode == 0
        self._cache[relative_path] = ignored
        return ignored


def _permitted_search_path(path: Path, check_child: Callable[[Path], Path] | None) -> bool:
    if check_child is None:
        return True
    try:
        # Reject aliases including directory junctions; do not replace the raw path before checking it.
        return check_child(path) == path
    except (PathPolicyViolationError, OSError):
        return False


def _iter_entries(root: Path, *, include_hidden: bool, exclude_names: set[str], respect_gitignore: bool,
                  check_child: Callable[[Path], Path] | None = None) -> Iterator[Path]:
    gitignore_matcher = GitIgnoreMatcher(root, respect_gitignore)

    stack = [root]
    while stack:
        directory = stack.pop()
        if not _permitted_search_path(directory, check_child):
            continue
        try:
            candidates = (child for child in directory.iterdir()
                          if child.name not in exclude_names and (include_hidden or not child.name.startswith('.'))
                          and _permitted_search_path(child, check_child))
            children = sorted(candidates, key=lambda path: (path.is_file(), path.name.lower()))
        except OSError:
            continue
        gitignore_matcher.prefetch(children)
        for child in children:
            if gitignore_matcher.is_ignored(child):
                continue
            yield child
            if child.is_dir():
                stack.append(child)


def _matches_path_globs(path: Path, root: Path, path_globs: list[str], case_sensitive: bool) -> bool:
    if not path_globs:
        return True
    relative_path = path.relative_to(root).as_posix()
    comparable_path = relative_path if case_sensitive else relative_path.lower()
    for pattern in path_globs:
        comparable_pattern = pattern if case_sensitive else pattern.lower()
        if fnmatch.fnmatchcase(comparable_path, comparable_pattern):
            return True
    return False


def _matches_text_search_filters(path: Path, root: Path, request: TextSearchRequest, extensions: set[str], exclude_names: set[str]) -> bool:
    try:
        relative_parts = path.relative_to(root).parts
    except ValueError:
        return False
    if any(part in exclude_names for part in relative_parts):
        return False
    if not request.include_hidden and any(part.startswith(".") for part in relative_parts):
        return False
    if extensions and path.suffix.lower().lstrip(".") not in extensions:
        return False
    return _matches_path_globs(path, root, request.path_globs, request.case_sensitive)


def _text_from_ripgrep_json_field(value: dict[str, Any]) -> str:
    text = value.get("text")
    if isinstance(text, str):
        return text
    return ""


def _utf8_byte_offset_to_char_index(encoded_text: bytes, byte_offset: int) -> int:
    bounded_offset = max(0, min(byte_offset, len(encoded_text)))
    return len(encoded_text[:bounded_offset].decode("utf-8", errors="ignore"))


def _ripgrep_match_span(line: str, data: dict[str, Any]) -> tuple[int, int]:
    submatches = data.get("submatches")
    if not isinstance(submatches, list) or not submatches:
        return (0, 0)
    first_submatch = submatches[0]
    if not isinstance(first_submatch, dict):
        return (0, 0)
    start = first_submatch.get("start")
    end = first_submatch.get("end")
    if not isinstance(start, int) or not isinstance(end, int):
        return (0, 0)
    encoded_line = line.encode("utf-8")
    start_index = _utf8_byte_offset_to_char_index(encoded_line, start)
    end_index = _utf8_byte_offset_to_char_index(encoded_line, end)
    return (start_index, max(start_index, end_index))


def _text_search_line_fragment(line: str, match_span: tuple[int, int]) -> str:
    line_length = len(line)
    match_start = max(0, min(match_span[0], line_length))
    match_end = max(match_start, min(match_span[1], line_length))
    match_center = (match_start + match_end) // 2
    fragment_start = max(0, match_center - MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS // 2)
    fragment_end = min(line_length, fragment_start + MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS)
    fragment_start = max(0, fragment_end - MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS)
    return line[fragment_start:fragment_end]


def _build_text_search_match(path: Path, line_number: int, line: str, match_span: tuple[int, int]) -> dict[str, Any]:
    match: dict[str, Any] = {"path": str(path), "line_number": line_number}
    if len(line) <= MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS:
        match["line"] = line
        return match
    match["line_fragment"] = _text_search_line_fragment(line, match_span)
    match["line_notice"] = TEXT_SEARCH_LINE_NOTICE
    return match


def _build_text_search_context_line(line_number: int, line: str) -> dict[str, Any]:
    item: dict[str, Any] = {"line_number": line_number}
    if len(line) <= MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS:
        item["line"] = line
    else:
        item["line_fragment"] = line[:MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS]
        item["line_notice"] = TEXT_SEARCH_LINE_NOTICE
    return item


def _read_context_prefixes(stream: TextIO, wanted: set[int]) -> dict[int, str]:
    """Keep only requested prefixes; a bad tail must still reject this encoding."""
    chunk_size = 64 * 1024
    cap = MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS + 1
    last = max(wanted)
    selected: dict[int, str] = {}
    line_no, prefix = 1, ''
    while line_no <= last:
        part = stream.readline(chunk_size)
        if not part:
            if prefix:  # Last requested line can be unterminated.
                selected[line_no] = prefix
            return selected
        if line_no in wanted and len(prefix) < cap:
            prefix += part.removesuffix('\n')[:cap - len(prefix)]
        if part.endswith('\n'):
            if line_no in wanted:
                selected[line_no] = prefix
            line_no, prefix = line_no + 1, ''
    # After the last window, only strict decoding matters. No more line indexing.
    while stream.read(chunk_size):
        pass
    return selected


def _attach_text_search_context(matches: list[dict[str, Any]], context_lines: int,
                                check_child: Callable[[Path], Path] | None = None) -> None:
    """为命中项补充 context_before / context_after；默认 context_lines=0 完全保持原输出。"""
    if context_lines <= 0 or not matches:
        return
    grouped: dict[str, list[dict[str, Any]]] = {}
    for match in matches:
        grouped.setdefault(str(match["path"]), []).append(match)
    for path_str, file_matches in grouped.items():
        path = Path(path_str)
        wanted: set[int] = set()
        for match in file_matches:
            n = int(match['line_number'])
            wanted.update(range(max(1, n - context_lines), n))
            wanted.update(range(n + 1, n + context_lines + 1))
        lines: dict[int, str] = {}
        for encoding in _encoding_candidates(None):
            try:
                source = check_child(path) if check_child is not None else path
                if source != path:
                    raise PathPolicyViolationError(str(path), 'search result path changed before context read')
                with source.open('r', encoding=encoding, errors='strict') as stream:
                    lines = _read_context_prefixes(stream, wanted)
                break
            except (UnicodeDecodeError, LookupError, OSError):
                continue
        for match in file_matches:
            n = int(match['line_number'])
            match['context_before'] = [_build_text_search_context_line(i, lines[i])
                                       for i in range(max(1, n - context_lines), n) if i in lines]
            match['context_after'] = [_build_text_search_context_line(i, lines[i])
                                      for i in range(n + 1, n + context_lines + 1) if i in lines]


def _approved_rg_batches(root: Path, request: TextSearchRequest, check_child: Callable[[Path], Path],
                         extensions: set[str], excluded: set[str]) -> Iterator[list[Path]]:
    # scan_path does not grant a subprocess authority to walk a restricted subtree.
    batch: list[Path] = []
    size = 0
    for path in _iter_entries(root, include_hidden=request.include_hidden, exclude_names=excluded,
                              respect_gitignore=request.respect_gitignore, check_child=check_child):
        if not path.is_file() or not _matches_text_search_filters(path, root, request, extensions, excluded):
            continue
        cost = len(os.fsencode(str(path))) + 3
        if batch and (len(batch) >= _RG_BATCH_FILES or size + cost > _RG_BATCH_PATH_BYTES):
            yield batch
            batch, size = [], 0
        batch.append(path)
        size += cost
    if batch:
        yield batch


def _run_rg_batch(command: list[str], cwd: Path, consume: Callable[[dict[str, Any]], bool],
                  *, restricted: bool, timeout: float) -> tuple[int, str, bool] | None:
    """Stream one process; False from consume stops it after the first extra visible hit."""
    timed_out = threading.Event()
    try:
        process = subprocess.Popen(command, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL if restricted else subprocess.PIPE,
                                   text=True, encoding='utf-8', errors='replace', **hidden_subprocess_kwargs())
    except (OSError, ValueError):
        return None
    def _kill_on_timeout() -> None:
        timed_out.set()
        try:
            process.kill()
        except OSError:
            pass
    watchdog = threading.Timer(timeout, _kill_on_timeout)
    watchdog.daemon = True
    watchdog.start()
    with process:
        try:
            assert process.stdout is not None
            for raw in process.stdout:
                if timed_out.is_set():
                    break
                try:
                    event = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if event.get('type') == 'match' and not consume(event['data']):
                    process.terminate()
                    break
            stderr = process.stderr.read().strip() if process.stderr is not None else ''
            return process.wait(timeout=2.0), stderr, timed_out.is_set()
        except subprocess.TimeoutExpired:
            process.kill()
            return process.wait(), '', True
        finally:
            if process.poll() is None:
                process.kill()
            watchdog.cancel()


def _is_usable_executable(path: Path) -> bool:
    return path.is_file() and (os.name == "nt" or os.access(path, os.X_OK))


def _resolve_ripgrep_path() -> str | None:
    """Resolve ripgrep binary across env override, bundled PyInstaller runtime, Python env, and PATH."""
    rg_name = "rg.exe" if os.name == "nt" else "rg"
    candidates: list[Path] = []
    env_override = os.environ.get("SPREAD_AI_RIPGREP_PATH", "").strip()
    if env_override:
        candidates.append(Path(env_override).expanduser())
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        meipass_dir = Path(meipass)
        candidates.append(meipass_dir / "bin" / rg_name)
        candidates.append(meipass_dir / rg_name)
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        candidates.append(exe_dir / "bin" / rg_name)
        candidates.append(exe_dir / rg_name)
    scripts_dir = sysconfig.get_path("scripts")
    if scripts_dir:
        candidates.append(Path(scripts_dir) / rg_name)
    candidates.append(Path(sys.executable).resolve().parent / rg_name)
    candidates.append(Path(sys.prefix) / ("Scripts" if os.name == "nt" else "bin") / rg_name)
    seen: set[Path] = set()
    for candidate in candidates:
        resolved = candidate.resolve(strict=False)
        if resolved in seen:
            continue
        seen.add(resolved)
        if _is_usable_executable(resolved):
            return str(resolved)
    return shutil.which("rg")


def _escape_case_insensitive_ascii(text: str) -> str:
    return "".join(f"[{ch.lower()}{ch.upper()}]" if "a" <= ch.lower() <= "z" else ch for ch in text)


def _build_rg_exclude_globs(excluded_names: Iterable[str]) -> list[str]:
    globs: list[str] = []
    for name in sorted(set(excluded_names)):
        if not name or any(ch in _RG_GLOB_META_CHARS for ch in name):
            continue
        globs.append(f"!{name}")
        globs.append(f"!**/{name}/**")
    return globs


def _build_rg_extension_globs(extensions: set[str]) -> list[str] | None:
    if not extensions:
        return None
    globs: list[str] = []
    for ext in sorted(extensions):
        if not ext or not ext.isascii() or any(ch in _RG_GLOB_META_CHARS for ch in ext):
            return None
        globs.append(f"*.{_escape_case_insensitive_ascii(ext)}")
    return globs


def _fnmatch_pattern_to_rg_superset_glob(pattern: str, *, case_sensitive: bool) -> str | None:
    """Translate a Python fnmatch relative-path pattern to a provably sound rg --glob superset."""
    if not pattern or pattern.startswith(("!", "/")) or "//" in pattern or any(ch in "{}[]\\" for ch in pattern):
        return None
    if not case_sensitive and not pattern.isascii():
        return None
    fmt = (lambda value: value) if case_sensitive else _escape_case_insensitive_ascii
    if pattern.startswith("*.") or pattern.startswith("**/*."):
        ext_part = pattern[2:] if pattern.startswith("*.") else pattern[5:]
        if ext_part and not any(ch in "/*?" for ch in ext_part):
            return f"*.{fmt(ext_part)}"
        return None
    if "/" not in pattern:
        return None
    wild_indices = [idx for idx in (pattern.find("*"), pattern.find("?")) if idx != -1]
    first_wild = min(wild_indices) if wild_indices else len(pattern)
    last_slash = pattern.rfind("/", 0, first_wild)
    if last_slash <= 0:
        return None
    dir_prefix = pattern[:last_slash]
    if not dir_prefix or any(ch in "*?" for ch in dir_prefix):
        return None
    rest = pattern[last_slash + 1 :]
    if rest.startswith("*.") or rest.startswith("**/*."):
        ext = rest[2:] if rest.startswith("*.") else rest[5:]
        if ext and not any(ch in "/*?." for ch in ext):
            return f"{fmt(dir_prefix)}/**/*.{fmt(ext)}"
    return f"{fmt(dir_prefix)}/**"


def _build_rg_positive_globs(
    extensions: set[str],
    path_globs: list[str],
    *,
    case_sensitive: bool,
    name_query: str | None = None,
) -> list[str]:
    glob_candidates: list[str] | None = None
    if path_globs:
        translated = [_fnmatch_pattern_to_rg_superset_glob(p, case_sensitive=case_sensitive) for p in path_globs]
        if all(item is not None for item in translated):
            glob_candidates = [item for item in translated if item is not None]
    ext_candidates = _build_rg_extension_globs(extensions)
    if glob_candidates and ext_candidates:
        if all(g.endswith("/**") for g in glob_candidates):
            return list(dict.fromkeys(f"{g}/*.{ext_pat[2:]}" for g in glob_candidates for ext_pat in ext_candidates))
        if all("/" in g for g in glob_candidates):
            return list(dict.fromkeys(glob_candidates))
        return list(dict.fromkeys(ext_candidates))
    if glob_candidates:
        return list(dict.fromkeys(glob_candidates))
    if ext_candidates:
        return list(dict.fromkeys(ext_candidates))
    if (
        name_query
        and not any(ch in _RG_GLOB_META_CHARS for ch in name_query)
        and (case_sensitive or name_query.isascii())
    ):
        escaped = name_query if case_sensitive else _escape_case_insensitive_ascii(name_query)
        return [f"*{escaped}*"]
    return []


def _append_rg_filter_globs(
    command: list[str],
    *,
    excluded_names: Iterable[str],
    extensions: set[str],
    path_globs: list[str],
    case_sensitive: bool,
    name_query: str | None = None,
) -> None:
    # Always use --glob (never --iglob) and place positive globs before negative excludes
    # so ripgrep's evaluation order guarantees exclusions always win.
    for glob_pat in _build_rg_positive_globs(extensions, path_globs, case_sensitive=case_sensitive, name_query=name_query):
        command.extend(["--glob", glob_pat])
    for exclude_pat in _build_rg_exclude_globs(excluded_names):
        command.extend(["--glob", exclude_pat])


def _ripgrep_text_search(target: Path, request: TextSearchRequest, *, search_target_type: Literal['file', 'directory'],
                         check_child: Callable[[Path], Path] | None = None) -> BaseToolResult | None:
    rg_path = _resolve_ripgrep_path()
    if rg_path is None:
        return None
    directory = search_target_type == 'directory'
    cwd = target if directory else target.parent
    extensions = _normalize_extensions(request.extensions)
    excluded = ALWAYS_EXCLUDED_NAMES | set(request.exclude_names)
    command = [rg_path, '--no-config', '--no-follow', '--json', '--line-number', '--color', 'never']
    if not request.regex:
        command.append('--fixed-strings')
    if not request.case_sensitive:
        command.append('--ignore-case')
    batches: Iterable[list[Path] | None]
    if directory and check_child is None:
        _append_rg_filter_globs(
            command,
            excluded_names=excluded,
            extensions=extensions,
            path_globs=request.path_globs,
            case_sensitive=request.case_sensitive,
        )
        if request.include_hidden:
            command.append('--hidden')
        if not request.respect_gitignore:
            command.append('--no-ignore')
        batches = (None,)  # Unrestricted: rg may enumerate the directory itself.
    else:
        # Explicit paths only. If a file becomes a directory, do not recurse into it.
        command.extend(['--no-ignore', '--hidden', '--max-depth', '0', '--threads', '1'])
        batches = (_approved_rg_batches(target, request, check_child, extensions, excluded)
                   if check_child is not None and directory else ([target],))
    command.extend(['--', request.query])
    matches: list[dict[str, Any]] = []
    seen_count = 0
    has_more = False
    warnings: list[str] = []

    def accept(data: dict[str, Any]) -> bool:
        nonlocal seen_count, has_more
        raw = _text_from_ripgrep_json_field(data.get('path', {}))
        line_number = data.get('line_number')
        if not raw or not isinstance(line_number, int):
            return True
        path = cwd / raw
        if allowed is not None and path not in allowed:
            return True
        if not _permitted_search_path(path, check_child):
            return True
        if directory and check_child is None:
            path = path.resolve()
        if directory and not _matches_text_search_filters(path, target, request, extensions, excluded):
            return True
        seen_count += 1
        if seen_count <= request.offset:
            return True
        if len(matches) >= request.limit:
            has_more = True
            return False
        line = _text_from_ripgrep_json_field(data.get('lines', {})).rstrip('\r\n')
        matches.append(_build_text_search_match(path, line_number, line, _ripgrep_match_span(line, data)))
        return True

    remaining = TEXT_SEARCH_RIPGREP_TIMEOUT_SECONDS
    for batch in batches:
        if batch is not None and directory and check_child is not None:
            batch = [p for p in batch if _permitted_search_path(p, check_child) and p.is_file()]
            if not batch:
                continue
        allowed = None if batch is None else set(batch)
        args = ['.'] if batch is None else [str(path) for path in batch]
        started = time.monotonic()
        outcome = (_run_rg_batch(command + args, cwd, accept, restricted=check_child is not None, timeout=remaining)
                   if remaining > 0 else (0, '', True))
        remaining -= time.monotonic() - started
        if outcome is None:
            return None  # Restart in Python; never publish a partial batch/page.
        code, stderr, timed_out = outcome
        if timed_out:
            return BaseToolResult(success=False, execution_status='failed', error_code='RipgrepSearchTimeout',
                                  error_message=f'ripgrep 搜索超时（超过 {TEXT_SEARCH_RIPGREP_TIMEOUT_SECONDS} 秒），请缩小搜索范围或简化正则。',
                                  output={'search_root': str(target), 'query': request.query, 'search_target_type': search_target_type,
                                          'backend': 'ripgrep', 'partial_returned_count': len(matches)})
        if code not in (0, 1) and not has_more:
            if directory:
                return None
            return BaseToolResult(success=False, execution_status='failed', error_code='RipgrepSearchError',
                                  error_message=stderr or 'ripgrep 搜索失败。', output={'search_root': str(target),
                                  'query': request.query, 'search_target_type': search_target_type, 'backend': 'ripgrep'})
        if stderr:
            warnings.append(stderr)
        if has_more:
            break
    _attach_text_search_context(matches, request.context_lines, check_child)
    return BaseToolResult(output={"search_root": str(target), "search_target_type": search_target_type, "query": request.query, "regex": request.regex, "case_sensitive": request.case_sensitive, "matches": matches, "limit": request.limit, "offset": request.offset, "returned_count": len(matches), "has_more": has_more, "next_offset": request.offset + request.limit if has_more else None, "skipped_files": [], "skipped_count": 0, "skipped_truncated": False, "backend": "ripgrep", "warnings": warnings})


def _encoding_candidates(encoding: str | None) -> list[str]:
    encodings = []
    if encoding:
        encodings.append(encoding)
    encodings.extend(["utf-8", "utf-8-sig", "gbk", locale.getpreferredencoding(False)])
    candidates = []
    seen: set[str] = set()
    for candidate in encodings:
        if candidate and candidate not in seen:
            candidates.append(candidate)
            seen.add(candidate)
    return candidates


def _decode_snapshot(stream: IO[bytes], encoding: str | None, consume: Callable[[TextIO], _T]) -> _T:
    last_error: UnicodeDecodeError | LookupError | None = None
    for candidate in _encoding_candidates(encoding):
        stream.seek(0)
        try:
            text = io.TextIOWrapper(stream, encoding=candidate, errors="strict")
            try:
                return consume(text)
            finally:
                text.detach()  # Keep the caller's handle for encoding retries and hashing.
        except (UnicodeDecodeError, LookupError) as exc:
            last_error = exc
    raise UnicodeDecodeError("unknown", b"", 0, 1, f"文件编码无法识别: {last_error}")


class FileReadLineTooLongError(ValueError):
    def __init__(self, long_lines: list[tuple[int, int]]) -> None:
        self.long_lines = long_lines
        long_line_details = "，".join(f"第 {line_number} 行 {line_char_count} 字符" for line_number, line_char_count in long_lines)
        super().__init__("文件读取失败，部分行内容过大，这些大行请单独使用 file_read_line_slice 工具读取：" f"{long_line_details}。" f"file_read 行范围读取单行上限为 {MAX_FILE_READ_MAX_CHARS_PER_LINE} 字符。" "调用 file_read_line_slice 时传入 file_path、line_number、char_start；" "如需继续读取，使用返回的 next_char_start。")


def _read_ranges(file: TextIO, ranges: list[FileReadRange]) -> tuple[int, list[dict[str, Any]]]:
    windows = sorted((r.start_line, r.start_line + r.line_count) for r in ranges)
    selected: dict[int, str] = {}
    long_lines: list[tuple[int, int]] = []
    window = total_lines = 0
    for total_lines, raw_line in enumerate(file, start=1):
        while window < len(windows) and windows[window][1] <= total_lines:
            window += 1
        if window < len(windows) and windows[window][0] <= total_lines:
            line = raw_line.rstrip("\n")
            if len(line) > MAX_FILE_READ_MAX_CHARS_PER_LINE:
                long_lines.append((total_lines, len(line)))
            else:
                selected[total_lines] = line
    if long_lines:
        raise FileReadLineTooLongError(long_lines)
    segments = []
    for r in ranges:
        stop = min(r.start_line + r.line_count, total_lines + 1)
        lines = [selected[i] for i in range(r.start_line, stop)]
        segments.append({"start_line": r.start_line, "end_line": r.start_line + len(lines) - 1, "lines": lines})
    return total_lines, segments


def _slice_line(file: TextIO, path: Path, request: FileReadLineSliceRequest) -> dict[str, Any]:
    total_lines = 0
    target_line: str | None = None
    for total_lines, raw_line in enumerate(file, start=1):
        if total_lines == request.line_number:
            target_line = raw_line.rstrip("\n")
            break
    output_base = {"file_path": str(path), "line_number": request.line_number, "char_start": request.char_start, "total_lines": total_lines}
    if target_line is None:
        return {**output_base, "line_found": False}
    line_char_count = len(target_line)
    start_index = request.char_start - 1
    if start_index > line_char_count:
        return {**output_base, "line_found": True, "char_start_valid": False, "line_char_count": line_char_count}
    text = target_line[start_index : start_index + MAX_LINE_SLICE_CHARS]
    char_end = start_index + len(text)
    has_more = char_end < line_char_count
    return {**output_base, "line_found": True, "char_start_valid": True, "char_end": char_end, "line_char_count": line_char_count, "has_more": has_more, "next_char_start": char_end + 1 if has_more else None, "text": text}

def _lowered_match_span_to_original(line: str, lowered_start: int, lowered_end: int) -> tuple[int, int]:
    if lowered_start == lowered_end:
        return (0, 0)
    original_start: int | None = None
    original_end = len(line)
    lowered_cursor = 0
    for original_index, char in enumerate(line):
        next_lowered_cursor = lowered_cursor + len(char.lower())
        if original_start is None and lowered_start < next_lowered_cursor:
            original_start = original_index
        if lowered_end <= next_lowered_cursor:
            original_end = original_index + 1
            break
        lowered_cursor = next_lowered_cursor
    if original_start is None:
        original_start = len(line)
    return (original_start, max(original_start, original_end))


def _find_line_match_span(line: str, query: str, compiled_regex: re.Pattern[str] | None, case_sensitive: bool) -> tuple[int, int] | None:
    if compiled_regex is not None:
        match = compiled_regex.search(line)
        return match.span() if match is not None else None
    if case_sensitive:
        start = line.find(query)
        return None if start < 0 else (start, start + len(query))
    lowered_line = line.lower()
    lowered_query = query.lower()
    lowered_start = lowered_line.find(lowered_query)
    if lowered_start < 0:
        return None
    return _lowered_match_span_to_original(line, lowered_start, lowered_start + len(lowered_query))


def _collect_text_search_matches_with_encoding(path: Path, *, encoding: str, request: TextSearchRequest, compiled_regex: re.Pattern[str] | None, global_seen_start: int, returned_count: int) -> dict[str, Any]:
    matches: list[dict[str, Any]] = []
    seen_count = 0
    has_more = False
    with path.open("r", encoding=encoding, errors="strict") as file:
        for line_number, raw_line in enumerate(file, start=1):
            line = raw_line.rstrip("\n")
            if has_more:
                break
            match_span = _find_line_match_span(line, request.query, compiled_regex, request.case_sensitive)
            if match_span is not None:
                global_match_index = global_seen_start + seen_count
                seen_count += 1
                if global_match_index < request.offset:
                    pass
                elif returned_count + len(matches) >= request.limit:
                    has_more = True
                    break
                else:
                    matches.append(_build_text_search_match(path, line_number, line, match_span))
    return {"seen_count": seen_count, "matches": matches, "has_more": has_more}

def _collect_text_search_matches(path: Path, *, request: TextSearchRequest, compiled_regex: re.Pattern[str] | None, global_seen_start: int, returned_count: int) -> tuple[dict[str, Any], str | None]:
    last_error: UnicodeDecodeError | LookupError | None = None
    for encoding in _encoding_candidates(None):
        try:
            return _collect_text_search_matches_with_encoding(path, encoding=encoding, request=request, compiled_regex=compiled_regex, global_seen_start=global_seen_start, returned_count=returned_count), None
        except (UnicodeDecodeError, LookupError) as exc:
            last_error = exc
        except OSError as exc:
            return {"seen_count": 0, "matches": [], "has_more": False}, f"read_error: {exc}"
    if last_error is not None:
        return {"seen_count": 0, "matches": [], "has_more": False}, f"decode_error: {last_error}"
    return {"seen_count": 0, "matches": [], "has_more": False}, "decode_error"

_TextRead = FileReadFileRequest | FileReadLineSliceRequest


def _failed_read(request: _TextRead, path: str | Path, code: str, message: str) -> BaseToolResult:
    output: dict[str, Any] = {"file_path": str(path)}
    if isinstance(request, FileReadLineSliceRequest):
        output.update(line_number=request.line_number, char_start=request.char_start)
    return BaseToolResult(success=False, execution_status="failed", error_code=code, error_message=message, output=output)


def _scan_failure(request: _TextRead, exc: OSError | FileIoError) -> BaseToolResult:
    path = getattr(exc, 'filename', None) or getattr(exc, 'path', None) or request.file_path
    if isinstance(exc, FileNotFoundError):
        return _failed_read(request, path, 'PathNotFound', f'文件不存在: {path}')
    if isinstance(exc, NotRegularFileError):
        return _failed_read(request, path, 'NotAFile', f'路径不是文件: {path}')
    code = type(exc).__name__ if isinstance(exc, FileIoError) else 'ReadError'
    return _failed_read(request, path, code, str(exc))


def _read_snapshot(request: _TextRead, path: Path, stream: IO[bytes]) -> BaseToolResult:
    try:
        if b'\0' in stream.read(4096):
            return _failed_read(request, path, 'BinaryFileNotReadable', f'文件可能是二进制文件，默认不读取: {path}')
        if isinstance(request, FileReadLineSliceRequest):
            return BaseToolResult(output=_decode_snapshot(stream, request.encoding, lambda f: _slice_line(f, path, request)))
        total_lines, segments = _decode_snapshot(stream, request.encoding, lambda f: _read_ranges(f, request.ranges))
        stream.seek(0)
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    except UnicodeDecodeError as exc:
        return _failed_read(request, path, 'DecodeError', str(exc))
    except FileReadLineTooLongError as exc:
        return _failed_read(request, path, 'LineTooLong', str(exc))
    except OSError as exc:
        return _failed_read(request, path, 'ReadError', str(exc))
    return BaseToolResult(output={'file_path': str(path), 'content_sha256': digest, 'total_lines': total_lines, 'segments': segments})


def _standalone_read(request: _TextRead) -> BaseToolResult:
    try:
        path = Path(request.file_path).expanduser().resolve()
        with open_shared_reader(path, regular_only=True) as stream:
            return _read_snapshot(request, path, stream)
    except (OSError, FileIoError) as exc:
        return _scan_failure(request, exc)


def _batch_result(results: list[BaseToolResult]) -> BaseToolResult:
    files = [r.output if r.success else {**r.output, 'success': False, 'error_code': r.error_code,
                                          'error_message': r.error_message} for r in results]
    failed = sum(not r.success for r in results)
    if failed:
        return BaseToolResult(success=False, execution_status='failed', error_code='FileReadBatchFailed',
                              error_message=f'{failed} 个文件读取失败。', output={'files': files})
    return BaseToolResult(output={'files': files})


@dataclass(frozen=True)
class _IgnoreQuery:
    root: Path
    names: tuple[str, ...]


class _FullDirectoryScan(Exception):
    """A bounded probe cannot settle this request."""


class _NeedIgnore(Exception):
    def __init__(self, query: _IgnoreQuery) -> None:
        self.query = query


async def _directory_git(root: Path, args: tuple[str, ...], payload: bytes | None = None) -> tuple[int, bytes]:
    proc = await asyncio.create_subprocess_exec(
        'git', '-C', str(root), *args, stdin=asyncio.subprocess.PIPE if payload is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, **hidden_subprocess_kwargs(),
    )
    io_task = asyncio.create_task(proc.communicate(payload))
    try:
        out, _ = await asyncio.wait_for(asyncio.shield(io_task), 5)
    except BaseException:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        await io_task
        raise
    return proc.returncode, out


async def _short_ignore_answers(query: _IgnoreQuery) -> dict[str, bool] | None:
    # None means the matcher is disabled, as in GitIgnoreMatcher's repository probe.
    try:
        status, _ = await _directory_git(query.root, ('rev-parse', '--is-inside-work-tree'))
    except (OSError, TimeoutError):
        return None
    if status != 0:
        return None
    # A batch error (e.g. a pathspec Git will not accept) must not change other names' results.
    payload = b''.join(os.fsencode(name) + b'\0' for name in query.names)
    try:
        status, raw = await _directory_git(query.root, ('check-ignore', '-z', '--stdin'), payload)
    except (OSError, TimeoutError) as exc:
        raise _FullDirectoryScan from exc
    if status not in (0, 1):
        raise _FullDirectoryScan
    ignored = {os.fsdecode(part) for part in raw.split(b'\0') if part}
    return {name: name in ignored for name in query.names}


async def _finish_ignore_query(query: _IgnoreQuery) -> dict[str, bool] | None:
    # Process creation itself can be in flight on cancellation. Keep this bounded job
    # and its slot until its processes exit, but never start another round after cancel.
    job = asyncio.create_task(_short_ignore_answers(query))
    cancelled = None
    while not job.done():
        try:
            await asyncio.wait((job,))
        except asyncio.CancelledError as exc:
            cancelled = exc
    try:
        return job.result()
    finally:
        if cancelled is not None:
            raise cancelled


class HostFileReadTools:
    """Per-gateway read implementations; the application owns the borrowed FileIoService."""

    def __init__(self, file_io_service: FileIoService) -> None:
        self._files = file_io_service
        # Two opportunistic Git lookups per gateway, no waiter queue or new threads.
        self._short_git_slots = threading.BoundedSemaphore(2)

    async def _read_one(self, request: _TextRead, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.read', trace_id=ctx.trace_id)
        try:
            return await self._files.scan_file(request.file_path, partial(_read_snapshot, request), ctx=context)
        except (OSError, FileIoError) as exc:
            return _scan_failure(request, exc)

    async def read(self, request: FileReadRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return _batch_result([await self._read_one(item, ctx) for item in request.files])

    async def read_line_slice(self, request: FileReadLineSliceRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._read_one(request, ctx)

    async def _scan_tree(self, path: str, consume: Callable[[Path, Callable[[Path], Path] | None], BaseToolResult],
                         ctx: ToolRuntimeContext, caller: str, failure_output: dict[str, str]) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or caller, trace_id=ctx.trace_id)
        try:
            return await self._files.scan_path(path, consume, ctx=context)
        except FileIoError as exc:
            return BaseToolResult(success=False, execution_status='failed', error_code=type(exc).__name__,
                                  error_message=str(exc), output=failure_output)

    async def search(self, request: TextSearchRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._scan_tree(request.search_root, partial(_search_target, request), ctx,
                                     'workspace.search', {'search_root': request.search_root, 'query': request.query})

    async def explore(self, request: DirectoryExploreRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.explore', trace_id=ctx.trace_id)
        path = request.directory_path
        try:
            if len(request.exclude_names) <= _DIRECTORY_PROBE_ENTRIES and all(len(n) <= 255 for n in request.exclude_names):
                probe = partial(_probe_directory, request)
                outcome = await self._files.probe_path(path, probe, ctx=context)
                known: dict[str, bool] = {}
                for _ in range(request.depth):
                    if not isinstance(outcome, _IgnoreQuery) or not self._short_git_slots.acquire(blocking=False):
                        break
                    root = outcome.root
                    try:
                        batch = await _finish_ignore_query(outcome)
                    except (_FullDirectoryScan, NotImplementedError):
                        break
                    finally:
                        self._short_git_slots.release()
                    if batch is not None:
                        known.update(batch)
                    outcome = await self._files.probe_path(path, partial(probe, git_root=root,
                        answers=known if batch is not None else None), ctx=context)
                if isinstance(outcome, BaseToolResult):
                    return outcome
            return await self._files.scan_path(path, partial(_explore_directory, request), ctx=context)
        except FileIoError as exc:
            return BaseToolResult(success=False, execution_status='failed', error_code=type(exc).__name__,
                                  error_message=str(exc), output={'directory_path': path})

    async def name_search(self, request: FileNameSearchRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._scan_tree(request.search_root, partial(_search_names, request), ctx,
                                     'workspace.name_search', {'search_root': request.search_root})

    async def discover(self, request: ContextDocumentDiscoverRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._scan_tree(request.project_root, _discover_documents, ctx,
                                     'workspace.discover', {'project_root': request.project_root})


@tool(
    name="file_read",
    description=f"批量读取文本文件的指定行范围。每个文件的 total_lines、各段 start_line / end_line / lines 和 content_sha256 来自同一次打开的文件；不等待正在进行的写入。files 一次最多 {MAX_FILE_READ_FILES} 个；每段 line_count 为 1 到 {MAX_FILE_READ_LINE_COUNT}。窗口中单行超过 {MAX_FILE_READ_MAX_CHARS_PER_LINE} 字符时，该文件读取失败；请用 file_read_line_slice 按行号和行内偏移读取大行。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.read",
)
async def _afile_read(request: FileReadRequest) -> BaseToolResult:
    return await monitored_to_thread(file_read, request, operation="tool.file.read",
                                     pool=BlockingPool.FILE_RESOURCE, caller="file_tools.read")


def file_read(request: FileReadRequest) -> BaseToolResult:
    return _batch_result([_standalone_read(item) for item in request.files])


@tool(
    name="file_read_line_slice",
    description=f"按 file_path、line_number 和 char_start 读取大行的指定片段。每次打开当前已提交的文件，最多返回 {MAX_LINE_SLICE_CHARS} 个字符；如返回 has_more=true，再用 next_char_start 继续读取。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.read_line_slice",
)
async def _afile_read_line_slice(request: FileReadLineSliceRequest) -> BaseToolResult:
    return await monitored_to_thread(file_read_line_slice, request, operation="tool.file.read_line_slice",
                                     pool=BlockingPool.FILE_RESOURCE, caller="file_tools.read_line_slice")


def file_read_line_slice(request: FileReadLineSliceRequest) -> BaseToolResult:
    return _standalone_read(request)


@tool(
    name="context_document_discover",
    description="给定项目根目录，返回该项目内所有 AGENTS.md 上下文文档的绝对路径列表。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.context_document_discover",
)
def context_document_discover(request: ContextDocumentDiscoverRequest) -> BaseToolResult:
    return _discover_documents(Path(request.project_root).expanduser().resolve())


def _discover_documents(project_root: Path, check_child: Callable[[Path], Path] | None = None) -> BaseToolResult:
    output_base = {"project_root": str(project_root)}
    if not project_root.exists():
        return BaseToolResult(success=False, execution_status="failed", error_code="PathNotFound", error_message=f"项目根目录不存在: {project_root}", output=output_base)
    if not project_root.is_dir():
        return BaseToolResult(success=False, execution_status="failed", error_code="NotADirectory", error_message=f"项目根路径不是目录: {project_root}", output=output_base)
    documents: list[str] = []
    for entry in _iter_entries(project_root, include_hidden=True, exclude_names=ALWAYS_EXCLUDED_NAMES,
                               respect_gitignore=True, check_child=check_child):
        if entry.is_file() and entry.name == CONTEXT_DOCUMENT_NAME:
            documents.append(str(entry))
    documents.sort(key=lambda value: (value.count("\\") + value.count("/"), value.lower()))
    return BaseToolResult(output={"project_root": str(project_root), "documents": documents})

@tool(
    name="directory_explore",
    description="递进式探索指定目录结构，返回受 depth 和 max_entries 控制的目录/文件摘要。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.directory_explore",
)
def directory_explore(request: DirectoryExploreRequest) -> BaseToolResult:
    return _explore_directory(request, Path(request.directory_path).expanduser().resolve(), None)


def _probe_directory(request: DirectoryExploreRequest, root: Path, check: Callable[[Path], Path] | None, *,
                     answers: dict[str, bool] | None = None, git_root: Path | None = None) -> BaseToolResult | _IgnoreQuery | None:
    if git_root is not None and git_root != root:
        return None
    try:
        return _explore_directory(request, root, check, bounded=True,
                                  answers={} if git_root is None else answers)
    except _NeedIgnore as need:
        return need.query
    except _FullDirectoryScan:
        return None


def _explore_directory(request: DirectoryExploreRequest, root: Path, check: Callable[[Path], Path] | None, *,
                       bounded: bool = False, answers: dict[str, bool] | None = None) -> BaseToolResult:
    output_base = {"directory_path": str(root)}
    if not root.exists():
        return BaseToolResult(success=False, execution_status="failed", error_code="PathNotFound", error_message=f"目录不存在: {root}", output=output_base)
    if not root.is_dir():
        return BaseToolResult(success=False, execution_status="failed", error_code="NotADirectory", error_message=f"路径不是目录: {root}", output=output_base)
    excluded_names = ALWAYS_EXCLUDED_NAMES | set(request.exclude_names)
    entries: list[dict[str, Any]] = []
    excluded: list[dict[str, str]] = []
    truncated = False
    warnings: list[str] = []
    stack: list[tuple[Path, int]] = [(root, 0)]
    matcher = GitIgnoreMatcher(root, request.respect_gitignore and request.depth > 0 and not bounded)
    remaining = _DIRECTORY_PROBE_ENTRIES
    missing: list[str] = []

    def visible(path: Path) -> bool:
        if check is None:
            return True
        try:
            check(path)
        except (PathPolicyViolationError, OSError):
            return False
        return True

    def permitted_children(directory: Path) -> Iterator[Path]:
        nonlocal remaining
        if not bounded:
            yield from (p for p in directory.iterdir() if visible(p))
            return
        # Path.iterdir may materialize the whole directory before its first yield.
        with os.scandir(directory) as it:
            for item in it:
                if remaining == 0:
                    raise _FullDirectoryScan
                remaining -= 1  # includes rejected entries and grandchildren counted for display
                path = directory / item.name
                if visible(path):
                    yield path

    while stack and not truncated:
        directory, current_depth = stack.pop()
        if current_depth >= request.depth or (current_depth and not visible(directory)):
            continue
        try:
            children = sorted(permitted_children(directory), key=lambda path: (path.is_file(), path.name.lower()))
        except OSError as exc:
            warnings.append(f"目录无法读取: {directory}: {exc}")
            continue
        if not bounded:
            matcher.prefetch(child for child in children if child.name not in excluded_names
                             and (request.include_hidden or not child.name.startswith('.')))
        child_directories: list[Path] = []
        for child in children:
            if len(entries) >= request.max_entries:
                truncated = True
                break
            if not request.include_hidden and child.name.startswith("."):
                if len(excluded) < EXCLUDED_REPORT_LIMIT:
                    excluded.append({"path": str(child), "reason": "hidden"})
                continue
            if child.name in excluded_names:
                if len(excluded) < EXCLUDED_REPORT_LIMIT:
                    excluded.append({"path": str(child), "reason": "excluded_name"})
                continue
            if bounded:
                name = child.relative_to(root).as_posix()
                if request.respect_gitignore and answers is not None and name not in answers:
                    missing.append(name)
                    continue  # do not enter an unresolved directory or publish partial results
                ignored = bool(answers and answers.get(name))
            else:
                ignored = matcher.is_ignored(child)
            if ignored:
                if len(excluded) < EXCLUDED_REPORT_LIMIT:
                    excluded.append({"path": str(child), "reason": "gitignore"})
                continue
            if child.is_symlink() and not request.follow_symlinks:
                if len(excluded) < EXCLUDED_REPORT_LIMIT:
                    excluded.append({"path": str(child), "reason": "symlink"})
                continue
            if child.is_dir():
                try:
                    child_count = sum(1 for _ in permitted_children(child))
                except OSError:
                    child_count = None
                entries.append({"path": str(child), "type": "directory", "depth": current_depth + 1, "child_count": child_count})
                child_directories.append(child)
            elif request.include_files and child.is_file():
                entries.append({"path": str(child), "type": "file", "depth": current_depth + 1, "size_bytes": child.stat().st_size})
        for child_directory in reversed(child_directories):
            stack.append((child_directory, current_depth + 1))
    if missing:
        raise _NeedIgnore(_IgnoreQuery(root, tuple(missing)))
    if truncated:
        warnings.append("目录项超过 max_entries，请缩小 directory_path、降低 depth 或增加 exclude_names 后继续探索。")
    return BaseToolResult(output={"directory_path": str(root), "depth": request.depth, "entries": entries, "excluded": excluded, "truncated": truncated, "returned_count": len(entries), "max_entries": request.max_entries, "warnings": warnings})

@tool(
    name="file_name_search",
    description="按文件名关键词、文件名正则、相对路径 glob 或扩展名在指定目录下定位候选文件/目录。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.name_search",
)
def file_name_search(request: FileNameSearchRequest) -> BaseToolResult:
    return _search_names(request, Path(request.search_root).expanduser().resolve())


def _build_name_search_match(entry: Path) -> dict[str, Any] | None:
    try:
        is_dir = entry.is_dir()
        item: dict[str, Any] = {"path": str(entry), "type": "directory" if is_dir else "file"}
        if not is_dir:
            item["size_bytes"] = entry.stat().st_size
        return item
    except OSError:
        return None


def _matches_name_search_entry(
    entry: Path,
    root: Path,
    *,
    request: FileNameSearchRequest,
    query: str | None,
    regex: re.Pattern[str] | None,
    extensions: set[str],
    excluded_names: set[str],
    glob_pattern: str | None,
    is_file: bool,
) -> bool:
    if request.entry_type == "file" and not is_file:
        return False
    if extensions and (not is_file or entry.suffix.lower().lstrip(".") not in extensions):
        return False
    try:
        relative_path_obj = entry.relative_to(root)
    except ValueError:
        return False
    relative_parts = relative_path_obj.parts
    if not relative_parts:
        return False
    if any(part in excluded_names for part in relative_parts):
        return False
    if not request.include_hidden and any(part.startswith(".") for part in relative_parts):
        return False
    basename = entry.name if request.case_sensitive else entry.name.lower()
    if query and query not in basename:
        return False
    if regex is not None and regex.search(entry.name) is None:
        return False
    if glob_pattern:
        relative_path = relative_path_obj.as_posix()
        comparable_relative_path = relative_path if request.case_sensitive else relative_path.lower()
        if not fnmatch.fnmatchcase(comparable_relative_path, glob_pattern):
            return False
    return True


def _run_rg_files_stream(
    command: list[str],
    cwd: Path,
    consume: Callable[[str], bool],
    *,
    timeout: float,
) -> tuple[int, str, bool] | None:
    """Stream NUL-delimited relative paths from `rg --files`; False from consume stops early."""
    timed_out = threading.Event()
    try:
        process = subprocess.Popen(
            command,
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            **hidden_subprocess_kwargs(),
        )
    except (OSError, ValueError):
        return None

    def _kill_on_timeout() -> None:
        timed_out.set()
        try:
            process.kill()
        except OSError:
            pass

    watchdog = threading.Timer(timeout, _kill_on_timeout)
    watchdog.daemon = True
    watchdog.start()
    stopped_early = False
    buffer = b""
    try:
        assert process.stdout is not None
        while True:
            chunk = process.stdout.read(_RG_FILES_READ_CHUNK_BYTES)
            if not chunk:
                break
            if timed_out.is_set():
                break
            buffer += chunk
            parts = buffer.split(b"\x00")
            buffer = parts.pop()
            for raw in parts:
                if not raw:
                    continue
                if not consume(os.fsdecode(raw)):
                    stopped_early = True
                    process.terminate()
                    break
            if stopped_early or timed_out.is_set():
                break
        if not stopped_early and not timed_out.is_set() and buffer:
            consume(os.fsdecode(buffer))
        stderr_bytes = process.stderr.read() if process.stderr is not None else b""
        stderr = stderr_bytes.decode("utf-8", errors="replace").strip()
        return process.wait(timeout=2.0), stderr, timed_out.is_set()
    except subprocess.TimeoutExpired:
        process.kill()
        return process.wait(), "", True
    finally:
        if process.poll() is None:
            process.kill()
        watchdog.cancel()


def _ripgrep_name_search(
    root: Path,
    request: FileNameSearchRequest,
    *,
    query: str | None,
    regex: re.Pattern[str] | None,
    extensions: set[str],
    excluded_names: set[str],
    glob_pattern: str | None,
) -> BaseToolResult | None:
    rg_path = _resolve_ripgrep_path()
    if rg_path is None:
        return None
    command = [rg_path, "--no-config", "--no-follow", "--files", "--null", "--sort=path"]
    if request.include_hidden:
        command.append("--hidden")
    if not request.respect_gitignore:
        command.append("--no-ignore")
    _append_rg_filter_globs(
        command,
        excluded_names=excluded_names,
        extensions=extensions,
        path_globs=[request.glob_pattern] if request.glob_pattern else [],
        case_sensitive=request.case_sensitive,
        name_query=request.name_query,
    )
    command.append(".")

    matches: list[dict[str, Any]] = []
    seen_count = 0
    has_more = False
    warnings: list[str] = []

    def accept(rel_str: str) -> bool:
        nonlocal seen_count, has_more
        if rel_str.startswith("./") or rel_str.startswith(".\\"):
            rel_str = rel_str[2:]
        if not rel_str or rel_str == ".":
            return True
        entry = root / Path(rel_str)
        if not _matches_name_search_entry(
            entry,
            root,
            request=request,
            query=query,
            regex=regex,
            extensions=extensions,
            excluded_names=excluded_names,
            glob_pattern=glob_pattern,
            is_file=True,
        ):
            return True
        if seen_count < request.offset:
            seen_count += 1
            return True
        if len(matches) >= request.max_results:
            has_more = True
            return False
        item = _build_name_search_match(entry)
        if item is None:
            return True
        matches.append(item)
        seen_count += 1
        return True

    outcome = _run_rg_files_stream(command, root, accept, timeout=FILE_NAME_SEARCH_RIPGREP_TIMEOUT_SECONDS)
    if outcome is None:
        return None
    code, stderr, timed_out = outcome
    if timed_out:
        return BaseToolResult(
            success=False,
            execution_status="failed",
            error_code="RipgrepSearchTimeout",
            error_message=(
                f"ripgrep 文件名搜索超时（超过 {FILE_NAME_SEARCH_RIPGREP_TIMEOUT_SECONDS} 秒），请缩小搜索范围。"
            ),
            output={"search_root": str(root), "backend": "ripgrep", "partial_returned_count": len(matches)},
        )
    if code not in (0, 1) and not has_more:
        return None
    if stderr:
        warnings.append(stderr)
    return BaseToolResult(
        output={
            "search_root": str(root),
            "matches": matches,
            "offset": request.offset,
            "max_results": request.max_results,
            "returned_count": len(matches),
            "has_more": has_more,
            "next_offset": request.offset + request.max_results if has_more else None,
            "backend": "ripgrep",
            "warnings": warnings,
        }
    )


def _search_names(request: FileNameSearchRequest, root: Path,
                  check_child: Callable[[Path], Path] | None = None) -> BaseToolResult:
    output_base = {"search_root": str(root)}
    if not root.exists():
        return BaseToolResult(success=False, execution_status="failed", error_code="PathNotFound", error_message=f"搜索根目录不存在: {root}", output=output_base)
    if not root.is_dir():
        return BaseToolResult(success=False, execution_status="failed", error_code="NotADirectory", error_message=f"搜索根路径不是目录: {root}", output=output_base)
    if not request.name_query and not request.glob_pattern and not request.regex_pattern and not request.extensions:
        return BaseToolResult(success=False, execution_status="failed", error_code="InvalidRequest", error_message="name_query、glob_pattern、regex_pattern、extensions 至少需要提供一个。", output=output_base)
    regex = None
    if request.regex_pattern:
        flags = 0 if request.case_sensitive else re.IGNORECASE
        try:
            regex = re.compile(request.regex_pattern, flags)
        except re.error as exc:
            return BaseToolResult(success=False, execution_status="failed", error_code="InvalidRegex", error_message=f"文件名正则表达式非法: {exc}", output=output_base)
    query = request.name_query if request.case_sensitive else request.name_query.lower() if request.name_query else None
    extensions = _normalize_extensions(request.extensions)
    excluded_names = ALWAYS_EXCLUDED_NAMES | set(request.exclude_names)
    glob_pattern = request.glob_pattern if request.case_sensitive or not request.glob_pattern else request.glob_pattern.lower()
    if check_child is None and request.entry_type == "file":
        ripgrep_result = _ripgrep_name_search(
            root,
            request,
            query=query,
            regex=regex,
            extensions=extensions,
            excluded_names=excluded_names,
            glob_pattern=glob_pattern,
        )
        if ripgrep_result is not None:
            return ripgrep_result
    matches: list[dict[str, Any]] = []
    seen_count = 0
    has_more = False
    for entry in _iter_entries(root, include_hidden=request.include_hidden, exclude_names=excluded_names,
                               respect_gitignore=request.respect_gitignore, check_child=check_child):
        is_file = entry.is_file()
        if not _matches_name_search_entry(
            entry,
            root,
            request=request,
            query=query,
            regex=regex,
            extensions=extensions,
            excluded_names=excluded_names,
            glob_pattern=glob_pattern,
            is_file=is_file,
        ):
            continue
        if seen_count < request.offset:
            seen_count += 1
            continue
        if len(matches) >= request.max_results:
            has_more = True
            break
        item = _build_name_search_match(entry)
        if item is None:
            continue
        matches.append(item)
        seen_count += 1
    return BaseToolResult(output={"search_root": str(root), "matches": matches, "offset": request.offset, "max_results": request.max_results, "returned_count": len(matches), "has_more": has_more, "next_offset": request.offset + request.max_results if has_more else None, "backend": "python", "warnings": []})

def _python_text_search_file(path: Path, request: TextSearchRequest, compiled_regex: re.Pattern[str] | None,
                             check_child: Callable[[Path], Path] | None = None) -> BaseToolResult:
    """单文件 Python fallback：只扫描显式目标文件，目录候选过滤器全部 no-op。"""
    matches: list[dict[str, Any]] = []
    skipped_files: list[dict[str, str]] = []
    skipped_count = 0
    has_more = False
    try:
        if _is_binary_file(path):
            skipped_count = 1
            skipped_files.append({"path": str(path), "reason": "binary_file"})
            return BaseToolResult(output={"search_root": str(path), "search_target_type": "file", "query": request.query, "regex": request.regex, "case_sensitive": request.case_sensitive, "matches": [], "limit": request.limit, "offset": request.offset, "returned_count": 0, "has_more": False, "next_offset": None, "skipped_files": skipped_files, "skipped_count": skipped_count, "skipped_truncated": False, "backend": "python", "warnings": []})
    except OSError as exc:
        skipped_count = 1
        skipped_files.append({"path": str(path), "reason": f"read_error: {exc}"})
        return BaseToolResult(output={"search_root": str(path), "search_target_type": "file", "query": request.query, "regex": request.regex, "case_sensitive": request.case_sensitive, "matches": [], "limit": request.limit, "offset": request.offset, "returned_count": 0, "has_more": False, "next_offset": None, "skipped_files": skipped_files, "skipped_count": skipped_count, "skipped_truncated": False, "backend": "python", "warnings": []})
    file_matches, file_skipped_reason = _collect_text_search_matches(path, request=request, compiled_regex=compiled_regex, global_seen_start=0, returned_count=0)
    if file_skipped_reason is not None:
        skipped_count = 1
        skipped_files.append({"path": str(path), "reason": file_skipped_reason})
    else:
        matches = file_matches["matches"][: request.limit]
        _attach_text_search_context(matches, request.context_lines, check_child)
        has_more = bool(file_matches["has_more"])
    return BaseToolResult(output={"search_root": str(path), "search_target_type": "file", "query": request.query, "regex": request.regex, "case_sensitive": request.case_sensitive, "matches": matches[: request.limit], "limit": request.limit, "offset": request.offset, "returned_count": min(len(matches), request.limit), "has_more": has_more, "next_offset": request.offset + request.limit if has_more else None, "skipped_files": skipped_files, "skipped_count": skipped_count, "skipped_truncated": skipped_count > len(skipped_files), "backend": "python", "warnings": []})


def _python_text_search_directory(root: Path, request: TextSearchRequest, compiled_regex: re.Pattern[str] | None,
                                  check_child: Callable[[Path], Path] | None = None) -> BaseToolResult:
    """目录 Python fallback：保持既有递归过滤与全局分页语义。"""
    extensions = _normalize_extensions(request.extensions)
    excluded_names = ALWAYS_EXCLUDED_NAMES | set(request.exclude_names)
    matches: list[dict[str, Any]] = []
    skipped_files: list[dict[str, str]] = []
    skipped_count = 0
    total_seen_matches = 0
    has_more = False
    for entry in _iter_entries(root, include_hidden=request.include_hidden, exclude_names=excluded_names,
                               respect_gitignore=request.respect_gitignore, check_child=check_child):
        if has_more:
            break
        if not entry.is_file():
            continue
        if extensions and entry.suffix.lower().lstrip(".") not in extensions:
            continue
        if not _matches_path_globs(entry, root, request.path_globs, request.case_sensitive):
            continue
        try:
            if _is_binary_file(entry):
                skipped_count += 1
                if len(skipped_files) < SKIPPED_REPORT_LIMIT:
                    skipped_files.append({"path": str(entry), "reason": "binary_file"})
                continue
        except OSError as exc:
            skipped_count += 1
            if len(skipped_files) < SKIPPED_REPORT_LIMIT:
                skipped_files.append({"path": str(entry), "reason": f"read_error: {exc}"})
            continue
        file_matches, file_skipped_reason = _collect_text_search_matches(entry, request=request, compiled_regex=compiled_regex, global_seen_start=total_seen_matches, returned_count=len(matches))
        if file_skipped_reason is not None:
            skipped_count += 1
            if len(skipped_files) < SKIPPED_REPORT_LIMIT:
                skipped_files.append({"path": str(entry), "reason": file_skipped_reason})
            continue
        total_seen_matches += file_matches["seen_count"]
        matches.extend(file_matches["matches"])
        if len(matches) >= request.limit and file_matches["has_more"]:
            has_more = True
    limited_matches = matches[: request.limit]
    _attach_text_search_context(limited_matches, request.context_lines, check_child)
    return BaseToolResult(output={"search_root": str(root), "search_target_type": "directory", "query": request.query, "regex": request.regex, "case_sensitive": request.case_sensitive, "matches": limited_matches, "limit": request.limit, "offset": request.offset, "returned_count": len(limited_matches), "has_more": has_more, "next_offset": request.offset + request.limit if has_more else None, "skipped_files": skipped_files, "skipped_count": skipped_count, "skipped_truncated": skipped_count > len(skipped_files), "backend": "python", "warnings": []})

@tool(
    name="text_search",
    description=f"在指定目录或单个文件内搜索文本或正则表达式，返回全局 offset/limit 分页控制的命中行（可选 context_lines 返回命中行前后 0 到 {MAX_TEXT_SEARCH_CONTEXT_LINES} 行上下文）。普通命中返回完整 line；单行超过 {MAX_TEXT_SEARCH_LINE_FRAGMENT_CHARS} 字符时返回命中附近的 line_fragment 和 line_notice。搜索不等待正在进行的写入，也不构成目录事务快照。",
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.text_search",
)
async def _atext_search(request: TextSearchRequest) -> BaseToolResult:
    return await monitored_to_thread(_search, request, operation="tool.file.text_search",
                                     pool=BlockingPool.FILE_RESOURCE, caller="file_tools.text_search")


def text_search(request: TextSearchRequest) -> BaseToolResult:
    return _search(request)


def _search(request: TextSearchRequest) -> BaseToolResult:
    return _search_target(request, Path(request.search_root).expanduser().resolve())


def _search_target(request: TextSearchRequest, target: Path,
                   check_child: Callable[[Path], Path] | None = None) -> BaseToolResult:
    if check_child is not None:
        target = check_child(target)
    output_base = {"search_root": str(target), "query": request.query}
    if not target.exists():
        return BaseToolResult(success=False, execution_status="failed", error_code="PathNotFound", error_message=f"搜索路径不存在: {target}", output=output_base)
    if target.is_file():
        search_target_type: Literal["file", "directory"] = "file"
    elif target.is_dir():
        search_target_type = "directory"
    else:
        return BaseToolResult(success=False, execution_status="failed", error_code="NotSearchablePath", error_message=f"搜索路径既不是普通文件也不是目录: {target}", output=output_base)
    compiled_regex = None
    flags = 0 if request.case_sensitive else re.IGNORECASE
    try:
        if request.regex and search_target_type == 'directory' and check_child is not None:
            compiled_regex = re.compile(request.query, flags)  # even if the approved file list is empty
        ripgrep_result = _ripgrep_text_search(target, request, search_target_type=search_target_type, check_child=check_child)
        if ripgrep_result is not None:
            return ripgrep_result
        if request.regex and compiled_regex is None:
            compiled_regex = re.compile(request.query, flags)
    except re.error as exc:
        return BaseToolResult(success=False, execution_status='failed', error_code='InvalidRegex',
                              error_message=f'文本搜索正则表达式非法: {exc}', output={**output_base, 'search_target_type': search_target_type})
    if search_target_type == "file":
        return _python_text_search_file(target, request, compiled_regex, check_child)
    return _python_text_search_directory(target, request, compiled_regex, check_child)
