"""面向 Agent 的多模态图片文件读取与保存工具。

本模块提供两个图片文件工具：
- `image_read`：批量读取远程 http(s):// 图片 URL 或本地图片文件绝对路径，以多模态图片输出项
  写入 ToolResultPart.output，使下一轮 LLM 请求通过 `<multimodal_file ...>` 标签包裹的
  `input_image` 块直接读取图片视觉内容与位置信息；不经过 FileResourceService 建档。
- `image_save`：批量将远程 http(s):// 图片 URL 保存到项目工作区（project_root）内的目标文件路径，
  默认支持覆盖已有普通文件，最大支持 4 并发（MAX_IMAGE_SAVE_CONCURRENCY = 4）。保存时优先向本地
  FileResourceService 查询该 URL 是否已存在本地资源文件，若命中则直接从本地资源文件读取复制，
  未命中时再通过 HTTP 下载（不向 FileResourceService 新建档案或上传 OSS）。
"""
from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass
import errno
from functools import partial
import mimetypes
import os
from pathlib import Path
from threading import Lock
import time
from typing import TYPE_CHECKING, Any
import urllib.error
import urllib.parse
import urllib.request
import uuid

from pydantic import BaseModel, ConfigDict, Field

from agent_runtime.file_io import AtomicWriteOptions, CallContext, FileIoError, FileIoService, replace_file, resolve_path
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage

if TYPE_CHECKING:
    from agent_runtime.file_resource import FileResourceService

from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_output_for_json
from agent_runtime.file_tools.file_edit_tools import (
    FileEditBusinessError,
    WorkspaceTarget,
    _ensure_existing_regular_file,
    _ensure_parent_directory,
    _prepare_workspace_target,
    _runtime_metadata,
    _sha256_bytes,
)
from agent_runtime.file_tools.workspace_path_locks import WorkspacePathLease, workspace_path_lease
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.tool.tool_decorator import tool
from agent_runtime.tool.tool_execution_models import (
    BaseToolRequest,
    BaseToolResult,
    ProblemScopedToolRequest,
    ReadProblemScopedToolRequest,
    ToolRuntimeContext,
    WriteProblemScopedToolRequest,
)


MAX_IMAGE_BATCH_COUNT = 20
MAX_IMAGE_SAVE_CONCURRENCY = 4
MAX_IMAGE_BYTES = 50 * 1024 * 1024
IMAGE_DOWNLOAD_TIMEOUT_SECONDS = 180
IMAGE_DOWNLOAD_CHUNK_BYTES = 64 * 1024
IMAGE_DOWNLOAD_MAX_ATTEMPTS = 3
IMAGE_DOWNLOAD_RETRY_DELAY_SECONDS = 0.5
SUPPORTED_IMAGE_MIME_TYPES = frozenset({"image/png", "image/jpeg", "image/webp", "image/gif"})
_EXTENSION_TO_IMAGE_MIME = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
}


class ImageReadRequest(ReadProblemScopedToolRequest):
    """批量多模态图片读取请求。"""

    images: list[str] = Field(
        min_length=1,
        max_length=MAX_IMAGE_BATCH_COUNT,
        description=(
            f"要读取的图片列表；一次最多 {MAX_IMAGE_BATCH_COUNT} 项。"
            "每项可以是远程 http(s):// 图片 URL，也可以是本地图片文件的绝对路径。"
        ),
    )


class ImageSaveItem(BaseModel):
    """单张远程图片下载保存项。"""

    model_config = ConfigDict(extra="forbid")

    url: str = Field(min_length=1, description="要下载保存的远程图片 http(s):// URL。")
    file_path: str = Field(
        min_length=1,
        description="目标保存文件路径；可以是位于 project_root 内的绝对路径，也可以是相对 project_root 的路径。",
    )
    overwrite: bool = Field(default=True, description="目标文件已存在时是否允许覆盖；默认允许覆盖。")
    create_parent_directories: bool = Field(default=True, description="目标父目录不存在时是否自动创建；默认自动创建。")


class ImageSaveRequest(WriteProblemScopedToolRequest):
    """批量远程图片下载保存请求。"""

    project_root: str = Field(min_length=1, description="项目工作区根目录，所有目标保存路径必须位于该目录内。")
    items: list[ImageSaveItem] = Field(
        min_length=1,
        max_length=MAX_IMAGE_BATCH_COUNT,
        description=f"要批量下载保存的图片列表；一次最多 {MAX_IMAGE_BATCH_COUNT} 项。",
    )


def _detect_magic_image_mime_type(content: bytes) -> str | None:
    """根据文件头魔数识别图片 MIME 类型。"""

    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if content.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP":
        return "image/webp"
    if content.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    return None


def _guess_image_mime_from_name(url_or_path: str) -> str | None:
    """根据路径或 URL 后缀推断图片 MIME 类型。"""

    suffix = Path(url_or_path).suffix.lower()
    if suffix in _EXTENSION_TO_IMAGE_MIME:
        return _EXTENSION_TO_IMAGE_MIME[suffix]
    guessed, _ = mimetypes.guess_type(url_or_path)
    if guessed and guessed.lower() in SUPPORTED_IMAGE_MIME_TYPES:
        return guessed.lower()
    return None


def _normalize_remote_http_url(raw_url: str) -> str:
    """校验并规范化远程 http(s) URL。"""

    url = (raw_url or "").strip()
    if not url:
        raise FileEditBusinessError("InvalidImageUrl", "远程图片 URL 不能为空。")
    try:
        parsed = urllib.parse.urlparse(url)
    except ValueError as exc:
        raise FileEditBusinessError('InvalidImageUrl', '远程图片 URL 格式无效。') from exc
    if parsed.scheme.lower() not in {"http", "https"}:
        raise FileEditBusinessError("InvalidImageUrl", f"远程图片 URL 仅支持 http 或 https: {url}")
    if not parsed.netloc:
        raise FileEditBusinessError("InvalidImageUrl", f"远程图片 URL 缺少主机名: {url}")
    return url


def _detect_local_image_mime_type(path: Path, header: bytes) -> str:
    """校验本地文件是否为受支持的图片格式并返回 MIME 类型。"""

    magic_mime = _detect_magic_image_mime_type(header)
    if magic_mime in SUPPORTED_IMAGE_MIME_TYPES:
        return magic_mime
    guessed_mime = _guess_image_mime_from_name(str(path))
    if guessed_mime in SUPPORTED_IMAGE_MIME_TYPES and not header.startswith((b"<!DOCTYPE", b"<html", b"{", b"[")):
        return guessed_mime
    raise FileEditBusinessError(
        "UnsupportedImageType",
        f"文件不是受支持的图片格式（仅支持 png/jpeg/webp/gif）: {path}",
    )


def _resolve_downloaded_image_mime_type(
    content: bytes,
    response_content_type: str | None,
    resource_url: str,
    target_path: Path,
) -> str:
    """综合文件魔数、HTTP Content-Type、URL 路径与目标路径后缀识别图片 MIME 类型。"""

    magic_mime = _detect_magic_image_mime_type(content)
    if magic_mime in SUPPORTED_IMAGE_MIME_TYPES:
        return magic_mime

    header_mime = (response_content_type or "").split(";", 1)[0].strip().lower()
    if header_mime == "image/jpg":
        header_mime = "image/jpeg"
    if header_mime in SUPPORTED_IMAGE_MIME_TYPES:
        return header_mime
    if header_mime and header_mime not in {"application/octet-stream", "binary/octet-stream"}:
        raise FileEditBusinessError(
            "UnsupportedImageType",
            f"远程响应 Content-Type 不是受支持的图片类型: {header_mime} (url={resource_url})",
        )

    url_path = urllib.parse.urlparse(resource_url).path
    for candidate_name in (url_path, str(target_path)):
        guessed = _guess_image_mime_from_name(candidate_name)
        if guessed in SUPPORTED_IMAGE_MIME_TYPES:
            return guessed

    raise FileEditBusinessError(
        "UnsupportedImageType",
        f"无法识别远程文件为受支持的图片格式（仅支持 png/jpeg/webp/gif）: {resource_url}",
    )


def _try_load_image_from_local_resource_service(
    normalized_url: str,
    *,
    target_path: Path,
    max_bytes: int = MAX_IMAGE_BYTES,
) -> tuple[bytes, str] | None:
    """优先从本地 FileResourceService 查询 URL 是否已建档，若存在则直接读取本地资源文件。

    仅执行只读查询与本地文件读取，不触发任何新建资源或 OSS 上传操作；
    当资源服务未命中、未初始化或本地文件不存在时返回 None，由调用方回退到 HTTP 下载。
    """

    try:
        from agent_runtime.file_resource.shared_service import get_file_resource_service

        service = get_file_resource_service()
        resources = service.get_resources_by_object_storage_urls([normalized_url])
    except Exception:
        return None

    if not resources or resources[0] is None:
        return None

    resource = resources[0]
    content: bytes | None = None
    if resource.local_storage_path:
        local_path = Path(resource.local_storage_path).expanduser()
        if local_path.is_file():
            try:
                content = local_path.read_bytes()
            except OSError:
                content = None
    if content is None and resource.resource_base64_content:
        try:
            content = base64.b64decode(resource.resource_base64_content)
        except Exception:
            content = None

    if not content:
        return None
    if len(content) > max_bytes:
        raise FileEditBusinessError(
            "ImageFileTooLarge",
            f"本地资源图片大小 {len(content)} bytes 超过上限 {max_bytes} bytes: {normalized_url}",
        )

    mime_type = _resolve_downloaded_image_mime_type(
        content,
        resource.resource_mime_type,
        normalized_url,
        target_path,
    )
    return content, mime_type


def _download_remote_image(
    raw_url: str,
    *,
    target_path: Path,
    max_bytes: int = MAX_IMAGE_BYTES,
) -> tuple[str, bytes, str]:
    """下载远程图片并校验大小与图片格式，对临时网络超时/连接错误执行有限重试。"""

    normalized_url = _normalize_remote_http_url(raw_url)
    last_error: Exception | None = None
    response_content_type: str | None = None
    chunks: list[bytes] = []

    for attempt in range(1, IMAGE_DOWNLOAD_MAX_ATTEMPTS + 1):
        req = urllib.request.Request(
            normalized_url,
            headers={"User-Agent": "AgentRuntimeImageTool/1.0"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=IMAGE_DOWNLOAD_TIMEOUT_SECONDS) as response:
                response_content_type = response.headers.get("Content-Type") if response.headers else None
                length_header = response.headers.get("Content-Length") if response.headers else None
                if length_header:
                    try:
                        content_length = int(length_header)
                    except ValueError:
                        content_length = 0
                    if content_length > max_bytes:
                        raise FileEditBusinessError(
                            "ImageFileTooLarge",
                            f"远程图片大小 {content_length} bytes 超过上限 {max_bytes} bytes: {normalized_url}",
                        )
                chunks = []
                downloaded = 0
                while True:
                    chunk = response.read(IMAGE_DOWNLOAD_CHUNK_BYTES)
                    if not chunk:
                        break
                    downloaded += len(chunk)
                    if downloaded > max_bytes:
                        raise FileEditBusinessError(
                            "ImageFileTooLarge",
                            f"远程图片大小超过上限 {max_bytes} bytes，已停止下载: {normalized_url}",
                        )
                    chunks.append(chunk)
            last_error = None
            break
        except FileEditBusinessError:
            raise
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code < 500 and exc.code != 429:
                break
        except (urllib.error.URLError, OSError) as exc:
            last_error = exc

        if attempt < IMAGE_DOWNLOAD_MAX_ATTEMPTS:
            time.sleep(IMAGE_DOWNLOAD_RETRY_DELAY_SECONDS * attempt)

    if last_error is not None:
        raise FileEditBusinessError(
            "ImageDownloadFailed",
            f"远程图片下载失败: {normalized_url}: {last_error}",
        ) from last_error

    content = b"".join(chunks)
    if not content:
        raise FileEditBusinessError("EmptyImageContent", f"远程图片内容为空: {normalized_url}")

    mime_type = _resolve_downloaded_image_mime_type(
        content,
        response_content_type,
        normalized_url,
        target_path,
    )
    return normalized_url, content, mime_type


def _resolve_or_download_image_for_save(
    raw_url: str,
    *,
    target_path: Path,
    max_bytes: int = MAX_IMAGE_BYTES,
) -> tuple[str, bytes, str, str]:
    """先从本地 FileResourceService 查询复制，未命中时再从远程 URL 下载。"""

    normalized_url = _normalize_remote_http_url(raw_url)
    local_hit = _try_load_image_from_local_resource_service(
        normalized_url,
        target_path=target_path,
        max_bytes=max_bytes,
    )
    if local_hit is not None:
        content, mime_type = local_hit
        return normalized_url, content, mime_type, "local_resource"

    normalized_url, content, mime_type = _download_remote_image(
        normalized_url,
        target_path=target_path,
        max_bytes=max_bytes,
    )
    return normalized_url, content, mime_type, "remote_download"


def _write_bytes_atomically(path: Path, content: bytes) -> None:
    """同步同目录暂存文件后原子提交二进制内容。"""

    temp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temp_path.open("wb") as file:
            file.write(content)
            file.flush()
            os.fsync(file.fileno())
        replace_file(temp_path, path)
    except PermissionError as exc:
        raise FileEditBusinessError("WritePermissionDenied", f"没有权限写入文件: {path}") from exc
    except OSError as exc:
        raise FileEditBusinessError("AtomicReplaceFailed", f"原子写入文件失败: {path}: {exc}") from exc
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


def _read_single_image_item(raw_item: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """校验单个图片输入项并生成 ToolResultPart 输出块与预览元数据。"""

    value = (raw_item or "").strip()
    if not value:
        raise FileEditBusinessError("EmptyImageSource", "图片 URL 或本地文件路径不能为空。")

    if "://" in value:
        normalized_url = _normalize_remote_http_url(value)
        guessed_mime = _guess_image_mime_from_name(urllib.parse.urlparse(normalized_url).path)
        output_part: dict[str, Any] = {"kind": "image", "url": normalized_url}
        if guessed_mime:
            output_part["mime_type"] = guessed_mime
        preview_item = {"source_type": "url", "url": normalized_url}
        if guessed_mime:
            preview_item["mime_type"] = guessed_mime
        return output_part, preview_item

    raw_path = Path(value).expanduser()
    if not raw_path.is_absolute():
        raise FileEditBusinessError(
            "RelativePathNotAllowed",
            f"本地图片路径必须为绝对路径: {value}",
        )
    resolved_path = resolve_path(raw_path)
    if not resolved_path.exists():
        raise FileEditBusinessError("PathNotFound", f"图片文件不存在: {resolved_path}")
    if not resolved_path.is_file():
        raise FileEditBusinessError("NotAFile", f"路径不是普通文件: {resolved_path}")

    try:
        file_size = resolved_path.stat().st_size
        if file_size <= 0:
            raise FileEditBusinessError("EmptyImageFile", f"图片文件内容为空: {resolved_path}")
        if file_size > MAX_IMAGE_BYTES:
            raise FileEditBusinessError(
                "ImageFileTooLarge",
                f"图片文件大小 {file_size} bytes 超过上限 {MAX_IMAGE_BYTES} bytes: {resolved_path}",
            )
        with resolved_path.open("rb") as file:
            header = file.read(32)
    except FileEditBusinessError:
        raise
    except OSError as exc:
        raise FileEditBusinessError("ReadError", f"读取图片文件失败: {resolved_path}: {exc}") from exc

    mime_type = _detect_local_image_mime_type(resolved_path, header)
    canonical_path = str(resolved_path)
    return (
        {
            "kind": "image",
            "path": canonical_path,
            "mime_type": mime_type,
        },
        {
            "source_type": "path",
            "file_path": canonical_path,
            "mime_type": mime_type,
            "size_in_bytes": file_size,
        },
    )


@dataclass(frozen=True, slots=True)
class _PreparedImage:
    lease: WorkspacePathLease
    commit: Callable[[], dict[str, Any]]


def _check_image_overwrite(target: WorkspaceTarget, item: ImageSaveItem) -> bool:
    exists = target.path.exists()
    if exists:
        _ensure_existing_regular_file(target, directory_error_code='DirectoryOverwriteDenied')
        if not item.overwrite:
            raise FileEditBusinessError('FileAlreadyExists', f'文件已存在且 overwrite=false: {target.path}')
    return exists


def _prepare_image_item(
    index: int, project_root: str, item: ImageSaveItem, dir_lock: Lock,
) -> _PreparedImage | dict[str, Any]:
    """Validate/fetch outside the path lease; acceptance starts only after the bytes are ready."""

    item_base: dict[str, Any] = {
        "index": index,
        "url": item.url,
        "file_path": item.file_path,
    }
    try:
        target = _prepare_workspace_target(project_root, item.file_path, allow_missing=True)
        item_base.update(
            {
                "file_path": str(target.path),
                "relative_path": target.relative_path.as_posix(),
            }
        )
        _check_image_overwrite(target, item)

        normalized_url, content, mime_type, source = _resolve_or_download_image_for_save(
            item.url,
            target_path=target.path,
            max_bytes=MAX_IMAGE_BYTES,
        )
        return _PreparedImage(
            workspace_path_lease(target.path),
            partial(_commit_image_item, target, item, dir_lock, item_base, normalized_url, content, mime_type, source),
        )
    except FileEditBusinessError as exc:
        return _image_item_failure(item_base, exc)


def _commit_image_item(
    target: WorkspaceTarget, item: ImageSaveItem, dir_lock: Lock, item_base: dict[str, Any],
    normalized_url: str, content: bytes, mime_type: str, source: str,
) -> dict[str, Any]:
    try:
        overwriting = _check_image_overwrite(target, item)
        with dir_lock:
            parent_directories = _ensure_parent_directory(
                target,
                create_parent_directories=item.create_parent_directories,
                dry_run=False,
            )
        _write_bytes_atomically(target.path, content)
        return {
            **item_base,
            "url": normalized_url,
            "success": True,
            "source": source,
            "mime_type": mime_type,
            "size_in_bytes": len(content),
            "content_sha256": _sha256_bytes(content),
            "created": not overwriting,
            "overwritten": overwriting,
            "created_parent_directory_count": len(parent_directories),
        }
    except FileEditBusinessError as exc:
        return _image_item_failure(item_base, exc)


def _image_item_failure(base: dict[str, Any], exc: FileEditBusinessError) -> dict[str, Any]:
    return {**base, 'success': False, 'error_code': exc.error_code, 'error_message': exc.error_message}


def _save_single_image_item(index: int, project_root: str, item: ImageSaveItem, dir_lock: Lock) -> dict[str, Any]:
    prepared = _prepare_image_item(index, project_root, item, dir_lock)
    if isinstance(prepared, dict):
        return prepared
    with prepared.lease:
        return prepared.commit()


@tool(
    name="image_read",
    description=(
        f"批量读取一个或多个图片（支持 http(s):// 远程图片 URL 或本地图片文件绝对路径，一次最多 {MAX_IMAGE_BATCH_COUNT} 项），"
        "将图片以多模态 input_image 内容块及 `<multimodal_file type=\"image\" ...>` 标签返回给模型。"
        "当消息文本中仅有图片 URL 或本地图片路径而模型需要直接查看图片内容时调用此工具；不经过资源系统建档。"
    ),
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.image_read",
)
def image_read(request: ImageReadRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    """批量校验图片 URL 或本地绝对路径，并构造多模态图片工具结果。"""

    output_parts: list[dict[str, Any]] = []
    preview_items: list[dict[str, Any]] = []
    failed_items: list[dict[str, Any]] = []

    for index, raw_item in enumerate(request.images):
        try:
            part, preview = _read_single_image_item(raw_item)
            output_parts.append(part)
            preview_items.append(preview)
        except FileEditBusinessError as exc:
            failed_items.append(
                {
                    "index": index,
                    "source": raw_item,
                    "error_code": exc.error_code,
                    "error_message": exc.error_message,
                }
            )

    if failed_items:
        return BaseToolResult(
            success=False,
            execution_status="failed",
            error_code="ImageReadBatchFailed",
            error_message=f"{len(failed_items)} 个图片读取失败。",
            output={
                "failed_items": failed_items,
                "succeeded_count": len(output_parts),
                "failed_count": len(failed_items),
            },
            metadata=_runtime_metadata(ctx, "image_read"),
        )

    return BaseToolResult(
        success=True,
        execution_status="success",
        output=normalize_tool_output_for_json(output_parts),
        metadata={
            **_runtime_metadata(ctx, "image_read"),
            "ui_kind": "image_read",
            "preview_output": {"images": preview_items},
        },
    )


@tool(
    name="image_save",
    description=(
        f"批量将远程 http(s):// 图片 URL 保存到项目工作区（project_root）内的指定文件路径（一次最多 {MAX_IMAGE_BATCH_COUNT} 项，最大 {MAX_IMAGE_SAVE_CONCURRENCY} 并发）。"
        "若该 URL 已存在于本地资源系统中则直接从本地读取复制，否则并发下载；目标路径必须位于 project_root 内，默认支持覆盖已存在的同名文件并自动创建父目录。"
    ),
    group="file",
    category="business",
    execution_mode="blocking",
    blocking_pool=BlockingPool.FILE_RESOURCE,
    blocking_operation="tool.file.image_save",
)
async def _aimage_save(request: ImageSaveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    submit = partial(monitored_to_thread, operation="tool.file.image_save", caller="file_tools.image_save",
                     pool=BlockingPool.FILE_RESOURCE)
    root = await submit(_image_save_root, request, ctx)
    if isinstance(root, BaseToolResult):
        return root
    limit = asyncio.Semaphore(MAX_IMAGE_SAVE_CONCURRENCY)
    dir_lock = Lock()

    async def save(index: int, item: ImageSaveItem) -> dict[str, Any]:
        # Bound retained payloads as well as downloads/commits. A queued item
        # holds at most this batch's permit, never a shared file worker.
        async with limit:
            prepared = await submit(_prepare_image_item, index, str(root), item, dir_lock)
            if isinstance(prepared, dict):
                return prepared
            return await prepared.lease.run_in_worker(submit, prepared.commit)

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(save(i, item)) for i, item in enumerate(request.items)]
    return _image_save_result(root, [task.result() for task in tasks], ctx)


def _image_save_root(request: ImageSaveRequest, ctx: ToolRuntimeContext) -> Path | BaseToolResult:
    project_root_path = resolve_path(request.project_root)
    output_base: dict[str, Any] = {"project_root": str(project_root_path)}
    if not project_root_path.exists():
        return BaseToolResult(
            success=False,
            execution_status="failed",
            error_code="ProjectRootNotFound",
            error_message=f"项目根目录不存在: {project_root_path}",
            output=output_base,
            metadata=_runtime_metadata(ctx, "image_save"),
        )
    if not project_root_path.is_dir():
        return BaseToolResult(
            success=False,
            execution_status="failed",
            error_code="ProjectRootNotADirectory",
            error_message=f"项目根路径不是目录: {project_root_path}",
            output=output_base,
            metadata=_runtime_metadata(ctx, "image_save"),
        )

    return project_root_path


def image_save(request: ImageSaveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
    """Synchronous compatibility entry; uses the same validation/commit as the registered tool."""
    root = _image_save_root(request, ctx)
    if isinstance(root, BaseToolResult):
        return root
    dir_lock = Lock()
    max_workers = min(MAX_IMAGE_SAVE_CONCURRENCY, len(request.items))
    if max_workers <= 1:
        item_results = [
            _save_single_image_item(0, request.project_root, request.items[0], dir_lock)
        ]
    else:
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="image-save") as executor:
            futures = [
                executor.submit(_save_single_image_item, index, request.project_root, item, dir_lock)
                for index, item in enumerate(request.items)
            ]
            item_results = [future.result() for future in futures]

    return _image_save_result(root, item_results, ctx)


class HostImageReadTool:
    """Read local image headers and normalize image sources via the host FileIoService."""

    def __init__(self, files: FileIoService) -> None:
        self._files = files

    async def _read_one(
        self,
        raw_item: str,
        ctx: CallContext,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        value = (raw_item or "").strip()
        if not value:
            raise FileEditBusinessError("EmptyImageSource", "图片 URL 或本地文件路径不能为空。")
        if "://" in value:
            normalized_url = _normalize_remote_http_url(value)
            guessed_mime = _guess_image_mime_from_name(urllib.parse.urlparse(normalized_url).path)
            output_part: dict[str, Any] = {"kind": "image", "url": normalized_url}
            if guessed_mime:
                output_part["mime_type"] = guessed_mime
            preview_item = {"source_type": "url", "url": normalized_url}
            if guessed_mime:
                preview_item["mime_type"] = guessed_mime
            return output_part, preview_item

        raw_path = Path(value).expanduser()
        if not raw_path.is_absolute():
            raise FileEditBusinessError(
                "RelativePathNotAllowed",
                f"本地图片路径必须为绝对路径: {value}",
            )
        try:
            st = await self._files.stat(raw_path, ctx=ctx)
        except FileNotFoundError as exc:
            raise FileEditBusinessError("PathNotFound", f"图片文件不存在: {raw_path}") from exc
        except (OSError, FileIoError) as exc:
            raise FileEditBusinessError("ReadError", f"读取图片文件失败: {raw_path}: {exc}") from exc

        resolved_path = Path(st.path)
        if not st.is_file:
            raise FileEditBusinessError("NotAFile", f"路径不是普通文件: {resolved_path}")
        if st.size <= 0:
            raise FileEditBusinessError("EmptyImageFile", f"图片文件内容为空: {resolved_path}")
        if st.size > MAX_IMAGE_BYTES:
            raise FileEditBusinessError(
                "ImageFileTooLarge",
                f"图片文件大小 {st.size} bytes 超过上限 {MAX_IMAGE_BYTES} bytes: {resolved_path}",
            )
        try:
            header_res = await self._files.read(resolved_path, offset=0, length=32, use_cache=False, ctx=ctx)
        except FileNotFoundError as exc:
            raise FileEditBusinessError("PathNotFound", f"图片文件不存在: {resolved_path}") from exc
        except (OSError, FileIoError) as exc:
            raise FileEditBusinessError("ReadError", f"读取图片文件失败: {resolved_path}: {exc}") from exc

        mime_type = _detect_local_image_mime_type(resolved_path, header_res.data)
        canonical_path = str(resolved_path)
        return (
            {
                "kind": "image",
                "path": canonical_path,
                "mime_type": mime_type,
            },
            {
                "source_type": "path",
                "file_path": canonical_path,
                "mime_type": mime_type,
                "size_in_bytes": st.size,
            },
        )

    async def read(self, request: ImageReadRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or "workspace.image_read", trace_id=ctx.trace_id)

        async def _item_task(index: int, raw_item: str):
            try:
                part, preview = await self._read_one(raw_item, context)
                return index, raw_item, part, preview, None
            except FileEditBusinessError as exc:
                return index, raw_item, None, None, exc

        results = await asyncio.gather(
            *(_item_task(index, raw_item) for index, raw_item in enumerate(request.images))
        )
        output_parts: list[dict[str, Any]] = []
        preview_items: list[dict[str, Any]] = []
        failed_items: list[dict[str, Any]] = []
        for index, raw_item, part, preview, exc in results:
            if exc is not None:
                failed_items.append(
                    {
                        "index": index,
                        "source": raw_item,
                        "error_code": exc.error_code,
                        "error_message": exc.error_message,
                    }
                )
            else:
                assert part is not None and preview is not None
                output_parts.append(part)
                preview_items.append(preview)

        if failed_items:
            return BaseToolResult(
                success=False,
                execution_status="failed",
                error_code="ImageReadBatchFailed",
                error_message=f"{len(failed_items)} 个图片读取失败。",
                output={
                    "failed_items": failed_items,
                    "succeeded_count": len(output_parts),
                    "failed_count": len(failed_items),
                },
                metadata=_runtime_metadata(ctx, "image_read"),
            )

        return BaseToolResult(
            success=True,
            execution_status="success",
            output=normalize_tool_output_for_json(output_parts),
            metadata={
                **_runtime_metadata(ctx, "image_read"),
                "ui_kind": "image_read",
                "preview_output": {"images": preview_items},
            },
        )


class HostImageSaveTool:
    """Save with this host's archive, file workers and workspace path reservations."""

    def __init__(
        self,
        files: FileIoService,
        resources: Callable[[], FileResourceService],
        *,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> None:
        self._files = files
        self._resources = resources
        self._on_workspace_mutated = on_workspace_mutated

    async def save(self, request: ImageSaveRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        context = CallContext(caller_id=ctx.agent_instance_id or 'workspace.image_save', trace_id=ctx.trace_id)
        try:
            info = await self._files.stat(request.project_root, ctx=context)
            root = Path(info.path)
            if not info.is_dir:
                raise FileEditBusinessError('ProjectRootNotADirectory', f'项目根路径不是目录: {root}')
        except (OSError, FileIoError, FileEditBusinessError) as exc:
            path = getattr(exc, 'filename', None) or request.project_root
            if isinstance(exc, FileEditBusinessError):
                code, message = exc.error_code, exc.error_message
                path = str(root)
            elif isinstance(exc, (FileNotFoundError, NotADirectoryError)):
                code, message = 'ProjectRootNotFound', f'项目根目录不存在: {path}'
            else:
                code, message = type(exc).__name__, str(exc)
            return BaseToolResult(success=False, execution_status='failed', error_code=code, error_message=message,
                                  output={'project_root': str(path)}, metadata=_runtime_metadata(ctx, 'image_save'))

        resources = self._resources()  # Pin the current application generation for the batch.
        limit = asyncio.Semaphore(MAX_IMAGE_SAVE_CONCURRENCY)

        async def save_one(index: int, item: ImageSaveItem) -> dict[str, Any]:
            async with limit:  # Bound retained payloads as well as downloads and writes.
                return await self._save_one(index, item, request.project_root, root, resources, context)

        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(save_one(i, item)) for i, item in enumerate(request.items)]
        item_results = [task.result() for task in tasks]
        if self._on_workspace_mutated is not None and any(entry.get("success") for entry in item_results):
            with suppress(Exception):
                self._on_workspace_mutated(root)
        return _image_save_result(root, item_results, ctx)

    async def _source(self, url: str, path: Path, resources: FileResourceService, context: CallContext):
        try:
            record = await resources.alocate_by_object_storage_url(url)
        except Exception as exc:
            # An archive error is not a cache miss. Never retry an authorization failure over HTTP.
            raise FileEditBusinessError('ResourceLookupFailed', f'本地资源查询失败: {type(exc).__name__}') from exc
        if record is None:
            _, content, mime = await monitored_to_thread(
                _download_remote_image, url, target_path=path, max_bytes=MAX_IMAGE_BYTES,
                caller='file_tools.image_save', operation='tool.file.image_save.download', pool=BlockingPool.NETWORK,
            )
            return content, mime, 'remote_download'
        if not record.local_storage_path:
            raise FileEditBusinessError('ReadError', '资源档案没有本地文件路径。')
        try:
            content = await self._files.read_bounded(record.local_storage_path, MAX_IMAGE_BYTES, ctx=context)
        except OSError as exc:
            if exc.errno == errno.EFBIG:
                raise FileEditBusinessError('ImageFileTooLarge', f'本地图片超过上限 {MAX_IMAGE_BYTES} bytes。') from exc
            raise FileEditBusinessError('ReadError', f'无法读取本地资源文件: {exc}') from exc
        if not content:
            raise FileEditBusinessError('EmptyImageContent', f'本地图片内容为空: {url}')
        mime = _detect_magic_image_mime_type(content)
        if mime is None:
            # mimetypes may lazily load platform tables; keep that fallback off the loop.
            mime = await monitored_to_thread(_resolve_downloaded_image_mime_type, content, record.resource_mime_type,
                url, path, caller='file_tools.image_save', operation='tool.file.image_save.mime', pool=BlockingPool.CPU_RENDER)
        return content, mime, 'local_resource'

    async def _save_one(self, index: int, item: ImageSaveItem, raw_root: str, root: Path,
                        resources: FileResourceService, context: CallContext) -> dict[str, Any]:
        base = {'index': index, 'url': item.url, 'file_path': item.file_path}

        def check(checked: Path) -> WorkspaceTarget:
            target = _prepare_workspace_target(raw_root, item.file_path, allow_missing=True)
            if target.project_root != root or target.path != checked:
                raise FileEditBusinessError('WorkspacePathChanged', '图片保存目标在等待期间已改变。')
            return target

        def prepare(checked: Path):
            target = check(checked)
            _check_image_overwrite(target, item)
            return target, workspace_path_lease(checked)

        try:
            target, lease = await self._files.inspect_write_target(item.file_path, prepare, relative_to=root, ctx=context)
            base.update(file_path=str(target.path), relative_path=target.relative_path.as_posix())
            url = _normalize_remote_http_url(item.url)
            content, mime, source = await self._source(url, target.path, resources, context)
            overwritten = False

            def verify(checked: Path) -> None:
                nonlocal overwritten
                current = check(checked)
                if current != target:
                    raise FileEditBusinessError('WorkspacePathChanged', '图片保存目标已改变。')
                overwritten = _check_image_overwrite(target, item)
                _ensure_parent_directory(target, create_parent_directories=item.create_parent_directories, dry_run=True)

            async def publish(claim):
                @contextmanager
                def scope(checked: Path):
                    with claim():
                        verify(checked)
                        yield

                return await self._files.atomic_write(target.path, content, ctx=context,
                    create_parents=item.create_parent_directories, options=AtomicWriteOptions(
                        mode=0o666, route_by_payload=True, worker_scope=scope, require_absent=not item.overwrite,
                        validate_before_publish=verify))

            receipt = await lease.run_with_worker_claim(publish, work_stage=ResourceStage.WRITE_WORK)
            return {**base, 'url': url, 'success': True, 'source': source, 'mime_type': mime,
                    'size_in_bytes': receipt.bytes_written, 'content_sha256': receipt.sha256, 'created': not overwritten,
                    'overwritten': overwritten, 'created_parent_directory_count': receipt.created_parent_directory_count}
        except FileEditBusinessError as exc:
            return _image_item_failure(base, exc)
        except (FileIoError, OSError) as exc:
            code = type(exc).__name__
            if isinstance(exc, FileExistsError):
                code = 'FileAlreadyExists'
            elif isinstance(exc, PermissionError):
                code = 'WritePermissionDenied'
            elif isinstance(exc, OSError) and not isinstance(exc, FileIoError):
                code = 'AtomicReplaceFailed'
            return _image_item_failure(base, FileEditBusinessError(code, str(exc)))


def _image_save_result(root: Path, item_results: list[dict[str, Any]], ctx: ToolRuntimeContext) -> BaseToolResult:
    failed_items = [entry for entry in item_results if not entry.get("success")]
    output = {
        "project_root": str(root),
        "items": item_results,
        "succeeded_count": len(item_results) - len(failed_items),
        "failed_count": len(failed_items),
    }
    if failed_items:
        return BaseToolResult(
            success=False,
            execution_status="failed",
            error_code="ImageSaveBatchFailed",
            error_message=f"{len(failed_items)} 个图片保存失败。",
            output=output,
            metadata=_runtime_metadata(ctx, "image_save"),
        )

    return BaseToolResult(
        success=True,
        execution_status="success",
        output=output,
        metadata=_runtime_metadata(ctx, "image_save"),
    )
