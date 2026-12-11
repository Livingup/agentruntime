# -*- coding: utf-8 -*-
"""LASP 临时附件持久化（复用 FileIoService，遵循 R-13/R-15/R-17）。"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Callable

from agent_runtime.file_io import Durability
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

logger = logging.getLogger(__name__)

_ALLOWED_IMAGE_MIMES = frozenset({"image/png", "image/jpeg", "image/webp", "image/gif"})


def detect_attachment_kind(
    data: bytes,
    declared_kind: str | None = None,
    mime_type: str | None = None,
) -> tuple[str, str]:
    """基于文件魔数验证附件真实类型，返回 (kind, resolved_mime_type)。"""
    if not data:
        raise ValueError("附件内容不能为空。")
    if data.startswith(b"%PDF-"):
        actual_kind, actual_mime = "pdf", "application/pdf"
    elif data.startswith(b"\x89PNG\r\n\x1a\n"):
        actual_kind, actual_mime = "image", "image/png"
    elif data.startswith(b"\xff\xd8\xff"):
        actual_kind, actual_mime = "image", "image/jpeg"
    elif data.startswith((b"GIF87a", b"GIF89a")):
        actual_kind, actual_mime = "image", "image/gif"
    elif len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        actual_kind, actual_mime = "image", "image/webp"
    else:
        raise ValueError("不支持或伪造的附件内容（仅支持 PDF 与常见图片格式）。")

    clean_kind = (declared_kind or "").strip().lower()
    if clean_kind and clean_kind != actual_kind:
        raise ValueError(f"附件声明类型 ({clean_kind}) 与实际魔数类型 ({actual_kind}) 不匹配。")
    if mime_type:
        norm_mime = mime_type.split(";", 1)[0].strip().lower()
        if actual_kind == "pdf" and norm_mime != "application/pdf":
            raise ValueError(f"PDF 附件 MIME 类型无效: {mime_type}")
        if actual_kind == "image" and norm_mime not in _ALLOWED_IMAGE_MIMES:
            raise ValueError(f"图片附件 MIME 类型无效: {mime_type}")
    return actual_kind, actual_mime


class LaspHubAttachmentStorage:
    """管理受管会话期临时附件的异步磁盘读写与删除。"""

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        file_io_service: Any | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._file_io_service = file_io_service

    def _root_dir(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "attachments").resolve()

    def _resolve_rel(self, rel_path: str) -> Path:
        root = self._root_dir()
        target = (root / rel_path).resolve()
        target.relative_to(root)
        return target

    async def write_attachment(self, rel_path: str, content: bytes) -> None:
        path = self._resolve_rel(rel_path)
        if self._file_io_service is not None:
            await self._file_io_service.atomic_write(
                path,
                content,
                durability=Durability.BUFFERED,
            )
            return

        def _sync_write() -> None:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)

        await monitored_to_thread(
            _sync_write,
            caller="lasp_hub.attachment_storage",
            operation="attachment.write",
            pool=BlockingPool.FILE_RESOURCE,
        )

    async def read_attachment(self, rel_path: str) -> bytes | None:
        path = self._resolve_rel(rel_path)
        if self._file_io_service is not None:
            try:
                return (await self._file_io_service.read(path, use_cache=False)).data
            except FileNotFoundError:
                return None

        def _sync_read() -> bytes | None:
            if not path.is_file():
                return None
            return path.read_bytes()

        return await monitored_to_thread(
            _sync_read,
            caller="lasp_hub.attachment_storage",
            operation="attachment.read",
            pool=BlockingPool.FILE_RESOURCE,
        )

    async def delete_attachment(self, rel_path: str) -> None:
        await self.delete_attachments([rel_path])

    async def delete_attachments(self, rel_paths: list[str]) -> None:
        for rel_path in rel_paths:
            try:
                path = self._resolve_rel(rel_path)
            except ValueError:
                continue
            if self._file_io_service is not None:
                try:
                    await self._file_io_service.atomic_delete(path)
                except FileNotFoundError:
                    pass
                except Exception:
                    logger.warning("清理 LASP 临时附件失败: %s", path, exc_info=True)
            else:
                await monitored_to_thread(
                    path.unlink,
                    True,
                    caller="lasp_hub.attachment_storage",
                    operation="attachment.unlink",
                    pool=BlockingPool.FILE_RESOURCE,
                )
