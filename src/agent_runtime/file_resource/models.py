"""统一文件资源内部领域模型。

该模块集中定义统一文件资源服务的核心领域类型，包括：
- MIME 类型常量与资源类别常量
- 资源元数据模型（图片宽高、PDF 页数）
- 资源档案主模型
- 资源档案仓储接口与内存实现
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Final, Protocol, TypeAlias


# ── MIME 类型常量 ──────────────────────────────────────────────

SUPPORTED_IMAGE_MIME_TYPES: Final[set[str]] = {
    "image/jpeg",
    "image/png",
    "image/webp",
}

SUPPORTED_DOCUMENT_MIME_TYPES: Final[set[str]] = {
    "application/pdf",
}

SUPPORTED_AUDIO_MIME_TYPES: Final[set[str]] = {"audio/wav", "audio/x-wav", "audio/mpeg", "audio/mp3", "audio/ogg", "audio/flac", "audio/mp4", "audio/aac", "audio/webm"}
SUPPORTED_VIDEO_MIME_TYPES: Final[set[str]] = {"video/mp4", "video/webm", "video/quicktime", "video/mpeg"}
SUPPORTED_MIME_TYPES: Final[set[str]] = (
    SUPPORTED_IMAGE_MIME_TYPES | SUPPORTED_DOCUMENT_MIME_TYPES | SUPPORTED_AUDIO_MIME_TYPES | SUPPORTED_VIDEO_MIME_TYPES
)

MIME_TYPE_TO_EXTENSION: Final[dict[str, str]] = {
    "image/jpeg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
    "application/pdf": "pdf",
    "audio/wav": "wav", "audio/x-wav": "wav", "audio/mpeg": "mp3", "audio/mp3": "mp3",
    "audio/ogg": "ogg", "audio/flac": "flac", "audio/mp4": "m4a", "audio/aac": "aac", "audio/webm": "webm",
    "video/mp4": "mp4", "video/webm": "webm", "video/quicktime": "mov", "video/mpeg": "mpeg",
}


# ── 资源元数据模型 ─────────────────────────────────────────────

@dataclass(frozen=True, slots=True)
class ImageResourceMetadata:
    """图片资源元数据。

    该模型用于表达统一文件资源服务从图片二进制内容中解析出的结构化属性。
    """

    # 图片宽度，单位为像素。
    image_width: int

    # 图片高度，单位为像素。
    image_height: int

    # 资源类别固定为 image。
    resource_category: str = field(default="image", init=False)


@dataclass(frozen=True, slots=True)
class PdfResourceMetadata:
    """PDF 资源元数据。

    该模型用于表达统一文件资源服务从 PDF 二进制内容中解析出的结构化属性。
    """

    # PDF 总页数。
    pdf_page_count: int

    # 资源类别固定为 pdf。
    resource_category: str = field(default="pdf", init=False)


# 统一文件资源元数据联合类型。
@dataclass(frozen=True, slots=True)
class AudioResourceMetadata:
    duration_seconds: float
    resource_category: str = field(default="audio", init=False)
    def __post_init__(self):
        if not math.isfinite(self.duration_seconds) or self.duration_seconds < 0:
            raise ValueError("Media duration must be a finite nonnegative number")
@dataclass(frozen=True, slots=True)
class VideoResourceMetadata(AudioResourceMetadata):
    resource_category: str = field(default="video", init=False)
FileResourceMetadata: TypeAlias = ImageResourceMetadata | PdfResourceMetadata | AudioResourceMetadata | VideoResourceMetadata


# ── 资源档案主模型 ─────────────────────────────────────────────

@dataclass(frozen=True, slots=True)
class FileResourceArchive:
    """统一文件资源档案。

    该模型用于表达一个文件资源在统一文件资源服务中的主档记录，
    描述资源身份、存储位置、类型以及元数据。
    """

    # 统一文件资源唯一标识。
    resource_id: str

    # 资源内容 SHA-256 哈希（十六进制小写，64 字符），去重键。
    resource_content_hash: str

    # 资源类别（image / pdf）。
    resource_category: str

    # 资源 MIME 类型。
    resource_mime_type: str

    # 资源大小，单位为字节。
    resource_size_in_bytes: int

    # 资源本地存储路径。
    local_storage_path: str

    # 资源对象存储访问地址。
    object_storage_url: str

    # 资源元数据（图片宽高或 PDF 页数）。
    resource_metadata: FileResourceMetadata

    # 资源建档时间，ISO 8601 格式。
    resource_created_at_iso8601: str

    @classmethod
    def create_new(
        cls,
        resource_id: str,
        resource_content_hash: str,
        resource_category: str,
        resource_mime_type: str,
        resource_size_in_bytes: int,
        local_storage_path: str,
        object_storage_url: str,
        resource_metadata: FileResourceMetadata,
    ) -> FileResourceArchive:
        """创建新的统一文件资源档案，自动生成建档时间。"""

        return cls(
            resource_id=resource_id,
            resource_content_hash=resource_content_hash,
            resource_category=resource_category,
            resource_mime_type=resource_mime_type,
            resource_size_in_bytes=resource_size_in_bytes,
            local_storage_path=local_storage_path,
            object_storage_url=object_storage_url,
            resource_metadata=resource_metadata,
            resource_created_at_iso8601=datetime.now(timezone.utc).isoformat(),
        )

    def with_object_storage_url(self, object_storage_url: str) -> FileResourceArchive:
        """返回更新对象存储访问地址后的档案副本。"""

        return FileResourceArchive(
            resource_id=self.resource_id,
            resource_content_hash=self.resource_content_hash,
            resource_category=self.resource_category,
            resource_mime_type=self.resource_mime_type,
            resource_size_in_bytes=self.resource_size_in_bytes,
            local_storage_path=self.local_storage_path,
            object_storage_url=object_storage_url,
            resource_metadata=self.resource_metadata,
            resource_created_at_iso8601=self.resource_created_at_iso8601,
        )


# ── 档案仓储接口 ──────────────────────────────────────────────

class FileResourceArchiveRepository(Protocol):
    """统一文件资源档案仓储接口。

    该接口抽象档案的持久化与查询能力，让资源管理流程不直接依赖具体存储技术。
    """

    def get_archive_by_id(self, resource_id: str) -> FileResourceArchive | None:
        """根据资源标识获取档案。"""

    def get_archive_by_content_hash(
        self,
        content_hash: str,
    ) -> FileResourceArchive | None:
        """根据内容哈希获取档案（用于去重判断）。"""

    def get_archive_by_object_storage_url(self, object_storage_url: str) -> FileResourceArchive | None:
        """根据资源对象存储访问 URL 获取档案。"""

    def save_archive(self, archive: FileResourceArchive) -> None:
        """保存档案。"""

    def delete_archive(self, resource_id: str) -> None:
        """删除档案。"""

    def bind_conversation_resources(
        self,
        conversation_id: str,
        resource_ids: list[str] | set[str],
    ) -> None:
        """建立会话 ID 与资源 ID 的引用关联。"""

    def unbind_conversation(self, conversation_id: str) -> list[str]:
        """解除指定会话关联的所有资源，并返回解绑后已无任何会话关联的资源 ID 列表。"""

    def has_conversation_bindings(self, resource_id: str) -> bool:
        """判断指定资源是否仍存在关联的会话 ID。"""

    def set_object_storage_url_if_empty(self, resource_id: str, object_storage_url: str) -> bool:
        """仅当资源存在且 object_storage_url 为空时原子回填 URL。"""


class InMemoryFileResourceArchiveRepository:
    """基于内存的统一文件资源档案仓储实现。

    主要用于开发和测试场景，通过内存字典维护档案主记录与内容哈希索引。
    """

    def __init__(self) -> None:
        self._archive_by_id: dict[str, FileResourceArchive] = {}
        self._resource_id_by_hash: dict[str, str] = {}
        self._resource_id_by_object_storage_url: dict[str, str] = {}
        self._conversation_resources: dict[str, set[str]] = {}
        self._resource_conversations: dict[str, set[str]] = {}

    def get_archive_by_id(self, resource_id: str) -> FileResourceArchive | None:
        """根据资源标识获取档案。"""

        return self._archive_by_id.get(resource_id)

    def get_archive_by_content_hash(
        self,
        content_hash: str,
    ) -> FileResourceArchive | None:
        """根据内容哈希获取档案。"""

        resource_id = self._resource_id_by_hash.get(content_hash)
        if resource_id is None:
            return None
        return self._archive_by_id.get(resource_id)

    def get_archive_by_object_storage_url(self, object_storage_url: str) -> FileResourceArchive | None:
        """根据对象存储访问 URL 获取档案。"""
        if not object_storage_url:
            return None
        resource_id = self._resource_id_by_object_storage_url.get(object_storage_url)
        if resource_id is None:
            return None
        return self._archive_by_id.get(resource_id)

    def save_archive(self, archive: FileResourceArchive) -> None:
        """保存档案并同步维护内容哈希与对象存储 URL 索引。"""

        previous = self._archive_by_id.get(archive.resource_id)
        if previous is not None and previous.object_storage_url != archive.object_storage_url:
            self._resource_id_by_object_storage_url.pop(previous.object_storage_url, None)
        self._archive_by_id[archive.resource_id] = archive
        self._resource_id_by_hash[archive.resource_content_hash] = archive.resource_id
        if archive.object_storage_url:
            self._resource_id_by_object_storage_url[archive.object_storage_url] = archive.resource_id
        else:
            self._resource_id_by_object_storage_url.pop("", None)

    def delete_archive(self, resource_id: str) -> None:
        """删除档案并移除对应内容哈希索引。"""

        archive = self._archive_by_id.pop(resource_id, None)
        if archive is not None:
            self._resource_id_by_hash.pop(archive.resource_content_hash, None)
            self._resource_id_by_object_storage_url.pop(archive.object_storage_url, None)
        conversation_ids = self._resource_conversations.pop(resource_id, set())
        for conversation_id in conversation_ids:
            bound = self._conversation_resources.get(conversation_id)
            if bound is not None:
                bound.discard(resource_id)
                if not bound:
                    self._conversation_resources.pop(conversation_id, None)

    def bind_conversation_resources(
        self,
        conversation_id: str,
        resource_ids: list[str] | set[str],
    ) -> None:
        normalized_cid = (conversation_id or "").strip()
        if not normalized_cid:
            return
        valid_rids = [rid.strip() for rid in resource_ids if isinstance(rid, str) and rid.strip()]
        if not valid_rids:
            return
        conv_set = self._conversation_resources.setdefault(normalized_cid, set())
        for rid in valid_rids:
            conv_set.add(rid)
            self._resource_conversations.setdefault(rid, set()).add(normalized_cid)

    def unbind_conversation(self, conversation_id: str) -> list[str]:
        normalized_cid = (conversation_id or "").strip()
        if not normalized_cid:
            return []
        bound_rids = self._conversation_resources.pop(normalized_cid, None)
        if not bound_rids:
            return []
        unreferenced: list[str] = []
        for rid in sorted(bound_rids):
            conv_ids = self._resource_conversations.get(rid)
            if conv_ids is not None:
                conv_ids.discard(normalized_cid)
                if not conv_ids:
                    self._resource_conversations.pop(rid, None)
                    unreferenced.append(rid)
            else:
                unreferenced.append(rid)
        return unreferenced

    def has_conversation_bindings(self, resource_id: str) -> bool:
        normalized_rid = (resource_id or "").strip()
        if not normalized_rid:
            return False
        return bool(self._resource_conversations.get(normalized_rid))

    def set_object_storage_url_if_empty(self, resource_id: str, object_storage_url: str) -> bool:
        normalized_url = (object_storage_url or "").strip()
        if not normalized_url:
            return False
        existing = self._archive_by_id.get(resource_id)
        if existing is None or (existing.object_storage_url or "").strip():
            return False
        updated = existing.with_object_storage_url(normalized_url)
        self._archive_by_id[resource_id] = updated
        self._resource_id_by_object_storage_url[normalized_url] = resource_id
        return True
