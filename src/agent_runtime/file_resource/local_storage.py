"""统一文件资源本地存储服务。

该模块负责把统一文件资源内容按业务规则落地到本地文件系统，
具体包括：资源路径规划、哈希分片目录、幂等写入、原子写入保护、读取与删除。
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

from agent_runtime.file_io import CallContext, FileIoClosedError, FileIoService
from agent_runtime.file_resource.models import MIME_TYPE_TO_EXTENSION
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

_CTX = CallContext(caller_id="file_resource")


@dataclass(frozen=True, slots=True)
class LocalStoredResourceContent:
    """本地已存储资源内容结果。"""

    # 资源本地存储绝对路径。
    local_storage_path: str
    created: bool = True


class LocalResourceStorage:
    """统一文件资源本地存储服务。

    该服务负责把统一文件资源的二进制内容按业务规则落地到本地文件系统，
    为资源访问提供本地热缓存读取能力，同时支持离线场景下的资源读取。

    本地存储路径规则：{root}/{category}/{hash[0:2]}/{hash}.{ext}
    - category: 资源类别一级目录（image / pdf）
    - hash[0:2]: 内容哈希前两位做二级分片目录（最多 256 个子目录，防止单目录文件过多）
    - hash.ext: 完整内容哈希作为文件名 + 原始扩展名（便于运维识别）
    """

    def __init__(self, local_storage_root_path: str, *, file_io_service: FileIoService | None = None) -> None:
        self._local_storage_root_path = Path(local_storage_root_path)
        self._file_io = file_io_service  # Borrowed; its owner drains and closes it.

    def build_local_storage_path(
        self,
        resource_category: str,
        resource_content_hash: str,
        resource_mime_type: str,
    ) -> str:
        """根据资源类别、内容哈希和 MIME 类型规划本地存储绝对路径。

        路径结构为 {root}/{category}/{hash前两位}/{hash}.{ext}，
        通过哈希前缀分片避免单目录文件数量过多影响文件系统性能。
        """

        extension = self._resolve_extension(resource_mime_type)
        shard = resource_content_hash[:2]
        local_path = (
            self._local_storage_root_path
            / resource_category
            / shard
            / f"{resource_content_hash}.{extension}"
        )
        return str(local_path)

    def _should_bridge_sync(self) -> bool:
        if self._file_io is None:
            return False
        if self._file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        return bool(self._file_io.has_running_loop)

    def store_resource_content(
        self,
        resource_category: str,
        resource_content_hash: str,
        resource_mime_type: str,
        resource_content: bytes,
    ) -> LocalStoredResourceContent:
        """把资源二进制内容写入本地文件系统。

        写入策略：
        - 幂等性：目标文件已存在时直接跳过（相同内容哈希 = 相同内容）。
        - 原子性：先写入临时文件，写入完成后通过 rename 替换到最终路径，
          防止写入过程中断导致产生损坏文件。
        - 自动建目录：父目录不存在时自动递归创建。
        """
        if self._should_bridge_sync():
            assert self._file_io is not None
            return self._file_io.run_on_loop_sync(
                lambda: self.astore_resource_content(
                    resource_category,
                    resource_content_hash,
                    resource_mime_type,
                    resource_content,
                )
            )

        local_storage_path = self.build_local_storage_path(
            resource_category=resource_category,
            resource_content_hash=resource_content_hash,
            resource_mime_type=resource_mime_type,
        )
        target_path = Path(local_storage_path)

        if target_path.is_file():
            return LocalStoredResourceContent(local_storage_path, created=False)

        target_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = NamedTemporaryFile(dir=target_path.parent, suffix=".tmp", delete=False)
        tmp_path = Path(temporary.name)
        try:
            with temporary:
                temporary.write(resource_content)
            tmp_path.replace(target_path)
        finally:
            tmp_path.unlink(missing_ok=True)
        return LocalStoredResourceContent(local_storage_path)

    async def astore_resource_content(self, category: str, digest: str, mime: str, content: bytes) -> LocalStoredResourceContent:
        if self._file_io is None:
            return await monitored_to_thread(self.store_resource_content, category, digest, mime, content,
                                             caller='file_resource', operation='preview.store', pool=BlockingPool.FILE_RESOURCE)
        path = self.build_local_storage_path(category, digest, mime)
        try:
            stat = await self._file_io.stat(path, ctx=_CTX)
        except FileNotFoundError:
            await self._file_io.atomic_write(path, content, ctx=_CTX)
            return LocalStoredResourceContent(path)
        if not stat.is_file:
            raise IsADirectoryError(path)
        return LocalStoredResourceContent(path, created=False)

    async def aread_resource_content(self, path: str) -> bytes:
        if self._file_io is not None:
            return (await self._file_io.read(path, use_cache=False, ctx=_CTX)).data
        return await monitored_to_thread(self.read_resource_content, path, caller='file_resource',
                                         operation='preview.read', pool=BlockingPool.FILE_RESOURCE)

    async def adelete_resource_content(self, path: str) -> None:
        if self._file_io is not None:
            await self._file_io.atomic_delete(path, ctx=_CTX)
        else:
            await monitored_to_thread(self.delete_resource_content, path, caller='file_resource',
                                      operation='preview.delete', pool=BlockingPool.FILE_RESOURCE)

    async def aread_local_file(self, local_file_path: str | Path) -> bytes:
        """从本地文件系统读取待建档源文件二进制内容。"""
        if self._file_io is not None:
            return (await self._file_io.read(local_file_path, use_cache=False, ctx=_CTX)).data
        return await monitored_to_thread(
            lambda: Path(local_file_path).read_bytes(),
            caller="file_resource",
            operation="ingest.read_local_file",
            pool=BlockingPool.FILE_RESOURCE,
        )

    def read_local_file(self, local_file_path: str | Path) -> bytes:
        """同步读取待建档本地源文件；宿主环境下经 FileIoService 闭环执行。"""
        if self._should_bridge_sync():
            assert self._file_io is not None
            return self._file_io.run_on_loop_sync(lambda: self.aread_local_file(local_file_path))
        return Path(local_file_path).read_bytes()

    def read_resource_content(self, local_storage_path: str) -> bytes:
        """从本地文件系统读取资源二进制内容。

        调用方提供资源档案中记录的本地存储路径，服务直接读取并返回完整二进制内容。
        """
        if self._should_bridge_sync():
            assert self._file_io is not None
            return self._file_io.run_on_loop_sync(lambda: self.aread_resource_content(local_storage_path))

        return Path(local_storage_path).read_bytes()

    def delete_resource_content(self, local_storage_path: str) -> None:
        """删除本地文件系统中的资源内容。

        文件不存在时静默返回，不抛出异常，保证删除操作的幂等性。
        """
        if self._should_bridge_sync():
            assert self._file_io is not None
            self._file_io.run_on_loop_sync(lambda: self.adelete_resource_content(local_storage_path))
            return

        Path(local_storage_path).unlink(missing_ok=True)

    def _resolve_extension(self, resource_mime_type: str) -> str:
        """根据资源 MIME 类型解析本地文件扩展名。

        例如 image/jpeg → jpg，application/pdf → pdf。
        不支持的 MIME 类型抛出 ValueError。
        """

        extension = MIME_TYPE_TO_EXTENSION.get(resource_mime_type)
        if extension is None:
            raise ValueError(f"不支持的资源 MIME 类型扩展名映射: {resource_mime_type}")
        return extension
