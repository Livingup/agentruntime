"""统一文件资源访问业务北向契约。

该模块定义统一文件资源服务"资源访问"业务域对外暴露的结果模型和服务接口。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from agent_runtime.file_resource.models import FileResourceMetadata
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread


@dataclass(frozen=True, slots=True)
class FileResourceAccessResult:
    """统一文件资源访问结果。

    调用方可基于该结果获取本地路径、Base64 内容、对象存储地址和结构化元数据。
    """

    # 统一文件资源唯一标识。
    resource_id: str

    # 资源本地存储路径。
    local_storage_path: str

    # 资源 Base64 内容。
    resource_base64_content: str

    # 资源 MIME 类型。
    resource_mime_type: str

    resource_size_in_bytes: int
    # 资源对象存储访问地址。
    object_storage_url: str

    # 资源元数据（图片宽高或 PDF 页数）。
    resource_metadata: FileResourceMetadata


class FileResourceAccessNorthGateway(Protocol):
    """统一文件资源访问业务北向网关接口。"""

    def get_resources(
        self,
        resource_ids: list[str],
    ) -> list[FileResourceAccessResult | None]:
        """按资源标识批量获取资源访问结果。"""


async def call_file_resource_async(service: Any, operation: str, *args: Any, caller: str, **kwargs: Any) -> Any:
    """Await the native use case. Only a sync-only embedding gets a monitored worker."""
    native = getattr(service, 'a' + operation, None)
    if callable(native):
        return await native(*args, **kwargs)
    method = getattr(service, operation, None)
    if operation == 'get_resource_metadata_batch' and not callable(method):
        # Historical stubs may expose only full-content access.
        return await call_file_resource_async(service, 'get_resources', *args, caller=caller, **kwargs)
    if not callable(method):
        raise AttributeError(f'File resource gateway does not implement {operation}')
    pool = BlockingPool.DB_CORE if operation in ('get_resource_metadata_batch', 'bind_conversation_resources') else BlockingPool.FILE_RESOURCE
    return await monitored_to_thread(method, *args, caller=caller, operation='file_resource.' + operation, pool=pool, **kwargs)
