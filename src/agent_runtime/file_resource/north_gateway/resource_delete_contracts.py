"""统一文件资源删除业务北向契约。

该模块定义统一文件资源服务"资源删除"业务域对外暴露的服务接口。
"""
from __future__ import annotations

from typing import Protocol


class FileResourceDeleteNorthGateway(Protocol):
    """统一文件资源删除业务北向网关接口。

    删除采用物理删除语义：本地内容、对象存储内容、档案记录全部清除。
    资源不存在时静默跳过。
    """

    def delete_resources(self, resource_ids: list[str]) -> None:
        """按资源标识批量删除统一文件资源。"""

    def bind_conversation_resources(
        self,
        conversation_id: str,
        resource_ids: list[str] | set[str],
    ) -> None:
        """建立会话 ID 与资源 ID 的引用关联。"""

    def release_conversation_resources(self, conversation_id: str) -> list[str]:
        """解除指定会话的资源关联，并对引用归零的资源清理 OSS 对象（保留本地预览）。"""

    def release_conversations_resources(self, conversation_ids: list[str] | set[str]) -> list[str]:
        """批量解除多个会话的资源关联，并对引用归零的资源清理 OSS 对象（保留本地预览）。"""

    def release_unreferenced_resource_object_storage(self, resource_id: str) -> bool:
        """若资源未被任何会话关联，清理其 OSS 对象并清空对象存储地址（保留本地缓存与档案）。"""
