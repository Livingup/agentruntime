# -*- coding: utf-8 -*-
"""Scene 模块依赖装配。

装配链路（自下而上）：

1. :class:`FileProjectManifestRepository` — 读写 ``<workspace>/.spread-ai/project.json``。
2. :class:`FileRecentWorkspacesIndex`     — 读写全局 ``recent-workspaces.json``。
3. :class:`SqliteSceneRepository`         — 读写全局 ``scenes_db_path`` 单一 SQLite 数据库。
4. :class:`SceneService`                  — 编排上述三层仓储。
5. :class:`SceneGatewayImpl`              — 暴露北向 Gateway 契约。
"""
from __future__ import annotations

from agent_runtime.file_io import FileIoService
from agent_runtime.scene.infrastructure.file_project_manifest_repository import (
    FileProjectManifestRepository,
)
from agent_runtime.scene.infrastructure.file_recent_workspaces_index import (
    FileRecentWorkspacesIndex,
)
from agent_runtime.scene.infrastructure.sqlite_scene_repository import (
    SqliteSceneRepository,
)
from agent_runtime.scene.north_gateway.scene_gateway_impl import SceneGatewayImpl
from agent_runtime.scene.scene_service import SceneService
from agent_runtime.sqlite_engine import SqliteEngineService


class SceneFactory:
    """Scene 模块工厂。"""

    @staticmethod
    def create(*, sqlite_engine: SqliteEngineService | None = None,
               file_io_service: FileIoService | None = None) -> SceneGatewayImpl:
        """创建 Scene 北向网关实例。

        工厂不读取配置或创建数据库；仓储在首次真实操作时绑定数据库路径。
        新配置使用新仓储实例，注入的引擎仍由调用方管理。
        """
        from agent_runtime.config import ConfigRegistry

        manifest_repo = FileProjectManifestRepository(file_io_service=file_io_service)
        recent_index = FileRecentWorkspacesIndex(
            index_path_accessor=lambda: ConfigRegistry.instance().scene.recent_workspaces_path,
            file_io_service=file_io_service,
        )
        scene_repo = SqliteSceneRepository(
            db_path_accessor=lambda: ConfigRegistry.instance().scene.scenes_db_path,
            sqlite_engine=sqlite_engine,
        )
        service = SceneService(
            manifest_repo=manifest_repo,
            recent_index=recent_index,
            scene_repo=scene_repo,
        )
        return SceneGatewayImpl(service)
