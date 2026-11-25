# -*- coding: utf-8 -*-
"""Scene 模块领域服务。

本服务编排三个仓储依赖：

- :class:`agent_runtime.scene.project_manifest_repository.ProjectManifestRepository`
  读写 ``<workspace>/.spread-ai/project.json`` — 项目永久身份凭证。
- :class:`agent_runtime.scene.recent_workspaces.RecentWorkspacesIndex`
  读写 ``~/.spread-ai/recent-workspaces.json`` — 最近打开的 workspace 全局索引。
- :class:`agent_runtime.scene.scene_repository.SceneRepository`
  读写全局统一 SQLite 数据库（``SceneConfig.scenes_db_path``）— 场景详情数据。

设计原则：
- 服务对外接口仍以 ``workspace_path`` 为入参来读取 manifest、定位当前项目身份；
  不再支持"按 project_id 查项目"。
- 仓储层不再接收 ``workspace_path``；场景访问统一走全局 SQLite 库，服务使用 manifest
  中的 ``project_id`` 与 scene 记录实体上的 ``project_id`` 交叉校验，严格隔离跨 workspace
  访问。
- 项目身份随 workspace 目录走；recent-workspaces 是纯展示辅助索引，丢失不影响业务。
- 创建/更新场景时校验 ``manifest.project_id == scene.project_id``，避免跨项目误操作。
"""
from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from functools import partial
from typing import Any

from agent_runtime.scene.project import Project
from agent_runtime.scene.project_manifest_repository import ProjectManifestRepository
from agent_runtime.scene.recent_workspaces import (
    RecentWorkspaceEntry,
    RecentWorkspacesIndex,
)
from agent_runtime.scene.scene import (
    SCENE_STATUS_ACTIVE,
    SCENE_STATUSES,
    Scene,
)
from agent_runtime.scene.scene_repository import SceneRepository

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    """返回带 UTC 时区的当前时间。"""
    return datetime.now(timezone.utc)


def _new_id(prefix: str) -> str:
    """生成业务前缀 + UUID 的稳定 ID。"""
    return f"{prefix}-{uuid.uuid4().hex[:24]}"


def _derive_project_name_from_path(workspace_path: str) -> str:
    """从 workspace 绝对路径提取目录 basename 作为默认项目名。"""
    normalized = workspace_path.replace("\\", "/").rstrip("/")
    if not normalized:
        return "project"
    parts = normalized.split("/")
    name = parts[-1] if parts else ""
    return name or "project"


def _is_absolute_path(path: str) -> bool:
    """判断给定字符串是否为绝对路径（兼容 Windows 与 POSIX）。"""
    if not path:
        return False
    if path.startswith("/"):
        return True
    if path.startswith("\\\\") or path.startswith("//"):
        return True
    if len(path) >= 3 and path[1] == ":" and path[2] in ("\\", "/"):
        return True
    return False


def _require_absolute_workspace(workspace_path: str) -> None:
    """校验 workspace_path 必须是非空的绝对路径。"""
    if not isinstance(workspace_path, str) or not workspace_path.strip():
        raise ValueError("workspace_path 不能为空。")
    if not _is_absolute_path(workspace_path):
        raise ValueError(f"workspace_path 必须是绝对路径: {workspace_path}")


def _project_open_name(workspace_path: str, name: str | None) -> str:
    _require_absolute_workspace(workspace_path)
    return name or _derive_project_name_from_path(workspace_path)


def _change_existing(workspace_path: str, change: Callable[[Project], Project]) -> Callable[[Project | None], Project]:
    _require_absolute_workspace(workspace_path)

    def apply(existing: Project | None) -> Project:
        if existing is None:
            raise KeyError(f'项目 manifest 不存在: {workspace_path}')
        return change(existing)

    return apply


def _require_project(workspace_path: str, project: Project | None) -> Project:
    if project is None:
        raise KeyError(f"项目 manifest 不存在: {workspace_path}")
    return project


def _recent_entry(workspace_path: str, project: Project) -> RecentWorkspaceEntry:
    return RecentWorkspaceEntry(workspace_path=workspace_path, project_id=project.project_id,
                                project_name=project.name, last_opened_at=project.last_opened_at)


def _new_scene(*, project_id: str, name: str, bound_agent_definition_id: str,
               description: str = '', metadata: dict[str, Any] | None = None) -> Scene:
    return Scene(scene_id=_new_id('scene'), project_id=project_id, name=name,
                 description=description, status=SCENE_STATUS_ACTIVE,
                 bound_agent_definition_id=bound_agent_definition_id, metadata=dict(metadata or {}))


def _require_scene(project: Project, scene_id: str, scene: Scene | None) -> Scene:
    if scene is None:
        raise KeyError(f"场景不存在: {scene_id}")
    if scene.project_id != project.project_id:
        raise KeyError(f"场景与 workspace 不匹配: scene_id={scene_id} scene.project_id={scene.project_id} "
                       f"workspace_project_id={project.project_id}")
    return scene


def _update(scene: Scene, *, name: str | None, description: str | None,
            status: str | None, metadata: dict[str, Any] | None) -> Scene:
    if status is not None:
        if status not in SCENE_STATUSES:
            raise ValueError(f"未知 scene 状态: {status}")
        if status != scene.status:
            if status != 'archived':
                raise ValueError('已归档 Scene 不允许恢复为 active。')
            scene = scene.archive()
    return scene.update_metadata(name=name, description=description, metadata=metadata)


class SceneService:
    """Scene 模块领域服务（无状态）。

    职责：
    1. 协调三层仓储完成 Project（manifest）、最近工作区索引、Scene 数据库的 CRUD。
    2. 创建项目/场景时生成业务前缀稳定 ID（``proj-...`` / ``scene-...``）。
    3. 打开项目、活跃场景时刷新时间戳，并把变更同步到 recent-workspaces 索引。
    4. 跨聚合一致性校验：场景的 project_id 必须与 manifest 一致。

    对外只通过领域接口与实体交互，不依赖具体存储实现。
    """

    def __init__(
        self,
        manifest_repo: ProjectManifestRepository,
        recent_index: RecentWorkspacesIndex,
        scene_repo: SceneRepository,
    ) -> None:
        self._manifest_repo = manifest_repo
        self._recent_index = recent_index
        self._scene_repo = scene_repo

    # ── Project 用例（按 workspace_path 路由）────────────────────────

    def open_or_create_project(
        self,
        workspace_path: str,
        *,
        name: str | None = None,
    ) -> Project:
        """打开或创建项目（幂等）。

        - 清单已有 project_id 时沿用；没有清单、内容为空或缺少 ID 时按首次打开补齐。
        - 保留已有项目资料，在同一清单的写保护内更新身份与打开时间。
        - 无论哪条路径都会确保全局 scene 数据库已初始化、recent-workspaces 索引已更新。
        """
        project = self._manifest_repo.open_or_create(
            workspace_path, default_name=_project_open_name(workspace_path, name), new_id=partial(_new_id, 'proj'),
        )
        self._scene_repo.ensure_initialized()
        self._recent_index.put(_recent_entry(workspace_path, project))
        return project

    async def aopen_or_create_project(self, workspace_path: str, *, name: str | None = None) -> Project:
        project = await self._manifest_repo.aopen_or_create(
            workspace_path, default_name=_project_open_name(workspace_path, name), new_id=partial(_new_id, 'proj'),
        )
        await self._scene_repo.aensure_initialized()
        await self._recent_index.aput(_recent_entry(workspace_path, project))
        return project

    def get_project_by_workspace_path(self, workspace_path: str) -> Project:
        """读取指定 workspace 的项目 manifest；不存在抛 KeyError。"""
        _require_absolute_workspace(workspace_path)
        return _require_project(workspace_path, self._manifest_repo.read(workspace_path))

    async def aget_project_by_workspace_path(self, workspace_path: str) -> Project:
        _require_absolute_workspace(workspace_path)
        return _require_project(workspace_path, await self._manifest_repo.aread(workspace_path))

    async def alist_recent_workspaces(self) -> list[RecentWorkspaceEntry]:
        return await self._recent_index.alist()

    def list_recent_workspaces(self) -> list[RecentWorkspaceEntry]:
        """列出最近打开过的 workspace（按最近使用倒序）。"""
        return self._recent_index.list()

    def _change_project(self, workspace_path: str, change: Callable[[Project], Project]) -> Project:
        return self._manifest_repo.mutate(workspace_path, _change_existing(workspace_path, change))

    async def _achange_project(self, workspace_path: str, change: Callable[[Project], Project]) -> Project:
        return await self._manifest_repo.amutate(workspace_path, _change_existing(workspace_path, change))

    async def atouch_project_opened(self, workspace_path: str) -> Project:
        project = await self._achange_project(workspace_path, Project.touch_opened)
        await self._recent_index.aput(_recent_entry(workspace_path, project))
        return project

    async def arename_project(self, workspace_path: str, new_name: str) -> Project:
        project = await self._achange_project(workspace_path, lambda current: current.rename(new_name))
        await self._recent_index.aput(_recent_entry(workspace_path, project))
        return project

    async def aupdate_project_metadata(self, workspace_path: str, metadata: dict[str, Any]) -> Project:
        return await self._achange_project(workspace_path, lambda current: current.with_metadata(metadata))

    async def aforget_workspace(self, workspace_path: str) -> bool:
        return await self._recent_index.aremove(workspace_path)

    def touch_project_opened(self, workspace_path: str) -> Project:
        """刷新项目 last_opened_at；同步到 manifest 与 recent 索引。"""
        project = self._change_project(workspace_path, Project.touch_opened)
        self._recent_index.put(_recent_entry(workspace_path, project))
        return project

    def rename_project(self, workspace_path: str, new_name: str) -> Project:
        """重命名项目。"""
        project = self._change_project(workspace_path, lambda current: current.rename(new_name))
        self._recent_index.put(_recent_entry(workspace_path, project))
        return project

    def update_project_metadata(
        self,
        workspace_path: str,
        metadata: dict[str, Any],
    ) -> Project:
        """全量替换项目 metadata。"""
        return self._change_project(workspace_path, lambda current: current.with_metadata(metadata))

    def forget_workspace(self, workspace_path: str) -> bool:
        """从 recent 索引中移除该 workspace（不删除 manifest 与全局 scene 数据库里的场景）。

        前端"从最近列表中移除"按钮可调本方法；项目本身的数据（manifest 与 scene）仍然保留。
        """
        return self._recent_index.remove(workspace_path)

    # ── Scene 用例（按 workspace_path 读 manifest，跨项目隔离校验）──────────────────────────

    def create_scene(
        self,
        workspace_path: str,
        *,
        project_id: str,
        name: str,
        bound_agent_definition_id: str,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> Scene:
        """在指定 workspace 下创建场景。

        ``bound_agent_definition_id`` 永久绑定主 Agent 定义，创建后不可修改。
        LLM 策略不与 scene 绑定，由 attach 编排层在创建首个 instance 时决定。

        Raises:
            KeyError: 项目 manifest 不存在或与传入 ``project_id`` 不一致。
            ValueError: 必填字段为空。
        """
        self._require_project_match(workspace_path, project_id)
        scene = _new_scene(project_id=project_id, name=name, description=description,
                           bound_agent_definition_id=bound_agent_definition_id, metadata=metadata)
        created = self._scene_repo.create_scene(scene)
        # 创建场景视为项目活跃事件，刷新项目 last_opened_at。
        self.touch_project_opened(workspace_path)
        return created

    def get_scene(self, workspace_path: str, scene_id: str) -> Scene:
        """按 scene_id 获取场景。

        全局 scene 数据库下需验证 scene.project_id 与该 workspace 的 manifest.project_id 一致，
        避免跨项目访问。场景不存在或不属于该 workspace 都报 KeyError。
        """
        project = self.get_project_by_workspace_path(workspace_path)
        return _require_scene(project, scene_id, self._scene_repo.get_scene(scene_id))

    async def acreate_scene(self, workspace_path: str, *, project_id: str, name: str,
                            bound_agent_definition_id: str, description: str = '',
                            metadata: dict[str, Any] | None = None) -> Scene:
        await self._arequire_project_match(workspace_path, project_id)
        created = await self._scene_repo.acreate_scene(_new_scene(
            project_id=project_id, name=name, bound_agent_definition_id=bound_agent_definition_id,
            description=description, metadata=metadata,
        ))
        await self.atouch_project_opened(workspace_path)
        return created

    async def aget_scene(self, workspace_path: str, scene_id: str) -> Scene:
        project = await self.aget_project_by_workspace_path(workspace_path)
        return _require_scene(project, scene_id, await self._scene_repo.aget_scene(scene_id))

    async def alist_scenes_by_project(self, workspace_path: str, project_id: str) -> list[Scene]:
        await self._arequire_project_match(workspace_path, project_id)
        return await self._scene_repo.alist_scenes_by_project(project_id)

    def list_scenes_by_project(
        self,
        workspace_path: str,
        project_id: str,
    ) -> list[Scene]:
        """列出指定 workspace 下属于该项目的全部场景。

        会校验 manifest.project_id 与传入参数一致；不一致抛 KeyError 防止误读。
        """
        self._require_project_match(workspace_path, project_id)
        return self._scene_repo.list_scenes_by_project(project_id)

    def touch_scene_active(self, workspace_path: str, scene_id: str) -> Scene:
        """更新场景 last_active_at 时间戳。"""
        return self._change(workspace_path, scene_id, Scene.touch_active)

    def update_scene(
        self,
        workspace_path: str,
        scene_id: str,
        *,
        name: str | None = None,
        description: str | None = None,
        status: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Scene:
        """更新场景的可变字段。

        ``bound_agent_definition_id`` 永久绑定不可变；如需更换 Agent 请新建 scene。
        ``bound_root_conversation_id`` 是历史兼容字段，不在普通更新接口中修改。
        ``status`` 只允许 active -> archived 单向归档；archived 是业务删除终态，不允许恢复 active。
        """
        return self._change(workspace_path, scene_id, partial(_update, name=name, description=description,
                                                             status=status, metadata=metadata))

    def set_bound_root_conversation_id(
        self,
        workspace_path: str,
        scene_id: str,
        conversation_id: str,
    ) -> Scene:
        """回填旧版 scene 级 conversation_id 兼容字段。

        当前业务要求每个 task 独立创建 conversation_id，并在 end_task 后从 root agent instance 清空。
        该方法仅保留给历史数据或兼容流程使用；同一 scene 不能重复绑定到不同 conversation_id。

        Raises:
            KeyError: scene 不存在。
            ValueError: conversation_id 与既有 bound_root_conversation_id 冲突。
        """
        return self._change(workspace_path, scene_id, lambda s: s.with_bound_root_conversation_id(conversation_id))

    def delete_scene(self, workspace_path: str, scene_id: str) -> bool:
        """归档场景。DELETE API 保持兼容，但业务语义不再硬删除 scene 行。"""
        project = self.get_project_by_workspace_path(workspace_path)
        return self._scene_repo.mutate_scene(scene_id, lambda s: _require_scene(project, scene_id, s).archive()) is not None

    async def adelete_scene(self, workspace_path: str, scene_id: str) -> bool:
        project = await self.aget_project_by_workspace_path(workspace_path)
        scene = await self._scene_repo.amutate_scene(scene_id, lambda s: _require_scene(project, scene_id, s).archive())
        return scene is not None

    async def atouch_scene_active(self, workspace_path: str, scene_id: str) -> Scene:
        return await self._achange(workspace_path, scene_id, Scene.touch_active)

    async def aupdate_scene(self, workspace_path: str, scene_id: str, *, name: str | None = None,
                            description: str | None = None, status: str | None = None,
                            metadata: dict[str, Any] | None = None) -> Scene:
        return await self._achange(workspace_path, scene_id, partial(_update, name=name, description=description,
                                                                     status=status, metadata=metadata))

    async def aset_bound_root_conversation_id(self, workspace_path: str, scene_id: str, conversation_id: str) -> Scene:
        return await self._achange(workspace_path, scene_id, lambda s: s.with_bound_root_conversation_id(conversation_id))

    def _change(self, workspace_path: str, scene_id: str, fn: Callable[[Scene], Scene]) -> Scene:
        project = self.get_project_by_workspace_path(workspace_path)
        scene = self._scene_repo.mutate_scene(scene_id, lambda s: fn(_require_scene(project, scene_id, s)))
        return _require_scene(project, scene_id, scene)

    async def _achange(self, workspace_path: str, scene_id: str, fn: Callable[[Scene], Scene]) -> Scene:
        project = await self.aget_project_by_workspace_path(workspace_path)
        scene = await self._scene_repo.amutate_scene(scene_id, lambda s: fn(_require_scene(project, scene_id, s)))
        return _require_scene(project, scene_id, scene)

    # ── 内部辅助 ────────────────────────────────────────────────────

    def _require_project_match(self, workspace_path: str, project_id: str) -> Project:
        """校验 workspace_path 下的 manifest.project_id 与传入一致；不一致抛 KeyError。"""
        return self._match(workspace_path, project_id, self.get_project_by_workspace_path(workspace_path))

    async def _arequire_project_match(self, workspace_path: str, project_id: str) -> Project:
        return self._match(workspace_path, project_id, await self.aget_project_by_workspace_path(workspace_path))

    @staticmethod
    def _match(workspace_path: str, project_id: str, project: Project) -> Project:
        if project.project_id != project_id:
            raise KeyError(
                f"workspace 与项目不匹配: workspace={workspace_path} "
                f"manifest.project_id={project.project_id} expected={project_id}"
            )
        return project
