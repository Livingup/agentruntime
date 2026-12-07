# -*- coding: utf-8 -*-
"""Agent 定义 YAML 文件仓储实现。

每个 Agent 定义存储为一个独立 YAML 文件：
  ~/.spread-ai/agents/{agent_id}.yaml
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Callable

import yaml

from agent_runtime.agent_definition.agent_definition import AgentDefinition
from agent_runtime.file_io import CallContext, Durability, FileIoClosedError, FileIoService
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

_CTX = CallContext(caller_id="agent_definition.yaml_repo")


class YamlAgentDefinitionRepository:
    """基于 YAML 文件的 Agent 定义仓储。

    文件名主名即 agent_id，文件内容保存 AgentDefinition 的完整静态模板数据。
    仓储不缓存配置目录；每次访问目录都通过 accessor 从 ConfigRegistry 实时读取，支持配置热更新。
    """

    def __init__(
        self,
        definitions_dir_accessor: Callable[[], str],
        *,
        file_io_service: FileIoService | None = None,
    ) -> None:
        """初始化仓储并在 standalone 模式下确保定义目录存在。

        Args:
            definitions_dir_accessor: Agent 定义目录访问器，每次调用时实时读取配置中心数据。
            file_io_service: 宿主注入的共享文件 I/O 底座。
        """
        # Agent 定义目录访问器。仓储不保存配置值副本，避免 ConfigRegistry 热更新后读到旧目录。
        self._definitions_dir_accessor = definitions_dir_accessor
        self._file_io = file_io_service
        if self._file_io is None:
            self._definitions_dir.mkdir(parents=True, exist_ok=True)

    @property
    def _definitions_dir(self) -> Path:
        """实时读取 Agent 定义 YAML 文件目录路径。"""
        return Path(self._definitions_dir_accessor())

    def _should_use_file_io(self) -> bool:
        if self._file_io is None:
            return False
        if self._file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        return bool(self._file_io.has_running_loop)

    def _ensure_file_io_open(self) -> FileIoService | None:
        if self._file_io is None:
            return None
        if self._file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        return self._file_io

    async def afind_all(self) -> list[AgentDefinition]:
        """异步列出所有 Agent 定义；宿主模式直接 await file_io 零线程中转。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.find_all,
                operation="agent_definition.yaml_repo.find_all",
                caller="YamlAgentDefinitionRepository.afind_all",
                pool=BlockingPool.DB_CORE,
            )
        definitions_dir = self._definitions_dir
        try:
            st = await file_io.stat(definitions_dir, ctx=_CTX)
        except FileNotFoundError:
            return []
        if not st.is_dir:
            return []
        entries = []
        async for batch in file_io.iter_dir(
            definitions_dir,
            max_depth=0,
            predicate=lambda entry: entry.is_file and entry.name.endswith(".yaml"),
            ctx=_CTX,
        ):
            entries.extend(batch)
        entries.sort(key=lambda entry: entry.name)
        if not entries:
            return []

        async def _read_one(entry) -> AgentDefinition | None:
            try:
                result = await file_io.read(entry.path, use_cache=False, ctx=_CTX)
            except FileIoClosedError:
                raise
            except Exception:
                return None
            return self._parse_bytes(Path(entry.path).stem, result.data)

        parsed = await asyncio.gather(*(_read_one(entry) for entry in entries))
        return [item for item in parsed if item is not None]

    async def afind_by_id(self, agent_id: str) -> AgentDefinition | None:
        """异步按 agent_id 查找 Agent 定义。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.find_by_id,
                agent_id,
                operation="agent_definition.yaml_repo.find_by_id",
                caller="YamlAgentDefinitionRepository.afind_by_id",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"agent_id": agent_id},
            )
        yaml_file = self._get_file_path(agent_id)
        try:
            result = await file_io.read(yaml_file, use_cache=False, ctx=_CTX)
        except FileNotFoundError:
            return None
        except FileIoClosedError:
            raise
        except Exception:
            return None
        return self._parse_bytes(agent_id, result.data)

    async def asave(self, definition: AgentDefinition) -> None:
        """异步保存 Agent 定义到 YAML 文件。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            await monitored_to_thread(
                self.save,
                definition,
                operation="agent_definition.yaml_repo.save",
                caller="YamlAgentDefinitionRepository.asave",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"agent_id": definition.agent_id},
            )
            return
        yaml_file = self._get_file_path(definition.agent_id)
        payload = yaml.dump(
            definition.to_dict(),
            default_flow_style=False,
            allow_unicode=True,
            sort_keys=False,
        ).encode("utf-8")
        await file_io.atomic_write(
            yaml_file,
            payload,
            durability=Durability.STRICT_ATOMIC,
            create_parents=True,
            ctx=_CTX,
        )

    async def adelete(self, agent_id: str) -> bool:
        """异步删除 Agent 定义文件。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.delete,
                agent_id,
                operation="agent_definition.yaml_repo.delete",
                caller="YamlAgentDefinitionRepository.adelete",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"agent_id": agent_id},
            )
        yaml_file = self._get_file_path(agent_id)
        result = await file_io.atomic_delete(yaml_file, ctx=_CTX)
        return bool(result.deleted)

    async def acontains(self, agent_id: str) -> bool:
        """异步判断 Agent 定义文件是否存在。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.contains,
                agent_id,
                operation="agent_definition.yaml_repo.contains",
                caller="YamlAgentDefinitionRepository.acontains",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"agent_id": agent_id},
            )
        yaml_file = self._get_file_path(agent_id)
        try:
            st = await file_io.stat(yaml_file, ctx=_CTX)
        except FileNotFoundError:
            return False
        return bool(st.is_file)

    def find_all(self) -> list[AgentDefinition]:
        """列出所有 Agent 定义。

        扫描定义目录下所有 .yaml 文件，逐个解析为 AgentDefinition。
        单个文件解析失败时跳过，避免一个损坏定义阻断管理后台查看其它定义。
        """
        definitions_dir = self._definitions_dir
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(self.afind_all)

        definitions: list[AgentDefinition] = []
        if not definitions_dir.exists():
            return definitions

        for yaml_file in sorted(definitions_dir.glob("*.yaml")):
            definition = self._load_file(yaml_file.stem, yaml_file)
            if definition is not None:
                definitions.append(definition)
        return definitions

    def find_by_id(self, agent_id: str) -> AgentDefinition | None:
        """按 agent_id 查找 Agent 定义。"""
        yaml_file = self._get_file_path(agent_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.afind_by_id(agent_id))

        if not yaml_file.exists():
            return None
        return self._load_file(agent_id, yaml_file)

    def save(self, definition: AgentDefinition) -> None:
        """保存 Agent 定义到 YAML 文件。"""
        yaml_file = self._get_file_path(definition.agent_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            file_io.run_on_loop_sync(lambda: self.asave(definition))
            return

        self._definitions_dir.mkdir(parents=True, exist_ok=True)
        with open(yaml_file, "w", encoding="utf-8") as f:
            yaml.dump(
                definition.to_dict(),
                f,
                default_flow_style=False,
                allow_unicode=True,
                sort_keys=False,
            )

    def delete(self, agent_id: str) -> bool:
        """删除 Agent 定义文件。"""
        yaml_file = self._get_file_path(agent_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.adelete(agent_id))

        if yaml_file.exists():
            yaml_file.unlink()
            return True
        return False

    def contains(self, agent_id: str) -> bool:
        """判断 Agent 定义文件是否存在。"""
        yaml_file = self._get_file_path(agent_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.acontains(agent_id))

        return yaml_file.exists()

    def _get_file_path(self, agent_id: str) -> Path:
        """获取 Agent 定义文件路径。"""
        return self._definitions_dir / f"{agent_id}.yaml"

    def _parse_bytes(self, agent_id: str, raw: bytes) -> AgentDefinition | None:
        try:
            data = yaml.safe_load(raw.decode("utf-8"))
            if not isinstance(data, dict):
                return None
            return AgentDefinition.from_dict(agent_id, data)
        except Exception:
            return None

    def _load_file(self, agent_id: str, yaml_file: Path) -> AgentDefinition | None:
        """从 YAML 文件加载 Agent 定义。

        解析失败时返回 None；调用方按场景决定是否把 None 转换为未找到或跳过。
        """
        try:
            with open(yaml_file, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)
            if not isinstance(data, dict):
                return None
            return AgentDefinition.from_dict(agent_id, data)
        except Exception:
            return None
