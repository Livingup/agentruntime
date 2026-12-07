# -*- coding: utf-8 -*-
"""MCP 服务配置 YAML 文件仓储实现。

每个 MCP 服务配置存储为一个独立的 YAML 文件：
  ~/.spread-ai/mcp-servers/{service_id}.yaml
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Callable

import yaml

from agent_runtime.file_io import CallContext, Durability, FileIoClosedError, FileIoService
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition

_CTX = CallContext(caller_id="mcp.yaml_repo")


class YamlMcpServiceRepository:
    """基于 YAML 文件的 MCP 服务配置仓储。

    每个服务配置对应一个 YAML 文件，文件名（不含后缀）即 service_id。
    """

    def __init__(
        self,
        config_dir_accessor: Callable[[], str],
        *,
        file_io_service: FileIoService | None = None,
    ) -> None:
        """初始化仓储。

        Args:
            config_dir_accessor: 配置目录路径访问器，每次调用时实时从配置中心读取。
            file_io_service: 宿主注入的共享文件 I/O 底座。
        """
        self._config_dir_accessor = config_dir_accessor
        self._file_io = file_io_service
        if self._file_io is None:
            self._config_dir.mkdir(parents=True, exist_ok=True)

    @property
    def _config_dir(self) -> Path:
        """实时从配置中心读取 MCP 服务配置目录路径（避免配置数据冗余）。"""
        return Path(self._config_dir_accessor())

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

    async def afind_all(self) -> list[McpServiceDefinition]:
        """异步列出所有服务配置；宿主模式直接 await file_io 零线程中转。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.find_all,
                operation="mcp.yaml_repo.find_all",
                caller="YamlMcpServiceRepository.afind_all",
                pool=BlockingPool.DB_CORE,
            )
        config_dir = self._config_dir
        try:
            st = await file_io.stat(config_dir, ctx=_CTX)
        except FileNotFoundError:
            return []
        if not st.is_dir:
            return []
        entries = []
        async for batch in file_io.iter_dir(
            config_dir,
            max_depth=0,
            predicate=lambda entry: entry.is_file and entry.name.endswith(".yaml"),
            ctx=_CTX,
        ):
            entries.extend(batch)
        entries.sort(key=lambda entry: entry.name)
        if not entries:
            return []

        async def _read_one(entry) -> McpServiceDefinition | None:
            try:
                res = await file_io.read(entry.path, use_cache=False, ctx=_CTX)
            except FileIoClosedError:
                raise
            except Exception:
                return None
            return self._parse_bytes(Path(entry.path).stem, res.data)

        parsed = await asyncio.gather(*(_read_one(entry) for entry in entries))
        return [item for item in parsed if item is not None]

    async def afind_by_id(self, service_id: str) -> McpServiceDefinition | None:
        """异步按 ID 查找服务配置。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.find_by_id,
                service_id,
                operation="mcp.yaml_repo.find_by_id",
                caller="YamlMcpServiceRepository.afind_by_id",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": service_id},
            )
        yaml_file = self._get_file_path(service_id)
        try:
            res = await file_io.read(yaml_file, use_cache=False, ctx=_CTX)
        except FileNotFoundError:
            return None
        except FileIoClosedError:
            raise
        except Exception:
            return None
        return self._parse_bytes(service_id, res.data)

    async def asave(self, definition: McpServiceDefinition) -> None:
        """异步保存服务配置（新增或更新）。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            await monitored_to_thread(
                self.save,
                definition,
                operation="mcp.yaml_repo.save",
                caller="YamlMcpServiceRepository.asave",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": definition.service_id},
            )
            return
        yaml_file = self._get_file_path(definition.service_id)
        payload = yaml.dump(definition.to_dict(), default_flow_style=False, allow_unicode=True).encode("utf-8")
        await file_io.atomic_write(
            yaml_file,
            payload,
            durability=Durability.STRICT_ATOMIC,
            create_parents=True,
            ctx=_CTX,
        )

    async def adelete(self, service_id: str) -> bool:
        """异步删除服务配置文件。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.delete,
                service_id,
                operation="mcp.yaml_repo.delete",
                caller="YamlMcpServiceRepository.adelete",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": service_id},
            )
        yaml_file = self._get_file_path(service_id)
        result = await file_io.atomic_delete(yaml_file, ctx=_CTX)
        return bool(result.deleted)

    async def acontains(self, service_id: str) -> bool:
        """异步判断是否存在指定服务配置。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.contains,
                service_id,
                operation="mcp.yaml_repo.contains",
                caller="YamlMcpServiceRepository.acontains",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": service_id},
            )
        yaml_file = self._get_file_path(service_id)
        try:
            st = await file_io.stat(yaml_file, ctx=_CTX)
        except FileNotFoundError:
            return False
        return bool(st.is_file)

    async def aconfig_dir_mtime(self) -> float:
        """异步获取配置目录的最大修改时间戳。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self.config_dir_mtime,
                operation="mcp.yaml_repo.config_dir_mtime",
                caller="YamlMcpServiceRepository.aconfig_dir_mtime",
                pool=BlockingPool.DB_CORE,
            )
        config_dir = self._config_dir
        try:
            st = await file_io.stat(config_dir, ctx=_CTX)
        except FileNotFoundError:
            return 0.0
        if not st.is_dir:
            return 0.0
        max_mtime = st.mtime_ns / 1_000_000_000.0
        async for batch in file_io.iter_dir(
            config_dir,
            max_depth=0,
            predicate=lambda entry: entry.is_file and entry.name.endswith(".yaml"),
            ctx=_CTX,
        ):
            for entry in batch:
                if entry.mtime_ns is not None:
                    file_mtime = entry.mtime_ns / 1_000_000_000.0
                    if file_mtime > max_mtime:
                        max_mtime = file_mtime
        return max_mtime

    def find_all(self) -> list[McpServiceDefinition]:
        """列出所有服务配置。

        扫描配置目录下所有 .yaml 文件，解析并返回。
        跳过解析失败的文件（记录警告但不中断）。
        """
        config_dir = self._config_dir
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(self.afind_all)

        definitions: list[McpServiceDefinition] = []
        if not config_dir.exists():
            return definitions

        for yaml_file in sorted(config_dir.glob("*.yaml")):
            service_id = yaml_file.stem
            definition = self._load_file(service_id, yaml_file)
            if definition is not None:
                definitions.append(definition)

        return definitions

    def find_by_id(self, service_id: str) -> McpServiceDefinition | None:
        """按 ID 查找服务配置。"""
        yaml_file = self._get_file_path(service_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.afind_by_id(service_id))

        if not yaml_file.exists():
            return None
        return self._load_file(service_id, yaml_file)

    def save(self, definition: McpServiceDefinition) -> None:
        """保存服务配置（新增或更新）。

        将 McpServiceDefinition 序列化为 YAML 并写入文件。
        """
        yaml_file = self._get_file_path(definition.service_id)
        data = definition.to_dict()
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            file_io.run_on_loop_sync(lambda: self.asave(definition))
            return

        yaml_file.parent.mkdir(parents=True, exist_ok=True)
        with open(yaml_file, "w", encoding="utf-8") as f:
            yaml.dump(data, f, default_flow_style=False, allow_unicode=True)

    def delete(self, service_id: str) -> bool:
        """删除服务配置文件。"""
        yaml_file = self._get_file_path(service_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.adelete(service_id))

        if yaml_file.exists():
            yaml_file.unlink()
            return True
        return False

    def contains(self, service_id: str) -> bool:
        """是否存在指定服务配置。"""
        yaml_file = self._get_file_path(service_id)
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(lambda: self.acontains(service_id))

        return yaml_file.exists()

    def config_dir_mtime(self) -> float:
        """获取配置目录的最大修改时间戳。

        返回配置目录自身及其下所有 YAML 文件中最大的 mtime。
        用于跨进程变更检测。
        """
        config_dir = self._config_dir
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(self.aconfig_dir_mtime)

        if not config_dir.exists():
            return 0.0
        max_mtime = config_dir.stat().st_mtime
        for yaml_file in config_dir.glob("*.yaml"):
            file_mtime = yaml_file.stat().st_mtime
            if file_mtime > max_mtime:
                max_mtime = file_mtime
        return max_mtime

    # ── 内部方法 ──

    def _get_file_path(self, service_id: str) -> Path:
        """获取服务配置文件路径。"""
        return self._config_dir / f"{service_id}.yaml"

    def _parse_bytes(
        self, service_id: str, raw: bytes
    ) -> McpServiceDefinition | None:
        try:
            data = yaml.safe_load(raw.decode("utf-8"))
            if not isinstance(data, dict):
                return None
            return McpServiceDefinition.from_dict(service_id, data)
        except Exception:
            return None

    def _load_file(
        self, service_id: str, yaml_file: Path
    ) -> McpServiceDefinition | None:
        """从 YAML 文件加载服务配置。

        解析失败时返回 None。
        """
        try:
            with open(yaml_file, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)
            if not isinstance(data, dict):
                return None
            return McpServiceDefinition.from_dict(service_id, data)
        except Exception:
            return None
