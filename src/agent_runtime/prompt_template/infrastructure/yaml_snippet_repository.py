"""基于 YAML 文件的提示词片段仓储实现。

设计原则：
- 内存中持有完整的聚合根集合（PromptSnippet 实例），作为读操作的主要数据源。
- 所有写操作先更新内存中的聚合根集合，再同步持久化到 YAML 文件。
- 启动时从文件系统加载所有聚合根到内存（冷启动恢复）。
- 读操作前自动检测文件系统变更（目录 mtime），有外部修改时自动 reload，
  解决 CLI 与 REST 跨进程数据不一致问题。

片段以独立 YAML 文件存储，文件名使用 UUID，按 category 子目录组织。
"""
from __future__ import annotations

import asyncio
import logging
import os
import threading
import uuid
from pathlib import Path
from typing import Any, Callable

import yaml

from agent_runtime.file_io import CallContext, Durability, FileIoClosedError, FileIoService
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.prompt_template.prompt_snippet import PromptSnippet

logger = logging.getLogger(__name__)
_CTX = CallContext(caller_id="prompt_template.yaml_repo")


class YamlFileSnippetRepository:
    """基于 YAML 文件持久化的提示词片段仓储。

    内存中维护完整的聚合根集合 + 对应的文件路径映射。
    读操作纯内存无锁读取当前不可变快照，写操作先持久化文件再通过 copy-on-write 替换快照。
    """

    def __init__(
        self,
        snippets_dir_accessor: Callable[[], str],
        *,
        file_io_service: FileIoService | None = None,
    ) -> None:
        self._snippets_dir_accessor = snippets_dir_accessor
        self._file_io = file_io_service
        self._state_lock = threading.Lock()
        # 内存中的聚合根集合：name → (聚合根实例, 持久化文件路径)。
        self._store: dict[str, tuple[PromptSnippet, Path]] = {}
        # 上次加载时文件系统的最大 mtime，用于检测外部修改。
        self._last_disk_mtime: float = 0.0
        self._loaded: bool = False
        if self._file_io is None:
            self._snippets_dir.mkdir(parents=True, exist_ok=True)
            self._load_from_disk()

    @property
    def _snippets_dir(self) -> Path:
        """实时从配置中心读取提示词片段存储根目录路径。"""
        return Path(self._snippets_dir_accessor())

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

    def _ensure_loaded(self) -> None:
        if not self._loaded:
            self._load_from_disk()

    async def _aensure_loaded(self) -> None:
        if not self._loaded:
            await self._aload_from_disk()

    # ── 读操作（内存优先，自动检测外部变更） ──────────────────────

    def find_by_name(self, name: str) -> PromptSnippet | None:
        """根据唯一描述名查找片段。未找到时返回 None。"""
        self._sync_if_changed()
        entry = self._store.get(name)
        return entry[0] if entry is not None else None

    async def afind_by_name(self, name: str) -> PromptSnippet | None:
        """异步根据唯一描述名查找片段。"""
        await self._async_if_changed()
        entry = self._store.get(name)
        return entry[0] if entry is not None else None

    def find_all(self) -> list[PromptSnippet]:
        """返回所有聚合根实例。"""
        self._sync_if_changed()
        store = self._store
        return [snippet for snippet, _ in store.values()]

    async def afind_all(self) -> list[PromptSnippet]:
        """异步返回所有聚合根实例。"""
        await self._async_if_changed()
        store = self._store
        return [snippet for snippet, _ in store.values()]

    def exists(self, name: str) -> bool:
        """判断指定 name 的片段是否存在。"""
        self._sync_if_changed()
        return name in self._store

    async def aexists(self, name: str) -> bool:
        """异步判断指定 name 的片段是否存在。"""
        await self._async_if_changed()
        return name in self._store

    # ── 写操作（先持久化文件，再原子替换内存快照） ──────────────

    def save(self, snippet: PromptSnippet) -> None:
        """保存聚合根。先持久化到 YAML 文件，再通过 copy-on-write 更新内存集合。

        name 已存在时覆写，不存在时新增。
        新增时根据 category 决定存储子目录；覆写时如果 category 变更则迁移文件。
        """
        self._ensure_loaded()
        existing = self._store.get(snippet.name)
        existing_path = existing[1] if existing is not None else None
        target_dir = self._snippets_dir / snippet.category

        if existing_path is None:
            # 新增：存到 category 对应子目录。
            path = target_dir / f"{uuid.uuid4()}.yaml"
        elif existing_path.parent != target_dir:
            # category 变更：删旧文件，在新目录创建。
            self._delete_file(existing_path)
            path = target_dir / existing_path.name
        else:
            # 同目录覆写。
            path = existing_path

        # 持久化到文件。
        self._write_yaml(path, snippet)
        current_mtime = self._get_disk_mtime()
        with self._state_lock:
            updated = dict(self._store)
            updated[snippet.name] = (snippet, path)
            self._store = updated
            self._last_disk_mtime = current_mtime
            self._loaded = True

    async def asave(self, snippet: PromptSnippet) -> None:
        """异步保存聚合根。"""
        if self._ensure_file_io_open() is None:
            await monitored_to_thread(
                self.save,
                snippet,
                operation="prompt_template.yaml_repo.save",
                caller="YamlFileSnippetRepository.asave",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"snippet_name": snippet.name},
            )
            return
        await self._aensure_loaded()
        existing = self._store.get(snippet.name)
        existing_path = existing[1] if existing is not None else None
        target_dir = self._snippets_dir / snippet.category

        if existing_path is None:
            path = target_dir / f"{uuid.uuid4()}.yaml"
        elif existing_path.parent != target_dir:
            await self._adelete_file(existing_path)
            path = target_dir / existing_path.name
        else:
            path = existing_path

        await self._awrite_yaml(path, snippet)
        current_mtime = await self._aget_disk_mtime()
        with self._state_lock:
            updated = dict(self._store)
            updated[snippet.name] = (snippet, path)
            self._store = updated
            self._last_disk_mtime = current_mtime
            self._loaded = True

    def delete(self, name: str) -> bool:
        """删除聚合根。先从内存移除，再删除持久化文件。返回是否实际删除了。"""
        self._ensure_loaded()
        with self._state_lock:
            entry = self._store.get(name)
            if entry is None:
                return False
            updated = dict(self._store)
            _, path = updated.pop(name)
            self._store = updated

        self._delete_file(path)
        current_mtime = self._get_disk_mtime()
        with self._state_lock:
            self._last_disk_mtime = current_mtime
        return True

    async def adelete(self, name: str) -> bool:
        """异步删除聚合根。"""
        if self._ensure_file_io_open() is None:
            return await monitored_to_thread(
                self.delete,
                name,
                operation="prompt_template.yaml_repo.delete",
                caller="YamlFileSnippetRepository.adelete",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"snippet_name": name},
            )
        await self._aensure_loaded()
        with self._state_lock:
            entry = self._store.get(name)
            if entry is None:
                return False
            updated = dict(self._store)
            _, path = updated.pop(name)
            self._store = updated

        await self._adelete_file(path)
        current_mtime = await self._aget_disk_mtime()
        with self._state_lock:
            self._last_disk_mtime = current_mtime
        return True

    def rename(self, old_name: str, new_name: str) -> None:
        """更新内存集合中的 name 映射（文件内容由后续 save 更新）。"""
        self._ensure_loaded()
        with self._state_lock:
            entry = self._store.get(old_name)
            if entry is not None:
                updated = dict(self._store)
                updated.pop(old_name, None)
                updated[new_name] = entry
                self._store = updated

    async def arename(self, old_name: str, new_name: str) -> None:
        """异步更新内存集合中的 name 映射（文件内容由后续 asave 更新）。"""
        await self._aensure_loaded()
        with self._state_lock:
            entry = self._store.get(old_name)
            if entry is not None:
                updated = dict(self._store)
                updated.pop(old_name, None)
                updated[new_name] = entry
                self._store = updated

    # ── 跨进程同步 ──────────────────────────────────────────────

    def reload(self) -> None:
        """重新从文件系统加载所有聚合根到内存。

        用于跨进程一致性场景（如 watchdog 文件监听检测到外部修改时调用）。
        """
        self._load_from_disk()

    async def areload(self) -> None:
        """异步重新从文件系统加载所有聚合根到内存。"""
        await self._aload_from_disk()

    def _sync_if_changed(self) -> None:
        """读操作前自动检测文件系统变更，有外部修改时自动 reload。

        通过比较目录及所有 .yaml 文件的最大 mtime 与上次快照来判断是否有外部写入。
        仅当检测到变更时才执行全量 reload，无变更时开销极小（仅 stat 调用）。
        """
        if not self._loaded:
            self._load_from_disk()
            return
        current_mtime = self._get_disk_mtime()
        if current_mtime > self._last_disk_mtime:
            logger.debug("检测到文件系统变更 (mtime %.3f → %.3f)，重新加载。",
                         self._last_disk_mtime, current_mtime)
            self._load_from_disk()

    async def _async_if_changed(self) -> None:
        """异步检查外部文件系统变更，有变更时异步 reload。"""
        if self._ensure_file_io_open() is None:
            await monitored_to_thread(
                self._sync_if_changed,
                operation="prompt_template.yaml_repo.sync_if_changed",
                caller="YamlFileSnippetRepository._async_if_changed",
                pool=BlockingPool.DB_CORE,
            )
            return
        if not self._loaded:
            await self._aload_from_disk()
            return
        current_mtime = await self._aget_disk_mtime()
        if current_mtime > self._last_disk_mtime:
            logger.debug("检测到文件系统变更 (mtime %.3f → %.3f)，重新加载。",
                         self._last_disk_mtime, current_mtime)
            await self._aload_from_disk()

    async def _aget_disk_mtime(self) -> float:
        """异步获取存储目录中所有 .yaml 文件和目录本身的最大 mtime。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            return await monitored_to_thread(
                self._get_disk_mtime,
                operation="prompt_template.yaml_repo.get_disk_mtime",
                caller="YamlFileSnippetRepository._aget_disk_mtime",
                pool=BlockingPool.DB_CORE,
            )
        snippets_dir = self._snippets_dir
        try:
            st = await file_io.stat(snippets_dir, ctx=_CTX)
        except FileNotFoundError:
            return 0.0
        if not st.is_dir:
            return 0.0
        max_mtime = st.mtime_ns / 1_000_000_000.0
        async for batch in file_io.iter_dir(
            snippets_dir,
            predicate=lambda entry: entry.is_file and entry.name.endswith(".yaml"),
            ctx=_CTX,
        ):
            for entry in batch:
                if entry.mtime_ns is not None:
                    mt = entry.mtime_ns / 1_000_000_000.0
                    if mt > max_mtime:
                        max_mtime = mt
        return max_mtime

    def _get_disk_mtime(self) -> float:
        """获取存储目录中所有 .yaml 文件和目录本身的最大 mtime。"""
        snippets_dir = self._snippets_dir
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            return file_io.run_on_loop_sync(self._aget_disk_mtime)

        if not snippets_dir.exists():
            return 0.0
        max_mtime = os.path.getmtime(snippets_dir)
        for path in snippets_dir.rglob("*.yaml"):
            try:
                mt = os.path.getmtime(path)
                if mt > max_mtime:
                    max_mtime = mt
            except OSError:
                continue
        return max_mtime

    # ── 内部方法 ─────────────────────────────────────────────────

    async def _aload_from_disk(self) -> None:
        """异步从文件系统扫描并加载所有聚合根到内存。"""
        file_io = self._ensure_file_io_open()
        if file_io is None:
            await monitored_to_thread(
                self._load_from_disk,
                operation="prompt_template.yaml_repo.load_from_disk",
                caller="YamlFileSnippetRepository._aload_from_disk",
                pool=BlockingPool.DB_CORE,
            )
            return

        snippets_dir = self._snippets_dir
        try:
            st = await file_io.stat(snippets_dir, ctx=_CTX)
        except FileNotFoundError:
            with self._state_lock:
                self._store = {}
                self._last_disk_mtime = 0.0
                self._loaded = True
            return
        if not st.is_dir:
            with self._state_lock:
                self._store = {}
                self._last_disk_mtime = 0.0
                self._loaded = True
            return

        resolved_root = Path(st.path)
        max_mtime = st.mtime_ns / 1_000_000_000.0
        entries = []
        async for batch in file_io.iter_dir(
            resolved_root,
            predicate=lambda entry: entry.is_file and entry.name.endswith(".yaml"),
            ctx=_CTX,
        ):
            for entry in batch:
                entries.append(entry)
                if entry.mtime_ns is not None:
                    mt = entry.mtime_ns / 1_000_000_000.0
                    if mt > max_mtime:
                        max_mtime = mt

        if not entries:
            with self._state_lock:
                self._store = {}
                self._last_disk_mtime = max_mtime
                self._loaded = True
            logger.info("提示词片段加载完成，内存中共 0 个聚合根。")
            return

        async def _read_one(entry) -> tuple[Path, bytes | None]:
            path = Path(entry.path)
            try:
                res = await file_io.read(path, use_cache=False, ctx=_CTX)
            except FileIoClosedError:
                raise
            except Exception:
                logger.warning("跳过无法读取的片段文件: %s", path, exc_info=True)
                return path, None
            return path, res.data

        loaded_payloads = await asyncio.gather(*(_read_one(entry) for entry in entries))
        new_store: dict[str, tuple[PromptSnippet, Path]] = {}
        for path, raw in loaded_payloads:
            if raw is None:
                continue
            try:
                snippet = self._deserialize_bytes(path, raw, root_dir=resolved_root)
            except Exception:
                logger.warning("跳过无法解析的片段文件: %s", path, exc_info=True)
                continue
            if snippet.name in new_store:
                logger.warning(
                    "name 重复，跳过: '%s' (已注册文件: %s, 冲突文件: %s)",
                    snippet.name,
                    new_store[snippet.name][1],
                    path,
                )
                continue
            new_store[snippet.name] = (snippet, path)

        with self._state_lock:
            self._store = new_store
            self._last_disk_mtime = max_mtime
            self._loaded = True
        logger.info("提示词片段加载完成，内存中共 %d 个聚合根。", len(new_store))

    def _load_from_disk(self) -> None:
        """从文件系统扫描并加载所有聚合根到内存。

        递归遍历存储目录中的 .yaml 文件，反序列化为 PromptSnippet 聚合根，
        以 copy-on-write 方式更新内存集合。name 重复时记录警告并跳过后发现的文件。
        加载完成后更新 mtime 快照。
        """
        snippets_dir = self._snippets_dir
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            file_io.run_on_loop_sync(self._aload_from_disk)
            return

        new_store_sync: dict[str, tuple[PromptSnippet, Path]] = {}
        if snippets_dir.exists():
            for path in snippets_dir.rglob("*.yaml"):
                try:
                    snippet = self._deserialize(path)
                except Exception:
                    logger.warning("跳过无法解析的片段文件: %s", path, exc_info=True)
                    continue

                if snippet.name in new_store_sync:
                    logger.warning(
                        "name 重复，跳过: '%s' (已注册文件: %s, 冲突文件: %s)",
                        snippet.name,
                        new_store_sync[snippet.name][1],
                        path,
                    )
                    continue

                new_store_sync[snippet.name] = (snippet, path)

        max_mtime = self._get_disk_mtime()
        with self._state_lock:
            self._store = new_store_sync
            self._last_disk_mtime = max_mtime
            self._loaded = True
        logger.info("提示词片段加载完成，内存中共 %d 个聚合根。", len(new_store_sync))

    def _deserialize_bytes(
        self,
        path: Path,
        raw: bytes,
        *,
        root_dir: Path | None = None,
    ) -> PromptSnippet:
        data: dict[str, Any] = yaml.safe_load(raw.decode("utf-8")) or {}

        name = data.get("name")
        if not name or not isinstance(name, str):
            raise ValueError(f"缺少有效的 name 字段: {path}")

        base_dir = root_dir if root_dir is not None else self._snippets_dir
        # category 优先从文件内容读取，回退到目录结构推断，最终回退到 "default"。
        category = data.get("category")
        if not category and path.parent != base_dir:
            category = path.parent.relative_to(base_dir).as_posix()

        return PromptSnippet(
            name=name,
            text=data.get("text", ""),
            category=category or "default",
        )

    def _deserialize(self, path: Path) -> PromptSnippet:
        """从 YAML 文件反序列化为聚合根实例。"""
        with open(path, "r", encoding="utf-8") as f:
            data: dict[str, Any] = yaml.safe_load(f) or {}

        name = data.get("name")
        if not name or not isinstance(name, str):
            raise ValueError(f"缺少有效的 name 字段: {path}")

        # category 优先从文件内容读取，回退到目录结构推断，最终回退到 "default"。
        category = data.get("category")
        if not category and path.parent != self._snippets_dir:
            category = path.parent.relative_to(self._snippets_dir).as_posix()

        return PromptSnippet(
            name=name,
            text=data.get("text", ""),
            category=category or "default",
        )

    async def _awrite_yaml(self, path: Path, snippet: PromptSnippet) -> None:
        file_io = self._ensure_file_io_open()
        if file_io is None:
            await monitored_to_thread(
                self._write_yaml,
                path,
                snippet,
                operation="prompt_template.yaml_repo.write_yaml",
                caller="YamlFileSnippetRepository._awrite_yaml",
                pool=BlockingPool.DB_CORE,
            )
            return
        data: dict[str, Any] = {
            "name": snippet.name,
            "text": snippet.text,
            "category": snippet.category,
        }
        payload = yaml.dump(data, allow_unicode=True, default_flow_style=False).encode("utf-8")
        await file_io.atomic_write(
            path,
            payload,
            durability=Durability.STRICT_ATOMIC,
            create_parents=True,
            ctx=_CTX,
        )

    async def _adelete_file(self, path: Path) -> None:
        file_io = self._ensure_file_io_open()
        if file_io is None:
            await monitored_to_thread(
                self._delete_file,
                path,
                operation="prompt_template.yaml_repo.delete_file",
                caller="YamlFileSnippetRepository._adelete_file",
                pool=BlockingPool.DB_CORE,
            )
            return
        await file_io.atomic_delete(path, ctx=_CTX)

    def _write_yaml(self, path: Path, snippet: PromptSnippet) -> None:
        """将聚合根序列化并写入 YAML 文件。"""
        data: dict[str, Any] = {
            "name": snippet.name,
            "text": snippet.text,
            "category": snippet.category,
        }
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            file_io.run_on_loop_sync(lambda: self._awrite_yaml(path, snippet))
            return

        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            yaml.dump(data, f, allow_unicode=True, default_flow_style=False)

    def _delete_file(self, path: Path) -> None:
        if self._should_use_file_io():
            file_io = self._file_io
            assert file_io is not None
            file_io.run_on_loop_sync(lambda: self._adelete_file(path))
            return
        if path.exists():
            path.unlink()
