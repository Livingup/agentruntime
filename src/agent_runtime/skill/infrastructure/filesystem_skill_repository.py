# -*- coding: utf-8 -*-
"""Skill 仓储文件系统实现。

扫描指定目录下的子目录，解析每个子目录中 SKILL.md 的 YAML frontmatter，
构建 SkillDefinition 实体列表并缓存。
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass
from functools import partial
from itertools import islice
from pathlib import Path
from threading import RLock
from typing import TypeVar

import yaml
from watchdog.events import (
    EVENT_TYPE_CREATED,
    EVENT_TYPE_DELETED,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    FileSystemEvent,
    FileSystemEventHandler,
)
from watchdog.observers import Observer

from agent_runtime.file_io import CallContext, DirEntryInfo, FileIoService, NotRegularFileError, PathPolicyViolationError
from agent_runtime.skill.skill_definition import SkillDefinition

logger = logging.getLogger(__name__)

# SKILL.md 文件名（大小写敏感）。
_SKILL_MD = "SKILL.md"
_INDEX_IO = CallContext('skill_index')
_INDEX_BATCH_SIZE = 16  # Do not fill the shared FileIo admission queues with a large catalog.
_Entry = tuple[str, bool, int | None, int | None]
_T = TypeVar('_T')
_R = TypeVar('_R')


async def _scan_in_order(work: Callable[[_T], Awaitable[_R]], items: Iterable[_T]) -> AsyncIterator[_R]:
    it = iter(items)
    while batch := tuple(islice(it, _INDEX_BATCH_SIZE)):
        results = await asyncio.gather(*(work(item) for item in batch), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
            yield result


@dataclass(frozen=True, slots=True)
class _SkillDirectorySnapshot:
    """Skill 仓库目录的轻量快照。

    只记录目录结构和 SKILL.md 的 stat 信息，避免无变化时读取 Markdown 正文。
    """

    skills_dir: str
    root_state: str
    entries: tuple[_Entry, ...]


class _SkillDirectoryEventHandler(FileSystemEventHandler):
    """Forward mutating filesystem events under the skills root to generation invalidation."""

    _MUTATING_EVENT_TYPES = frozenset({
        EVENT_TYPE_CREATED,
        EVENT_TYPE_DELETED,
        EVENT_TYPE_MODIFIED,
        EVENT_TYPE_MOVED,
    })

    def __init__(self, on_change: Callable[[], None], *, root_path: Path) -> None:
        super().__init__()
        self._on_change = on_change
        self._root_path = root_path

    def _is_relevant(self, event: FileSystemEvent) -> bool:
        event_type = getattr(event, "event_type", None)
        if event_type not in self._MUTATING_EVENT_TYPES:
            return False
        paths = [
            Path(str(raw))
            for raw in (getattr(event, "src_path", ""), getattr(event, "dest_path", ""))
            if raw
        ]
        if event.is_directory:
            if event_type == EVENT_TYPE_MODIFIED:
                return False
            return any(path.name and not path.name.startswith(".") for path in paths) if paths else True
        for path in paths:
            if path.name.startswith("."):
                continue
            # Direct child removal on Windows may lack is_directory=True; SKILL.md anywhere matches too.
            if path.name == _SKILL_MD or path.parent == self._root_path:
                return True
        return False

    def on_any_event(self, event: FileSystemEvent) -> None:  # type: ignore[override]
        if self._is_relevant(event):
            self._on_change()


class _SkillDirectoryWatcher:
    """Manage a daemon watchdog Observer for the active skills root without doing I/O on callbacks."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._generation = 0
        self._closed = False
        self._observer: Observer | None = None
        self._watched_root: str | None = None

    @property
    def generation(self) -> int:
        with self._lock:
            return self._generation

    def mark_dirty(self) -> None:
        with self._lock:
            self._generation += 1

    @staticmethod
    def _resolve_root(skills_dir: Path) -> str:
        expanded = skills_dir.expanduser()
        try:
            return str(expanded.resolve())
        except OSError:
            return str(expanded)

    def is_watching(self, skills_dir: Path) -> bool:
        target = self._resolve_root(skills_dir)
        with self._lock:
            return (
                not self._closed
                and self._watched_root == target
                and self._observer is not None
                and self._observer.is_alive()
            )

    def ensure_watching(self, skills_dir: Path) -> bool:
        target = self._resolve_root(skills_dir)
        old_observer: Observer | None = None
        with self._lock:
            if self._closed:
                return False
            if (
                self._watched_root == target
                and self._observer is not None
                and self._observer.is_alive()
            ):
                return True
            old_observer = self._observer
            self._observer = None
            self._watched_root = None

        if old_observer is not None:
            self._stop_observer(old_observer)

        root_path = Path(target)
        if not root_path.is_dir():
            return False

        observer = Observer()
        observer.daemon = True
        try:
            observer.schedule(
                _SkillDirectoryEventHandler(self.mark_dirty, root_path=root_path),
                path=target,
                recursive=True,
            )
            observer.start()
        except Exception:
            logger.warning("启动 Skill 目录 watchdog 监听失败，回退周期检查: %s", target, exc_info=True)
            self._stop_observer(observer)
            return False

        with self._lock:
            if self._closed:
                # Repository closed concurrently while starting observer.
                self._stop_observer(observer)
                return False
            self._observer = observer
            self._watched_root = target
            self._generation += 1
        return True

    def close(self) -> None:
        with self._lock:
            self._closed = True
            observer = self._observer
            self._observer = None
            self._watched_root = None
        if observer is not None:
            self._stop_observer(observer)

    @staticmethod
    def _stop_observer(observer: Observer) -> None:
        try:
            observer.stop()
        except Exception:
            pass
        try:
            observer.join(timeout=2.0)
        except Exception:
            pass


class FilesystemSkillRepository:
    """基于文件系统的 Skill 仓储实现。

    启动时扫描 skills_dir 下的一级子目录，解析 SKILL.md frontmatter。
    读取时先执行低成本目录快照检查；仅当目录结构或 SKILL.md stat 变化时才重新扫描正文。
    """

    def __init__(
        self,
        skills_dir_accessor: Callable[[], str],
        *,
        auto_refresh_enabled_accessor: Callable[[], bool] | None = None,
        snapshot_check_interval_seconds_accessor: Callable[[], float] | None = None,
        file_io_service: FileIoService | None = None,
    ) -> None:
        self._file_io = file_io_service
        self._refresh_lock = asyncio.Lock()
        self._active_refresh: asyncio.Event | None = None
        self._revision = 0
        self._skills_dir_accessor = skills_dir_accessor
        self._auto_refresh_enabled_accessor = auto_refresh_enabled_accessor
        self._snapshot_check_interval_seconds_accessor = snapshot_check_interval_seconds_accessor
        self._skills: list[SkillDefinition] = []
        self._skills_by_id: dict[str, SkillDefinition] = {}
        self._snapshot: _SkillDirectorySnapshot | None = None
        self._last_snapshot_checked_at = 0.0
        self._observed_generation = -1
        self._watcher = _SkillDirectoryWatcher()
        self._lock = RLock()
        if file_io_service is None:
            self.scan()

    def _standalone(self) -> None:
        if self._file_io is not None:
            raise RuntimeError('Hosted Skill catalog access requires the async API.')

    async def alist_all(self) -> list[SkillDefinition]:
        await self._refresh_hosted(force=False)
        return list(self._skills)

    async def aget_by_id(self, skill_id: str) -> SkillDefinition:
        await self._refresh_hosted(force=False)
        published = self._active_refresh
        if published is not None and skill_id not in self._skills_by_id:
            # A forced refresh may already be discovering this ID in the same root.
            await published.wait()
        try:
            return self._skills_by_id[skill_id]
        except KeyError as exc:
            raise KeyError(f"Skill '{skill_id}' 不存在") from exc

    async def ascan(self) -> None:
        await self._refresh_hosted(force=True)

    def close(self) -> None:
        """Stop filesystem watcher resources safely and idempotently."""
        self._watcher.close()

    def _hosted_snapshot_is_fresh(self) -> bool:
        if self._snapshot is None:
            return False
        if not self._auto_refresh_enabled():
            return True
        interval = self._snapshot_check_interval_seconds()
        if interval <= 0.0:
            return False
        root = self._skills_dir
        generation = self._watcher.generation
        if self._watcher.is_watching(root):
            return generation == self._observed_generation
        return time.monotonic() - self._last_snapshot_checked_at < interval

    async def _refresh_hosted(self, *, force: bool) -> None:
        files = self._file_io
        if files is None:
            raise RuntimeError('Skill catalog has no injected file service.')
        if not force and self._hosted_snapshot_is_fresh():
            return
        revision = self._revision
        async with self._refresh_lock:
            if not force and (revision != self._revision or self._hosted_snapshot_is_fresh()):
                return
            published = self._active_refresh = asyncio.Event()
            try:
                root_str = self._skills_dir_accessor()
                if self._auto_refresh_enabled() and self._snapshot_check_interval_seconds() > 0.0:
                    await asyncio.to_thread(self._watcher.ensure_watching, Path(root_str).expanduser())
                scan_generation = self._watcher.generation
                snapshot = await self._catalog_snapshot(files, root_str)
                if force or snapshot != self._snapshot:
                    found: dict[str, SkillDefinition] = {}
                    entries = (Path(directory) for directory, exists, _, _ in snapshot.entries if exists)
                    async for skill in _scan_in_order(partial(_read_index_entry, files), entries):
                        if skill is not None:
                            _add_distinct(found, skill)
                    self._skills, self._skills_by_id = list(found.values()), found
                    self._snapshot = snapshot
                self._observed_generation = scan_generation
                self._last_snapshot_checked_at = time.monotonic()
                self._revision += 1
            finally:
                self._active_refresh = None
                published.set()

    @staticmethod
    async def _catalog_snapshot(files: FileIoService, root: str) -> _SkillDirectorySnapshot:
        try:
            base = await files.stat(root, ctx=_INDEX_IO)
        except FileNotFoundError:
            return _SkillDirectorySnapshot(root, 'missing', ())
        except OSError:
            return _SkillDirectorySnapshot(root, 'unreadable', ())
        if not base.is_dir:
            return _SkillDirectorySnapshot(base.path, 'not_dir', ())
        children = [
            item async for batch in files.iter_dir(base.path, max_depth=0, ctx=_INDEX_IO)
            for item in batch if item.is_dir or item.is_symlink
        ]
        candidates = [candidate async for candidate in _scan_in_order(partial(_probe_index_entry, files), children)
                      if candidate is not None]
        return _SkillDirectorySnapshot(base.path, 'directory', tuple(row for _, row in sorted(candidates)))

    @property
    def _skills_dir(self) -> Path:
        """实时从配置中心读取 Skill 仓库根目录路径（避免配置数据冗余）。"""
        return Path(self._skills_dir_accessor()).expanduser()

    def list_all(self) -> list[SkillDefinition]:
        """列出所有已发现的 Skill；返回前自动检查仓库元数据是否需要刷新。"""
        self._standalone()
        self._ensure_fresh()
        with self._lock:
            return list(self._skills)

    def get_by_id(self, skill_id: str) -> SkillDefinition:
        """根据 skill_id 获取 Skill；返回前自动检查仓库元数据是否需要刷新。"""
        self._standalone()
        self._ensure_fresh()
        with self._lock:
            try:
                return self._skills_by_id[skill_id]
            except KeyError as exc:
                raise KeyError(f"Skill '{skill_id}' 不存在") from exc

    def scan(self) -> None:
        """强制重新扫描 Skill 仓库目录，刷新内部缓存。

        扫描逻辑：
        1. 遍历 skills_dir 下的一级子目录
        2. 检查子目录中是否存在 SKILL.md
        3. 解析 SKILL.md 的 YAML frontmatter
        4. 构建 SkillDefinition 并校验
        5. 校验失败的 Skill 跳过并记录警告
        6. 若多个目录声明同一 frontmatter name/skill_id，保留排序最靠前目录并跳过后续重复项
        """
        self._standalone()
        skills_dir = self._skills_dir
        if self._auto_refresh_enabled() and self._snapshot_check_interval_seconds() > 0.0:
            self._watcher.ensure_watching(skills_dir)
        scan_generation = self._watcher.generation
        snapshot = self._build_snapshot(skills_dir)
        with self._lock:
            self._replace_cache_from_scan(skills_dir, snapshot)
            self._observed_generation = scan_generation

    def _ensure_fresh(self) -> None:
        """在读路径上优先依托 watchdog 事件代数判定新鲜度，必要时刷新 Skill 元数据缓存。"""
        if not self._auto_refresh_enabled():
            return

        skills_dir = self._skills_dir
        interval = self._snapshot_check_interval_seconds()
        now = time.monotonic()
        with self._lock:
            if self._snapshot is not None and interval > 0.0:
                if self._watcher.is_watching(skills_dir):
                    if self._watcher.generation == self._observed_generation:
                        return
                elif now - self._last_snapshot_checked_at < interval:
                    return

        if interval > 0.0:
            self._watcher.ensure_watching(skills_dir)
        scan_generation = self._watcher.generation
        snapshot = self._build_snapshot(skills_dir)
        with self._lock:
            self._observed_generation = scan_generation
            if self._snapshot is not None and snapshot == self._snapshot:
                self._last_snapshot_checked_at = time.monotonic()
                return
            self._replace_cache_from_scan(skills_dir, snapshot)

    def _auto_refresh_enabled(self) -> bool:
        if self._auto_refresh_enabled_accessor is None:
            return True
        try:
            return bool(self._auto_refresh_enabled_accessor())
        except Exception:
            logger.warning("读取 Skill 自动刷新配置失败，默认启用自动刷新。", exc_info=True)
            return True

    def _snapshot_check_interval_seconds(self) -> float:
        if self._snapshot_check_interval_seconds_accessor is None:
            return 1.0
        try:
            return max(0.0, float(self._snapshot_check_interval_seconds_accessor()))
        except Exception:
            logger.warning("读取 Skill 快照检查间隔配置失败，默认使用 1 秒。", exc_info=True)
            return 1.0

    def _build_snapshot(
        self, skills_dir: Path, check_child: Callable[[Path], Path] | None = None,
    ) -> _SkillDirectorySnapshot:
        resolved_dir = str(skills_dir.resolve())
        if not skills_dir.exists():
            return _SkillDirectorySnapshot(resolved_dir, "missing", tuple())
        if not skills_dir.is_dir():
            return _SkillDirectorySnapshot(resolved_dir, "not_dir", tuple())

        entries: list[tuple[str, bool, int | None, int | None]] = []
        try:
            children = sorted(skills_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            logger.warning("读取 Skill 仓库目录失败: %s", skills_dir, exc_info=True)
            return _SkillDirectorySnapshot(resolved_dir, "unreadable", tuple())

        for entry in children:
            try:
                directory = check_child(entry) if check_child else entry
                if not directory.is_dir():
                    continue
            except (OSError, PathPolicyViolationError):
                continue

            skill_md = entry / _SKILL_MD
            try:
                checked = check_child(skill_md) if check_child else skill_md
                stat_result = checked.stat()
            except (OSError, PathPolicyViolationError):
                entries.append((entry.name, False, None, None))
            else:
                entries.append((entry.name, True, stat_result.st_mtime_ns, stat_result.st_size))
        return _SkillDirectorySnapshot(resolved_dir, "directory", tuple(entries))

    def _replace_cache_from_scan(
        self,
        skills_dir: Path,
        snapshot: _SkillDirectorySnapshot,
    ) -> None:
        if snapshot.root_state == "missing":
            logger.warning("Skill 仓库目录不存在: %s", skills_dir)
            self._replace_cache([], snapshot)
            return

        if snapshot.root_state == "not_dir":
            logger.warning("Skill 仓库路径不是目录: %s", skills_dir)
            self._replace_cache([], snapshot)
            return

        if snapshot.root_state == "unreadable":
            self._replace_cache([], snapshot)
            return

        discovered = self._scan_directory(skills_dir)
        self._replace_cache(discovered, snapshot)
        logger.info(
            "Skill 仓库扫描完成: %s，共发现 %d 个 Skill",
            skills_dir,
            len(discovered),
        )

    def _replace_cache(
        self,
        skills: list[SkillDefinition],
        snapshot: _SkillDirectorySnapshot,
    ) -> None:
        self._skills = skills
        self._skills_by_id = {skill.skill_id: skill for skill in skills}
        self._snapshot = snapshot
        self._last_snapshot_checked_at = time.monotonic()

    def _scan_directory(self, skills_dir: Path) -> list[SkillDefinition]:
        discovered_by_id: dict[str, SkillDefinition] = {}
        for entry in sorted(skills_dir.iterdir(), key=lambda item: item.name):
            if not entry.is_dir():
                continue

            skill_md = entry / _SKILL_MD
            if not skill_md.exists():
                logger.debug("跳过目录 %s：未找到 %s", entry.name, _SKILL_MD)
                continue

            try:
                skill = _parse_skill_md(skill_md, entry)
                skill.validate()
                _add_distinct(discovered_by_id, skill)
            except Exception:
                logger.warning("解析 Skill '%s' 失败，已跳过", entry.name, exc_info=True)
        return list(discovered_by_id.values())


async def _probe_index_entry(files: FileIoService, item: DirEntryInfo) -> tuple[str, _Entry] | None:
    directory = item.path
    if item.is_symlink:
        try:
            target = await files.stat(item.path, ctx=_INDEX_IO)
        except (OSError, PathPolicyViolationError):
            return None
        if not target.is_dir:
            return None
        directory = target.path
    try:
        document = await files.stat(Path(directory) / _SKILL_MD, ctx=_INDEX_IO)
    except (OSError, PathPolicyViolationError):
        document = None
    if document is None or not document.is_file:
        return item.name, (directory, False, None, None)
    return item.name, (directory, True, document.mtime_ns, document.size)


async def _read_index_entry(files: FileIoService, entry: Path) -> SkillDefinition | None:
    try:
        return await files.read_decoded(entry / _SKILL_MD, partial(_parse_index_entry, entry), ctx=_INDEX_IO)
    except (OSError, NotRegularFileError, PathPolicyViolationError) as exc:
        logger.warning('无法读取 Skill %s: %s', entry.name, type(exc).__name__)
        return None


def _add_distinct(found: dict[str, SkillDefinition], skill: SkillDefinition) -> None:
    existing = found.setdefault(skill.skill_id, skill)
    if existing is not skill:
        logger.warning("发现重复 Skill ID '%s'：保留目录 %s，跳过目录 %s",
                       skill.skill_id, existing.directory_path, skill.directory_path)


def _parse_index_entry(directory: Path, raw: bytes) -> SkillDefinition | None:
    try:
        content = raw.decode('utf-8').replace('\r\n', '\n').replace('\r', '\n')
        skill = _from_text(content, directory / _SKILL_MD, directory)
        skill.validate()
        return skill
    except Exception:
        logger.warning("解析 Skill '%s' 失败，已跳过", directory.name, exc_info=True)
        return None


def _parse_skill_md(skill_md: Path, skill_dir: Path) -> SkillDefinition:
    """解析 SKILL.md 的 YAML frontmatter，构建 SkillDefinition。

    Args:
        skill_md: SKILL.md 文件路径。
        skill_dir: Skill 目录路径。

    Returns:
        解析后的 SkillDefinition 实体。

    Raises:
        ValueError: frontmatter 格式无效或缺少必填字段。
    """
    return _from_text(skill_md.read_text(encoding='utf-8'), skill_md, skill_dir.resolve())


def _from_text(content: str, skill_md: Path, skill_dir: Path) -> SkillDefinition:
    frontmatter = _extract_frontmatter(content)
    if frontmatter is None:
        raise ValueError(f"{skill_md} 中未找到有效的 YAML frontmatter")

    data = yaml.safe_load(frontmatter)
    if not isinstance(data, dict):
        raise ValueError(f"{skill_md} 的 YAML frontmatter 不是对象结构")

    name = data.get("name")
    if not name:
        raise ValueError(f"{skill_md} 缺少必填字段 name")

    description = data.get("description")
    if not description:
        raise ValueError(f"{skill_md} 缺少必填字段 description")

    # 解析可选字段。
    metadata = data.get("metadata") or {}
    if not isinstance(metadata, dict):
        raise ValueError(f"{skill_md} 的 metadata 字段必须是字符串映射")
    # 确保 metadata 值都是字符串。
    metadata = {str(k): str(v) for k, v in metadata.items()}

    return SkillDefinition(
        skill_id=name,
        name=name,
        description=str(description),
        directory_path=str(skill_dir),
        license=_opt_str(data.get("license")),
        compatibility=_opt_str(data.get("compatibility")),
        metadata=metadata,
        allowed_tools=_opt_str(data.get("allowed-tools")),
    )


def _extract_frontmatter(content: str) -> str | None:
    """从 Markdown 内容中提取 YAML frontmatter。

    frontmatter 格式：文件以 '---' 开头，以第二个 '---' 结束。
    """
    stripped = content.lstrip()
    if not stripped.startswith("---"):
        return None

    # 跳过第一个 '---' 行。
    after_first = stripped[3:]
    if after_first.startswith("\n"):
        after_first = after_first[1:]
    elif after_first.startswith("\r\n"):
        after_first = after_first[2:]
    else:
        return None

    end_idx = after_first.find("\n---")
    if end_idx == -1:
        return None

    return after_first[:end_idx]


def _opt_str(value: object) -> str | None:
    """将值转为可选字符串。"""
    if value is None:
        return None
    return str(value)
