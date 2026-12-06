# -*- coding: utf-8 -*-
from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from agent_runtime.skill.infrastructure.filesystem_skill_repository import (
    FilesystemSkillRepository,
    _parse_skill_md,
)
from agent_runtime.skill.skill_definition import SkillDefinition


def _write_skill(skill_dir: Path, *, name: str, description: str = "测试 Skill") -> None:
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n",
        encoding="utf-8",
    )


class SkillDefinitionValidationTests(unittest.TestCase):
    def test_accepts_directory_name_safe_skill_name(self) -> None:
        definition = SkillDefinition(
            skill_id="Software Engineering",
            name="Software Engineering",
            description="用于软件工程任务。",
            directory_path="C:/skills/Software Engineering",
        )

        definition.validate()

    def test_rejects_directory_name_unsafe_skill_name_characters(self) -> None:
        unsafe_names = (
            ".",
            "..",
            "has trailing-space ",
            "ends-with-dot.",
            "contains/slash",
            "contains\\backslash",
            "contains:colon",
            "contains*star",
            'contains"quote',
            "contains<less",
            "contains>greater",
            "contains|pipe",
            "contains?question",
            "NUL",
            "COM1",
            "contains\ncontrol",
        )

        for name in unsafe_names:
            with self.subTest(name=name):
                definition = SkillDefinition(
                    skill_id=name,
                    name=name,
                    description="用于软件工程任务。",
                    directory_path="C:/skills/unsafe",
                )
                with self.assertRaises(ValueError):
                    definition.validate()


class FilesystemSkillRepositoryTests(unittest.TestCase):
    def test_scan_uses_frontmatter_name_as_skill_id_without_directory_name_match(self) -> None:
        with TemporaryDirectory() as tmp:
            skills_dir = Path(tmp)
            _write_skill(
                skills_dir / "Display-Style-Directory",
                name="DevOps Skill",
                description="用于 DevOps 任务。",
            )

            repo = FilesystemSkillRepository(lambda: str(skills_dir))
            skills = repo.list_all()

        self.assertEqual(len(skills), 1)
        skill = skills[0]
        self.assertEqual(skill.skill_id, "DevOps Skill")
        self.assertEqual(skill.name, "DevOps Skill")
        self.assertTrue(skill.directory_path.endswith("Display-Style-Directory"))

    def test_scan_skips_later_duplicate_frontmatter_names_deterministically(self) -> None:
        with TemporaryDirectory() as tmp:
            skills_dir = Path(tmp)
            _write_skill(skills_dir / "A-first", name="SharedSkill", description="第一个 Skill。")
            _write_skill(skills_dir / "Z-second", name="SharedSkill", description="重复 Skill。")

            with self.assertLogs(
                "agent_runtime.skill.infrastructure.filesystem_skill_repository",
                level="WARNING",
            ) as logs:
                repo = FilesystemSkillRepository(lambda: str(skills_dir))
            skills = repo.list_all()

        self.assertEqual([skill.skill_id for skill in skills], ["SharedSkill"])
        self.assertTrue(skills[0].directory_path.endswith("A-first"))
        self.assertIn("发现重复 Skill ID 'SharedSkill'", "\n".join(logs.output))
        self.assertIn("跳过目录", "\n".join(logs.output))

    def test_parse_allows_frontmatter_name_that_differs_from_physical_directory_name(self) -> None:
        with TemporaryDirectory() as tmp:
            skill_dir = Path(tmp) / "Physical-Container"
            _write_skill(skill_dir, name="Runtime Skill", description="用于运行时任务。")

            skill = _parse_skill_md(skill_dir / "SKILL.md", skill_dir)
            skill.validate()

        self.assertEqual(skill.skill_id, "Runtime Skill")
        self.assertEqual(skill.name, "Runtime Skill")
        self.assertTrue(skill.directory_path.endswith("Physical-Container"))

    def test_list_all_auto_refreshes_created_modified_and_deleted_skills(self) -> None:
        with TemporaryDirectory() as tmp:
            skills_dir = Path(tmp)
            _write_skill(skills_dir / "A", name="SkillA", description="旧描述")
            repo = FilesystemSkillRepository(
                lambda: str(skills_dir),
                snapshot_check_interval_seconds_accessor=lambda: 0.0,
            )

            self.assertEqual([skill.skill_id for skill in repo.list_all()], ["SkillA"])

            _write_skill(skills_dir / "B", name="SkillB", description="新增 Skill")
            self.assertEqual([skill.skill_id for skill in repo.list_all()], ["SkillA", "SkillB"])

            _write_skill(skills_dir / "A", name="SkillA", description="更新后的长描述")
            skill_a = repo.get_by_id("SkillA")
            self.assertEqual(skill_a.description, "更新后的长描述")

            (skills_dir / "B" / "SKILL.md").unlink()
            self.assertEqual([skill.skill_id for skill in repo.list_all()], ["SkillA"])
            with self.assertRaises(KeyError):
                repo.get_by_id("SkillB")

    def test_auto_refresh_can_be_disabled_for_cached_reads(self) -> None:
        with TemporaryDirectory() as tmp:
            skills_dir = Path(tmp)
            _write_skill(skills_dir / "A", name="SkillA", description="旧描述")
            repo = FilesystemSkillRepository(
                lambda: str(skills_dir),
                auto_refresh_enabled_accessor=lambda: False,
                snapshot_check_interval_seconds_accessor=lambda: 0.0,
            )

            _write_skill(skills_dir / "B", name="SkillB", description="新增 Skill")
            self.assertEqual([skill.skill_id for skill in repo.list_all()], ["SkillA"])

            repo.scan()
            self.assertEqual([skill.skill_id for skill in repo.list_all()], ["SkillA", "SkillB"])


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel_first', [False, True])
async def test_hosted_skill_readers_keep_their_own_versions(tmp_path, monkeypatch, cancel_first):
    import asyncio
    import threading
    from contextlib import contextmanager
    from types import SimpleNamespace
    from uuid import uuid4

    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_io import FileIoClosedError, FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_io.infrastructure import bulk_and_zerocopy as bulk
    from agent_runtime.skill.skill_config import SkillConfig
    from agent_runtime.skill.skill_factory import SkillFactory
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    root = tmp_path / 'catalog'
    config = SkillConfig(skills_dir=str(root), settings_dir=str(tmp_path / 'settings'), auto_refresh_enabled=False)
    monkeypatch.setattr(ConfigRegistry, 'instance', staticmethod(lambda: SimpleNamespace(skill_service=config)))
    large, small = (root / name / 'SKILL.md' for name in ('first physical directory', 'second'))
    def document(name, body):
        return f'---\r\nname: {name}\r\ndescription: metadata only\r\n---\r\n{body}\r结尾\r\n'.encode('utf-8')
    old, new = (label + uuid4().hex + '大' * 2000 for label in ('old', 'new'))
    peer = uuid4().hex
    for path, data in ((large, document('A', old)), (small, document('B', peer))):
        path.parent.mkdir(parents=True)
        path.write_bytes(data)

    sql = SqliteEngineFactory.create()
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=2)))
    gateway = SkillFactory.create(sqlite_engine=sql, file_io_service=files)
    loop = asyncio.get_running_loop()
    entered, release = asyncio.Event(), threading.Event()
    handles = []
    open_file = bulk._open_read_shared
    @contextmanager
    def hold_first(path, **kwargs):
        with open_file(path, **kwargs) as stream:
            if path == large:
                handles.append(stream)
                if len(handles) == 1:
                    loop.call_soon_threadsafe(entered.set)
                    assert release.wait(12), 'watchdog: original handle not released'
            yield stream

    first = None
    try:
        await gateway.arefresh()  # Body reads use the indexed frontmatter ID, not the directory name.
        monkeypatch.setattr(bulk, '_open_read_shared', hold_first)
        monkeypatch.setattr(gateway, '_content_at', lambda *_: pytest.fail('host used the standalone reader'))
        first = asyncio.create_task(gateway.aget_skill_content('A'))
        await asyncio.wait_for(entered.wait(), 5)
        assert any(op.operation == 'bulk.read_decoded' and op.caller_id == 'skill_content' and op.phase == 'executing'
                   for op in files.telemetry.list_stuck_operations(0))
        if cancel_first:
            first.cancel()
        async with asyncio.timeout(5):
            assert await gateway.aget_skill_content('B') == peer + '\n结尾\n'
            await files.atomic_write(large, document('A', new))
            assert await gateway.aget_skill_content('A') == new + '\n结尾\n'
        assert len(handles) == 2 and not handles[0].closed and handles[1].closed and not first.done()
        release.set()
        if cancel_first:
            with pytest.raises(asyncio.CancelledError):
                await first
        else:
            assert await first == old + '\n结尾\n'
        assert handles[0].closed

        small.unlink()
        with pytest.raises(FileNotFoundError, match='SKILL.md 不存在'):
            await gateway.aget_skill_content('B')
        with pytest.raises(KeyError):
            await gateway.aget_skill_content('not-indexed')
        await files.aclose()
        with pytest.raises(FileIoClosedError):
            await gateway.aget_skill_content('A')  # Still exists on disk: no fallback.
    finally:
        release.set()
        if first is not None:
            await asyncio.gather(first, return_exceptions=True)
        await files.aclose()
        await sql.aclose()


@pytest.mark.asyncio
async def test_concurrent_group_patches_preserve_both_edits_and_do_not_block_other_reads(tmp_path, monkeypatch):
    import asyncio
    import threading
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    import yaml
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.skill.north_gateway.skill_rest_adapter import create_skill_router
    from agent_runtime.skill.skill_config import SkillConfig
    from agent_runtime.skill.skill_factory import SkillFactory
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    group_path = tmp_path / 'groups.yaml'
    group_path.write_text('seed: original\n', encoding='utf-8')
    root = tmp_path / 'skills'
    _write_skill(root / 'directory', name='seed')
    body = root / 'directory' / 'SKILL.md'
    with body.open('ab') as stream:
        stream.write(b'x' * 5000)  # needs a scan slot, not just a free event-loop tick
    config = SkillConfig(str(root), str(group_path), str(tmp_path / 'settings'), auto_refresh_enabled=False)
    monkeypatch.setattr(ConfigRegistry, 'instance', staticmethod(lambda: SimpleNamespace(skill_service=config)))
    sql = SqliteEngineFactory.create()
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=2)))
    gateway = SkillFactory.create(sqlite_engine=sql, file_io_service=files)
    app = FastAPI()
    app.include_router(create_skill_router(gateway), prefix='/skills')

    loop, entered, release = asyncio.get_running_loop(), asyncio.Event(), threading.Event()
    dump_all = yaml.dump_all
    def hold_after_read(documents, *args, **kwargs):
        if documents[0].get('A') == '第一组' and 'B' not in documents[0] and not release.is_set():
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'watchdog: held group writer not released'
        return dump_all(documents, *args, **kwargs)
    tasks = []
    try:
        await gateway.aopen()
        read = AsyncMock(wraps=files.read_decoded)
        monkeypatch.setattr(files, 'read_decoded', read)
        def no_legacy(*args, **kwargs):
            pytest.fail('host used standalone group file access')
        monkeypatch.setattr(gateway._group_store, 'get_all', no_legacy)
        monkeypatch.setattr(gateway._group_store, 'set_group', no_legacy)
        monkeypatch.setattr(yaml, 'dump_all', hold_after_read)
        async with AsyncClient(transport=ASGITransport(app=app), base_url='http://test') as client:
            async def patch(key, group):
                return await client.patch(f'/skills/{key}/group', json={'group': group})
            first = asyncio.create_task(patch('A', '第一组'))
            tasks.append(first)
            try:
                await asyncio.wait_for(entered.wait(), 5)
                second = asyncio.create_task(patch('B', '第二组'))
                tasks.append(second)
                async with asyncio.timeout(5):
                    while not second.done() and not any(
                        op.operation == 'point.atomic_update' and op.phase == 'path_lock_wait' and not op.worker_thread
                        for op in files.telemetry.list_stuck_operations(0)
                    ):
                        await asyncio.sleep(.002)
                    previous = await client.get('/skills/seed')
                    text = await client.get('/skills/seed/content')
                    second_waited = not second.done()
                    assert not first.done()
            finally:
                release.set()
                responses = await asyncio.gather(*tasks)
            assert all(r.status_code == 200 for r in responses), [r.text for r in responses]
            assert [r.json() for r in responses] == [
                {'status': 'success', 'message': f"已设置 Skill '{key}' 分组为 '{group}'"}
                for key, group in [('A', '第一组'), ('B', '第二组')]
            ]
            assert yaml.safe_load(group_path.read_bytes()) == {'seed': 'original', 'A': '第一组', 'B': '第二组'}
            assert second_waited and previous.json()['group'] == 'original'
            assert text.json()['content'].endswith('x' * 5000)
            listed = await client.get('/skills', params={'summary': 'true'})
            assert next(s for s in listed.json() if s['skill_id'] == 'seed')['group'] == 'original'
            group_reads = [c for c in read.await_args_list if c.kwargs['ctx'].caller_id == 'skill_groups']
            assert [c.args[0] for c in group_reads] == [group_path, group_path]
            assert (await patch('A', 'default')).status_code == 200
            assert yaml.safe_load(group_path.read_bytes()) == {'seed': 'original', 'B': '第二组'}
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await files.aclose()
        await sql.aclose()


@pytest.mark.asyncio
async def test_group_updates_capture_one_path_and_do_not_overwrite_an_unreadable_map(tmp_path):
    import yaml
    from agent_runtime.file_io import FileIoClosedError, FileIoFactory, PathPolicyViolationError, RootSandboxPathPolicy
    from agent_runtime.skill.infrastructure.skill_group_store import SkillGroupStore

    root = tmp_path / 'allowed'
    first, second = (root / f'{name}.yaml' for name in ('first', 'second'))
    selected = [first]
    def path():
        return str(selected.pop(0))  # an operation may consult live config exactly once
    files = FileIoFactory.create(path_policy=RootSandboxPathPolicy([root]))
    store = SkillGroupStore(path, file_io_service=files)
    try:
        await store.aset_group('A', '分组一')
        assert yaml.safe_load(first.read_bytes()) == {'A': '分组一'}
        selected.extend([second, second, first])
        assert await store.aget_all() == {} and not second.exists()
        await store.aset_group('B', '分组二')
        assert await store.aget_all() == {'A': '分组一'} and yaml.safe_load(second.read_bytes()) == {'B': '分组二'}
        for raw in (b'[not-a-map]', b'bad: [', b'\xff'):
            second.write_bytes(raw)
            selected.extend([second, second])
            assert await store.aget_all() == {}
            with pytest.raises((UnicodeError, yaml.YAMLError)):
                await store.aset_group('new', 'must not be published')
            assert second.read_bytes() == raw
        outside = tmp_path / 'outside.yaml'
        outside.write_bytes(b'kept: value')
        selected.extend([outside, outside, first])
        with pytest.raises(PathPolicyViolationError):
            await store.aget_all()
        with pytest.raises(PathPolicyViolationError):
            await store.aset_group('forbidden', 'write')
        assert outside.read_bytes() == b'kept: value'
        await files.aclose()
        with pytest.raises(FileIoClosedError):
            await store.aget_all()
        assert not selected
    finally:
        await files.aclose()


@pytest.mark.asyncio
async def test_host_catalog_scans_selected_directory_through_injected_file_service(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_io import FileIoClosedError, FileIoFactory
    from agent_runtime.skill.skill_config import SkillConfig
    from agent_runtime.skill.skill_factory import SkillFactory
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    root, other = tmp_path / 'one', tmp_path / 'two'
    _write_skill(root / 'A-first', name='Shared', description='first')
    _write_skill(root / 'Z-last', name='Shared', description='duplicate')
    _write_skill(root / 'broken', name='bad/name')
    _write_skill(other / 'renamed', name='Different')
    config = SkillConfig(str(root), str(tmp_path / 'groups.yaml'), str(tmp_path / 'settings'),
                         snapshot_check_interval_seconds=0)
    monkeypatch.setattr(ConfigRegistry, 'instance', staticmethod(lambda: SimpleNamespace(skill_service=config)))
    files, sql = FileIoFactory.create(), SqliteEngineFactory.create()
    scans = Mock(wraps=files.iter_dir)
    stats = AsyncMock(wraps=files.stat)
    reads = AsyncMock(wraps=files.read_decoded)
    monkeypatch.setattr(files, 'iter_dir', scans)
    monkeypatch.setattr(files, 'stat', stats)
    monkeypatch.setattr(files, 'read_decoded', reads)
    def reject_sync(*args, **kwargs):
        pytest.fail('catalog executed its own filesystem scanner')
    monkeypatch.setattr(FilesystemSkillRepository, 'scan', reject_sync)
    monkeypatch.setattr(FilesystemSkillRepository, '_build_snapshot', reject_sync)
    monkeypatch.setattr(FilesystemSkillRepository, '_scan_directory', reject_sync)
    try:
        gateway = SkillFactory.create(sqlite_engine=sql, file_io_service=files)
        assert not scans.call_count and not stats.await_count and not reads.await_count
        await gateway.aopen()
        assert any(Path(call.args[0]) == root and call.kwargs['max_depth'] == 0 for call in scans.call_args_list)
        expected = {root / entry / 'SKILL.md' for entry in ('A-first', 'Z-last', 'broken')}
        assert expected <= {Path(call.args[0]) for call in stats.await_args_list}
        assert expected <= {Path(call.args[0]) for call in reads.await_args_list}
        result = await gateway.acatalog_snapshot(include_skills=True)
        assert Path(result.skills_dir) == root
        assert [s.description for s in result.skills if s.skill_id == 'Shared'] == ['first']
        assert not any(s.skill_id == 'bad/name' for s in result.skills)
        assert Path((await gateway.aget_skill('Shared')).directory_path) == root / 'A-first'
        assert (await gateway.aget_skill_content('Shared')).strip() == '# Shared'
        _write_skill(root / 'additional', name='New')
        assert (await gateway.aget_skill('New')).name == 'New'
        await gateway.asave_settings(skills_dir=str(other))
        assert (await gateway.aget_skill('Different')).name == 'Different'
        with pytest.raises(KeyError):
            await gateway.aget_skill('Shared')
        await files.aclose()
        with pytest.raises(FileIoClosedError):
            await gateway.arefresh()
    finally:
        await files.aclose()
        await sql.aclose()


@pytest.mark.asyncio
async def test_other_skill_root_finishes_while_followers_wait_for_one_index(tmp_path, monkeypatch):
    import asyncio
    import threading
    from dataclasses import replace
    from types import SimpleNamespace

    from agent_runtime.config import ConfigRegistry
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.skill.skill_config import SkillConfig
    from agent_runtime.skill.skill_factory import SkillFactory
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    old, other = tmp_path / 'old', tmp_path / 'other'
    _write_skill(old / 'original', name='old-id')
    _write_skill(other / 'physical', name='other-id')
    config = SimpleNamespace(skill_service=SkillConfig(str(old), str(tmp_path / 'groups'), str(tmp_path / 'settings'),
                                                      auto_refresh_enabled=False))
    monkeypatch.setattr(ConfigRegistry, 'instance', staticmethod(lambda: config))
    sql = SqliteEngineFactory.create()
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=2, scan_max_workers=2)))
    gw = SkillFactory.create(sqlite_engine=sql, file_io_service=files)
    pool = diag.BlockingPool.FILE_RESOURCE
    default = diag._default_pool_configs()[pool]
    diag.configure_blocking_pool(pool, max_workers=2, max_pending=12, isolated=True, thread_name_prefix='old-skill')
    loop = asyncio.get_running_loop()
    entered, got_old_root, release = asyncio.Event(), asyncio.Event(), threading.Event()
    validate, settings = SkillDefinition.validate, gw.aget_settings
    scans, jobs, followers = [], [], []
    def hold(definition):
        validate(definition)
        if definition.name == 'fresh-id':
            thread = threading.current_thread().name
            scans.append([op.operation for op in files.telemetry.list_stuck_operations(0)
                          if op.phase == 'executing' and op.worker_thread == thread])
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(15), 'refresh watchdog'
    async def capture_settings():
        result = await settings()
        if asyncio.current_task() in followers:
            assert result.skills_dir == str(old)
            selected.add(asyncio.current_task())
            if len(selected) == len(followers):
                got_old_root.set()
        return result
    selected = set()
    try:
        await gw.arefresh()
        _write_skill(old / 'original', name='fresh-id')
        monkeypatch.setattr(SkillDefinition, 'validate', hold)
        monkeypatch.setattr(gw, 'aget_settings', capture_settings)
        jobs.append(asyncio.create_task(gw.arefresh()))
        await asyncio.wait_for(entered.wait(), 5)
        followers.extend(asyncio.create_task(gw.aget_skill_content('fresh-id')) for _ in range(3))
        jobs.extend(followers)
        await asyncio.wait_for(got_old_root.wait(), 5)
        config.skill_service = replace(config.skill_service, skills_dir=str(other))
        # Both directories live on the same disk. Only the first root is being refreshed.
        peer = await asyncio.wait_for(gw.aget_skill_content('other-id'), 3)
        assert peer == '\n# other-id\n' and all(not task.done() for task in jobs)
        followers[-1].cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(followers[-1], 2)
        assert not jobs[0].done()
        release.set()
        await jobs[0]
        assert await asyncio.gather(*followers[:2]) == ['\n# fresh-id\n'] * 2
        assert scans == [['point.read_small']], 'one physical metadata read on the mounted file service'
    finally:
        release.set()
        await asyncio.gather(*jobs, return_exceptions=True)
        await files.aclose()
        await sql.aclose()
        diag.shutdown_blocking_executors(wait=True, cancel_futures=True)
        diag.configure_blocking_pool(pool, max_workers=default.max_workers, max_pending=default.max_pending,
                                     isolated=default.isolated, thread_name_prefix=default.thread_name_prefix)


@pytest.mark.asyncio
async def test_hosted_skill_repository_uses_watchdog_and_skips_idle_polling(tmp_path: Path, monkeypatch) -> None:
    import asyncio
    import time
    from agent_runtime.file_io import FileIoFactory

    root = tmp_path / "skills-watched"
    _write_skill(root / "initial-skill", name="initial-skill")
    files = FileIoFactory.create()
    repo = FilesystemSkillRepository(
        lambda: str(root),
        auto_refresh_enabled_accessor=lambda: True,
        snapshot_check_interval_seconds_accessor=lambda: 0.05,
        file_io_service=files,
    )
    try:
        initial = await repo.alist_all()
        assert [item.skill_id for item in initial] == ["initial-skill"]
        assert repo._watcher.is_watching(root)

        stat_calls: list[str] = []
        original_stat = files.stat
        original_iter_dir = files.iter_dir

        async def spy_stat(path, *args, **kwargs):
            stat_calls.append(f"stat:{path}")
            return await original_stat(path, *args, **kwargs)

        def spy_iter_dir(path, *args, **kwargs):
            stat_calls.append(f"iter:{path}")
            return original_iter_dir(path, *args, **kwargs)

        monkeypatch.setattr(files, "stat", spy_stat)
        monkeypatch.setattr(files, "iter_dir", spy_iter_dir)

        await asyncio.sleep(0.15)  # Exceed 0.05s interval cleanly while directory is quiet.
        for _ in range(3):
            listed = await repo.alist_all()
            assert [item.skill_id for item in listed] == ["initial-skill"]
        assert stat_calls == []

        # Create a new SKILL.md -> watchdog bumps generation -> next alist_all refreshes automatically.
        _write_skill(root / "watched-skill", name="watched-skill")
        deadline = time.monotonic() + 3.0
        names: list[str] = []
        while time.monotonic() < deadline:
            names = sorted(item.skill_id for item in await repo.alist_all())
            if "watched-skill" in names:
                break
            await asyncio.sleep(0.05)
        assert names == ["initial-skill", "watched-skill"]
        assert stat_calls != []
    finally:
        repo.close()
        repo.close()  # Idempotent close.
        assert not repo._watcher.is_watching(root)
        await files.aclose()


def test_skill_watch_handler_ignores_hidden_dot_files_and_lockfiles(tmp_path: Path) -> None:
    from types import SimpleNamespace
    from watchdog.events import EVENT_TYPE_CREATED, EVENT_TYPE_DELETED
    from agent_runtime.skill.infrastructure.filesystem_skill_repository import _SkillDirectoryEventHandler

    changes = 0

    def _on_change() -> None:
        nonlocal changes
        changes += 1

    handler = _SkillDirectoryEventHandler(_on_change, root_path=tmp_path)
    handler.on_any_event(SimpleNamespace(event_type=EVENT_TYPE_CREATED, is_directory=False, src_path=str(tmp_path / ".spread-ai-config-management.install.lock"), dest_path=""))
    handler.on_any_event(SimpleNamespace(event_type=EVENT_TYPE_DELETED, is_directory=False, src_path=str(tmp_path / ".spread-ai-config-management.install.lock"), dest_path=""))
    handler.on_any_event(SimpleNamespace(event_type=EVENT_TYPE_CREATED, is_directory=True, src_path=str(tmp_path / ".tmp-stage"), dest_path=""))
    assert changes == 0

    handler.on_any_event(SimpleNamespace(event_type=EVENT_TYPE_CREATED, is_directory=False, src_path=str(tmp_path / "demo" / "SKILL.md"), dest_path=""))
    assert changes == 1


if __name__ == "__main__":
    unittest.main()
