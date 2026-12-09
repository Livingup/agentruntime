# -*- coding: utf-8 -*-
from __future__ import annotations

import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from agent_runtime.skill.builtin_skill_installer import (
    BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
    BUILTIN_ONBOARDING_GUIDE_SKILL_ID,
    BUILTIN_SKILL_IDS,
    BuiltinSkillInstaller,
)


def _write_source_skill(
    source_root: Path,
    *,
    skill_id: str = BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
    body: str = "initial",
) -> Path:
    skill_dir = source_root / skill_id
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        "---\n"
        f"name: {skill_id}\n"
        f"description: Built-in {skill_id} skill.\n"
        "---\n\n"
        f"# {body}\n",
        encoding="utf-8",
    )
    return skill_dir


class BuiltinSkillInstallerTests(unittest.TestCase):
    def test_installs_and_then_skips_existing_skill_directory(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root)
            installer = BuiltinSkillInstaller(source_root=source_root)

            first = installer.install_all(target_root)[0]
            second = installer.install_all(target_root)[0]

            target = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            skill_md = (target / "SKILL.md").read_text(encoding="utf-8")
            manifest_exists = (target / "manifest.json").exists()

        self.assertEqual(first.status, "installed")
        self.assertTrue(first.changed)
        self.assertIsNone(first.version)
        self.assertIsNone(first.source_hash)
        self.assertEqual(second.status, "unchanged")
        self.assertFalse(second.changed)
        self.assertIn("# initial", skill_md)
        self.assertFalse(manifest_exists)

    def test_skips_existing_skill_directory_when_source_changes(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root, body="old")
            installer = BuiltinSkillInstaller(source_root=source_root)
            installer.install_all(target_root)

            _write_source_skill(source_root, body="new")
            result = installer.install_all(target_root)[0]
            target = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            skill_md = (target / "SKILL.md").read_text(encoding="utf-8")
            manifest_exists = (target / "manifest.json").exists()

        self.assertEqual(result.status, "unchanged")
        self.assertFalse(result.changed)
        self.assertIn("# old", skill_md)
        self.assertNotIn("# new", skill_md)
        self.assertFalse(manifest_exists)

    def test_skips_existing_user_directory_without_overwrite(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root)
            user_dir = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            user_dir.mkdir(parents=True)
            (user_dir / "SKILL.md").write_text("user content", encoding="utf-8")
            installer = BuiltinSkillInstaller(source_root=source_root)

            result = installer.install_all(target_root)[0]
            content = (user_dir / "SKILL.md").read_text(encoding="utf-8")
            manifest_exists = (user_dir / "manifest.json").exists()

        self.assertEqual(result.status, "unchanged")
        self.assertFalse(result.changed)
        self.assertEqual(content, "user content")
        self.assertFalse(manifest_exists)

    def test_skips_conflict_when_target_path_is_file(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root)
            target_root.mkdir(parents=True)
            target = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            target.write_text("not a directory", encoding="utf-8")
            installer = BuiltinSkillInstaller(source_root=source_root)

            result = installer.install_all(target_root)[0]
            content = target.read_text(encoding="utf-8")

        self.assertEqual(result.status, "skipped_conflict")
        self.assertFalse(result.changed)
        self.assertEqual(content, "not a directory")
        self.assertFalse(target.is_dir())

    def test_concurrent_first_install_is_idempotent(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root)
            installer = BuiltinSkillInstaller(source_root=source_root)

            with ThreadPoolExecutor(max_workers=4) as executor:
                results = list(executor.map(lambda _: installer.install_all(target_root)[0], range(4)))

            target = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            skill_md_exists = (target / "SKILL.md").exists()
            manifest_exists = (target / "manifest.json").exists()

        statuses = [result.status for result in results]
        self.assertEqual(statuses.count("installed"), 1)
        self.assertEqual(statuses.count("unchanged"), 3)
        self.assertTrue(skill_md_exists)
        self.assertFalse(manifest_exists)

    def test_existing_target_returns_without_creating_lockfile(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            _write_source_skill(source_root)
            user_dir = target_root / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
            user_dir.mkdir(parents=True)
            (user_dir / "SKILL.md").write_text("user content", encoding="utf-8")

            events: list[str] = []
            import agent_runtime.skill.builtin_skill_installer as mod

            original_lockfile = mod._install_lockfile
            try:
                def fail_lockfile(*args, **kwargs):
                    events.append("lockfile_acquired")
                    return original_lockfile(*args, **kwargs)

                mod._install_lockfile = fail_lockfile  # type: ignore[assignment]
                installer = BuiltinSkillInstaller(source_root=source_root)
                result = installer.install_all(target_root)[0]
            finally:
                mod._install_lockfile = original_lockfile

        self.assertEqual(result.status, "unchanged")
        self.assertEqual(events, [])
        self.assertFalse((target_root / f".{BUILTIN_CONFIG_MANAGEMENT_SKILL_ID}.install.lock").exists())

    def test_gateway_ensures_builtin_skills_once_per_root_and_repairs_on_explicit_ensure(self) -> None:
        import asyncio
        from unittest.mock import patch

        from agent_runtime.file_io import FileIoFactory
        from agent_runtime.skill.infrastructure.filesystem_skill_repository import FilesystemSkillRepository
        from agent_runtime.skill.infrastructure.skill_group_store import SkillGroupStore
        from agent_runtime.skill.north_gateway.skill_gateway_impl import SkillGatewayImpl
        from agent_runtime.skill.settings_repository import SkillSettingsRepository
        from agent_runtime.skill.skill_service import SkillService

        async def _run() -> None:
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                source_root = root / "builtin-skills"
                skills_dir_a = root / "skills-a"
                skills_dir_b = root / "skills-b"
                _write_source_skill(source_root)
                files = FileIoFactory.create()
                installer = BuiltinSkillInstaller(source_root=source_root)
                gateway = SkillGatewayImpl(
                    lambda d: SkillService(FilesystemSkillRepository(lambda: d, auto_refresh_enabled_accessor=lambda: False, file_io_service=files)),
                    SkillGroupStore(lambda: str(root / "groups.yaml"), file_io_service=files),
                    settings_repository=SkillSettingsRepository(lambda: str(root / "settings")),
                    default_skills_dir_accessor=lambda: str(skills_dir_a),
                    builtin_skill_installer=installer,
                    file_io_service=files,
                )
                try:
                    with patch.object(installer, "install_all", wraps=installer.install_all) as spy_install:
                        await gateway.aopen()
                        self.assertEqual(spy_install.call_count, 1)

                        # Subsequent read paths for the same root do NOT re-run installer.
                        snap = await gateway.acatalog_snapshot(include_skills=True)
                        self.assertEqual([s.skill_id for s in snap.skills], [BUILTIN_CONFIG_MANAGEMENT_SKILL_ID])
                        info = await gateway.aget_skill(BUILTIN_CONFIG_MANAGEMENT_SKILL_ID)
                        self.assertEqual(info.skill_id, BUILTIN_CONFIG_MANAGEMENT_SKILL_ID)
                        self.assertEqual(spy_install.call_count, 1)

                        # Explicit ensure forces a repair check.
                        await gateway.aensure_builtin_skills()
                        self.assertEqual(spy_install.call_count, 2)

                        # Switching root via asave_settings ensures the new root.
                        await gateway.asave_settings(skills_dir=str(skills_dir_b))
                        self.assertEqual(spy_install.call_count, 3)
                        await gateway.acatalog_snapshot(include_skills=True)
                        self.assertEqual(spy_install.call_count, 3)
                finally:
                    await gateway.aclose()
                    await files.aclose()

        asyncio.run(_run())

    def test_installs_both_builtin_skills_in_order_without_overwrite(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "builtin-skills"
            target_root = root / "user-skills"
            for skill_id in BUILTIN_SKILL_IDS:
                _write_source_skill(source_root, skill_id=skill_id, body=f"body-{skill_id}")
            installer = BuiltinSkillInstaller(source_root=source_root)

            first = installer.install_all(target_root)
            self.assertEqual([r.skill_id for r in first], list(BUILTIN_SKILL_IDS))
            self.assertEqual([r.status for r in first], ["installed", "installed"])

            onboarding_skill_md = target_root / BUILTIN_ONBOARDING_GUIDE_SKILL_ID / "SKILL.md"
            onboarding_skill_md.write_text("custom onboarding", encoding="utf-8")

            second = installer.install_all(target_root)
            self.assertEqual([r.status for r in second], ["unchanged", "unchanged"])
            self.assertEqual(onboarding_skill_md.read_text(encoding="utf-8"), "custom onboarding")


if __name__ == "__main__":
    unittest.main()
