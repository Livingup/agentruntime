from __future__ import annotations

import asyncio
import json
import pytest

from agent_runtime.lacp.models import LacpInstanceRegistration
from agent_runtime.lacp.registration_registry import LacpRegistrationRegistry


def test_lacp_registration_registry_sync_persistence(tmp_path) -> None:
    data_dir = str(tmp_path / "lacp_data")
    registry = LacpRegistrationRegistry(lambda: data_dir)

    reg = LacpInstanceRegistration(
        instance_id="inst-1",
        role_name="role-a",
        description="test instance",
        workspace="ws-1",
    )
    # When no asyncio loop is running, flush_sync is invoked
    updated = registry.upsert_enabled(reg)
    assert updated.status == "registering"
    assert registry.is_registered("inst-1") is False

    registry.mark_registered("inst-1")
    assert registry.is_registered("inst-1") is True

    # Check file on disk
    file_path = tmp_path / "lacp_data" / "registrations.json"
    assert file_path.exists()
    disk_data = json.loads(file_path.read_text(encoding="utf-8"))
    assert "inst-1" in disk_data
    assert disk_data["inst-1"]["status"] == "registered"

    # Reload in fresh registry
    registry2 = LacpRegistrationRegistry(lambda: data_dir)
    assert registry2.is_registered("inst-1") is True
    assert registry2.get_registration("inst-1").role_name == "role-a"


@pytest.mark.asyncio
async def test_lacp_registration_registry_async_debounced_flush(tmp_path) -> None:
    data_dir = str(tmp_path / "lacp_async")
    registry = LacpRegistrationRegistry(lambda: data_dir)

    # Perform multiple rapid state updates
    for i in range(10):
        reg = LacpInstanceRegistration(
            instance_id=f"inst-{i}",
            role_name=f"role-{i}",
            description="desc",
        )
        registry.upsert_enabled(reg)
        registry.mark_registered(f"inst-{i}")

    # Immediately in memory, all are registered
    assert len(registry.list_registrations()) == 10
    for i in range(10):
        assert registry.is_registered(f"inst-{i}") is True

    # Await explicit flush
    await registry.flush()

    file_path = tmp_path / "lacp_async" / "registrations.json"
    assert file_path.exists()
    disk_data = json.loads(file_path.read_text(encoding="utf-8"))
    assert len(disk_data) == 10
    for i in range(10):
        assert disk_data[f"inst-{i}"]["status"] == "registered"

    # Mark two instances as unregistering (disconnect-time unregister bookkeeping)
    registry.mark_unregistering("inst-0")
    registry.mark_unregistering("inst-1")
    for i in range(2):
        assert registry.get_registration(f"inst-{i}").status == "unregistering"
        assert registry.get_registration(f"inst-{i}").enabled is False
    # Remaining 8 registered instances are not pending in either direction
    pending_registers, pending_unregisters = registry.list_pending()
    assert [item.instance_id for item in pending_unregisters] == ["inst-0", "inst-1"]
    assert pending_registers == []

    await registry.flush()
    disk_data2 = json.loads(file_path.read_text(encoding="utf-8"))
    for i in range(2):
        assert disk_data2[f"inst-{i}"]["status"] == "unregistering"
        assert disk_data2[f"inst-{i}"]["enabled"] is False
    for i in range(2, 10):
        assert disk_data2[f"inst-{i}"]["status"] == "registered"
