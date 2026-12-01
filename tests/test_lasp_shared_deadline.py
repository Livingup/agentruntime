# -*- coding: utf-8 -*-
"""F5 跨端共享截止时间与 reset 幂等自愈 + Desktop Bridge 监控测试。"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import pytest_asyncio

from agent_runtime.file_io import FileIoFactory
from agent_runtime.infrastructure.runtime_perf_probes import LaspClientPerfProbe
from agent_runtime.infrastructure.runtime_resource_stages import (
    ResourceStage,
    ResourceStageSubscription,
)
from agent_runtime.lasp_client.bridge import AgentRuntimeLaspBridge
from agent_runtime.lasp_client.client import LaspClient
from agent_runtime.lasp_client.config import LaspClientConfig
from agent_runtime.lasp_client.desktop_bridge import LaspDesktopBridge
from agent_runtime.lasp_client.infrastructure.managed_session_store import ManagedLaspSessionStore
from agent_runtime.lasp_client.infrastructure.sqlite_lasp_client_settings_repository import (
    SqliteLaspClientSettingsRepository,
)
from agent_runtime.lasp_client.models import ManagedClientSessionRecord
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.attachment_storage import LaspHubAttachmentStorage
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_settings_repository import (
    SqliteLaspHubSettingsRepository,
)
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_store_repository import (
    SqliteLaspHubStoreRepository,
)
from agent_runtime.lasp_hub.lasp_hub_service import (
    LaspHubService,
    LaspRpcError,
    _ActiveWsSession,
)
from agent_runtime.lasp_hub.models import ManagedLaspInstance


class _RecordingWs:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def send(self, text: str) -> None:
        self.sent.append(json.loads(text))

    async def send_text(self, text: str) -> None:
        self.sent.append(json.loads(text))

    async def close(self) -> None:
        return None


class _FakeRuntimeGateway:
    def __init__(self) -> None:
        self.running_ids: set[str] = set()
        self.probe_delay: float = 0.0

    async def aget_agent_instance(self, instance_id: str):
        if self.probe_delay > 0:
            await asyncio.sleep(self.probe_delay)
        return SimpleNamespace(
            instance_id=instance_id,
            status="running" if instance_id in self.running_ids else "paused",
        )

    async def ais_instance_running(self, instance_id: str) -> bool:
        inst = await self.aget_agent_instance(instance_id)
        return inst.status == "running"

    async def ais_agent_instance_running(self, instance_id: str) -> bool:
        return await self.ais_instance_running(instance_id)


@pytest_asyncio.fixture
async def ledger_io():
    service = FileIoFactory.create()
    try:
        yield service
    finally:
        await service.aclose()


def _make_client_harness(tmp_path: Path, ledger_io):
    gateway = _FakeRuntimeGateway()
    store = ManagedLaspSessionStore(lambda: str(tmp_path), file_io_service=ledger_io)
    client = LaspClient(
        settings_repository=SqliteLaspClientSettingsRepository(lambda: str(tmp_path)),
        session_store=store,
        bridge=AgentRuntimeLaspBridge(runtime_gateway=gateway),
        config_accessor=LaspClientConfig,
    )
    wire = client._ws = _RecordingWs()
    store.save_all(
        [
            ManagedClientSessionRecord(
                lasp_instance_id="inst-f5",
                scene_id="scene-f5",
                runtime_instance_id="rt-f5",
                project_id="proj-f5",
                workspace_path=str(tmp_path),
                agent_id="coder",
                agent_name="Coder",
                epoch=1,
                seq=0,
                state="waiting_input",
                deleted=False,
            )
        ],
        {},
    )
    client._ensure_loaded_sync()
    return client, wire, gateway, store


def _make_hub_service(tmp_path: Path) -> tuple[LaspHubService, SqliteLaspHubStoreRepository, list[tuple[str, dict]]]:
    published: list[tuple[str, dict]] = []

    class _FakeGateway:
        async def aensure_stream(self, _req):
            return None

        async def publish_message(self, req):
            published.append((req.message_type, dict(req.payload)))
            return req

    store = SqliteLaspHubStoreRepository(lambda: str(tmp_path))
    service = LaspHubService(
        settings_repository=SqliteLaspHubSettingsRepository(lambda: str(tmp_path)),
        store_repository=store,
        attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
        communication_gateway=_FakeGateway(),
        config_accessor=lambda: LaspHubConfig(request_timeout_seconds=1.0),
    )
    return service, store, published


@pytest.mark.asyncio
async def test_hub_send_rpc_bounds_send_lock_wait_and_propagates_remaining_timeout_ms(tmp_path: Path) -> None:
    service, store, _ = _make_hub_service(tmp_path)
    ws = _RecordingWs()
    session = _ActiveWsSession(
        conn_id="conn-1",
        client_id="cli-1",
        websocket=ws,
        origin_base_url="http://127.0.0.1:8000",
        send_lock=asyncio.Lock(),
        pending_rpcs={},
    )
    service._sessions["cli-1"] = session

    try:
        # 1. If send_lock wait exceeds total timeout, _send_rpc aborts BEFORE sending the wire frame.
        await session.send_lock.acquire()
        try:
            with pytest.raises(LaspRpcError) as exc_info:
                await service._send_rpc(
                    "cli-1",
                    {"type": "instance.reset", "instance_id": "inst-1"},
                    expected_ack_type="instance.reset_ack",
                    timeout_seconds=0.06,
                )
            assert exc_info.value.error_code == "DELIVERY_UNCERTAIN"
            assert ws.sent == []
            assert session.pending_rpcs == {}
        finally:
            session.send_lock.release()

        # 2. When lock clears partially through budget, remaining timeout_ms reflects lock wait.
        async def _release_lock_soon() -> None:
            await asyncio.sleep(0.06)
            session.send_lock.release()

        async def _respond_when_sent() -> None:
            for _ in range(100):
                if ws.sent:
                    req_id = ws.sent[-1]["request_id"]
                    _, fut = session.pending_rpcs.pop(req_id)
                    fut.set_result({"type": "instance.reset_ack", "request_id": req_id, "success": True})
                    return
                await asyncio.sleep(0.005)

        await session.send_lock.acquire()
        releaser = asyncio.create_task(_release_lock_soon())
        responder = asyncio.create_task(_respond_when_sent())
        ack, _ = await service._send_rpc(
            "cli-1",
            {"type": "instance.reset", "instance_id": "inst-1"},
            expected_ack_type="instance.reset_ack",
            timeout_seconds=0.40,
        )
        await asyncio.gather(releaser, responder)
        assert ack["success"] is True
        assert len(ws.sent) == 1
        wire_ms = ws.sent[0]["timeout_ms"]
        assert 20 <= wire_ms <= 360
    finally:
        store.close()


@pytest.mark.asyncio
async def test_client_inbound_queue_expiry_and_pre_bridge_budget_deduction(tmp_path: Path, ledger_io) -> None:
    client, wire, gateway, _ = _make_client_harness(tmp_path, ledger_io)
    seen_timeouts: list[float] = []
    bridge_calls: list[str] = []

    async def fake_desktop(action: str, payload: dict):
        bridge_calls.append(action)
        return {"root_agent_instance_id": "rt-new"}

    client.desktop_bridge.set_test_executor(fake_desktop)

    # 1. Frame queued behind held per-instance lock until timeout_ms expires -> FRONTEND_TIMEOUT, zero bridge call
    key = client._inbound_key({"type": "instance.reset", "instance_id": "inst-f5"})
    key_lock = client._acquire_inbound_key(key)
    await key_lock.acquire()
    try:
        await client._submit_inbound_frame(
            wire,
            {
                "type": "instance.reset",
                "request_id": "req-queued-expire",
                "instance_id": "inst-f5",
                "expected_epoch": 1,
                "timeout_ms": 50,
            },
        )
        await asyncio.sleep(0.12)
    finally:
        key_lock.release()
        client._release_inbound_key(key)
    await asyncio.gather(*list(client._inbound_tasks), return_exceptions=True)

    assert bridge_calls == []
    assert len(wire.sent) == 1
    assert wire.sent[0]["type"] == "instance.reset_ack"
    assert wire.sent[0]["success"] is False
    assert wire.sent[0]["error_code"] == "FRONTEND_TIMEOUT"

    # 2. Pre-bridge probe eats part of budget -> send_command receives reduced timeout_seconds; full exhaustion aborts
    orig_send = client._desktop_bridge.send_command

    async def spy_send_command(action: str, payload: dict, *, timeout_seconds: float = 22.0):
        seen_timeouts.append(timeout_seconds)
        return await orig_send(action, payload, timeout_seconds=timeout_seconds)

    client._desktop_bridge.send_command = spy_send_command  # type: ignore[method-assign]
    wire.sent.clear()
    gateway.probe_delay = 0.08
    await client._dispatch_inbound_frame(
        wire,
        {
            "type": "instance.reset",
            "request_id": "req-partial-budget",
            "instance_id": "inst-f5",
            "expected_epoch": 1,
            "timeout_ms": 300,
        },
    )
    assert len(seen_timeouts) == 1
    assert 0.01 < seen_timeouts[0] < 0.25
    assert wire.sent[-1]["success"] is True

    # 3. Pre-bridge probe takes longer than total budget -> aborts with FRONTEND_TIMEOUT before send_command
    wire.sent.clear()
    seen_timeouts.clear()
    gateway.probe_delay = 0.20
    await client._dispatch_inbound_frame(
        wire,
        {
            "type": "instance.reset",
            "request_id": "req-probe-exhaust",
            "instance_id": "inst-f5",
            "expected_epoch": 2,
            "timeout_ms": 60,
        },
    )
    assert seen_timeouts == []
    assert wire.sent[-1]["success"] is False
    assert wire.sent[-1]["error_code"] == "FRONTEND_TIMEOUT"


@pytest.mark.asyncio
async def test_reset_idempotency_and_hub_late_reset_ack_reconciliation(tmp_path: Path, ledger_io) -> None:
    hub_dir = tmp_path / "hub"
    client_dir = tmp_path / "client"
    hub_dir.mkdir()
    client_dir.mkdir()

    client, client_wire, _, _ = _make_client_harness(client_dir, ledger_io)
    reset_calls = 0

    async def fake_desktop(action: str, payload: dict):
        nonlocal reset_calls
        if action == "session.reset":
            reset_calls += 1
        return {"root_agent_instance_id": "rt-after-reset"}

    client.desktop_bridge.set_test_executor(fake_desktop)

    # First reset executes once: epoch 1 -> 2
    await client._dispatch_inbound_frame(
        client_wire,
        {
            "type": "instance.reset",
            "request_id": "req-reset-idem-1",
            "instance_id": "inst-f5",
            "expected_epoch": 1,
            "timeout_ms": 2000,
        },
    )
    first_ack = dict(client_wire.sent[-1])
    assert first_ack["success"] is True
    assert first_ack["previous_epoch"] == 1
    assert first_ack["new_epoch"] == 2
    assert reset_calls == 1

    # Same request_id retry with stale expected_epoch=1 -> idempotent_reused, NO second desktop reset
    await client._dispatch_inbound_frame(
        client_wire,
        {
            "type": "instance.reset",
            "request_id": "req-reset-idem-1",
            "instance_id": "inst-f5",
            "expected_epoch": 1,
            "timeout_ms": 2000,
        },
    )
    reused_ack = dict(client_wire.sent[-1])
    assert reused_ack["success"] is True
    assert reused_ack["new_epoch"] == 2
    assert reused_ack.get("idempotent_reused") is True
    assert reset_calls == 1

    # Different request_id with stale expected_epoch=1 -> EPOCH_MISMATCH, NEVER double-resets to epoch 3
    await client._dispatch_inbound_frame(
        client_wire,
        {
            "type": "instance.reset",
            "request_id": "req-reset-other",
            "instance_id": "inst-f5",
            "expected_epoch": 1,
            "timeout_ms": 2000,
        },
    )
    mismatch_ack = dict(client_wire.sent[-1])
    assert mismatch_ack["success"] is False
    assert mismatch_ack["error_code"] == "EPOCH_MISMATCH"
    assert reset_calls == 1

    # Hub receives late unsolicited first_ack (request_id no longer in pending_rpcs) -> reconciles epoch 1 -> 2
    hub, hub_store, published = _make_hub_service(hub_dir)
    try:
        hub_store.upsert_instance(
            ManagedLaspInstance(
                instance_id="inst-f5",
                client_id="cli-f5",
                client_type="spread-ai",
                agent_id="coder",
                agent_name="Coder",
                workspace_path=str(client_dir),
                active_epoch=1,
                acked_seq=5,
                state="waiting_input",
            )
        )
        hub_ws = _RecordingWs()
        session = _ActiveWsSession(
            conn_id="conn-f5",
            client_id="cli-f5",
            websocket=hub_ws,
            origin_base_url="http://127.0.0.1:8000",
            send_lock=asyncio.Lock(),
            pending_rpcs={},
        )
        hub._sessions["cli-f5"] = session

        await hub._handle_client_frame(session, first_ack, hub_ws.send_text)
        reconciled = hub_store.get_instance("inst-f5")
        assert reconciled is not None
        assert reconciled.active_epoch == 2
        assert reconciled.acked_seq == 0
        assert any(evt == "lasp.instance.reset" and payload["previous_epoch"] == 1 for evt, payload in published)

        # Subsequent retry on Hub with the SAME request_id short-circuits without sending RPC to reset 2 -> 3
        ret = await hub.reset_instance("inst-f5", request_id="req-reset-idem-1")
        assert ret.active_epoch == 2
        assert hub_ws.sent == []
    finally:
        hub_store.close()


@pytest.mark.asyncio
async def test_desktop_bridge_queue_full_busy_timeout_and_perf_probe_metrics(tmp_path: Path, ledger_io) -> None:
    sub = ResourceStageSubscription()
    bridge = LaspDesktopBridge()
    _, queue = bridge.open_session()
    assert bridge.is_connected is True

    try:
        # 1. Expired budget before send -> immediate FRONTEND_TIMEOUT + metric increment
        with pytest.raises(LaspRpcError) as exc_expired:
            await bridge.send_command("session.reset", {"workspace_path": str(tmp_path)}, timeout_seconds=0.0)
        assert exc_expired.value.error_code == "FRONTEND_TIMEOUT"

        # 2. Fill bounded queue (maxsize=256) and assert immediate FRONTEND_BUSY (never hangs)
        while not queue.full():
            queue.put_nowait({"event": "noop", "data": {}})
        with pytest.raises(LaspRpcError) as exc_busy:
            await bridge.send_command("session.create", {"workspace_path": str(tmp_path)}, timeout_seconds=1.0)
        assert exc_busy.value.error_code == "FRONTEND_BUSY"

        # Closing session when queue is full must NOT raise FRONTEND_BUSY
        bridge.close_all()

        # 3. Valid SSE command attaches timeout_ms and records LASP_DESKTOP_COMMAND_WAIT + perf_snapshot()
        session_id, q2 = bridge.open_session()
        _hello = await q2.get()

        async def _consumer() -> None:
            frame = await q2.get()
            assert frame is not None and frame["event"] == "desktop.command"
            assert 100 <= frame["data"]["timeout_ms"] <= 1500
            await asyncio.sleep(0.02)
            assert bridge.acknowledge_command(
                frame["data"]["command_id"],
                success=True,
                result={"scene_id": "scene-ok"},
            )

        consumer_task = asyncio.create_task(_consumer())
        res = await bridge.send_command(
            "session.create",
            {"workspace_path": str(tmp_path)},
            timeout_seconds=1.5,
        )
        await consumer_task
        assert res == {"scene_id": "scene-ok"}

        # Verify stage metric + low-cardinality LaspClient.perf_snapshot + LaspClientPerfProbe deltas
        stages = sub.snapshot()["stages"]
        wait_stage = stages.get(ResourceStage.LASP_DESKTOP_COMMAND_WAIT.value)
        assert wait_stage is not None and wait_stage["finished"] >= 2

        snap = bridge.perf_snapshot()
        assert snap["desktop_command_inflight"] == 0
        assert snap["desktop_commands_total.session.create"] == 2
        assert snap["desktop_commands_total.session.reset"] == 1
        assert snap["desktop_command_outcomes.ok"] == 1
        assert snap["desktop_command_outcomes.expired"] == 1
        assert snap["desktop_command_outcomes.busy"] == 1

        # Also test integration with LaspClient.perf_snapshot and LaspClientPerfProbe
        client, _, _, _ = _make_client_harness(tmp_path, ledger_io)
        client._desktop_bridge = bridge
        client_snap = client.perf_snapshot()
        for k, v in client_snap.items():
            assert isinstance(v, (int, bool)), (k, v)
        assert str(tmp_path) not in str(client_snap)
        assert client_snap["desktop_command_outcomes.busy"] == 1
        assert client_snap["desktop_command_outcomes.expired"] == 1

        probe = LaspClientPerfProbe(client.perf_snapshot)
        p1 = probe.collect_snapshot()
        assert p1.gauges["desktop_command_busy_delta"] == 1
        assert p1.gauges["desktop_command_expired_delta"] == 1
        assert any("desktop_command_busy_delta" in r for r in p1.health_reasons)
        p2 = probe.collect_snapshot()
        assert p2.gauges["desktop_command_busy_delta"] == 0
        assert p2.health_state.value == "healthy"
        assert isinstance(session_id, str)
    finally:
        sub.detach()
