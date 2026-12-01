"""Tests for Hub runtime monitoring stages, O(1) perf_snapshot, LaspHubPerfProbe & RuntimePerfMonitor wiring."""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_runtime.config import ConfigRegistry
from agent_runtime.file_io import FileIoFactory
from agent_runtime.infrastructure.runtime_perf_monitor import RuntimePerfMonitor
from agent_runtime.infrastructure.runtime_perf_probes import LaspHubPerfProbe
from agent_runtime.infrastructure.runtime_resource_stages import (
    LASP_HUB_DISPATCH_STATES,
    LASP_HUB_FRAME_BUCKETS,
    LASP_HUB_RPC_OUTCOMES,
    ResourceStage,
    ResourceStageSubscription,
)
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.attachment_storage import LaspHubAttachmentStorage
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_settings_repository import (
    SqliteLaspHubSettingsRepository,
)
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_store_repository import (
    SqliteLaspHubStoreRepository,
)
from agent_runtime.lasp_hub.lasp_hub_service import LaspHubService, LaspRpcError
from agent_runtime.lasp_hub.models import HubPendingDispatch, ManagedLaspInstance
from agent_runtime.perf_monitor import PerfHealthState
from agent_runtime.sqlite_engine import SqliteEngineFactory


@pytest.mark.asyncio
async def test_hub_perf_snapshot_zero_io_zero_pii_and_records_real_stages(tmp_path: Path, monkeypatch) -> None:
    sub = ResourceStageSubscription()
    cfg = LaspHubConfig(data_dir=str(tmp_path), shard_max_bytes=512, retention_max_shards=2)
    store = SqliteLaspHubStoreRepository(lambda: str(tmp_path), config_accessor=lambda: cfg)
    service = LaspHubService(
        settings_repository=SqliteLaspHubSettingsRepository(lambda: str(tmp_path)),
        store_repository=store,
        attachment_storage=LaspHubAttachmentStorage(lambda: str(tmp_path)),
        config_accessor=lambda: cfg,
    )
    service._ensure_target_delivery_running = lambda _target: None
    try:
        inst = ManagedLaspInstance(
            "secret-inst-id-123", "secret-client-id-456", "spread-ai", "coder", "Coder",
            "C:/secret-workspace-path", state="waiting_input",
        )
        store.upsert_instance(inst)
        await service.submit_composer_message(
            content="super secret business payload text",
            target_instance_id="secret-inst-id-123",
        )

        # Trigger conversation event ingest + shard dedupe/write/read/aggregate/prune
        fake_session = SimpleNamespace(client_id="secret-client-id-456")
        sent_frames: list[dict] = []

        async def send_frame(frame: dict) -> None:
            sent_frames.append(frame)

        await service._handle_conversation_event(
            fake_session,  # type: ignore[arg-type]
            {
                "type": "conversation.event",
                "instance_id": "secret-inst-id-123",
                "epoch": 1,
                "seq": 1,
                "payload": {"kind": "assistant_message", "content": "secret reply " + ("y" * 240)},
            },
            send_frame,
        )
        # Duplicate + rolled write
        await service._handle_conversation_event(
            fake_session,  # type: ignore[arg-type]
            {
                "type": "conversation.event",
                "instance_id": "secret-inst-id-123",
                "epoch": 1,
                "seq": 2,
                "payload": {"kind": "assistant_message", "content": "secret reply 2 " + ("z" * 240)},
            },
            send_frame,
        )
        await service.router_get_context_snapshot()
        await asyncio.to_thread(store.prune_if_needed)

        # Snapshot must never touch SQL or filesystem
        with monkeypatch.context() as mp:
            def forbidden(*_a, **_kw):
                raise AssertionError("perf_snapshot touched DB or filesystem")

            for attr in ("_query_state_rows", "_write_state", "_scan_shards_disk", "_list_shards"):
                mp.setattr(store, attr, forbidden)
            snap = service.perf_snapshot()

        assert snap["dispatch_depth"] >= 1
        assert snap["dispatch.queue_depth.queued_send"] >= 1
        for s in LASP_HUB_DISPATCH_STATES:
            assert f"dispatch.queue_depth.{s}" in snap
        for o in LASP_HUB_RPC_OUTCOMES:
            assert f"rpc_outcome.{o}" in snap
        for b in LASP_HUB_FRAME_BUCKETS:
            assert f"frames_received.{b}" in snap
        assert snap["shard_count"] >= 1

        serialized = repr(snap)
        for sensitive in (
            "secret-inst-id-123",
            "secret-client-id-456",
            "secret-workspace-path",
            "super secret business payload",
            "secret reply",
        ):
            assert sensitive not in serialized

        stage_snap = sub.snapshot()["stages"]
        for required_stage in (
            ResourceStage.LASP_HUB_DISPATCH_LOCK_WAIT,
            ResourceStage.LASP_HUB_MESSAGE_INGEST,
            ResourceStage.LASP_HUB_EVENT_ACK_LAG,
            ResourceStage.LASP_HUB_SHARD_DEDUPE,
            ResourceStage.LASP_HUB_SHARD_WRITE,
            ResourceStage.LASP_HUB_SHARD_READ,
            ResourceStage.LASP_HUB_SHARD_CONTEXT_AGGREGATE,
            ResourceStage.LASP_HUB_SHARD_PRUNE,
        ):
            assert stage_snap[required_stage.value]["finished"] >= 1, required_stage.value
    finally:
        sub.detach()
        await service.close()


def test_lasp_hub_perf_probe_health_transitions_and_deltas() -> None:
    payload: dict[str, int] = {
        "dispatch_depth": 1,
        "dispatch_capacity": 100,
        "dispatch.oldest_age_ms_max": 500,
        "change_jobs_inflight": 1,
        "change_slots_max": 32,
        "rpc_outcome.timeout": 0,
        "sse_unconfirmed_total": 0,
        "shard_prune_skipped_lease_total": 0,
        "shard_rolls_total": 2,
        "shard_pruned_total": 1,
    }
    probe = LaspHubPerfProbe(lambda: payload)
    first = probe.collect_snapshot()
    assert first.health_state == PerfHealthState.HEALTHY
    assert first.gauges["shard_rolls_delta"] == 2

    payload["dispatch_depth"] = 80
    payload["rpc_outcome.timeout"] = 2
    degraded = probe.collect_snapshot()
    assert degraded.health_state == PerfHealthState.DEGRADED
    assert degraded.gauges["rpc_outcome_timeout_delta"] == 2

    payload["dispatch_depth"] = 100
    overloaded = probe.collect_snapshot()
    assert overloaded.health_state == PerfHealthState.OVERLOADED
    assert overloaded.gauges["rpc_outcome_timeout_delta"] == 0


@pytest.mark.asyncio
async def test_runtime_perf_monitor_mounts_lasp_hub_probe(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("SPREAD_AI_BACKEND_PERF_LOG", str(tmp_path / "logs" / "backend-performance.jsonl"))
    engine = SqliteEngineFactory.create()
    engine.start()
    file_io = FileIoFactory.create()
    cfg = SimpleNamespace(
        agent_runtime_service=SimpleNamespace(service_environment="test"),
        agent_runtime=SimpleNamespace(data_dir=str(tmp_path / "agent-runtime")),
    )
    monitor = RuntimePerfMonitor.mount(
        file_io=file_io,
        sqlite_engine=engine,
        event_hub_snapshot=lambda: {},
        runtime_config=lambda: cfg,
        task_registry=get_runtime_task_registry(),
        lasp_hub_snapshot=lambda: {"dispatch_depth": 0, "dispatch_capacity": 64},
    )
    try:
        assert monitor.failures == {}
        assert monitor.hub is not None
        assert "lasp_hub" in monitor.hub.list_probes()
    finally:
        await monitor.aclose()
        await file_io.aclose()
        await engine.aclose()
