"""Runtime publication ownership: saturate a test ledger, then recover through real WAL replay."""
import asyncio
import json

import pytest

from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext, RuntimeEventNotAccepted
from agent_runtime.file_io import FileIoFactory
from agent_runtime.lacp.runtime_event_publisher import CompositeRuntimeEventPublisher
from agent_runtime.lasp_client.bridge import AgentRuntimeLaspBridge
from agent_runtime.lasp_client.client import LaspClient
from agent_runtime.lasp_client.infrastructure.managed_session_store import ManagedLaspSessionStore
from agent_runtime.lasp_client.infrastructure.sqlite_lasp_client_settings_repository import SqliteLaspClientSettingsRepository
from agent_runtime.lasp_client.models import ManagedClientSessionRecord
from agent_runtime.lasp_client.runtime_event_publisher import LaspFilteringRuntimeEventPublisher


class Wire:
    def __init__(self, gate=None):
        self.gate = gate
        self.frames = []

    async def send(self, text):
        if self.gate is not None:
            await self.gate.wait()
        self.frames.append(json.loads(text))

    async def close(self):
        pass


class Observer:
    def __init__(self):
        self.seen = []

    async def publish(self, context, kind, payload, **kwargs):
        self.seen.append(kwargs['correlation_id'])


@pytest.mark.asyncio
async def test_full_runtime_fifo_partial_fanout_and_compound_replay(tmp_path, monkeypatch):
    io = FileIoFactory.create()
    def open_client():
        store = ManagedLaspSessionStore(lambda: str(tmp_path), file_io_service=io)
        client = LaspClient(settings_repository=SqliteLaspClientSettingsRepository(lambda: str(tmp_path)),
                            session_store=store, bridge=AgentRuntimeLaspBridge())
        return store, client

    store, client = open_client()
    await store.asave_all([ManagedClientSessionRecord(
        lasp_instance_id='scene', scene_id='scene', runtime_instance_id='runtime', project_id='project',
        workspace_path=str(tmp_path), agent_id='agent', agent_name='Agent', state='waiting_input',
    )], {})
    client._ensure_loaded_sync()
    client._persist_queue = asyncio.Queue(maxsize=1)
    client._ensure_background_workers()
    monkeypatch.setattr('agent_runtime.lasp_client.client._RUNTIME_ADMISSION_TIMEOUT_SECONDS', 0.1)
    ctx = RuntimeCommunicationContext(stream_id='stream', actor_type='agent_instance', actor_id='runtime')
    disk_entered, disk_ready, wire_ready = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original_append = store.aappend_wal_records
    async def held_append(ops):
        disk_entered.set()
        await disk_ready.wait()
        return await original_append(ops)
    monkeypatch.setattr(store, 'aappend_wal_records', held_append)
    wire = client._ws = Wire(wire_ready)
    desktop, telemetry = Observer(), Observer()
    publisher = CompositeRuntimeEventPublisher(desktop, telemetry, required=LaspFilteringRuntimeEventPublisher(lambda: client))
    async def notify(text):
        await publisher.publish(ctx, 'agent.lifecycle.message', {'frontend_message': {'text': text}}, correlation_id=text)
    question = {'interaction_id': 'q', 'question': {'text': 'Choose'}, 'options': [{'id': 'yes', 'label': 'Yes'}]}
    try:
        await notify('first')
        await asyncio.wait_for(disk_entered.wait(), 2)
        await asyncio.wait_for(notify('second'), 1)  # disk still blocked; FIFO is now full
        with pytest.raises(RuntimeEventNotAccepted) as failure:
            await publisher.publish(ctx, 'agent.interaction.requested', question, correlation_id='q')
        receipt = failure.value
        assert not await receipt.retry()  # still full; no reservation or partial effect
        assert desktop.seen == telemetry.seen == ['first', 'second', 'q']
        assert client._persist_queue.qsize() == 1 and client._sessions['scene'].seq == 0
        assert not client._pending_interaction_id.get('scene') and not wire.frames
        assert not store.wal_path.exists() or not store.wal_path.read_bytes()
        question['question']['text'] = 'changed after refusal'
        disk_ready.set()
        assert await asyncio.gather(receipt.retry(), receipt.retry()) == [True, True]
        assert client._pending_interaction_id['scene'] == 'q'
        assert await client.flush_persist(3) and not wire.frames  # WAL commit != delivery or ACK
        records = [json.loads(line) for line in store.wal_path.read_text(encoding='utf-8').splitlines() if line.strip()]
        wal = [record['event'] for record in records if record['op'] == 'ev']
        assert [frame['seq'] for frame in wal] == [1, 2, 3]
        assert [f['payload'].get('content') or f['payload']['prompt'] for f in wal] == ['first', 'second', 'Choose']
        assert client._sessions['scene'].state == 'waiting_interaction' and client._acked['scene'] == 0
        wire_ready.set()
        assert await client.flush_uplink(3)
        assert [(f['type'], f.get('seq') or f.get('state')) for f in wire.frames] == [
            ('conversation.event', 1), ('conversation.event', 2), ('conversation.event', 3),
            ('instance.state_changed', 'waiting_interaction'),
        ]
        assert desktop.seen == telemetry.seen == ['first', 'second', 'q']
    finally:
        disk_ready.set()
        wire_ready.set()
        try:
            await client.aclose()
        finally:
            await io.aclose()

    # A fresh store reads only files, without sharing buffers or a Hub ACK.
    io = FileIoFactory.create()
    _, reopened = open_client()
    try:
        reopened._ensure_loaded_sync()
        replay = Wire()
        await reopened._reconcile_cursors_and_replay(replay, [])
        assert replay.frames == wal  # same event IDs, original payloads and contiguous sequence
    finally:
        await io.aclose()


@pytest.mark.asyncio
async def test_root_end_task_and_manual_complete_report_reset_online_and_offline(tmp_path):
    """Root end_task (agent_lifecycle_tool) and user_action both reset session epoch/nickname and report to Hub."""
    io = FileIoFactory.create()

    def open_client():
        store = ManagedLaspSessionStore(lambda: str(tmp_path / "reset-sync"), file_io_service=io)
        client = LaspClient(
            settings_repository=SqliteLaspClientSettingsRepository(lambda: str(tmp_path / "reset-sync")),
            session_store=store,
            bridge=AgentRuntimeLaspBridge(),
        )
        return store, client

    store, client = open_client()
    try:
        await store.asave_all(
            [
                ManagedClientSessionRecord(
                    lasp_instance_id="scene-rst",
                    scene_id="scene-rst",
                    runtime_instance_id="rt-rst",
                    project_id="proj",
                    workspace_path=str(tmp_path),
                    agent_id="assistant",
                    agent_name="Assistant",
                    nickname="待结束会话",
                    epoch=1,
                    seq=0,
                    state="executing",
                )
            ],
            {},
        )
        client._ensure_loaded_sync()
        client._ensure_background_workers()
        wire = client._ws = Wire()
        pub = LaspFilteringRuntimeEventPublisher(lambda: client)

        # 1) 非受 LASP 监管场景的根 Agent end_task：必须被过滤，不上报 Hub
        await pub.publish(
            RuntimeCommunicationContext(stream_id="stream-unmanaged", actor_type="agent_instance", actor_id="rt-unmanaged"),
            "agent.task.completed",
            {"agent_instance_id": "rt-unmanaged", "completion_source": "agent_lifecycle_tool"},
        )
        assert await client.flush_uplink(3)
        assert wire.frames == []

        # 2) 受监管场景的子 Agent 调用 end_task（agent.subagent.completed 或非根载荷）：绝不重置根会话也不上报
        await pub.publish(
            RuntimeCommunicationContext(stream_id="stream-scene-rst", actor_type="agent_instance", actor_id="child-sub-1"),
            "agent.subagent.completed",
            {"agent_instance_id": "child-sub-1", "loop_decision": "complete"},
        )
        await client.handle_runtime_event(
            runtime_instance_id="rt-rst",
            event_type="agent.task.completed",
            payload={
                "agent_instance_id": "child-sub-1",
                "completion_source": "agent_lifecycle_tool",
            },
        )
        await client.handle_runtime_event(
            runtime_instance_id="rt-rst",
            event_type="agent.task.completed",
            payload={
                "agent_instance_id": "rt-rst",
                "parent_agent_instance_id": "rt-rst",
                "completion_source": "agent_lifecycle_tool",
            },
        )
        await client.handle_runtime_event(
            runtime_instance_id="rt-rst",
            event_type="agent.task.completed",
            payload={
                "agent_instance_id": "rt-rst",
                "is_root_agent": False,
                "completion_source": "agent_lifecycle_tool",
            },
        )
        assert await client.flush_uplink(3)
        assert wire.frames == []
        assert client._sessions["scene-rst"].epoch == 1
        assert client._sessions["scene-rst"].nickname == "待结束会话"

        # 3) 仅当受 LASP 监管场景的「根 Agent」自身调用 end_task：重置 epoch/标题并上报 Hub
        await pub.publish(
            RuntimeCommunicationContext(stream_id="stream-scene-rst", actor_type="agent_instance", actor_id="rt-rst"),
            "agent.task.completed",
            {
                "agent_instance_id": "rt-rst",
                "completion_source": "agent_lifecycle_tool",
                "completion_summary": "done",
            },
        )
        assert await client.flush_uplink(3)
        reset_frames = [f for f in wire.frames if f.get("type") == "instance.reset_completed"]
        assert len(reset_frames) == 1
        assert reset_frames[0]["previous_epoch"] == 1
        assert reset_frames[0]["new_epoch"] == 2
        assert reset_frames[0]["state"] == "idle_empty"
        assert reset_frames[0]["clear_nickname"] is True
        assert reset_frames[0]["reason"] == "agent_lifecycle_tool"
        assert client._sessions["scene-rst"].epoch == 2
        assert client._sessions["scene-rst"].seq == 0
        assert client._sessions["scene-rst"].nickname is None

        # Offline root end_task still advances and persists new epoch/empty title across cold reload.
        client._ws = None
        await client.on_rest_user_message_submitted(
            runtime_instance_id="rt-rst",
            user_text="离线第二轮",
            client_message_id=None,
            attachments=(),
            message_metadata={},
            submission_result=type("Submission", (), {"queued_for_later": False})(),
        )
        await pub.publish(
            RuntimeCommunicationContext(stream_id="stream-scene-rst", actor_type="agent_instance", actor_id="rt-rst"),
            "agent.task.completed",
            {
                "agent_instance_id": "rt-rst",
                "completion_source": "agent_lifecycle_tool",
                "completion_summary": "offline done",
            },
        )
        assert client._sessions["scene-rst"].epoch == 3
        assert client._sessions["scene-rst"].seq == 0
        assert "scene-rst" not in client._buffered_events
    finally:
        await client.aclose()
        await io.aclose()

    io2 = FileIoFactory.create()
    _, reopened = open_client()
    try:
        reopened._ensure_loaded_sync()
        assert reopened._sessions["scene-rst"].epoch == 3
        assert reopened._sessions["scene-rst"].state == "idle_empty"
        assert reopened._sessions["scene-rst"].nickname is None
        replay = Wire()
        await reopened._reconcile_cursors_and_replay(replay, [])
        assert replay.frames == []
    finally:
        await io2.aclose()
