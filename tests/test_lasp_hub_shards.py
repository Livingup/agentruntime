"""F4: LASP Hub sharded message store integration with sqlite_engine, indexed dedupe, recoverable counts & roll prune."""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path
import sqlite3
import threading

import pytest

from agent_runtime.infrastructure.sqlite_maintenance import get_sqlite_maintenance_coordinator
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_store_repository import (
    SqliteLaspHubStoreRepository,
)
from agent_runtime.lasp_hub.models import HubGroupMessage, ManagedLaspInstance
from agent_runtime.sqlite_engine import SqliteEngineFactory


def _make_inst(iid: str, epoch: int = 1) -> ManagedLaspInstance:
    return ManagedLaspInstance(
        instance_id=iid,
        client_id="cli-1",
        client_type="spread-ai",
        agent_id="coder",
        agent_name="Coder",
        workspace_path="G:/repo",
        nickname=iid,
        active_epoch=epoch,
        acked_seq=0,
        state="waiting_input",
    )


def _make_msg(
    entry_id: str,
    iid: str = "inst-1",
    *,
    epoch: int = 1,
    seq: int | None = 1,
    content: str = "x" * 240,
    interaction_id: str | None = None,
) -> HubGroupMessage:
    return HubGroupMessage(
        entry_id=entry_id,
        role="interaction" if interaction_id else "assistant",
        kind="interaction_request" if interaction_id else "assistant_message",
        source="agent",
        content=content,
        created_at="2026-12-01T00:00:00Z",
        instance_id=iid,
        client_id="cli-1",
        client_type="spread-ai",
        workspace_path="G:/repo",
        agent_name="Coder",
        nickname=iid,
        epoch=epoch,
        seq=seq,
        interaction_id=interaction_id,
    )


@pytest.mark.asyncio
async def test_f4_engine_routed_reads_indexed_dedupe_and_recoverable_counts(tmp_path: Path, monkeypatch) -> None:
    engine = SqliteEngineFactory.create()
    engine.start()
    cfg = LaspHubConfig(data_dir=str(tmp_path), shard_max_bytes=512, retention_max_shards=32)
    store = SqliteLaspHubStoreRepository(
        lambda: str(tmp_path), config_accessor=lambda: cfg, sqlite_engine=engine,
    )
    try:
        inst1 = _make_inst("inst-1", epoch=1)
        inst2 = _make_inst("inst-2", epoch=1)
        await asyncio.to_thread(store.upsert_instance, inst1)
        await asyncio.to_thread(store.upsert_instance, inst2)

        for i in range(1, 25):
            iid = "inst-1" if i % 2 == 1 else "inst-2"
            inter = "int-old" if i == 1 else None
            inserted, order_ns = await asyncio.to_thread(
                store.append_group_message_with_order,
                _make_msg(f"m-{i}", iid, seq=i, interaction_id=inter),
            )
            assert inserted is True and isinstance(order_ns, int)

        shards = await asyncio.to_thread(store._list_shards)
        assert len(shards) >= 8

        # Verify ZERO calls fall back to legacy _read_shard when sqlite_engine is active
        legacy_shard_reads: list[Path] = []
        mp_spy = monkeypatch
        orig_legacy = store._read_shard

        def spy_legacy_read(path, fn):
            legacy_shard_reads.append(path)
            return orig_legacy(path, fn)

        with mp_spy.context() as mp:
            mp.setattr(store, "_read_shard", spy_legacy_read)
            page = await asyncio.to_thread(store.list_active_group_messages_page, limit=50)
            assert len(page.messages) == 24
            assert all(m.order_ns is not None for m in page.messages)
            assert await asyncio.to_thread(store.find_interaction_message, "inst-1", 1, "int-old") is not None
            recent = await asyncio.to_thread(
                store.list_recent_active_instance_messages, [inst1, inst2], top_instances=2, per_instance_limit=3,
            )
            assert len(recent) == 2
            page2 = await asyncio.to_thread(store.list_instance_epoch_messages_page, "inst-1", 1, limit=20)
            assert len(page2.messages) == 12
        assert legacy_shard_reads == []

        snap = store.shard_perf_snapshot()
        assert snap["sealed_readers_active"] >= len(shards) - 1
        sealed_db_ids = [db_id for db_id in engine._sealed if db_id.startswith("lasp_hub_messages:sealed:")]
        assert len(sealed_db_ids) >= len(shards) - 1
        assert any(engine.database_metrics_snapshot(db_id).reads_total >= 1 for db_id in sealed_db_ids)

        # Indexed dedupe + O(1) counts must NOT call _query_shard_rows at all
        shard_read_calls: list[str] = []
        orig_query_shard = store._query_shard_rows

        def spy_query_shard(path, sql, params=(), *, operation, **kw):
            shard_read_calls.append(operation)
            return orig_query_shard(path, sql, params, operation=operation, **kw)

        with monkeypatch.context() as mp:
            mp.setattr(store, "_query_shard_rows", spy_query_shard)
            dup_inserted = await asyncio.to_thread(
                store.append_group_message,
                _make_msg("m-1", "inst-1", seq=1, content="duplicate"),
            )
            counts = await asyncio.to_thread(store.count_active_instance_messages, [inst1, inst2])
        assert dup_inserted is False
        assert shard_read_calls == []
        assert counts == {"inst-1": 12, "inst-2": 12}
        assert store.shard_perf_snapshot()["shard_dedupe_hits_total"] == 1

        # Crash-recovery: wipe index tables & reopen repository -> counts and dedupe recover cleanly
        await asyncio.to_thread(store.close)
        state_db = tmp_path / "lasp_hub_state.db"
        conn = sqlite3.connect(state_db)
        try:
            conn.execute("DELETE FROM lasp_message_entry_index")
            conn.execute("DELETE FROM lasp_shard_message_counts")
            conn.execute("DELETE FROM lasp_shard_index_meta")
            conn.commit()
        finally:
            conn.close()

        reopened = SqliteLaspHubStoreRepository(
            lambda: str(tmp_path), config_accessor=lambda: cfg, sqlite_engine=engine,
        )
        try:
            recovered_counts = await asyncio.to_thread(reopened.count_active_instance_messages, [inst1, inst2])
            assert recovered_counts == {"inst-1": 12, "inst-2": 12}
            assert await asyncio.to_thread(
                reopened.append_group_message, _make_msg("m-1", "inst-1", seq=1),
            ) is False
        finally:
            await asyncio.to_thread(reopened.close)
    finally:
        if not store._closed:
            await asyncio.to_thread(store.close)
        await engine.aclose()


@pytest.mark.asyncio
async def test_f4_roll_triggered_prune_closes_sealed_readers_and_reports_lease_skip(
    tmp_path: Path, caplog,
) -> None:
    engine = SqliteEngineFactory.create()
    engine.start()
    cfg = LaspHubConfig(data_dir=str(tmp_path), shard_max_bytes=512, retention_max_shards=3)
    store = SqliteLaspHubStoreRepository(
        lambda: str(tmp_path), config_accessor=lambda: cfg, sqlite_engine=engine,
    )
    try:
        inst = _make_inst("inst-roll", epoch=1)
        await asyncio.to_thread(store.upsert_instance, inst)
        for i in range(1, 15):
            assert await asyncio.to_thread(
                store.append_group_message, _make_msg(f"r-{i}", "inst-roll", seq=i),
            ) is True
            # Read across all shards after each append to force SealedReaderHandle registrations
            await asyncio.to_thread(store.list_active_group_messages_page, limit=50)

        shards = await asyncio.to_thread(store._list_shards)
        assert len(shards) <= 3
        snap = store.shard_perf_snapshot()
        assert snap["shard_rolls_total"] >= 3
        assert snap["shard_pruned_total"] >= 1
        assert snap["shard_count"] == len(shards)

        # Hold maintenance lease on oldest shard while pruning with retention_max_shards=1
        oldest = shards[0].resolve()
        lease_entered = threading.Event()
        lease_release = threading.Event()

        def hold_lease() -> None:
            with get_sqlite_maintenance_coordinator().maintenance_lease(oldest, timeout_seconds=5.0) as acquired:
                assert acquired
                lease_entered.set()
                lease_release.wait(timeout=5.0)

        t = threading.Thread(target=hold_lease, daemon=True)
        t.start()
        assert lease_entered.wait(timeout=2.0)
        try:
            tight_cfg = LaspHubConfig(data_dir=str(tmp_path), shard_max_bytes=512, retention_max_shards=1)
            store._config_accessor = lambda: tight_cfg
            with caplog.at_level(logging.WARNING):
                await asyncio.to_thread(store.prune_if_needed)
            assert oldest.exists()
            assert store.shard_perf_snapshot()["shard_prune_skipped_lease_total"] >= 1
            assert "maintenance lease busy" in caplog.text
        finally:
            lease_release.set()
            t.join(timeout=2.0)
    finally:
        await asyncio.to_thread(store.close)
        await engine.aclose()


@pytest.mark.asyncio
async def test_f4_historical_shard_with_leftover_wal_is_sealed_before_reader_registration(tmp_path: Path) -> None:
    import json
    import shutil

    shards_dir = tmp_path / "messages"
    shards_dir.mkdir(parents=True, exist_ok=True)
    old_shard = shards_dir / "lasp_hub_messages-00000000000000000001-aaaaaaaa.db"
    new_shard = shards_dir / "lasp_hub_messages-00000000000000000002-bbbbbbbb.db"

    from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_store_repository import _init_message_schema

    staging = tmp_path / "staging.db"
    w = sqlite3.connect(str(staging), isolation_level=None)
    try:
        w.execute("PRAGMA journal_mode=WAL")
        w.execute("PRAGMA wal_autocheckpoint=0")
        _init_message_schema(w)
        w.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        msg = _make_msg("wal-1", "inst-wal", seq=1, content="from-wal")
        w.execute(
            "INSERT INTO lasp_group_messages (entry_id, instance_id, epoch, seq, order_ns, created_at, payload_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("wal-1", "inst-wal", 1, 1, 100, msg.created_at, json.dumps(msg.to_dict())),
        )
        shutil.copy2(staging, old_shard)
        shutil.copy2(Path(f"{staging}-wal"), Path(f"{old_shard}-wal"))
        if Path(f"{staging}-shm").exists():
            shutil.copy2(Path(f"{staging}-shm"), Path(f"{old_shard}-shm"))
    finally:
        w.close()
    assert Path(f"{old_shard}-wal").is_file() and Path(f"{old_shard}-wal").stat().st_size > 0

    w2 = sqlite3.connect(str(new_shard))
    try:
        _init_message_schema(w2)
        w2.commit()
    finally:
        w2.close()

    engine = SqliteEngineFactory.create()
    engine.start()
    cfg = LaspHubConfig(data_dir=str(tmp_path), retention_max_shards=8)
    store = SqliteLaspHubStoreRepository(
        lambda: str(tmp_path), config_accessor=lambda: cfg, sqlite_engine=engine,
    )
    try:
        await asyncio.to_thread(store.upsert_instance, _make_inst("inst-wal", epoch=1))
        page = await asyncio.to_thread(store.list_active_group_messages_page, limit=10)
        assert [m.content for m in page.messages] == ["from-wal"]
        assert not Path(f"{old_shard}-wal").exists()
    finally:
        await asyncio.to_thread(store.close)
        await engine.aclose()
