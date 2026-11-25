import asyncio
import threading
import time
from pathlib import Path

import pytest

from agent_runtime.file_io import (
    AppendChannelConfig,
    BackpressurePolicy,
    BackpressureRejectedError,
    BackpressureTimeoutError,
    CallContext,
    Durability,
    FileIoClosedError,
    FileIoConfig,
    FileIoFactory,
    SizeRotationPolicy,
)
from agent_runtime.file_io.infrastructure import append_engine


def test_append_durability_modes_and_lazy_serialization(tmp_path: Path) -> None:
    async def run() -> None:
        main_tid = threading.get_ident()
        seen_threads: list[tuple[int, str]] = []
        target = tmp_path / "logs" / "lazy.log"

        async with FileIoFactory.create(FileIoConfig()) as fio:
            ch = await fio.open_append_channel(
                target,
                AppendChannelConfig(
                    channel_id="lazy-ch",
                    durability=Durability.BUFFERED,
                    buffer_size_bytes=4096,
                    flush_interval_ms=10,
                ),
            )
            ack = ch.try_append(
                lambda: (
                    seen_threads.append((threading.get_ident(), threading.current_thread().name)),
                    b"lazy-line-1\n",
                )[1]
            )
            assert ack.accepted is True
            assert ack.dropped is False

            receipt_sync = await ch.append(b"sync-line-2\n", durability_override=Durability.GROUP_SYNC)
            assert receipt_sync.synced is True

            receipt_atomic = await ch.append(b"atomic-line-3\n", durability_override=Durability.STRICT_ATOMIC)
            assert receipt_atomic.synced is True

            await ch.flush()
            snap = ch.metrics_snapshot()
            assert snap.records_written_total == 3

        assert seen_threads
        assert seen_threads[0][0] != main_tid
        assert seen_threads[0][1].startswith("fio-append-")
        content = target.read_text(encoding="utf-8")
        assert content == "lazy-line-1\nsync-line-2\natomic-line-3\n"

    asyncio.run(run())


def test_append_100_concurrent_group_commit(tmp_path: Path) -> None:
    async def run() -> None:
        target = tmp_path / "group_commit.jsonl"
        async with FileIoFactory.create(FileIoConfig()) as fio:
            ch = await fio.open_append_channel(
                target,
                AppendChannelConfig(
                    channel_id="gc-100",
                    durability=Durability.GROUP_SYNC,
                    buffer_size_bytes=64 * 1024,
                    max_pending_buffers=16,
                    flush_interval_ms=20,
                    group_commit_window_ms=15,
                ),
            )

            async def worker(idx: int) -> int:
                receipt = await ch.append(
                    f"line-{idx:03d}\n".encode("utf-8"),
                    ctx=CallContext(caller_id=f"agent-{idx}"),
                )
                assert receipt.synced is True
                return receipt.group_commit_batch_size

            batch_sizes = await asyncio.gather(*(worker(i) for i in range(100)))
            snap = fio.telemetry.snapshot()
            ch_snap = ch.metrics_snapshot()
            assert ch_snap.records_written_total == 100
            assert ch_snap.fsync_count_total < 100
            assert snap.append_group_commit_ratio > 1.0
            assert max(batch_sizes) > 1

        lines = set(target.read_text(encoding="utf-8").splitlines())
        assert lines == {f"line-{i:03d}" for i in range(100)}

    asyncio.run(run())


def test_append_backpressure_policies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gate = threading.Event()
    first_write_entered = threading.Event()
    orig_write_chunks_all = append_engine._write_chunks_all

    def gated_write(fd: int, chunks: list[bytes]) -> int:
        first_write_entered.set()
        gate.wait(timeout=5.0)
        return orig_write_chunks_all(fd, chunks)

    monkeypatch.setattr(append_engine, "_write_chunks_all", gated_write)

    async def run() -> None:
        async with FileIoFactory.create(FileIoConfig()) as fio:
            # 1. DROP_NEWEST
            ch_drop_new = await fio.open_append_channel(
                tmp_path / "drop_new.log",
                AppendChannelConfig(
                    channel_id="drop-new",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.DROP_NEWEST,
                    buffer_size_bytes=16,
                    max_pending_buffers=1,
                    flush_interval_ms=10,
                ),
            )
            # Batch 1 spills immediately and blocks inside writer on gated_write
            assert ch_drop_new.try_append(b"0123456789abcdef").accepted is True
            assert first_write_entered.wait(timeout=2.0)
            # Batch 2 fills ready_queue (capacity=1)
            assert ch_drop_new.try_append(b"1111111111111111").accepted is True
            # Small item fits in active buffer without spilling
            assert ch_drop_new.try_append(b"22222222").accepted is True
            # Next spill exceeds max_pending_buffers=1 -> DROP_NEWEST
            ack_dropped = ch_drop_new.try_append(b"3333333333333333")
            assert ack_dropped.accepted is False
            assert ack_dropped.dropped is True

            with pytest.raises(BackpressureRejectedError):
                await ch_drop_new.append(b"4444444444444444")

            snap = fio.telemetry.snapshot()
            assert snap.append_dropped_total.get("drop-new:drop_newest", 0) >= 2

            # 2. DROP_OLDEST
            ch_drop_old = await fio.open_append_channel(
                tmp_path / "drop_old.log",
                AppendChannelConfig(
                    channel_id="drop-old",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.DROP_OLDEST,
                    buffer_size_bytes=16,
                    max_pending_buffers=1,
                    flush_interval_ms=10,
                ),
            )
            assert ch_drop_old.try_append(b"AAAAAAAAAAAAAAAA").accepted is True
            time.sleep(0.03)
            assert ch_drop_old.try_append(b"BBBBBBBBBBBBBBBB").accepted is True
            ack_latest = ch_drop_old.try_append(b"CCCCCCCCCCCCCCCC")
            assert ack_latest.accepted is True
            assert fio.telemetry.snapshot().append_dropped_total.get("drop-old:drop_oldest", 0) >= 1

            # 3. WAIT_WITH_TIMEOUT
            ch_wait = await fio.open_append_channel(
                tmp_path / "wait_timeout.log",
                AppendChannelConfig(
                    channel_id="wait-to",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.WAIT_WITH_TIMEOUT,
                    buffer_size_bytes=16,
                    max_pending_buffers=1,
                    flush_interval_ms=10,
                    wait_timeout_ms=60,
                ),
            )
            await ch_wait.append(b"1111111111111111")
            await asyncio.sleep(0.02)
            await ch_wait.append(b"2222222222222222")
            with pytest.raises(BackpressureTimeoutError):
                await ch_wait.append(b"3333333333333333")

            # 4. BLOCK_ASYNC unblocks once writer releases
            ch_block = await fio.open_append_channel(
                tmp_path / "block_async.log",
                AppendChannelConfig(
                    channel_id="block-async",
                    durability=Durability.GROUP_SYNC,
                    backpressure=BackpressurePolicy.BLOCK_ASYNC,
                    buffer_size_bytes=16,
                    max_pending_buffers=1,
                    flush_interval_ms=10,
                    group_commit_window_ms=0,
                ),
            )
            t1 = asyncio.create_task(ch_block.append(b"XXXXXXXXXXXXXXXX"))
            t2 = asyncio.create_task(ch_block.append(b"YYYYYYYYYYYYYYYY"))
            t3 = asyncio.create_task(ch_block.append(b"ZZZZZZZZZZZZZZZZ"))
            await asyncio.sleep(0.03)
            gate.set()
            r1, r2, r3 = await asyncio.gather(t1, t2, t3)
            assert r1.synced and r2.synced and r3.synced

    asyncio.run(run())


def test_append_size_rotation_and_close_semantics(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "app.log"
        async with FileIoFactory.create(FileIoConfig()) as fio:
            ch = await fio.open_append_channel(
                log_path,
                AppendChannelConfig(
                    channel_id="rotate-ch",
                    durability=Durability.GROUP_SYNC,
                    backpressure=BackpressurePolicy.BLOCK_ASYNC,
                    buffer_size_bytes=64,
                    flush_interval_ms=5,
                    group_commit_window_ms=0,
                    rotation=SizeRotationPolicy(max_bytes=100, backup_count=3),
                ),
            )
            payloads = [f"rec-{i:03d}-{'x' * 30}\n".encode("utf-8") for i in range(25)]
            await asyncio.gather(*(ch.append(p) for p in payloads))
            await ch.flush()
            snap = ch.metrics_snapshot()
            assert snap.rotation_count_total >= 1
            assert snap.records_written_total == 25

            await ch.aclose()
            with pytest.raises(FileIoClosedError):
                ch.try_append(b"after-close\n")
            with pytest.raises(FileIoClosedError):
                await ch.append(b"after-close\n")

        # Total files should not exceed active + 3 backups
        rotated_files = list(tmp_path.glob("app.log*"))
        assert len(rotated_files) <= 4
        assert not (tmp_path / "app.log.4").exists()

    asyncio.run(run())


def test_append_buffered_tight_loop_yields_event_loop(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "tight_buffered.log"
        max_lag_ms = 0.0
        stop_watch = False

        async def lag_sampler() -> None:
            nonlocal max_lag_ms
            while not stop_watch:
                t0 = time.perf_counter()
                await asyncio.sleep(0.01)
                lag = max(0.0, (time.perf_counter() - t0 - 0.01) * 1000.0)
                if lag > max_lag_ms:
                    max_lag_ms = lag

        async with FileIoFactory.create(FileIoConfig()) as fio:
            ch = await fio.open_append_channel(
                log_path,
                AppendChannelConfig(
                    channel_id="tight-buf",
                    durability=Durability.BUFFERED,
                    backpressure=BackpressurePolicy.BLOCK_ASYNC,
                    buffer_size_bytes=64 * 1024,
                    flush_interval_ms=10,
                ),
            )
            watcher = asyncio.create_task(lag_sampler())
            try:
                payload = b"event-line-payload-0123456789abcdef\n"
                for _ in range(10_000):
                    await ch.append(payload)
                await ch.flush()
                assert ch.metrics_snapshot().records_written_total == 10_000
            finally:
                stop_watch = True
                await watcher

        assert max_lag_ms < 100.0

    asyncio.run(run())
