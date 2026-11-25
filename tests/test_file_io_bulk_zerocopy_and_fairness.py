import asyncio
import os
import socket
import threading
import time
from pathlib import Path

import pytest

from agent_runtime.file_io import (
    AppendChannelConfig,
    CallContext,
    Durability,
    FileIoConfig,
    FileIoFactory,
    PoolConfig,
    ReadCacheConfig,
)
from agent_runtime.file_io.infrastructure import point_store


def test_bulk_scanner_iter_stream_and_mmap(tmp_path: Path) -> None:
    sub = tmp_path / "a" / "b"
    sub.mkdir(parents=True)
    (tmp_path / "root.txt").write_bytes(b"root-data")
    (tmp_path / "a" / "mid.log").write_bytes(b"mid-data")
    large = sub / "large.bin"
    payload = b"0123456789ABCDEF" * 4096
    large.write_bytes(payload)

    async def run() -> None:
        main_tid = threading.get_ident()
        async with FileIoFactory.create(FileIoConfig()) as fio:
            # iter_dir with max_depth=1
            shallow_names: list[str] = []
            async for batch in fio.iter_dir(tmp_path, max_depth=1, batch_size=2):
                shallow_names.extend(item.name for item in batch)
            assert "root.txt" in shallow_names
            assert "mid.log" in shallow_names
            assert "large.bin" not in shallow_names

            # predicate filter
            bin_paths: list[str] = []
            async for batch in fio.iter_dir(
                tmp_path,
                predicate=lambda entry: entry.is_file and entry.name.endswith(".bin"),
            ):
                bin_paths.extend(entry.path for entry in batch)
            assert len(bin_paths) == 1

            # stream_read
            streamed = bytearray()
            async for chunk in fio.stream_read(large, chunk_size=4096):
                streamed.extend(chunk)
            assert bytes(streamed) == payload

            # controlled readonly mmap executed in worker thread
            async with fio.open_readonly_mmap(large) as mm:
                assert mm.size == len(payload)
                assert await mm.read_slice(16, 16) == b"0123456789ABCDEF"
                assert await mm.find(b"ABCDEF", start=10) == 10
                assert threading.get_ident() == main_tid

    asyncio.run(run())


def test_zerocopy_fast_copy_and_send_to_socket(tmp_path: Path) -> None:
    src = tmp_path / "source.bin"
    dst = tmp_path / "nested" / "copied.bin"
    data = b"zerocopy-payload-" * 1024
    src.write_bytes(data)

    async def run() -> None:
        async with FileIoFactory.create(FileIoConfig()) as fio:
            res = await fio.fast_copy(src, dst)
            assert res.bytes_copied == len(data)
            assert dst.read_bytes() == data
            assert res.mode in ("reflink", "copy_file_range", "buffered")

            s1, s2 = socket.socketpair()
            try:
                s2.settimeout(2.0)

                async def drain_receiver() -> bytes:
                    received = bytearray()

                    def _recv_loop() -> bytes:
                        while len(received) < len(data):
                            chunk = s2.recv(65536)
                            if not chunk:
                                break
                            received.extend(chunk)
                        return bytes(received)

                    return await asyncio.get_running_loop().run_in_executor(None, _recv_loop)

                recv_task = asyncio.create_task(drain_receiver())
                sent = await fio.send_to_socket(src, s1)
                assert sent == len(data)
                assert await recv_task == data
            finally:
                s1.close()
                s2.close()

            snap = fio.telemetry.snapshot()
            assert snap.zerocopy_bytes_total.get(res.mode, 0) >= len(data)
            assert snap.zerocopy_bytes_total.get("sendfile", 0) >= len(data)

    asyncio.run(run())


def test_fair_scheduler_prevents_noisy_neighbor_starvation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    noisy_files = [tmp_path / f"noisy_{i}.txt" for i in range(12)]
    for nf in noisy_files:
        nf.write_bytes(b"noisy")
    normal_files = [tmp_path / f"normal_{i}.txt" for i in range(4)]
    for nf in normal_files:
        nf.write_bytes(b"normal")

    noisy_hold = threading.Event()
    noisy_active_started = threading.Event()
    noisy_started_count = {"n": 0}
    lock = threading.Lock()
    orig_read_sync = point_store.PointStore._read_sync

    def gated_read(self, path, offset, length, use_cache):
        if Path(path).name.startswith("noisy_"):
            with lock:
                noisy_started_count["n"] += 1
                if noisy_started_count["n"] >= 3:
                    noisy_active_started.set()
            noisy_hold.wait(timeout=3.0)
        return orig_read_sync(self, path, offset, length, use_cache)

    monkeypatch.setattr(point_store.PointStore, "_read_sync", gated_read)

    async def run() -> None:
        cfg = FileIoConfig(
            pools=PoolConfig(
                fast_max_workers=4,
                fast_max_pending=128,
                per_caller_fast_soft_cap=2,
            ),
            read_cache=ReadCacheConfig(enabled=False),
        )
        async with FileIoFactory.create(cfg) as fio:
            completion_order: list[str] = []

            async def noisy_job(i: int) -> None:
                await fio.read(noisy_files[i], ctx=CallContext(caller_id="noisy"))
                completion_order.append(f"noisy-{i}")

            async def normal_job(i: int) -> None:
                await fio.read(normal_files[i], ctx=CallContext(caller_id=f"normal-{i}"))
                completion_order.append(f"normal-{i}")

            # Launch 12 noisy jobs on distinct paths first: 4 fill global_cap initially, 8 queue behind
            noisy_tasks = [asyncio.create_task(noisy_job(i)) for i in range(12)]
            for _ in range(100):
                if noisy_active_started.is_set():
                    break
                await asyncio.sleep(0.005)
            assert noisy_active_started.is_set()

            # Launch 4 normal jobs after noisy jobs are queued
            normal_tasks = [asyncio.create_task(normal_job(i)) for i in range(4)]
            await asyncio.sleep(0.01)

            # Release noisy jobs -> normal callers must preempt noisy's queued backlog
            noisy_hold.set()
            await asyncio.gather(*normal_tasks)
            normal_indices = [completion_order.index(f"normal-{i}") for i in range(4)]
            await asyncio.gather(*noisy_tasks)

            assert max(normal_indices) < len(completion_order) - 4

    asyncio.run(run())


def test_100_concurrent_mixed_workload_and_event_loop_responsiveness(tmp_path: Path) -> None:
    hotspot = tmp_path / "shared_config.json"
    hotspot.write_bytes(b'{"version": 1}')
    old_ns = time.time_ns() - 10_000_000_000
    os.utime(hotspot, ns=(old_ns, old_ns))

    async def run() -> None:
        max_lag_ms = 0.0
        stop_monitor = False

        async def lag_sampler() -> None:
            nonlocal max_lag_ms
            while not stop_monitor:
                t0 = time.perf_counter()
                await asyncio.sleep(0.01)
                lag_ms = max(0.0, (time.perf_counter() - t0 - 0.01) * 1000.0)
                if lag_ms > max_lag_ms:
                    max_lag_ms = lag_ms

        sampler_task = asyncio.create_task(lag_sampler())
        try:
            async with FileIoFactory.create(FileIoConfig()) as fio:
                channel = await fio.open_append_channel(
                    tmp_path / "events.jsonl",
                    AppendChannelConfig(
                        channel_id="mix-append",
                        durability=Durability.GROUP_SYNC,
                        flush_interval_ms=10,
                        group_commit_window_ms=5,
                    ),
                )

                async def agent_worker(idx: int) -> None:
                    ctx = CallContext(caller_id=f"agent-{idx:03d}", trace_id=f"tr-{idx:03d}")
                    r_hot = await fio.read(hotspot, ctx=ctx)
                    assert r_hot.data == b'{"version": 1}'

                    agent_file = tmp_path / f"work/file_{idx:03d}.txt"
                    wr = await fio.atomic_write(
                        agent_file,
                        f"agent-{idx}-data".encode("utf-8"),
                        durability=Durability.BUFFERED,
                        ctx=ctx,
                    )
                    rd = await fio.read(agent_file, ctx=ctx)
                    assert rd.sha256 == wr.sha256

                    await channel.append(f"done-{idx}\n".encode("utf-8"), ctx=ctx)

                    if idx % 10 == 0:
                        batches = 0
                        async for _batch in fio.iter_dir(tmp_path, max_depth=1, batch_size=32, ctx=ctx):
                            batches += 1
                        assert batches >= 1

                await asyncio.gather(*(agent_worker(i) for i in range(100)))
                await channel.flush()

                snap = fio.telemetry.snapshot()
                assert snap.point_active_path_locks == 0
                assert snap.inflight_count == 0
                assert snap.point_read_cache_hits_total + snap.point_read_cache_misses_total >= 100
                assert snap.append_channels["mix-append"].records_written_total == 100
        finally:
            stop_monitor = True
            await sampler_task

        assert max_lag_ms < 500.0

    asyncio.run(run())
