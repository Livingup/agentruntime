# -*- coding: utf-8 -*-
"""可重复的 Runtime 并发微基准；不连接真实 Provider，不写业务数据目录。"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
BENCHMARK_SOURCE_ROOT = Path(os.environ.get("AGENT_RUNTIME_BENCHMARK_SOURCE_ROOT", str(REPOSITORY_ROOT / "src")))
sys.path.insert(0, str(BENCHMARK_SOURCE_ROOT))

from agent_runtime.communication.communication_message import CommunicationMessage
from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
from agent_runtime.terminal.infrastructure.sqlite_terminal_repository import SqliteTerminalRepository
from agent_runtime.terminal.terminal import TerminalInstance
from agent_runtime.terminal.terminal_command import TerminalCommand


def _latency_summary(samples: list[float]) -> dict[str, float | int]:
    if not samples:
        return {"sample_count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
    ordered = sorted(samples)
    size = len(ordered)

    def percentile(ratio: float) -> float:
        return round(ordered[min(size - 1, int((size - 1) * ratio))], 3)

    return {
        "sample_count": size,
        "p50": percentile(0.50),
        "p95": percentile(0.95),
        "p99": percentile(0.99),
        "max": round(ordered[-1], 3),
    }


async def _measure_event_loop_lag(interval_seconds: float, samples: list[float], stop: asyncio.Event) -> None:
    expected = time.perf_counter() + interval_seconds
    while not stop.is_set():
        await asyncio.sleep(interval_seconds)
        now = time.perf_counter()
        samples.append(max(0.0, (now - expected) * 1000))
        expected = now + interval_seconds


async def _benchmark_event_hub(args: argparse.Namespace) -> dict[str, Any]:
    hub = InMemoryCommunicationEventHub(
        replay_buffer_size=args.ring_events,
        memory_ring_max_bytes=max(1024 * 1024, args.global_ring_mib * 4 * 1024 * 1024),
        memory_ring_terminal_max_events=max(1, args.ring_events // 2),
        global_memory_ring_max_bytes=args.global_ring_mib * 1024 * 1024,
        enable_idle_reclaimer=True,
        idle_scan_interval_seconds=1,
    )
    lag_samples: list[float] = []
    stop_heartbeat = asyncio.Event()
    heartbeat = asyncio.create_task(_measure_event_loop_lag(0.001, lag_samples, stop_heartbeat))
    publish_durations_ms: list[float] = []
    payload_text = "x" * args.payload_chars
    started_at = time.perf_counter()
    drained = False
    try:
        for index in range(args.events):
            message = CommunicationMessage(
                message_id=f"benchmark-{index}",
                stream_id=f"stream-{index % args.streams}",
                seq=0,
                type="terminal.output.delta" if index % 4 == 0 else "benchmark.event",
                topic="benchmark.runtime",
                source="benchmark_runtime_concurrency",
                payload={"text": payload_text, "index": index},
            )
            publish_started_at = time.perf_counter()
            await hub.publish(message)
            publish_durations_ms.append((time.perf_counter() - publish_started_at) * 1000)
            if index % 100 == 99:
                await asyncio.sleep(0)
        publish_finished_at = time.perf_counter()
        drain_deadline = publish_finished_at + args.drain_timeout_seconds
        while hub._global_bytes > args.global_ring_mib * 1024 * 1024 and time.perf_counter() < drain_deadline:
            await asyncio.sleep(0.01)
        drained = hub._global_bytes <= args.global_ring_mib * 1024 * 1024
        latest = hub.list_latest_messages("stream-0", limit=16)
        replay_ordered = all(left.seq < right.seq for left, right in zip(latest, latest[1:]))
        finished_at = time.perf_counter()
        return {
            "config": {
                "events": args.events,
                "streams": args.streams,
                "payload_chars": args.payload_chars,
                "ring_events_per_stream": args.ring_events,
                "global_ring_mib": args.global_ring_mib,
            },
            "publish_duration_seconds": round(publish_finished_at - started_at, 6),
            "total_duration_seconds": round(finished_at - started_at, 6),
            "published_events_per_second": round(args.events / max(0.000001, publish_finished_at - started_at), 3),
            "publish_duration_ms": _latency_summary(publish_durations_ms),
            "event_loop_lag_ms": _latency_summary(lag_samples),
            "global_ring_drained": drained,
            "global_ring_bytes_after_drain": hub._global_bytes,
            "latest_replay_ordered": replay_ordered,
        }
    finally:
        stop_heartbeat.set()
        heartbeat.cancel()
        try:
            await heartbeat
        except asyncio.CancelledError:
            pass
        hub.close()


def _benchmark_terminal(args: argparse.Namespace) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="runtime-terminal-benchmark-") as temporary_directory:
        repository = SqliteTerminalRepository(lambda: temporary_directory)
        terminal = TerminalInstance(
            terminal_id="benchmark-terminal",
            owner_type="task",
            owner_id="benchmark-task",
            cwd=str(REPOSITORY_ROOT),
            shell="powershell",
        )
        command = TerminalCommand(
            command_id="benchmark-command",
            terminal_id=terminal.terminal_id,
            command_line="benchmark-output",
            actual_cwd=str(REPOSITORY_ROOT),
            shell="powershell",
        )
        repository.save_terminal(terminal)
        repository.save_command(command)
        text = "x" * args.terminal_payload_chars
        max_pending_count = 0
        max_pending_bytes = 0
        started_at = time.perf_counter()
        try:
            for index in range(args.terminal_chunks):
                repository.append_output_chunk_auto(
                    terminal_id=terminal.terminal_id,
                    command_id=command.command_id,
                    stream="stdout",
                    text=text,
                    byte_offset=index * len(text.encode("utf-8")),
                )
                if index % 64 == 63:
                    snapshot = repository.output_persistence_snapshot()
                    max_pending_count = max(max_pending_count, int(snapshot["pending_count"]))
                    max_pending_bytes = max(max_pending_bytes, int(snapshot["pending_bytes"]))
            append_finished_at = time.perf_counter()
            drain_deadline = append_finished_at + args.drain_timeout_seconds
            while time.perf_counter() < drain_deadline:
                snapshot = repository.output_persistence_snapshot()
                max_pending_count = max(max_pending_count, int(snapshot["pending_count"]))
                max_pending_bytes = max(max_pending_bytes, int(snapshot["pending_bytes"]))
                if int(snapshot["pending_count"]) == 0:
                    break
                time.sleep(0.01)
            snapshot = repository.output_persistence_snapshot()
            retained_count = len(repository.list_output_chunks(terminal.terminal_id, command_id=command.command_id, limit=args.terminal_chunks))
            finished_at = time.perf_counter()
            return {
                "config": {
                    "chunks": args.terminal_chunks,
                    "payload_chars": args.terminal_payload_chars,
                },
                "append_duration_seconds": round(append_finished_at - started_at, 6),
                "persisted_duration_seconds": round(finished_at - started_at, 6),
                "accepted_chunks_per_second": round(args.terminal_chunks / max(0.000001, append_finished_at - started_at), 3),
                "persisted_chunks_per_second": round(args.terminal_chunks / max(0.000001, finished_at - started_at), 3),
                "retained_chunk_count": retained_count,
                "pending_count_after_drain": snapshot["pending_count"],
                "max_pending_count": max_pending_count,
                "max_pending_bytes": max_pending_bytes,
                "consecutive_failures": snapshot["consecutive_failures"],
            }
        finally:
            repository.close()


async def _benchmark_registry(workers: int) -> dict[str, Any]:
    """Exercise targeted cancellation and natural draining under load, not Agent throughput."""
    from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry

    registry = RuntimeTaskRegistry(completed_task_retention=workers)
    release = asyncio.Event()
    entered = set()

    async def worker(index: int) -> None:
        entered.add(index)
        await release.wait()

    tasks = []
    started = time.perf_counter()
    try:
        for i in range(workers):
            tasks.append(registry.create_task(worker(i), task_name=f'probe-{i}', owner_type='benchmark',
                                              owner_id='left' if i % 2 == 0 else 'right', task_class='probe'))
        await asyncio.sleep(0)
        peak = registry.snapshot(include_completed=False)['active_count']
        ready = time.perf_counter()
        stopped = await registry.shutdown(owner_type='benchmark', owner_id='left', task_class='probe', timeout=5)
        cancelled = time.perf_counter()
        survivors = sum(not t.done() for t in tasks[1::2])
        asyncio.get_running_loop().call_soon(release.set)
        drained = await registry.shutdown(owner_type='benchmark', owner_id='right', task_class='probe',
                                          timeout=5, cancel=False)
        await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.perf_counter()
        final = registry.snapshot()
        left, right = (workers + 1) // 2, workers // 2
        if not (peak == len(entered) == workers and survivors == right
                and stopped['requested'] == stopped['done'] == left and not stopped['pending']
                and drained['requested'] == drained['done'] == right and not drained['pending']
                and sum(t.cancelled() for t in tasks[::2]) == left
                and final['active_count'] == 0 and final['by_status'].get('completed', 0) == right):
            raise RuntimeError('registry lost a worker, cancelled a different owner or failed to drain')
        return {'workers': workers, 'peak_active_coroutines': peak, 'registered_and_started_ms': round(1000 * (ready-started), 3),
                'cancel_and_wait_ms': round(1000 * (cancelled-ready), 3), 'natural_drain_ms': round(1000 * (elapsed-cancelled), 3),
                'cancelled': left, 'completed': right, 'active_after_drain': final['active_count']}
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=20_000)
    parser.add_argument("--streams", type=int, default=200)
    parser.add_argument("--payload-chars", type=int, default=512)
    parser.add_argument("--ring-events", type=int, default=500)
    parser.add_argument("--global-ring-mib", type=int, default=4)
    parser.add_argument("--terminal-chunks", type=int, default=10_000)
    parser.add_argument("--terminal-payload-chars", type=int, default=512)
    parser.add_argument("--drain-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--skip-event-hub", action="store_true")
    parser.add_argument("--skip-terminal", action="store_true")
    parser.add_argument("--registry-workers", type=int, default=0, help="可选：登记并分组取消/排空 N 个协程；0 表示不运行。")
    parser.add_argument("--output", type=Path, help="可选 JSON 输出路径；默认只写 stdout。")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.events < 1 or args.streams < 1 or args.terminal_chunks < 1:
        raise SystemExit("events/streams/terminal-chunks 必须大于 0。")
    if args.payload_chars < 0 or args.terminal_payload_chars < 0 or args.ring_events < 2 or args.global_ring_mib < 1:
        raise SystemExit("payload 必须非负，ring-events>=2，global-ring-mib>=1。")
    logging.basicConfig(level=logging.ERROR)
    results: dict[str, Any] = {
        "benchmark": "runtime_concurrency",
        "schema_version": "1.0",
        "created_at_epoch": time.time(),
        "python_version": sys.version.split()[0],
        "platform": sys.platform,
        "source_root": str(BENCHMARK_SOURCE_ROOT),
    }
    if not 0 <= args.registry_workers <= 1024:
        raise SystemExit('registry-workers 必须在 0..1024 范围内。')
    if args.registry_workers:
        results['task_registry'] = asyncio.run(_benchmark_registry(args.registry_workers))
    if not args.skip_event_hub:
        results["event_hub"] = asyncio.run(_benchmark_event_hub(args))
    if not args.skip_terminal:
        results["terminal_sqlite"] = _benchmark_terminal(args)
    rendered = json.dumps(results, ensure_ascii=False, indent=2)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    event_hub_result = results.get("event_hub")
    terminal_result = results.get("terminal_sqlite")
    if event_hub_result and (not event_hub_result["global_ring_drained"] or not event_hub_result["latest_replay_ordered"]):
        return 2
    if terminal_result and (
        terminal_result["pending_count_after_drain"] != 0
        or terminal_result["retained_chunk_count"] != min(args.terminal_chunks, 5000)
        or terminal_result["consecutive_failures"] != 0
    ):
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
