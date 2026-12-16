# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import deque
from collections.abc import Collection
from contextlib import suppress
from dataclasses import dataclass, field
from heapq import merge
from itertools import islice
from typing import Any, AsyncIterator, Iterator
from uuid import uuid4

from agent_runtime.communication.communication_errors import (
    CommunicationGapUnrecoverableError,
    CommunicationSubscriberOverflowError,
)
from agent_runtime.communication.communication_message import CommunicationMessage
from agent_runtime.infrastructure.asyncio_diagnostics import PercentileRing
from agent_runtime.runtime_network_monitor import runtime_network_monitor

logger = logging.getLogger(__name__)

TERMINAL_OUTPUT_DELTA_TYPE = "terminal.output.delta"
_GLOBAL_EVICT_MAX_STEPS_PER_PUBLISH = 64
_GLOBAL_EVICT_MAX_STEPS_PER_MAINTENANCE = 4096


def _is_term_event(message: CommunicationMessage) -> bool:
    return message.type == TERMINAL_OUTPUT_DELTA_TYPE


def _approx_message_bytes(message: CommunicationMessage) -> int:
    # 近似 UTF-8 体积，避免为淘汰路径做完整 JSON 序列化。
    payload_size = len(repr(message.payload))
    metadata_size = len(repr(message.metadata))
    fixed = len(message.message_id) + len(message.stream_id) + len(message.type) + len(message.topic) + 64
    return fixed + payload_size + metadata_size


class _StreamRingBuffer:
    """MAIN/TERM 双队列；遍历按 seq 归并，分类淘汰只访问队首。"""

    def __init__(self) -> None:
        self._main: deque[CommunicationMessage] = deque()
        self._term: deque[CommunicationMessage] = deque()

    def __len__(self) -> int:
        return len(self._main) + len(self._term)

    def __iter__(self) -> Iterator[CommunicationMessage]:
        return merge(self._main, self._term, key=lambda message: message.seq)

    def __getitem__(self, index: int) -> CommunicationMessage:
        if not self:
            raise IndexError("ring buffer is empty")
        if index == 0:
            if not self._main:
                return self._term[0]
            if not self._term:
                return self._main[0]
            return self._main[0] if self._main[0].seq <= self._term[0].seq else self._term[0]
        if index == -1:
            if not self._main:
                return self._term[-1]
            if not self._term:
                return self._main[-1]
            return self._main[-1] if self._main[-1].seq >= self._term[-1].seq else self._term[-1]
        return list(self)[index]

    def append(self, message: CommunicationMessage) -> None:
        if _is_term_event(message):
            self._term.append(message)
        else:
            self._main.append(message)

    def clear(self) -> None:
        self._main.clear()
        self._term.clear()

    def popleft(self) -> CommunicationMessage:
        victim = self[0]
        self.remove(victim)
        return victim

    def remove(self, message: CommunicationMessage) -> None:
        target = self._term if _is_term_event(message) else self._main
        if target and target[0] is message:
            target.popleft()
            return
        target.remove(message)

    def oldest_main(self) -> CommunicationMessage | None:
        return self._main[0] if self._main else None

    def oldest_term(self) -> CommunicationMessage | None:
        return self._term[0] if self._term else None


@dataclass(slots=True)
class _StreamEventState:
    lock: threading.RLock = field(default_factory=threading.RLock)
    next_seq: int = 1
    buffer: _StreamRingBuffer = field(default_factory=_StreamRingBuffer)
    buffer_bytes: int = 0
    entry_bytes: dict[int, int] = field(default_factory=dict)
    main_count: int = 0
    term_count: int = 0
    subscribers: set[asyncio.Queue[CommunicationMessage | None]] = field(default_factory=set)
    last_publish_at: float = field(default_factory=time.monotonic)
    last_subscribe_at: float = field(default_factory=time.monotonic)


class InMemoryCommunicationEventHub:
    """进程内 communication ring + fan-out。

    memory 模式下该 hub 同时承担权威 seq 分配、有界 ring、订阅 fan-out。
    sqlite 模式下仍可用于 fan-out；消息 seq 已由仓储分配。
    """

    def __init__(
        self,
        *,
        replay_buffer_size: int = 4000,
        subscriber_queue_size: int = 1000,
        memory_ring_max_events: int | None = None,
        memory_ring_max_bytes: int = 24 * 1024 * 1024,
        memory_ring_main_min_events: int = 1000,
        memory_ring_terminal_max_events: int = 3000,
        global_memory_ring_max_bytes: int = 2560 * 1024 * 1024,
        stream_idle_reclaim_minutes: int = 30,
        stream_idle_shrink_events: int = 64,
        idle_scan_interval_seconds: int = 60,
        runtime_boot_id: str | None = None,
        enable_idle_reclaimer: bool = True,
    ) -> None:
        max_events = memory_ring_max_events if memory_ring_max_events is not None else replay_buffer_size
        if max_events <= 0:
            raise ValueError("memory_ring_max_events/replay_buffer_size 必须大于 0。")
        if subscriber_queue_size <= 0:
            raise ValueError("subscriber_queue_size 必须大于 0。")
        if memory_ring_max_bytes <= 0:
            raise ValueError("memory_ring_max_bytes 必须大于 0。")
        if memory_ring_main_min_events < 0:
            raise ValueError("memory_ring_main_min_events 不能为负数。")
        if memory_ring_terminal_max_events < 0:
            raise ValueError("memory_ring_terminal_max_events 不能为负数。")
        if global_memory_ring_max_bytes <= 0:
            raise ValueError("global_memory_ring_max_bytes 必须大于 0。")
        self._replay_buffer_size = max_events
        self._memory_ring_max_events = max_events
        self._memory_ring_max_bytes = memory_ring_max_bytes
        self._memory_ring_main_min_events = memory_ring_main_min_events
        self._memory_ring_terminal_max_events = min(memory_ring_terminal_max_events, max_events)
        self._global_memory_ring_max_bytes = global_memory_ring_max_bytes
        self._subscriber_queue_size = subscriber_queue_size
        self._stream_idle_reclaim_seconds = max(stream_idle_reclaim_minutes, 0) * 60
        self._stream_idle_shrink_events = max(stream_idle_shrink_events, 0)
        self._idle_scan_interval_seconds = max(idle_scan_interval_seconds, 1)
        self._runtime_boot_id = runtime_boot_id or str(uuid4())
        self._states: dict[str, _StreamEventState] = {}
        self._states_lock = threading.RLock()
        self._yield_latency_rings: dict[str, PercentileRing] = {}
        self._overflow_disconnect_count = 0
        # 拥塞阈值：订阅队列深度超过容量的 20% 即视为拥塞流。
        self._congested_queue_threshold = max(subscriber_queue_size // 5, 1)
        self._global_bytes = 0
        self._reclaimer_stop = threading.Event()
        self._reclaimer_wake = threading.Event()
        self._reclaimer_thread: threading.Thread | None = None
        if enable_idle_reclaimer:
            self._reclaimer_thread = threading.Thread(
                target=self._idle_reclaim_loop,
                name="communication-ring-reclaimer",
                daemon=True,
            )
            self._reclaimer_thread.start()

    @property
    def runtime_boot_id(self) -> str:
        return self._runtime_boot_id

    def close(self) -> None:
        self._reclaimer_stop.set()
        self._reclaimer_wake.set()
        thread = self._reclaimer_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    async def publish(self, message: CommunicationMessage) -> CommunicationMessage:
        state = self._state_for(message.stream_id)
        overflow_queues: list[asyncio.Queue[CommunicationMessage | None]] = []
        with state.lock:
            seq = message.seq if message.seq > 0 else state.next_seq
            saved = _message_with_seq(message, seq, published_mono=time.perf_counter())
            state.next_seq = max(state.next_seq, seq + 1)
            self._append_locked(state, saved)
            self._evict_stream_locked(state)
            state.last_publish_at = time.monotonic()
            for queue in tuple(state.subscribers):
                try:
                    queue.put_nowait(saved)
                except asyncio.QueueFull:
                    state.subscribers.discard(queue)
                    overflow_queues.append(queue)
        if self._evict_global(
            max_steps=_GLOBAL_EVICT_MAX_STEPS_PER_PUBLISH,
            max_candidates=_GLOBAL_EVICT_MAX_STEPS_PER_PUBLISH,
            sort_candidates=False,
        ):
            self._reclaimer_wake.set()
        for queue in overflow_queues:
            _signal_subscriber_overflow(queue)
        if overflow_queues:
            self._overflow_disconnect_count += len(overflow_queues)
            queue_full_total = runtime_network_monitor.event_hub_queue_full(len(overflow_queues))
            runtime_network_monitor.record({
                "layer": "backend",
                "type": "event_hub.queue_full",
                "stream_id": saved.stream_id,
                "seq": saved.seq,
                "overflow_subscribers": len(overflow_queues),
                "event_hub_queue_full_count": queue_full_total,
                **runtime_network_monitor.snapshot(),
            })
            logger.warning(
                "通信事件订阅队列已满，已断开慢订阅者: stream_id=%s, overflow_subscribers=%s, seq=%s",
                saved.stream_id,
                len(overflow_queues),
                saved.seq,
            )
        return saved

    def broadcast_ephemeral(
        self,
        *,
        event_type: str,
        payload: dict[str, Any] | None = None,
        stream_ids: Collection[str] | None = None,
    ) -> int:
        """向活跃订阅者（默认全部，或指定的 stream_ids）广播不占业务 seq、不入 ring 缓冲的瞬态通知帧。"""
        normalized_type = event_type.strip() if isinstance(event_type, str) else ""
        if not normalized_type:
            return 0
        target_ids: set[str] | None = None
        if stream_ids is not None:
            target_ids = {sid.strip() for sid in stream_ids if isinstance(sid, str) and sid.strip()}
            if not target_ids:
                return 0
        with self._states_lock:
            if target_ids is None:
                stream_items = list(self._states.items())
            else:
                stream_items = [(sid, state) for sid in target_ids if (state := self._states.get(sid)) is not None]
        delivered = 0
        body = dict(payload or {})
        for stream_id, state in stream_items:
            with state.lock:
                if not state.subscribers:
                    continue
                ephemeral = CommunicationMessage(
                    message_id=f"ephemeral-{uuid4().hex}",
                    stream_id=stream_id,
                    seq=0,
                    type=normalized_type,
                    topic="ephemeral",
                    payload=body,
                )
                for queue in tuple(state.subscribers):
                    with suppress(asyncio.QueueFull):
                        queue.put_nowait(ephemeral)
                        delivered += 1
        return delivered

    def list_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
        enforce_contiguous_gap: bool = False,
    ) -> list[CommunicationMessage]:
        state = self._state_for(stream_id)
        actual_after_seq = max(after_seq, 0)
        actual_limit = max(min(limit, 5000), 1)
        with state.lock:
            first_seq = state.buffer[0].seq if state.buffer else 0
            last_seq = state.buffer[-1].seq if state.buffer else 0
            if enforce_contiguous_gap and actual_after_seq > 0:
                if not state.buffer:
                    # 空 ring 且客户端仍持有旧 cursor：无法提供 after_seq+1。
                    raise CommunicationGapUnrecoverableError(
                        stream_id=stream_id,
                        after_seq=actual_after_seq,
                        ring_first_seq=0,
                        ring_last_seq=0,
                    )
                expected = actual_after_seq + 1
                if expected < first_seq:
                    raise CommunicationGapUnrecoverableError(
                        stream_id=stream_id,
                        after_seq=actual_after_seq,
                        ring_first_seq=first_seq,
                        ring_last_seq=last_seq,
                    )
            return [message for message in state.buffer if message.seq > actual_after_seq][:actual_limit]

    def list_latest_messages(self, stream_id: str, *, limit: int = 500) -> list[CommunicationMessage]:
        state = self._state_for(stream_id)
        actual_limit = max(min(limit, 5000), 1)
        with state.lock:
            return list(state.buffer)[-actual_limit:]

    def get_stream_diagnostics(self, stream_id: str) -> dict[str, int | str | None]:
        state = self._state_for(stream_id)
        with state.lock:
            first_seq = state.buffer[0].seq if state.buffer else None
            last_seq = state.buffer[-1].seq if state.buffer else None
            current_max_queue_depth = max((queue.qsize() for queue in state.subscribers), default=0)
            return {
                "subscriber_count": len(state.subscribers),
                "current_max_subscriber_queue_depth": current_max_queue_depth,
                "congested_queue_threshold": self._congested_queue_threshold,
                "buffered_message_count": len(state.buffer),
                "buffer_first_seq": first_seq,
                "buffer_last_seq": last_seq,
                "ring_first_seq": first_seq if first_seq is not None else 0,
                "ring_last_seq": last_seq if last_seq is not None else 0,
                "ring_event_count": len(state.buffer),
                "ring_bytes": state.buffer_bytes,
                "ring_main_count": state.main_count,
                "ring_term_count": state.term_count,
                "next_seq": state.next_seq,
                "subscriber_queue_size": self._subscriber_queue_size,
                "replay_buffer_size": self._replay_buffer_size,
                "memory_ring_max_events": self._memory_ring_max_events,
                "memory_ring_max_bytes": self._memory_ring_max_bytes,
                "global_ring_bytes": self._global_bytes,
                "global_memory_ring_max_bytes": self._global_memory_ring_max_bytes,
                "runtime_boot_id": self._runtime_boot_id,
            }

    async def subscribe(self, stream_id: str, *, after_seq: int = 0) -> AsyncIterator[CommunicationMessage]:
        state = self._state_for(stream_id)
        actual_after_seq = max(after_seq, 0)
        queue: asyncio.Queue[CommunicationMessage | None] = asyncio.Queue(maxsize=self._subscriber_queue_size)
        with state.lock:
            if state.next_seq <= actual_after_seq:
                # 客户端 cursor 超前：不回退 next_seq，只返回空 replay，由调用方/前端 reset。
                pass
            replay_messages = [message for message in state.buffer if message.seq > actual_after_seq]
            state.subscribers.add(queue)
            state.last_subscribe_at = time.monotonic()
        active_subscribers = runtime_network_monitor.event_hub_subscribed()
        runtime_network_monitor.record({
            "layer": "backend",
            "type": "event_hub.subscribe",
            "stream_id": stream_id,
            "after_seq": actual_after_seq,
            "replay_count": len(replay_messages),
            "event_hub_subscribers": active_subscribers,
            **runtime_network_monitor.snapshot(),
        })
        try:
            for message in replay_messages:
                yield message
                del message
            replay_messages.clear()
            del replay_messages
            while True:
                message = await queue.get()
                if message is None:
                    raise CommunicationSubscriberOverflowError(stream_id=stream_id)
                if message.published_mono is not None and message.seq > 0:
                    self.record_yield_latency(stream_id, (time.perf_counter() - message.published_mono) * 1000.0)
                yield message
                del message
        finally:
            with state.lock:
                state.subscribers.discard(queue)
            active_subscribers = runtime_network_monitor.event_hub_unsubscribed()
            runtime_network_monitor.record({
                "layer": "backend",
                "type": "event_hub.unsubscribe",
                "stream_id": stream_id,
                "event_hub_subscribers": active_subscribers,
                **runtime_network_monitor.snapshot(),
            })

    def reclaim_idle_stream(self, stream_id: str) -> int:
        """在无活跃订阅者时按空闲保留条数收缩内存 ring 缓冲，不删除流且不回退 seq。"""
        with self._states_lock:
            state = self._states.get(stream_id)
        if state is None:
            return 0
        removed = 0
        with state.lock:
            if state.subscribers:
                return 0
            target = self._stream_idle_shrink_events
            if len(state.buffer) <= target:
                return 0
            while len(state.buffer) > target:
                victim = state.buffer.popleft()
                self._remove_message_locked(state, victim)
                removed += 1
        return removed

    def drop_stream_state(self, stream_id: str) -> None:
        with self._states_lock:
            state = self._states.pop(stream_id, None)
        if state is None:
            return
        with state.lock:
            self._global_bytes = max(0, self._global_bytes - state.buffer_bytes)
            state.buffer.clear()
            state.entry_bytes.clear()
            state.buffer_bytes = 0
            state.main_count = 0
            state.term_count = 0

    def _state_for(self, stream_id: str) -> _StreamEventState:
        with self._states_lock:
            state = self._states.get(stream_id)
            if state is None:
                state = _StreamEventState()
                self._states[stream_id] = state
            return state

    def _record_yield_latency_locked(self, stream_id: str, latency_ms: float) -> None:
        ring = self._yield_latency_rings.setdefault(stream_id, PercentileRing())
        ring.observe(latency_ms)

    def record_yield_latency(self, stream_id: str, latency_ms: float) -> None:
        """供外部 SSE 输出层回报 publish→yield 实时投递延迟（内存内省，0 磁盘 IO）。"""
        with self._states_lock:
            self._record_yield_latency_locked(stream_id, latency_ms)

    def snapshot(self) -> dict[str, Any]:
        """全局 SSE 事件推送背压快照：活跃流、订阅者队列水位、拥塞流与投递延迟分位数。"""
        with self._states_lock:
            states = dict(self._states)
            overflow_disconnect_count = self._overflow_disconnect_count
            threshold = self._congested_queue_threshold
            latency_rings = dict(self._yield_latency_rings)
        active_stream_count = 0
        total_subscribers = 0
        max_subscriber_queue_size = 0
        congested_streams: list[dict[str, Any]] = []
        for stream_id, state in states.items():
            with state.lock:
                if not state.subscribers:
                    continue
                active_stream_count += 1
                total_subscribers += len(state.subscribers)
                for queue in state.subscribers:
                    depth = queue.qsize()
                    if depth > max_subscriber_queue_size:
                        max_subscriber_queue_size = depth
                current_max = max((queue.qsize() for queue in state.subscribers), default=0)
                if current_max > threshold:
                    congested_streams.append({
                        "stream_id": stream_id,
                        "queue_depth": current_max,
                        "subscriber_count": len(state.subscribers),
                        "last_publish_at": state.last_publish_at,
                    })
        congested_streams.sort(key=lambda item: item["queue_depth"], reverse=True)
        publish_to_yield = {
            stream_id: ring.summary()
            for stream_id, ring in sorted(latency_rings.items())[:20]
            if ring.summary()["sample_count"] > 0
        }
        return {
            "active_stream_count": active_stream_count,
            "total_subscribers": total_subscribers,
            "max_subscriber_queue_size": max_subscriber_queue_size,
            "subscriber_queue_capacity": self._subscriber_queue_size,
            "congested_queue_threshold": threshold,
            "congested_streams": congested_streams[:20],
            "overflow_disconnect_count": overflow_disconnect_count,
            "publish_to_yield_ms": publish_to_yield,
        }

    def _append_locked(self, state: _StreamEventState, message: CommunicationMessage) -> None:
        size = _approx_message_bytes(message)
        state.entry_bytes[id(message)] = size
        state.buffer.append(message)
        state.buffer_bytes += size
        self._global_bytes += size
        if _is_term_event(message):
            state.term_count += 1
        else:
            state.main_count += 1

    def _remove_message_locked(self, state: _StreamEventState, message: CommunicationMessage) -> None:
        size = state.entry_bytes.pop(id(message))
        state.buffer_bytes = max(0, state.buffer_bytes - size)
        self._global_bytes = max(0, self._global_bytes - size)
        if _is_term_event(message):
            state.term_count = max(0, state.term_count - 1)
        else:
            state.main_count = max(0, state.main_count - 1)

    def _evict_stream_locked(self, state: _StreamEventState) -> None:
        while (
            len(state.buffer) > self._memory_ring_max_events
            or state.buffer_bytes > self._memory_ring_max_bytes
            or state.term_count > self._memory_ring_terminal_max_events
        ):
            victim = self._select_victim_locked(state)
            if victim is None:
                break
            # deque 从最旧扫描删除：victim 一定是 buffer 中某个元素；优先 popleft 快路径。
            if state.buffer and state.buffer[0] is victim:
                state.buffer.popleft()
            else:
                try:
                    state.buffer.remove(victim)
                except ValueError:
                    break
            self._remove_message_locked(state, victim)

    def _select_victim_locked(self, state: _StreamEventState) -> CommunicationMessage | None:
        if not state.buffer:
            return None
        # 1) TERM 超预算：必须删最旧 TERM。
        if state.term_count > self._memory_ring_terminal_max_events:
            return state.buffer.oldest_term()
        over_hard = (
            len(state.buffer) > self._memory_ring_max_events
            or state.buffer_bytes > self._memory_ring_max_bytes
        )
        if not over_hard:
            return None
        # 2) 优先删最旧 TERM；无 TERM 时删最旧 MAIN。
        oldest_term = state.buffer.oldest_term()
        if oldest_term is not None:
            return oldest_term
        return state.buffer.oldest_main()

    def _evict_global(
        self,
        *,
        max_steps: int,
        max_candidates: int | None = None,
        sort_candidates: bool = True,
    ) -> bool:
        """限量淘汰；publish 固定小批量，后台维护才全量排序。"""
        if self._global_bytes <= self._global_memory_ring_max_bytes:
            return False
        with self._states_lock:
            if max_candidates is None:
                items = list(self._states.items())
            else:
                items = list(islice(self._states.items(), max(0, max_candidates)))

        def sort_key(item: tuple[str, _StreamEventState]) -> tuple[int, float, float, str]:
            stream_id, state = item
            with state.lock:
                return (1 if state.subscribers else 0, state.last_publish_at, state.last_subscribe_at, stream_id)

        if sort_candidates:
            items.sort(key=sort_key)
        steps = 0
        for _stream_id, state in items:
            while self._global_bytes > self._global_memory_ring_max_bytes and steps < max_steps:
                with state.lock:
                    if not state.buffer:
                        break
                    victim = self._select_victim_locked(state) or state.buffer[0]
                    if state.buffer[0] is victim:
                        state.buffer.popleft()
                    else:
                        state.buffer.remove(victim)
                    self._remove_message_locked(state, victim)
                    steps += 1
            if steps >= max_steps or self._global_bytes <= self._global_memory_ring_max_bytes:
                break
        return self._global_bytes > self._global_memory_ring_max_bytes

    def _idle_reclaim_loop(self) -> None:
        while not self._reclaimer_stop.is_set():
            self._reclaimer_wake.wait(timeout=self._idle_scan_interval_seconds)
            self._reclaimer_wake.clear()
            if self._reclaimer_stop.is_set():
                return
            try:
                needs_more = self._evict_global(max_steps=_GLOBAL_EVICT_MAX_STEPS_PER_MAINTENANCE)
                if self._stream_idle_reclaim_seconds > 0:
                    self._reclaim_idle_streams()
                if needs_more:
                    self._reclaimer_wake.set()
            except Exception:  # noqa: BLE001 - 后台回收不得打断进程
                logger.exception("communication ring maintenance failed")

    def _reclaim_idle_streams(self) -> None:
        now = time.monotonic()
        with self._states_lock:
            stream_ids = list(self._states.keys())
        for stream_id in stream_ids:
            state = self._states.get(stream_id)
            if state is None:
                continue
            with state.lock:
                if state.subscribers:
                    continue
                idle_publish = now - state.last_publish_at
                idle_subscribe = now - state.last_subscribe_at
                if idle_publish < self._stream_idle_reclaim_seconds or idle_subscribe < self._stream_idle_reclaim_seconds:
                    continue
                if self._stream_idle_shrink_events > 0 and len(state.buffer) > self._stream_idle_shrink_events:
                    while len(state.buffer) > self._stream_idle_shrink_events:
                        victim = state.buffer.popleft()
                        self._remove_message_locked(state, victim)
                    continue
            # shrink=0 或已缩到阈值：删除整个 stream 状态
            if self._stream_idle_shrink_events == 0:
                self.drop_stream_state(stream_id)
            else:
                with state.lock:
                    if not state.subscribers and len(state.buffer) <= self._stream_idle_shrink_events:
                        # 保留短尾，不删 stream，避免频繁重建；仅缩 ring。
                        pass


def _message_with_seq(message: CommunicationMessage, seq: int, *, published_mono: float | None = None) -> CommunicationMessage:
    return CommunicationMessage(
        message_id=message.message_id,
        stream_id=message.stream_id,
        seq=seq,
        type=message.type,
        topic=message.topic,
        source=message.source,
        actor_id=message.actor_id,
        correlation_id=message.correlation_id,
        parent_message_id=message.parent_message_id,
        payload=dict(message.payload),
        metadata=dict(message.metadata),
        created_at=message.created_at,
        schema_version=message.schema_version,
        published_mono=published_mono,
    )


def _signal_subscriber_overflow(queue: asyncio.Queue[CommunicationMessage | None]) -> None:
    with suppress(asyncio.QueueEmpty):
        while True:
            queue.get_nowait()
    with suppress(asyncio.QueueFull):
        queue.put_nowait(None)

