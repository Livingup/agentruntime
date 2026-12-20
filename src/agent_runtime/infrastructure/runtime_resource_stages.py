"""Host resource boundary timers. No business objects, I/O, callbacks, threads or PerfHub imports."""
from __future__ import annotations

import asyncio
import math
import threading
from collections import deque
from concurrent.futures import CancelledError as FutureCancelled
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from time import perf_counter_ns as _now_ns  # QPC on Windows, including Python 3.11
from typing import Iterator


class ResourceStage(Enum):
    PATH_WAIT = 'workspace.path_wait'
    VISIBILITY_WAIT = 'workspace.visibility_wait'
    WRITE_WORK = 'workspace.write_work'
    REST_PREPARE = 'workspace.rest_save_prepare'
    REST_WRITE = 'workspace.rest_save_work'
    PROVIDER_ADMISSION = 'provider.admission'
    TERMINAL_SELECT = 'terminal.selection_wait'
    TERMINAL_JOIN = 'terminal.same_start_wait'
    TERMINAL_LAUNCH = 'terminal.launch'
    TERMINAL_READY = 'terminal.ready_wait'
    PG_CONNECT = 'postgres.connect'
    PG_SESSION = 'postgres.connection_use'
    # LASP 受管客户端（R7·P13）：仅用于 _timed_lock 等锁计时与锁外阶段计时，零业务正文
    LASP_STATE_LOCK_WAIT = 'lasp.state_lock_wait'
    LASP_SEND_LOCK_WAIT = 'lasp.send_lock_wait'
    LASP_PERSIST_WRITE = 'lasp.persist_write'
    LASP_UPLINK_FLUSH = 'lasp.uplink_flush'
    LASP_METADATA_ENCODE = 'lasp.ledger.encode.metadata'
    LASP_WAL_ENCODE = 'lasp.ledger.encode.wal'
    LASP_ACK_LAG = 'lasp.event_ack.lag'
    LASP_CURSOR_LAG = 'lasp.registration_cursor.lag'
    LASP_CREATE = 'lasp.dispatch.instance_create'
    LASP_RESET = 'lasp.dispatch.instance_reset'
    LASP_DELETE = 'lasp.dispatch.instance_delete'
    LASP_INTERRUPT = 'lasp.dispatch.instance_interrupt'
    LASP_INJECT = 'lasp.dispatch.message_inject'
    LASP_RESPOND = 'lasp.dispatch.interaction_respond'
    LASP_EVENT_ACK = 'lasp.dispatch.event_ack'
    LASP_REGISTER_ACK = 'lasp.registration.reconcile'
    LASP_UNKNOWN = 'lasp.dispatch.unknown'
    LASP_DESKTOP_COMMAND_WAIT = 'lasp.desktop_command_wait'
    # LASP Hub（F3/F4/F5）：仅低基数阶段计时与锁等待，零 ID/路径/正文
    LASP_HUB_DISPATCH_LOCK_WAIT = 'lasp_hub.dispatch_lock_wait'
    LASP_HUB_DISPATCH_PICK_ROUTING = 'lasp_hub.dispatch_pick_routing'
    LASP_HUB_DISPATCH_PICK_TARGET = 'lasp_hub.dispatch_pick_target'
    LASP_HUB_RPC_SEND_LOCK_WAIT = 'lasp_hub.rpc_send_lock_wait'
    LASP_HUB_RPC_ACK_WAIT = 'lasp_hub.rpc_ack_wait'
    LASP_HUB_MESSAGE_INGEST = 'lasp_hub.message_ingest'
    LASP_HUB_SHARD_DEDUPE = 'lasp_hub.shard_dedupe'
    LASP_HUB_SHARD_READ = 'lasp_hub.shard_read'
    LASP_HUB_SHARD_WRITE = 'lasp_hub.shard_write'
    LASP_HUB_SHARD_PRUNE = 'lasp_hub.shard_prune'
    LASP_HUB_SHARD_CONTEXT_AGGREGATE = 'lasp_hub.shard_context_aggregate'
    LASP_HUB_EVENT_ACK_LAG = 'lasp_hub.event_ack_lag'
    # MCP 服务治理（单服务并发护栏、按需建连与 Ping 探活）：低基数聚合，绝不带 service_id/tool_name
    MCP_CALL_QUEUE_WAIT = 'mcp.call_queue_wait'
    MCP_CALL_EXEC = 'mcp.call_exec'
    MCP_CONNECT = 'mcp.connect'
    MCP_PING = 'mcp.ping'
    # Agent 回合准备与上下文压缩（仅低基数固定阶段，严禁携带业务 ID、正文或 sensitive 键子串）
    AGENT_SYSTEM_RENDER = 'agent.system_render'
    AGENT_MESSAGE_PROJECTION = 'agent.message_projection'
    AGENT_CONTEXT_ESTIMATE = 'agent.context_estimate'
    AGENT_COMPACTION_T0 = 'agent.compaction_t0'
    AGENT_COMPACTION_T1 = 'agent.compaction_t1'
    AGENT_COMPACTION_T2 = 'agent.compaction_t2'
    AGENT_COMPACTION_CLOUD = 'agent.compaction_cloud'


# Constant vocabulary shared by the producer and its whitelisting projection. Never intern wire input.
LASP_DISPATCH_STAGES = {
    'instance.create': ResourceStage.LASP_CREATE, 'instance.reset': ResourceStage.LASP_RESET,
    'instance.delete': ResourceStage.LASP_DELETE, 'instance.interrupt': ResourceStage.LASP_INTERRUPT,
    'message.inject_user': ResourceStage.LASP_INJECT, 'interaction.respond': ResourceStage.LASP_RESPOND,
    'conversation.event_ack': ResourceStage.LASP_EVENT_ACK,
}
LASP_FRAME_BUCKETS = (*LASP_DISPATCH_STAGES, 'client.register_ack', 'instance.deleted_ack', 'unknown')
LASP_CONNECTION_STATES = ('stopped', 'disabled', 'connecting', 'registering', 'replaying', 'online', 'backoff')
LASP_ACK_SKIPS = ('malformed', 'unknown_instance', 'epoch_mismatch', 'not_advanced', 'beyond_local', 'not_sent')
LASP_HUB_DISPATCH_STATES = (
    'queued', 'routing', 'waiting_clarification', 'routing_failed',
    'queued_send', 'sending', 'send_failed',
)
LASP_HUB_RPC_OUTCOMES = ('ok', 'timeout', 'rpc_error', 'disconnected')
LASP_HUB_FRAME_BUCKETS = (
    'conversation.event', 'instance.state_changed', 'instance.reset_completed',
    'instance.deleted', 'client.agents_updated',
    'rpc_ack', 'ping', 'unknown',
)
LASP_DESKTOP_ACTIONS = (
    'session.create', 'session.send_message', 'session.respond_interaction',
    'session.interrupt', 'session.reset', 'session.delete', 'ensure_workspace', 'other',
)
LASP_DESKTOP_OUTCOMES = ('ok', 'timeout', 'expired', 'busy', 'offline', 'error')


_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def utc_millis(value: object) -> int:
    """An explicit offset is required. Invalid legacy timestamps only lose a measurement."""
    try:
        if not isinstance(value, str):
            return -1
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if dt.tzinfo is None:
            return -1
        delta = dt - _UNIX_EPOCH
        return max(-1, (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000)
    except (ValueError, OverflowError, OSError):
        return -1


_CAPACITY = 256
_WINDOW_NS = 60_000_000_000


@dataclass(slots=True)
class _Stage:
    lock: threading.Lock = field(default_factory=threading.Lock)
    active: int = 0
    peak: int = 0
    finished: int = 0
    failed: int = 0
    cancelled: int = 0
    timed_out: int = 0
    samples: deque[tuple[int, int]] = field(default_factory=lambda: deque(maxlen=_CAPACITY))

    byte_samples: deque[tuple[int, int]] = field(default_factory=lambda: deque(maxlen=_CAPACITY))
    encoded_bytes: int = 0
    encoded_outputs: int = 0

    def snapshot(self, now: int) -> dict:
        with self.lock:
            result = dict(active=self.active, peak=self.peak, finished=self.finished, failed=self.failed,
                          cancelled=self.cancelled, timed_out=self.timed_out)
            samples = tuple(self.samples)
            byte_samples = tuple(self.byte_samples)
            if self.encoded_outputs:
                result.update(encoded_bytes_total=self.encoded_bytes, encoded_outputs_total=self.encoded_outputs)
        if byte_samples:
            sizes = sorted(n for end, n in byte_samples if end >= now - _WINDOW_NS)
            def size(q: float) -> int:
                return sizes[math.ceil(q * len(sizes)) - 1] if sizes else 0
            result['encoded_size'] = dict(count=len(sizes), p50_bytes=size(.50), p95_bytes=size(.95),
                                          p99_bytes=size(.99), max_bytes=size(1.0))
        values = sorted(ns for end, ns in samples if end >= now - _WINDOW_NS)
        def ms(q: float) -> float:
            return round(values[math.ceil(q * len(values)) - 1] / 1_000_000, 3) if values else 0.0
        result['latency_ms'] = dict(count=len(values), p50_ms=ms(.50), p95_ms=ms(.95), p99_ms=ms(.99), max_ms=ms(1.0))
        return result


class _Outcome:
    __slots__ = ('timed_out', 'encoded_bytes')

    def __init__(self) -> None:
        self.timed_out = False
        self.encoded_bytes: int | None = None


_binding_lock = threading.Lock()
_current: dict[ResourceStage, _Stage] | None = None
_subscribers = 0


class ResourceStageSubscription:
    """Overlapping hosts share one process measurement, counted once per operation."""

    def __init__(self) -> None:
        global _current, _subscribers
        with _binding_lock:
            if _current is None:
                _current = {stage: _Stage() for stage in ResourceStage}
            self._stages = _current
            _subscribers += 1

    def detach(self) -> None:
        global _current, _subscribers
        with _binding_lock:
            if self._stages is not None:
                self._stages = None
                _subscribers -= 1
                if not _subscribers:
                    _current = None  # pending spans finish on the old generation only

    def snapshot(self) -> dict:
        stages = self._stages
        if stages is None:
            return {'available': False}
        now = _now_ns()
        return {'available': True, 'window_seconds': _WINDOW_NS // 1_000_000_000, 'sample_limit': _CAPACITY,
                'stages': {key.value: bucket.snapshot(now) for key, bucket in stages.items()}}


@contextmanager
def observe_stage(stage: ResourceStage, *, enabled: bool = True) -> Iterator[_Outcome | None]:
    """Only the caller's stage body may raise to its caller; never serialize across the body."""
    stages = _current if enabled else None
    if stages is None:
        yield None
        return
    try:
        bucket = stages[stage]  # closed label set; unknown labels never allocate
        outcome = _Outcome()
        start = _now_ns()
        with bucket.lock:
            bucket.active += 1
            bucket.peak = max(bucket.peak, bucket.active)
    except Exception:
        yield None
        return
    result = 'ok'
    try:
        yield outcome
    except (asyncio.CancelledError, FutureCancelled):
        result = 'cancelled'
        raise
    except TimeoutError:
        result = 'timed_out'
        raise
    except BaseException:
        result = 'failed'
        raise
    finally:
        try:
            with bucket.lock:
                bucket.active -= 1
                bucket.finished += 1
                if outcome.timed_out or result == 'timed_out':
                    bucket.timed_out += 1
                elif result == 'cancelled':
                    bucket.cancelled += 1
                elif result == 'failed':
                    bucket.failed += 1
                end = _now_ns()
                bucket.samples.append((end, max(0, end - start)))
                if outcome.encoded_bytes is not None and result == 'ok':
                    n = outcome.encoded_bytes
                    bucket.encoded_bytes += n
                    bucket.encoded_outputs += 1
                    bucket.byte_samples.append((end, n))
        except Exception:
            pass  # dropping a measurement cannot alter business/cancellation semantics


def record_elapsed_ms(stage: ResourceStage, elapsed_ms: int) -> None:
    """One externally timed completion (e.g. across a restart); monotonic clock only ages the window."""
    stages = _current
    if stages is not None:
        try:
            bucket = stages[stage]
            with bucket.lock:
                bucket.samples.append((_now_ns(), max(0, elapsed_ms) * 1_000_000))
                bucket.finished += 1
        except Exception:
            pass
