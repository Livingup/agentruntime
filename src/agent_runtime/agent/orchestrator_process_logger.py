"""A task-level, human-readable projection of orchestrator inputs and decisions."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime
from pathlib import Path

from agent_runtime.agent_definition.agent_definition import AgentDefinition
from agent_runtime.conversation_message.message.models import (
    LocalAgentMessage, Message, RemoteAgentMessage, TextPart, ToolMessage, ToolUsePart, UserMessage,
)
from agent_runtime.file_io import (
    AppendChannelConfig, AppendChannelContract, BackpressurePolicy, CallContext,
    ConcurrencyConflictError, Durability, FileIoFactory, FileIoService, FileUpdatePlan,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.tool.tool_execution_models import BaseToolResult


_LOG = logging.getLogger(__name__)
_CTX = CallContext(caller_id='orchestrator_process_log')
# Redact credentials everywhere, including a scalar pasted in prose rather than a structured field.
# The process log must not load provider configuration, OAuth accounts, or live secrets.
_SECRET = re.compile(r'''(?aix)
    (?<![a-z0-9])(?:api[-_ ]?key|(?:access|refresh|id|auth)[-_ ]?token|password|client[-_ ]?secret|authorization|(?<=[?&])key)
    \s*['"]?\s*[:=]\s*(?:bearer\s+|basic\s+)?(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;]+)
''')
_CREDENTIAL = re.compile(r'''(?ax)
    (?<![a-zA-Z0-9_])(?:
        (?i:bearer)[ \t]+[^\s,;]+
      | (?i:sk-)[A-Za-z0-9_-]+                          # OpenAI (incl. images/compatible APIs), Anthropic
      | AIza[A-Za-z0-9_-]{20,} | AQ\.[A-Za-z0-9_-]{20,} # Google API and authorization keys
      | ya29\.[A-Za-z0-9._~-]+ | 1//?[A-Za-z0-9_-]{20,} # Google OAuth access/refresh
      | (?:rt[_-]|v1\.refresh\.)[A-Za-z0-9._~-]{12,}    # Codex opaque OAuth refresh tokens
      | eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+ # OAuth access/ID token (JWT)
      | [A-Fa-f0-9]{24,64}\.[A-Za-z0-9_-]{8,}          # Zhipu key ID and secret, not a bare digest
    )
''')
_DEVICE_NAME = re.compile(r'(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)', re.I)
_ALLOWED_TOOLS = frozenset({
    'orchestration_manage_charter',
    'orchestration_mutate_plan',
    'orchestration_bind_assignment',
    'orchestration_adjudicate',
    'create_subagent',
    'send_agent_message',
    'end_subagent',
    'message_user',
    'file_create',
    'file_modify',
    'focus',
    'resolve',
})
_SENSITIVE_KEYS = frozenset({
    'api_key', 'apikey', 'access_token', 'refresh_token', 'id_token', 'auth_token',
    'token', 'password', 'client_secret', 'authorization', 'proxy_authorization',
    'secret', 'cookie', 'set_cookie',
})
_PLUMBING_KEYS = frozenset({'call_id', 'problem_id', 'type'})
_OMIT_OUTPUT_KEYS = frozenset({'turn_digest', 'work_order_markdown'})


def _scrub_text(value: object) -> str:
    if not isinstance(value, str):
        return ''
    return _CREDENTIAL.sub('[redacted]', _SECRET.sub('[redacted]', value))


def _inline_scrub(value: object) -> str:
    return ' '.join(_scrub_text(value).split())


def _short(value: object) -> str:
    return _inline_scrub(value).removeprefix('agent-instance-')[:12] or '?'


def _error(result: BaseToolResult) -> str:
    return f"{_inline_scrub(result.error_code) or 'Error'}: {_inline_scrub(result.error_message) or 'tool failed'}"


def _remote_send(use: ToolUsePart) -> bool:
    return (use.name == 'mcp_call_tool' and use.input.get('service_id') == 'lacp'
            and use.input.get('tool_name') == 'lacp_send_message')


def _sanitize_json_value(
    value: object,
    *,
    drop_root_keys: frozenset[str] = frozenset(),
    omit_keys: frozenset[str] = frozenset(),
) -> object:
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return _scrub_text(value)
    if isinstance(value, Mapping):
        sanitized: dict[str, object] = {}
        for k, v in value.items():
            key_str = str(k)
            if key_str in drop_root_keys or key_str in omit_keys:
                continue
            if key_str.lower().replace('-', '_') in _SENSITIVE_KEYS:
                sanitized[key_str] = '[redacted]'
            else:
                sanitized[key_str] = _sanitize_json_value(v, omit_keys=omit_keys)
        return sanitized
    if isinstance(value, (list, tuple)):
        return [_sanitize_json_value(item, omit_keys=omit_keys) for item in value]
    if hasattr(value, 'model_dump') and callable(value.model_dump):
        return _sanitize_json_value(value.model_dump(), drop_root_keys=drop_root_keys, omit_keys=omit_keys)
    if is_dataclass(value) and not isinstance(value, type):
        return _sanitize_json_value(asdict(value), drop_root_keys=drop_root_keys, omit_keys=omit_keys)
    return _scrub_text(str(value))


def _format_json_block(obj: object) -> str:
    return '```json\n' + json.dumps(obj, ensure_ascii=False, indent=2) + '\n```'


def _tool_record(use: ToolUsePart, result: BaseToolResult, failed: bool, stamp: str) -> str:
    args = use.input
    if use.name == 'message_user':
        raw_msg = args.get('message')
        msg_text = _scrub_text(raw_msg) if isinstance(raw_msg, str) else ''
        result_text = f'失败（{_error(result)}）' if failed else '已发送'
        return (
            f'\n### 中枢大脑调用 `message_user`（{stamp}）\n'
            f'- **调用内容**：\n'
            f'{msg_text}\n'
            f'- **调用结果**：{result_text}'
        )

    is_lacp = _remote_send(use)
    display_name = 'lacp_send_message' if is_lacp else use.name
    if is_lacp:
        raw_args = args.get('arguments', '')
        payload: object = None
        if isinstance(raw_args, Mapping):
            payload = raw_args
        elif isinstance(raw_args, str):
            try:
                parsed = json.loads(raw_args)
                if isinstance(parsed, Mapping):
                    payload = parsed
            except (TypeError, ValueError, RecursionError):
                payload = None
        if isinstance(payload, Mapping):
            in_obj = _sanitize_json_value(payload, drop_root_keys=_PLUMBING_KEYS)
        else:
            in_obj = {'arguments': _scrub_text(str(raw_args))}
    else:
        in_obj = _sanitize_json_value(args, drop_root_keys=_PLUMBING_KEYS)

    if failed:
        err_msg = result.error_message if isinstance(result.error_message, str) and result.error_message else 'tool failed'
        out_obj: object = {
            'success': False,
            'error_code': _inline_scrub(result.error_code) or 'Error',
            'error_message': _scrub_text(err_msg),
        }
    elif result.output is None:
        out_obj = {'success': True}
    else:
        out_obj = _sanitize_json_value(result.output, omit_keys=_OMIT_OUTPUT_KEYS)

    return (
        f'\n### 中枢大脑调用 `{display_name}`（{stamp}）\n'
        f'- **调用内容**：\n'
        f'{_format_json_block(in_obj)}\n'
        f'- **调用结果**：\n'
        f'{_format_json_block(out_obj)}'
    )


def _filename(task_id: str) -> str:
    # Runtime IDs are already lowercase ASCII. Other IDs get a disjoint, path-safe name
    # (including case aliases, Windows devices, traversal components and excessively long IDs).
    if (re.fullmatch(r'[a-z0-9_-][a-z0-9_.-]{0,119}', task_id) and not task_id.endswith('.')
            and not _DEVICE_NAME.match(task_id)):
        return task_id + '.md'
    return '~' + hashlib.sha256(task_id.encode('utf-8')).hexdigest() + '.md'


@dataclass(frozen=True, slots=True)
class TaskProcessLog:
    """Only a capability-checked binding may append facts; callers supply no file path."""
    logger: OrchestratorProcessLogger
    task_id: str

    async def incoming(self, msg: Message) -> None:
        if type(msg) not in (UserMessage, LocalAgentMessage, RemoteAgentMessage):
            return

        def render(stamp: str) -> str:
            if isinstance(msg, RemoteAgentMessage):
                heading = f'## 远程 Agent 消息 [{_inline_scrub(msg.sender_name)} {_short(msg.sender_instance_id)}]（{stamp}）'
            elif isinstance(msg, LocalAgentMessage):
                heading = f'## 子 Agent 消息 [{_inline_scrub(msg.sender_name)} {_short(msg.sender_instance_id)}]（{stamp}）'
            else:
                heading = f'## 用户消息（{stamp}）'
            raw_body = '\n'.join(p.text for p in msg.content if isinstance(p, TextPart))
            body = _scrub_text(raw_body)
            return f'\n---\n\n{heading}\n{body}'

        await self.logger._append(self.task_id, render)

    async def record_tool_batch(self, uses: Sequence[ToolUsePart], message: ToolMessage, results: Sequence[BaseToolResult]) -> None:
        # The dispatcher returns these three collections in the original call order.
        facts = [
            (u, r, p.is_error or not r.success)
            for u, p, r in zip(uses, message.results, results)
            if u.name in _ALLOWED_TOOLS or _remote_send(u)
        ]
        if facts:
            await self.logger._append(self.task_id, lambda stamp: '\n'.join(_tool_record(*fact, stamp) for fact in facts))

    async def boundary(self, name: str, detail: str = '') -> None:
        # Flow-control boundaries (PAUSE / TASK COMPLETED / TASK FAILED / INTERRUPTED / ASSISTANT_TEXT)
        # are intentionally excluded so the log stays strictly focused on incoming messages and decisions.
        return None


class OrchestratorProcessLogger:
    """Loop-owned bounded channel LRU. Disk I/O and narrative formatting never run on the loop."""

    def __init__(self, log_dir: str | Path, *, file_io_service: FileIoService | None = None,
                 enabled: bool = True, max_open_channels: int = 32) -> None:
        self._root = Path(log_dir)
        self._service = file_io_service
        self._owns_service = file_io_service is None
        self._enabled = enabled
        self._capacity = max(1, min(32, max_open_channels))
        self._channels: OrderedDict[Path, AppendChannelContract] = OrderedDict()
        self._admission = asyncio.Lock()

    def bind(self, task_id: str, definition_id: str, definition: AgentDefinition | None) -> TaskProcessLog | None:
        if not self._enabled or definition_id in {'problem-worker', 'Scout'}:
            return None
        if definition is None:
            eligible = definition_id == 'task-orchestrator'
        else:
            eligible = (not getattr(definition, 'disabled', False) and
                        (any(name.startswith('orchestration_') for name in getattr(definition, 'tool_ids', ())) or
                         getattr(getattr(definition, 'general_system_prompt', None), 'template_id', None) == 'runtime.task_orchestrator'))
        return TaskProcessLog(self, task_id) if eligible else None

    def _io(self) -> FileIoService:
        if self._service is None:  # stand-alone factory; the server always lends its service
            self._service = FileIoFactory.create()
        return self._service

    async def _ensure_header(self, path: Path) -> None:
        io = self._io()
        try:
            if (await io.stat(path, ctx=_CTX)).size:
                return
        except FileNotFoundError:
            pass
        started_at = datetime.now().astimezone().strftime('%Y-%m-%d %H:%M:%S')
        header = (
            f'# 中枢大脑过程日志\n'
            f'任务 ID：{path.stem}\n'
            f'开始时间：{started_at}\n'
        ).encode('utf-8')
        # Create-if-absent, or CAS only an *empty* version. Never replace an existing narrative.
        try:
            await io.atomic_update(path, lambda _, src: FileUpdatePlan(None, None if src.read(1) else header),
                                   on_missing=lambda _: FileUpdatePlan(None, header), bounded_transform=True, ctx=_CTX)
        except (FileExistsError, ConcurrencyConflictError):
            if not (await io.stat(path, ctx=_CTX)).size:
                raise

    async def _open(self, path: Path) -> AppendChannelContract:
        io = self._io()
        if len(self._channels) >= self._capacity:
            _, oldest = self._channels.popitem(last=False)
            slot = oldest.channel_id
            await io.close_append_channel(slot)
        else:
            # A failed cold open may have evicted a non-last slot. Choose a genuinely free ID.
            busy = {channel.channel_id for channel in self._channels.values()}
            slot = next(name for i in range(self._capacity) if (name := f'orchestrator-log-{i}') not in busy)
        await self._ensure_header(path)
        config = AppendChannelConfig(channel_id=slot, durability=Durability.BUFFERED,
                                     backpressure=BackpressurePolicy.DROP_OLDEST, buffer_size_bytes=64 * 1024,
                                     max_pending_buffers=8, flush_interval_ms=50)
        opening = asyncio.create_task(monitored_to_thread(io.open_append_channel_sync, path, config,
            caller='orchestrator_process_log', operation='process_log.open', pool=BlockingPool.DIAGNOSTIC))
        try:
            channel = await asyncio.shield(opening)
        except asyncio.CancelledError:
            # A native worker cannot be cancelled. Do not leak its registered channel on shutdown.
            channel = await opening
            await io.close_append_channel(channel.channel_id)
            raise
        self._channels[path] = channel
        return channel

    async def _append(self, task_id: str, render: Callable[[str], str]) -> None:
        try:
            path = self._root / _filename(task_id)
            stamp = datetime.now().astimezone().strftime('%H:%M:%S')
            payload = lambda: (render(stamp) + '\n').encode('utf-8', errors='replace')
            channel = self._channels.get(path)
            if channel is not None:
                self._channels.move_to_end(path)
                channel.try_append(payload)
                return
            async with self._admission:
                channel = self._channels.get(path) or await self._open(path)
                self._channels.move_to_end(path)
                channel.try_append(payload)
        except Exception as exc:
            _LOG.debug('Process log append skipped (%s)', type(exc).__name__)

    async def close(self) -> None:
        """Drain our channels only. A second engine in the same host can reopen until its own close."""
        async with self._admission:
            while self._channels:
                _, channel = self._channels.popitem(last=False)
                try:
                    await self._io().close_append_channel(channel.channel_id)
                except Exception as exc:
                    _LOG.debug('Process log close failed (%s)', type(exc).__name__)
            if self._owns_service and self._service is not None:
                await self._service.aclose()
                self._service = None

    async def read(self, task_id: str) -> AsyncIterator[memoryview]:
        """Serve an existing file, including historical logs, without opening a writer or a cache."""
        path = self._root / _filename(task_id)
        io = self._io()
        # Check existence before the HTTP response headers are committed.
        await io.stat(path, ctx=_CTX)
        return io.stream_read(path, ctx=_CTX)
