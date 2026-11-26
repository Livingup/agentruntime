"""A task-level, human-readable projection of orchestrator decisions (not a conversation trace)."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from html.parser import HTMLParser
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
_BODY_LIMIT = 6000
_CTX = CallContext(caller_id='orchestrator_process_log')
_BLOCKS = frozenset('p br div li tr section article header footer h1 h2 h3 h4 pre blockquote hr'.split())
_HIDDEN = frozenset({'script', 'style', 'template', 'head'})
_FENCED = re.compile(r'```(?:json|http)\b.*?(?:```|\Z)', re.I | re.S)
_JSON_START = re.compile(r'\{\s*(?:"|\})|\[\s*(?:\{|\[|"|\]|-?\d|true\b|false\b|null\b)')
_HTTP_HEAD = re.compile(r'(?im)^[ \t]*(?:(?:GET|HEAD|POST|PUT|PATCH|DELETE|OPTIONS)\s+\S+\s+HTTP/[\d.]+|HTTP/[\d.]+\s+\d{3})[^\r\n]*(?:\r?\n[\w-]+[ \t]*:[^\r\n]*)*')
_HEADER = re.compile(r'(?im)^[ \t]*(?:authorization|proxy-authorization|cookie|set-cookie|x-[\w-]+|host|user-agent|accept(?:-[\w-]+)?|content-[\w-]+)\s*:[^\r\n]*')
# Redact before truncation, including a scalar pasted in prose rather than an HTTP/JSON field.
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
_PLAN_TOOLS = {
    'orchestration_manage_charter': 'CHARTER', 'orchestration_mutate_plan': 'MUTATE',
    'orchestration_bind_assignment': 'BIND', 'orchestration_adjudicate': 'ADJUDICATE',
}
_COMM_TOOLS = frozenset({'message_user', 'create_subagent', 'send_agent_message', 'end_subagent'})


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in _HIDDEN:
            self.hidden += 1
        elif tag in _BLOCKS:
            self.parts.append('\n')
        elif tag in {'th', 'td'}:
            self.parts.append(' ')

    def handle_endtag(self, tag):
        if tag in _HIDDEN:
            self.hidden = max(0, self.hidden - 1)
        elif tag in _BLOCKS:
            self.parts.append('\n')

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def _plain(value: object) -> str:
    """Only scalar display text is eligible; never stringify a request, result, or metadata object."""
    if not isinstance(value, str):
        return ''
    text = _FENCED.sub('[structured content omitted]', value)
    if '<' in text or '&' in text:
        parser = _TextExtractor()
        try:
            parser.feed(text)
            parser.close()
            text = ''.join(parser.parts)
        except (ValueError, AssertionError):
            return '[malformed markup omitted]'
    # Error messages and human messages may themselves quote an HTTP/JSON envelope.
    chunks: list[str] = []
    pos = 0
    while match := _JSON_START.search(text, pos):
        chunks.append(text[pos:match.start()])
        try:
            _, pos = json.JSONDecoder().raw_decode(text, match.start())
        except (ValueError, RecursionError):
            # Do not echo even a partial JSON request from a validation error.
            chunks.append('[structured content omitted]')
            pos = len(text)
            break
        chunks.append('[structured content omitted]')
    chunks.append(text[pos:])
    text = _HEADER.sub('[header omitted]', _HTTP_HEAD.sub('[HTTP omitted]', ''.join(chunks)))
    text = _CREDENTIAL.sub('[redacted]', _SECRET.sub('[redacted]', text))
    return '\n'.join(line.strip() for line in text.splitlines() if line.strip())


def _limit(text: str, limit: int) -> str:
    return text if len(text) <= limit else f'{text[:limit]} … [truncated; {len(text)} characters]'


def _inline(value: object, limit: int = 300) -> str:
    return _limit(' '.join(_plain(value).split()), limit)


def _short(value: object) -> str:
    return _inline(value).removeprefix('agent-instance-')[:12] or '?'


def _items(value: object) -> Sequence:
    return value if isinstance(value, (tuple, list)) else ()


def _rows(value: object):
    return (row for row in _items(value) if isinstance(row, Mapping))


def _words(*values: object) -> str:
    return ' '.join(filter(None, (_inline(v) for v in values)))


def _error(result: BaseToolResult) -> str:
    return f"{_inline(result.error_code) or 'Error'}: {_inline(result.error_message, 500) or 'tool failed'}"


def _entry(label: str, stamp: str, body: str = '', suffix: str = '') -> str:
    lines = [f'{label} ({stamp})' + (f' {suffix}' if suffix else '')]
    lines.extend('  ' + line for line in _limit(body, _BODY_LIMIT).splitlines())
    return '\n'.join(lines)


def _remote_send(use: ToolUsePart) -> bool:
    return (use.name == 'mcp_call_tool' and use.input.get('service_id') == 'lacp'
            and use.input.get('tool_name') == 'lacp_send_message')


def _communication(use: ToolUsePart, result: BaseToolResult, failed: bool, stamp: str) -> str:
    args = use.input
    out = result.output if isinstance(result.output, Mapping) else {}
    status = _inline(out.get('delivery') or out.get('status'))
    if use.name == 'message_user':
        label = f">>> USER ({_inline(args.get('action'))})"
        body = _plain(args.get('message'))
        choices = [_words(o.get('label'), o.get('description')) for o in _rows(args.get('options'))]
        if choices:
            body += '\nOptions: ' + ' | '.join(choices)
        status = ''
    elif use.name == 'create_subagent':
        label = f">>> SUBAGENT [CREATE {_inline(args.get('agent_definition_id'))} -> {_short(out.get('child_agent_instance_id'))}]"
        body = _plain(args.get('initial_message'))
    elif use.name == 'send_agent_message':
        label = f">>> SUBAGENT [SEND -> {_short(args.get('to_agent_instance_id'))}]"
        body = _plain(args.get('content'))
    elif use.name == 'end_subagent':
        ids = ', '.join(map(_short, _items(args.get('child_agent_instance_ids'))))
        label = f'>>> SUBAGENT [END {ids}]'
        body = _plain(args.get('reason'))
        if 'success_count' in out and isinstance(out['success_count'], int):
            status = f"released {out['success_count']}"
            if isinstance(out.get('failed_count'), int) and out['failed_count']:
                status += f"; ! FAILED {out['failed_count']}"
    else:
        # LACP is wrapped by an MCP meta-tool. Inspect only the message and destination.
        try:
            payload = json.loads(args.get('arguments', ''))
        except (TypeError, ValueError, RecursionError):
            payload = {}
        payload = payload if isinstance(payload, Mapping) else {}
        label = f">>> REMOTE [SEND -> {_short(payload.get('to_instance_id'))}]"
        body = _plain(payload.get('content'))
        status = 'accepted' if not failed else ''
    return _entry(label, stamp, body, '! FAILED ' + _error(result) if failed else status)


def _op_summary(op: Mapping) -> str:
    kind = _inline(op.get('op_type'))
    target = _words(op.get('node_id') or op.get('temp_ref'), op.get('parent_node_id'),
                    op.get('from_node_id'), op.get('relation'), op.get('to_node_id') or op.get('target_node_id'))
    parts = [kind, target]
    if op.get('status'):
        status = _inline(op['status'])
        parts.append(f'-> {status}' if kind == 'REVISE' else f'status={status}')
    if op.get('execution_mode'):
        parts.append(f"[{_inline(op['execution_mode'])}]")
    if op.get('assignee_instance_id') or op.get('assignee_definition_id'):
        parts.append('@' + _words(op.get('assignee_definition_id'), _short(op['assignee_instance_id']) if op.get('assignee_instance_id') else ''))
    parts.extend(_inline(op.get(k)) for k in ('statement', 'resolution_summary', 'reason', 'abandon_reason'))
    parts.extend(_inline(child.get('statement')) for child in _rows(op.get('children')))
    return ' '.join(filter(None, parts))


def _write_result(out: Mapping) -> list[str]:
    lines = []
    for field, label in (('assignment_id', 'assignment'), ('node_ids', 'nodes'), ('approach_ids', 'approaches'),
                         ('claim_ids', 'claims'), ('artifact_ids', 'artifacts'),
                         ('cancelled_assignment_ids', 'cancelled'), ('invalidated_claim_ids', 'invalidated')):
        value = out.get(field)
        text = ', '.join(_inline(v) for v in value) if isinstance(value, (tuple, list)) else _inline(value)
        if text:
            lines.append(f'{label}: {text}')
    for change in _rows(out.get('status_changes')):
        lines.append(_words(change.get('node_id'), change.get('previous_status') or 'new', '->', change.get('status')))
    for ref in _rows(out.get('running_assignments_requiring_steer')):
        lines.append(_words('steer:', ref.get('assignment_id'), ref.get('node_id')))
    lines.extend('warning: ' + _inline(w, 500) for w in _items(out.get('warnings')))
    return lines


def _plan(use: ToolUsePart, result: BaseToolResult, failed: bool, stamp: str) -> str:
    args = use.input
    kind = _PLAN_TOOLS[use.name]
    label = f'PLAN/{kind}'
    action = _inline(args.get('action'))
    lines = [_inline(args.get('rationale'), 800)]
    if kind == 'CHARTER':
        label += f' ({action})'
        lines.insert(0, _words(args.get('title'), args.get('objective')))
        lines.extend(_words(c.get('id'), c.get('description')) for c in _rows(args.get('acceptance_criteria')))
    elif kind == 'MUTATE':
        lines.extend(_op_summary(op) for op in _rows(args.get('ops')))
    elif kind == 'BIND':
        label = 'PLAN/' + {'ATTACH_INSTANCE': 'ATTACH', 'MARK_SYNCED': 'SYNCED'}.get(action, action)
        lines.append(_words(args.get('assignment_id'), args.get('node_id'), args.get('role'), args.get('agent_definition_id'),
                            _short(args['child_agent_instance_id']) if args.get('child_agent_instance_id') else '', args.get('reason')))
        lines.extend([' '.join(_inline(v) for v in _items(args.get('owned_paths'))), _inline(args.get('extra_instructions'))])
    else:
        verb = {'SETTLE_ASSIGNMENT': 'SETTLE', 'MANAGE_CLAIM': 'CLAIM'}.get(action, action)
        label += f' ({verb})'
        lines.append(_words(args.get('assignment_id'), args.get('node_id'), args.get('verdict'), args.get('claim_op'), args.get('claim_id')))
        lines.extend(_inline(args.get(k), 800) for k in ('resolution_summary', 'reject_reason'))
        claims = [args.get('claim'), *_rows(args.get('claims_to_record'))]
        lines.extend(_words(c.get('status'), c.get('statement')) for c in claims if isinstance(c, Mapping))
        lines.extend(_words(a.get('kind'), a.get('summary')) for a in _rows(args.get('artifacts_to_record')))
    intent = '\n'.join('  ' + line for line in lines if line)
    # Result/warnings must survive even a long batch of operations. Never dump a whole WriteResult.
    net = ['! ERROR ' + _error(result)] if failed else _write_result(result.output if isinstance(result.output, Mapping) else {})
    return '\n'.join(filter(None, (f'{label} ({stamp})', _limit(intent, _BODY_LIMIT),
                                  _limit('\n'.join('  ' + line for line in net) or '  OK', _BODY_LIMIT))))


def _tool_record(use: ToolUsePart, result: BaseToolResult, failed: bool, stamp: str) -> str:
    if use.name in _COMM_TOOLS or _remote_send(use):
        return _communication(use, result, failed, stamp)
    if use.name in _PLAN_TOOLS:
        return _plan(use, result, failed, stamp)
    if use.name in {'focus', 'resolve'}:
        details = _words(use.input.get('title') or ('resume' if use.name == 'focus' else ''),
                         use.input.get('outcome'), use.input.get('conclusion'))
        if failed:
            details += ' ! ERROR ' + _error(result)
        return _entry(use.name.upper(), stamp, suffix=details)
    return f'! TOOL FAILED [{_inline(use.name)}] {_error(result)}'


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
            label = '<<< USER'
            if isinstance(msg, (LocalAgentMessage, RemoteAgentMessage)):
                role = 'REMOTE' if isinstance(msg, RemoteAgentMessage) else 'SUBAGENT'
                label = f'<<< {role} [{_inline(msg.sender_name)} {_short(msg.sender_instance_id)}]'
            body = '\n'.join(p.text for p in msg.content if isinstance(p, TextPart))
            return _entry(label, stamp, _plain(body))

        await self.logger._append(self.task_id, render)

    async def record_tool_batch(self, uses: Sequence[ToolUsePart], message: ToolMessage, results: Sequence[BaseToolResult]) -> None:
        # The dispatcher returns these three collections in the original call order.
        facts = [(u, r, p.is_error or not r.success) for u, p, r in zip(uses, message.results, results)
                 if p.is_error or not r.success or u.name in _COMM_TOOLS or u.name in _PLAN_TOOLS
                 or u.name in {'focus', 'resolve'} or _remote_send(u)]
        if facts:
            await self.logger._append(self.task_id, lambda stamp: '\n'.join(_tool_record(*fact, stamp) for fact in facts))

    async def boundary(self, name: str, detail: str = '') -> None:
        if name == 'ASSISTANT_TEXT (no tool)':
            await self.logger._append(self.task_id, lambda stamp: _entry(name, stamp, _plain(detail)))
        else:
            await self.logger._append(self.task_id, lambda stamp: _entry(name, stamp, suffix=_inline(detail, 640)))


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
        header = (f'# Orchestrator process log\nTask: {path.stem}\n'
                  f'Opened (UTC): {datetime.now(timezone.utc).isoformat(timespec="seconds")}\n').encode()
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
            stamp = datetime.now(timezone.utc).strftime('%H:%M:%S')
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
