# -*- coding: utf-8 -*-
"""显式受管映射由 sessions.json 恢复；事件、时间和累计确认前沿由顺序 WAL 恢复。
按会话/代的定宽位置文件只是共享 WAL 的可重建投影。热查询只读目标序号范围；
启动、迁移或替换后从权威数据安装位置表，绝不把旧偏移或内存前缀当作恢复真值。
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from struct import Struct
from threading import RLock
from typing import Any
from zlib import crc32

from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage, utc_millis

from agent_runtime.file_io import CallContext, Durability, open_shared_reader, replace_file
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.lasp_client.models import ManagedClientSessionRecord

logger = logging.getLogger(__name__)

SESSIONS_VERSION = 2
WAL_FILENAME = "lasp_client_events.wal.jsonl"
_WAL_OPS = ("ev", "ack", "del")
_CALLER = "lasp_client"

_Key = tuple[str, int]
_BODY = Struct('>QQQqQ')  # WAL offset, row length, event bytes, UTC ms (-1 unknown), bytes before row
_SLOT = Struct('>QQQqQI')  # 44 bytes: checksum binds optional diagnostics to this stream and seq
_SEQ = Struct('>Q')
PAGE_RECORDS = 128
PAGE_BYTES = 256 * 1024


@dataclass(slots=True)
class _Stream:
    """Cold scratch only; never attach the event/offset dictionary to the store."""
    events: dict[int, tuple[dict, int, int]] = field(default_factory=dict)
    seq: int = 0
    timestamp: str | None = None
    ack: int = 0


@dataclass(slots=True)
class _Span:
    # Only one small descriptor per live generation, irrespective of backlog.
    first: int
    last: int
    ack: int
    min_bytes: int = 0  # conservative lower bound: avoid reading a whole slot page for one freed frame
    end_bytes: int = 0  # relative to this table, reset on compaction
    head: tuple[int, int] | None = None  # UTC ms and bytes before ack+1; None = pending
    salt: int = 0


def _span(key: _Key, first: int, last: int, ack: int) -> _Span:
    return _Span(first, last, ack, salt=crc32(f'{key[1]}:{key[0]}'.encode('utf-8')))


def _slot_bytes(span: _Span, ev: dict, pos: int, length: int, size: int) -> bytes:
    stamp = utc_millis(ev.get('timestamp'))
    body = _BODY.pack(pos, length, size, stamp, span.end_bytes)
    return body + crc32(body, crc32(_SEQ.pack(int(ev['seq'])), span.salt)).to_bytes(4, 'big')


def _indexed(span: _Span, seq: int, slot: bytes, size: int) -> None:
    if seq == span.ack + 1:
        span.head = (_SLOT.unpack(slot)[3], span.end_bytes)
    span.end_bytes += size
    span.min_bytes = min(span.min_bytes or size, size)


def _slot_head(span: _Span, seq: int, parts: tuple) -> tuple[int, int] | None:
    pos, length, size, stamp, before, check = parts
    if (not length or not size or stamp < -1 or before + size > span.end_bytes or
            crc32(_BODY.pack(pos, length, size, stamp, before), crc32(_SEQ.pack(seq), span.salt)) != check):
        return None
    return stamp, before


def _wal_encode(records: Sequence[dict[str, Any]]) -> bytes:
    """把 WAL 记录编码为 JSONL 字节（每行一条记录，行尾带换行）。"""
    with observe_stage(ResourceStage.LASP_WAL_ENCODE) as sample:
        data = b"".join(
            (json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
            for rec in records
        )
        if sample is not None:
            sample.encoded_bytes = len(data)
        return data


def _decode_line(raw: bytes) -> dict:
    record = json.loads(raw)
    if not isinstance(record, dict) or record.get('op') not in _WAL_OPS:
        raise ValueError('invalid LASP WAL record')
    return record


def _event_size(event: dict) -> int:
    return len(json.dumps(event, ensure_ascii=False, separators=(',', ':')).encode('utf-8'))


def _fold(streams: dict[_Key, _Stream], rec: dict, offset: int, length: int) -> None:
    item = rec['event'] if rec['op'] == 'ev' else rec
    inst = str(item['instance_id']).strip()
    if not inst:
        raise ValueError('empty LASP WAL instance')
    if rec['op'] == 'del' and 'epoch' not in rec:
        for key in [k for k in streams if k[0] == inst]:
            del streams[key]
        return
    key = (inst, int(item['epoch']))
    if rec['op'] == 'del':
        streams.pop(key, None)
        return
    seq = int(item['seq'])
    if key[1] < 1 or seq < 1:
        raise ValueError('invalid LASP WAL epoch/seq')
    s = streams.setdefault(key, _Stream())
    if seq >= s.seq:
        s.seq = seq
        s.timestamp = item.get('timestamp') or s.timestamp
    if rec['op'] == 'ack':
        s.ack = max(s.ack, seq)
    elif seq > s.ack:
        s.events[seq] = (item, offset, length)


def _scan(data: bytes, legacy: dict[str, list[dict]]) -> tuple[dict[_Key, _Stream], int, list[int]]:
    streams: dict[_Key, _Stream] = {}
    for events in legacy.values():
        for ev in events:
            _fold(streams, {'op': 'ev', 'event': ev}, -1, 0)
    skipped, count, pos = [], 0, 0
    for line, raw in enumerate(BytesIO(data), 1):
        if raw.strip():
            try:
                _fold(streams, _decode_line(raw), pos, len(raw))
                count += 1
            except (ValueError, KeyError, TypeError):
                skipped.append(line)
        pos += len(raw)
    for s in streams.values():
        s.events = {n: s.events[n] for n in sorted(s.events) if n > s.ack}
        if s.events:
            first = next(iter(s.events))
            if s.seq - first + 1 != len(s.events) or (s.ack and first != s.ack + 1):
                raise ValueError('LASP WAL has an incomplete replay frontier; original files preserved')
            s.ack = first - 1  # old compacted v2 files carried only the live suffix
    return streams, count, skipped


def _positions(streams: dict[_Key, _Stream]) -> tuple[dict[_Key, _Span], dict[_Key, bytes]]:
    spans, data = {}, {}
    for key, s in streams.items():
        spans[key] = _span(key, next(iter(s.events), s.seq + 1), s.seq, s.ack)
        if s.events:
            table = bytearray()
            for ev, pos, length in s.events.values():
                size = _event_size(ev)
                slot = _slot_bytes(spans[key], ev, pos, length, size)
                table.extend(slot)
                _indexed(spans[key], int(ev['seq']), slot, size)
            data[key] = bytes(table)
    return spans, data


def _compact_image(streams: dict[_Key, _Stream]):
    """Build new offsets against the actual output bytes. No second decode of the replacement."""
    output = BytesIO()
    spans, tables, count = {}, {}, 0
    for (inst, ep), s in sorted(streams.items()):
        if s.ack:
            fence = {'op': 'ack', 'instance_id': inst, 'epoch': ep, 'seq': s.ack}
            if s.seq == s.ack and s.timestamp:
                fence['timestamp'] = s.timestamp
            output.write(_wal_encode([fence]))
            count += 1
        key = (inst, ep)
        spans[key] = _span(key, next(iter(s.events), s.seq + 1), s.seq, s.ack)
        if s.events:
            table = bytearray()
            for ev, _, _ in s.events.values():
                row = _wal_encode([{'op': 'ev', 'event': ev}])
                size = _event_size(ev)
                slot = _slot_bytes(spans[key], ev, output.tell(), len(row), size)
                table.extend(slot)
                _indexed(spans[key], int(ev['seq']), slot, size)
                output.write(row)
            tables[key] = bytes(table)
            count += len(s.events)
    return output.getvalue(), spans, tables, count


def _slots(table: bytes):
    return _SLOT.iter_unpack(table)


class ManagedLaspSessionStore:
    """仅保存本客户端通过 LASP 显式创建/托管的会话与未 ACK 上行缓冲（分轨账本，见模块说明）。"""

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        file_io_service: Any | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._file_io_service = file_io_service
        self._lock = RLock()
        self._wal_write_lock: asyncio.Lock | None = None
        self._wal_pending_records = 0
        self._prepared_path: Path | None = None
        self._cached_path: tuple[str, Path] | None = None
        self._spans: dict[_Key, _Span] = {}
        self._wal_end = 0
        self._index_fault = False
        self._pending_deleted_instance_ids: list[str] = []
        # Most recent validated business page only, never a per-event mirror of the backlog.
        self._perf_page: tuple[_Span, int, list] | None = None

    def get_pending_deleted_instance_ids(self) -> list[str]:
        with self._lock:
            return list(self._pending_deleted_instance_ids)

    @staticmethod
    def _normalize_deleted_ids(deleted_instance_ids: Sequence[str] | None) -> list[str]:
        if not deleted_instance_ids:
            return []
        return sorted({str(item).strip() for item in deleted_instance_ids if isinstance(item, str) and item.strip()})

    # ── 路径与状态 ──
    def _file_path(self) -> Path:
        root = str(self._data_dir_accessor())
        cached = self._cached_path
        if cached is None or cached[0] != root:
            cached = self._cached_path = (root, (Path(root).expanduser() / 'lasp_client_sessions.json').resolve())
        return cached[1]

    def _wal_path(self) -> Path:
        return self._file_path().with_name(WAL_FILENAME)

    @property
    def wal_path(self) -> Path:
        return self._wal_path()

    @property
    def wal_pending_records(self) -> int:
        """自上次加载 / 压缩以来 WAL 累计追加的记录数（用于触发压缩）。"""
        with self._lock:
            return self._wal_pending_records

    def _write_lock(self) -> asyncio.Lock:
        # 延迟创建：绑定到首次使用它的事件循环
        lock = self._wal_write_lock
        if lock is None:
            lock = asyncio.Lock()
            self._wal_write_lock = lock
        return lock

    @staticmethod
    async def _in_thread(fn: Callable[[], Any], operation: str) -> Any:
        return await monitored_to_thread(fn, caller=_CALLER, operation=operation, pool=BlockingPool.FILE_RESOURCE)

    @staticmethod
    def _warn_skipped(skipped: list[int], wal_path: Path) -> None:
        if skipped:
            logger.warning(
                "LASP 客户端事件 WAL 存在损坏/半行记录，已跳过 %d 行（行号示例：%s）：%s",
                len(skipped),
                ",".join(str(n) for n in skipped[:8]),
                wal_path,
            )

    # ── 编解码（纯函数） ──
    @staticmethod
    def _decode_payload(raw_text: str) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        payload = json.loads(raw_text)
        if (not isinstance(payload, dict) or payload.get("version", 1) not in (1, SESSIONS_VERSION)
                or not isinstance(payload.get("sessions"), list)):
            raise ValueError("LASP ledger: invalid session metadata; original files preserved")
        records = [ManagedClientSessionRecord.from_dict(item) for item in payload["sessions"]]
        if (any(not r.lasp_instance_id or not r.runtime_instance_id for r in records)
                or len({r.lasp_instance_id for r in records}) != len(records)):
            raise ValueError("LASP ledger: ambiguous session metadata; original files preserved")
        # 旧版（version 无 / 1）内嵌 buffered_events：仅用于加载兼容，不做任何截断
        buffered_raw = payload.get("buffered_events") or {}
        buffered: dict[str, list[dict[str, Any]]] = {}
        if isinstance(buffered_raw, dict):
            for inst_id, events in buffered_raw.items():
                if isinstance(events, list):
                    buffered[str(inst_id)] = [ev for ev in events if isinstance(ev, dict)]
        return records, buffered

    @staticmethod
    def _decode_deleted_ids(raw_text: str) -> list[str]:
        payload = json.loads(raw_text)
        raw_ids = payload.get("deleted_instance_ids") if isinstance(payload, dict) else None
        if not isinstance(raw_ids, list):
            return []
        return sorted({str(item).strip() for item in raw_ids if isinstance(item, str) and item.strip()})

    @staticmethod
    def _encode_payload(
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
        *,
        deleted_instance_ids: Sequence[str] | None = None,
    ) -> bytes:
        # version 2：会话文件只存元数据；未 ACK 事件由伴生 WAL 承载（参数保留以兼容既有签名）
        del buffered_events
        clean_deleted = ManagedLaspSessionStore._normalize_deleted_ids(deleted_instance_ids)
        with observe_stage(ResourceStage.LASP_METADATA_ENCODE) as sample:
            body: dict[str, Any] = {
                "version": SESSIONS_VERSION,
                "sessions": [r.to_dict() for r in records if not r.deleted],
            }
            if clean_deleted:
                body["deleted_instance_ids"] = clean_deleted
            data = json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")
            if sample is not None:
                sample.encoded_bytes = len(data)
            return data

    @staticmethod
    def _wal_records_from_buffered(buffered_events: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        for inst_id, events in buffered_events.items():
            if not events:
                continue
            records.extend(
                {"op": "ev", "event": ev} for ev in events if isinstance(ev, dict)
            )
        return records

    def _inspect(self, metadata: bytes, wal: bytes):
        if not metadata and wal.strip():
            raise ValueError('LASP ledger: WAL without session metadata; original files preserved')
        raw_text = metadata.decode('utf-8') if metadata else ""
        records, legacy = self._decode_payload(raw_text) if metadata else ([], {})
        deleted_ids = self._decode_deleted_ids(raw_text) if metadata else []
        with self._lock:
            self._pending_deleted_instance_ids = deleted_ids
        streams, count, skipped = _scan(wal, legacy)
        self._warn_skipped(skipped, self._wal_path())
        known = {r.lasp_instance_id for r in records}
        if any(s.events and inst not in known for (inst, _), s in streams.items()):
            raise ValueError('LASP ledger: WAL has live events without session metadata; original files preserved')
        for i, r in enumerate(records):
            s = streams.get((r.lasp_instance_id, r.epoch))
            if s and (s.seq > r.seq or (s.seq == r.seq and not r.updated_at)):
                records[i] = replace(r, seq=s.seq, updated_at=s.timestamp or r.updated_at)
        return records, streams, count

    @staticmethod
    def _loaded(records, streams):
        events = {}
        for (inst, _), s in sorted(streams.items()):
            if s.events:
                events.setdefault(inst, []).extend(ev for ev, _, _ in s.events.values())
        return records, events

    def _position_path(self, key: _Key) -> Path:
        inst, epoch = key
        name = sha256(inst.encode('utf-8')).hexdigest()
        return self._file_path().parent / 'lasp_client_positions' / f'{name}.{epoch}.pos'

    @property
    def positions_unavailable(self) -> bool:
        return self._index_fault

    def _perf_frontier(self, inst: str, epoch: int, ack: int) -> tuple[int, int] | None:
        """Cached UTC ms and live compact bytes. No locks or I/O."""
        span = self._spans.get((inst, epoch))
        if span is not None and span.ack == ack and span.head is not None and span.last > ack:
            stamp, before = span.head
            return stamp, span.end_bytes - before
        return None

    def _perf_resident_head(self, inst: str, epoch: int, ack: int, stamp: int, remaining_bytes: int) -> None:
        span = self._spans.get((inst, epoch))
        if span is not None and span.ack == ack and 0 < remaining_bytes <= span.end_bytes and span.last > ack:
            span.head = stamp, span.end_bytes - remaining_bytes

    @property
    def _perf_can_read_head(self) -> bool:
        return callable(getattr(self._file_io_service, 'scan_file', None))

    async def _perf_read_head(self, inst: str, epoch: int, ack: int, still_current: Callable[[], bool]) -> bool:
        """Optional single-slot observation, outside all application locks; never sets _index_fault."""
        key = (inst, epoch)
        span = self._spans.get(key)
        seq = ack + 1
        if (span is None or span.ack != ack or span.head is not None or not span.first <= seq <= span.last
                or self._index_fault or self._prepared_path is None or not still_current()):
            return False
        prepared = self._prepared_path
        offset = (seq - span.first) * _SLOT.size

        def one_slot(_path, stream):
            stream.seek(offset)
            return stream.read(_SLOT.size)

        # A point.read() here could singleflight with a business one-slot refill, sharing
        # its error/latency. The existing scan_file worker owns a separate policy-checked handle.
        raw = await self._file_io_service.scan_file(self._position_path(key), one_slot,
                                                    ctx=CallContext(caller_id='lasp_head_observer'))
        if (not still_current() or self._spans.get(key) is not span or span.ack != ack or self._index_fault
                or self._prepared_path != prepared or span.head is not None):
            return False  # no old generation, ACK or table may publish its result
        parts = _SLOT.unpack(raw)
        hint = _slot_head(span, seq, parts)
        if hint is None or parts[0] + parts[1] > self._wal_end:
            raise ValueError('unavailable diagnostic position')
        span.head = hint
        return True

    def _check_index(self) -> None:
        if self._index_fault:
            raise OSError('LASP WAL positions unavailable: reopen from authoritative ledger')

    # ── 同步实现（未注入 file_io 的回退路径） ──
    def _read_wal_bytes_sync(self) -> bytes:
        return self._read_bytes_sync(self._wal_path())

    @staticmethod
    def _read_bytes_sync(path: Path) -> bytes:
        try:
            with open_shared_reader(path) as reader:
                return reader.read()
        except FileNotFoundError:
            return b""

    @staticmethod
    def _replace_bytes(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(data)
        replace_file(tmp, path)

    def _cold_plan(self, metadata: bytes, wal: bytes):
        records, streams, count = self._inspect(metadata, wal)  # validate originals before mutation
        next_wal = next_meta = None
        payload = json.loads(metadata) if metadata else {}
        if metadata and (payload.get('version', 1) != SESSIONS_VERSION or payload.get('buffered_events')):
            base = _wal_encode(self._wal_records_from_buffered(payload.get('buffered_events') or {}))
            if not wal.startswith(base):
                next_wal = wal = base + wal
            deleted_ids = self._decode_deleted_ids(metadata.decode('utf-8'))
            next_meta = self._encode_payload(records, {}, deleted_instance_ids=deleted_ids)
            records, streams, count = self._inspect(next_meta, wal)
        spans, tables = _positions(streams)
        return next_wal, next_meta, self._loaded(records, streams), count, len(wal), spans, tables

    def _installed(self, path, count, size, spans) -> None:
        self._wal_end = size
        self._spans = spans
        self._perf_page = None
        self._wal_pending_records = count
        self._prepared_path = path
        self._index_fault = False

    def _prepare_sync(self, *, load: bool = False):
        self._check_index()
        path = self._file_path()
        if self._prepared_path == path and not load:
            return
        w, m, loaded, count, size, spans, tables = self._cold_plan(
            self._read_bytes_sync(path), self._read_wal_bytes_sync())
        self._prepared_path = None
        if w is not None:
            self._replace_bytes(self._wal_path(), w)
        if m is not None:
            self._replace_bytes(path, m)
        for key, table in tables.items():
            self._replace_bytes(self._position_path(key), table)
        self._installed(path, count, size, spans)
        return loaded

    async def _prepare_async(self, *, load: bool = False):
        self._check_index()
        path = self._file_path()
        if self._prepared_path == path and not load:
            return
        if self._file_io_service is None:
            return await self._in_thread(lambda: self._prepare_sync(load=load), 'prepare_ledger')
        meta = await self._aread_bytes(path)
        wal = await self._aread_bytes(self._wal_path())
        w, m, loaded, count, size, spans, tables = await self._in_thread(
            lambda: self._cold_plan(meta, wal), 'prepare_ledger')
        self._prepared_path = None
        if w is not None:
            await self._awrite(self._wal_path(), w)
        if m is not None:
            await self._awrite(path, m)
        for key, table in tables.items():
            await self._awrite(self._position_path(key), table)
        self._installed(path, count, size, spans)
        return loaded

    def load_for_client(self):
        """Cold writable open: rebuild offsets before registering or processing any hot input."""
        with self._lock:
            return self._prepare_sync(load=True)

    async def aload_for_client(self):
        async with self._write_lock():
            return await self._prepare_async(load=True)

    def _load_state_sync(
        self,
    ) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        with self._lock:
            return self._amerge(self._read_bytes_sync(self._file_path()), self._read_wal_bytes_sync())

    def load_all(self) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        return self._load_state_sync()

    def save_sessions(
        self,
        records: list[ManagedClientSessionRecord],
        *,
        deleted_instance_ids: Sequence[str] | None = None,
    ) -> None:
        with self._lock:
            self._prepare_sync()
            if deleted_instance_ids is not None:
                self._pending_deleted_instance_ids = self._normalize_deleted_ids(deleted_instance_ids)
            pending_deleted = list(self._pending_deleted_instance_ids)
            self._replace_bytes(
                self._file_path(),
                self._encode_payload(records, {}, deleted_instance_ids=pending_deleted),
            )

    def save_all(
        self,
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> None:
        # 兼容入口：会话元数据写 sessions.json，缓冲整体压缩重写进 WAL（保持「保存全部」语义）
        with self._lock:
            self.save_sessions(records)
            wal_path = self._wal_path()
            wal_path.parent.mkdir(parents=True, exist_ok=True)
            wal_records = self._wal_records_from_buffered(buffered_events)
            wal_tmp = wal_path.with_suffix(".tmp")
            wal_tmp.write_bytes(_wal_encode(wal_records))
            replace_file(wal_tmp, wal_path)
            self._prepared_path = None  # full replacement invalidates all absolute offsets
            self._wal_pending_records = len(wal_records)

    # ── 异步实现 ──
    async def aload_all(
        self,
    ) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        if self._file_io_service is None:
            return await self._in_thread(self._load_state_sync, "load_sessions_and_wal")
        sessions_bytes = await self._aread_bytes(self._file_path())
        wal_bytes = await self._aread_bytes(self._wal_path())
        return await self._in_thread(lambda: self._amerge(sessions_bytes, wal_bytes), "decode_sessions_and_wal")

    def _amerge(
        self,
        sessions_bytes: bytes,
        wal_bytes: bytes,
    ) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        records, streams, count = self._inspect(sessions_bytes, wal_bytes)
        with self._lock:
            self._wal_pending_records = count
        return self._loaded(records, streams)

    async def _aread_bytes(self, path: Path) -> bytes:
        if self._file_io_service is None:
            return await self._in_thread(lambda: self._read_bytes_sync(path), 'read_ledger')
        try:
            res = await self._file_io_service.read(path, use_cache=False)
        except FileNotFoundError:
            return b''
        return bytes(res.data)

    async def _aread_exact(self, path: Path, pos: int, size: int) -> bytes:
        if self._file_io_service is not None:
            data = (await self._file_io_service.read(path, offset=pos, length=size, use_cache=False)).data
        else:
            def read_range():
                with open_shared_reader(path) as f:
                    f.seek(pos)
                    return f.read(size)
            data = await self._in_thread(read_range, 'read_ledger_range')
        if len(data) != size:
            raise OSError('LASP WAL or position table truncated: reopen before replay')
        return bytes(data)

    async def _awrite(self, path: Path, data: bytes) -> None:
        if self._file_io_service is None:
            await self._in_thread(lambda: self._replace_bytes(path, data), 'replace_ledger')
        else:
            await self._file_io_service.atomic_write(path, data, durability=Durability.BUFFERED)

    async def _aappend(self, path: Path, data: bytes, expected_end: int) -> None:
        if self._file_io_service is None:
            def append():
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open('ab') as f:
                    f.write(data)
                    return f.tell()
            end = await self._in_thread(append, 'append_ledger')
        else:
            result = await self._file_io_service.append_bytes(path, data, durability=Durability.BUFFERED,
                                                              create_parents=True)
            end = result.stat.size
        if end != expected_end:
            raise OSError('LASP ledger append at unexpected position; reopen required')

    async def asave_sessions(
        self,
        records: list[ManagedClientSessionRecord],
        *,
        deleted_instance_ids: Sequence[str] | None = None,
    ) -> None:
        """Publish v2 metadata only after the old embedded log is safe in the WAL."""
        async with self._write_lock():
            await self._prepare_async()
            if deleted_instance_ids is not None:
                with self._lock:
                    self._pending_deleted_instance_ids = self._normalize_deleted_ids(deleted_instance_ids)
            with self._lock:
                pending_deleted = list(self._pending_deleted_instance_ids)
            if self._file_io_service is None:
                await self._in_thread(
                    lambda: self.save_sessions(records, deleted_instance_ids=pending_deleted),
                    "save_sessions",
                )
                return
            data = await self._in_thread(
                lambda: self._encode_payload(records, {}, deleted_instance_ids=pending_deleted),
                "encode_sessions",
            )
            await self._file_io_service.atomic_write(self._file_path(), data, durability=Durability.BUFFERED)

    async def asave_all(
        self,
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> None:
        """兼容入口：会话元数据 + 以传入缓冲为准整体压缩重写 WAL（写锁内串行）。"""
        if self._file_io_service is None:
            await self._in_thread(lambda: self.save_all(records, buffered_events), "save_sessions_and_wal")
            return
        wal_records = self._wal_records_from_buffered(buffered_events)
        async with self._write_lock():
            await self._prepare_async()
            sessions_data = await self._in_thread(lambda: self._encode_payload(records, buffered_events), "encode_sessions")
            wal_data = await self._in_thread(lambda: _wal_encode(wal_records), "encode_wal")
            await self._file_io_service.atomic_write(
                self._file_path(),
                sessions_data,
                durability=Durability.BUFFERED,
            )
            await self._file_io_service.atomic_write(
                self._wal_path(),
                wal_data,
                durability=Durability.BUFFERED,
            )
            with self._lock:
                self._prepared_path = None
                self._wal_pending_records = len(wal_records)

    async def aappend_wal_records(self, records: Sequence[dict[str, Any]]) -> int:
        valid = [r for r in records if isinstance(r, dict) and r.get('op') in _WAL_OPS]
        if not valid:
            return 0
        async with self._write_lock():
            await self._prepare_async()
            def encode():
                # Leading newline separates any torn tail from the next complete record.
                rows = [_wal_encode([r]) for r in valid]
                return b'\n' + b''.join(rows), [len(row) for row in rows], [
                    _event_size(r['event']) if r['op'] == 'ev' else 0 for r in valid]
            data, lengths, sizes = await self._in_thread(encode, 'encode_wal_append')
            pos = self._wal_end + 1
            self._index_fault = True  # physical commit may succeed even if the await is interrupted
            await self._aappend(self._wal_path(), data, self._wal_end + len(data))
            for r, length, size in zip(valid, lengths, sizes):
                await self._advance_positions(r, pos, length, size)
                pos += length
            self._wal_end += len(data)
            self._wal_pending_records += len(valid)
            self._index_fault = False
        return len(valid)

    async def _advance_positions(self, row: dict, pos: int, length: int, size: int) -> None:
        op = row['op']
        item = row['event'] if op == 'ev' else row
        inst = str(item['instance_id'])
        if op == 'del':
            for key in ([k for k in self._spans if k[0] == inst] if 'epoch' not in item
                        else [(inst, int(item['epoch']))]):
                if self._spans.pop(key, None) is not None:
                    await self._discard_table(key)
            return
        key, seq = (inst, int(item['epoch'])), int(item['seq'])
        span = self._spans.get(key)
        if op == 'ack':
            if span is None:
                self._spans[key] = _span(key, seq + 1, seq, seq)
            elif seq > span.last:
                raise ValueError('LASP ACK beyond durable event frontier')
            elif seq > span.ack:
                span.ack = seq
                span.head = None
                page = self._perf_page
                if page is not None and page[0] is span and 0 <= seq + 1 - page[1] < len(page[2]):
                    span.head = page[2][seq + 1 - page[1]]
            return
        if span is not None and seq != span.last + 1:
            raise ValueError('LASP event did not advance consecutive WAL frontier')
        fresh = span is None or span.first > span.last
        if fresh:
            span = _span(key, seq, seq, seq - 1)
        slot = _slot_bytes(span, item, pos, length, size)
        if fresh:
            await self._awrite(self._position_path(key), slot)
            self._spans[key] = span
        else:
            await self._aappend(self._position_path(key), slot, (seq - span.first + 1) * _SLOT.size)
            span.last = seq
        _indexed(span, seq, slot, size)

    async def _discard_table(self, key: _Key) -> None:
        path = self._position_path(key)
        delete = getattr(self._file_io_service, 'atomic_delete', None)
        try:
            if delete is not None:
                await delete(path)
            else:
                await self._in_thread(lambda: path.unlink(missing_ok=True), 'delete_wal_positions')
        except FileNotFoundError:
            pass

    async def acompact_wal(self, buffered_events_by_inst: dict[str, list[dict]]) -> int:
        """Atomically replace WAL with live suffixes AND cumulative fences; never resurrect from RAM."""
        del buffered_events_by_inst
        async with self._write_lock():
            await self._prepare_async()
            path = self._wal_path()
            original = await self._aread_bytes(path)
            if len(original) != self._wal_end:
                self._index_fault = True
                raise OSError('LASP WAL unexpectedly changed; refusing compaction')
            def prepare():
                streams, _, skipped = _scan(original, {})
                self._warn_skipped(skipped, path)
                return _compact_image(streams)
            data, spans, tables, count = await self._in_thread(prepare, 'compact_wal')
            # No reader may reuse absolute offsets between atomic WAL replacement and index install.
            self._index_fault = True
            await self._awrite(path, data)
            for key, table in tables.items():
                await self._awrite(self._position_path(key), table)
            for key, old in self._spans.items():
                if key not in tables and old.first <= old.last:
                    await self._discard_table(key)
            self._installed(self._file_path(), count, len(data), spans)
            return count

    async def aread_wal_page(self, inst: str, *, epoch: int, after_seq: int, limit: int,
                             max_bytes: int, allow_large: bool = False) -> list[tuple[dict, int]]:
        """Read at most one contiguous prefix of the target generation, without scanning other rows."""
        async with self._write_lock():
            self._check_index()
            if self._prepared_path != self._file_path():
                raise RuntimeError('LASP positions must be built on cold open, not during replay')
            key = (inst, epoch)
            span = self._spans.get(key)
            if span is None or limit <= 0 or max_bytes <= 0:
                return []
            first = max(after_seq, span.ack) + 1
            count = min(PAGE_RECORDS, limit, span.last - first + 1)
            if span.min_bytes:
                count = min(count, max(int(allow_large), max_bytes // span.min_bytes))
            if count <= 0:
                return []
            try:
                table = await self._aread_exact(self._position_path(key), (first - span.first) * _SLOT.size,
                                                count * _SLOT.size)
                groups: list[tuple[int, int, list[tuple[int, int, int]]]] = []
                used = wire = 0
                hints = []
                for parts in _slots(table):
                    pos, length, size = parts[:3]
                    if not size or not length or pos + length > self._wal_end:
                        raise OSError('invalid LASP WAL position')
                    if used + size > max_bytes and not (allow_large and not groups):
                        break
                    gap = pos - (groups[-1][0] + groups[-1][1]) if groups else -1
                    join = gap in (0, 1)
                    extra = length + (gap if join else 0)
                    if groups and wire + extra > PAGE_BYTES:
                        break
                    if join:
                        start, extent, entries = groups[-1]
                        groups[-1] = (start, extent + extra, entries)
                    else:
                        entries = []
                        groups.append((pos, length, entries))
                    entries.append((gap if join else 0, length, size))
                    hints.append(_slot_head(span, first + len(hints), parts))
                    used += size
                    wire += extra
                page: list[tuple[dict, int]] = []
                for pos, length, entries in groups:
                    block = await self._aread_exact(self._wal_path(), pos, length)
                    decoded = await self._in_thread(
                        lambda: self._decode_page(block, entries, key, first + len(page)), 'decode_wal_page')
                    page.extend(decoded)
                if page:
                    self._perf_page = (span, first, hints)
                    if first == span.ack + 1:
                        span.head = hints[0]
                return page
            except (OSError, KeyError, ValueError, TypeError) as exc:
                self._index_fault = True
                raise OSError('LASP WAL position or target mismatch; reopen from authoritative log') from exc

    @staticmethod
    def _decode_page(block, entries, key, first):
        pos, result = 0, []
        for i, (gap, length, size) in enumerate(entries):
            if gap:
                if block[pos:pos + gap] != b'\n':
                    raise ValueError('invalid LASP WAL append separator')
                pos += gap
            row = _decode_line(block[pos:pos + length])
            ev = row.get('event') or {}
            if (row.get('op') != 'ev' or (ev.get('instance_id'), ev.get('epoch')) != key
                    or ev.get('seq') != first + i or _event_size(ev) != size):
                raise ValueError('LASP position does not identify requested event')
            result.append((ev, size))
            pos += length
        return result
