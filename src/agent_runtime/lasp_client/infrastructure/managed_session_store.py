# -*- coding: utf-8 -*-
"""显式受管会话台账持久化（基于 FileIoService，严禁扫描 scene.db，遵守 INV-LACP-04）。

账本分两轨：

- ``lasp_client_sessions.json``：只存会话元数据（``version: 2``）。旧版内嵌 ``buffered_events``
  的会话文件仍可加载（向后兼容），但不再回写内嵌事件。
- ``lasp_client_events.wal.jsonl``：未 ACK 上行事件的 Append-Only WAL（JSONL）。每行一条记录：
  ``{"op": "ev", "event": {...}}`` / ``{"op": "ack", "instance_id", "epoch", "seq"}`` /
  ``{"op": "del", "instance_id"}``。加载时逐行容错回放（半行 / 坏行跳过并记 warning），
  **完整重放全部未 ACK 事件，不做任何尾部截断**；冗余超过阈值时由调用方触发整文件压缩。

所有 JSON 编解码经 ``monitored_to_thread`` 下沉到 ``BlockingPool.FILE_RESOURCE``；
物理读写只委托 ``FileIoService`` 的 ``read`` / ``atomic_write`` / ``append_bytes``，
未注入 ``file_io`` 时退回同步实现。异步写入经同一把写锁串行化，避免压缩覆盖更新的追加。
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.file_io import Durability, open_shared_reader, replace_file
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.lasp_client.models import ManagedClientSessionRecord

logger = logging.getLogger(__name__)

SESSIONS_VERSION = 2
WAL_FILENAME = "lasp_client_events.wal.jsonl"
_WAL_OPS = ("ev", "ack", "del")
_CALLER = "lasp_client"

_WalState = dict[str, dict[tuple[int, int], dict[str, Any]]]


def _wal_encode(records: Sequence[dict[str, Any]]) -> bytes:
    """把 WAL 记录编码为 JSONL 字节（每行一条记录，行尾带换行）。"""
    return b"".join(
        (json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        for rec in records
    )


def _wal_decode(data: bytes) -> tuple[list[dict[str, Any]], list[int]]:
    """逐行容错解码 WAL，返回 (有效记录, 被跳过的行号)。半行 / 坏行只跳过、不中断。"""
    records: list[dict[str, Any]] = []
    skipped: list[int] = []
    for idx, raw in enumerate(data.decode("utf-8", errors="replace").split("\n")):
        if not raw.strip():
            continue
        try:
            rec = json.loads(raw)
        except ValueError:
            skipped.append(idx + 1)
            continue
        if isinstance(rec, dict) and rec.get("op") in _WAL_OPS:
            records.append(rec)
        else:
            skipped.append(idx + 1)
    return records, skipped


def _event_key(event: dict[str, Any]) -> tuple[int, int]:
    return int(event.get("epoch") or 0), int(event.get("seq") or 0)


def _replay_wal(records: Iterable[dict[str, Any]], live: _WalState | None = None) -> _WalState:
    """按写入顺序回放 WAL，得到每个实例仍待 ACK 的事件（键为 (epoch, seq)）。"""
    state: _WalState = live if live is not None else {}
    for rec in records:
        op = rec.get("op")
        inst_id = str(rec.get("instance_id") or "").strip()
        if op == "ev":
            event = rec.get("event")
            if not isinstance(event, dict):
                continue
            ev_inst = str(event.get("instance_id") or inst_id).strip()
            if not ev_inst:
                continue
            state.setdefault(ev_inst, {})[_event_key(event)] = event
        elif op == "ack":
            bucket = state.get(inst_id)
            if not bucket:
                continue
            epoch = int(rec.get("epoch") or 0)
            seq = int(rec.get("seq") or 0)
            for key in [k for k in bucket if k[0] == epoch and k[1] <= seq]:
                bucket.pop(key, None)
            if not bucket:
                state.pop(inst_id, None)
        elif op == "del":
            if "epoch" not in rec:  # v2 legacy tombstone
                state.pop(inst_id, None)
            elif inst_id in state:
                ep = int(rec["epoch"])
                state[inst_id] = {k: v for k, v in state[inst_id].items() if k[0] != ep}
                if not state[inst_id]:
                    del state[inst_id]
    return state


def _live_to_records(live: _WalState) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for inst_id in sorted(live):
        bucket = live[inst_id]
        records.extend({"op": "ev", "event": bucket[key]} for key in sorted(bucket))
    return records


def _live_to_buffered(live: _WalState) -> dict[str, list[dict[str, Any]]]:
    return {
        inst_id: [bucket[key] for key in sorted(bucket)]
        for inst_id, bucket in live.items()
        if bucket
    }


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

    # ── 路径与状态 ──
    def _file_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "lasp_client_sessions.json").resolve()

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
    def _encode_payload(
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> bytes:
        # version 2：会话文件只存元数据；未 ACK 事件由伴生 WAL 承载（参数保留以兼容既有签名）
        del buffered_events
        text = json.dumps(
            {
                "version": SESSIONS_VERSION,
                "sessions": [r.to_dict() for r in records if not r.deleted],
            },
            ensure_ascii=False,
            indent=2,
        )
        return text.encode("utf-8")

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

    def _merge_state(
        self,
        records: list[ManagedClientSessionRecord],
        legacy_buffered: dict[str, list[dict[str, Any]]],
        wal_bytes: bytes,
    ) -> dict[str, list[dict[str, Any]]]:
        """旧版内嵌缓冲 + WAL 回放合并为完整的未 ACK 缓冲（按会话存在性过滤）。"""
        wal_records, skipped = _wal_decode(wal_bytes)
        self._warn_skipped(skipped, self._wal_path())
        live: _WalState = {}
        for inst_id, events in legacy_buffered.items():
            bucket = live.setdefault(inst_id, {})
            for ev in events:
                bucket[_event_key(ev)] = ev
        live = _replay_wal(wal_records, live)
        with self._lock:
            self._wal_pending_records = len(wal_records)
        known = {r.lasp_instance_id for r in records}
        buffered = _live_to_buffered(live)
        if buffered.keys() - known:
            raise ValueError("LASP ledger: WAL has live events without session metadata; original files preserved")
        return buffered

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

    def _migration(self, metadata: bytes, wal: bytes) -> tuple[bytes | None, bytes | None]:
        records, _ = self._amerge(metadata, wal)  # validate before *any* mutation
        if not metadata:
            return None, None
        payload = json.loads(metadata)
        if payload.get("version", 1) == SESSIONS_VERSION and not payload.get("buffered_events"):
            return None, None
        # Prepend, do not append: existing ACK/delete records must still win. If
        # metadata replacement fails, a retry recognizes the exact installed base.
        base = _wal_encode(self._wal_records_from_buffered(payload.get("buffered_events") or {}))
        return (None if wal.startswith(base) else base + wal), self._encode_payload(records, {})

    def _prepare_sync(self) -> None:
        path = self._file_path()
        if self._prepared_path == path:
            return
        wal, meta = self._migration(self._read_bytes_sync(path), self._read_wal_bytes_sync())
        if wal is not None:
            self._replace_bytes(self._wal_path(), wal)
        if meta is not None:
            self._replace_bytes(path, meta)
        self._prepared_path = path

    async def _prepare_async(self) -> None:
        path = self._file_path()
        if self._prepared_path == path:
            return
        if self._file_io_service is None:
            await self._in_thread(self._prepare_sync, "prepare_ledger")
            return
        meta_before = await self._aread_bytes(path)
        wal_before = await self._aread_bytes(self._wal_path())
        wal, meta = await self._in_thread(lambda: self._migration(meta_before, wal_before), "prepare_ledger")
        if wal is not None:
            await self._file_io_service.atomic_write(self._wal_path(), wal, durability=Durability.BUFFERED)
        if meta is not None:
            await self._file_io_service.atomic_write(path, meta, durability=Durability.BUFFERED)
        self._prepared_path = path

    def _load_state_sync(
        self,
    ) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        with self._lock:
            return self._amerge(self._read_bytes_sync(self._file_path()), self._read_wal_bytes_sync())

    def load_all(self) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        return self._load_state_sync()

    def save_sessions(self, records: list[ManagedClientSessionRecord]) -> None:
        with self._lock:
            self._prepare_sync()
            self._replace_bytes(self._file_path(), self._encode_payload(records, {}))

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
        if not sessions_bytes:
            if wal_bytes.strip():
                raise ValueError("LASP ledger: WAL without session metadata; original files preserved")
            return [], {}
        records, legacy = self._decode_payload(sessions_bytes.decode("utf-8"))
        return records, self._merge_state(records, legacy, wal_bytes)

    async def _aread_bytes(self, path: Path) -> bytes:
        """经 FileIoService 读取；文件不存在视为空（只吞 FileNotFoundError，其他错误上抛）。"""
        try:
            res = await self._file_io_service.read(path, use_cache=False)
        except FileNotFoundError:
            return b""
        return bytes(res.data)

    async def asave_sessions(self, records: list[ManagedClientSessionRecord]) -> None:
        """Publish v2 metadata only after the old embedded log is safe in the WAL."""
        async with self._write_lock():
            await self._prepare_async()
            if self._file_io_service is None:
                await self._in_thread(lambda: self.save_sessions(records), "save_sessions")
                return
            data = await self._in_thread(lambda: self._encode_payload(records, {}), "encode_sessions")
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
                self._wal_pending_records = len(wal_records)

    async def aappend_wal_records(self, records: Sequence[dict[str, Any]]) -> int:
        """Append-Only 追加 WAL 记录（写锁内串行），返回实际追加条数。"""
        valid = [r for r in records if isinstance(r, dict) and r.get("op") in _WAL_OPS]
        if not valid:
            return 0
        wal_path = self._wal_path()
        async with self._write_lock():
            await self._prepare_async()
            data = await self._in_thread(lambda: b"\n" + _wal_encode(valid), "encode_wal_append")
            if self._file_io_service is not None:
                await self._file_io_service.append_bytes(
                    wal_path,
                    data,
                    durability=Durability.BUFFERED,
                    create_parents=True,
                )
            else:

                def _append() -> None:
                    wal_path.parent.mkdir(parents=True, exist_ok=True)
                    with open(wal_path, "ab") as fh:
                        fh.write(data)

                await self._in_thread(_append, "append_wal")
            with self._lock:
                self._wal_pending_records += len(valid)
        return len(valid)

    async def _aread_wal_state(self) -> _WalState:
        if self._file_io_service is None:
            wal_bytes = await self._in_thread(self._read_wal_bytes_sync, "read_wal")
        else:
            wal_bytes = await self._aread_bytes(self._wal_path())
        wal_records, skipped = await self._in_thread(lambda: _wal_decode(wal_bytes), "decode_wal")
        self._warn_skipped(skipped, self._wal_path())
        return await self._in_thread(lambda: _replay_wal(wal_records), "replay_wal")

    async def acompact_wal(
        self,
        buffered_events_by_inst: dict[str, list[dict[str, Any]]],
    ) -> int:
        """整文件压缩 WAL，返回压缩后的记录数。

        以 WAL 回放结果为准；传入的内存缓冲只在 WAL 不可读（缺失）时作为兜底，
        避免用较旧的内存快照复活已被 ACK 的事件。在写锁内执行，避免覆盖更新的追加。
        """
        wal_path = self._wal_path()
        async with self._write_lock():
            await self._prepare_async()
            wal_bytes = await self._aread_bytes(wal_path) if self._file_io_service is not None else await self._in_thread(self._read_wal_bytes_sync, "read_wal")
            wal_records, skipped = await self._in_thread(lambda: _wal_decode(wal_bytes), "decode_wal")
            self._warn_skipped(skipped, wal_path)
            live = _replay_wal(wal_records)
            if not wal_bytes.strip():
                for inst_id, events in buffered_events_by_inst.items():
                    bucket = live.setdefault(inst_id, {})
                    for ev in events:
                        if isinstance(ev, dict):
                            bucket[_event_key(ev)] = ev
            compacted = _live_to_records(live)
            data = await self._in_thread(lambda: _wal_encode(compacted), "encode_wal_compact")
            if self._file_io_service is not None:
                await self._file_io_service.atomic_write(wal_path, data, durability=Durability.BUFFERED)
            else:

                def _rewrite() -> None:
                    wal_path.parent.mkdir(parents=True, exist_ok=True)
                    tmp = wal_path.with_suffix(".tmp")
                    tmp.write_bytes(data)
                    replace_file(tmp, wal_path)

                await self._in_thread(_rewrite, "compact_wal")
            with self._lock:
                self._wal_pending_records = len(compacted)
            return len(compacted)

    async def aread_wal_events_for_instance(
        self,
        instance_id: str,
        *,
        epoch: int,
        after_seq: int,
    ) -> list[dict[str, Any]]:
        """读取某实例指定 epoch 内 seq > after_seq 的全部待重放事件（按 seq 升序，无截断）。"""
        async with self._write_lock():
            await self._prepare_async()
            live = await self._aread_wal_state()
        bucket = live.get(instance_id) or {}
        wanted_epoch = int(epoch)
        min_seq = int(after_seq)
        return [bucket[key] for key in sorted(bucket) if key[0] == wanted_epoch and key[1] > min_seq]
