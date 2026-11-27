# -*- coding: utf-8 -*-
"""显式受管会话台账持久化（基于 FileIoService，严禁扫描 scene.db，遵守 INV-LACP-04）。"""
from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.file_io import Durability, open_shared_reader, replace_file
from agent_runtime.lasp_client.models import ManagedClientSessionRecord


class ManagedLaspSessionStore:
    """仅保存本客户端通过 LASP 显式创建/托管的会话与未 ack 上行缓冲。"""

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        file_io_service: Any | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._file_io_service = file_io_service
        self._lock = RLock()

    def _file_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "lasp_client_sessions.json").resolve()

    @staticmethod
    def _decode_payload(raw_text: str) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        try:
            payload = json.loads(raw_text)
        except ValueError:
            return [], {}
        records: list[ManagedClientSessionRecord] = []
        for item in payload.get("sessions") or ():
            if isinstance(item, dict) and item.get("lasp_instance_id"):
                try:
                    records.append(ManagedClientSessionRecord.from_dict(item))
                except (KeyError, ValueError, TypeError):
                    continue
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
        text = json.dumps(
            {
                "sessions": [r.to_dict() for r in records if not r.deleted],
                "buffered_events": {
                    inst_id: events[-200:]
                    for inst_id, events in buffered_events.items()
                    if events
                },
            },
            ensure_ascii=False,
            indent=2,
        )
        return text.encode("utf-8")

    def load_all(self) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        with self._lock:
            path = self._file_path()
            if not path.is_file():
                return [], {}
            try:
                with open_shared_reader(path) as f:
                    raw_text = f.read().decode("utf-8")
            except (OSError, ValueError):
                return [], {}
            return self._decode_payload(raw_text)

    def save_all(
        self,
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> None:
        with self._lock:
            path = self._file_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            data = self._encode_payload(records, buffered_events)
            tmp = path.with_suffix(".tmp")
            tmp.write_bytes(data)
            replace_file(tmp, path)

    async def aload_all(self) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]:
        path = self._file_path()
        if self._file_io_service is not None:
            try:
                res = await self._file_io_service.read(
                    path,
                    use_cache=False,
                )
                return self._decode_payload(res.data.decode("utf-8"))
            except FileNotFoundError:
                return [], {}
        return self.load_all()

    async def asave_all(
        self,
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> None:
        path = self._file_path()
        data = self._encode_payload(records, buffered_events)
        if self._file_io_service is not None:
            await self._file_io_service.atomic_write(
                path,
                data,
                durability=Durability.BUFFERED,
            )
            return
        self.save_all(records, buffered_events)
