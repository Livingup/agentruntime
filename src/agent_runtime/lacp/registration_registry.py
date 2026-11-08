from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
import json
import logging
import os
from pathlib import Path
from threading import RLock
import time
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.lacp.models import LacpInstanceRegistration

logger = logging.getLogger(__name__)


class LacpRegistrationRegistry:
    def __init__(self, data_dir_accessor) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._lock = RLock()
        self._items: dict[str, LacpInstanceRegistration] | None = None
        self._dirty = False
        self._flush_task: asyncio.Task[None] | None = None
        self._flush_lock = asyncio.Lock()
        self._change_listener: Callable[[LacpInstanceRegistration], None] | None = None

    def set_change_listener(self, listener: Callable[[LacpInstanceRegistration], None] | None) -> None:
        self._change_listener = listener

    def _notify_change(self, item: LacpInstanceRegistration) -> None:
        listener = self._change_listener
        if listener is not None:
            with contextlib.suppress(Exception):
                listener(item)

    def list_registrations(self) -> list[LacpInstanceRegistration]:
        with self._lock:
            return list(self._ensure_loaded().values())

    def get_registration(self, instance_id: str) -> LacpInstanceRegistration | None:
        with self._lock:
            return self._ensure_loaded().get(instance_id)

    def is_registered(self, instance_id: str) -> bool:
        """返回持久化的最后确认状态，仅供恢复或前置过滤，不代表当前连接在线。"""
        item = self.get_registration(instance_id)
        return bool(item and item.enabled and item.status == "registered")

    def upsert_enabled(self, registration: LacpInstanceRegistration) -> LacpInstanceRegistration:
        with self._lock:
            items = self._ensure_loaded()
            updated = LacpInstanceRegistration(
                instance_id=registration.instance_id,
                role_name=registration.role_name,
                description=registration.description,
                workspace=registration.workspace,
                enabled=True,
                status="registering",
            )
            items[updated.instance_id] = updated
            self._save(items)
        self._notify_change(updated)
        return updated

    def mark_registering(self, instance_id: str) -> None:
        self._update_state(instance_id, status="registering")

    def mark_registered(self, instance_id: str) -> None:
        self._update_state(instance_id, status="registered")

    def mark_failed(self, instance_id: str, *, error_code: str | None = None, error_message: str | None = None) -> None:
        self._update_state(instance_id, status="failed", error_code=error_code, error_message=error_message)

    def mark_unregistered(self, instance_id: str) -> None:
        self._update_state(instance_id, enabled=False, status="disabled")

    def mark_unregistering(self, instance_id: str) -> None:
        """记录本地注销意图但尚未获注册中心确认；连接建立后需补发 unregister。"""
        self._update_state(instance_id, enabled=False, status="unregistering")

    def list_pending(self) -> tuple[list[LacpInstanceRegistration], list[LacpInstanceRegistration]]:
        """返回待补发的注册清单与待补发的注销清单。

        - 待补发注册：enabled=True 且 status=registering（创建/开启时未发出或未确认）。
        - 待补发注销：enabled=False 且 status=unregistering（注销未送达注册中心）。
        """
        with self._lock:
            items = list(self._ensure_loaded().values())
        pending_registers = [item for item in items if item.enabled and item.status == "registering"]
        pending_unregisters = [item for item in items if not item.enabled and item.status == "unregistering"]
        return pending_registers, pending_unregisters

    def _update_state(self, instance_id: str, **kwargs) -> None:
        with self._lock:
            items = self._ensure_loaded()
            item = items.get(instance_id)
            if item is None:
                return
            updated = item.with_state(**kwargs)
            items[instance_id] = updated
            self._save(items)
        self._notify_change(updated)

    def _ensure_loaded(self) -> dict[str, LacpInstanceRegistration]:
        if self._items is not None:
            return self._items
        path = self._file_path()
        if not path.exists():
            self._items = {}
            return self._items
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raw = {}
        items: dict[str, LacpInstanceRegistration] = {}
        if isinstance(raw, dict):
            for key, value in raw.items():
                if isinstance(value, dict):
                    item = LacpInstanceRegistration.from_dict({"instance_id": key, **value})
                    if item.instance_id:
                        items[item.instance_id] = item
        self._items = items
        return self._items

    def _save(self, items: dict[str, LacpInstanceRegistration]) -> None:
        with self._lock:
            self._dirty = True
        self._schedule_save()

    def _schedule_save(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self.flush_sync()
            return

        if self._flush_task is None or self._flush_task.done():
            self._flush_task = get_runtime_task_registry().create_task(
                self._debounced_flush(),
                task_name="lacp-registration-registry-flush",
                owner_type="lacp_registration_registry",
                owner_id="global",
                task_class="flush_worker",
                diagnostic_context={"phase": "flush.scheduled"},
            )

    async def _debounced_flush(self) -> None:
        await asyncio.sleep(0.05)
        await self.flush()

    async def flush(self) -> None:
        async with self._flush_lock:
            while True:
                with self._lock:
                    if not self._dirty or self._items is None:
                        return
                    self._dirty = False
                    snapshot = {instance_id: item.to_dict() for instance_id, item in sorted(self._items.items())}

                await monitored_to_thread(
                    self._write_snapshot_sync,
                    snapshot,
                    operation="lacp.registration_registry.save",
                    caller="LacpRegistrationRegistry.flush",
                    pool=BlockingPool.FILE_RESOURCE,
                    log=logger,
                    diagnostic_context={"item_count": len(snapshot)},
                )

    def flush_sync(self) -> None:
        with self._lock:
            if not self._dirty or self._items is None:
                return
            self._dirty = False
            snapshot = {instance_id: item.to_dict() for instance_id, item in sorted(self._items.items())}
        self._write_snapshot_sync(snapshot)

    def _write_snapshot_sync(self, snapshot: dict[str, Any]) -> None:
        path = self._file_path()
        if path.parent and not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        content = json.dumps(snapshot, ensure_ascii=False, indent=2)
        temp_path = path.with_suffix(f".tmp.{os.getpid()}.{time.monotonic_ns()}")
        try:
            temp_path.write_text(content, encoding="utf-8")
            os.replace(temp_path, path)
        except Exception:
            if temp_path.exists():
                with contextlib.suppress(OSError):
                    temp_path.unlink()
            raise

    def _file_path(self) -> Path:
        return Path(str(self._data_dir_accessor())).expanduser() / "registrations.json"
