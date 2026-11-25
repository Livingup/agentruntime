from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Iterator
import json
import logging
import os
from pathlib import Path
from threading import Lock, RLock
import time
from typing import Any

from agent_runtime.file_io import CallContext, Durability, FileIoClosedError
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.lacp.models import LacpInstanceRegistration

logger = logging.getLogger(__name__)


def _parse_registrations_payload(raw_bytes: bytes) -> dict[str, LacpInstanceRegistration]:
    if not raw_bytes:
        return {}
    try:
        raw = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    items: dict[str, LacpInstanceRegistration] = {}
    if isinstance(raw, dict):
        for key, value in raw.items():
            if isinstance(value, dict):
                item = LacpInstanceRegistration.from_dict({"instance_id": key, **value})
                if item.instance_id:
                    items[item.instance_id] = item
    return items


class LacpRegistrationRegistry:
    def __init__(self, data_dir_accessor, *, file_io_service: Any | None = None) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._file_io_service = file_io_service
        self._lock = RLock()
        self._items: dict[str, LacpInstanceRegistration] | None = None
        self._dirty = False
        self._flush_task: asyncio.Task[None] | None = None
        self._flush_lock = asyncio.Lock()
        self._sync_flush_lock = Lock()
        self._change_listener: Callable[[LacpInstanceRegistration], None] | None = None

    def set_change_listener(self, listener: Callable[[LacpInstanceRegistration], None] | None) -> None:
        self._change_listener = listener

    def _notify_change(self, item: LacpInstanceRegistration) -> None:
        listener = self._change_listener
        if listener is not None:
            with contextlib.suppress(Exception):
                listener(item)

    def _get_loaded_items(self) -> dict[str, LacpInstanceRegistration]:
        items = self._items  # Once published, a snapshot is never mutated.
        return items if items is not None else self._ensure_loaded()

    def list_registrations(self) -> list[LacpInstanceRegistration]:
        return list(self._get_loaded_items().values())

    def get_registration(self, instance_id: str) -> LacpInstanceRegistration | None:
        return self._get_loaded_items().get(instance_id)

    def is_registered(self, instance_id: str) -> bool:
        """返回持久化的最后确认状态，仅供恢复或前置过滤，不代表当前连接在线。"""
        item = self.get_registration(instance_id)
        return bool(item and item.enabled and item.status == "registered")

    def upsert_enabled(self, registration: LacpInstanceRegistration) -> LacpInstanceRegistration:
        self._get_loaded_items()
        updated = LacpInstanceRegistration(
            instance_id=registration.instance_id,
            role_name=registration.role_name,
            description=registration.description,
            workspace=registration.workspace,
            enabled=True,
            status="registering",
        )
        with self._lock:
            self._put_locked(updated)
        self._schedule_save()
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
        items = self._get_loaded_items().values()
        pending_registers = [item for item in items if item.enabled and item.status == "registering"]
        pending_unregisters = [item for item in items if not item.enabled and item.status == "unregistering"]
        return pending_registers, pending_unregisters

    def _update_state(self, instance_id: str, **kwargs) -> None:
        self._get_loaded_items()
        with self._lock:
            assert self._items is not None
            item = self._items.get(instance_id)
            if item is None:
                return
            updated = item.with_state(**kwargs)
            self._put_locked(updated)
        self._schedule_save()
        self._notify_change(updated)

    def _put_locked(self, updated: LacpInstanceRegistration) -> None:
        assert self._items is not None
        new_items = dict(self._items)
        new_items[updated.instance_id] = updated
        self._items = new_items
        self._dirty = True

    def _install_loaded(self, items: dict[str, LacpInstanceRegistration]) -> dict[str, LacpInstanceRegistration]:
        with self._lock:
            if self._items is None:
                self._items = items
            return self._items

    async def aensure_loaded(self) -> dict[str, LacpInstanceRegistration]:
        items = self._items
        if items is not None:
            return items
        file_io = self._file_io_service
        if file_io is not None:
            if file_io.is_closed:
                raise FileIoClosedError("FileIoService is closed.")
            path = self._file_path()
            try:
                items = await file_io.read_decoded(
                    path,
                    _parse_registrations_payload,
                    ctx=CallContext(caller_id="lacp.registration_registry.load"),
                )
            except (FileNotFoundError, OSError):
                items = {}
            return self._install_loaded(items)
        return await monitored_to_thread(
            self._ensure_loaded,
            pool=BlockingPool.FILE_RESOURCE,
            caller="LacpRegistrationRegistry.aensure_loaded",
            operation="lacp.registration_registry.load",
        )

    def _ensure_loaded(self) -> dict[str, LacpInstanceRegistration]:
        items = self._items
        if items is not None:
            return items
        path = self._file_path()
        file_io = self._file_io_service
        if file_io is not None and file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        try:
            if file_io is not None and file_io.has_running_loop and not _on_loop_thread(file_io):
                items = file_io.run_on_loop_sync(
                    lambda: file_io.read_decoded(
                        path, _parse_registrations_payload,
                        ctx=CallContext(caller_id="lacp.registration_registry.load"),
                    )
                )
            else:
                items = _parse_registrations_payload(path.read_bytes())
        except OSError:
            items = {}
        return self._install_loaded(items)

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

    @contextlib.contextmanager
    def _flush_snapshot(self) -> Iterator[dict[str, Any] | None]:
        with self._lock:
            items = self._items if self._dirty else None
            self._dirty = False
        if items is None:
            yield None
            return
        written = False
        try:
            yield {key: item.to_dict() for key, item in sorted(items.items())}
            written = True
        finally:
            with self._lock:
                # Retry failures, or a stale completion racing a compatibility writer.
                if not written or self._items is not items:
                    self._dirty = True

    async def flush(self) -> None:
        async with self._flush_lock:
            file_io = self._file_io_service
            if file_io is None:
                # Standalone async and sync callers share one ordered disk writer.
                await monitored_to_thread(
                    self.flush_sync, operation="lacp.registration_registry.save",
                    caller="LacpRegistrationRegistry.flush", pool=BlockingPool.FILE_RESOURCE, log=logger,
                )
                return
            while True:
                with self._flush_snapshot() as snapshot:
                    if snapshot is None:
                        return
                    if file_io.is_closed:
                        raise FileIoClosedError("FileIoService is closed.")
                    content = json.dumps(snapshot, ensure_ascii=False, indent=2)
                    await file_io.atomic_write(
                        self._file_path(),
                        content.encode("utf-8"),
                        durability=Durability.STRICT_ATOMIC,
                        create_parents=True,
                        ctx=CallContext(caller_id="lacp.registration_registry.save"),
                    )

    def flush_sync(self) -> None:
        file_io = self._file_io_service
        if file_io is not None and not file_io.is_closed and file_io.has_running_loop and not _on_loop_thread(file_io):
            # Serialize hosted worker writes with the async writer on its owning loop.
            file_io.run_on_loop_sync(self.flush)
            return
        with self._sync_flush_lock:
            while True:
                with self._flush_snapshot() as snapshot:
                    if snapshot is None:
                        return
                    self._write_snapshot_sync(snapshot)

    def _write_snapshot_sync(self, snapshot: dict[str, Any]) -> None:
        path = self._file_path()
        content = json.dumps(snapshot, ensure_ascii=False, indent=2)
        file_io = self._file_io_service
        if file_io is not None:
            if file_io.is_closed:
                raise FileIoClosedError("FileIoService is closed.")
            if file_io.has_running_loop and not _on_loop_thread(file_io):
                file_io.run_on_loop_sync(
                    lambda: file_io.atomic_write(
                        path,
                        content.encode("utf-8"),
                        durability=Durability.STRICT_ATOMIC,
                        create_parents=True,
                        ctx=CallContext(caller_id="lacp.registration_registry.save"),
                    )
                )
                return
        if path.parent and not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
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


def _on_loop_thread(file_io: Any) -> bool:
    try:
        return asyncio.get_running_loop() is getattr(file_io, "_loop", None)
    except RuntimeError:
        return False
