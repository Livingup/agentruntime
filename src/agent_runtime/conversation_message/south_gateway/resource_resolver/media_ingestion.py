"""Asynchronous, deduplicated resource ingestion at protocol/tool boundaries."""
from __future__ import annotations

import asyncio
import hashlib
from collections import OrderedDict
from collections.abc import Callable
from typing import Any
from weakref import WeakValueDictionary

from agent_runtime.file_resource.north_gateway.resource_access_contracts import call_file_resource_async
from agent_runtime.file_resource.north_gateway.resource_create_contracts import (
    Base64CreateRequest, LocalFileCreateRequest, RemoteUrlCreateRequest,
)
from agent_runtime.file_resource.shared_service import resolve_file_resource_service
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread


def _ingest_key(key: str, mime_type: str, is_url: bool, content: str) -> bytes:
    digest = hashlib.sha256()
    for part in (key, mime_type, str(is_url), content):
        data = part.encode()
        digest.update(len(data).to_bytes(8, 'big'))
        digest.update(data)
    return digest.digest()


class FileResourceMediaIngestion:
    def __init__(
        self,
        service_getter: Callable[[], Any] | None = None,
        *,
        current_service: Callable[[], Any] | None = None,
        defer_object_storage_upload: bool = True,
    ):
        self._standalone = service_getter
        self._current = current_service
        self._defer_object_storage_upload = bool(defer_object_storage_upload)
        self._cache: OrderedDict[bytes, str] = OrderedDict()
        self._gates: WeakValueDictionary[bytes, asyncio.Lock] = WeakValueDictionary()

    async def _service(self):
        return await resolve_file_resource_service(self._current, caller='media_ingestion', standalone=self._standalone)

    async def ingest(self, *, content: str, mime_type: str, is_url: bool, key: str) -> str:
        if not isinstance(content, str) or not content:
            raise ValueError('Media content must be nonempty')
        digest = await monitored_to_thread(_ingest_key, key, mime_type, is_url, content, caller='media_ingestion',
                                           operation='media_ingestion.hash', pool=BlockingPool.CPU_RENDER)
        # One gateway per execution/LLM service loop. Unrelated images do not wait on each other's upload.
        gate = self._gates.get(digest)
        if gate is None:
            gate = self._gates[digest] = asyncio.Lock()
        async with gate:
            if digest in self._cache:
                self._cache.move_to_end(digest)
                return self._cache[digest]
            service = await self._service()
            if is_url:
                rows = await call_file_resource_async(
                    service,
                    'create_resources_from_remote_urls',
                    [RemoteUrlCreateRequest(
                        content,
                        mime_type,
                        defer_object_storage_upload=self._defer_object_storage_upload,
                    )],
                    caller='media_ingestion',
                )
            else:
                rows = await call_file_resource_async(
                    service,
                    'create_resources_from_base64_contents',
                    [Base64CreateRequest(
                        content,
                        mime_type,
                        defer_object_storage_upload=self._defer_object_storage_upload,
                    )],
                    caller='media_ingestion',
                )
            self._cache[digest] = rows[0].resource_id
            if len(self._cache) > 512:
                self._cache.popitem(last=False)
            return rows[0].resource_id

    async def ingest_local(self, *, path: str, mime_type: str) -> str:
        service = await self._service()
        rows = await call_file_resource_async(
            service,
            'create_resources_from_local_files',
            [LocalFileCreateRequest(
                path,
                mime_type,
                defer_object_storage_upload=self._defer_object_storage_upload,
            )],
            caller='media_ingestion',
        )
        return rows[0].resource_id
