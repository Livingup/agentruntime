"""Asynchronous, deduplicated resource ingestion at protocol/tool boundaries."""
from __future__ import annotations

import asyncio
import hashlib
from collections import OrderedDict
from threading import RLock

from agent_runtime.file_resource.north_gateway.resource_create_contracts import (
    Base64CreateRequest, LocalFileCreateRequest, RemoteUrlCreateRequest,
 )


class FileResourceMediaIngestion:
    def __init__(self, service_getter):
        self._service_getter = service_getter
        self._cache = OrderedDict()
        self._lock = RLock()

    async def ingest(self, *, content: str, mime_type: str, is_url: bool, key: str) -> str:
        if not isinstance(content, str) or not content:
            raise ValueError("Media content must be nonempty")
        digest = hashlib.sha256((key + '\0' + mime_type + '\0' + str(is_url) + '\0' + content).encode()).hexdigest()
        def create():
            with self._lock:
                if digest in self._cache:
                    self._cache.move_to_end(digest)
                    return self._cache[digest]
                service = self._service_getter()
                if is_url:
                    result = service.create_resources_from_remote_urls([RemoteUrlCreateRequest(content, mime_type)])[0]
                else:
                    result = service.create_resources_from_base64_contents([Base64CreateRequest(content, mime_type)])[0]
                self._cache[digest] = result.resource_id
                if len(self._cache) > 512:
                    self._cache.popitem(last=False)
                return result.resource_id
        return await asyncio.to_thread(create)

    async def ingest_local(self, *, path: str, mime_type: str) -> str:
        def create():
            return self._service_getter().create_resources_from_local_files([LocalFileCreateRequest(path, mime_type)])[0].resource_id
        return await asyncio.to_thread(create)
