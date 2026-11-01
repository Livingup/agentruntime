# -*- coding: utf-8 -*-
"""MCP 服务定义的云端 PostgreSQL 仓储与传输分流仓储。"""
from __future__ import annotations

import json
import zlib
from typing import Any, Callable

from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition
from agent_runtime.mcp.mcp_client.mcp_service_repository import McpServiceRepository


class PostgresMcpServiceRepository:
    """MCP 服务定义（全量传输协议，支持 stdio 与 streamable-http）的云端 PostgreSQL 仓储。"""

    _NAMESPACE = "mcp.service_definition"
    _LEGACY_NAMESPACE = "mcp.streamable_http_service_definition"

    def __init__(self, store_accessor: Callable[[], PostgresUserConfigStore]) -> None:
        self._store_accessor = store_accessor

    @property
    def _store(self) -> PostgresUserConfigStore:
        return self._store_accessor()

    def find_all(self) -> list[McpServiceDefinition]:
        definitions: dict[str, McpServiceDefinition] = {}
        for payload in self._store.list_payloads(self._LEGACY_NAMESPACE):
            defn = _definition_from_payload(payload)
            definitions[defn.service_id] = defn
        for payload in self._store.list_payloads(self._NAMESPACE):
            defn = _definition_from_payload(payload)
            definitions[defn.service_id] = defn
        return [definitions[k] for k in sorted(definitions)]

    def find_by_id(self, service_id: str) -> McpServiceDefinition | None:
        payload = self._store.get_payload(self._NAMESPACE, service_id)
        if payload is not None:
            return _definition_from_payload(payload)
        legacy_payload = self._store.get_payload(self._LEGACY_NAMESPACE, service_id)
        if legacy_payload is not None:
            return _definition_from_payload(legacy_payload)
        return None

    def save(self, definition: McpServiceDefinition) -> None:
        definition.validate()
        self._store.save_payload(
            self._NAMESPACE,
            definition.service_id,
            _definition_payload(definition),
        )
        if self._store.contains_payload(self._LEGACY_NAMESPACE, definition.service_id):
            self._store.delete_payload(self._LEGACY_NAMESPACE, definition.service_id)

    def delete(self, service_id: str) -> bool:
        deleted = self._store.delete_payload(self._NAMESPACE, service_id)
        legacy_deleted = self._store.delete_payload(self._LEGACY_NAMESPACE, service_id)
        return deleted or legacy_deleted

    def contains(self, service_id: str) -> bool:
        return (
            self._store.contains_payload(self._NAMESPACE, service_id)
            or self._store.contains_payload(self._LEGACY_NAMESPACE, service_id)
        )

    def config_dir_mtime(self) -> float:
        """返回云端配置快照签名，供现有 reconcile 变更检测复用。"""
        payloads = [
            *self._store.list_payloads(self._NAMESPACE),
            *self._store.list_payloads(self._LEGACY_NAMESPACE),
        ]
        if not payloads:
            return 0.0
        raw = json.dumps(payloads, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return float(zlib.crc32(raw.encode("utf-8")))


# 保留别名以向后兼容已有引用
PostgresStreamableHttpMcpServiceRepository = PostgresMcpServiceRepository


class TransportRoutingMcpServiceRepository:
    """按传输类型拆分 MCP 服务定义读写的组合仓储（兼容过渡保留）。

    - stdio：由本机 YAML 仓储保存；
    - streamable-http：由云端 PostgreSQL 仓储保存。
    """

    def __init__(
        self,
        *,
        local_repository: McpServiceRepository,
        shared_repository: McpServiceRepository,
    ) -> None:
        self._local_repository = local_repository
        self._shared_repository = shared_repository

    def find_all(self) -> list[McpServiceDefinition]:
        definitions: dict[str, McpServiceDefinition] = {}
        for definition in self._local_repository.find_all():
            definitions[definition.service_id] = definition
        for definition in self._shared_repository.find_all():
            definitions[definition.service_id] = definition
        return [definitions[key] for key in sorted(definitions)]

    def find_by_id(self, service_id: str) -> McpServiceDefinition | None:
        shared_definition = self._shared_repository.find_by_id(service_id)
        if shared_definition is not None:
            return shared_definition
        return self._local_repository.find_by_id(service_id)

    def save(self, definition: McpServiceDefinition) -> None:
        definition.validate()
        self._shared_repository.save(definition)
        if self._local_repository.contains(definition.service_id):
            self._local_repository.delete(definition.service_id)

    def delete(self, service_id: str) -> bool:
        shared_deleted = self._shared_repository.delete(service_id)
        local_deleted = self._local_repository.delete(service_id)
        return shared_deleted or local_deleted

    def contains(self, service_id: str) -> bool:
        return self._shared_repository.contains(service_id) or self._local_repository.contains(service_id)

    def config_dir_mtime(self) -> float:
        return self._local_repository.config_dir_mtime() + self._shared_repository.config_dir_mtime()


def _definition_payload(definition: McpServiceDefinition) -> dict[str, Any]:
    payload = definition.to_dict()
    payload["service_id"] = definition.service_id
    return payload


def _definition_from_payload(payload: dict[str, Any]) -> McpServiceDefinition:
    service_id = str(payload.get("service_id") or "")
    return McpServiceDefinition.from_dict(service_id, payload)
