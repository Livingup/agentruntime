# -*- coding: utf-8 -*-
"""LASP Client 到 Spread AI 运行时网关的桥接层（严禁越权触碰 ChatBubbleService / INV-MSG-04）。"""
from __future__ import annotations

import asyncio
import base64
import difflib
import hashlib
import json
import logging
import re
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from weakref import WeakValueDictionary

from agent_runtime.agent.agent_instance import AGENT_INSTANCE_STATUS_RUNNING, PendingUserMessageAttachment
from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine, AgentMessageSubmissionResult
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    AgentRuntimeGateway,
    AttachSceneRequest,
    call_runtime_gateway_async,
)
from agent_runtime.agent_definition.north_gateway.agent_definition_contracts import (
    AgentDefinitionNorthGateway,
)
from agent_runtime.file_resource.north_gateway.resource_access_contracts import (
    call_file_resource_async,
)
from agent_runtime.file_resource.north_gateway.resource_create_contracts import (
    Base64CreateRequest,
)
from agent_runtime.file_resource.shared_service import (
    get_file_resource_service,
    resolve_file_resource_service,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.lasp_hub.infrastructure.attachment_storage import detect_attachment_kind
from agent_runtime.lasp_hub.lasp_hub_service import LaspRpcError
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmModelRegistryGateway,
)
from agent_runtime.scene.north_gateway.scene_contracts import (
    CreateSceneRequest,
    OpenOrCreateProjectRequest,
    SceneGateway,
)

logger = logging.getLogger(__name__)

_MAX_ATTACHMENT_COUNT = 4
_MAX_ATTACHMENT_TOTAL_BYTES = 2 * 1024 * 1024
_MEDIA_EXTS = frozenset({".png", ".jpg", ".jpeg", ".webp", ".pdf"})
_MD_LINK_RE = re.compile(r"!?\[[^\]]*\]\(\s*(?:<([^>\r\n]+)>|([^)\s]+))(?:\s+[\"'][^\"']*[\"'])?\s*\)")
_HTML_IMG_SRC_RE = re.compile(r"""<img\b[^>]*?\bsrc=["']([^"'\r\n]+)["']""", re.IGNORECASE)


def _normalize_local_media_target(raw_target: str) -> str | None:
    target = (raw_target or "").strip()
    if not target:
        return None
    if re.match(r"^(?:https?|data|blob|mailto|javascript):", target, re.IGNORECASE):
        return None
    if re.match(r"^file://", target, re.IGNORECASE):
        parsed = urlparse(target)
        path_str = unquote(parsed.path or "")
        if re.match(r"^/[A-Za-z]:[/\\]", path_str):
            path_str = path_str[1:]
        candidate = path_str
    elif re.match(r"^[A-Za-z]:[/\\]", target) or (target.startswith("/") and not target.startswith("//")):
        candidate = target
    else:
        return None
    if Path(candidate).suffix.lower() not in _MEDIA_EXTS:
        return None
    return candidate


def extract_local_media_paths_from_text(text: str) -> list[str]:
    """从 Markdown / HTML 文本中提取指向本地图片或 PDF 的绝对路径（按出现顺序去重）。"""
    if not text:
        return []
    seen: set[str] = set()
    result: list[str] = []
    candidates: list[str] = []
    for match in _MD_LINK_RE.finditer(text):
        raw = match.group(1) or match.group(2) or ""
        if raw:
            candidates.append(raw)
    for match in _HTML_IMG_SRC_RE.finditer(text):
        raw = match.group(1) or ""
        if raw:
            candidates.append(raw)
    for raw in candidates:
        resolved = _normalize_local_media_target(raw)
        if resolved and resolved not in seen:
            seen.add(resolved)
            result.append(resolved)
    return result


def _upload_attachment_to_hub_sync(
    hub_origin: str,
    api_key: str | None,
    *,
    kind: str,
    name: str,
    mime_type: str,
    content_bytes: bytes,
    instance_id: str | None,
    epoch: int | None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    endpoint = f"{hub_origin.rstrip('/')}/lasp/files"
    payload_obj: dict[str, Any] = {
        "kind": kind,
        "name": name,
        "mime_type": mime_type,
        "base64_content": base64.b64encode(content_bytes).decode("ascii"),
    }
    if instance_id:
        payload_obj["instance_id"] = instance_id
    if epoch is not None:
        payload_obj["epoch"] = int(epoch)
    body = json.dumps(payload_obj, ensure_ascii=False).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(endpoint, data=body, headers=headers, method="POST")
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not isinstance(data, dict) or not str(data.get("url") or "").strip():
        raise ValueError("LASP Hub /lasp/files 返回缺少 url。")
    return data


def _read_bounded_local_media_sync(local_path: str, max_bytes: int) -> tuple[str, str, str, bytes] | None:
    target = Path(local_path).expanduser()
    if not target.is_file():
        return None
    size = target.stat().st_size
    if size <= 0 or size > max_bytes:
        return None
    data = target.read_bytes()
    actual_kind, actual_mime = detect_attachment_kind(data, None, None)
    return actual_kind, actual_mime, target.name, data


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("LASP 附件下载禁止 HTTP 重定向。")


def _attachment_field(attachment: Any, name: str) -> Any:
    if isinstance(attachment, dict):
        return attachment.get(name)
    return getattr(attachment, name, None)


def _same_origin(target_url: str, base_url: str | None) -> bool:
    if not base_url:
        return False
    t = urlparse(target_url)
    b = urlparse(base_url)
    t_scheme = (t.scheme or "").lower()
    b_scheme = (b.scheme or "").lower()
    if t_scheme == "ws":
        t_scheme = "http"
    elif t_scheme == "wss":
        t_scheme = "https"
    if b_scheme == "ws":
        b_scheme = "http"
    elif b_scheme == "wss":
        b_scheme = "https"
    return (
        t_scheme == b_scheme
        and (t.hostname or "").lower() == (b.hostname or "").lower()
        and (t.port or (443 if t_scheme == "https" else 80))
        == (b.port or (443 if b_scheme == "https" else 80))
    )


def _download_attachment_bytes_no_redirect(
    url: str,
    *,
    api_key: str | None,
    max_bytes: int,
) -> bytes:
    headers = {"Accept": "*/*"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(url, headers=headers, method="GET")
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=10.0) as resp:
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"附件大小超出上限 ({max_bytes} bytes)。")
            chunks.append(chunk)
        return b"".join(chunks)


@dataclass(frozen=True, slots=True)
class CreatedManagedSession:
    scene_id: str
    runtime_instance_id: str
    project_id: str
    workspace_path: str
    agent_id: str
    agent_name: str
    nickname: str | None


class AgentRuntimeLaspBridge:
    """将 LASP Client 指令映射到 SceneGateway / AgentRuntimeGateway / AgentExecutionEngine。"""

    def __init__(
        self,
        *,
        runtime_gateway: AgentRuntimeGateway | None = None,
        scene_gateway: SceneGateway | None = None,
        agent_definition_gateway: AgentDefinitionNorthGateway | None = None,
        llm_model_registry_gateway: LlmModelRegistryGateway | None = None,
        execution_engine: AgentExecutionEngine | None = None,
        file_resource_service_getter: Callable[[], Any] | None = None,
    ) -> None:
        self._runtime_gateway = runtime_gateway
        self._scene_gateway = scene_gateway
        self._agent_definition_gateway = agent_definition_gateway
        self._llm_model_registry_gateway = llm_model_registry_gateway
        self._execution_engine = execution_engine
        self._file_resource_service_getter = file_resource_service_getter
        self._submission_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    async def list_exposed_agents(self) -> list[dict[str, Any]]:
        if self._agent_definition_gateway is None:
            return []

        def _list() -> list[dict[str, Any]]:
            definitions = self._agent_definition_gateway.list_agent_definitions(include_disabled=False)
            exposed: list[dict[str, Any]] = []
            for definition in definitions:
                if not getattr(definition, "lasp_exposed", False) or getattr(definition, "disabled", False):
                    continue
                if not (definition.default_llm_policy_group_id or "").strip():
                    continue
                exposed.append(
                    {
                        "agent_id": definition.agent_id,
                        "name": definition.name or definition.agent_id,
                        "description": definition.description or "",
                    }
                )
            return exposed

        return await monitored_to_thread(
            _list,
            caller="lasp_client.bridge",
            operation="list_exposed_agents",
            pool=BlockingPool.DB_CORE,
        )

    async def _require_exposed_definition(self, agent_id: str):
        if self._agent_definition_gateway is None:
            raise LaspRpcError("AGENT_NOT_FOUND", f"未初始化 Agent 定义网关: {agent_id}")

        def _get():
            try:
                definition = self._agent_definition_gateway.get_agent_definition(agent_id)
            except Exception:
                return None
            if not getattr(definition, "lasp_exposed", False) or getattr(definition, "disabled", False):
                return None
            if not (definition.default_llm_policy_group_id or "").strip():
                return None
            return definition

        definition = await monitored_to_thread(
            _get,
            caller="lasp_client.bridge",
            operation="get_exposed_definition",
            pool=BlockingPool.DB_CORE,
        )
        if definition is None:
            raise LaspRpcError("AGENT_NOT_FOUND", f"Agent `{agent_id}` 未开启 LASP 暴露开关或已禁用。")
        return definition

    async def _validate_workspace_dir(self, workspace_path: str) -> str:
        def _resolve() -> str:
            text = (workspace_path or "").strip()
            if not text:
                raise LaspRpcError("WORKSPACE_NOT_FOUND", "workspace_path 不能为空。")
            target = Path(text).expanduser().resolve()
            if not target.exists() or not target.is_dir():
                hints: list[str] = []
                parent = target.parent
                try:
                    if parent.exists() and parent.is_dir():
                        subdirs = [p for p in parent.iterdir() if p.is_dir() and not p.name.startswith(".")]
                        needle = target.name.casefold()
                        name_by_lower = {p.name.casefold(): str(p) for p in subdirs[:300]}
                        close_lowers = difflib.get_close_matches(needle, list(name_by_lower.keys()), n=3, cutoff=0.5)
                        prefix_hits = [
                            path_str
                            for lname, path_str in sorted(name_by_lower.items())
                            if (needle and (lname.startswith(needle) or needle.startswith(lname) or needle in lname))
                            and lname not in close_lowers
                        ]
                        hints = [name_by_lower[k] for k in close_lowers] + prefix_hits
                except OSError:
                    hints = []
                hint_suffix = (
                    f"；同级目录相近的真实文件夹: {', '.join(hints[:3])}"
                    if hints
                    else ""
                )
                raise LaspRpcError("WORKSPACE_NOT_FOUND", f"目标工作目录不存在或不是文件夹: {target}{hint_suffix}")
            return str(target)

        return await monitored_to_thread(
            _resolve,
            caller="lasp_client.bridge",
            operation="validate_workspace_dir",
            pool=BlockingPool.FILE_RESOURCE,
        )

    async def _resolve_fallback_llm(
        self,
        definition: Any,
    ) -> tuple[str | None, str | None, str | None]:
        policy_group_id = (getattr(definition, "default_llm_policy_group_id", None) or "").strip()
        if not policy_group_id:
            raise LaspRpcError(
                "INVALID_PAYLOAD",
                f"Agent `{definition.agent_id}` 未配置默认 LLM 执行策略组。",
            )
        allowed_groups = getattr(definition, "allowed_llm_policy_group_ids", ()) or ()
        if allowed_groups and policy_group_id not in allowed_groups:
            raise LaspRpcError(
                "INVALID_PAYLOAD",
                f"Agent `{definition.agent_id}` 默认 LLM 执行策略组未获授权: {policy_group_id}",
            )
        if self._llm_model_registry_gateway is None:
            return None, None, policy_group_id

        def _resolve() -> tuple[str, str, str]:
            resolved = self._llm_model_registry_gateway.resolve_execution_policy(policy_group_id)
            if not resolved.candidates:
                raise ValueError(f"LLM 执行策略组没有可用候选项: {policy_group_id}")
            first = resolved.candidates[0]
            return first.provider_id, first.model_binding_id, resolved.policy_group_id

        try:
            return await monitored_to_thread(
                _resolve,
                caller="lasp_client.bridge",
                operation="resolve_fallback_llm",
                pool=BlockingPool.DB_CORE,
            )
        except (KeyError, ValueError) as exc:
            raise LaspRpcError("INVALID_PAYLOAD", str(exc)) from exc

    async def prepare_create_context(
        self,
        *,
        agent_id: str,
        workspace_path: str,
    ) -> dict[str, Any]:
        """校验 workspace 与 exposed Agent，并解析附着所需的默认 LLM 策略组 ID。"""
        norm_ws = await self._validate_workspace_dir(workspace_path)
        definition = await self._require_exposed_definition(agent_id)
        _, _, fallback_policy_group_id = await self._resolve_fallback_llm(definition)
        return {
            "workspace_path": norm_ws,
            "agent_id": definition.agent_id,
            "agent_name": definition.name or definition.agent_id,
            "llm_policy_group_id": fallback_policy_group_id,
        }

    async def resolve_agent_fallback_policy_group_id(self, agent_id: str) -> str | None:
        """尽力读取 Agent 定义默认策略组 ID，供前端关闭标签后重连附着兜底。"""
        if self._agent_definition_gateway is None or not (agent_id or "").strip():
            return None
        try:
            definition = await self._require_exposed_definition(agent_id)
            _, _, policy_group_id = await self._resolve_fallback_llm(definition)
            return policy_group_id
        except Exception:
            return None

    async def ingest_attachments_for_frontend(
        self,
        attachments: Sequence[dict[str, Any]],
        *,
        allowed_origin: str | None,
        api_key: str | None,
    ) -> list[dict[str, Any]]:
        """将 LASP Hub 附件下载并落盘到 file_resource 后，投影为前端 UserMessageAttachment DTO。"""
        resolved = await self._ingest_attachments(
            attachments,
            allowed_origin=allowed_origin,
            api_key=api_key,
        )
        return [
            {
                "kind": item.kind,
                "resourceId": item.resource_id,
                "name": item.name,
                "mimeType": item.mime_type,
                "sizeInBytes": item.size_in_bytes,
                "width": item.width,
                "height": item.height,
                "pageCount": item.page_count,
            }
            for item in resolved
        ]

    async def create_managed_scene(
        self,
        *,
        lasp_instance_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None,
    ) -> CreatedManagedSession:
        if self._scene_gateway is None or self._runtime_gateway is None:
            raise LaspRpcError("HOST_DISCONNECTED", "Spread AI 运行时网关未就绪。")
        norm_ws = await self._validate_workspace_dir(workspace_path)
        definition = await self._require_exposed_definition(agent_id)
        (
            fallback_provider_id,
            fallback_model_binding_id,
            fallback_policy_group_id,
        ) = await self._resolve_fallback_llm(definition)
        project = await self._scene_gateway.aopen_or_create_project(
            OpenOrCreateProjectRequest(workspace_path=norm_ws)
        )
        scene_name = (nickname or "").strip() or f"LASP · {definition.name or definition.agent_id}"
        scene = await self._scene_gateway.acreate_scene(
            CreateSceneRequest(
                workspace_path=norm_ws,
                project_id=project.project_id,
                name=scene_name,
                bound_agent_definition_id=definition.agent_id,
                description="Managed via LASP Hub",
                metadata={"lasp_managed": True, "lasp_instance_id": lasp_instance_id},
            )
        )
        try:
            attached = await call_runtime_gateway_async(
                self._runtime_gateway,
                "aattach_scene",
                "attach_scene",
                scene.scene_id,
                AttachSceneRequest(
                    workspace_path=norm_ws,
                    fallback_llm_provider_id=fallback_provider_id,
                    fallback_llm_model_binding_id=fallback_model_binding_id,
                    fallback_llm_policy_group_id=fallback_policy_group_id,
                ),
            )
        except Exception:
            await self.delete_scene_quietly(norm_ws, scene.scene_id)
            raise
        return CreatedManagedSession(
            scene_id=scene.scene_id,
            runtime_instance_id=attached.instance.instance_id,
            project_id=project.project_id,
            workspace_path=norm_ws,
            agent_id=definition.agent_id,
            agent_name=definition.name or definition.agent_id,
            nickname=nickname.strip() if isinstance(nickname, str) and nickname.strip() else None,
        )

    async def is_runtime_instance_running(self, runtime_instance_id: str) -> bool:
        if self._runtime_gateway is None:
            return False
        try:
            inst = await call_runtime_gateway_async(
                self._runtime_gateway,
                "aget_agent_instance",
                "get_agent_instance",
                runtime_instance_id,
            )
            return getattr(inst, "status", None) == AGENT_INSTANCE_STATUS_RUNNING
        except Exception:
            return False

    async def resolve_attachments_for_hub(
        self,
        attachments: Sequence[Any],
        *,
        hub_origin: str | None = None,
        api_key: str | None = None,
        instance_id: str | None = None,
        epoch: int | None = None,
    ) -> list[dict[str, Any]]:
        """将 REST 入站附件解析为 LASP Hub 可直接渲染的投影（优先 OSS URL，缺失时回退上传至 Hub /lasp/files）。

        仅当传入非空附件且已注入 file_resource_service_getter 时才尝试查询；无 getter 或 service
        未就绪时直接返回空列表（严禁回退到 standalone 服务，防止单测或离线环境误建库/OSS）。
        单个附件缺少 URL 或上传/查询异常均安全跳过，绝不抛错阻断 user_message 上行。
        """
        if not attachments or self._file_resource_service_getter is None:
            return []
        service = self._file_resource_service_getter()
        if service is None:
            return []
        indexed: list[tuple[str, dict[str, Any]]] = []
        for attachment in attachments:
            resource_id = str(_attachment_field(attachment, "resource_id") or "").strip()
            if not resource_id:
                continue
            indexed.append(
                (
                    resource_id,
                    {
                        "kind": str(_attachment_field(attachment, "kind") or ""),
                        "name": _attachment_field(attachment, "name"),
                        "mime_type": _attachment_field(attachment, "mime_type"),
                    },
                )
            )
        if not indexed:
            return []
        try:
            resources = await call_file_resource_async(
                service,
                "get_resource_metadata_batch",
                [resource_id for resource_id, _ in indexed],
                caller="lasp_client",
            )
        except Exception:
            logger.warning("LASP 附件元数据批量查询失败，已跳过附件上行。", exc_info=True)
            return []
        resolved: list[dict[str, Any]] = []
        remaining_bytes = _MAX_ATTACHMENT_TOTAL_BYTES
        for (resource_id, base), resource in zip(indexed, resources or ()):
            if len(resolved) >= _MAX_ATTACHMENT_COUNT:
                break
            if resource is None:
                continue
            url = str(getattr(resource, "object_storage_url", None) or "").strip()
            if url:
                resolved.append({**base, "url": url})
                continue
            local_path = str(getattr(resource, "local_storage_path", None) or "").strip()
            if not hub_origin or not local_path or remaining_bytes <= 0:
                logger.warning("LASP 附件缺少 object_storage_url，已跳过: resource_id=%s", resource_id)
                continue
            try:
                loaded = await monitored_to_thread(
                    _read_bounded_local_media_sync,
                    local_path,
                    remaining_bytes,
                    caller="lasp_client.bridge",
                    operation="read_local_attachment_for_hub",
                    pool=BlockingPool.FILE_RESOURCE,
                )
                if loaded is None:
                    continue
                actual_kind, actual_mime, fallback_name, data = loaded
                upload_name = str(base.get("name") or "").strip() or fallback_name
                resp = await monitored_to_thread(
                    _upload_attachment_to_hub_sync,
                    hub_origin,
                    api_key,
                    kind=actual_kind,
                    name=upload_name,
                    mime_type=actual_mime,
                    content_bytes=data,
                    instance_id=instance_id,
                    epoch=epoch,
                    caller="lasp_client.bridge",
                    operation="upload_attachment_to_hub",
                    pool=BlockingPool.NETWORK,
                )
                remaining_bytes -= len(data)
                resolved.append(
                    {
                        "kind": str(resp.get("kind") or actual_kind),
                        "url": str(resp["url"]),
                        "name": upload_name,
                        "mime_type": str(resp.get("mime_type") or actual_mime),
                    }
                )
            except Exception:
                logger.debug("LASP 附件回退上传 Hub 失败，已跳过: resource_id=%s", resource_id, exc_info=True)
        return resolved

    async def upload_local_media_from_text(
        self,
        text: str,
        *,
        hub_origin: str | None = None,
        api_key: str | None = None,
        instance_id: str | None = None,
        epoch: int | None = None,
    ) -> list[dict[str, Any]]:
        """从正文提取本地图片/PDF 路径并上传至 LASP Hub /lasp/files（未配置或失败时静默返回空列表）。"""
        if not hub_origin or not text:
            return []
        paths = extract_local_media_paths_from_text(text)
        if not paths:
            return []
        uploaded: list[dict[str, Any]] = []
        remaining_bytes = _MAX_ATTACHMENT_TOTAL_BYTES
        for path in paths:
            if len(uploaded) >= _MAX_ATTACHMENT_COUNT or remaining_bytes <= 0:
                break
            try:
                loaded = await monitored_to_thread(
                    _read_bounded_local_media_sync,
                    path,
                    remaining_bytes,
                    caller="lasp_client.bridge",
                    operation="read_assistant_media_for_hub",
                    pool=BlockingPool.FILE_RESOURCE,
                )
                if loaded is None:
                    continue
                actual_kind, actual_mime, file_name, data = loaded
                resp = await monitored_to_thread(
                    _upload_attachment_to_hub_sync,
                    hub_origin,
                    api_key,
                    kind=actual_kind,
                    name=file_name,
                    mime_type=actual_mime,
                    content_bytes=data,
                    instance_id=instance_id,
                    epoch=epoch,
                    caller="lasp_client.bridge",
                    operation="upload_assistant_media_to_hub",
                    pool=BlockingPool.NETWORK,
                )
                remaining_bytes -= len(data)
                uploaded.append(
                    {
                        "kind": str(resp.get("kind") or actual_kind),
                        "url": str(resp["url"]),
                        "name": str(resp.get("name") or file_name),
                        "mime_type": str(resp.get("mime_type") or actual_mime),
                    }
                )
            except Exception:
                logger.debug("LASP 助手正文媒体上传 Hub 失败，已跳过: path=%s", path, exc_info=True)
        return uploaded

    async def has_pending_human_messages(self, runtime_instance_id: str) -> bool | None:
        """探测实例等待队列中是否仍有尚未消费的人类消息。

        返回 None 表示无法判定（网关未注入、实例查询失败或实例对象无 pending_user_messages 字段），
        调用方应回退到本地计数收敛；返回 False 表示队列中已无人类消息，可放心归零人类回合计数。
        """
        if self._runtime_gateway is None:
            return None
        try:
            instance = await call_runtime_gateway_async(
                self._runtime_gateway,
                "aget_agent_instance",
                "get_agent_instance",
                runtime_instance_id,
            )
        except Exception:
            logger.debug("LASP 探测实例待处理人类消息失败，按未知处理: %s", runtime_instance_id, exc_info=True)
            return None
        pending = getattr(instance, "pending_user_messages", None)
        if pending is None:
            return None
        for message in pending:
            meta = getattr(message, "metadata", None)
            if meta is None and isinstance(message, dict):
                meta = message.get("metadata")
            meta = meta or {}
            if (
                str(meta.get("source_type") or "").strip().lower() == "user"
                or "lasp_origin" in meta
            ):
                return True
        return False

    async def interrupt_instance(self, runtime_instance_id: str, *, reason: str = "lasp_interrupt") -> None:
        if self._execution_engine is None:
            raise LaspRpcError("HOST_DISCONNECTED", "Agent 执行引擎未就绪。")
        try:
            await self._execution_engine.ainterrupt_agent_instance(runtime_instance_id, reason=reason)
        except Exception as exc:
            logger.debug("LASP 中断实例返回异常（可能本已停止）: %s err=%s", runtime_instance_id, exc)

    async def delete_scene_quietly(self, workspace_path: str, scene_id: str) -> None:
        if self._scene_gateway is None or not scene_id:
            return
        try:
            await self._scene_gateway.adelete_scene(workspace_path, scene_id)
        except Exception as exc:
            logger.debug("LASP 删除旧 Scene 忽略异常: scene_id=%s err=%s", scene_id, exc)

    async def _ingest_attachments(
        self,
        attachments: Sequence[dict[str, Any]],
        *,
        allowed_origin: str | None,
        api_key: str | None,
    ) -> tuple[PendingUserMessageAttachment, ...]:
        if not attachments:
            return ()
        if len(attachments) > _MAX_ATTACHMENT_COUNT:
            raise LaspRpcError("INVALID_PAYLOAD", f"单条消息最多允许 {_MAX_ATTACHMENT_COUNT} 个附件。")

        service = await resolve_file_resource_service(
            self._file_resource_service_getter,
            caller="lasp_client",
            standalone=get_file_resource_service,
        )
        create_reqs: list[Base64CreateRequest] = []
        names: list[str | None] = []
        expected_kinds: list[str] = []
        total_bytes = 0

        for idx, att in enumerate(attachments):
            if not isinstance(att, dict):
                raise LaspRpcError("INVALID_PAYLOAD", f"第 {idx + 1} 个附件格式非法。")
            kind = str(att.get("kind") or "").strip().lower()
            if kind not in ("image", "pdf"):
                raise LaspRpcError("INVALID_PAYLOAD", f"不支持的附件类型: {kind}")
            url = str(att.get("url") or "").strip()
            if not url or not _same_origin(url, allowed_origin):
                raise LaspRpcError("INVALID_PAYLOAD", f"附件来源未受当前 LASP Registry 同源信任: {url}")
            declared_mime = str(att.get("mime_type")).strip() if att.get("mime_type") else None
            try:
                content_bytes = await monitored_to_thread(
                    _download_attachment_bytes_no_redirect,
                    url,
                    api_key=api_key,
                    max_bytes=_MAX_ATTACHMENT_TOTAL_BYTES,
                    caller="lasp_client.bridge",
                    operation="download_attachment",
                    pool=BlockingPool.NETWORK,
                )
                actual_kind, actual_mime = detect_attachment_kind(
                    content_bytes, kind, declared_mime,
                )
            except Exception as exc:
                raise LaspRpcError("INVALID_PAYLOAD", f"下载或校验附件失败: {exc}") from exc
            total_bytes += len(content_bytes)
            if total_bytes > _MAX_ATTACHMENT_TOTAL_BYTES:
                raise LaspRpcError("INVALID_PAYLOAD", "附件总大小超出 2 MiB 上限。")
            create_reqs.append(
                Base64CreateRequest(
                    resource_base64_content=base64.b64encode(content_bytes).decode("ascii"),
                    resource_mime_type=actual_mime,
                    defer_object_storage_upload=True,
                )
            )
            names.append(str(att["name"]).strip() if isinstance(att.get("name"), str) and att["name"].strip() else None)
            expected_kinds.append(actual_kind)

        created = await call_file_resource_async(
            service,
            "create_resources_from_base64_contents",
            create_reqs,
            caller="lasp_client",
        )
        resources = await call_file_resource_async(
            service,
            "get_resource_metadata_batch",
            [item.resource_id for item in created],
            caller="lasp_client",
        )
        resolved: list[PendingUserMessageAttachment] = []
        for idx, resource in enumerate(resources):
            if resource is None:
                raise LaspRpcError("INVALID_PAYLOAD", "附件建档后无法读取资源元数据。")
            meta = resource.resource_metadata
            resolved.append(
                PendingUserMessageAttachment(
                    kind=expected_kinds[idx],
                    resource_id=resource.resource_id,
                    name=names[idx],
                    mime_type=resource.resource_mime_type,
                    size_in_bytes=resource.resource_size_in_bytes,
                    width=getattr(meta, "image_width", None),
                    height=getattr(meta, "image_height", None),
                    page_count=getattr(meta, "pdf_page_count", None),
                )
            )
        return tuple(resolved)

    async def submit_user_message(
        self,
        *,
        runtime_instance_id: str,
        lasp_instance_id: str,
        epoch: int,
        client_msg_id: str,
        content: str,
        attachments: Sequence[dict[str, Any]],
        allowed_origin: str | None,
        api_key: str | None,
        pending_interaction_id: str | None,
        workspace_path: str,
        project_id: str,
        agent_id: str,
        selected_option_id: str | None,
        check_binding: Callable[[], None],
        response: dict[str, Any] | None = None,
        prepare_reply: Callable[[dict[str, Any]], tuple[str, str | None]] | None = None,
    ) -> AgentMessageSubmissionResult:
        if self._execution_engine is None or self._scene_gateway is None or self._runtime_gateway is None:
            raise LaspRpcError('HOST_DISCONNECTED', 'Agent 运行时未就绪。')
        if (not client_msg_id.strip() or type(epoch) is not int or epoch < 1
                or (response is None) != (prepare_reply is None) or (response is not None and not pending_interaction_id)):
            raise LaspRpcError('INVALID_PAYLOAD', '受管命令身份无效。')

        async def bound_root():
            check_binding()
            await self._require_exposed_definition(agent_id)
            try:
                scene = await self._scene_gateway.aget_scene(workspace_path, lasp_instance_id)
                inventory = await self._runtime_gateway.aget_scene_inventory(lasp_instance_id)
            except (KeyError, ValueError) as exc:
                raise LaspRpcError('INSTANCE_NOT_FOUND', '受管会话不可用。') from exc
            root, task = inventory.root, inventory.task
            if (scene.status != 'active' or scene.project_id != project_id or scene.scene_id != lasp_instance_id
                    or scene.bound_agent_definition_id != agent_id or root is None
                    or root.instance_id != runtime_instance_id or root.agent_definition_id != agent_id
                    or task is None or task.scene_id != lasp_instance_id or root.task_id != task.task_id
                    or task.root_agent_instance_id != runtime_instance_id):
                raise LaspRpcError('INSTANCE_NOT_FOUND', '受管会话已归档或绑定已变化。')
            check_binding()
            return root

        async with self._submission_locks.setdefault(runtime_instance_id, asyncio.Lock()):
            root = await bound_root()
            command_id = AgentExecutionEngine.submission_command_id(
                client_msg_id, managed_id=lasp_instance_id, epoch=epoch,
            )
            # Never hash a generated resource ID, live question text, or transport deadline.
            original = [pending_interaction_id, response, content, attachments, selected_option_id]
            try:
                digest = hashlib.sha256(json.dumps(original, ensure_ascii=False, allow_nan=False,
                                                   sort_keys=True, separators=(',', ':')).encode()).hexdigest()
                receipt = await self._runtime_gateway.afind_receipt(runtime_instance_id, command_id)
                check_binding()
                if receipt is not None:
                    receipt.verify(digest)
                    return AgentMessageSubmissionResult(
                        status='queued' if receipt.queued else 'accepted', task_id=receipt.task_id,
                        instance_id=runtime_instance_id, conversation_id=receipt.conversation_id,
                        communication_stream_id=f'stream-scene-{lasp_instance_id}',
                        pending_message_id=receipt.pending_id, client_message_id=client_msg_id,
                        message_metadata={}, queued_for_later=receipt.queued, instance=root,
                        interaction_resolution=receipt.resolution, duplicate=True,
                    )
            except (ValueError, TypeError) as exc:
                raise LaspRpcError('INVALID_PAYLOAD', str(exc)) from exc

            active = root.active_interaction
            if pending_interaction_id:
                if not active or active['interaction_id'] != pending_interaction_id or not active.get('options'):
                    raise LaspRpcError('INTERACTION_NOT_FOUND', '询问已失效。')
                if prepare_reply is not None:
                    content, selected_option_id = prepare_reply(active)
            elif active and active.get('options'):
                raise LaspRpcError('INTERACTION_PENDING', '请先回答当前询问。')
            reply = None
            if active:
                reply = dict(interaction_id=active['interaction_id'], status_version=str(root.status_version),
                             selected_option_id=selected_option_id)
            pending_atts = ()
            if attachments:
                check_binding()
                pending_atts = await self._ingest_attachments(
                    attachments, allowed_origin=allowed_origin, api_key=api_key,
                )
                latest = await bound_root()
                if latest.task_id != root.task_id or latest.active_interaction != active:
                    raise LaspRpcError('INVALID_PAYLOAD', '附件处理期间任务或询问已变化。')
            metadata: dict[str, Any] = {
                'source_type': 'user', 'transport': 'web', 'display_text': content, 'text_format': 'markdown',
                'lasp_origin': {'instance_id': lasp_instance_id, 'epoch': epoch, 'client_msg_id': client_msg_id},
            }
            if pending_interaction_id:
                metadata['lasp_resolved_interaction_id'] = pending_interaction_id
            check_binding()
            try:
                return await self._execution_engine.submit_agent_instance_message(
                    agent_instance_id=runtime_instance_id, user_text=content.strip(),
                    client_message_id=client_msg_id, attachments=pending_atts,
                    render_options={'channel': 'web', 'preferred_text_format': 'html',
                                    'supported_text_formats': ['html', 'markdown', 'plain_text', 'json']},
                    message_metadata=metadata, human_input=True, interaction_reply=reply,
                    expected_interaction_id=pending_interaction_id,
                    admission_guard=check_binding, managed_digest=digest,
                )
            except KeyError as exc:
                raise LaspRpcError('INSTANCE_NOT_FOUND', '底层 AgentInstance 不存在。') from exc
            except ValueError as exc:
                raise LaspRpcError('INVALID_PAYLOAD', str(exc)) from exc


class LaspAgentInstanceLifecycleObserver:
    """监听底层运行时实例释放，仅当未处于 LASP reset/delete 抑制集合内时上报 disconnected。"""

    def __init__(self, client_accessor: Callable[[], Any | None]) -> None:
        self._client_accessor = client_accessor

    def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
        del instance_id, agent_definition_id

    def on_agent_instance_activated(self, instance_id: str, agent_definition_id: str) -> None:
        del instance_id, agent_definition_id

    def on_agent_instance_released(self, instance_ids: Sequence[str]) -> None:
        client = self._client_accessor()
        if client is not None and instance_ids:
            client.notify_runtime_instances_released(tuple(instance_ids))
