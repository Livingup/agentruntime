# -*- coding: utf-8 -*-
"""LASP 注册中心与全局聚合面板领域模型。"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

LaspInstanceState = Literal[
    "idle_empty",
    "executing",
    "waiting_input",
    "waiting_interaction",
    "disconnected",
]

HubTextFormat = Literal["plain_text", "markdown", "html"]

_HUB_TEXT_FORMAT_ALIASES: dict[str, HubTextFormat] = {
    "html": "html",
    "htm": "html",
    "markdown": "markdown",
    "md": "markdown",
    "plain_text": "plain_text",
    "plaintext": "plain_text",
    "plain": "plain_text",
    "txt": "plain_text",
    "text": "plain_text",
}


def normalize_hub_text_format(
    value: Any,
    *,
    default: HubTextFormat = "markdown",
) -> HubTextFormat:
    """将上行或历史消息文本格式声明归一为 html / markdown / plain_text 三态。"""
    if not isinstance(value, str):
        return default
    cleaned = value.strip().lower()
    if not cleaned:
        return default
    return _HUB_TEXT_FORMAT_ALIASES.get(cleaned, default)

VALID_LASP_INSTANCE_STATES: frozenset[str] = frozenset({
    "idle_empty",
    "executing",
    "waiting_input",
    "waiting_interaction",
    "disconnected",
})

LASP_STANDARD_ERROR_CODES: frozenset[str] = frozenset({
    "INVALID_PAYLOAD",
    "UNSUPPORTED_CAPABILITY",
    "AGENT_NOT_FOUND",
    "WORKSPACE_NOT_FOUND",
    "INSTANCE_NOT_FOUND",
    "INSTANCE_ALREADY_EXISTS",
    "EPOCH_MISMATCH",
    "INSTANCE_BUSY",
    "INTERACTION_PENDING",
    "INTERACTION_NOT_FOUND",
    "NATIVE_DRAFT_CONFLICT",
    "HOST_DISCONNECTED",
    "DELIVERY_UNCERTAIN",
})

HubInteractionResolution = Literal["submitted", "skipped", "external", "expired"]
VALID_INTERACTION_RESOLUTIONS: frozenset[str] = frozenset({
    "submitted",
    "skipped",
    "external",
    "expired",
})


def _parse_utc_datetime(raw: Any) -> datetime | None:
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def normalize_interaction_timeout(
    payload: Mapping[str, Any],
    *,
    created_at: str,
) -> tuple[int | None, str | None]:
    """归一交互超时配置：-1/None 表示无限期等待；正整数 >= 1 记录绝对过期 UTC 时间。"""
    raw_timeout = payload.get("timeout_seconds")
    if raw_timeout is None:
        return None, None
    if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int):
        return None, None
    if raw_timeout == -1:
        return -1, None
    if raw_timeout < 1:
        return None, None

    deadline_dt = _parse_utc_datetime(payload.get("expires_at"))
    if deadline_dt is None:
        base_dt = _parse_utc_datetime(created_at) or datetime.now(timezone.utc)
        deadline_dt = base_dt + timedelta(seconds=raw_timeout)
    return raw_timeout, deadline_dt.isoformat()


def format_expired_interaction_summary(expires_at: str | None = None) -> str:
    dt = _parse_utc_datetime(expires_at)
    if dt is not None:
        local_str = dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")
        return f"已超过等待时限（截止 {local_str}），本次询问已作废，未提交任何回答"
    return "已超过等待时限，本次询问已作废，未提交任何回答"


def is_interaction_expired(
    message: HubGroupMessage,
    *,
    now: datetime | None = None,
) -> bool:
    """判断交互询问是否已超时作废（无超时配置 -1/None 永不自动过期）。"""
    if message.interaction_resolved:
        return message.interaction_resolution == "expired"
    if message.interaction_timeout_seconds is not None and message.interaction_timeout_seconds < 1:
        return False
    deadline_dt = _parse_utc_datetime(message.interaction_expires_at)
    if deadline_dt is None:
        return False
    current_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return current_dt >= deadline_dt


@dataclass(frozen=True, slots=True)
class HubInteractionOption:
    option_id: str
    label: str
    description: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "option_id": self.option_id,
            "label": self.label,
        }
        if self.description is not None:
            data["description"] = self.description
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, fallback_index: int = 1) -> HubInteractionOption:
        raw_id = data.get("option_id") if data.get("option_id") is not None else data.get("id")
        option_id = str(raw_id if raw_id is not None else fallback_index).strip() or str(fallback_index)
        raw_label = data.get("label") if data.get("label") is not None else option_id
        label = str(raw_label).strip() or option_id
        raw_desc = data.get("description")
        desc = str(raw_desc).strip() if isinstance(raw_desc, str) and raw_desc.strip() else None
        return cls(option_id=option_id, label=label, description=desc)


@dataclass(frozen=True, slots=True)
class HubInteractionQuestion:
    question_id: str
    prompt: str
    text_format: HubTextFormat = "markdown"
    is_multi_select: bool = False
    allow_write_in: bool = True
    allow_skip: bool | None = None
    write_in_placeholder: str | None = None
    options: tuple[HubInteractionOption, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "question_id": self.question_id,
            "prompt": self.prompt,
            "text_format": self.text_format,
            "is_multi_select": self.is_multi_select,
            "allow_write_in": self.allow_write_in,
            "options": [opt.to_dict() for opt in self.options],
        }
        if self.allow_skip is not None:
            data["allow_skip"] = self.allow_skip
        if self.write_in_placeholder is not None:
            data["write_in_placeholder"] = self.write_in_placeholder
        return data

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        fallback_index: int = 1,
        default_text_format: HubTextFormat = "markdown",
        default_allow_write_in: bool = True,
    ) -> HubInteractionQuestion:
        qid = str(data.get("question_id") or f"q{fallback_index}").strip() or f"q{fallback_index}"
        prompt = str(data.get("prompt") or data.get("text") or "").strip()
        fmt = normalize_hub_text_format(data.get("text_format"), default=default_text_format)
        is_multi = bool(data.get("is_multi_select", False))
        if isinstance(data.get("allow_write_in"), bool):
            allow_write_in = bool(data["allow_write_in"])
        elif isinstance(data.get("allow_free_text"), bool):
            allow_write_in = bool(data["allow_free_text"])
        else:
            allow_write_in = default_allow_write_in
        allow_skip: bool | None = (
            bool(data["allow_skip"]) if isinstance(data.get("allow_skip"), bool) else None
        )
        raw_placeholder = data.get("write_in_placeholder")
        placeholder = (
            str(raw_placeholder).strip()
            if isinstance(raw_placeholder, str) and raw_placeholder.strip()
            else None
        )
        options = parse_interaction_options(data.get("options") or ())
        return cls(
            question_id=qid,
            prompt=prompt,
            text_format=fmt,
            is_multi_select=is_multi,
            allow_write_in=allow_write_in,
            allow_skip=allow_skip,
            write_in_placeholder=placeholder,
            options=options,
        )


def parse_interaction_options(raw_options: Any) -> tuple[HubInteractionOption, ...]:
    if not isinstance(raw_options, (list, tuple)):
        return ()
    parsed: list[HubInteractionOption] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw_options, start=1):
        if isinstance(item, dict):
            opt = HubInteractionOption.from_dict(item, fallback_index=idx)
        else:
            text = str(item).strip()
            if not text:
                continue
            opt = HubInteractionOption(option_id=str(idx), label=text)
        if opt.option_id in seen_ids:
            continue
        seen_ids.add(opt.option_id)
        parsed.append(opt)
    return tuple(parsed)


def normalize_interaction_request_structure(
    payload: dict[str, Any],
) -> tuple[tuple[HubInteractionQuestion, ...], tuple[str, ...], bool]:
    """将上行/本地询问载荷统一规范为 (questions, legacy_options, request_allow_skip)。"""
    subtype = str(payload.get("subtype") or "question").strip().lower() or "question"
    top_fmt = normalize_hub_text_format(payload.get("text_format"), default="markdown")
    q_obj = payload.get("question")
    top_prompt = str(
        (q_obj.get("text") if isinstance(q_obj, dict) else q_obj)
        or payload.get("prompt")
        or ""
    ).strip()
    if isinstance(q_obj, dict) and q_obj.get("text_format"):
        top_fmt = normalize_hub_text_format(q_obj.get("text_format"), default=top_fmt)

    request_allow_skip = (
        bool(payload["allow_skip"]) if isinstance(payload.get("allow_skip"), bool) else False
    )
    default_write_in = (
        bool(payload["allow_write_in"])
        if isinstance(payload.get("allow_write_in"), bool)
        else (
            bool(payload["allow_free_text"])
            if isinstance(payload.get("allow_free_text"), bool)
            else (subtype != "approval")
        )
    )

    raw_questions = payload.get("questions")
    questions: list[HubInteractionQuestion] = []
    if isinstance(raw_questions, (list, tuple)) and len(raw_questions) > 0:
        seen_qids: set[str] = set()
        for idx, item in enumerate(raw_questions[:20], start=1):
            if not isinstance(item, dict):
                continue
            q = HubInteractionQuestion.from_dict(
                item,
                fallback_index=idx,
                default_text_format=top_fmt,
                default_allow_write_in=default_write_in,
            )
            if q.question_id in seen_qids:
                continue
            seen_qids.add(q.question_id)
            questions.append(q)

    if not questions:
        raw_placeholder = payload.get("write_in_placeholder")
        placeholder = (
            str(raw_placeholder).strip()
            if isinstance(raw_placeholder, str) and raw_placeholder.strip()
            else None
        )
        questions.append(
            HubInteractionQuestion(
                question_id="q1",
                prompt=top_prompt,
                text_format=top_fmt,
                is_multi_select=False,
                allow_write_in=default_write_in,
                allow_skip=None,
                write_in_placeholder=placeholder,
                options=parse_interaction_options(payload.get("options") or ()),
            )
        )

    legacy_opts = (
        tuple(opt.label for opt in questions[0].options)
        if questions and questions[0].options
        else tuple(opt.label for opt in parse_interaction_options(payload.get("options") or ()))
    )
    return tuple(questions), legacy_opts, request_allow_skip


def validate_and_normalize_interaction_answers(
    *,
    questions: Sequence[HubInteractionQuestion],
    request_allow_skip: bool,
    action: str,
    answers: Sequence[dict[str, Any]],
    error_factory: type[Exception] | Callable[[str, str], Exception],
) -> list[dict[str, Any]]:
    """按 LASP v0.1 通用五准则校验整组/单题提交、单选互斥、自定义输入与双粒度跳过。"""
    clean_action = str(action or "").strip()
    if clean_action not in ("submit", "skip"):
        raise error_factory("INVALID_PAYLOAD", f"不支持的交互动作: {clean_action}")

    if clean_action == "skip":
        if not request_allow_skip:
            raise error_factory("INVALID_PAYLOAD", "当前交互询问未开放整组跳过能力。")
        return []

    if not questions:
        raise error_factory("INVALID_PAYLOAD", "当前询问缺少可作答题目定义。")
    if not isinstance(answers, Sequence) or isinstance(answers, (str, bytes)):
        raise error_factory("INVALID_PAYLOAD", "answers 必须为题目作答列表。")

    by_qid: dict[str, dict[str, Any]] = {}
    valid_qids = {q.question_id for q in questions}
    for idx, raw_item in enumerate(answers):
        if not isinstance(raw_item, dict):
            raise error_factory("INVALID_PAYLOAD", "answers 条目格式无效。")
        raw_qid = str(raw_item.get("question_id") or "").strip()
        if len(questions) == 1 and (not raw_qid or raw_qid in ("0", "q1")):
            qid = questions[0].question_id
        else:
            qid = raw_qid or f"q{idx + 1}"
        if qid not in valid_qids:
            raise error_factory("INVALID_PAYLOAD", f"未知的题目 ID: {qid}")
        if qid in by_qid:
            raise error_factory("INVALID_PAYLOAD", f"重复提交题目 ID: {qid}")
        by_qid[qid] = raw_item

    normalized: list[dict[str, Any]] = []
    for q in questions:
        raw_item = by_qid.get(q.question_id)
        if raw_item is None:
            raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 尚未提供作答。")

        skipped = bool(raw_item.get("skipped", False))
        raw_selected = raw_item.get("selected_option_ids") or ()
        if not isinstance(raw_selected, (list, tuple)):
            raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 的 selected_option_ids 必须为数组。")
        selected_ids: list[str] = []
        seen_oids: set[str] = set()
        for oid in raw_selected:
            clean_oid = str(oid or "").strip()
            if clean_oid and clean_oid not in seen_oids:
                seen_oids.add(clean_oid)
                selected_ids.append(clean_oid)

        raw_write_in = raw_item.get("write_in_text")
        write_in = (
            raw_write_in.strip()
            if isinstance(raw_write_in, str) and raw_write_in.strip()
            else None
        )

        eff_allow_skip = q.allow_skip if q.allow_skip is not None else bool(request_allow_skip)
        if skipped:
            if not eff_allow_skip:
                raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 不支持跳过。")
            if selected_ids or write_in is not None:
                raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 标记跳过时不得同时提交选项或输入内容。")
            normalized.append(
                {
                    "question_id": q.question_id,
                    "selected_option_ids": [],
                    "write_in_text": None,
                    "skipped": True,
                }
            )
            continue

        if not selected_ids and write_in is None:
            raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 至少选择一项或填写回答。")
        if write_in is not None and not q.allow_write_in:
            raise error_factory("INVALID_PAYLOAD", f"题目 `{q.question_id}` 不允许自定义自由输入。")
        if q.options:
            allowed_oids = {opt.option_id for opt in q.options}
            unknown_oids = [oid for oid in selected_ids if oid not in allowed_oids]
            if unknown_oids:
                raise error_factory(
                    "INVALID_PAYLOAD",
                    f"题目 `{q.question_id}` 包含无效选项 ID: {', '.join(unknown_oids)}",
                )
        if not q.is_multi_select:
            if len(selected_ids) > 1:
                raise error_factory("INVALID_PAYLOAD", f"单选题目 `{q.question_id}` 不可多选。")
            if selected_ids and write_in is not None:
                raise error_factory("INVALID_PAYLOAD", f"单选题目 `{q.question_id}` 不得同时选择预设与填写自定义输入。")

        normalized.append(
            {
                "question_id": q.question_id,
                "selected_option_ids": selected_ids,
                "write_in_text": write_in,
                "skipped": False,
            }
        )
    return normalized


def summarize_interaction_resolution(
    *,
    questions: Sequence[HubInteractionQuestion],
    action: str,
    answers: Sequence[dict[str, Any]],
) -> str:
    """生成用于 Hub 只读卡片与刷新持久化的可读作答摘要。"""
    if action == "skip":
        return "已跳过该询问，会话已继续执行"
    q_map = {q.question_id: q for q in questions}
    parts: list[str] = []
    for idx, ans in enumerate(answers, start=1):
        qid = str(ans.get("question_id") or "")
        q = q_map.get(qid)
        prefix = f"{idx}. " if len(questions) > 1 else ""
        if ans.get("skipped"):
            parts.append(f"{prefix}已跳过此题")
            continue
        opt_labels: list[str] = []
        opt_lookup = {opt.option_id: opt.label for opt in q.options} if q is not None else {}
        for oid in (ans.get("selected_option_ids") or ()):
            opt_labels.append(opt_lookup.get(str(oid), str(oid)))
        write_in = str(ans.get("write_in_text") or "").strip()
        if opt_labels and write_in:
            parts.append(f"{prefix}{'、'.join(opt_labels)}（补充：{write_in}）")
        elif opt_labels:
            parts.append(f"{prefix}{'、'.join(opt_labels)}")
        elif write_in:
            parts.append(f"{prefix}{write_in}")
    return " | ".join(parts) if parts else "已提交作答"


@dataclass(frozen=True, slots=True)
class LaspHubSettings:
    """LASP 注册中心本机持久化设置。"""

    router_llm_policy_group_id: str | None = None
    api_key: str = ""
    require_api_key_on_loopback: bool = False
    updated_at: str | None = None

    def to_public_dict(self, *, expose_secret: bool = False) -> dict[str, Any]:
        preview = (
            f"{self.api_key[:8]}...{self.api_key[-4:]}"
            if len(self.api_key) >= 14
            else ("已配置" if self.api_key else "")
        )
        return {
            "router_llm_policy_group_id": self.router_llm_policy_group_id,
            "api_key_configured": bool(self.api_key),
            "api_key_preview": preview,
            "api_key": self.api_key if expose_secret else None,
            "require_api_key_on_loopback": self.require_api_key_on_loopback,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class LaspAgentDescriptor:
    agent_id: str
    name: str
    description: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"agent_id": self.agent_id, "name": self.name}
        if self.description is not None:
            data["description"] = self.description
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LaspAgentDescriptor:
        agent_id = str(data.get("agent_id") or "").strip()
        if not agent_id:
            raise ValueError("agent_id 不能为空。")
        name = str(data.get("name") or agent_id).strip() or agent_id
        raw_desc = data.get("description")
        desc = str(raw_desc).strip() if isinstance(raw_desc, str) and raw_desc.strip() else None
        return cls(agent_id=agent_id, name=name, description=desc)


@dataclass(frozen=True, slots=True)
class RegisteredLaspClient:
    client_id: str
    client_type: str
    capabilities: dict[str, Any] = field(default_factory=dict)
    agents: tuple[LaspAgentDescriptor, ...] = field(default_factory=tuple)
    online: bool = False
    connected_at: str | None = None
    updated_at: str | None = None
    last_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "client_id": self.client_id,
            "client_type": self.client_type,
            "capabilities": dict(self.capabilities),
            "agents": [item.to_dict() for item in self.agents],
            "online": self.online,
            "connected_at": self.connected_at,
            "updated_at": self.updated_at,
            "last_error": self.last_error,
        }


@dataclass(frozen=True, slots=True)
class ManagedLaspInstance:
    instance_id: str
    client_id: str
    client_type: str
    agent_id: str
    agent_name: str
    workspace_path: str
    nickname: str | None = None
    task_summary: str | None = None
    active_epoch: int = 1
    acked_seq: int = 0
    state: LaspInstanceState = "idle_empty"
    deleted: bool = False
    created_at: str | None = None
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "instance_id": self.instance_id,
            "client_id": self.client_id,
            "client_type": self.client_type,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "workspace_path": self.workspace_path,
            "nickname": self.nickname,
            "task_summary": self.task_summary,
            "active_epoch": self.active_epoch,
            "acked_seq": self.acked_seq,
            "state": self.state,
            "deleted": self.deleted,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class HubMessagePageResult:
    messages: list[HubGroupMessage]
    has_more: bool = False
    next_before_order_ns: int | None = None
    next_before_entry_id: str | None = None

    def to_meta_dict(self) -> dict[str, Any]:
        return {
            "has_more": self.has_more,
            "next_before_order_ns": self.next_before_order_ns,
            "next_before_entry_id": self.next_before_entry_id,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "messages": [m.to_dict() for m in self.messages],
            **self.to_meta_dict(),
        }


@dataclass(frozen=True, slots=True)
class HubAttachmentRef:
    kind: Literal["image", "pdf"]
    url: str
    name: str | None = None
    mime_type: str | None = None
    attachment_id: str | None = None
    size_bytes: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"kind": self.kind, "url": self.url}
        if self.name is not None:
            data["name"] = self.name
        if self.mime_type is not None:
            data["mime_type"] = self.mime_type
        if self.attachment_id is not None:
            data["attachment_id"] = self.attachment_id
        if self.size_bytes is not None:
            data["size_bytes"] = self.size_bytes
        return data

    def to_protocol_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"kind": self.kind, "url": self.url}
        if self.name is not None:
            data["name"] = self.name
        if self.mime_type is not None:
            data["mime_type"] = self.mime_type
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubAttachmentRef:
        kind = str(data.get("kind") or "").strip().lower()
        if kind not in ("image", "pdf"):
            raise ValueError(f"不支持的附件类型: {kind}")
        url = str(data.get("url") or "").strip()
        if not url:
            raise ValueError("附件 url 不能为空。")
        raw_size = data.get("size_bytes")
        return cls(
            kind=kind,  # type: ignore[arg-type]
            url=url,
            name=str(data["name"]).strip() if isinstance(data.get("name"), str) and data["name"].strip() else None,
            mime_type=str(data["mime_type"]).strip() if isinstance(data.get("mime_type"), str) and data["mime_type"].strip() else None,
            attachment_id=str(data["attachment_id"]).strip() if isinstance(data.get("attachment_id"), str) and data["attachment_id"].strip() else None,
            size_bytes=int(raw_size) if raw_size is not None else None,
        )


@dataclass(frozen=True, slots=True)
class HubGroupMessage:
    entry_id: str
    role: Literal["user", "assistant", "router", "interaction", "system"]
    kind: str
    source: str
    content: str
    created_at: str
    instance_id: str | None = None
    client_id: str | None = None
    client_type: str | None = None
    workspace_path: str | None = None
    agent_name: str | None = None
    nickname: str | None = None
    epoch: int | None = None
    seq: int | None = None
    attachments: tuple[HubAttachmentRef, ...] = field(default_factory=tuple)
    interaction_id: str | None = None
    interaction_subtype: str | None = None
    interaction_options: tuple[str, ...] = field(default_factory=tuple)
    interaction_questions: tuple[HubInteractionQuestion, ...] = field(default_factory=tuple)
    interaction_allow_skip: bool = False
    interaction_timeout_seconds: int | None = None
    interaction_expires_at: str | None = None
    interaction_resolved: bool = False
    interaction_resolution: HubInteractionResolution | None = None
    interaction_resolved_summary: str | None = None
    interaction_answers: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    target_instance_id: str | None = None
    routed_by_steward: bool = False
    routing_summary: str | None = None
    text_format: HubTextFormat = "markdown"
    order_ns: int | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "entry_id": self.entry_id,
            "role": self.role,
            "kind": self.kind,
            "source": self.source,
            "content": self.content,
            "created_at": self.created_at,
            "instance_id": self.instance_id,
            "client_id": self.client_id,
            "client_type": self.client_type,
            "workspace_path": self.workspace_path,
            "agent_name": self.agent_name,
            "nickname": self.nickname,
            "epoch": self.epoch,
            "seq": self.seq,
            "attachments": [att.to_dict() for att in self.attachments],
            "interaction_id": self.interaction_id,
            "interaction_subtype": self.interaction_subtype,
            "interaction_options": list(self.interaction_options),
            "interaction_questions": [q.to_dict() for q in self.interaction_questions],
            "interaction_allow_skip": self.interaction_allow_skip,
            "interaction_timeout_seconds": self.interaction_timeout_seconds,
            "interaction_expires_at": self.interaction_expires_at,
            "interaction_resolved": self.interaction_resolved,
            "interaction_resolution": self.interaction_resolution,
            "interaction_resolved_summary": self.interaction_resolved_summary,
            "interaction_answers": [dict(a) for a in self.interaction_answers],
            "target_instance_id": self.target_instance_id,
            "routed_by_steward": self.routed_by_steward,
            "routing_summary": self.routing_summary,
            "text_format": self.text_format,
        }
        if self.order_ns is not None:
            payload["order_ns"] = self.order_ns
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubGroupMessage:
        role = str(data["role"])
        default_fmt: HubTextFormat = "plain_text" if role == "user" else "markdown"
        raw_questions = data.get("interaction_questions") or ()
        parsed_questions = tuple(
            HubInteractionQuestion.from_dict(
                q,
                fallback_index=idx,
                default_text_format=normalize_hub_text_format(data.get("text_format"), default=default_fmt),
                default_allow_write_in=(str(data.get("interaction_subtype") or "question") != "approval"),
            )
            for idx, q in enumerate(raw_questions, start=1)
            if isinstance(q, dict)
        )
        raw_res = data.get("interaction_resolution")
        resolution: HubInteractionResolution | None = (
            raw_res if raw_res in VALID_INTERACTION_RESOLUTIONS else None  # type: ignore[assignment]
        )
        raw_summary = data.get("interaction_resolved_summary")
        resolved_summary = (
            str(raw_summary).strip()
            if isinstance(raw_summary, str) and raw_summary.strip()
            else None
        )
        raw_answers = data.get("interaction_answers") or ()
        parsed_answers = tuple(dict(a) for a in raw_answers if isinstance(a, dict))
        raw_timeout = data.get("interaction_timeout_seconds")
        parsed_timeout = (
            raw_timeout
            if isinstance(raw_timeout, int)
            and not isinstance(raw_timeout, bool)
            and (raw_timeout == -1 or raw_timeout >= 1)
            else None
        )
        raw_expires = data.get("interaction_expires_at")
        parsed_expires = (
            str(raw_expires).strip()
            if isinstance(raw_expires, str) and raw_expires.strip()
            else None
        )
        return cls(
            entry_id=str(data["entry_id"]),
            role=role,  # type: ignore[arg-type]
            kind=str(data["kind"]),
            source=str(data["source"]),
            content=str(data.get("content") or ""),
            created_at=str(data["created_at"]),
            instance_id=data.get("instance_id"),
            client_id=data.get("client_id"),
            client_type=data.get("client_type"),
            workspace_path=data.get("workspace_path"),
            agent_name=data.get("agent_name"),
            nickname=data.get("nickname"),
            epoch=int(data["epoch"]) if data.get("epoch") is not None else None,
            seq=int(data["seq"]) if data.get("seq") is not None else None,
            attachments=tuple(HubAttachmentRef.from_dict(a) for a in (data.get("attachments") or ())),
            interaction_id=data.get("interaction_id"),
            interaction_subtype=data.get("interaction_subtype"),
            interaction_options=tuple(str(o) for o in (data.get("interaction_options") or ())),
            interaction_questions=parsed_questions,
            interaction_allow_skip=bool(data.get("interaction_allow_skip", False)),
            interaction_timeout_seconds=parsed_timeout,
            interaction_expires_at=parsed_expires,
            interaction_resolved=bool(data.get("interaction_resolved", False)),
            interaction_resolution=resolution,
            interaction_resolved_summary=resolved_summary,
            interaction_answers=parsed_answers,
            target_instance_id=data.get("target_instance_id"),
            routed_by_steward=bool(data.get("routed_by_steward", False)),
            routing_summary=data.get("routing_summary"),
            text_format=normalize_hub_text_format(data.get("text_format"), default=default_fmt),
            order_ns=int(data["order_ns"]) if data.get("order_ns") is not None else None,
        )


@dataclass(frozen=True, slots=True)
class HubAttachmentRecord:
    attachment_id: str
    access_token: str
    kind: Literal["image", "pdf"]
    name: str
    mime_type: str
    size_bytes: int
    rel_path: str
    instance_id: str | None
    epoch: int | None
    created_at: str


HubDispatchMode = Literal["router", "direct"]
HubDispatchState = Literal[
    "queued",
    "routing",
    "waiting_clarification",
    "queued_send",
    "sending",
    "send_failed",
    "routing_failed",
]
HubDispatchBindType = Literal["verbatim", "adjusted"]


@dataclass(frozen=True, slots=True)
class HubPendingDispatch:
    """持久化待处理与未送达出站队列项（COLD 状态表 lasp_pending_dispatches）。"""

    dispatch_id: str
    seq_no: int
    sub_index: int = 0
    mode: HubDispatchMode = "router"
    state: HubDispatchState = "queued"
    client_msg_id: str = ""
    raw_content: str = ""
    attachments: tuple[HubAttachmentRef, ...] = field(default_factory=tuple)
    router_instruction: str | None = None
    target_instance_id: str | None = None
    target_client_id: str | None = None
    target_client_type: str | None = None
    target_workspace_path: str | None = None
    target_agent_name: str | None = None
    target_nickname: str | None = None
    bind_type: HubDispatchBindType | None = None
    resolved_content: str | None = None
    pending_task_summary: str | None = None
    pending_nickname: str | None = None
    include_attachments: bool = True
    clarification_request: dict[str, Any] | None = None
    clarification_response: dict[str, Any] | None = None
    router_session_state: dict[str, Any] | None = None
    error_code: str | None = None
    error_message: str | None = None
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "dispatch_id": self.dispatch_id,
            "seq_no": self.seq_no,
            "sub_index": self.sub_index,
            "mode": self.mode,
            "state": self.state,
            "client_msg_id": self.client_msg_id,
            "raw_content": self.raw_content,
            "attachments": [att.to_dict() for att in self.attachments],
            "router_instruction": self.router_instruction,
            "target_instance_id": self.target_instance_id,
            "target_client_id": self.target_client_id,
            "target_client_type": self.target_client_type,
            "target_workspace_path": self.target_workspace_path,
            "target_agent_name": self.target_agent_name,
            "target_nickname": self.target_nickname,
            "bind_type": self.bind_type,
            "resolved_content": self.resolved_content,
            "pending_task_summary": self.pending_task_summary,
            "pending_nickname": self.pending_nickname,
            "include_attachments": self.include_attachments,
            "clarification_request": dict(self.clarification_request)
            if isinstance(self.clarification_request, dict)
            else None,
            "clarification_response": dict(self.clarification_response)
            if isinstance(self.clarification_response, dict)
            else None,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HubPendingDispatch:
        raw_bind = data.get("bind_type")
        bind_type: HubDispatchBindType | None = (
            raw_bind if raw_bind in ("verbatim", "adjusted") else None  # type: ignore[assignment]
        )
        raw_clr_req = data.get("clarification_request")
        raw_clr_resp = data.get("clarification_response")
        raw_session = data.get("router_session_state")
        return cls(
            dispatch_id=str(data["dispatch_id"]),
            seq_no=int(data["seq_no"]),
            sub_index=int(data.get("sub_index", 0)),
            mode=str(data.get("mode") or "router"),  # type: ignore[arg-type]
            state=str(data.get("state") or "queued"),  # type: ignore[arg-type]
            client_msg_id=str(data.get("client_msg_id") or ""),
            raw_content=str(data.get("raw_content") or ""),
            attachments=tuple(
                HubAttachmentRef.from_dict(a) for a in (data.get("attachments") or ())
            ),
            router_instruction=(
                str(data.get("router_instruction")).strip() or None
                if data.get("router_instruction") is not None
                else None
            ),
            target_instance_id=data.get("target_instance_id"),
            target_client_id=data.get("target_client_id"),
            target_client_type=data.get("target_client_type"),
            target_workspace_path=data.get("target_workspace_path"),
            target_agent_name=data.get("target_agent_name"),
            target_nickname=data.get("target_nickname"),
            bind_type=bind_type,
            resolved_content=data.get("resolved_content"),
            pending_task_summary=data.get("pending_task_summary"),
            pending_nickname=data.get("pending_nickname"),
            include_attachments=bool(data.get("include_attachments", True)),
            clarification_request=dict(raw_clr_req) if isinstance(raw_clr_req, dict) else None,
            clarification_response=dict(raw_clr_resp) if isinstance(raw_clr_resp, dict) else None,
            router_session_state=dict(raw_session) if isinstance(raw_session, dict) else None,
            error_code=data.get("error_code"),
            error_message=data.get("error_message"),
            created_at=str(data.get("created_at") or ""),
            updated_at=str(data.get("updated_at") or ""),
        )
