# -*- coding: utf-8 -*-
"""多模态媒体传输策略与内联体积保护。

统一管理各 LLM 协议 × 模态的 URL 支持矩阵、请求 LLM 时的三重判定逻辑，
以及 Base64 内联路径的协议安全体积预算校验。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from urllib.parse import urlparse

from .models import (
    PROVIDER_ANTHROPIC_MESSAGES,
    PROVIDER_GEMINI_GENERATE_CONTENT,
    PROVIDER_OPENAI_CHAT_COMPLETIONS,
    PROVIDER_OPENAI_RESPONSES,
    PROVIDER_ZHIPU_CHAT_COMPLETIONS,
)

PROTOCOL_MEDIA_CAPABILITY_MATRIX: dict[str, dict[str, str]] = {
    PROVIDER_OPENAI_RESPONSES: {
        "image": "url_or_inline",
        "pdf": "url_or_inline",
        "audio": "inline",
    },
    PROVIDER_OPENAI_CHAT_COMPLETIONS: {
        "image": "url_or_inline",
        "pdf": "inline",
        "audio": "inline",
    },
    PROVIDER_ANTHROPIC_MESSAGES: {
        "image": "url_or_inline",
        "pdf": "url_or_inline",
    },
    PROVIDER_GEMINI_GENERATE_CONTENT: {
        "image": "inline",
        "pdf": "inline",
        "audio": "inline",
        "video": "inline",
    },
    PROVIDER_ZHIPU_CHAT_COMPLETIONS: {
        "image": "url_or_inline",
        "pdf": "url_or_inline",
    },
}

PROTOCOL_INLINE_LIMITS: dict[str, dict[str, int]] = {
    PROVIDER_GEMINI_GENERATE_CONTENT: {
        "single_bytes": 18 * 1024 * 1024,
        "total_bytes": 18 * 1024 * 1024,
    },
    PROVIDER_ANTHROPIC_MESSAGES: {
        "single_bytes": 28 * 1024 * 1024,
        "total_bytes": 28 * 1024 * 1024,
    },
    PROVIDER_OPENAI_RESPONSES: {
        "single_bytes": 32 * 1024 * 1024,
        "total_bytes": 45 * 1024 * 1024,
    },
    PROVIDER_OPENAI_CHAT_COMPLETIONS: {
        "single_bytes": 32 * 1024 * 1024,
        "total_bytes": 45 * 1024 * 1024,
    },
    PROVIDER_ZHIPU_CHAT_COMPLETIONS: {
        "single_bytes": 32 * 1024 * 1024,
        "total_bytes": 45 * 1024 * 1024,
    },
}

class InlineMediaSizeLimitError(ValueError):
    """Base64 内联媒体体积超过目标协议安全上限时抛出的不可重试业务异常。"""

    def __init__(
        self,
        *,
        protocol: str,
        resource_id: str,
        part_kind: str,
        actual_bytes: int,
        limit_bytes: int,
        scope: str,
    ) -> None:
        self.protocol = protocol
        self.resource_id = resource_id
        self.part_kind = part_kind
        self.actual_bytes = actual_bytes
        self.limit_bytes = limit_bytes
        self.scope = scope
        actual_mb = actual_bytes / (1024 * 1024)
        limit_mb = limit_bytes / (1024 * 1024)
        scope_label = "单文件" if scope == "single" else "本轮内联总"
        super().__init__(
            f"当前通过 Base64 内联发送给 {protocol}，{scope_label}媒体体积 ({actual_mb:.1f} MiB) "
            f"超过协议安全上限 ({limit_mb:.1f} MiB)：resource_id={resource_id} ({part_kind})。"
            "请配置并启用 OSS URL 替换，或压缩文件体积后重试。"
        )

@dataclass(frozen=True, slots=True)
class MediaTransportDecision:
    mode: str  # "url" | "base64" | "gemini_native_uri" | "file_id"
    reason: str  # "url_selected" | "protocol_not_support_url" | "user_switch_off" | "oss_url_missing" | "gemini_native_uri" | "openai_file_id"
    protocol_supports_url: bool
    switch_enabled: bool
    has_public_url: bool

def is_gemini_native_file_uri(url: str | None) -> bool:
    """Return True only for URIs natively accepted by Gemini generateContent fileData."""
    if not isinstance(url, str):
        return False
    raw = url.strip()
    if not raw:
        return False
    parsed = urlparse(raw)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme == "gs" and bool(parsed.netloc):
        return True
    if scheme == "https" and host == "generativelanguage.googleapis.com" and "/files/" in parsed.path:
        return True
    if scheme in {"http", "https"} and host in {"youtu.be", "youtube.com", "www.youtube.com", "m.youtube.com"} and bool(parsed.path.strip("/")):
        return True
    return False

def evaluate_media_transport(
    target: str,
    kind: str,
    *,
    replace_base64_with_url: bool,
    object_storage_url: str | None,
) -> MediaTransportDecision:
    """按严格短路顺序 ①协议支持 -> ②用户开关 -> ③OSS URL 非空 执行三重判定。"""
    raw_url = object_storage_url.strip() if isinstance(object_storage_url, str) else ""
    if target == PROVIDER_GEMINI_GENERATE_CONTENT and is_gemini_native_file_uri(raw_url):
        return MediaTransportDecision(
            mode="gemini_native_uri",
            reason="gemini_native_uri",
            protocol_supports_url=True,
            switch_enabled=replace_base64_with_url,
            has_public_url=True,
        )
    if target == PROVIDER_OPENAI_CHAT_COMPLETIONS and kind == "pdf" and raw_url.startswith("file-"):
        return MediaTransportDecision(
            mode="file_id",
            reason="openai_file_id",
            protocol_supports_url=True,
            switch_enabled=replace_base64_with_url,
            has_public_url=True,
        )
    capability = PROTOCOL_MEDIA_CAPABILITY_MATRIX.get(target, {}).get(kind, "inline")
    protocol_supports_url = capability == "url_or_inline"
    has_public_url = bool(raw_url)
    if not protocol_supports_url:
        return MediaTransportDecision(
            mode="base64",
            reason="protocol_not_support_url",
            protocol_supports_url=False,
            switch_enabled=replace_base64_with_url,
            has_public_url=has_public_url,
        )
    if not replace_base64_with_url:
        return MediaTransportDecision(
            mode="base64",
            reason="user_switch_off",
            protocol_supports_url=True,
            switch_enabled=False,
            has_public_url=has_public_url,
        )
    if not has_public_url:
        return MediaTransportDecision(
            mode="base64",
            reason="oss_url_missing",
            protocol_supports_url=True,
            switch_enabled=True,
            has_public_url=False,
        )
    return MediaTransportDecision(
        mode="url",
        reason="url_selected",
        protocol_supports_url=True,
        switch_enabled=True,
        has_public_url=True,
    )

def estimate_base64_decoded_bytes(base64_text: str, size_in_bytes: int | None = None) -> int:
    if size_in_bytes is not None and size_in_bytes >= 0:
        return int(size_in_bytes)
    stripped = base64_text.strip()
    if not stripped:
        return 0
    padding = 2 if stripped.endswith("==") else 1 if stripped.endswith("=") else 0
    return max(0, (len(stripped) * 3) // 4 - padding)

@dataclass(slots=True)
class InlineMediaBudgetTracker:
    protocol: str
    total_inline_bytes: int = 0
    decisions: list[dict[str, object]] = field(default_factory=list)

    def record_decision(
        self,
        *,
        resource_id: str,
        kind: str,
        decision: MediaTransportDecision,
        inline_bytes: int = 0,
    ) -> None:
        self.decisions.append({
            "resource_id": resource_id,
            "kind": kind,
            "mode": decision.mode,
            "reason": decision.reason,
            "inline_bytes": inline_bytes,
        })

    def track_inline_bytes(self, *, resource_id: str, part_kind: str, byte_count: int) -> None:
        limits = PROTOCOL_INLINE_LIMITS.get(self.protocol)
        if limits is not None:
            single_limit = limits["single_bytes"]
            if byte_count > single_limit:
                raise InlineMediaSizeLimitError(
                    protocol=self.protocol,
                    resource_id=resource_id,
                    part_kind=part_kind,
                    actual_bytes=byte_count,
                    limit_bytes=single_limit,
                    scope="single",
                )
            next_total = self.total_inline_bytes + byte_count
            total_limit = limits["total_bytes"]
            if next_total > total_limit:
                raise InlineMediaSizeLimitError(
                    protocol=self.protocol,
                    resource_id=resource_id,
                    part_kind=part_kind,
                    actual_bytes=next_total,
                    limit_bytes=total_limit,
                    scope="total",
                )
        self.total_inline_bytes += byte_count

    def degraded_notices(self, *, reasons: set[str] | None = None) -> tuple[dict[str, object], ...]:
        """Return sanitized degradation notices suitable for telemetry or user-facing hints."""
        notices: list[dict[str, object]] = []
        for item in self.decisions:
            if item.get("mode") != "base64":
                continue
            reason = str(item.get("reason") or "")
            if reasons is not None and reason not in reasons:
                continue
            notices.append({
                "resource_id": item["resource_id"],
                "kind": item["kind"],
                "target_protocol": self.protocol,
                "reason_code": reason,
                "inline_bytes": item["inline_bytes"],
            })
        return tuple(notices)

    def summary(self) -> dict[str, object]:
        """Return a sanitized summary of transport decisions for logging and render_state."""
        url_count = sum(1 for item in self.decisions if item.get("mode") in {"url", "gemini_native_uri", "file_id"})
        inline_count = sum(1 for item in self.decisions if item.get("mode") == "base64")
        return {
            "protocol": self.protocol,
            "url_count": url_count,
            "inline_count": inline_count,
            "total_inline_bytes": self.total_inline_bytes,
            "decisions": list(self.decisions),
            "degraded_notices": list(self.degraded_notices()),
        }
