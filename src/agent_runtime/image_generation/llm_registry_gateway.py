from __future__ import annotations

from agent_runtime.codex_oauth.models import CODEX_PROVIDER_ID
from agent_runtime.input_modality import INPUT_MODALITY_IMAGE, INPUT_MODALITY_TEXT
from agent_runtime.llm_api_protocol import (
    API_FORMAT_CODEX_RESPONSES,
    API_FORMAT_OPENAI_IMAGES_GENERATIONS,
    API_FORMAT_OPENAI_RESPONSES,
)
from agent_runtime.llm_model_registry.llm_execution_policy import LlmExecutionPolicy
from agent_runtime.llm_model_registry.llm_model_metadata import LlmModelMetadata
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmExecutionPolicy,
    ResolvedLlmExecutionPolicyCandidate,
    ResolvedLlmProviderModel,
)
from agent_runtime.llm_model_registry.llm_provider_definition import (
    LlmProviderDefinition,
    LlmProviderModelBinding,
)
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmExecutionPolicySaveRequest,
    LlmModelMetadataSaveRequest,
    LlmProviderSaveRequest,
)
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_gateway_impl import (
    LlmModelRegistryGatewayImpl,
)


class ImageGenerationLlmRegistryGateway:
    """图片专用配置与通用 Responses 模型元数据选项的边界。"""

    def __init__(
        self,
        *,
        image_registry_gateway: LlmModelRegistryGatewayImpl,
        llm_registry_gateway: LlmModelRegistryGatewayImpl,
    ) -> None:
        self._image_registry_gateway = image_registry_gateway
        self._llm_registry_gateway = llm_registry_gateway

    def list_model_metadata(self) -> list[LlmModelMetadata]:
        """只列出图片专用 Registry 中的 OpenAI 生图模型。"""
        return [
            item
            for item in self._image_registry_gateway.list_model_metadata()
            if _is_image_generation_model_metadata(item)
        ]

    def list_responses_model_metadata(self) -> list[LlmModelMetadata]:
        """只读复用通用 LLM Registry 中 gpt 开头的 Responses 顶层模型选项。"""
        return [
            item
            for item in self._llm_registry_gateway.list_model_metadata()
            if is_openai_responses_model_id(item.model_id)
        ]

    def get_model_metadata(self, model_id: str) -> LlmModelMetadata:
        metadata = self._image_registry_gateway.get_model_metadata(model_id)
        if not _is_image_generation_model_metadata(metadata):
            raise KeyError(f"图片生成模型元数据不存在或不受支持: {model_id}")
        return metadata

    def save_model_metadata(
        self, request: LlmModelMetadataSaveRequest
    ) -> LlmModelMetadata:
        metadata = request.to_metadata()
        if not _is_image_generation_model_metadata(metadata):
            raise ValueError(
                "图片生成模型配置仅支持 group=image_generation、gpt-image-* 模型、"
                "text+image 输入模态且不支持工具调用的 OpenAI 生图模型。"
            )
        return self._image_registry_gateway.save_model_metadata(request)

    def delete_model_metadata(self, model_id: str) -> None:
        self._image_registry_gateway.delete_model_metadata(model_id)

    def ensure_builtin_model_metadata(
        self, metadata: LlmModelMetadata
    ) -> LlmModelMetadata:
        return self._image_registry_gateway.ensure_builtin_model_metadata(metadata)

    def list_providers(self) -> list[LlmProviderDefinition]:
        """只列出图片专用服务商，不合并通用 LLM 服务商。"""
        return self._filter_provider_bindings(
            self._image_registry_gateway.list_providers()
        )

    def get_provider(self, provider_id: str) -> LlmProviderDefinition:
        provider = self._image_registry_gateway.get_provider(provider_id)
        filtered = self._filter_provider_bindings([provider])
        if not filtered:
            raise KeyError(f"LLM 服务商不存在或不支持图片生成: {provider_id}")
        return filtered[0]

    def save_provider(self, request: LlmProviderSaveRequest) -> LlmProviderDefinition:
        invalid_bindings = [
            f"{binding.id}: {binding.model_id}/{binding.api_format}"
            for binding in request.models
            if not _is_supported_image_generation_binding(request.provider_id, binding)
        ]
        if invalid_bindings:
            raise ValueError(
                "图片生成服务商仅允许 OpenAI gpt-image-* Images 接入或 gpt* Responses 接入，"
                "且模型类型必须与 api_format 匹配: "
                + ", ".join(invalid_bindings)
            )
        return self._image_registry_gateway.save_provider(request)

    def delete_provider(self, provider_id: str) -> None:
        self._image_registry_gateway.delete_provider(provider_id)

    def list_execution_policies(self) -> list[LlmExecutionPolicy]:
        return self._image_registry_gateway.list_execution_policies()

    def get_execution_policy(self, policy_group_id: str) -> LlmExecutionPolicy:
        return self._image_registry_gateway.get_execution_policy(policy_group_id)

    def save_execution_policy(
        self, request: LlmExecutionPolicySaveRequest
    ) -> LlmExecutionPolicy:
        policy = request.to_policy()
        self._validate_policy_references(policy)
        return self._image_registry_gateway.save_execution_policy(request)

    def delete_execution_policy(self, policy_group_id: str) -> None:
        self._image_registry_gateway.delete_execution_policy(policy_group_id)

    def resolve_execution_policy(
        self, policy_group_id: str
    ) -> ResolvedLlmExecutionPolicy:
        policy = self._image_registry_gateway.get_execution_policy(policy_group_id)
        if not policy.enabled:
            raise ValueError(f"LLM 执行策略组已禁用: {policy_group_id}")
        candidates = policy.enabled_candidates()
        if not candidates:
            raise ValueError(f"LLM 执行策略组没有可用候选项: {policy_group_id}")
        resolved_candidates = tuple(
            ResolvedLlmExecutionPolicyCandidate(
                candidate_id=candidate.id,
                provider_id=candidate.provider_id,
                model_binding_id=candidate.model_binding_id,
                resolved_model=self.resolve_provider_model(
                    candidate.provider_id, candidate.model_binding_id
                ),
            )
            for candidate in candidates
        )
        return ResolvedLlmExecutionPolicy(
            policy_group_id=policy.policy_group_id,
            name=policy.name,
            description=policy.description,
            unsupported_input_modality_strategy=policy.unsupported_input_modality_strategy,
            candidates=resolved_candidates,
        )

    def list_provider_model_bindings(
        self, provider_id: str
    ) -> list[LlmProviderModelBinding]:
        return list(self.get_provider(provider_id).models)

    def resolve_provider_model(
        self, provider_id: str, binding_id: str
    ) -> ResolvedLlmProviderModel:
        resolved = self._image_registry_gateway.resolve_provider_model(
            provider_id, binding_id
        )
        if not _is_supported_image_generation_resolved_model(resolved):
            raise KeyError(
                f"LLM 服务商模型接入项不支持图片生成: {provider_id}/{binding_id}"
            )
        return resolved

    def _validate_policy_references(self, policy: LlmExecutionPolicy) -> None:
        missing_candidates: list[str] = []
        for candidate in policy.candidates:
            try:
                self.resolve_provider_model(
                    candidate.provider_id, candidate.model_binding_id
                )
            except Exception:
                missing_candidates.append(
                    f"{candidate.id}: {candidate.provider_id}/{candidate.model_binding_id}"
                )
        if missing_candidates:
            raise ValueError(
                "LLM 执行策略组候选项引用了不存在或不支持图片生成的服务商模型接入项: "
                + ", ".join(missing_candidates)
            )
        if policy.enabled and not policy.enabled_candidates():
            raise ValueError("启用状态的 LLM 执行策略组至少需要一个启用候选项。")

    def _filter_provider_bindings(
        self, providers: list[LlmProviderDefinition]
    ) -> list[LlmProviderDefinition]:
        filtered: list[LlmProviderDefinition] = []
        for provider in providers:
            bindings = tuple(
                binding
                for binding in provider.models
                if _is_supported_image_generation_binding(
                    provider.provider_id, binding
                )
            )
            if bindings:
                filtered.append(_replace_provider_models(provider, bindings))
        return filtered


def is_openai_responses_model_id(model_id: str) -> bool:
    normalized = model_id.strip().lower()
    return normalized.startswith("gpt") and not normalized.startswith("gpt-image-")


def _is_image_generation_model_id(model_id: str) -> bool:
    return model_id.strip().lower().startswith("gpt-image-")


def _is_image_generation_model_metadata(metadata: LlmModelMetadata) -> bool:
    modalities = set(metadata.supported_input_modalities)
    return (
        metadata.group == "image_generation"
        and _is_image_generation_model_id(metadata.model_id)
        and not metadata.supports_tool_calling
        and {INPUT_MODALITY_TEXT, INPUT_MODALITY_IMAGE}.issubset(modalities)
    )


def _is_supported_image_generation_binding(
    provider_id: str, binding: LlmProviderModelBinding
) -> bool:
    if binding.api_format == API_FORMAT_OPENAI_IMAGES_GENERATIONS:
        return provider_id != CODEX_PROVIDER_ID and _is_image_generation_model_id(binding.model_id)
    if provider_id == CODEX_PROVIDER_ID:
        return (
            binding.api_format == API_FORMAT_CODEX_RESPONSES
            and is_openai_responses_model_id(binding.model_id)
        )
    return (
        binding.api_format == API_FORMAT_OPENAI_RESPONSES
        and is_openai_responses_model_id(binding.model_id)
    )


def _is_supported_image_generation_resolved_model(
    resolved: ResolvedLlmProviderModel,
) -> bool:
    if resolved.api_format == API_FORMAT_OPENAI_IMAGES_GENERATIONS:
        return resolved.provider_id != CODEX_PROVIDER_ID and _is_image_generation_model_id(resolved.model_id)
    if resolved.provider_id == CODEX_PROVIDER_ID:
        return (
            resolved.api_format == API_FORMAT_CODEX_RESPONSES
            and is_openai_responses_model_id(resolved.model_id)
        )
    return (
        resolved.api_format == API_FORMAT_OPENAI_RESPONSES
        and is_openai_responses_model_id(resolved.model_id)
    )


def _replace_provider_models(
    provider: LlmProviderDefinition,
    models: tuple[LlmProviderModelBinding, ...],
) -> LlmProviderDefinition:
    return LlmProviderDefinition(
        provider_id=provider.provider_id,
        group=provider.group,
        api_base_url=provider.api_base_url,
        custom_headers=dict(provider.custom_headers),
        api_keys=provider.api_keys,
        retry=provider.retry,
        models=models,
    )
