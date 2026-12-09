from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from agent_runtime.image_generation.service import ImageGenerationConfigurationError, ImageGenerationService


class ImageGenerationResponsesModelResponse(BaseModel):
    model_id: str
    context_window: int
    max_output_tokens: int
    group: str
    source: str
    compression_threshold: int | None = None
    supports_tool_calling: bool
    supports_structured_output: bool
    supported_input_modalities: list[str]


class ImageGenerationSettingsResponse(BaseModel):
    llm_policy_group_id: str | None = None
    llm_policy_group_status: str
    llm_policy_group_status_message: str | None = None
    updated_at: str | None = None


class ImageGenerationSettingsUpdateBody(BaseModel):
    llm_policy_group_id: str | None = None


class ImageGenerationTestResponse(BaseModel):
    success: bool
    policy_group_id: str | None = None
    provider_id: str | None = None
    binding_id: str | None = None
    model_id: str | None = None
    model_alias: str | None = None
    api_format: str | None = None
    latency_ms: int = 0
    resource_cleaned: bool = False
    error_type: str | None = None
    error_message: str | None = None


def create_image_generation_router(service: ImageGenerationService) -> APIRouter:
    router = APIRouter()

    @router.get("/responses-model-options", response_model=list[ImageGenerationResponsesModelResponse])
    def list_responses_model_options() -> list[ImageGenerationResponsesModelResponse]:
        return [
            ImageGenerationResponsesModelResponse(
                model_id=item.model_id,
                context_window=item.context_window,
                max_output_tokens=item.max_output_tokens,
                group=item.group,
                source=item.source,
                compression_threshold=item.compression_threshold,
                supports_tool_calling=item.supports_tool_calling,
                supports_structured_output=item.supports_structured_output,
                supported_input_modalities=list(item.supported_input_modalities),
            )
            for item in service.list_responses_model_metadata()
        ]

    @router.get("/settings", response_model=ImageGenerationSettingsResponse)
    def get_settings() -> ImageGenerationSettingsResponse:
        settings = service.get_settings()
        status, status_message = _policy_status(service, settings.llm_policy_group_id)
        return ImageGenerationSettingsResponse(
            llm_policy_group_id=settings.llm_policy_group_id,
            llm_policy_group_status=status,
            llm_policy_group_status_message=status_message,
            updated_at=settings.updated_at,
        )

    @router.put("/settings", response_model=ImageGenerationSettingsResponse)
    def update_settings(body: ImageGenerationSettingsUpdateBody) -> ImageGenerationSettingsResponse:
        try:
            service.save_settings(
                llm_policy_group_id=body.llm_policy_group_id,
            )
        except ImageGenerationConfigurationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return get_settings()

    @router.post("/test", response_model=ImageGenerationTestResponse)
    async def test_image_generation() -> ImageGenerationTestResponse:
        result = await service.test_configuration()
        return ImageGenerationTestResponse(**result)

    return router


def _policy_status(service: ImageGenerationService, policy_group_id: str | None) -> tuple[str, str | None]:
    if not policy_group_id:
        return "unset", "Image generation LLM policy is not configured."
    try:
        service.validate_policy(policy_group_id)
    except KeyError:
        return "missing", f"LLM execution policy does not exist: {policy_group_id}"
    except ImageGenerationConfigurationError as exc:
        return "invalid", str(exc)
    except ValueError as exc:
        return "invalid", str(exc)
    return "ok", None
