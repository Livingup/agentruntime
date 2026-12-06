"""通用 JSON 参数校验统一入口。"""
from __future__ import annotations

from collections.abc import Mapping
import json
from typing import Any, TypeVar, overload

from pydantic import BaseModel, ValidationError

from agent_runtime.infrastructure.json_validation.human_formatter import (
    render_human_validation_message,
    sort_issues,
)
from agent_runtime.infrastructure.json_validation.models import (
    JsonIssueKind,
    JsonValidationIssue,
    JsonValidationResult,
    describe_python_type,
    format_value_preview,
)
from agent_runtime.infrastructure.json_validation.pydantic_diagnostics import (
    extract_pydantic_issues,
)
from agent_runtime.infrastructure.json_validation.schema_diagnostics import (
    validate_against_json_schema,
)
from agent_runtime.infrastructure.json_validation.syntax_diagnostics import (
    diagnose_json_syntax,
    reject_nonfinite_constant,
)

TModel = TypeVar("TModel", bound=BaseModel)


@overload
def validate_json_text(
    raw_text: str,
    *,
    subject: str,
    model: type[TModel],
    json_schema: None = None,
    require_object: bool = True,
    reject_nonfinite: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[TModel]: ...


@overload
def validate_json_text(
    raw_text: str,
    *,
    subject: str,
    model: None = None,
    json_schema: Mapping[str, Any] | None = None,
    require_object: bool = True,
    reject_nonfinite: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[Any]: ...


def validate_json_text(
    raw_text: str,
    *,
    subject: str,
    model: type[BaseModel] | None = None,
    json_schema: Mapping[str, Any] | None = None,
    require_object: bool = True,
    reject_nonfinite: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[Any]:
    """校验原始 JSON 文本（语法层 → 顶层容器层 → 可选 Pydantic / JSON Schema 结构层）。"""
    if not isinstance(raw_text, str):
        issue = JsonValidationIssue(
            kind=JsonIssueKind.ROOT_TYPE_ERROR,
            path="",
            detail=f"输入应为 JSON 字符串，实际传入的是{describe_python_type(raw_text)}（{format_value_preview(raw_text)}）。",
        )
        return _failed_result((issue,), subject=subject, max_issues=max_issues)

    if not raw_text.strip():
        issue = diagnose_json_syntax(raw_text, reject_nonfinite=reject_nonfinite)
        return _failed_result((issue,), subject=subject, max_issues=max_issues)

    parse_constant = reject_nonfinite_constant if reject_nonfinite else None
    try:
        parsed = json.loads(raw_text, parse_constant=parse_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        issue = diagnose_json_syntax(raw_text, exc, reject_nonfinite=reject_nonfinite)
        return _failed_result((issue,), subject=subject, max_issues=max_issues)

    return validate_json_object(
        parsed,
        subject=subject,
        model=model,
        json_schema=json_schema,
        require_object=require_object,
        max_issues=max_issues,
    )


@overload
def validate_json_object(
    data: Any,
    *,
    subject: str,
    model: type[TModel],
    json_schema: None = None,
    require_object: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[TModel]: ...


@overload
def validate_json_object(
    data: Any,
    *,
    subject: str,
    model: None = None,
    json_schema: Mapping[str, Any] | None = None,
    require_object: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[Any]: ...


def validate_json_object(
    data: Any,
    *,
    subject: str,
    model: type[BaseModel] | None = None,
    json_schema: Mapping[str, Any] | None = None,
    require_object: bool = True,
    max_issues: int = 8,
) -> JsonValidationResult[Any]:
    """校验已解析的 JSON 对象（顶层容器层 → 可选 Pydantic / JSON Schema 结构层）。"""
    if model is not None and json_schema is not None:
        raise ValueError("model 与 json_schema 不能同时指定。")

    if require_object and not isinstance(data, dict):
        allowed_fields = tuple(model.model_fields.keys()) if model is not None else ()
        if not allowed_fields and isinstance(json_schema, Mapping):
            props = json_schema.get("properties")
            if isinstance(props, Mapping):
                allowed_fields = tuple(props.keys())
        issue = JsonValidationIssue(
            kind=JsonIssueKind.ROOT_TYPE_ERROR,
            path="",
            detail=f"顶层结构应为 JSON 对象，实际传入的是{describe_python_type(data)}（{format_value_preview(data)}）。",
            allowed_fields=allowed_fields,
        )
        return _failed_result((issue,), subject=subject, max_issues=max_issues)

    if model is not None:
        try:
            validated = model.model_validate(data)
        except ValidationError as exc:
            return format_pydantic_validation_error(
                exc,
                subject=subject,
                model=model,
                max_issues=max_issues,
            )
        return JsonValidationResult(ok=True, value=validated, issues=(), summary="", message="")

    if json_schema is not None:
        issues = validate_against_json_schema(data, json_schema)
        if issues:
            return _failed_result(issues, subject=subject, max_issues=max_issues)

    return JsonValidationResult(ok=True, value=data, issues=(), summary="", message="")


def format_pydantic_validation_error(
    exc: ValidationError,
    *,
    subject: str,
    model: type[BaseModel] | None = None,
    max_issues: int = 8,
) -> JsonValidationResult[None]:
    """将已捕获的 Pydantic ValidationError 渲染为统一的人类可读校验结果。"""
    issues = extract_pydantic_issues(exc, model=model)
    return _failed_result(issues, subject=subject, max_issues=max_issues)


def _failed_result(
    issues: tuple[JsonValidationIssue, ...],
    *,
    subject: str,
    max_issues: int,
) -> JsonValidationResult[None]:
    ordered = sort_issues(issues)
    summary, message = render_human_validation_message(
        ordered,
        subject=subject,
        max_issues=max_issues,
    )
    return JsonValidationResult(
        ok=False,
        value=None,
        issues=ordered,
        summary=summary,
        message=message,
    )
