"""通用 JSON Schema 字典校验适配层（面向 MCP input_schema 等无 Pydantic 类场景）。"""
from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

from jsonschema.validators import validator_for

from agent_runtime.infrastructure.json_validation.models import (
    JsonIssueKind,
    JsonValidationIssue,
    describe_python_type,
    format_value_preview,
)
from agent_runtime.infrastructure.json_validation.pydantic_diagnostics import format_loc_path

_JSON_SCHEMA_TYPE_LABELS: dict[str, str] = {
    "object": "对象",
    "array": "数组",
    "string": "字符串",
    "integer": "整数",
    "number": "数字",
    "boolean": "布尔值",
    "null": "null",
}

_REQUIRED_PROP_RE = re.compile(r"^'([^']+)' is a required property$")


def validate_against_json_schema(
    data: Any,
    schema: Mapping[str, Any],
) -> tuple[JsonValidationIssue, ...]:
    """基于 JSON Schema 字典校验已解析对象，返回统一格式的客观中文错误列表。"""
    schema_dict = dict(schema)
    validator_cls = validator_for(schema_dict)
    validator = validator_cls(schema_dict)

    issues: list[JsonValidationIssue] = []
    seen_keys: set[tuple[JsonIssueKind, str, str]] = set()

    def add_issue(issue: JsonValidationIssue) -> None:
        dedup_key = (issue.kind, issue.path, issue.detail)
        if dedup_key not in seen_keys:
            seen_keys.add(dedup_key)
            issues.append(issue)

    for err in validator.iter_errors(data):
        loc = tuple(err.absolute_path)
        parent_path = format_loc_path(loc)
        keyword = err.validator
        instance = err.instance
        validator_value = err.validator_value
        sub_schema = err.schema if isinstance(err.schema, Mapping) else {}

        if keyword == "additionalProperties" and isinstance(instance, Mapping):
            props = sub_schema.get("properties")
            allowed_keys = tuple(props.keys()) if isinstance(props, Mapping) else ()
            pattern_props = sub_schema.get("patternProperties")
            compiled_patterns = (
                [re.compile(pat) for pat in pattern_props.keys()]
                if isinstance(pattern_props, Mapping)
                else []
            )
            extra_keys = [
                key
                for key in instance.keys()
                if key not in allowed_keys and not any(p.search(str(key)) for p in compiled_patterns)
            ]
            for extra_key in extra_keys:
                field_path = format_loc_path((*loc, str(extra_key)))
                preview = format_value_preview(instance[extra_key], field_path=field_path)
                if allowed_keys:
                    detail = f"未定义该字段（当前传入 {preview}），当前层级允许的字段：{'、'.join(allowed_keys)}。"
                else:
                    detail = f"未定义该字段（当前传入 {preview}）。"
                add_issue(
                    JsonValidationIssue(
                        kind=JsonIssueKind.UNKNOWN_FIELD,
                        path=field_path,
                        detail=detail,
                        allowed_fields=allowed_keys,
                    )
                )
            continue

        if keyword == "required":
            missing_key = _extract_required_key(err.message, validator_value, instance)
            field_path = format_loc_path((*loc, missing_key)) if missing_key else parent_path
            props = sub_schema.get("properties")
            expected_type = ""
            if missing_key and isinstance(props, Mapping) and isinstance(props.get(missing_key), Mapping):
                expected_type = _describe_schema_type(props[missing_key])
            detail = f"必填字段未提供（期望类型：{expected_type}）。" if expected_type else "必填字段未提供。"
            add_issue(
                JsonValidationIssue(
                    kind=JsonIssueKind.MISSING_FIELD,
                    path=field_path,
                    detail=detail,
                )
            )
            continue

        if keyword == "type":
            expected_text = _format_schema_type_value(validator_value)
            actual_type = describe_python_type(instance)
            preview = format_value_preview(instance, field_path=parent_path)
            if not loc and validator_value == "object":
                add_issue(
                    JsonValidationIssue(
                        kind=JsonIssueKind.ROOT_TYPE_ERROR,
                        path="",
                        detail=f"顶层结构应为 JSON 对象，实际传入的是{actual_type}（{preview}）。",
                    )
                )
            else:
                add_issue(
                    JsonValidationIssue(
                        kind=JsonIssueKind.INVALID_TYPE,
                        path=parent_path,
                        detail=f"期望类型为{expected_text}，实际传入的是{actual_type}（{preview}）。",
                    )
                )
            continue

        if keyword == "enum" and isinstance(validator_value, list):
            allowed_vals = tuple(format_value_preview(v) for v in validator_value)
            preview = format_value_preview(instance, field_path=parent_path)
            add_issue(
                JsonValidationIssue(
                    kind=JsonIssueKind.INVALID_ENUM,
                    path=parent_path,
                    detail=f"当前值 {preview} 不在允许的可选值中（可选值：{'、'.join(allowed_vals)}）。",
                    allowed_values=allowed_vals,
                )
            )
            continue

        if keyword == "const":
            expected_val = format_value_preview(validator_value)
            preview = format_value_preview(instance, field_path=parent_path)
            add_issue(
                JsonValidationIssue(
                    kind=JsonIssueKind.INVALID_ENUM,
                    path=parent_path,
                    detail=f"当前值 {preview} 不合法，固定取值必须为 {expected_val}。",
                    allowed_values=(expected_val,),
                )
            )
            continue

        range_issue = _build_schema_range_issue(keyword, parent_path, instance, validator_value)
        if range_issue is not None:
            add_issue(range_issue)
            continue

        if keyword == "pattern":
            preview = format_value_preview(instance, field_path=parent_path)
            add_issue(
                JsonValidationIssue(
                    kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                    path=parent_path,
                    detail=f"字符串格式不符合规则（当前传入 {preview}，需匹配正则 {validator_value}）。",
                )
            )
            continue

        if keyword in ("anyOf", "oneOf") and isinstance(validator_value, list):
            union_types = _extract_simple_union_types(validator_value)
            preview = format_value_preview(instance, field_path=parent_path)
            if union_types:
                actual_type = describe_python_type(instance)
                add_issue(
                    JsonValidationIssue(
                        kind=JsonIssueKind.INVALID_TYPE,
                        path=parent_path,
                        detail=f"期望类型为{'或'.join(union_types)}，实际传入的是{actual_type}（{preview}）。",
                    )
                )
            else:
                add_issue(
                    JsonValidationIssue(
                        kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                        path=parent_path,
                        detail=f"当前值 {preview} 不满足该字段的多选一结构定义。",
                    )
                )
            continue

        preview = format_value_preview(instance, field_path=parent_path)
        add_issue(
            JsonValidationIssue(
                kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                path=parent_path,
                detail=f"不满足 Schema 规则（当前传入 {preview}）：{err.message}",
            )
        )

    return tuple(issues)


def _extract_required_key(message: str, required_list: Any, instance: Any) -> str:
    match = _REQUIRED_PROP_RE.match(message.strip())
    if match:
        return match.group(1)
    if isinstance(required_list, list) and isinstance(instance, Mapping):
        for key in required_list:
            if key not in instance:
                return str(key)
    return ""


def _format_schema_type_value(value: Any) -> str:
    if isinstance(value, str):
        return _JSON_SCHEMA_TYPE_LABELS.get(value, value)
    if isinstance(value, list):
        labels = [_JSON_SCHEMA_TYPE_LABELS.get(str(v), str(v)) for v in value]
        return "或".join(dict.fromkeys(labels))
    return str(value)


def _describe_schema_type(prop_schema: Mapping[str, Any]) -> str:
    if "enum" in prop_schema and isinstance(prop_schema["enum"], list):
        vals = [format_value_preview(v) for v in prop_schema["enum"]]
        return f"可选值（{'、'.join(vals)}）"
    if "type" in prop_schema:
        return _format_schema_type_value(prop_schema["type"])
    for key in ("anyOf", "oneOf"):
        if isinstance(prop_schema.get(key), list):
            union_types = _extract_simple_union_types(prop_schema[key])
            if union_types:
                return "或".join(union_types)
    return ""


def _extract_simple_union_types(variants: list[Any]) -> list[str]:
    labels: list[str] = []
    for item in variants:
        if not isinstance(item, Mapping):
            return []
        if "type" in item:
            label = _format_schema_type_value(item["type"])
            if label not in labels:
                labels.append(label)
        else:
            return []
    return labels


def _build_schema_range_issue(
    keyword: str,
    path: str,
    instance: Any,
    limit: Any,
) -> JsonValidationIssue | None:
    preview = format_value_preview(instance, field_path=path)
    if keyword == "minimum":
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过小，不能小于 {limit}（当前传入 {preview}）。",
        )
    if keyword == "exclusiveMinimum":
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过小，必须大于 {limit}（当前传入 {preview}）。",
        )
    if keyword == "maximum":
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过大，不能大于 {limit}（当前传入 {preview}）。",
        )
    if keyword == "exclusiveMaximum":
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过大，必须小于 {limit}（当前传入 {preview}）。",
        )
    if keyword == "minLength":
        if limit == 1:
            detail = f"字符串不能为空（当前传入 {preview}）。"
        else:
            actual_len = len(instance) if isinstance(instance, str) else "?"
            detail = f"字符串长度不足，至少需要 {limit} 个字符（当前长度为 {actual_len}）。"
        return JsonValidationIssue(kind=JsonIssueKind.OUT_OF_RANGE, path=path, detail=detail)
    if keyword == "maxLength":
        actual_len = len(instance) if isinstance(instance, str) else "?"
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"字符串长度超出上限，最多允许 {limit} 个字符（当前长度为 {actual_len}）。",
        )
    if keyword == "minItems":
        actual_len = len(instance) if isinstance(instance, list) else "?"
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数组元素数量不足，至少需要 {limit} 项（当前为 {actual_len} 项）。",
        )
    if keyword == "maxItems":
        actual_len = len(instance) if isinstance(instance, list) else "?"
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数组元素数量超出上限，最多允许 {limit} 项（当前为 {actual_len} 项）。",
        )
    if keyword == "minProperties":
        actual_len = len(instance) if isinstance(instance, Mapping) else "?"
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"对象字段数量不足，至少需要 {limit} 个字段（当前为 {actual_len} 个）。",
        )
    if keyword == "maxProperties":
        actual_len = len(instance) if isinstance(instance, Mapping) else "?"
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"对象字段数量超出上限，最多允许 {limit} 个字段（当前为 {actual_len} 个）。",
        )
    return None
