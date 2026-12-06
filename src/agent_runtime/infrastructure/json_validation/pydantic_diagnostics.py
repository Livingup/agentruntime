"""Pydantic v2 ValidationError 结构化拆解与面向人类诊断映射。"""
from __future__ import annotations

from collections.abc import Sequence
from enum import Enum
import types
import typing
from typing import Any, Literal, get_args, get_origin

from pydantic import BaseModel, ValidationError

from agent_runtime.infrastructure.json_validation.models import (
    JsonIssueKind,
    JsonValidationIssue,
    describe_python_type,
    format_value_preview,
)

_PYDANTIC_TYPE_ERROR_LABELS: dict[str, str] = {
    "string_type": "字符串",
    "int_type": "整数",
    "int_parsing": "整数",
    "int_parsing_size": "整数",
    "int_from_float": "整数",
    "float_type": "数字",
    "float_parsing": "数字",
    "bool_type": "布尔值",
    "bool_parsing": "布尔值",
    "dict_type": "对象",
    "mapping_type": "对象",
    "model_type": "对象",
    "model_attributes_type": "对象",
    "list_type": "数组",
    "tuple_type": "数组",
    "set_type": "数组",
    "frozenset_type": "数组",
    "iterable_type": "数组",
    "none_required": "null",
    "bytes_type": "字节串",
    "date_type": "日期",
    "date_parsing": "日期",
    "datetime_type": "日期时间",
    "datetime_parsing": "日期时间",
    "time_type": "时间",
    "time_parsing": "时间",
    "url_type": "URL 字符串",
    "url_parsing": "合法 URL",
    "uuid_type": "UUID 字符串",
    "uuid_parsing": "合法 UUID",
    "json_type": "JSON 字符串",
    "json_invalid": "合法 JSON 字符串",
}

_UNION_BRANCH_PRIMITIVE_TAGS = frozenset(
    {
        "str",
        "int",
        "float",
        "bool",
        "none",
        "dict",
        "list",
        "tuple",
        "set",
        "bytes",
        "any",
        "typed-dict",
        "literal",
    }
)


def extract_pydantic_issues(
    exc: ValidationError,
    model: type[BaseModel] | None = None,
) -> tuple[JsonValidationIssue, ...]:
    """将 Pydantic v2 ValidationError 转换为去噪后的客观中文错误列表。"""
    raw_errors = exc.errors(include_url=False)
    issues: list[JsonValidationIssue] = []

    # 收集同一路径上的多个 Union 类型分支错误以便合并为单条清晰说明
    pending_type_groups: dict[str, dict[str, Any]] = {}
    type_group_order: list[str] = []

    for err in raw_errors:
        err_type = str(err.get("type") or "")
        raw_loc = tuple(err.get("loc") or ())
        input_value = err.get("input")
        ctx = err.get("ctx") or {}
        raw_msg = str(err.get("msg") or "")

        clean_loc, container_model, field_annotation = _resolve_loc_metadata(model, raw_loc)
        path = format_loc_path(clean_loc)

        # 根节点类型错误（例如应传 dict 却传了 list/str）
        if not clean_loc and err_type in ("model_type", "dict_type", "model_attributes_type"):
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.ROOT_TYPE_ERROR,
                    path="",
                    detail=f"顶层结构应为 JSON 对象，实际传入的是{describe_python_type(input_value)}（{format_value_preview(input_value)}）。",
                    allowed_fields=_model_field_names(model),
                )
            )
            continue

        if err_type == "extra_forbidden":
            allowed = _model_field_names(container_model)
            preview = format_value_preview(input_value, field_path=path)
            if allowed:
                detail = f"未定义该字段（当前传入 {preview}），当前层级允许的字段：{'、'.join(allowed)}。"
            else:
                detail = f"未定义该字段（当前传入 {preview}）。"
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.UNKNOWN_FIELD,
                    path=path,
                    detail=detail,
                    allowed_fields=allowed,
                )
            )
            continue

        if err_type == "missing":
            expected_desc = _describe_annotation(field_annotation)
            if expected_desc:
                detail = f"必填字段未提供（期望类型：{expected_desc}）。"
            else:
                detail = "必填字段未提供。"
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.MISSING_FIELD,
                    path=path,
                    detail=detail,
                )
            )
            continue

        if err_type in ("literal_error", "enum"):
            allowed_vals = _extract_allowed_enum_values(field_annotation, ctx)
            preview = format_value_preview(input_value, field_path=path)
            if allowed_vals:
                detail = f"当前值 {preview} 不在允许的可选值中（可选值：{'、'.join(allowed_vals)}）。"
            else:
                detail = f"当前值 {preview} 不在允许的可选值中。"
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.INVALID_ENUM,
                    path=path,
                    detail=detail,
                    allowed_values=allowed_vals,
                )
            )
            continue

        if err_type in _PYDANTIC_TYPE_ERROR_LABELS:
            expected_label = _PYDANTIC_TYPE_ERROR_LABELS[err_type]
            # 若字段声明是明确的 Union（如 int | None），把声明期望也纳入归并，避免仅看到单支
            if path not in pending_type_groups:
                pending_type_groups[path] = {
                    "expected": [],
                    "input": input_value,
                    "annotation": field_annotation,
                }
                type_group_order.append(path)
            group = pending_type_groups[path]
            if expected_label not in group["expected"]:
                group["expected"].append(expected_label)
            continue

        range_issue = _build_range_issue(err_type, path, input_value, ctx)
        if range_issue is not None:
            issues.append(range_issue)
            continue

        if err_type == "string_pattern_mismatch":
            pattern = ctx.get("pattern")
            preview = format_value_preview(input_value, field_path=path)
            if pattern:
                detail = f"字符串格式不符合规则（当前传入 {preview}，需匹配正则 {pattern}）。"
            else:
                detail = f"字符串格式不符合规则（当前传入 {preview}）。"
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                    path=path,
                    detail=detail,
                )
            )
            continue

        if err_type in ("value_error", "assertion_error"):
            cleaned = _strip_pydantic_error_prefix(raw_msg)
            issues.append(
                JsonValidationIssue(
                    kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                    path=path,
                    detail=cleaned or "不满足参数校验规则。",
                )
            )
            continue

        # 兜底：避免泄露 Pydantic 英文内部码或类细节
        cleaned_msg = _strip_pydantic_error_prefix(raw_msg)
        preview = format_value_preview(input_value, field_path=path)
        detail = f"参数校验不通过（当前传入 {preview}）：{cleaned_msg}" if cleaned_msg else f"参数校验不通过（当前传入 {preview}）。"
        issues.append(
            JsonValidationIssue(
                kind=JsonIssueKind.CONSTRAINT_VIOLATION,
                path=path,
                detail=detail,
            )
        )

    # 输出归并后的类型错误
    for path in type_group_order:
        group = pending_type_groups[path]
        expected_labels: list[str] = list(group["expected"])
        # 对 Optional[T] / T | None，若 Pydantic 仅报了主类型错（如 int_parsing），补齐 annotation 中的可读联合类型
        annotation_desc = _describe_annotation(group["annotation"])
        if len(expected_labels) == 1 and annotation_desc and "或" in annotation_desc:
            expected_text = annotation_desc
        else:
            expected_text = "或".join(expected_labels)
        input_value = group["input"]
        actual_type = describe_python_type(input_value)
        preview = format_value_preview(input_value, field_path=path)
        issues.append(
            JsonValidationIssue(
                kind=JsonIssueKind.INVALID_TYPE,
                path=path,
                detail=f"期望类型为{expected_text}，实际传入的是{actual_type}（{preview}）。",
            )
        )

    return tuple(issues)


def format_loc_path(loc: Sequence[str | int]) -> str:
    """将路径元组格式化为人类可读的 JSON 路径（如 files[0].ranges[1].start_line）。"""
    parts: list[str] = []
    for segment in loc:
        if isinstance(segment, int):
            if parts:
                parts[-1] = f"{parts[-1]}[{segment}]"
            else:
                parts.append(f"[{segment}]")
        else:
            parts.append(str(segment))
    return ".".join(parts)


def _model_field_names(model: type[BaseModel] | None) -> tuple[str, ...]:
    if model is None or not (isinstance(model, type) and issubclass(model, BaseModel)):
        return ()
    return tuple(model.model_fields.keys())


def _resolve_loc_metadata(
    root_model: type[BaseModel] | None,
    raw_loc: tuple[Any, ...],
) -> tuple[tuple[str | int, ...], type[BaseModel] | None, Any]:
    """沿 Pydantic loc 向下解析：剔除内部 Union 分支标签，并找回目标容器模型与字段类型注解。"""
    if not raw_loc:
        return (), root_model, root_model

    clean_segments: list[str | int] = []
    current_type: Any = root_model
    container_model: type[BaseModel] | None = root_model if _is_model_cls(root_model) else None

    for seg in raw_loc:
        unwrapped = _unwrap_annotated(current_type)

        if isinstance(seg, int):
            clean_segments.append(seg)
            elem_type = _extract_sequence_element_type(unwrapped)
            current_type = elem_type
            elem_model = _extract_single_model(elem_type)
            if elem_model is not None:
                container_model = elem_model
            continue

        seg_str = str(seg)

        # 检查 seg 是否是 Pydantic 为 Union 分支生成的内部标签（如 "int"、"str"、"SubModel"、"function-after[...]"）
        if _is_internal_union_tag(seg_str, unwrapped):
            matched_sub = _match_union_member_by_tag(seg_str, unwrapped)
            if matched_sub is not None:
                current_type = matched_sub
                if _is_model_cls(matched_sub):
                    container_model = matched_sub
            continue

        clean_segments.append(seg_str)
        target_model = _extract_single_model(unwrapped)
        if target_model is not None:
            container_model = target_model
            field_info = target_model.model_fields.get(seg_str)
            current_type = field_info.annotation if field_info is not None else None
        else:
            current_type = None

    return tuple(clean_segments), container_model, current_type


def _is_model_cls(tp: Any) -> bool:
    return isinstance(tp, type) and issubclass(tp, BaseModel)


def _unwrap_annotated(tp: Any) -> Any:
    while get_origin(tp) is typing.Annotated:
        args = get_args(tp)
        if not args:
            break
        tp = args[0]
    return tp


def _is_union_type(tp: Any) -> bool:
    origin = get_origin(tp)
    return origin is typing.Union or origin is types.UnionType


def _extract_single_model(tp: Any) -> type[BaseModel] | None:
    tp = _unwrap_annotated(tp)
    if _is_model_cls(tp):
        return tp
    if _is_union_type(tp):
        models = [
            _unwrap_annotated(arg)
            for arg in get_args(tp)
            if arg is not type(None) and _is_model_cls(_unwrap_annotated(arg))
        ]
        if len(models) == 1:
            return models[0]
    return None


def _extract_sequence_element_type(tp: Any) -> Any:
    tp = _unwrap_annotated(tp)
    if _is_union_type(tp):
        non_none = [arg for arg in get_args(tp) if arg is not type(None)]
        if len(non_none) == 1:
            tp = _unwrap_annotated(non_none[0])
    origin = get_origin(tp)
    if origin in (list, tuple, set, frozenset, Sequence):
        args = get_args(tp)
        if args:
            return args[0]
    return None


def _is_internal_union_tag(seg: str, current_type: Any) -> bool:
    if seg.startswith(("function-after[", "function-before[", "function-wrap[", "function-plain[", "constrained-")):
        return True
    if not _is_union_type(current_type):
        return False
    # 若 Union 中某个模型真的有同名字段，则不是内部标签
    for arg in get_args(current_type):
        unwrapped = _unwrap_annotated(arg)
        if _is_model_cls(unwrapped) and seg in unwrapped.model_fields:
            return False
    lowered = seg.lower()
    if lowered in _UNION_BRANCH_PRIMITIVE_TAGS or lowered.startswith(("list[", "dict[", "tuple[", "literal[")):
        return True
    for arg in get_args(current_type):
        unwrapped = _unwrap_annotated(arg)
        if isinstance(unwrapped, type) and unwrapped.__name__ == seg:
            return True
    return False


def _match_union_member_by_tag(seg: str, current_type: Any) -> Any:
    if not _is_union_type(current_type):
        return None
    for arg in get_args(current_type):
        unwrapped = _unwrap_annotated(arg)
        if isinstance(unwrapped, type) and unwrapped.__name__ == seg:
            return unwrapped
    return None


def _describe_annotation(annotation: Any) -> str:
    if annotation is None:
        return ""
    tp = _unwrap_annotated(annotation)
    if tp is Any:
        return ""
    if tp is type(None):
        return "null"
    if tp is bool:
        return "布尔值"
    if tp is int:
        return "整数"
    if tp is float:
        return "数字"
    if tp is str:
        return "字符串"
    if _is_model_cls(tp):
        return "对象"
    if isinstance(tp, type) and issubclass(tp, Enum):
        vals = [format_value_preview(item.value) for item in tp]
        return f"枚举（{'、'.join(vals)}）"

    origin = get_origin(tp)
    if origin is Literal:
        vals = [format_value_preview(v) for v in get_args(tp)]
        return f"可选值（{'、'.join(vals)}）"
    if origin in (list, tuple, set, frozenset, Sequence):
        return "数组"
    if origin is dict:
        return "对象"
    if _is_union_type(tp):
        parts: list[str] = []
        for arg in get_args(tp):
            desc = _describe_annotation(arg)
            if desc and desc not in parts:
                parts.append(desc)
        return "或".join(parts)
    return ""


def _extract_allowed_enum_values(annotation: Any, ctx: dict[str, Any]) -> tuple[str, ...]:
    tp = _unwrap_annotated(annotation)
    if _is_union_type(tp):
        collected: list[str] = []
        for arg in get_args(tp):
            if arg is type(None):
                collected.append("null")
            else:
                collected.extend(_extract_allowed_enum_values(arg, {}))
        if collected:
            return tuple(dict.fromkeys(collected))
    if get_origin(tp) is Literal:
        return tuple(format_value_preview(v) for v in get_args(tp))
    if isinstance(tp, type) and issubclass(tp, Enum):
        return tuple(format_value_preview(item.value) for item in tp)
    expected = ctx.get("expected")
    if isinstance(expected, str) and expected.strip():
        cleaned = expected.replace(" or ", ", ")
        tokens = [tok.strip().strip("'\"") for tok in cleaned.split(",") if tok.strip()]
        if tokens:
            return tuple(f'"{tok}"' for tok in tokens)
    return ()


def _build_range_issue(
    err_type: str,
    path: str,
    input_value: Any,
    ctx: dict[str, Any],
) -> JsonValidationIssue | None:
    preview = format_value_preview(input_value, field_path=path)
    if err_type == "string_too_short":
        min_len = ctx.get("min_length")
        if min_len == 1:
            detail = f"字符串不能为空（当前传入 {preview}）。"
        elif min_len is not None:
            actual_len = len(input_value) if isinstance(input_value, str) else "?"
            detail = f"字符串长度不足，至少需要 {min_len} 个字符（当前长度为 {actual_len}）。"
        else:
            detail = f"字符串长度不足（当前传入 {preview}）。"
        return JsonValidationIssue(kind=JsonIssueKind.OUT_OF_RANGE, path=path, detail=detail)

    if err_type == "string_too_long":
        max_len = ctx.get("max_length")
        actual_len = len(input_value) if isinstance(input_value, str) else "?"
        detail = (
            f"字符串长度超出上限，最多允许 {max_len} 个字符（当前长度为 {actual_len}）。"
            if max_len is not None
            else f"字符串长度超出上限（当前传入 {preview}）。"
        )
        return JsonValidationIssue(kind=JsonIssueKind.OUT_OF_RANGE, path=path, detail=detail)

    if err_type == "too_short":
        min_len = ctx.get("min_length")
        actual_len = len(input_value) if hasattr(input_value, "__len__") else "?"
        detail = (
            f"元素数量不足，至少需要 {min_len} 项（当前为 {actual_len} 项）。"
            if min_len is not None
            else f"元素数量不足（当前传入 {preview}）。"
        )
        return JsonValidationIssue(kind=JsonIssueKind.OUT_OF_RANGE, path=path, detail=detail)

    if err_type == "too_long":
        max_len = ctx.get("max_length")
        actual_len = len(input_value) if hasattr(input_value, "__len__") else "?"
        detail = (
            f"元素数量超出上限，最多允许 {max_len} 项（当前为 {actual_len} 项）。"
            if max_len is not None
            else f"元素数量超出上限（当前传入 {preview}）。"
        )
        return JsonValidationIssue(kind=JsonIssueKind.OUT_OF_RANGE, path=path, detail=detail)

    if err_type == "greater_than_equal":
        ge = ctx.get("ge")
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过小，不能小于 {ge}（当前传入 {preview}）。",
        )
    if err_type == "greater_than":
        gt = ctx.get("gt")
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过小，必须大于 {gt}（当前传入 {preview}）。",
        )
    if err_type == "less_than_equal":
        le = ctx.get("le")
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过大，不能大于 {le}（当前传入 {preview}）。",
        )
    if err_type == "less_than":
        lt = ctx.get("lt")
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值过大，必须小于 {lt}（当前传入 {preview}）。",
        )
    if err_type == "multiple_of":
        multiple = ctx.get("multiple_of")
        return JsonValidationIssue(
            kind=JsonIssueKind.OUT_OF_RANGE,
            path=path,
            detail=f"数值必须为 {multiple} 的整数倍（当前传入 {preview}）。",
        )
    return None


def _strip_pydantic_error_prefix(msg: str) -> str:
    text = msg.strip()
    for prefix in ("Value error, ", "Assertion failed, "):
        if text.startswith(prefix):
            return text[len(prefix) :].strip()
    return text
