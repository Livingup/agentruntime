"""Gemini (Google) 平台工具 Schema 生成器。

从 Pydantic 标准 JSON Schema 直接构建 parametersJsonSchema 工具声明字典，
不经过 google-genai 的 Schema 或 FunctionDeclaration 转换。
"""
from __future__ import annotations

from typing import Any

from agent_runtime.llm_api_protocol import API_FORMAT_GEMINI_GENERATE_CONTENT
from agent_runtime.tool.infrastructure._pydantic_model_builder import (
    build_pydantic_model,
)
from agent_runtime.tool.local_tool_definition import LocalToolDefinition


class GeminiSchemaGenerator:
    """Gemini (Google) 平台工具 Schema 生成器。

    实现 ToolSchemaGenerator 协议。
    保留标准 JSON Schema 的关键字和类型值，使用公开 REST 字段
    parametersJsonSchema 承载参数，不转换为 Protobuf Schema。
    """

    @property
    def platform(self) -> str:
        """API 协议格式标识。"""
        return API_FORMAT_GEMINI_GENERATE_CONTENT

    def generate(self, tool_def: LocalToolDefinition) -> dict[str, Any]:
        """生成 Gemini 格式的工具 Schema。

        从函数签名提取 Pydantic 模型，使用 model_json_schema() 生成
        标准 JSON Schema，保留既有引用内联和 const 到 enum 的转换，
        直接包装为 parametersJsonSchema。

        Args:
            tool_def: 本地工具定义实体。

        Returns:
            包含 name、description、parametersJsonSchema 的工具声明字典。
        """
        model = build_pydantic_model(tool_def.fn)
        json_schema = _inline_json_schema_refs(model.model_json_schema())
        return {
            "name": tool_def.tool_name,
            "description": tool_def.description,
            "parametersJsonSchema": json_schema,
        }


def _inline_json_schema_refs(schema: dict[str, Any]) -> dict[str, Any]:
    """沿用引用内联与 const→enum 兼容转换，不扩展为完整 JSON Schema 转换器。"""
    defs = schema.get("$defs") or {}

    def resolve(value: Any) -> Any:
        if isinstance(value, list):
            return [resolve(item) for item in value]
        if not isinstance(value, dict):
            return value
        ref = value.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            name = ref.removeprefix("#/$defs/")
            target = defs.get(name, {})
            merged = {**target, **{k: v for k, v in value.items() if k != "$ref"}}
            return resolve(merged)
        resolved_value = {
            key: resolve(item)
            for key, item in value.items()
            if key not in {"$defs"}
        }
        if "const" in resolved_value:
            const_value = resolved_value.pop("const")
            resolved_value.setdefault("enum", [const_value])
        return resolved_value

    resolved = resolve(schema)
    if not isinstance(resolved, dict):
        raise TypeError("工具 JSON Schema 解析结果必须是字典。")
    return resolved
