"""工具 Schema 缓存管理。

按 (tool_name, platform) 维度缓存已生成的 JSON Schema，
同一工具同一平台只生成一次。
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from threading import Lock
from typing import Any, get_type_hints

from agent_runtime.tool.infrastructure.llm_tool_schema_sanitizer import (
    sanitize_llm_tool_schema,
)
from agent_runtime.tool.local_tool_definition import LocalToolDefinition
from agent_runtime.tool.tool_schema_generator import ToolSchemaGenerator

logger = logging.getLogger(__name__)


def _default_token(value):
    if isinstance(value, (list, tuple)):
        return type(value), tuple(map(_default_token, value))
    if isinstance(value, dict):
        return dict, tuple((key, _default_token(val)) for key, val in value.items())
    if isinstance(value, (set, frozenset)):
        return type(value), frozenset(map(_default_token, value))
    return value


def _signature_inputs(fn):
    return (getattr(fn, '__code__', None), getattr(fn, '__signature__', None),
            _default_token(getattr(fn, '__defaults__', None)), _default_token(getattr(fn, '__kwdefaults__', None)),
            tuple((getattr(fn, '__annotations__', None) or {}).items()))


def _model_inputs(fn):
    namespace = getattr(fn, '__globals__', {})
    raw_hints = getattr(fn, '__annotations__', {})
    result = []
    for name, model in get_type_hints(fn).items():
        if not isinstance(model, type) or not hasattr(model, 'model_json_schema'):
            continue
        ref = raw_hints.get(name)
        ref = ref.strip('\"\'') if isinstance(ref, str) else None
        result.append((model, getattr(model, '__pydantic_core_schema__', None),
                       ref if ref and namespace.get(ref) is model else None))
    return tuple(result)


@dataclass(frozen=True, slots=True)
class _SchemaEntry:
    definition: LocalToolDefinition
    signature_inputs: tuple
    models: tuple
    payload: str

    def matches(self, definition):
        if self.definition is not definition or self.signature_inputs != _signature_inputs(definition.fn):
            return False
        namespace = getattr(definition.fn, '__globals__', {})
        return all(getattr(model, '__pydantic_core_schema__', None) is revision
                   and (not global_name or namespace.get(global_name) is model)
                   for model, revision, global_name in self.models)


class ToolSchemaCache:
    """工具 Schema 缓存管理器。

    管理各平台 ToolSchemaGenerator 的注册，
    按 (tool_name, platform) 维度缓存 JSON Schema。
    """

    def __init__(self) -> None:
        # 平台标识 → Schema 生成器。
        self._generators: dict[str, ToolSchemaGenerator] = {}
        # (tool_name, platform) → 已生成的 JSON Schema。
        self._cache: dict[tuple[str, str], _SchemaEntry] = {}
        self._revision = 0
        self._guard = Lock()

    def register_generator(self, generator: ToolSchemaGenerator) -> None:
        """注册一个平台的 Schema 生成器。

        同一平台重复注册会覆盖旧的生成器。
        """
        with self._guard:
            self._generators[generator.platform] = generator
            self._revision += 1
            self._cache.clear()
        logger.info("注册 Schema 生成器: %s", generator.platform)

    def get_schema(
        self,
        tool_def: LocalToolDefinition,
        platform: str,
    ) -> dict[str, Any]:
        """获取指定工具在指定平台的 JSON Schema。

        首次调用时自动生成并缓存，后续直接返回缓存。

        Args:
            tool_def: 工具定义实体。
            platform: SDK 平台标识（如 "openai"、"anthropic"、"gemini"、"zhipu"）。

        Returns:
            该平台格式的 JSON Schema 字典。

        Raises:
            KeyError: 指定平台的生成器未注册。
        """
        cache_key = (tool_def.tool_name, platform)
        while True:
            with self._guard:
                entry = self._cache.get(cache_key)
                generator = self._generators.get(platform)
                revision = self._revision
            if entry is not None and entry.matches(tool_def):
                break
            if generator is None:
                raise KeyError(f"未注册平台 Schema 生成器: {platform}")
            inputs, models = _signature_inputs(tool_def.fn), _model_inputs(tool_def.fn)
            schema = sanitize_llm_tool_schema(generator.generate(tool_def))
            entry = _SchemaEntry(tool_def, inputs, models,
                                 json.dumps(schema, ensure_ascii=False, separators=(',', ':')))
            if not entry.matches(tool_def):
                continue
            with self._guard:
                if self._revision != revision:
                    continue
                self._cache[cache_key] = entry
            break
        # Each public dictionary (including properties/required/default) is caller-owned.
        return json.loads(entry.payload)

    def get_all_schemas(
        self,
        tool_def: LocalToolDefinition,
    ) -> dict[str, dict[str, Any]]:
        """获取指定工具在所有已注册平台的 JSON Schema。

        Args:
            tool_def: 工具定义实体。

        Returns:
            平台标识 → JSON Schema 字典的映射。
        """
        return {
            platform: self.get_schema(tool_def, platform)
            for platform in self.registered_platforms
        }

    @property
    def registered_platforms(self) -> list[str]:
        """已注册的平台标识列表。"""
        with self._guard:
            return list(self._generators)

    def invalidate(self, tool_name: str) -> None:
        """清除指定工具的所有平台缓存。"""
        with self._guard:
            self._revision += 1
            for key in [k for k in self._cache if k[0] == tool_name]:
                del self._cache[key]

    def clear(self) -> None:
        """清空所有缓存（仅用于测试）。"""
        with self._guard:
            self._revision += 1
            self._cache.clear()
