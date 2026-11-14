# -*- coding: utf-8 -*-
"""LLM 单次请求费用计算领域规则。"""
from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from agent_runtime.llm_api_protocol import API_FORMAT_GEMINI_GENERATE_CONTENT
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel

_ONE_MILLION = Decimal("1000000")
_COST_QUANTIZER = Decimal("0.0001")


def _to_non_negative_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))
    return 0


def _to_real_price(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    numeric = float(value)
    if numeric != numeric or abs(numeric) == float("inf") or numeric < 0:
        return None
    return numeric


def _to_decimal_price(value: float | None) -> Decimal:
    real_price = _to_real_price(value)
    if real_price is None:
        return Decimal("0")
    return Decimal(str(real_price))


def _round_cny(amount: Decimal) -> float:
    return float(amount.quantize(_COST_QUANTIZER, rounding=ROUND_HALF_UP))


def _extract_nested_int(usage: Mapping[str, Any], container_key: str, item_key: str) -> int:
    nested = usage.get(container_key)
    if isinstance(nested, Mapping):
        return _to_non_negative_int(nested.get(item_key))
    return 0


def calculate_llm_request_cost(
    resolved_model: ResolvedLlmProviderModel,
    token_usage: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """根据解析后的模型单价（元 / 百万 Tokens）与用量计算单次 LLM 请求费用。

    规则：
    1. 未配置任何价格（四项价格均为 None）或本次无有效 token_usage 时返回 None。
    2. 已启用价格时，未单独填写的分项单价按 0 处理。
    3. 各类别 token 扣除重复口径：
       - _extract_token_usage 已将所有协议的 input_tokens 统一为总输入 Token
         （包含 cache_creation_tokens 与 cached_tokens），因此未命中缓存的纯输入为
         max(0, input_tokens - cached_tokens - cache_creation_tokens)。
       - Gemini 协议下 output_tokens（candidatesTokenCount）不包含 reasoning_tokens
         （thoughtsTokenCount），其余协议的 output_tokens 已包含思考/推理 Token，
         因此 Gemini 计费输出需叠加 reasoning_tokens。
    4. 总计与四项分项费用均精确到小数点后 4 位（0.0001 元）四舍五入。
    """
    prices = (
        getattr(resolved_model, "input_price_per_million", None),
        getattr(resolved_model, "output_price_per_million", None),
        getattr(resolved_model, "cache_creation_price_per_million", None),
        getattr(resolved_model, "cache_read_price_per_million", None),
    )
    if not any(_to_real_price(price) is not None for price in prices):
        return None
    if not isinstance(token_usage, Mapping) or not token_usage:
        return None

    cached_tokens = _to_non_negative_int(token_usage.get("cached_tokens"))
    if cached_tokens == 0:
        cached_tokens = _extract_nested_int(token_usage, "input_tokens_details", "cached_tokens")

    cache_creation_tokens = _to_non_negative_int(token_usage.get("cache_creation_tokens"))
    input_tokens = _to_non_negative_int(token_usage.get("input_tokens"))
    output_tokens = _to_non_negative_int(token_usage.get("output_tokens"))

    reasoning_tokens = _to_non_negative_int(token_usage.get("reasoning_tokens"))
    if reasoning_tokens == 0:
        reasoning_tokens = _extract_nested_int(token_usage, "output_tokens_details", "reasoning_tokens")

    uncached_input_tokens = max(0, input_tokens - cached_tokens - cache_creation_tokens)
    if resolved_model.api_format == API_FORMAT_GEMINI_GENERATE_CONTENT:
        billable_output_tokens = output_tokens + reasoning_tokens
    else:
        billable_output_tokens = output_tokens

    raw_input = (Decimal(uncached_input_tokens) * _to_decimal_price(resolved_model.input_price_per_million)) / _ONE_MILLION
    raw_output = (Decimal(billable_output_tokens) * _to_decimal_price(resolved_model.output_price_per_million)) / _ONE_MILLION
    raw_cache_creation = (
        Decimal(cache_creation_tokens) * _to_decimal_price(resolved_model.cache_creation_price_per_million)
    ) / _ONE_MILLION
    raw_cache_read = (
        Decimal(cached_tokens) * _to_decimal_price(resolved_model.cache_read_price_per_million)
    ) / _ONE_MILLION
    raw_total = raw_input + raw_output + raw_cache_creation + raw_cache_read

    return {
        "currency": "CNY",
        "total": _round_cny(raw_total),
        "input": _round_cny(raw_input),
        "output": _round_cny(raw_output),
        "cache_creation": _round_cny(raw_cache_creation),
        "cache_read": _round_cny(raw_cache_read),
    }
