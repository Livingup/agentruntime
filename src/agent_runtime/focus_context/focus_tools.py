"""Visible lifecycle declarations; execution belongs to the business loop."""

from __future__ import annotations

from typing import Any, Literal
from pydantic import ConfigDict, Field, field_validator

from agent_runtime.tool import tool
from agent_runtime.tool.tool_execution_models import BaseToolRequest, BaseToolResult


def _ensure_focus_required_in_schema(schema: dict[str, Any]) -> None:
    props = schema.get("properties")
    if not isinstance(props, dict):
        return
    req = list(schema.get("required") or [])
    for field_name in ("call_id", "title", "problem_id", "outcome", "conclusion"):
        if field_name in props:
            if field_name not in req:
                req.append(field_name)
            if isinstance(props[field_name], dict):
                props[field_name].pop("default", None)
    if req:
        schema["required"] = req


class FocusRequest(BaseToolRequest):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra=_ensure_focus_required_in_schema,
    )

    call_id: str = Field(
        default="c1",
        min_length=1,
        max_length=64,
        description="本次工具调用的唯一标识（如 c1、c2），在当前会话内不可与历史 call_id 重复。",
    )
    title: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="开启新问题时必填（problem_id 必须为 null）：待办清单中一项的大小，写成要回答的问句或要做成的结果。恢复已挂起问题时填 null。",
    )
    problem_id: str | None = Field(
        default=None,
        min_length=1,
        description="恢复已挂起的未完结问题时必填（title 必须为 null）：填写 shelved_problems 中已存在的 problem_id。开启新问题时填 null。",
    )

    @field_validator("title", "problem_id", mode="before")
    @classmethod
    def _normalize_null_strings(cls, v: Any) -> Any:
        if isinstance(v, str):
            stripped = v.strip()
            if stripped.lower() in ("null", "none", "undefined", ""):
                return None
            return stripped
        return v


class ResolveRequest(BaseToolRequest):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra=_ensure_focus_required_in_schema,
    )

    call_id: str = Field(
        default="c1",
        min_length=1,
        max_length=64,
        description="本次工具调用的唯一标识（如 c1、c2），在当前会话内不可与历史 call_id 重复。",
    )
    problem_id: str = Field(
        min_length=1,
        description="要闭合的当前聚焦问题 ID（必须等于 current_problem_id）。",
    )
    outcome: Literal["solved", "unsolvable", "obsolete", "shelved"] = Field(
        description="已解决、走不通、已不再需要、或暂未完成先阶段性挂起。",
    )
    conclusion: str = Field(
        default="本阶段结论已确认。",
        min_length=1,
        description="每种 outcome 都必须填写的结论反馈：核心结论、关键决定及理由。shelved 写明已完成进度、未完成事项及恢复后的下一步；unsolvable 写明已尝试路径与失败根因；obsolete 写明不再需要的依据。",
    )


@tool(
    name="focus",
    description=(
        "声明接下来专注的问题，开启新问题或恢复 shelved_problems 中的问题，返回当前 problem_id。"
        "恢复时在尾部开启新 segment_id；上次 resolve 结论、未归并写调用及段首 T1 消息留在原段。"
        "file_modify 可已被归并为文件净变化，不能跨段累积，新段重新建立缓存基线。\n\n"
        "【核心机制】\n"
        "- 系统维护唯一当前焦点（current_problem_id）和挂起未完结问题池（shelved_problems），不设父子问题级联。\n"
        "- 调用 focus 时，当前不能有正在进行的问题（current_problem_id 必须为 null）；若当前正在推进问题 A，中途需切去处理问题 B，必须先调用 resolve(problem_id=A, outcome=\"shelved\", ...) 将问题 A 的当前段闭合挂起，再调用 focus 开启或恢复问题 B，从而保证消息列表中每个 [focus .. resolve] 段严格连续不交错。\n"
        "- 开启新问题：传 title（problem_id 填 null）。\n"
        "- 恢复已挂起的未完结问题：传 shelved_problems 中已有的 problem_id（title 填 null），将该问题从挂起池移出并设为当前焦点，同时在返回值中回灌该问题上次挂起时的完整 conclusion。\n"
        "- focus 不会自动挂起或闭合旧问题；只要 current_problem_id 非空，无论新建还是恢复都必须拦截。\n"
        "- 必须单独调用，同一次回复不得调用其他工具。"
    ),
    group="focus_context",
    category="lifecycle",
)
def focus(request: FocusRequest) -> BaseToolResult:
    raise RuntimeError("focus must be handled by the business execution loop")


@tool(
    name="resolve",
    description=(
        "闭合当前聚焦问题段并记录结论。solved=已解决，unsolvable=走不通，obsolete=已不再需要，"
        "shelved=暂未完成先阶段性挂起，用于切换问题、异步等待期间处理其他工作或中途减负。\n\n"
        "【核心机制】\n"
        "- problem_id 必须等于 current_problem_id；每种 outcome 都必填 conclusion，不能因终结而省略反馈。\n"
        "- Runtime 立即闭合该段并更新状态：current_problem_id=null；shelved 进入挂起池，其他 outcome 记录终态。conclusion 保存在后端状态机与原 resolve 请求中，结果只返回轻量确认与挂起池索引（problem_id 与 title），待下次 focus 恢复该问题时再按需回灌。\n"
        "- resolve 不接收 read_summary，不同步删除读过程；冻结本段 file_modify 净 diff 与来源调用，有读记录则异步启动 context_read_extractor。主 Agent 不等待，可于下一轮 focus 继续。\n"
        "- 在下一合法请求边界统一回写：replace 删除读过程，并与可归并的成功 file_modify 调用及结果一起替换；skip 或无读时仅替换写记录。\n"
        "- 必须单独调用，同一次回复不得调用其他工具。"
    ),
    group="focus_context",
    category="lifecycle",
)
def resolve(request: ResolveRequest) -> BaseToolResult:
    raise RuntimeError("resolve must be handled by the business execution loop")
