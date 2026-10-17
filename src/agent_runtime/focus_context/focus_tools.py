"""Visible lifecycle declarations; execution belongs to the business loop."""
from __future__ import annotations
from typing import Literal
from pydantic import Field
from agent_runtime.tool import tool
from agent_runtime.tool.tool_execution_models import BaseToolRequest, BaseToolResult

class FocusRequest(BaseToolRequest):
    title: str = Field(min_length=1, max_length=200, description='当前问题：待办清单中一项的大小，写成要回答的问句或要做成的结果。不要照抄用户的任务原话，也不要只写一个动作。')
    parent_id: str | None = Field(default=None, min_length=1, description='未结束的父问题 ID；平级问题不填。')

class ResolveRequest(BaseToolRequest):
    problem_id: str = Field(min_length=1, description='要结束的问题 ID。')
    outcome: Literal['solved', 'unsolvable', 'obsolete'] = Field(description='已解决、走不通或已不再需要。')

@tool(name='focus', description='声明你接下来一段时间专注解决的问题，返回问题 ID。问题的大小相当于待办清单中的一项：有明确的结论或成果，通常要连续多次工具调用才能完成。不要把整个任务目标当作一个问题；读文件、跑命令这类一次工具调用就能完成的动作，是问题内的步骤，不要单独 focus。只在当前问题变化时使用。必须单独调用，同一次回复不得调用其他工具。', group='focus_context', category='lifecycle')
def focus(request: FocusRequest) -> BaseToolResult:
    raise RuntimeError('focus must be handled by the business execution loop')

@tool(name='resolve', description='结束某个问题。solved=已解决，unsolvable=走不通，obsolete=已不再需要；暂时搁置不要结束。必须单独调用，同一次回复不得调用其他工具。', group='focus_context', category='lifecycle')
def resolve(request: ResolveRequest) -> BaseToolResult:
    raise RuntimeError('resolve must be handled by the business execution loop')
