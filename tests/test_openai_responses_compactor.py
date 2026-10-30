from agent_runtime.conversation_message.message.models import AssistantMessage, UserMessage, ToolMessage, TextPart, replace_message
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output
from types import SimpleNamespace
from agent_runtime.conversation_message.message.json_value import thaw_json
import pytest
from unittest.mock import AsyncMock, MagicMock

from agent_runtime.agent.openai_responses_compactor import (
    split_messages_for_openai_responses_compaction,
    execute_openai_responses_compaction,
)
from agent_runtime.conversation_message.message.models import (
    ROLE_ASSISTANT,
    ROLE_USER,
    ROLE_TOOL,
    PROVIDER_OPENAI,
    Conversation,
    TextPart,
    ToolUsePart,
    ToolResultPart,
    Message,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
    LlmApiKey,
)


def test_split_messages_normal():
    # 构造历史：user -> assistant -> tool -> user -> assistant
    m1 = UserMessage(content=[TextPart(text='hello 1')])
    m2 = AssistantMessage(content=[TextPart(text='answer 1')], source_provider='openai_responses')
    m3 = ToolMessage(results=[ToolResultPart(tool_use_id='c1', is_error=False, output=(TextPart('res1'),))])
    m4 = UserMessage(content=[TextPart(text='hello 2')])
    m5 = AssistantMessage(content=[TextPart(text='answer 2')], source_provider='openai_responses')

    to_compress, preserved = split_messages_for_openai_responses_compaction(
        [m1, m2, m3, m4, m5], max_preserved_tokens=100_000
    )
    # 首条 preserved 必须是 assistant (即 m2)
    assert len(preserved) >= 1
    assert preserved[0].TYPE == ROLE_ASSISTANT


def test_split_messages_limits_to_10_llm_requests():
    # 构造包含 15 轮问答的消息列表（15 个 assistant 消息），每轮 10 tokens，总量远低于 30k
    msgs = []
    for i in range(1, 16):
        msgs.append(UserMessage(message_id=f"u_{i}", content=[TextPart(text=f"question {i}")]))
        msgs.append(AssistantMessage(message_id=f"a_{i}", content=[TextPart(text=f"answer {i}")], source_provider="openai_responses"))

    to_compress, preserved = split_messages_for_openai_responses_compaction(msgs)

    # 1. preserved 切片中的 assistant 数量必须严格等于 10
    preserved_assistants = [m for m in preserved if m.TYPE == ROLE_ASSISTANT]
    assert len(preserved_assistants) == 10
    # 2. 保留的必须是尾部的 10 次 LLM 请求（即 a_6 到 a_15）
    assert [m.message_id for m in preserved_assistants] == [f"a_{i}" for i in range(6, 16)]
    # 3. preserved 首条消息必须是 assistant (即 a_6)
    assert preserved[0].TYPE == ROLE_ASSISTANT
    assert preserved[0].message_id == "a_6"
    # 4. to_compress 包含前 5 轮问答
    to_compress_assistants = [m for m in to_compress if m.TYPE == ROLE_ASSISTANT]
    assert len(to_compress_assistants) == 5
    assert [m.message_id for m in to_compress_assistants] == [f"a_{i}" for i in range(1, 6)]


def test_split_messages_last_assistant_exceeds_threshold():
    # 最后一条 assistant 连带其内容极其庞大，超过 max_preserved_tokens (30k)
    huge_text = "word " * 40_000  # 约 40k tokens，超过 30k 阈值
    m1 = UserMessage(content=[TextPart(text='hello')])
    m2 = AssistantMessage(content=[TextPart(text=huge_text)], source_provider='openai_responses')

    to_compress, preserved = split_messages_for_openai_responses_compaction(
        [m1, m2], max_preserved_tokens=30_000
    )
    # 应直接全量送去压缩，preserved 为空
    assert preserved == []
    assert len(to_compress) == 2


@pytest.mark.asyncio
async def test_execute_compaction_via_unified_llm_request_service():
    m1 = UserMessage(content=[TextPart(text='old request')])
    m2 = AssistantMessage(content=[TextPart(text='recent reply')], source_provider='openai_responses')
    conv = Conversation(id='conv-test-123', messages=[m1, m2], general_system_prompt_template_id='runtime.general')

    fake_model = MagicMock(spec=ResolvedLlmProviderModel)
    fake_model.provider_id = "test_provider"
    fake_model.binding_id = "test_binding"
    fake_model.model_id = "gpt-6"
    fake_model.model_alias = "gpt-6-alias"
    fake_model.context_window = 200_000
    fake_model.api_format = "openai_responses"
    fake_model.supported_input_modalities = ("text",)
    fake_model.api_keys = (
        LlmApiKey(key="sk-key1", name="Key 1"),
        LlmApiKey(key="sk-key2", name="Key 2"),
    )

    fake_llm_service = MagicMock()
    fake_llm_service.resolve_request_definitions = AsyncMock(return_value=SimpleNamespace(instructions="general", tools=(), agent_definitions={}))
    # 模拟第一次调用抛出网关临时错误，第二次成功返回带 compaction 的响应
    fake_llm_service.request_standard_responses = AsyncMock(
        side_effect=[
            RuntimeError("Connection reset"),
            {
                "output": [
                    {
                        "type": "compaction",
                        "encrypted_content": "gAAAAABfake_compaction_blob",
                    }
                ]
            },
        ]
    )

    updated_conv = await execute_openai_responses_compaction(
        to_compress_messages=[m1],
        preserved_messages=[m2],
        resolved_model=fake_model,
        conversation=conv,
        llm_request_service=fake_llm_service,
    )

    assert fake_llm_service.request_standard_responses.call_count == 2
    # 验证新消息结构：首条为 compaction 快照，后跟 preserved
    assert len(updated_conv.messages) == 2
    compaction_msg = updated_conv.messages[0]
    assert compaction_msg.TYPE == "compaction"
    assert thaw_json(compaction_msg.raw) == {"type": "compaction", "encrypted_content": "gAAAAABfake_compaction_blob"}
    assert updated_conv.messages[1] == m2


@pytest.mark.asyncio
async def test_execute_compaction_passes_prompt_cache_key():
    m1 = UserMessage(content=[TextPart(text='old request')])
    conv = Conversation(id='conv-test-456', messages=[m1], general_system_prompt_template_id='runtime.general')

    fake_model = MagicMock(spec=ResolvedLlmProviderModel)
    fake_model.provider_id = "test_provider"
    fake_model.binding_id = "test_binding"
    fake_model.model_id = "gpt-6"
    fake_model.model_alias = "gpt-6"
    fake_model.context_window = 200_000
    fake_model.api_format = "openai_responses"
    fake_model.supported_input_modalities = ("text",)
    fake_model.api_keys = (LlmApiKey(key="sk-key1", name="Key 1"),)

    fake_llm_service = MagicMock()
    fake_llm_service.resolve_request_definitions = AsyncMock(return_value=SimpleNamespace(instructions="general", tools=(), agent_definitions={}))
    fake_llm_service.request_standard_responses = AsyncMock(
        return_value={
            "output": [
                {
                    "type": "compaction",
                    "encrypted_content": "gAAAAABfake_compaction_blob",
                }
            ]
        }
    )

    await execute_openai_responses_compaction(
        to_compress_messages=[m1],
        preserved_messages=[],
        resolved_model=fake_model,
        conversation=conv,
        llm_request_service=fake_llm_service,
        prompt_cache_key="task-custom-cache-key-789",
    )

    assert fake_llm_service.request_standard_responses.call_count == 1
    call_kwargs = fake_llm_service.request_standard_responses.call_args.kwargs
    assert call_kwargs["prompt_cache_key"] == "task-custom-cache-key-789"


@pytest.mark.asyncio
async def test_inner_brain_runner_passes_task_id_prompt_cache_key():
    from agent_runtime.focus_context.inner_brain_runner import InnerBrainRunner
    from agent_runtime.focus_context.models import FocusJob, Snapshot, Problem

    fake_llm = MagicMock()
    fake_resp = MagicMock()
    # 返回不含 tool use 的 assistant 消息，触发一次后直接提交
    fake_resp.assistant_message = AssistantMessage(message_id='msg-1', content=[TextPart(text='done')], source_provider='openai_responses')
    fake_llm.send_prompt = AsyncMock(return_value=fake_resp)

    fake_tools = MagicMock()
    fake_tool_def = MagicMock()
    fake_tool_def.schemas = {"openai_responses": {}}
    fake_tools.get_tool.return_value = fake_tool_def

    runner = InnerBrainRunner(
        llm_request_service=fake_llm,
        local_tool_gateway=fake_tools,
        llm_registry_gateway=MagicMock(),
        runtime_gateway=MagicMock(),
        settings_repository=MagicMock(),
        repository=MagicMock(),
    )

    job = FocusJob(
        job_id="job-1",
        conversation_id="conv-1",
        problem_id="prob-1",
        task_id="task-focus-cache-key-999",
        agent_instance_id="inst-1",
    )
    problem = Problem(
        problem_id="prob-1",
        title="Test problem",
        state="resolved",
        outcome="fixed",
    )
    snapshot = Snapshot(
        problem=problem,
        units=(),
        prefix=(),
        unit_hashes={},
    )
    resolved_model = MagicMock(spec=ResolvedLlmProviderModel)
    resolved_model.api_format = "openai_responses"

    # 执行 1 轮
    try:
        await runner.run(job, snapshot, resolved_model=resolved_model)
    except Exception:
        pass

    assert fake_llm.send_prompt.call_count >= 1
    sent_request = fake_llm.send_prompt.call_args[0][0]
    assert sent_request.render_options.get("prompt_cache_key") == "task-focus-cache-key-999"


