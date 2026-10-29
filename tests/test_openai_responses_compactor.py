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
    UniMessage,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
    LlmApiKey,
)


def test_split_messages_normal():
    # 构造历史：user -> assistant -> tool -> user -> assistant
    m1 = UniMessage(role=ROLE_USER, content=[TextPart(text="hello 1")])
    m2 = UniMessage(role=ROLE_ASSISTANT, content=[TextPart(text="answer 1")])
    m3 = UniMessage(role=ROLE_TOOL, content=[ToolResultPart(tool_use_ref="c1", is_error=False, output="res1")])
    m4 = UniMessage(role=ROLE_USER, content=[TextPart(text="hello 2")])
    m5 = UniMessage(role=ROLE_ASSISTANT, content=[TextPart(text="answer 2")])

    to_compress, preserved = split_messages_for_openai_responses_compaction(
        [m1, m2, m3, m4, m5], max_preserved_tokens=100_000
    )
    # 首条 preserved 必须是 assistant (即 m2)
    assert len(preserved) >= 1
    assert preserved[0].role == ROLE_ASSISTANT


def test_split_messages_last_assistant_exceeds_threshold():
    # 最后一条 assistant 连带其内容极其庞大，超过 max_preserved_tokens
    huge_text = "x" * 200_000  # 远超 40k tokens
    m1 = UniMessage(role=ROLE_USER, content=[TextPart(text="hello")])
    m2 = UniMessage(role=ROLE_ASSISTANT, content=[TextPart(text=huge_text)])

    to_compress, preserved = split_messages_for_openai_responses_compaction(
        [m1, m2], max_preserved_tokens=40_000
    )
    # 应直接全量送去压缩，preserved 为空
    assert preserved == []
    assert len(to_compress) == 2


@pytest.mark.asyncio
async def test_execute_compaction_via_unified_llm_request_service():
    m1 = UniMessage(role=ROLE_USER, content=[TextPart(text="old request")])
    m2 = UniMessage(role=ROLE_ASSISTANT, content=[TextPart(text="recent reply")])
    conv = Conversation(id="conv-test-123", messages=[m1, m2])

    fake_model = MagicMock(spec=ResolvedLlmProviderModel)
    fake_model.provider_id = "test_provider"
    fake_model.binding_id = "test_binding"
    fake_model.model_id = "gpt-6"
    fake_model.model_alias = "gpt-6-alias"
    fake_model.context_window = 200_000
    fake_model.api_keys = (
        LlmApiKey(key="sk-key1", name="Key 1"),
        LlmApiKey(key="sk-key2", name="Key 2"),
    )

    fake_llm_service = MagicMock()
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
    assert compaction_msg.role == ROLE_ASSISTANT
    assert compaction_msg.provider_extras[PROVIDER_OPENAI]["raw"] == [
        {"type": "compaction", "encrypted_content": "gAAAAABfake_compaction_blob"}
    ]
    assert updated_conv.messages[1] == m2
