"""Complete Responses raw replay and public cross-protocol media projection."""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.conversation_message.message.models import (
    Conversation, TextPart, ToolUsePart, ToolResultPart, ToolMessage, ImagePart, AssistantMessage, HostedToolPart,
 )
from agent_runtime.conversation_message.message.normalization import NormalizeContext
from agent_runtime.conversation_message.message.operations import normalize_response, render_messages
from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.openai_protocol import OpenAIAdapter
from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import ResolvedResource


def resolver():
    return SimpleNamespace(resolve_resource=AsyncMock(return_value=ResolvedResource(
        'image', 'image/png', 'image', 'https://example.test/image.png', None, None)))


@pytest.mark.asyncio
async def test_complete_raw_is_preserved_and_cross_protocol_has_public_semantics():
    raw = {'output': [
        {'type':'image_generation_call','id':'image-call','result':'YQ=='},
        {'type':'web_search_call','id':'search','action':{'sources':[{'url':'https://example.test'}]}},
        {'type':'reasoning','encrypted_content':'opaque','summary':[{'text':'private thinking'}]},
        {'type':'message','role':'assistant','content':[{'type':'output_text','text':'done'}]},
    ]}
    original = deepcopy(raw)
    gateway = SimpleNamespace(ingest=AsyncMock(return_value='image'))
    result = await normalize_response('openai_responses', raw, NormalizeContext(media_ingestion=gateway))
    assert any(isinstance(part, ImagePart) for part in result.message.content)
    assert any(isinstance(part, HostedToolPart) for part in result.message.content)
    conv = Conversation(id='raw', general_system_prompt_template_id='general', messages=[result.message])
    native = await render_messages(conv, 'openai_responses', resolver())
    assert native.input == original['output']
    native.input[0]['result'] = 'changed'
    assert thaw_json(result.message.raw) == original['output'] and raw == original
    other = await render_messages(conv, 'anthropic_messages', resolver())
    text = str(other.messages)
    assert 'resource_id=image' in text and 'web_search_call' in text and 'done' in text
    assert 'opaque' not in text and 'private thinking' not in text


@pytest.mark.asyncio
async def test_prompt_cache_key_keeps_existing_routing_behavior():
    conv = Conversation(id='worker', general_system_prompt_template_id='general')
    adapter = OpenAIAdapter()
    rendered = await adapter.render(conv, None, {'prompt_cache_key':'task'})
    assert rendered.prompt_cache_key == 'task' and not conv.provider_state
    adapter.update_state(conv, {'output':[]}, {'prompt_cache_key':'task'})
    assert (await adapter.render(conv, None)).prompt_cache_key == 'task'


@pytest.mark.asyncio
async def test_paired_tool_image_remains_native_responses_output():
    conv = Conversation(id='tool-media', general_system_prompt_template_id='general', messages=[
        AssistantMessage(source_provider='openai_responses', content=(ToolUsePart('call','generate',{}),)),
        ToolMessage(results=(ToolResultPart('call',False,(TextPart('prompt'),ImagePart('image'))),)),
    ])
    rendered = await render_messages(conv, 'openai_responses', resolver())
    last_item = rendered.input[-1]
    assert last_item['type'] == 'function_call_output'
    assert last_item['call_id'] == 'call'
    assert last_item['output'][0]['type'] == 'input_text'
    assert 'prompt' in last_item['output'][0]['text']
    assert last_item['output'][1] == {'type': 'input_text', 'text': '<multimodal_file type="image" url="https://example.test/image.png">'}
    assert last_item['output'][2] == {'type': 'input_image', 'image_url': 'https://example.test/image.png'}
    assert last_item['output'][3] == {'type': 'input_text', 'text': '</multimodal_file>'}
