"""Narrow checks for timed resources and asynchronous media ingestion."""
import asyncio
import base64
from io import BytesIO
from threading import get_ident
from types import SimpleNamespace
from unittest.mock import AsyncMock
import wave

import av
import pytest

from agent_runtime.file_resource.metadata_parser import FileResourceMetadataParser
from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import _metadata_to_dict, _metadata_from_dict
from agent_runtime.conversation_message.south_gateway.resource_resolver.media_ingestion import FileResourceMediaIngestion
from agent_runtime.conversation_message.message.models import Conversation, UserMessage, AudioPart
from agent_runtime.conversation_message.message.context_token_estimator import estimate_full_context_tokens
from agent_runtime.mcp.mcp_client.tool_result_normalizer import normalize_mcp_tool_content_for_llm


def test_audio_video_metadata_and_archive_roundtrip():
    audio = BytesIO()
    with wave.open(audio, 'wb') as output:
        output.setnchannels(1); output.setsampwidth(2); output.setframerate(8000)
        output.writeframes(b'\0\0' * 8000)
    parser = FileResourceMetadataParser()
    metadata = parser.parse_metadata(audio.getvalue(), 'audio/wav')
    assert metadata.duration_seconds == pytest.approx(1)
    assert _metadata_from_dict(_metadata_to_dict(metadata)) == metadata
    video = BytesIO()
    with av.open(video, mode='w', format='mp4') as container:
        stream = container.add_stream('mpeg4', rate=10)
        stream.width = stream.height = 16; stream.pix_fmt = 'yuv420p'
        for _ in range(10):
            frame = av.VideoFrame(16, 16, 'yuv420p')
            for plane in frame.planes:
                plane.update(bytes(plane.buffer_size))
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)
    metadata = parser.parse_metadata(video.getvalue(), 'video/mp4')
    assert metadata.duration_seconds == pytest.approx(1)
    assert _metadata_from_dict(_metadata_to_dict(metadata)) == metadata
    with pytest.raises(ValueError):
        parser.parse_metadata(b'not media', 'audio/wav')


@pytest.mark.asyncio
async def test_ingestion_is_off_event_loop_and_idempotent():
    main_thread = get_ident(); calls = []
    def create(requests):
        calls.append((get_ident(), requests))
        return [SimpleNamespace(resource_id='resource')]
    gateway = FileResourceMediaIngestion(lambda:SimpleNamespace(create_resources_from_base64_contents=create))
    kwargs = dict(content=base64.b64encode(b'media').decode(), mime_type='audio/wav', is_url=False, key='request:0')
    assert await asyncio.gather(gateway.ingest(**kwargs),gateway.ingest(**kwargs)) == ['resource','resource']
    assert len(calls) == 1 and calls[0][0] != main_thread


@pytest.mark.asyncio
async def test_mcp_media_is_ingested_not_embedded_in_stored_output():
    gateway = SimpleNamespace(ingest=AsyncMock(return_value='audio-resource'))
    parts = await normalize_mcp_tool_content_for_llm(
        [{'type':'audio','mimeType':'audio/wav','data':'YQ=='}], fallback_text='', media_ingestion=gateway)
    assert parts == [{'kind':'audio','resource_id':'audio-resource'}]
    gateway.ingest.assert_awaited_once()
    with pytest.raises(ValueError, match='Unsupported MCP content'):
        await normalize_mcp_tool_content_for_llm([{'type':'unknown'}], fallback_text='', media_ingestion=gateway)


def test_context_estimate_includes_duration_not_id_length_only():
    conv = Conversation(id='duration', general_system_prompt_template_id='general',
                        messages=[UserMessage(content=(AudioPart('audio'),))])
    baseline = estimate_full_context_tokens(conv)
    conv.state.audio_duration_seconds = 60
    assert estimate_full_context_tokens(conv) > baseline + 1000
