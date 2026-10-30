"""MCP transport content is ingested before it becomes a stored tool result."""
from __future__ import annotations

from uuid import uuid4
from agent_runtime.conversation_message.message.models import TextPart, ImagePart, PdfPart, AudioPart, VideoPart
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_output_for_json
from agent_runtime.conversation_message.south_gateway.resource_resolver.media_ingestion import FileResourceMediaIngestion
from agent_runtime.file_resource.shared_service import get_file_resource_service


async def normalize_mcp_tool_content_for_llm(content_blocks, *, fallback_text: str, media_ingestion=None):
    gateway = media_ingestion or FileResourceMediaIngestion(get_file_resource_service)
    request_id = uuid4().hex
    parts = []

    async def media(data, mime, index, *, is_url=False):
        cls = (PdfPart if mime == 'application/pdf' else ImagePart if mime.startswith('image/')
               else AudioPart if mime.startswith('audio/') else VideoPart if mime.startswith('video/') else None)
        if cls is None:
            raise ValueError(f'Unsupported MCP media MIME: {mime}')
        rid = await gateway.ingest(content=data, mime_type=mime, is_url=is_url, key=f'mcp:{request_id}:{index}')
        return cls(rid)

    for index, block in enumerate(content_blocks):
        kind = block.get('type')
        mime = block.get('mimeType') or block.get('mime_type')
        if kind == 'text':
            parts.append(TextPart(block['text']))
        elif kind in {'image', 'audio', 'video'}:
            if not isinstance(mime, str) or not mime.startswith(kind + '/'):
                raise ValueError(f'MCP {kind} block requires matching MIME type')
            parts.append(await media(block['data'], mime, index))
        elif kind == 'resource_link':
            uri = block['uri']
            if mime and (mime.startswith(('image/', 'audio/', 'video/')) or mime == 'application/pdf') and uri.startswith(('http://', 'https://')):
                parts.append(await media(uri, mime, index, is_url=True))
            else:
                parts.append(TextPart(f"[MCP resource] {block.get('name', '')} uri={uri} mime_type={mime or 'unknown'}"))
        elif kind == 'resource':
            resource = block['resource']
            mime = resource.get('mimeType') or resource.get('mime_type')
            if 'text' in resource:
                parts.append(TextPart(f"[MCP resource uri={resource.get('uri', '')}]\n{resource['text']}"))
            elif 'blob' in resource and mime:
                parts.append(await media(resource['blob'], mime, index))
            else:
                raise ValueError('MCP embedded resource has no supported text or media')
        else:
            raise ValueError(f'Unsupported MCP content block: {kind}')
    return normalize_tool_output_for_json(parts or [TextPart(fallback_text or 'MCP tool returned no content.')])
