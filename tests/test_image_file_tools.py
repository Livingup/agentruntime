import asyncio
import base64
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from agent_runtime.conversation_message.message.tool_result_output import (
    tool_result_output_to_claude_content,
    tool_result_output_to_gemini_response_parts,
    tool_result_output_to_openai_responses_output,
    tool_result_output_to_text,
)
from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import ResolvedResource
from agent_runtime.file_tools.image_file_tools import (
    ImageReadRequest,
    ImageSaveItem,
    ImageSaveRequest,
    image_read,
    image_save,
)
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.tool_execution_models import ToolRuntimeContext


_PNG_BYTES = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"
_JPEG_BYTES = b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00\xff\xd9"


class _FailingResourceResolver:
    async def resolve_resource(self, resource_id: str) -> ResolvedResource:
        raise AssertionError(f"ResourceResolver should not be called for resource-free image tools: {resource_id}")


class _FakeHttpResponse:
    def __init__(self, body: bytes, *, content_type: str = "image/png") -> None:
        self._body = body
        self._offset = 0
        self.headers = {
            "Content-Type": content_type,
            "Content-Length": str(len(body)),
        }

    def read(self, size: int = -1) -> bytes:
        if self._offset >= len(self._body):
            return b""
        if size is None or size < 0:
            chunk = self._body[self._offset :]
            self._offset = len(self._body)
            return chunk
        chunk = self._body[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk

    def __enter__(self) -> "_FakeHttpResponse":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


class ImageFileToolsTests(unittest.TestCase):
    def test_local_tool_factory_registers_image_read_and_image_save(self) -> None:
        gateway = LocalToolFactory.create()
        image_read_detail = gateway.get_tool("image_read")
        image_save_detail = gateway.get_tool("image_save")

        self.assertEqual(image_read_detail.group, "file")
        self.assertEqual(image_read_detail.category, "business")
        self.assertTrue(image_read_detail.schemas)

        self.assertEqual(image_save_detail.group, "file")
        self.assertEqual(image_save_detail.category, "business")
        self.assertTrue(image_save_detail.schemas)

    def test_image_read_supports_url_and_local_absolute_path_and_renders_multimodal_blocks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            local_image_path = Path(tmp_dir) / "sample.png"
            local_image_path.write_bytes(_PNG_BYTES)
            resolved_local_path = str(local_image_path.resolve())
            expected_b64 = base64.b64encode(_PNG_BYTES).decode("ascii")

            ctx = ToolRuntimeContext(
                request_id="req-read-1",
                task_id="task-1",
                agent_instance_id="agent-1",
            )
            result = image_read(
                ImageReadRequest(problem_id="P1", 
                    images=[
                        "https://example.test/assets/remote.png",
                        resolved_local_path,
                    ]
                ),
                ctx,
            )

            self.assertTrue(result.success)
            self.assertEqual(
                result.output,
                [
                    {
                        "kind": "image",
                        "url": "https://example.test/assets/remote.png",
                        "mime_type": "image/png",
                    },
                    {
                        "kind": "image",
                        "path": resolved_local_path,
                        "mime_type": "image/png",
                    },
                ],
            )

            from types import SimpleNamespace
            from unittest.mock import AsyncMock
            from agent_runtime.conversation_message.message.tool_result_output import ingest_tool_result_output
            ingestion = SimpleNamespace(ingest=AsyncMock(return_value='remote'), ingest_local=AsyncMock(return_value='local'))
            parts = asyncio.run(ingest_tool_result_output(result.output, ingestion))
            ingestion.ingest.assert_awaited_once_with(content='https://example.test/assets/remote.png', mime_type='image/png', is_url=True, key='tool-output')
            ingestion.ingest_local.assert_awaited_once_with(path=resolved_local_path, mime_type='image/png')
            async def resolve(resource_id):
                return ResolvedResource(resource_id, 'image/png', 'image',
                    'https://example.test/assets/remote.png' if resource_id=='remote' else None,
                    expected_b64,
                    resolved_local_path if resource_id=='local' else None)
            resolver = SimpleNamespace(resolve_resource=resolve)
            openai_items = asyncio.run(tool_result_output_to_openai_responses_output(parts, resolver))
            self.assertEqual(openai_items, [
                {'type':'input_text','text':'<multimodal_file type="image" url="https://example.test/assets/remote.png">'},
                {'type':'input_image','image_url':'https://example.test/assets/remote.png'},
                {'type':'input_text','text':'</multimodal_file>'},
                {'type':'input_text','text':f'<multimodal_file type="image" path="{resolved_local_path}">'},
                {'type':'input_image','image_url':f'data:image/png;base64,{expected_b64}'},
                {'type':'input_text','text':'</multimodal_file>'},
            ])
            claude = asyncio.run(tool_result_output_to_claude_content(parts, resolver))
            self.assertEqual([block['type'] for block in claude], ['text','image','text','text','image','text'])
            self.assertEqual([block['source']['type'] for block in claude if block['type'] == 'image'], ['url','base64'])
            text, media = asyncio.run(tool_result_output_to_gemini_response_parts(parts, resolver))
            self.assertEqual(
                text,
                '<multimodal_file type="image" url="https://example.test/assets/remote.png">\n</multimodal_file>\n'
                f'<multimodal_file type="image" path="{resolved_local_path}">\n</multimodal_file>',
            )
            self.assertEqual(media, [
                {'inlineData': {'mimeType': 'image/png', 'data': expected_b64}},
                {'inlineData': {'mimeType': 'image/png', 'data': expected_b64}},
            ])
            fallback = asyncio.run(tool_result_output_to_text(parts, resolver))
            self.assertIn('resource_id=remote', fallback); self.assertIn('resource_id=local', fallback)

    def test_image_read_rejects_relative_path_and_invalid_url(self) -> None:
        ctx = ToolRuntimeContext(request_id="req-read-2", task_id="task-1", agent_instance_id="agent-1")
        result = image_read(
            ImageReadRequest(problem_id="P1", images=["relative/path.png", "ftp://example.test/a.png"]),
            ctx,
        )
        self.assertFalse(result.success)
        self.assertEqual(result.error_code, "ImageReadBatchFailed")
        failed = result.output["failed_items"]
        self.assertEqual(len(failed), 2)
        self.assertEqual(failed[0]["error_code"], "RelativePathNotAllowed")
        self.assertEqual(failed[1]["error_code"], "InvalidImageUrl")

    def test_image_save_batch_downloads_and_supports_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            project_root = Path(tmp_dir).resolve()
            existing_target = project_root / "nested" / "overwrite_me.png"
            existing_target.parent.mkdir(parents=True, exist_ok=True)
            existing_target.write_bytes(b"old-content")
            new_target = project_root / "downloads" / "new_image.jpg"

            responses = {
                "https://example.test/img1.png": (_PNG_BYTES, "image/png"),
                "https://example.test/img2.jpg": (_JPEG_BYTES, "image/jpeg"),
            }

            def fake_urlopen(req, timeout=30):
                body, content_type = responses[req.full_url]
                return _FakeHttpResponse(body, content_type=content_type)

            ctx = ToolRuntimeContext(request_id="req-save-1", task_id="task-1", agent_instance_id="agent-1")
            with patch("agent_runtime.file_tools.image_file_tools.urllib.request.urlopen", side_effect=fake_urlopen):
                result = image_save(
                    ImageSaveRequest(problem_id="P1", 
                        project_root=str(project_root),
                        items=[
                            ImageSaveItem(
                                url="https://example.test/img1.png",
                                file_path=str(existing_target),
                                overwrite=True,
                            ),
                            ImageSaveItem(
                                url="https://example.test/img2.jpg",
                                file_path="downloads/new_image.jpg",
                                overwrite=True,
                            ),
                        ],
                    ),
                    ctx,
                )

            self.assertTrue(result.success)
            self.assertEqual(result.output["succeeded_count"], 2)
            self.assertEqual(result.output["failed_count"], 0)
            self.assertEqual(existing_target.read_bytes(), _PNG_BYTES)
            self.assertEqual(new_target.read_bytes(), _JPEG_BYTES)
            self.assertTrue(result.output["items"][0]["overwritten"])
            self.assertFalse(result.output["items"][0]["created"])
            self.assertTrue(result.output["items"][1]["created"])
            self.assertFalse(result.output["items"][1]["overwritten"])

    def test_image_save_respects_overwrite_false_and_workspace_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir, tempfile.TemporaryDirectory() as outside_dir:
            project_root = Path(tmp_dir).resolve()
            existing_target = project_root / "existing.png"
            existing_target.write_bytes(_PNG_BYTES)
            outside_target = Path(outside_dir).resolve() / "escaped.png"

            ctx = ToolRuntimeContext(request_id="req-save-2", task_id="task-1", agent_instance_id="agent-1")
            result = image_save(
                ImageSaveRequest(problem_id="P1", 
                    project_root=str(project_root),
                    items=[
                        ImageSaveItem(
                            url="https://example.test/img1.png",
                            file_path=str(existing_target),
                            overwrite=False,
                        ),
                        ImageSaveItem(
                            url="https://example.test/img2.png",
                            file_path=str(outside_target),
                            overwrite=True,
                        ),
                    ],
                ),
                ctx,
            )

            self.assertFalse(result.success)
            self.assertEqual(result.error_code, "ImageSaveBatchFailed")
            self.assertEqual(result.output["failed_count"], 2)
            self.assertEqual(result.output["items"][0]["error_code"], "FileAlreadyExists")
            self.assertEqual(result.output["items"][1]["error_code"], "PathOutsideWorkspace")

    def test_image_save_copies_from_local_file_resource_service_when_url_exists(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir, tempfile.TemporaryDirectory() as resource_dir:
            project_root = Path(tmp_dir).resolve()
            cached_file = Path(resource_dir) / "cached.png"
            cached_file.write_bytes(_PNG_BYTES)
            oss_url = "https://agent-runtime-resources.oss-cn-hongkong.aliyuncs.com/agent-runtime/file-resource/res-1"

            class _StubResourceAccess:
                local_storage_path = str(cached_file)
                resource_base64_content = ""
                resource_mime_type = "image/png"

            class _StubFileResourceService:
                def __init__(self) -> None:
                    self.queried_urls: list[list[str]] = []

                def get_resources_by_object_storage_urls(self, urls: list[str]):
                    self.queried_urls.append(list(urls))
                    if urls == [oss_url]:
                        return [_StubResourceAccess()]
                    return [None for _ in urls]

            stub_service = _StubFileResourceService()
            target_file = project_root / ".ui-memory" / "images" / "from-local-resource.png"
            ctx = ToolRuntimeContext(request_id="req-save-local-res", task_id="task-1", agent_instance_id="agent-1")

            with (
                patch("agent_runtime.file_resource.shared_service.get_file_resource_service", return_value=stub_service),
                patch("agent_runtime.file_tools.image_file_tools.urllib.request.urlopen", side_effect=AssertionError("Should not download via HTTP when local resource exists")),
            ):
                result = image_save(
                    ImageSaveRequest(problem_id="P1", 
                        project_root=str(project_root),
                        items=[
                            ImageSaveItem(
                                url=oss_url,
                                file_path=".ui-memory/images/from-local-resource.png",
                                overwrite=False,
                            )
                        ],
                    ),
                    ctx,
                )

            self.assertTrue(result.success)
            self.assertEqual(stub_service.queried_urls, [[oss_url]])
            self.assertEqual(target_file.read_bytes(), _PNG_BYTES)
            self.assertEqual(result.output["items"][0]["source"], "local_resource")
            self.assertTrue(result.output["items"][0]["created"])

    def test_image_save_retries_transient_timeout_and_runs_up_to_4_concurrent_downloads(self) -> None:
        import threading
        import urllib.error

        with tempfile.TemporaryDirectory() as tmp_dir:
            project_root = Path(tmp_dir).resolve()
            lock = threading.Lock()
            active_count = 0
            max_observed_active = 0
            attempts_by_url: dict[str, int] = {}

            def fake_urlopen(req, timeout=30):
                nonlocal active_count, max_observed_active
                with lock:
                    active_count += 1
                    if active_count > max_observed_active:
                        max_observed_active = active_count
                    attempt = attempts_by_url.get(req.full_url, 0) + 1
                    attempts_by_url[req.full_url] = attempt
                try:
                    import time

                    time.sleep(0.05)
                    if req.full_url.endswith("/img2.png") and attempt == 1:
                        raise urllib.error.URLError("The read operation timed out")
                    return _FakeHttpResponse(_PNG_BYTES, content_type="image/png")
                finally:
                    with lock:
                        active_count -= 1

            items = [
                ImageSaveItem(
                    url=f"https://example.test/img{i}.png",
                    file_path=f"images/img{i}.png",
                    overwrite=True,
                )
                for i in range(6)
            ]
            ctx = ToolRuntimeContext(request_id="req-save-conc", task_id="task-1", agent_instance_id="agent-1")
            with (
                patch("agent_runtime.file_tools.image_file_tools._try_load_image_from_local_resource_service", return_value=None),
                patch("agent_runtime.file_tools.image_file_tools.IMAGE_DOWNLOAD_RETRY_DELAY_SECONDS", 0.01),
                patch("agent_runtime.file_tools.image_file_tools.urllib.request.urlopen", side_effect=fake_urlopen),
            ):
                result = image_save(
                    ImageSaveRequest(problem_id="P1", project_root=str(project_root), items=items),
                    ctx,
                )

            self.assertTrue(result.success)
            self.assertEqual(result.output["succeeded_count"], 6)
            self.assertEqual(attempts_by_url["https://example.test/img2.png"], 2)
            self.assertGreaterEqual(max_observed_active, 2)
            self.assertLessEqual(max_observed_active, 4)
            self.assertEqual([item["index"] for item in result.output["items"]], [0, 1, 2, 3, 4, 5])


if __name__ == "__main__":
    unittest.main()
