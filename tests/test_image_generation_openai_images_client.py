from __future__ import annotations

import unittest
from types import SimpleNamespace

from agent_runtime.image_generation.openai_images_client import OpenAIImagesGenerationClient


class _FakeSdkImagesClient:
    def __init__(self, config) -> None:
        self.config = config
        self.generate_calls = []
        self.edit_calls = []

    async def generate_image(self, request, options):
        self.generate_calls.append((request, options))
        return {"created": 1, "data": []}

    async def edit_image(self, request, options):
        self.edit_calls.append((request, options))
        return {"created": 2, "data": []}


def _resolved_model():
    return SimpleNamespace(
        model_alias="gpt-image-2.6-flare",
        api_base_url="https://xixiapi.io/v1",
        custom_headers={"X-Test": "test"},
    )


class OpenAIImagesGenerationClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.sdk_clients = []

        def client_factory(config):
            client = _FakeSdkImagesClient(config)
            self.sdk_clients.append(client)
            return client

        self.client = OpenAIImagesGenerationClient(client_factory=client_factory)

    async def test_generate_uses_sdk_and_removes_legacy_response_format(self) -> None:
        response = await self.client.generate(
            resolved_model=_resolved_model(),
            api_key="secret-test-key",
            body={"prompt": "UI mockup", "response_format": "b64_json"},
        )

        self.assertEqual(response["created"], 1)
        sdk_client = self.sdk_clients[0]
        request, options = sdk_client.generate_calls[0]
        self.assertEqual(request["model"], "gpt-image-2.6-flare")
        self.assertIs(request["stream"], False)
        self.assertNotIn("response_format", request)
        self.assertEqual(sdk_client.config.api_key, "secret-test-key")
        self.assertEqual(sdk_client.config.base_url, "https://xixiapi.io/v1")
        self.assertEqual(sdk_client.config.retry_policy.max_attempts, 1)
        self.assertEqual(options.retry_policy.max_attempts, 1)
        self.assertEqual(sdk_client.config.timeouts.connect_timeout_ms, 30000)
        self.assertEqual(sdk_client.config.timeouts.response_header_timeout_ms, 300000)
        self.assertEqual(sdk_client.config.timeouts.stream_idle_timeout_ms, 300000)
        self.assertEqual(sdk_client.config.custom_headers["X-Test"], "test")

    async def test_edit_uses_sdk_edit_image(self) -> None:
        response = await self.client.edit(
            resolved_model=_resolved_model(),
            api_key="secret-test-key",
            body={
                "prompt": "Edit selected area",
                "images": [{"image_url": "https://example.test/source.png"}],
                "mask": {"image_url": "https://example.test/mask.png"},
            },
        )

        self.assertEqual(response["created"], 2)
        request, _ = self.sdk_clients[0].edit_calls[0]
        self.assertEqual(request["mask"], {"image_url": "https://example.test/mask.png"})
        self.assertIs(request["stream"], False)
