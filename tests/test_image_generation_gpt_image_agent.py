import asyncio
import unittest
from dataclasses import dataclass, replace

from agent_runtime.image_generation.models import ImageGenerationRequest
from agent_runtime.image_generation.service import ImageGenerationService
from agent_runtime.llm_model_registry.llm_execution_policy import UNSUPPORTED_INPUT_MODALITY_STRATEGY_SKIP_CANDIDATE
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmExecutionPolicy,
    ResolvedLlmExecutionPolicyCandidate,
    ResolvedLlmProviderModel,
)
from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey, LlmRetryPolicy


@dataclass
class _Settings:
    llm_policy_group_id: str = "image-policy"


class _SettingsRepository:
    def get_settings(self):
        return _Settings()


class _RegistryGateway:
    def __init__(self, resolved: ResolvedLlmProviderModel) -> None:
        self.resolved = resolved

    def resolve_execution_policy(self, policy_group_id: str):
        return ResolvedLlmExecutionPolicy(
            policy_group_id=policy_group_id,
            name=None,
            description=None,
            unsupported_input_modality_strategy=UNSUPPORTED_INPUT_MODALITY_STRATEGY_SKIP_CANDIDATE,
            candidates=(
                ResolvedLlmExecutionPolicyCandidate(
                    candidate_id="candidate-gpt-image-agent",
                    provider_id=self.resolved.provider_id,
                    model_binding_id=self.resolved.binding_id,
                    resolved_model=self.resolved,
                ),
            ),
        )


class _FileResourceService:
    def create_resources_from_base64_contents(self, requests):
        assert len(requests) == 1
        assert requests[0].resource_base64_content == "base64-image-result"
        assert requests[0].resource_mime_type == "image/png"
        return [
            type(
                "CreatedResource",
                (),
                {
                    "resource_id": "resource-gpt-image-agent",
                    "object_storage_url": "https://example.test/resource-gpt-image-agent.png",
                    "local_storage_path": "D:/tmp/resource-gpt-image-agent.png",
                },
            )()
        ]


class _FakeLlmRequestService:
    def __init__(self, handler) -> None:
        self._handler = handler

    async def request_standard_responses(
        self,
        *,
        resolved_model,
        conversation_id,
        input_items,
        system_prompt,
        tools,
        request_params,
        api_key=None,
        api_key_index=0,
        input_configuration_capability=True,
    ):
        assert api_key_index == 0  # Single-key fixtures; multi-key tests exercise the real service.
        return await self._handler(
            resolved_model=resolved_model,
            conversation_id=conversation_id,
            input_items=input_items,
            system_prompt=system_prompt,
            tools=tools,
            request_params=request_params,
            api_key=api_key,
            input_configuration_capability=input_configuration_capability,
        )


def _resolved_responses_model(model_id: str = "gpt-5.5", binding_id: str = "gpt-55") -> ResolvedLlmProviderModel:
    return ResolvedLlmProviderModel(
        provider_id="openai",
        binding_id=binding_id,
        model_id=model_id,
        model_alias=model_id,
        api_format="openai_responses",
        sdk_platform="openai",
        api_base_url="https://api.openai.test/v1",
        api_keys=(LlmApiKey(key="test-key"),),
        custom_headers={},
        retry=LlmRetryPolicy(max_retries_per_key=0),
        tool_choice='{"should_not_override": true}',
        thinking=None,
        custom_request_params='{"temperature": 0.2, "tools": [{"type": "web_search_preview"}], "tool_choice": "auto"}',
        context_window=128000,
        max_output_tokens=8192,
        compression_threshold=None,
        supports_tool_calling=True,
        supports_structured_output=False,
        supported_input_modalities=("text", "image"),
    )


class GptImageAgentGenerationTests(unittest.TestCase):
    def test_gpt_image_agent_loops_until_image_result_and_keeps_generation_contract(self) -> None:
        calls = []

        async def fake_handler(*, resolved_model, conversation_id, input_items, system_prompt, tools, request_params, api_key, input_configuration_capability):
            calls.append({
                "conversation_id": conversation_id,
                "input_items": input_items,
                "system_prompt": system_prompt,
                "tools": tools,
                "request_params": request_params,
            })
            self.assertEqual(resolved_model.model_id, "gpt-5.5")
            self.assertEqual(conversation_id, "conversation-image-1")
            self.assertEqual(api_key, "test-key")
            if len(calls) == 1:
                return {
                    "output": [
                        {
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": "我会直接生成图片。"}],
                        }
                    ]
                }
            return {
                "output": [
                    {
                        "type": "image_generation_call",
                        "status": "completed",
                        "result": "base64-image-result",
                        "revised_prompt": "A neon cyberpunk cat poster",
                    }
                ]
            }

        async def run_case():
            service = ImageGenerationService(
                settings_repository=_SettingsRepository(),
                llm_registry_gateway=_RegistryGateway(_resolved_responses_model("gpt-5.5")),
                file_resource_service=_FileResourceService(),
                llm_request_service=_FakeLlmRequestService(fake_handler),
            )
            return await service.generate_image(
                ImageGenerationRequest(
                    prompt="画一张霓虹赛博朋克猫海报",
                    size="1024x1024",
                    output_format="png",
                    relay_session_id="conversation-image-1",
                )
            )

        result = asyncio.run(run_case())

        self.assertEqual(result.api_format, "openai_responses")
        self.assertEqual(result.model_id, "gpt-5.5")
        self.assertEqual(result.provider_id, "openai")
        self.assertEqual(result.binding_id, "gpt-55")
        self.assertEqual(result.attempt_count, 1)
        self.assertEqual(result.images[0].resource_id, "resource-gpt-image-agent")
        self.assertEqual(result.images[0].revised_prompt, "A neon cyberpunk cat poster")
        self.assertEqual(len(calls), 2)

        first_call = calls[0]
        expected_tool = {
            "type": "image_generation",
            "model": "gpt-image-2.6-flare",
            "action": "generate",
            "size": "1024x1024",
            "quality": "high",
            "output_format": "png",
        }
        self.assertIn("尽最大可能根据用户的需求描述来直接生成图片，不要询问用户", first_call["system_prompt"])
        self.assertEqual(first_call["tools"], (expected_tool,))
        self.assertNotIn("image_generation_tool", first_call["request_params"])
        self.assertEqual(first_call["request_params"]["tool_choice"], {"type": "image_generation"})
        self.assertIs(first_call["request_params"]["store"], False)
        self.assertIs(first_call["request_params"]["stream"], True)
        self.assertEqual(first_call["request_params"]["temperature"], 0.2)
        self.assertEqual(first_call["input_items"][0]["role"], "user")
        self.assertIn("画一张霓虹赛博朋克猫海报", first_call["input_items"][0]["content"][0]["text"])

        second_call = calls[1]
        self.assertEqual(second_call["tools"], (expected_tool,))
        self.assertEqual(second_call["request_params"]["tool_choice"], {"type": "image_generation"})
        self.assertEqual(second_call["input_items"][-1]["role"], "user")
        self.assertIn("不要询问用户", second_call["input_items"][-1]["content"][0]["text"])

    def test_gpt_image_agent_uses_stable_fallback_relay_session_id_without_context(self) -> None:
        seen_conversation_ids = []

        async def fake_handler(*, resolved_model, conversation_id, input_items, system_prompt, tools, request_params, api_key, input_configuration_capability):
            seen_conversation_ids.append(conversation_id)
            return {
                "output": [
                    {
                        "type": "image_generation_call",
                        "status": "completed",
                        "result": "base64-image-result",
                    }
                ]
            }

        async def run_case():
            service = ImageGenerationService(
                settings_repository=_SettingsRepository(),
                llm_registry_gateway=_RegistryGateway(_resolved_responses_model("gpt-5.5")),
                file_resource_service=_FileResourceService(),
                llm_request_service=_FakeLlmRequestService(fake_handler),
            )
            return await service.generate_image(
                ImageGenerationRequest(
                    prompt="画一张猫",
                    output_format="png",
                )
            )

        result = asyncio.run(run_case())

        self.assertEqual(result.model_id, "gpt-5.5")
        self.assertEqual(seen_conversation_ids[0], "image-generation:openai:gpt-55")

    def test_arbitrary_responses_models_like_gpt_6_supported_as_image_agent(self) -> None:
        calls = []

        async def fake_handler(*, resolved_model, conversation_id, input_items, system_prompt, tools, request_params, api_key, input_configuration_capability):
            calls.append(resolved_model.model_id)
            return {
                "output": [
                    {
                        "type": "image_generation_call",
                        "status": "completed",
                        "result": "base64-image-result",
                        "revised_prompt": "A futuristic city generated by gpt-6",
                    }
                ]
            }

        async def run_case():
            service = ImageGenerationService(
                settings_repository=_SettingsRepository(),
                llm_registry_gateway=_RegistryGateway(_resolved_responses_model("gpt-6", "gpt-6-binding")),
                file_resource_service=_FileResourceService(),
                llm_request_service=_FakeLlmRequestService(fake_handler),
            )
            return await service.generate_image(
                ImageGenerationRequest(
                    prompt="画一座未来城市",
                    output_format="png",
                )
            )

        result = asyncio.run(run_case())

        self.assertEqual(result.api_format, "openai_responses")
        self.assertEqual(result.model_id, "gpt-6")
        self.assertEqual(result.provider_id, "openai")
        self.assertEqual(result.binding_id, "gpt-6-binding")
        self.assertEqual(result.images[0].revised_prompt, "A futuristic city generated by gpt-6")
        self.assertEqual(calls, ["gpt-6"])

    def test_binding_can_override_responses_image_model_without_leaking_internal_param(self) -> None:
        captured = {}

        async def fake_handler(**kwargs):
            captured.update(kwargs)
            return {"output": [{"type": "image_generation_call", "result": "base64-image-result"}]}

        resolved = replace(
            _resolved_responses_model("gpt-6.1-terra", "gpt-61-terra"),
            custom_request_params='{"image_generation_tool":{"model":"gpt-image-2.6-sunburst"}}',
        )
        service = ImageGenerationService(
            settings_repository=_SettingsRepository(),
            llm_registry_gateway=_RegistryGateway(resolved),
            file_resource_service=_FileResourceService(),
            llm_request_service=_FakeLlmRequestService(fake_handler),
        )

        asyncio.run(service.generate_image(ImageGenerationRequest(prompt="生成一张 UI 原型图")))

        self.assertEqual(captured["tools"][0]["model"], "gpt-image-2.6-sunburst")
        self.assertNotIn("image_generation_tool", captured["request_params"])

    def test_responses_edit_maps_mask_to_tool_and_does_not_add_it_as_reference_image(self) -> None:
        captured = {}

        async def fake_handler(**kwargs):
            captured.update(kwargs)
            return {"output": [{"type": "image_generation_call", "result": "base64-image-result"}]}

        service = ImageGenerationService(
            settings_repository=_SettingsRepository(),
            llm_registry_gateway=_RegistryGateway(_resolved_responses_model("gpt-6.1-terra", "gpt-61-terra")),
            file_resource_service=_FileResourceService(),
            llm_request_service=_FakeLlmRequestService(fake_handler),
        )

        asyncio.run(service.generate_image(ImageGenerationRequest(
            prompt="只修改蒙版区域",
            mode="edit",
            image_urls=("https://example.test/source.png",),
            mask_url="https://example.test/mask.png",
            input_fidelity="high",
            background="transparent",
            output_format="png",
        )))

        tool = captured["tools"][0]
        self.assertEqual(tool["action"], "edit")
        self.assertEqual(tool["model"], "gpt-image-2.6-flare")
        self.assertEqual(tool["input_fidelity"], "high")
        self.assertEqual(tool["background"], "transparent")
        self.assertEqual(tool["input_image_mask"], {"image_url": "https://example.test/mask.png"})
        content = captured["input_items"][0]["content"]
        reference_urls = [item["image_url"] for item in content if item["type"] == "input_image"]
        self.assertEqual(reference_urls, ["https://example.test/source.png"])

    def test_no_image_rounds_emit_diagnostic_warnings_without_sensitive_data(self) -> None:
        calls = []

        async def fake_handler(**kwargs):
            calls.append(kwargs)
            return {
                "id": "resp-no-image",
                "stop_reason": "completed",
                "output": [{"type": "message", "content": [{"type": "output_text", "text": "secret prompt text"}]}],
            }

        service = ImageGenerationService(
            settings_repository=_SettingsRepository(),
            llm_registry_gateway=_RegistryGateway(_resolved_responses_model()),
            file_resource_service=_FileResourceService(),
            llm_request_service=_FakeLlmRequestService(fake_handler),
        )

        with self.assertLogs("agent_runtime.image_generation.service", level="WARNING") as captured:
            with self.assertRaisesRegex(RuntimeError, "resp-no-image") as raised:
                asyncio.run(service.generate_image(ImageGenerationRequest(prompt="secret prompt text")))

        self.assertEqual(len(calls), 5)
        warning_text = "\n".join(captured.output)
        self.assertEqual(warning_text.count("Responses round returned no image data"), 5)
        self.assertIn("response_id=resp-no-image", warning_text)
        self.assertIn("stop_reason=completed", warning_text)
        self.assertIn('output_items=[{"type":"message"}]', warning_text)
        self.assertIn("model_alias=gpt-5.5", warning_text)
        self.assertIn("image_model=gpt-image-2.6-flare", warning_text)
        self.assertIn("base_url=https://api.openai.test/v1", warning_text)
        self.assertNotIn("secret prompt text", warning_text)
        self.assertNotIn("test-key", warning_text)
        self.assertIn("last round: response_id=resp-no-image", str(raised.exception))

    def test_incomplete_response_without_image_fails_immediately_with_stop_reason(self) -> None:
        calls = []

        async def fake_handler(**kwargs):
            calls.append(kwargs)
            return {
                "id": "resp-incomplete",
                "stop_reason": "max_output_tokens",
                "output": [{"type": "image_generation_call", "status": "incomplete", "result": None}],
            }

        service = ImageGenerationService(
            settings_repository=_SettingsRepository(),
            llm_registry_gateway=_RegistryGateway(_resolved_responses_model()),
            file_resource_service=_FileResourceService(),
            llm_request_service=_FakeLlmRequestService(fake_handler),
        )

        with self.assertLogs("agent_runtime.image_generation.service", level="WARNING") as captured:
            with self.assertRaisesRegex(RuntimeError, "stop_reason=max_output_tokens"):
                asyncio.run(service.generate_image(ImageGenerationRequest(prompt="draw an icon")))

        self.assertEqual(len(calls), 1)
        warning_text = "\n".join(captured.output)
        self.assertIn('"status":"incomplete"', warning_text)
        self.assertIn('"has_image_result":false', warning_text)
        self.assertIn("stop_reason=max_output_tokens", warning_text)

    def test_attempt_failure_warning_contains_provider_model_and_http_status(self) -> None:
        from agent_runtime.llm_client.llm_protocol_clients import LlmHttpRequestError

        async def fake_handler(**kwargs):
            raise LlmHttpRequestError(502, '{"error":{"message":"upstream unavailable"}}')

        service = ImageGenerationService(
            settings_repository=_SettingsRepository(),
            llm_registry_gateway=_RegistryGateway(_resolved_responses_model()),
            file_resource_service=_FileResourceService(),
            llm_request_service=_FakeLlmRequestService(fake_handler),
        )

        with self.assertLogs("agent_runtime.image_generation.service", level="WARNING") as captured:
            with self.assertRaisesRegex(RuntimeError, "upstream unavailable"):
                asyncio.run(service.generate_image(ImageGenerationRequest(prompt="draw an icon")))

        warning_text = "\n".join(captured.output)
        self.assertIn("provider=openai", warning_text)
        self.assertIn("binding=gpt-55", warning_text)
        self.assertIn("api_format=openai_responses", warning_text)
        self.assertIn("model_alias=gpt-5.5", warning_text)
        self.assertIn("base_url=https://api.openai.test/v1", warning_text)
        self.assertIn("http_status=502", warning_text)
        self.assertIn("upstream unavailable", warning_text)

    def test_image_rounds_use_selected_slot_while_first_slot_is_busy(self) -> None:
        from types import SimpleNamespace
        from agent_runtime.llm_client.llm_request_service import LlmRequestService
        from agent_runtime.llm_client.provider_admission import ProviderAdmissionController, ProviderAdmissionScope

        async def run_case():
            resolved = replace(_resolved_responses_model(), api_keys=(LlmApiKey('fixture-first'), LlmApiKey('fixture-second')))
            controller = ProviderAdmissionController(max_inflight=1, max_waiters=0)
            first_slot_lease = await controller.acquire(ProviderAdmissionScope(resolved.provider_id, resolved.binding_id, '0'))
            slots = []

            async def wire(*, api_key, **kwargs):
                slots.append((api_key, [(s['key_slot'], s['inflight']) for s in controller.snapshot()['scopes']]))
                if len(slots) == 1:
                    return {'output': [{'type': 'message', 'role': 'assistant', 'content': []}]}
                return {'output': [{'type': 'image_generation_call', 'result': 'base64-image-result'}]}

            llm = LlmRequestService((SimpleNamespace(api_format='openai_responses', request=wire),),
                                    None, provider_admission=controller)
            service = ImageGenerationService(settings_repository=_SettingsRepository(),
                                             llm_registry_gateway=_RegistryGateway(resolved),
                                             file_resource_service=_FileResourceService(), llm_request_service=llm)
            result = await service.generate_image(ImageGenerationRequest(prompt='offline test', output_format='png'))
            self.assertEqual((result.api_key_index, result.images[0].resource_id), (1, 'resource-gpt-image-agent'))
            self.assertEqual([(key, sorted(scopes)) for key, scopes in slots],
                             [('fixture-second', [('0', 1), ('1', 1)])] * 2)
            state = controller.snapshot()
            self.assertEqual((state['inflight'], state['waiting'], state['scope_count']), (1, 0, 1))
            await first_slot_lease.release()
            self.assertEqual(controller.snapshot()['scope_count'], 0)

        asyncio.run(run_case())
