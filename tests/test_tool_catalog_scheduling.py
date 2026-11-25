"""A tool waiting on synchronous configuration must not own the scheduling loop."""
import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from agent_runtime.image_generation.models import ImageGenerationRequest
from agent_runtime.image_generation.service import ImageGenerationService
from agent_runtime.image_generation.settings_repository import ImageGenerationRuntimeSettings
from agent_runtime.web_tools.models import (
    ReadUrlContextRequest, WebSearchRequest, WebToolPolicyCandidate, WebToolsRuntimeSettings,
)
from agent_runtime.web_tools.service import WebToolsService


@pytest.mark.parametrize('operation', ['image', 'search', 'url'])
@pytest.mark.parametrize('cancel', [False, True], ids=['lookup_error', 'cancel_during_read'])
def test_tool_can_yield_during_catalog_read(operation, cancel):
    async def scenario():
        loop = asyncio.get_running_loop()
        owner = threading.get_ident()
        entered, finished = asyncio.Event(), asyncio.Event()
        release = threading.Event()
        calls = []
        transport = Mock()

        def check_worker(stage):
            assert threading.get_ident() != owner, f'{operation} ran {stage} on the owner loop'
            calls.append(stage)

        def settings():
            check_worker('settings')
            if operation == 'image':
                return ImageGenerationRuntimeSettings(llm_policy_group_id='policy')
            return WebToolsRuntimeSettings(candidates=(WebToolPolicyCandidate('first', 'provider', 'binding'),))

        def resolve(*_ids):
            check_worker('registry')
            loop.call_soon_threadsafe(entered.set)
            try:
                assert release.wait(5), 'independent loop work could not release the query'
                if not cancel:
                    raise KeyError('catalog-probe')
                # This value can be returned after caller cancellation; no provider call may follow.
                return SimpleNamespace(candidates=(), api_format='openai_responses')
            finally:
                loop.call_soon_threadsafe(finished.set)

        repository = SimpleNamespace(get_settings=settings)
        gateway = SimpleNamespace(resolve_execution_policy=resolve, resolve_provider_model=resolve)
        if operation == 'image':
            service = ImageGenerationService(settings_repository=repository, llm_registry_gateway=gateway,
                                             file_resource_service=transport, llm_request_service=transport,
                                             images_client=transport)
            pending = service.generate_image(ImageGenerationRequest('test'))
        else:
            service = WebToolsService(settings_repository=repository, llm_registry_gateway=gateway,
                                      llm_request_service=transport)
            pending = (service.web_search(WebSearchRequest('test')) if operation == 'search'
                       else service.read_url_context(ReadUrlContextRequest('https://example.invalid/')))

        caller = asyncio.create_task(pending)

        async def unrelated_task():
            await entered.wait()
            if cancel:
                caller.cancel()  # do not release the physical read to make cancellation succeed
            else:
                release.set()

        peer = asyncio.create_task(unrelated_task())
        try:
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(caller, 5)
                assert not release.is_set()
            else:
                with pytest.raises(KeyError, match='catalog-probe'):
                    await asyncio.wait_for(caller, 5)
            assert peer.done() and not peer.cancelled()
            assert calls == ['settings', 'registry']
        finally:
            release.set()
            peer.cancel()
            await asyncio.gather(peer, return_exceptions=True)
            if entered.is_set():
                await asyncio.wait_for(finished.wait(), 5)
        assert transport.mock_calls == []

    asyncio.run(scenario())
