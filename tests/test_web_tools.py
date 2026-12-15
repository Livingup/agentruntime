import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey, LlmRetryPolicy
from agent_runtime.web_tools.adapters import (
    WEB_PROTOCOL_DEEPSEEK_DIRECT,
    ZhipuWebNativeToolAdapter,
    build_read_url_user_prompt,
    build_web_search_user_prompt,
    build_web_tool_system_prompt,
    list_official_web_protocols,
    resolve_official_web_protocol,
)
from agent_runtime.web_tools.models import (
    ReadUrlContextRequest,
    WebSearchRequest,
    WebToolPolicyCandidate,
    WebToolsRuntimeSettings,
)
from agent_runtime.web_tools.service import (
    WebToolsService,
    _build_deepseek_tool_endpoint,
    _build_deepseek_tool_payload,
    _clean_trailing_url_punct,
    _enrich_sources,
    _extract_markdown_images,
    _extract_raw_sources_and_images,
    _is_image_url,
    _normalize_image_url,
    _parse_result_data,
    _render_html_document,
    _render_images,
)


def test_build_web_search_user_prompt():
    req1 = WebSearchRequest(query="Donald Trump official biography")
    assert build_web_search_user_prompt(req1) == "Donald Trump official biography"

    req2 = WebSearchRequest(
        query="Donald Trump portrait",
        allowed_domains=("commons.wikimedia.org", "whitehouse.gov"),
        blocked_domains=("bad.com",),
        recency="past_month",
    )
    prompt = build_web_search_user_prompt(req2)
    assert "Donald Trump portrait" in prompt
    assert "Allowed domains: commons.wikimedia.org, whitehouse.gov" in prompt
    assert "Blocked domains: bad.com" in prompt
    assert "Recency: past_month" in prompt


def test_build_read_url_user_prompt():
    req1 = ReadUrlContextRequest(url="https://example.com/page")
    assert "https://example.com/page" in build_read_url_user_prompt(req1)

    req2 = ReadUrlContextRequest(url="https://example.com/page", question="What is the release date?")
    prompt = build_read_url_user_prompt(req2)
    assert "https://example.com/page" in prompt
    assert "What is the release date?" in prompt


def test_is_image_url():
    assert _is_image_url("https://example.com/photo.jpg") is True
    assert _is_image_url("https://example.com/photo.PNG?w=800") is True
    assert _is_image_url("https://example.com/photo.webp#anchor") is True
    assert _is_image_url("https://upload.wikimedia.org/wikipedia/commons/1/16/Trump.jpg") is True
    assert _is_image_url("https://example.com/article.html") is False
    assert _is_image_url("") is False


def test_clean_trailing_url_punct():
    assert _clean_trailing_url_punct("https://example.com/image.jpg.") == "https://example.com/image.jpg"
    assert _clean_trailing_url_punct("https://example.com/image.jpg,") == "https://example.com/image.jpg"
    # Balanced parentheses preserved
    assert _clean_trailing_url_punct("https://example.com/Trump_(2025).jpg") == "https://example.com/Trump_(2025).jpg"
    # Unbalanced closing parenthesis stripped
    assert _clean_trailing_url_punct("https://example.com/image.jpg)") == "https://example.com/image.jpg"


def test_extract_raw_sources_and_images_from_responses_api():
    raw_response = {
        "output": [
            {
                "type": "web_search_call",
                "action": {
                    "type": "search",
                    "query": "Donald Trump portrait",
                },
            },
            {
                "type": "web_search_call",
                "action": {
                    "type": "open_page",
                    "url": "https://whitehouse.gov/trump.png",
                },
            },
            {
                "type": "message",
                "content": [
                    {
                        "type": "output_text",
                        "text": "Found portrait.",
                        "annotations": [
                            {
                                "type": "url_citation",
                                "title": "White House Portrait.png",
                                "url": "https://whitehouse.gov/portrait.png",
                            },
                            {
                                "type": "url_citation",
                                "title": "White House Bio",
                                "url": "https://whitehouse.gov/bio",
                            },
                        ],
                    }
                ],
            },
        ]
    }
    sources, images = _extract_raw_sources_and_images(raw_response)
    assert len(sources) == 3
    source_urls = {s["url"] for s in sources}
    assert "https://whitehouse.gov/trump.png" in source_urls
    assert "https://whitehouse.gov/portrait.png" in source_urls
    assert "https://whitehouse.gov/bio" in source_urls

    assert len(images) == 2
    image_urls = {img["url"] for img in images}
    assert "https://whitehouse.gov/trump.png" in image_urls
    assert "https://whitehouse.gov/portrait.png" in image_urls


def test_extract_markdown_images_and_links():
    text = (
        "Here are the images:\n"
        "![Markdown Image](https://example.com/img1.png)\n"
        "Check [Link Image](https://example.com/img2.jpg) for details.\n"
        "Direct link: https://example.com/img3.webp\n"
        "Normal link: [Webpage](https://example.com/page.html)\n"
    )
    images = _extract_markdown_images(text)
    assert len(images) == 3
    image_urls = [img["url"] for img in images]
    assert "https://example.com/img1.png" in image_urls
    assert "https://example.com/img2.jpg" in image_urls
    assert "https://example.com/img3.webp" in image_urls


def test_enrich_sources_and_render_html():
    raw_response = {
        "output": [
            {
                "type": "message",
                "content": [
                    {
                        "type": "output_text",
                        "annotations": [
                            {
                                "type": "url_citation",
                                "title": "Official Bio",
                                "url": "https://whitehouse.gov/bio",
                            }
                        ],
                    }
                ],
            }
        ]
    }
    raw_content = (
        "President biography text.\n\n"
        "- High-res photo: https://upload.wikimedia.org/photo.jpg\n"
        "- Source: [White House](https://whitehouse.gov/bio)\n"
    )
    data = _parse_result_data(raw_content)
    _enrich_sources(data, raw_response, raw_content=raw_content)

    assert len(data["images"]) >= 1
    assert data["images"][0]["url"] == "https://upload.wikimedia.org/photo.jpg"
    assert len(data["citations"]) >= 1

    req = WebSearchRequest(query="Donald Trump")
    html_content = _render_html_document("web_search", req, data)
    assert "<article>" in html_content
    assert "<h2>Summary</h2>" in html_content
    assert "<h2>Images</h2>" in html_content
    assert '<img src="https://upload.wikimedia.org/photo.jpg"' in html_content
    assert 'referrerpolicy="no-referrer"' in html_content
    assert "<h2>Sources</h2>" in html_content


def test_normalize_image_url():
    wiki_commons = "https://commons.wikimedia.org/wiki/File:Donald_Trump_official_portrait.jpg"
    assert _normalize_image_url(wiki_commons) == "https://commons.wikimedia.org/wiki/Special:FilePath/Donald_Trump_official_portrait.jpg"

    wikipedia = "https://en.wikipedia.org/wiki/File:Example_Photo.png?lang=en"
    assert _normalize_image_url(wikipedia) == "https://en.wikipedia.org/wiki/Special:FilePath/Example_Photo.png"

    normal_img = "https://example.com/photo.jpg"
    assert _normalize_image_url(normal_img) == "https://example.com/photo.jpg"


def test_render_images_includes_no_referrer():
    images = [
        {
            "url": "https://commons.wikimedia.org/wiki/File:Test_Portrait.jpg",
            "title": "Test Portrait",
            "source_url": "https://commons.wikimedia.org/wiki/File:Test_Portrait.jpg",
        }
    ]
    html_output = _render_images(images)
    assert 'src="https://commons.wikimedia.org/wiki/Special:FilePath/Test_Portrait.jpg"' in html_output
    assert 'referrerpolicy="no-referrer"' in html_output
    assert 'alt="Test Portrait"' in html_output


def test_render_html_document_batch_groups_query_and_results():
    batch_data = {
        "items": [
            {
                "target": "Donald Trump official biography",
                "success": True,
                "summary": "Donald Trump was born in New York...",
                "images": [],
                "key_points": ["45th and 47th President"],
            },
            {
                "target": "Donald Trump official portrait",
                "success": True,
                "summary": "Official portrait from the White House.",
                "images": [
                    {
                        "url": "https://commons.wikimedia.org/wiki/File:Official_portrait.jpg",
                        "title": "White House Portrait",
                    }
                ],
                "key_points": [],
            },
        ],
        "batch": {
            "requested_count": 2,
            "success_count": 2,
        },
        "results": [
            {"title": "White House Bio", "url": "https://whitehouse.gov/bio"},
        ],
        "citations": [
            {"title": "White House Bio", "url": "https://whitehouse.gov/bio"},
        ],
    }
    req = WebSearchRequest(query="Donald Trump official biography", additional_queries=("Donald Trump official portrait",))
    html_content = _render_html_document("web_search", req, batch_data)

    # 1. Header has summary count, not detached query list
    assert '<div class="web-doc-meta">Completed 2/2 queries</div>' in html_content
    assert "<dt>Query</dt>" not in html_content
    assert "style=" not in html_content

    # 2. Item 1 has its query as header and its summary text right below
    assert "<h2>1. Donald Trump official biography</h2>" in html_content
    assert '<div class="web-doc-markdown"><p>Donald Trump was born in New York...</p></div>' in html_content
    assert "45th and 47th President" in html_content

    # 3. Item 2 has its query as header, its summary text, and its portrait image right below
    assert "<h2>2. Donald Trump official portrait</h2>" in html_content
    assert "Official portrait from the White House." in html_content
    assert '<img src="https://commons.wikimedia.org/wiki/Special:FilePath/Official_portrait.jpg"' in html_content
    assert 'referrerpolicy="no-referrer"' in html_content

    # 4. Global sources in footer
    assert "<footer>" in html_content
    assert "<h2>Sources</h2>" in html_content
    assert "https://whitehouse.gov/bio" in html_content


def test_official_web_protocols_registry_and_validation() -> None:
    protocols = list_official_web_protocols()
    assert [p.id for p in protocols] == [
        API_FORMAT_OPENAI_RESPONSES,
        WEB_PROTOCOL_DEEPSEEK_DIRECT,
        API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
        API_FORMAT_GEMINI_GENERATE_CONTENT,
        API_FORMAT_ANTHROPIC_MESSAGES,
    ]
    assert resolve_official_web_protocol(WEB_PROTOCOL_DEEPSEEK_DIRECT, API_FORMAT_OPENAI_CHAT_COMPLETIONS).mode == "deepseek_direct_api"
    assert resolve_official_web_protocol(None, API_FORMAT_OPENAI_RESPONSES).id == API_FORMAT_OPENAI_RESPONSES

    with pytest.raises(ValueError, match="不支持自动映射"):
        resolve_official_web_protocol(None, API_FORMAT_OPENAI_CHAT_COMPLETIONS)

    with pytest.raises(ValueError, match="不支持模型的"):
        resolve_official_web_protocol(API_FORMAT_ZHIPU_CHAT_COMPLETIONS, API_FORMAT_OPENAI_RESPONSES)


def test_zhipu_adapter_uses_compatible_params_and_extracts_top_level_results() -> None:
    overrides = ZhipuWebNativeToolAdapter().build_request_overrides(
        operation="web_search",
        request=WebSearchRequest(query="Python 3", max_results=3, allowed_domains=("python.org",)),
    )
    ws_cfg = overrides["tools"][0]["web_search"]
    assert ws_cfg == {"enable": True, "search_result": True}
    assert "search_domain_filter" not in ws_cfg
    assert "search_engine" not in ws_cfg
    assert "require_search" not in ws_cfg

    from agent_runtime.llm_client.llm_protocol_clients import _aggregate_chat_completions_sse

    sse_text = (
        'data: {"id":"req_1","choices":[{"index":0,"delta":{"role":"assistant","content":"Python 3.14"}}],'
        '"web_search":[{"title":"Python.org","link":"https://www.python.org/","content":"Welcome"}]}\n\n'
        'data: {"id":"req_1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
        'data: [DONE]\n\n'
    )
    aggregated = _aggregate_chat_completions_sse(sse_text)
    assert isinstance(aggregated.get("web_search"), list)
    assert len(aggregated["web_search"]) == 1
    assert aggregated["web_search"][0]["link"] == "https://www.python.org/"

    sources, images = _extract_raw_sources_and_images(
        {
            "web_search": [
                {
                    "title": "Python.org",
                    "link": "https://www.python.org/",
                    "content": "Welcome to Python.org",
                    "media": "Python",
                    "publish_date": "2026-10-01",
                    "icon": "https://www.python.org/favicon.png",
                }
            ]
        }
    )
    assert len(sources) == 1
    assert sources[0]["url"] == "https://www.python.org/"
    assert sources[0]["title"] == "Python.org"
    assert sources[0]["source"] == "Python"
    assert images == []


def test_deepseek_endpoint_and_payload_helpers() -> None:
    assert _build_deepseek_tool_endpoint("https://api.deepseek.com", "web_search") == "https://api.deepseek.com/v1/tools/search"
    assert _build_deepseek_tool_endpoint("https://api.deepseek.com/v1", "web_search") == "https://api.deepseek.com/v1/tools/search"
    assert _build_deepseek_tool_endpoint("https://api.deepseek.com/anthropic", "read_url_context") == "https://api.deepseek.com/v1/tools/fetch"

    long_query = "a" * 200
    payload = _build_deepseek_tool_payload(
        "web_search",
        WebSearchRequest(query=long_query, max_results=5, allowed_domains=("python.org",)),
    )
    assert len(payload["query"]) == 128
    assert payload["count"] == 5

    fetch_payload = _build_deepseek_tool_payload("read_url_context", ReadUrlContextRequest(url="https://python.org"))
    assert fetch_payload == {"url": "https://python.org"}


@pytest.mark.asyncio
async def test_web_tools_service_executes_deepseek_direct_with_key_rotation(monkeypatch) -> None:
    calls: list[tuple[str, dict, str]] = []

    class _FakeResp:
        def __init__(self, status_code: int, body: dict | str) -> None:
            self.status_code = status_code
            self._body = body
            self.text = body if isinstance(body, str) else json.dumps(body)

        def json(self) -> dict:
            assert isinstance(self._body, dict)
            return self._body

    class _FakeAsyncClient:
        def __init__(self, **kwargs) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url: str, *, json: dict, headers: dict):
            calls.append((url, json, headers["Authorization"]))
            if headers["Authorization"] == "Bearer bad-key":
                return _FakeResp(500, "upstream hiccup")
            if url.endswith("/v1/tools/search"):
                return _FakeResp(
                    200,
                    {
                        "results": [
                            {
                                "title": "Python Downloads",
                                "url": "https://www.python.org/downloads/",
                                "snippet": "Latest Python releases",
                                "summary": "Download the latest release from Python.org.",
                                "site_name": "Python.org",
                                "date": "2026-10-01",
                            }
                        ]
                    },
                )
            return _FakeResp(200, {"content": "# Python Downloads\n\nDownload ![logo](https://www.python.org/logo.png)"})

    async def _fake_ssl(**kwargs):
        return True

    monkeypatch.setattr("agent_runtime.web_tools.service.httpx.AsyncClient", _FakeAsyncClient)
    monkeypatch.setattr("agent_runtime.web_tools.service.get_shared_httpx_ssl_context", _fake_ssl)

    resolved = ResolvedLlmProviderModel(
        provider_id="deepseek",
        binding_id="deepseek-chat",
        model_id="deepseek-v4-flash",
        model_alias="deepseek-chat",
        api_format=API_FORMAT_OPENAI_CHAT_COMPLETIONS,
        sdk_platform="openai",
        api_base_url="https://api.deepseek.com",
        api_keys=(LlmApiKey(key="bad-key", name="k1"), LlmApiKey(key="good-key", name="k2")),
        custom_headers={},
        retry=LlmRetryPolicy(),
        tool_choice=None,
        thinking=None,
        custom_request_params=None,
        context_window=128000,
        max_output_tokens=8192,
        compression_threshold=100000,
        supports_tool_calling=True,
        supports_structured_output=False,
        supported_input_modalities=("text",),
    )
    settings_repo = MagicMock()
    settings_repo.get_settings.return_value = WebToolsRuntimeSettings(
        candidates=(
            WebToolPolicyCandidate(
                id="web_ds",
                provider_id="deepseek",
                model_binding_id="deepseek-chat",
                enabled=True,
                protocol_id=WEB_PROTOCOL_DEEPSEEK_DIRECT,
            ),
        )
    )
    reg_gw = MagicMock()
    reg_gw.resolve_provider_model.return_value = resolved
    svc = WebToolsService(
        settings_repository=settings_repo,
        llm_registry_gateway=reg_gw,
        llm_request_service=MagicMock(),
    )

    search_res = await svc.web_search(WebSearchRequest(query="Python official website", max_results=3))
    assert search_res.protocol_id == WEB_PROTOCOL_DEEPSEEK_DIRECT
    assert search_res.attempt_count == 2
    assert search_res.api_key_index == 1
    assert search_res.data["results"][0]["url"] == "https://www.python.org/downloads/"
    assert calls[0][0] == "https://api.deepseek.com/v1/tools/search"

    fetch_res = await svc.read_url_context(ReadUrlContextRequest(url="https://www.python.org/downloads/"))
    assert fetch_res.protocol_id == WEB_PROTOCOL_DEEPSEEK_DIRECT
    assert "Python Downloads" in fetch_res.data["summary"]
    assert fetch_res.data["images"][0]["url"] == "https://www.python.org/logo.png"
    assert calls[-1][0] == "https://api.deepseek.com/v1/tools/fetch"


def test_render_html_document_renders_markdown_blocks_safely() -> None:
    from agent_runtime.web_tools.markdown_renderer import render_markdown_blocks

    # Exact Doc-to-LoRA pattern: headings immediately following paragraphs without blank lines,
    # bare URLs, hashtags, underscore identifiers, GFM tables, lists, blockquotes, fenced code, and XSS
    doc_to_lora_markdown = (
        "# Doc-to-LoRA: Learning to Instantly Internalize Contexts\n"
        "Rujikorn Charakorn · Edoardo Cetin\n"
        "### Abstract\n"
        "Code is at https://github.com/SakanaAI/doc-to-lora.\n"
        "Support #GivingTuesday on [Wikipedia (2026)](https://en.wikipedia.org/wiki/Doc_(demo)).\n"
        "Identifiers like web_search, set_adapter, doc_to_lora, A_{s} keep underscores.\n"
        "### Lay Summary\n"
        "#### Details\n"
        "###### Deep Heading\n"
        "- **Item 1** and *Item 2*\n"
        "- [x] Verified task\n"
        "1. First ordered\n"
        "> Quoted *evidence* with `inline_code`\n\n"
        "| Method | Score |\n"
        "| :--- | ---: |\n"
        "| D2L | 99.1 |\n\n"
        "```python\n"
        "def run_eval(x):\n"
        "    return x < 10\n"
        "```\n"
        "<script>alert(1)</script> [bad](javascript:alert(1))\n"
    )
    rendered = render_markdown_blocks(doc_to_lora_markdown, heading_level_offset=2)
    assert "<h3>Doc-to-LoRA: Learning to Instantly Internalize Contexts</h3>" in rendered
    assert "<h5>Abstract</h5>" in rendered
    assert "<h5>Lay Summary</h5>" in rendered
    assert "<h6>Details</h6>" in rendered
    assert "<h6>Deep Heading</h6>" in rendered
    assert '<a href="https://github.com/SakanaAI/doc-to-lora" target="_blank" rel="noopener noreferrer">https://github.com/SakanaAI/doc-to-lora</a>.' in rendered
    assert '<a href="https://en.wikipedia.org/wiki/Doc_(demo)" target="_blank" rel="noopener noreferrer">Wikipedia (2026)</a>' in rendered
    assert "#GivingTuesday" in rendered
    assert "<h1>GivingTuesday" not in rendered
    assert "<h3>GivingTuesday" not in rendered
    assert "web_search" in rendered and "<em>search" not in rendered
    assert "set_adapter" in rendered
    assert "doc_to_lora" in rendered
    assert "A_{s}" in rendered
    assert "<ul>" in rendered and "<li><strong>Item 1</strong> and <em>Item 2</em></li>" in rendered
    assert "<li>☑ Verified task</li>" in rendered
    assert "<input" not in rendered
    assert "<ol>" in rendered and "<li>First ordered</li>" in rendered
    assert "<blockquote><p>Quoted <em>evidence</em> with <code>inline_code</code></p></blockquote>" in rendered
    assert '<table><thead><tr><th align="left">Method</th><th align="right">Score</th></tr></thead>' in rendered
    assert '<pre><code class="language-python">def run_eval(x):\n    return x &lt; 10</code></pre>' in rendered
    assert "<script>" not in rendered and "&lt;script&gt;alert(1)&lt;/script&gt;" in rendered
    assert "javascript:" not in rendered

    batch_data = {
        "items": [
            {
                "target": "Doc-to-LoRA query",
                "success": True,
                "summary": "# Doc-to-LoRA\n### Abstract\nPaper summary.\n\n---\n\n### Second Source\nMore details.",
                "images": [],
                "key_points": ["**Key** fact with `web_search`"],
            },
            {
                "target": "Failed query",
                "success": False,
                "error_message": "HTTP 404",
            },
        ],
        "batch": {"requested_count": 2, "success_count": 1},
        "results": [{"title": "arXiv", "url": "https://arxiv.org/abs/2602.15902", "snippet": "### Snippet\n**Bold** text"}],
        "citations": [],
    }
    req = WebSearchRequest(query="Doc-to-LoRA query", additional_queries=("Failed query",))
    doc_html = _render_html_document("web_search", req, batch_data)
    assert "style=" not in doc_html
    assert '<div class="web-doc-meta">Completed 1/2 queries</div>' in doc_html
    assert '<div class="web-doc-markdown">' in doc_html
    assert "<h3>Doc-to-LoRA</h3>" in doc_html
    assert "<h5>Abstract</h5>" in doc_html
    assert "<hr />" in doc_html
    assert '<p class="web-doc-error">Failed: HTTP 404</p>' in doc_html
    assert "<strong>Key</strong> fact with <code>web_search</code>" in doc_html
    assert "<h6>Snippet</h6>" in doc_html
    assert "<strong>Bold</strong> text" in doc_html


@pytest.mark.asyncio
async def test_deepseek_direct_multi_results_separated_by_hr(monkeypatch) -> None:
    class _FakeResp:
        status_code = 200
        text = "{}"

        def json(self) -> dict:
            return {
                "results": [
                    {
                        "title": "Result 1",
                        "url": "https://arxiv.org/abs/2602.15902",
                        "summary": "# Paper 1\n### Abstract\nFirst abstract.",
                    },
                    {
                        "title": "Result 2",
                        "url": "https://github.com/SakanaAI/doc-to-lora",
                        "summary": "# Paper 2\n### Abstract\nSecond abstract.",
                    },
                ]
            }

    class _FakeAsyncClient:
        def __init__(self, **kwargs) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url: str, *, json: dict, headers: dict):
            return _FakeResp()

    async def _fake_ssl(**kwargs):
        return True

    monkeypatch.setattr("agent_runtime.web_tools.service.httpx.AsyncClient", _FakeAsyncClient)
    monkeypatch.setattr("agent_runtime.web_tools.service.get_shared_httpx_ssl_context", _fake_ssl)

    resolved = ResolvedLlmProviderModel(
        provider_id="deepseek",
        binding_id="deepseek-chat",
        model_id="deepseek-v4-flash",
        model_alias="deepseek-chat",
        api_format=API_FORMAT_OPENAI_CHAT_COMPLETIONS,
        sdk_platform="openai",
        api_base_url="https://api.deepseek.com",
        api_keys=(LlmApiKey(key="good-key", name="k1"),),
        custom_headers={},
        retry=LlmRetryPolicy(),
        tool_choice=None,
        thinking=None,
        custom_request_params=None,
        context_window=128000,
        max_output_tokens=8192,
        compression_threshold=100000,
        supports_tool_calling=True,
        supports_structured_output=False,
        supported_input_modalities=("text",),
    )
    settings_repo = MagicMock()
    settings_repo.get_settings.return_value = WebToolsRuntimeSettings(
        candidates=(
            WebToolPolicyCandidate(
                id="web_ds",
                provider_id="deepseek",
                model_binding_id="deepseek-chat",
                enabled=True,
                protocol_id=WEB_PROTOCOL_DEEPSEEK_DIRECT,
            ),
        )
    )
    reg_gw = MagicMock()
    reg_gw.resolve_provider_model.return_value = resolved
    svc = WebToolsService(
        settings_repository=settings_repo,
        llm_registry_gateway=reg_gw,
        llm_request_service=MagicMock(),
    )

    res = await svc.web_search(WebSearchRequest(query="Doc-to-LoRA", max_results=3))
    assert "\n\n---\n\n" in res.data["summary"]
    assert "<hr />" in res.content
    assert "<h3>Paper 1</h3>" in res.content
    assert "<h3>Paper 2</h3>" in res.content
    assert "style=" not in res.content

