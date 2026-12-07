import asyncio
import json
from copy import deepcopy
from types import SimpleNamespace
from typing import Any, Literal

import httpx
import pytest
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from agent_runtime.conversation_message.message.gemini_protocol import GeminiRenderResult
from agent_runtime.llm_client import llm_protocol_clients
from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_CODEX_RESPONSES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.tool._global_registry import get_global_repository
from agent_runtime.tool.infrastructure._pydantic_model_builder import build_pydantic_model
from agent_runtime.tool.infrastructure.claude_schema_generator import ClaudeSchemaGenerator
from agent_runtime.tool.infrastructure.gemini_schema_generator import GeminiSchemaGenerator
from agent_runtime.tool.infrastructure.openai_responses_schema_generator import (
    CodexResponsesSchemaGenerator,
    OpenAIResponsesSchemaGenerator,
)
from agent_runtime.tool.infrastructure.openai_schema_generator import (
    OpenAIChatCompletionsSchemaGenerator,
)
from agent_runtime.tool.infrastructure.zhipu_schema_generator import (
    ZhipuChatCompletionsSchemaGenerator,
)
from agent_runtime.tool.local_tool_definition import LocalToolDefinition
from agent_runtime.tool.local_tool_factory import LocalToolFactory


EXPECTED_TOOL_SCHEMA_PLATFORMS = {
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_CODEX_RESPONSES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
}


def _walk_keys(value):
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _walk_keys(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk_keys(item)


def _parameters_for_platform(platform: str, schema: dict):
    if platform == API_FORMAT_ANTHROPIC_MESSAGES:
        return schema["input_schema"]
    if platform == API_FORMAT_GEMINI_GENERATE_CONTENT:
        return schema["parametersJsonSchema"]
    if platform in {API_FORMAT_OPENAI_CHAT_COMPLETIONS, API_FORMAT_ZHIPU_CHAT_COMPLETIONS}:
        return schema["function"]["parameters"]
    return schema["parameters"]


def test_local_tool_schemas_strip_pydantic_title_for_all_llm_providers():
    gateway = LocalToolFactory.create()

    schemas = gateway.get_tool("fail_task").schemas

    assert set(schemas) == EXPECTED_TOOL_SCHEMA_PLATFORMS
    for platform, schema in schemas.items():
        assert "title" not in set(_walk_keys(schema)), f"{platform} schema still exposes title: {json.dumps(schema, ensure_ascii=False)}"

        parameters = _parameters_for_platform(platform, schema)
        assert parameters["type"].lower() == "object"
        assert parameters["required"] == ["reason"]
        assert set(parameters["properties"]) == {"reason"}
        assert parameters["properties"]["reason"]["type"].lower() == "string"
        assert "description" in parameters["properties"]["reason"]


def test_focus_schema_preserves_title_property_while_stripping_metadata_titles():
    gateway = LocalToolFactory.create()

    schemas = gateway.get_tool("focus").schemas

    assert set(schemas) == EXPECTED_TOOL_SCHEMA_PLATFORMS
    for platform, schema in schemas.items():
        parameters = _parameters_for_platform(platform, schema)
        assert parameters["type"].lower() == "object"
        assert "title" in parameters["required"], f"{platform} required missing title"
        assert "title" in parameters["properties"], f"{platform} properties missing title"
        title_prop = parameters["properties"]["title"]
        assert "type" in title_prop or any(item.get("type", "").lower() == "string" for item in title_prop.get("anyOf", []))
        assert "title" not in title_prop, f"{platform} title property should not expose metadata title"


class _ChildRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    summary: str = Field(description="Child summary.", min_length=1, max_length=20)


class _NestedRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    child: _ChildRequest
    children: list[_ChildRequest] = Field(min_length=1, max_length=3)
    choice: _ChildRequest | str | None
    kind: Literal["fixed"]
    labels: dict[str, str]
    limit: int = Field(default=2, ge=1, le=5)


_PAYLOAD = {
    "additionalProperties": False,
    "additional_properties": {"additionalProperties": True},
    "items": [{"additional_properties": False}],
}


class _BusinessNamesRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    additionalProperties: str
    additional_properties: _ChildRequest
    payload: dict[str, Any] = Field(
        default=_PAYLOAD,
        json_schema_extra={"example": _PAYLOAD},
    )


def _nested_tool(request: _NestedRequest) -> None:
    raise AssertionError("Schema generation must not execute the tool.")


def _business_names_tool(request: _BusinessNamesRequest) -> None:
    raise AssertionError("Schema generation must not execute the tool.")


def _tool_definition(fn=_nested_tool) -> LocalToolDefinition:
    return LocalToolDefinition(
        tool_name="schema_regression",
        description="Schema regression tool.",
        fn=fn,
    )


def _schema_nodes(schema, path="parametersJsonSchema"):
    """Visit schema positions, never business names or default/example dictionaries."""
    yield path, schema
    for name, child in (schema.get("properties") or {}).items():
        yield from _schema_nodes(child, f"{path}.properties.{name}")
    for key in ("items", "additionalProperties"):
        if isinstance(schema.get(key), dict):
            yield from _schema_nodes(schema[key], f"{path}.{key}")
    for index, child in enumerate(schema.get("anyOf") or []):
        yield from _schema_nodes(child, f"{path}.anyOf[{index}]")


def _gemini_schema_violations(schema):
    violations = []
    if set(schema) != {"name", "description", "parametersJsonSchema"}:
        violations.append("declaration must use parametersJsonSchema as its only parameter carrier")
    if "parametersJsonSchema" not in schema:
        return violations
    legacy_keys = {
        "additional_properties", "any_of", "min_length", "max_length",
        "min_items", "max_items", "$defs", "$ref", "const", "title",
    }
    for path, node in _schema_nodes(schema["parametersJsonSchema"]):
        violations.extend(f"{path}.{key}" for key in sorted(legacy_keys.intersection(node)))
        if "type" in node and node["type"] not in {
            "object", "array", "string", "integer", "number", "boolean", "null",
        }:
            violations.append(f"{path}.type={node['type']!r}")
    return violations


def test_generation_wraps_standard_pydantic_schema_without_sdk_conversion():
    def simple_tool(request: _ChildRequest) -> None:
        raise AssertionError("Schema generation must not execute the tool.")

    source = _ChildRequest.model_json_schema()
    schema = GeminiSchemaGenerator().generate(_tool_definition(simple_tool))

    assert schema == {
        "name": "schema_regression",
        "description": "Schema regression tool.",
        "parametersJsonSchema": source,
    }
    assert "parameters" not in schema
    assert "parameters_json_schema" not in schema
    assert schema["parametersJsonSchema"]["additionalProperties"] is False


def test_generation_preserves_standard_constraints_and_nested_schema():
    schema = GeminiSchemaGenerator().generate(_tool_definition())
    parameters = schema["parametersJsonSchema"]

    assert schema["name"] == "schema_regression"
    assert schema["description"] == "Schema regression tool."
    assert set(schema) == {"name", "description", "parametersJsonSchema"}
    assert parameters["type"] == "object"
    assert parameters["additionalProperties"] is False
    assert parameters["required"] == ["child", "children", "choice", "kind", "labels"]
    properties = parameters["properties"]
    for child in (
        properties["child"],
        properties["children"]["items"],
        properties["choice"]["anyOf"][0],
    ):
        assert child["type"] == "object"
        assert child["additionalProperties"] is False
        assert child["required"] == ["summary"]
        assert child["properties"]["summary"]["type"] == "string"
        assert child["properties"]["summary"]["description"] == "Child summary."
        assert child["properties"]["summary"]["minLength"] == 1
        assert child["properties"]["summary"]["maxLength"] == 20
    assert properties["children"]["type"] == "array"
    assert properties["children"]["minItems"] == 1
    assert properties["children"]["maxItems"] == 3
    assert properties["choice"]["anyOf"][1]["type"] == "string"
    assert properties["choice"]["anyOf"][2]["type"] == "null"
    assert properties["kind"]["enum"] == ["fixed"]
    assert properties["limit"]["default"] == 2
    assert properties["limit"]["minimum"] == 1
    assert properties["limit"]["maximum"] == 5
    assert properties["labels"]["type"] == "object"
    assert properties["labels"]["additionalProperties"] == {"type": "string"}
    for path, node in _schema_nodes(parameters):
        assert not {"$defs", "$ref", "const"}.intersection(node), path


def test_generation_preserves_business_names_required_default_and_example():
    schema = GeminiSchemaGenerator().generate(_tool_definition(_business_names_tool))
    parameters = schema["parametersJsonSchema"]
    properties = parameters["properties"]

    assert parameters["additionalProperties"] is False
    assert parameters["required"] == ["additionalProperties", "additional_properties"]
    assert properties["additionalProperties"]["type"] == "string"
    assert properties["additional_properties"]["type"] == "object"
    assert properties["additional_properties"]["additionalProperties"] is False
    assert properties["additional_properties"]["required"] == ["summary"]
    assert properties["payload"]["additionalProperties"] is True
    assert properties["payload"]["default"] == _PAYLOAD
    assert properties["payload"]["example"] == _PAYLOAD


@pytest.mark.parametrize("restriction", [False, True, {"type": "string"}])
def test_generation_preserves_standard_additional_properties_values_and_input(
    restriction, monkeypatch
):
    source = {
        "type": "object",
        "additionalProperties": restriction,
        "properties": {
            "additionalProperties": {"type": "string", "minLength": 1},
            "additional_properties": {"type": "array", "items": {"type": "string"}},
            "choice": {"anyOf": [{"type": "string"}, {"type": "null"}]},
        },
        "required": ["additionalProperties", "additional_properties", "choice"],
        "default": deepcopy(_PAYLOAD),
        "example": deepcopy(_PAYLOAD),
        "examples": [deepcopy(_PAYLOAD)],
    }
    before = deepcopy(source)
    monkeypatch.setattr(
        "agent_runtime.tool.infrastructure.gemini_schema_generator.build_pydantic_model",
        lambda fn: SimpleNamespace(model_json_schema=lambda: source),
    )

    schema = GeminiSchemaGenerator().generate(_tool_definition())

    assert schema["parametersJsonSchema"] == before
    assert source == before


@pytest.mark.parametrize(
    "generator",
    [
        OpenAIChatCompletionsSchemaGenerator(),
        OpenAIResponsesSchemaGenerator(),
        CodexResponsesSchemaGenerator(),
        ClaudeSchemaGenerator(),
        ZhipuChatCompletionsSchemaGenerator(),
    ],
    ids=lambda generator: generator.platform,
)
def test_other_protocols_keep_additional_properties_constraints(generator):
    schema = generator.generate(_tool_definition())
    if "function" in schema:
        parameters = schema["function"]["parameters"]
    else:
        parameters = schema.get("parameters", schema.get("input_schema"))

    assert parameters["additionalProperties"] is False
    assert _NestedRequest.model_config["extra"] == "forbid"
    assert _ChildRequest.model_config["extra"] == "forbid"
    with pytest.raises(ValidationError, match="extra_forbidden"):
        _ChildRequest.model_validate({"summary": "valid", "unknown": "rejected"})


def test_factory_caches_gemini_json_schema_and_keeps_other_protocols_unchanged():
    gateway = LocalToolFactory.create()
    schemas = gateway.get_tool("message_user").schemas
    parameters = schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]["parametersJsonSchema"]

    assert _gemini_schema_violations(schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]) == []
    assert parameters["additionalProperties"] is False
    for path, node in _schema_nodes(parameters):
        assert "title" not in node, path
    assert gateway.get_tool("message_user").schemas == schemas
    for platform, schema in schemas.items():
        if platform == API_FORMAT_GEMINI_GENERATE_CONTENT:
            continue
        if "function" in schema:
            other_parameters = schema["function"]["parameters"]
        else:
            other_parameters = schema.get("parameters", schema.get("input_schema"))
        assert other_parameters["additionalProperties"] is False, platform


def test_all_registered_gemini_tools_use_standard_json_schema():
    gateway = LocalToolFactory.create()
    definitions = get_global_repository().list_all()
    assert definitions
    failures = {}
    for definition in definitions:
        schema = gateway.get_tool(definition.tool_name).schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]
        violations = _gemini_schema_violations(schema)
        if violations:
            failures[definition.tool_name] = violations
        parameters = schema["parametersJsonSchema"]
        source = build_pydantic_model(definition.fn).model_json_schema()
        assert set(parameters.get("properties", {})) == set(source.get("properties", {})), definition.tool_name
        assert parameters.get("required", []) == source.get("required", []), definition.tool_name
        assert parameters.get("additionalProperties") == source.get("additionalProperties"), definition.tool_name

    print(f"Scanned {len(definitions)} registered Gemini JSON Schema declarations; violations={failures}")
    assert failures == {}


def _capture_gemini_http_body(monkeypatch, tools, request_params=None):
    """Keep the real client, _post_json and JSON serialization; replace only HTTP I/O."""
    captured = []
    response_body = {
        "candidates": [{"content": {"role": "model", "parts": [{"text": "offline ok"}]}}],
    }

    def handle(request):
        assert request.method == "POST"
        assert str(request.url) == "https://gemini.invalid/v1beta/models/schema-test:generateContent"
        assert isinstance(request.content, bytes)
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json=response_body)

    async_client = httpx.AsyncClient
    transport = httpx.MockTransport(handle)
    monkeypatch.setattr(
        llm_protocol_clients.httpx,
        "AsyncClient",
        lambda **kwargs: async_client(transport=transport, **kwargs),
    )
    result = asyncio.run(
        llm_protocol_clients.GeminiGenerateContentProtocolClient().request(
            resolved_model=SimpleNamespace(
                model_alias="schema-test",
                api_base_url="https://gemini.invalid",
                custom_headers={},
            ),
            rendered_messages=GeminiRenderResult(
                contents=[{"role": "user", "parts": [{"text": "Validate tool declarations."}]}],
            ),
            system_prompt=None,
            tools=tuple(tools),
            request_params=request_params or {},
            api_key=None,
        )
    )
    assert result == response_body
    assert len(captured) == 1
    return captured[0]


def test_gemini_protocol_sends_cached_standard_json_schema_as_raw_http_json(monkeypatch):
    gateway = LocalToolFactory.create()
    definitions = get_global_repository().list_all()
    schemas = [
        gateway.get_tool(definition.tool_name).schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]
        for definition in definitions
    ]
    before = deepcopy(schemas)

    body = _capture_gemini_http_body(monkeypatch, schemas)
    assert set(body["tools"][0]) == {"function_declarations"}
    assert "functionDeclarations" not in body["tools"][0]
    declarations = body["tools"][0]["function_declarations"]

    assert declarations == before
    assert schemas == before
    assert len(declarations) == len(definitions)
    for declaration in declarations:
        assert _gemini_schema_violations(declaration) == []
    by_name = {declaration["name"]: declaration for declaration in declarations}
    end_task_parameters = by_name["end_task"]["parametersJsonSchema"]
    assert end_task_parameters["type"] == "object"
    assert end_task_parameters["additionalProperties"] is False
    assert end_task_parameters["properties"]["summary"]["minLength"] == 1
    options = by_name["message_user"]["parametersJsonSchema"]["properties"]["options"]
    assert options["type"] == "array"
    assert options["items"]["additionalProperties"] is False
    assert options["items"]["properties"]["description"]["anyOf"] == [
        {"type": "string"}, {"type": "null"},
    ]
    print(
        f"Captured {len(declarations)} declarations at the offline HTTP transport; "
        "tools[0].function_declarations uses parametersJsonSchema; "
        "type=object, additionalProperties=false, summary.minLength=1, nested anyOf retained"
    )


def test_gemini_protocol_preserves_business_fields_and_example_data_in_http_json(monkeypatch):
    schema = GeminiSchemaGenerator().generate(_tool_definition(_business_names_tool))

    body = _capture_gemini_http_body(monkeypatch, [schema])
    assert set(body["tools"][0]) == {"function_declarations"}
    assert "functionDeclarations" not in body["tools"][0]
    declaration = body["tools"][0]["function_declarations"][0]

    assert declaration == schema
    assert set(declaration) == {"name", "description", "parametersJsonSchema"}
    parameters = declaration["parametersJsonSchema"]
    assert parameters["required"] == ["additionalProperties", "additional_properties"]
    assert parameters["properties"]["additional_properties"]["additionalProperties"] is False
    assert parameters["properties"]["payload"]["default"] == _PAYLOAD
    assert parameters["properties"]["payload"]["example"] == _PAYLOAD


@pytest.mark.parametrize("declarations_key", ["function_declarations", "functionDeclarations"])
def test_gemini_protocol_rejects_request_tools_override(monkeypatch, declarations_key):
    generated = GeminiSchemaGenerator().generate(_tool_definition())
    override = [{declarations_key: [{
        "name": "explicit_override",
        "parametersJsonSchema": {"type": "object", "properties": {}},
    }]}]

    with pytest.raises(ValueError, match="exactly one resolved source"):
        _capture_gemini_http_body(monkeypatch, [generated], {"tools": override})


def test_schema_cache_refresh_failure_never_accepts_stale_schema():
    from dataclasses import replace
    from unittest.mock import Mock
    from agent_runtime.tool.tool_schema_cache import ToolSchemaCache
    cache = ToolSchemaCache()
    generator = SimpleNamespace(platform='test', generate=Mock(side_effect=lambda definition: {
        'name': definition.tool_name, 'description': definition.description,
    }))
    cache.register_generator(generator)
    original = _tool_definition()
    first = cache.get_schema(original, 'test')
    first['description'] = 'caller mutation'
    assert cache.get_schema(original, 'test')['description'] == original.description
    edited = replace(original, description='updated')
    generator.generate.side_effect = ValueError('schema error')
    for _ in range(2):
        with pytest.raises(ValueError, match='schema error'):
            cache.get_schema(edited, 'test')
    generator.generate.side_effect = lambda definition: {'name':definition.tool_name,'description':definition.description}
    assert cache.get_schema(edited, 'test')['description'] == 'updated'


@pytest.mark.asyncio
async def test_create_subagent_schema_excludes_internal_llm_policy_fields():
    gateway = LocalToolFactory.create()

    schemas = gateway.get_tool("create_subagent").schemas

    assert set(schemas) == EXPECTED_TOOL_SCHEMA_PLATFORMS
    for platform, schema in schemas.items():
        parameters = _parameters_for_platform(platform, schema)
        assert "llm_policy_group_id" not in parameters["properties"], f"{platform} exposed llm_policy_group_id"
        assert "llm_policy_group_id" not in parameters.get("required", []), f"{platform} required llm_policy_group_id"
        assert "llm_provider_id" not in parameters["properties"]
        assert "llm_model_binding_id" not in parameters["properties"]

    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    rejected = await gateway.execute_tool(
        ToolExecuteRequest(
            tool_name="create_subagent",
            params={
                "call_id": "c1",
                "problem_id": "P1",
                "agent_definition_id": "child-agent",
                "llm_policy_group_id": "internal-policy",
            },
            agent_instance_id="agent-instance-root",
        )
    )
    assert rejected.success is False
    assert rejected.error_code == "ValidationError"
    assert "llm_policy_group_id" in (rejected.error_message or "")


def test_message_user_schema_explains_html_image_and_file_uris():
    gateway = LocalToolFactory.create()
    tool = gateway.get_tool("message_user")
    schemas = tool.schemas

    assert set(schemas) == EXPECTED_TOOL_SCHEMA_PLATFORMS
    for platform, schema in schemas.items():
        parameters = _parameters_for_platform(platform, schema)
        text_format_desc = parameters["properties"]["text_format"]["description"]
        assert "<img src=\"...\"" in text_format_desc, platform
        assert "file:///" in text_format_desc, platform
        assert "figure" in text_format_desc, platform
        assert "暂不支持 video" in text_format_desc, platform
    assert "<img src=\"...\"" in tool.description
    assert "file:///" in tool.description
