import json
from copy import deepcopy
from typing import Any, Literal

import pytest
from google.genai import types
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_CODEX_RESPONSES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.tool._global_registry import get_global_repository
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
        assert title_prop["type"].lower() == "string"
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


def _schema_nodes(schema, path="parameters"):
    """Visit schema positions, never business names or default/example dictionaries."""
    yield path, schema
    for name, child in (schema.get("properties") or {}).items():
        yield from _schema_nodes(child, f"{path}.properties.{name}")
    if isinstance(schema.get("items"), dict):
        yield from _schema_nodes(schema["items"], f"{path}.items")
    for key in ("any_of", "anyOf"):
        for index, child in enumerate(schema.get(key) or []):
            yield from _schema_nodes(child, f"{path}.{key}[{index}]")


def _unsupported_paths(schema):
    return [
        f"{path}.{key}"
        for path, node in _schema_nodes(schema)
        for key in ("additional_properties", "additionalProperties")
        if key in node
    ]


def test_sdk_accepts_forbidden_extra_constraint_but_dumps_unsupported_keyword():
    source = _ChildRequest.model_json_schema()

    assert source["additionalProperties"] is False
    assert types.Schema.model_validate(source).model_dump(exclude_none=True)[
        "additional_properties"
    ] is False


def test_generation_strips_extra_constraints_and_preserves_nested_schema():
    schema = GeminiSchemaGenerator().generate(_tool_definition())
    parameters = schema["parameters"]

    assert schema["name"] == "schema_regression"
    assert schema["description"] == "Schema regression tool."
    assert "parameters_json_schema" not in schema
    assert _unsupported_paths(parameters) == []
    assert parameters["type"] == "OBJECT"
    assert parameters["required"] == ["child", "children", "choice", "kind", "labels"]
    properties = parameters["properties"]
    for child in (
        properties["child"],
        properties["children"]["items"],
        properties["choice"]["any_of"][0],
    ):
        assert child["type"] == "OBJECT"
        assert child["required"] == ["summary"]
        assert child["properties"]["summary"]["type"] == "STRING"
        assert child["properties"]["summary"]["description"] == "Child summary."
        assert child["properties"]["summary"]["min_length"] == 1
        assert child["properties"]["summary"]["max_length"] == 20
    assert properties["children"]["type"] == "ARRAY"
    assert properties["children"]["min_items"] == 1
    assert properties["children"]["max_items"] == 3
    assert properties["choice"]["any_of"][1]["type"] == "STRING"
    assert properties["choice"]["any_of"][2]["type"] == "NULL"
    assert properties["kind"]["enum"] == ["fixed"]
    assert properties["limit"]["default"] == 2
    assert properties["limit"]["minimum"] == 1
    assert properties["limit"]["maximum"] == 5
    assert properties["labels"]["type"] == "OBJECT"
    for path, node in _schema_nodes(parameters):
        assert not {"$defs", "$ref", "const"}.intersection(node), path


def test_generation_preserves_business_names_required_default_and_example():
    schema = GeminiSchemaGenerator().generate(_tool_definition(_business_names_tool))
    parameters = schema["parameters"]
    properties = parameters["properties"]

    assert _unsupported_paths(parameters) == []
    assert parameters["required"] == ["additionalProperties", "additional_properties"]
    assert properties["additionalProperties"]["type"] == "STRING"
    assert properties["additional_properties"]["type"] == "OBJECT"
    assert properties["additional_properties"]["required"] == ["summary"]
    assert properties["payload"]["default"] == _PAYLOAD
    assert properties["payload"]["example"] == _PAYLOAD


@pytest.mark.parametrize("keyword", ["additionalProperties", "additional_properties"])
@pytest.mark.parametrize("restriction", [False, True, {"type": "STRING"}])
@pytest.mark.parametrize("union_keyword", ["anyOf", "any_of"])
def test_schema_node_cleanup_handles_aliases_values_and_does_not_mutate_input(
    keyword, restriction, union_keyword
):
    from agent_runtime.tool.infrastructure.gemini_schema_generator import (
        _strip_gemini_additional_properties,
    )

    leaf = {"type": "OBJECT", keyword: restriction}
    source = {
        "type": "OBJECT",
        keyword: restriction,
        "properties": {
            "additionalProperties": deepcopy(leaf),
            "additional_properties": {"type": "ARRAY", "items": deepcopy(leaf)},
            "choice": {union_keyword: [deepcopy(leaf), {"type": "NULL"}]},
        },
        "required": ["additionalProperties", "additional_properties", "choice"],
        "default": deepcopy(_PAYLOAD),
        "example": deepcopy(_PAYLOAD),
        "examples": [deepcopy(_PAYLOAD)],
        "enum": [deepcopy(_PAYLOAD)],
        "const": deepcopy(_PAYLOAD),
        "description": "Keep additionalProperties data and business names.",
    }
    before = deepcopy(source)

    result = _strip_gemini_additional_properties(source)

    assert result is not source
    assert source == before
    assert _unsupported_paths(result) == []
    assert set(result["properties"]) == set(source["properties"])
    assert result["required"] == source["required"]
    assert result["properties"]["additionalProperties"]["type"] == "OBJECT"
    assert result["properties"]["additional_properties"]["items"] == {"type": "OBJECT"}
    assert result["properties"]["choice"][union_keyword] == [
        {"type": "OBJECT"},
        {"type": "NULL"},
    ]
    for key in ("default", "example", "examples", "enum", "const", "description"):
        assert result[key] == source[key]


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


def test_factory_caches_clean_gemini_schema_without_changing_other_protocols():
    gateway = LocalToolFactory.create()
    schemas = gateway.get_tool("message_user").schemas
    parameters = schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]["parameters"]

    assert _unsupported_paths(parameters) == []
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


def test_all_registered_gemini_tool_schemas_have_no_additional_properties():
    gateway = LocalToolFactory.create()
    definitions = get_global_repository().list_all()
    assert definitions
    failures = {}
    for definition in definitions:
        schema = gateway.get_tool(definition.tool_name).schemas[API_FORMAT_GEMINI_GENERATE_CONTENT]
        violations = _unsupported_paths(schema["parameters"])
        if violations:
            failures[definition.tool_name] = violations

    print(f"Scanned {len(definitions)} registered Gemini tool schemas; violations={failures}")
    assert failures == {}
