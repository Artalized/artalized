# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""REQ-FEATURE-004 AC-001: an agent or logic node can declare itself ``single_shot``.

The declaration is parsed per node, refused at startup when it conflicts with
``tools``, ``mcp_servers``, ``interactive`` or a non-fresh ``context``, and is kept
apart from the REQ-PIPELINE-091 inferred set (``PipelineConfig.single_shot_agent_ids``).
"""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)

_SCHEMA_PATHS = (
    "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
    ".artalized/schemas/pipeline.schema.json",
    "pipeline/.artalized/schemas/pipeline.schema.json",
)
_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def _agent(**extra: object) -> dict:
    return {
        "type": "agent",
        "prompt": "translate",
        "outputs": {"answer": {"type": "string"}},
        "single_shot": True,
        **extra,
    }


def _logic(**extra: object) -> dict:
    return {
        "type": "agent_router",
        "contract": "gate",
        "additional_context": "pick one",
        "single_shot": True,
        **extra,
    }


def _validate(tmp_path: Path, nodes: dict):
    h.write_contract(tmp_path, "gate")
    h.write_default_binding(tmp_path, {"gate": "gate-skill"})
    path = h.write_yaml(tmp_path, h.minimal_pipeline(nodes))
    return validate_pipeline_startup(tmp_path, path)


def test_agent_and_logic_nodes_accept_the_declaration(tmp_path: Path) -> None:
    config = _validate(tmp_path, {"ask": _agent(), "pick": _logic()})
    declared = {node.id: node.single_shot for node in config.nodes}
    assert declared == {"ask": True, "pick": True}


def test_the_declaration_defaults_to_false(tmp_path: Path) -> None:
    node = {"type": "agent", "prompt": "go", "outputs": {"answer": {"type": "string"}}}
    config = _validate(tmp_path, {"ask": node})
    assert config.nodes[0].single_shot is False


@pytest.mark.parametrize(
    ("conflict", "field"),
    [
        ({"tools": ["Read"]}, "tools"),
        ({"mcp_servers": ["some-server"]}, "mcp_servers"),
        ({"interactive": True}, "interactive"),
        ({"context": "shared"}, "context"),
        ({"context": "fork"}, "context"),
    ],
)
def test_agent_conflicts_are_refused_naming_node_and_field(
    tmp_path: Path, conflict: dict, field: str
) -> None:
    with pytest.raises(PipelineStartupError) as exc:
        _validate(tmp_path, {"ask": _agent(**conflict)})
    message = str(exc.value)
    assert "ask" in message
    assert f"'{field}'" in message
    assert "single_shot" in message


@pytest.mark.parametrize(
    ("conflict", "field"),
    [
        ({"tools": ["Read"]}, "tools"),
        ({"mcp_servers": ["some-server"]}, "mcp_servers"),
        ({"context": "shared"}, "context"),
    ],
)
def test_logic_conflicts_are_refused_naming_node_and_field(
    tmp_path: Path, conflict: dict, field: str
) -> None:
    with pytest.raises(PipelineStartupError) as exc:
        _validate(tmp_path, {"pick": _logic(**conflict)})
    message = str(exc.value)
    assert "pick" in message
    assert f"'{field}'" in message


def test_a_pipeline_level_tools_default_is_not_a_node_declaration(tmp_path: Path) -> None:
    h.write_contract(tmp_path, "gate")
    h.write_default_binding(tmp_path, {"gate": "gate-skill"})
    path = h.write_yaml(tmp_path, h.minimal_pipeline({"ask": _agent()}, tools=["Read"]))
    config = validate_pipeline_startup(tmp_path, path)
    assert config.nodes[0].single_shot is True


def test_script_node_declaration_is_refused(tmp_path: Path) -> None:
    path = h.write_yaml(
        tmp_path,
        h.minimal_pipeline({"run": {"type": "script", "script": "echo hi", "single_shot": True}}),
    )
    with pytest.raises(
        PipelineStartupError, match="only valid on 'agent' and 'agent_router' nodes"
    ):
        load_pipeline_config(path, workspace_root=tmp_path)


@pytest.mark.parametrize("value", ["yes", 1, None])
def test_non_boolean_declaration_is_refused(tmp_path: Path, value: object) -> None:
    path = h.write_yaml(
        tmp_path,
        h.minimal_pipeline({"ask": {"type": "agent", "prompt": "go", "single_shot": value}}),
    )
    with pytest.raises(PipelineStartupError, match="'single_shot' must be a boolean"):
        load_pipeline_config(path, workspace_root=tmp_path)


def test_the_inferred_091_set_is_distinct_from_the_declaration(tmp_path: Path) -> None:
    node = {"type": "agent", "prompt": "go", "outputs": {"answer": {"type": "string"}}}
    config = _validate(tmp_path, {"ask": node})
    node_by_id = {candidate.id: candidate for candidate in config.nodes}
    inferred = engine.classify_single_shot_agent_ids(config, node_by_id, tmp_path)
    assert inferred == frozenset() or "ask" in inferred
    assert node_by_id["ask"].single_shot is False


@pytest.mark.parametrize("relative_path", _SCHEMA_PATHS)
def test_schema_copies_declare_single_shot(relative_path: str) -> None:
    schema = json.loads((_REPOSITORY_ROOT / relative_path).read_text())
    properties = _node_properties(schema)
    assert properties["single_shot"]["type"] == "boolean"


def _node_properties(schema: dict) -> dict:
    found: list[dict] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            properties = value.get("properties")
            if isinstance(properties, dict) and "interpolate_inputs" in properties:
                found.append(properties)
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(schema)
    assert found, "no node definition with interpolate_inputs in the schema"
    return found[0]
