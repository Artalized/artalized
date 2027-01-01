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

"""Parsing, startup validation and schema of the ``side_effects:`` node field (REQ-PIPELINE-108)."""

import dataclasses
import json
from pathlib import Path

import jsonschema
import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import SideEffects
from artalized_pipeline.node_definition_hash import compute_definition_hash

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCHEMA_PATH = (
    _REPO_ROOT
    / "pipeline"
    / "artalized_pipeline"
    / "templates"
    / "artalized"
    / "schemas"
    / "pipeline.schema.json"
)

_VALID_VALUES = ["none", "workspace", "external"]

_EXECUTABLE_NODES = {
    "script": {"type": "script", "script": "run.sh"},
    "agent": {"type": "agent", "contract": "c.impl"},
    "agent_router": {
        "type": "agent_router",
        "contract": "c.impl",
        "additional_context": "decide",
    },
    "review": {
        "type": "review",
        "contract": "c.impl",
        "input": {"subject": "${nodes.producer.output}"},
    },
}

_STRUCTURAL_NODES = {
    "start": {"type": "start", "run_lane": "main"},
    "watch": {
        "type": "watch",
        "condition": {"type": "schedule", "cron": "* * * * *"},
        "run_lane": "main",
    },
    "merge": {"type": "merge", "input": {"u": "${nodes.producer.output}"}},
    "fan-out": {"type": "fan-out", "items": ["a", "b"]},
    "pipeline": {"type": "pipeline", "pipeline": "other"},
}


def _write(tmp_path: Path, nodes: dict) -> Path:
    h.write_contract(tmp_path, "c.impl")
    h.write_model_mapping(tmp_path)
    return h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))


def _with_producer(node: dict) -> dict:
    return {"producer": {"type": "script", "script": "run.sh"}, "subject": node}


class TestSideEffectsParsing:
    def test_missing_value_resolves_to_external_and_is_not_declared(self, tmp_path):
        path = _write(tmp_path, {"step": {"type": "script", "script": "run.sh"}})

        node = load_pipeline_config(path).nodes[0]

        assert node.side_effects is SideEffects.EXTERNAL
        assert node.side_effects_declared is False

    @pytest.mark.parametrize("value", _VALID_VALUES)
    def test_each_valid_value_parses_and_is_declared(self, tmp_path, value):
        path = _write(
            tmp_path, {"step": {"type": "script", "script": "run.sh", "side_effects": value}}
        )

        node = load_pipeline_config(path).nodes[0]

        assert node.side_effects is SideEffects(value)
        assert node.side_effects_declared is True

    def test_invalid_value_fails_with_node_id_and_valid_values(self, tmp_path):
        path = _write(
            tmp_path,
            {"step": {"type": "script", "script": "run.sh", "side_effects": "sometimes"}},
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, path)

        message = str(exc_info.value)
        assert "node 'step'" in message
        assert "none" in message and "workspace" in message and "external" in message


class TestSideEffectsStartupValidation:
    @pytest.mark.parametrize("node_type", sorted(_STRUCTURAL_NODES))
    def test_structural_type_refuses_a_declared_value(self, tmp_path, node_type):
        node = dict(_STRUCTURAL_NODES[node_type], side_effects="none")
        path = _write(tmp_path, {"step": node, "producer": {"type": "script", "script": "run.sh"}})

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, path)

        assert (
            f"node 'step': 'side_effects' is not allowed on '{node_type}' nodes "
            f"(structural types cannot be replayed)"
        ) in str(exc_info.value)

    @pytest.mark.parametrize("value", _VALID_VALUES)
    @pytest.mark.parametrize("node_type", sorted(_EXECUTABLE_NODES))
    def test_executable_type_accepts_every_value(self, tmp_path, node_type, value):
        node = dict(_EXECUTABLE_NODES[node_type], side_effects=value)
        path = _write(tmp_path, _with_producer(node))

        config = load_pipeline_config(path)
        parsed = next(n for n in config.nodes if n.id == "subject")
        try:
            validate_pipeline_startup(tmp_path, path)
        except PipelineStartupError as exc:
            assert "side_effects" not in str(exc)

        assert parsed.side_effects is SideEffects(value)


class TestSideEffectsDefinitionHash:
    def test_changing_the_declared_value_changes_the_hash(self, tmp_path):
        path_none = _write(
            tmp_path, {"step": {"type": "script", "script": "run.sh", "side_effects": "none"}}
        )
        node_none = load_pipeline_config(path_none).nodes[0]
        node_external = dataclasses.replace(node_none, side_effects=SideEffects.EXTERNAL)

        hash_none = compute_definition_hash(node_none, None, {}, None)
        hash_external = compute_definition_hash(node_external, None, {}, None)

        assert hash_none != hash_external


class TestSideEffectsSchema:
    @staticmethod
    def _validator() -> jsonschema.Draft7Validator:
        schema = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
        node_schema = {
            "definitions": schema["definitions"],
            "$ref": "#/definitions/node",
        }
        return jsonschema.Draft7Validator(node_schema)

    @pytest.mark.parametrize("value", _VALID_VALUES)
    def test_valid_values_validate(self, value):
        node = {"type": "script", "script": "run.sh", "side_effects": value}

        assert list(self._validator().iter_errors(node)) == []

    def test_bogus_value_is_rejected(self):
        node = {"type": "script", "script": "run.sh", "side_effects": "bogus"}

        errors = list(self._validator().iter_errors(node))

        assert any("side_effects" in "/".join(str(p) for p in e.absolute_path) for e in errors)
