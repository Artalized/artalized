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

"""Regression tests for the pipeline JSON schema's input_map value patterns.

The engine's expression resolver accepts three scopes in an input_map value:
``${nodes.<id>.<channel>}``, ``${pipeline.<key>}`` (declared inputs/variables,
REQ-PIPELINE-035), and ``${item.<key>}`` (fan-out item values). The JSON schema
must permit all three — a node consuming an external pipeline input via
``${pipeline.<input_id>}`` was previously rejected at editor/registration time
even though the engine resolved it fine.
"""

import json
from pathlib import Path

import jsonschema
import pytest
import yaml

_SCHEMA_PATH = (
    Path(__file__).resolve().parents[1]
    / "artalized_pipeline"
    / "templates"
    / "artalized"
    / "schemas"
    / "pipeline.schema.json"
)

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _schema() -> dict:
    return json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))


def _pipeline_doc(input_map: dict) -> dict:
    return {
        "pipeline": {
            "id": "schema-test",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "step": {
                    "type": "script",
                    "script": "echo hi",
                    "input": input_map,
                },
            },
        }
    }


@pytest.mark.parametrize(
    "value",
    [
        "${nodes.begin.output}",
        "${pipeline.source_branch}",
        "${item.region}",
        # A value that is not an expression is a literal the engine passes
        # through as-is (REQ-PIPELINE-028 AC-007), so the schema admits it.
        "plain-string",
        "${config.some_key}",
        # A dotted setting id (REQ-PIPELINE-144), embedded in text and in the longhand form.
        "${config.git.remote_provider}",
        "${config.engine.assistant}",
        "backend=${config.engine.assistant};remote=${config.git.remote_provider}",
    ],
)
def test_input_map_accepts_all_resolver_scopes(value):
    jsonschema.validate(_pipeline_doc({"upstream_output": value}), _schema())


def test_input_map_longhand_from_accepts_a_dotted_config_reference():
    jsonschema.validate(
        _pipeline_doc({"remote": {"from": "${config.git.remote_provider}"}}), _schema()
    )


@pytest.mark.parametrize(
    "value",
    [
        "${unknown.scope}",
        "${pipeline.}",
        "${nodes.onlyid}",
    ],
)
def test_input_map_rejects_malformed_references(value):
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(_pipeline_doc({"upstream_output": value}), _schema())


def _pipeline_with_inputs(inputs: dict) -> dict:
    return {
        "pipeline": {
            "id": "schema-inputs-test",
            "inputs": inputs,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
            },
        }
    }


class TestPipelineLevelInputsSchema:
    """bug-002 follow-up: the top-level ``inputs:`` block (REQ-PIPELINE-035) was
    accepted by the engine's ``_parse_pipeline_inputs`` but NOT declared in the
    JSON schema, so the editor's server-side schema validation rejected any
    pipeline carrying ``inputs:`` ('Additional properties are not allowed
    (''inputs'' was unexpected)'). Both schema copies (the deployed template and
    the bundled UI asset) must now declare it."""

    def test_valid_external_inputs_block_validates(self):
        jsonschema.validate(
            _pipeline_with_inputs(
                {
                    "source_branch": {
                        "type": "branch",
                        "label": "Source branch",
                        "source": "external",
                    },
                    "target_branch": {
                        "type": "branch",
                        "label": "Target branch",
                        "source": "external",
                        "default": "",
                    },
                    "mode": {
                        "type": "choice",
                        "label": "Mode",
                        "source": "external",
                        "default": "default",
                        "choices": ["default", "2-pass"],
                    },
                }
            ),
            _schema(),
        )

    def test_hitl_sourced_input_with_node_validates(self):
        jsonschema.validate(
            _pipeline_with_inputs(
                {
                    "answer": {
                        "type": "text",
                        "label": "Answer",
                        "source": "hitl",
                        "hitl_node": "ask",
                    }
                }
            ),
            _schema(),
        )

    @pytest.mark.parametrize(
        "descriptor",
        [
            # missing required field (label)
            {"type": "text", "source": "external"},
            # unknown property
            {"type": "text", "label": "X", "source": "external", "bogus": 1},
            # bad type enum
            {"type": "weird", "label": "X", "source": "external"},
            # bad source enum
            {"type": "text", "label": "X", "source": "nowhere"},
            # choice without choices
            {"type": "choice", "label": "X", "source": "external"},
            # hitl without hitl_node
            {"type": "text", "label": "X", "source": "hitl"},
        ],
    )
    def test_invalid_input_descriptors_are_rejected(self, descriptor):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(_pipeline_with_inputs({"x": descriptor}), _schema())

    @pytest.mark.parametrize(
        "pipeline_rel",
        [
            "packs/reference/pipelines/example-inputs.yaml",
        ],
    )
    def test_shipped_pipelines_with_inputs_validate(self, pipeline_rel):
        """The shipped pipelines that carry an ``inputs:`` block validate against
        the schema — the gap that made the git-optimize editor open throw."""
        doc = yaml.safe_load((_REPO_ROOT / pipeline_rel).read_text(encoding="utf-8"))
        jsonschema.validate(doc, _schema())

    @pytest.mark.parametrize(
        "pipeline_rel",
        [
            "demo/pipelines/fanout-merge.yaml",
            "packs/reference/pipelines/example-fan-out-aggregation.yaml",
        ],
    )
    def test_shipped_fan_out_aggregation_pipelines_validate(self, pipeline_rel):
        """The shipped fan-out aggregation pipelines validate against the schema: the `outputs:` `[]` aggregation block and the `as:` alias scope
        reference (`${<alias>.value}`) must be accepted by the input-reference
        pattern in each schema."""
        doc = yaml.safe_load((_REPO_ROOT / pipeline_rel).read_text(encoding="utf-8"))
        jsonschema.validate(doc, _schema())


def _pipeline_with_context(context: dict) -> dict:
    return {
        "pipeline": {
            "id": "schema-context-test",
            "context": context,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
            },
        }
    }


class TestPipelineLevelContextSchema:
    """REQ-UI-063 AC-003: the top-level ``context:`` block declares which
    InvocationContext fields are relevant to the launch dialog. Both schema
    copies (the deployed template and the bundled UI asset) must declare it,
    mirroring the ``inputs:`` block's own schema coverage above."""

    def test_valid_context_block_validates(self):
        jsonschema.validate(_pipeline_with_context({"branch": "relevant"}), _schema())

    def test_all_four_declarable_fields_validate(self):
        jsonschema.validate(
            _pipeline_with_context(
                {
                    "cwd": "relevant",
                    "branch": "relevant",
                    "worktree": "relevant",
                    "repo_root": "relevant",
                }
            ),
            _schema(),
        )

    @pytest.mark.parametrize(
        "context",
        [
            # unknown field name (not in the InvocationContext contract)
            {"exec_cwd": "relevant"},
            {"target_branch": "relevant"},
            # invalid mode value
            {"branch": "required"},
            {"branch": True},
        ],
    )
    def test_invalid_context_block_is_rejected(self, context):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(_pipeline_with_context(context), _schema())

    @pytest.mark.parametrize(
        "pipeline_rel",
        [
            "packs/reference/pipelines/example-context.yaml",
            "demo/pipelines/terminal-context.yaml",
        ],
    )
    def test_shipped_pipelines_with_context_validate(self, pipeline_rel):
        """Every shipped pipeline that carries a `context:` block (git-commit's
        target_branch migration, the reference-prefab construct isolation, and
        the terminal-context demo pipeline — REQ-UI-063) validates against the
        schema, mirroring the `inputs:` shipped-pipeline check above."""
        doc = yaml.safe_load((_REPO_ROOT / pipeline_rel).read_text(encoding="utf-8"))
        jsonschema.validate(doc, _schema())


def _pipeline_with_agent_node(node: dict) -> dict:
    return {
        "pipeline": {
            "id": "schema-prompt-test",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "ask": node,
            },
        }
    }


class TestInlinePromptAgentSchema:
    """bug-006: ``prompt:`` (REQ-PIPELINE-036 inline-prompt agent nodes) is
    accepted by the engine's ``_parse_node`` but was never added to the JSON
    schema's node definition (which sets ``additionalProperties: false``), so
    editor saves of inline-prompt agents failed server-side with 'Additional
    properties are not allowed (''prompt'' was unexpected)'. Both schema
    copies (the deployed template and the bundled UI asset) must declare it."""

    def test_inline_prompt_agent_node_validates(self):
        jsonschema.validate(
            _pipeline_with_agent_node(
                {
                    "type": "agent",
                    "prompt": "Summarise the upstream output in one paragraph.",
                    "input": {"text": "${nodes.begin.output}"},
                }
            ),
            _schema(),
        )

    def test_contract_plus_prompt_agent_node_validates(self):
        """Both-set is accepted by the engine: the prompt is passed as
        additional instructions alongside the contract's workflow invocation."""
        jsonschema.validate(
            _pipeline_with_agent_node(
                {
                    "type": "agent",
                    "contract": "reviewer",
                    "prompt": "Focus on error handling.",
                    "input": {"text": "${nodes.begin.output}"},
                }
            ),
            _schema(),
        )

    @pytest.mark.parametrize(
        "prompt_value",
        [
            "",  # empty-prompt is rejected by the engine; schema mirrors it
            42,  # non-string
        ],
    )
    def test_invalid_prompt_values_are_rejected(self, prompt_value):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(
                _pipeline_with_agent_node({"type": "agent", "prompt": prompt_value}),
                _schema(),
            )


class TestRequiredEdge:
    """REQ-EXTENSION-148: an ``input:`` entry may declare ``required: true``; the engine honours it."""

    _REFERENCE_EXAMPLE = (
        _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-required-edge.yaml"
    )

    def test_an_edge_input_may_declare_required(self) -> None:
        doc = _pipeline_doc({"previous": {"from": "${nodes.begin.output}", "required": True}})

        jsonschema.validate(doc, _schema())

    def test_required_is_a_boolean(self) -> None:
        doc = _pipeline_doc({"previous": {"from": "${nodes.begin.output}", "required": "yes"}})

        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(doc, _schema())

    def test_the_reference_required_edge_example_validates(self) -> None:
        doc = yaml.safe_load(self._REFERENCE_EXAMPLE.read_text(encoding="utf-8"))

        jsonschema.validate(doc, _schema())
