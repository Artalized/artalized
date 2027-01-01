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

"""Unit tests for the server-side HITL scan module (REQ-PIPELINE-018)."""

from pathlib import Path

import pytest
import yaml

from artalized_server.hitl_scan import (
    HitlScanError,
    derive_pipeline_traits,
    scan_pipeline_context,
    scan_pipeline_inputs,
    scan_pipeline_yaml,
)
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR


def _write(tmp_path: Path, body: dict, name: str = "pipeline.yaml") -> Path:
    path = tmp_path / name
    path.write_text(yaml.dump(body))
    return path


def _wrap(nodes: dict) -> dict:
    return {"pipeline": {"id": "t", "ai_tool": "noop", "nodes": nodes}}


def _hitl(input_id: str, type_: str = "text", from_ref: str | None = None) -> dict:
    node: dict = {
        "type": "hitl",
        "label": f"Node {input_id}",
        "hitl": {"input_id": input_id, "label": f"Prompt {input_id}", "type": type_},
    }
    if from_ref is not None:
        node_ref, _, channel = from_ref.partition(".")
        node["input"] = {"upstream_output": f"${{nodes.{node_ref}.{channel}}}"}
    return node


class TestScanPipelineYaml:
    def test_empty_pipeline_returns_no_descriptors(self, tmp_path):
        path = _write(tmp_path, _wrap({"start": {"type": "start", "run_lane": "main"}}))
        assert scan_pipeline_yaml(path) == []

    def test_static_hitl_node_returned_with_dynamic_false(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "start": {"type": "start", "run_lane": "main"},
                    "approve": _hitl("approval", type_="choice", from_ref="start.output"),
                }
            ),
        )
        descriptors = scan_pipeline_yaml(path)
        assert len(descriptors) == 1
        d = descriptors[0]
        assert d.node_id == "approve"
        assert d.input_id == "approval"
        assert d.label == "Prompt approval"
        assert d.type == "choice"
        assert d.dynamic is False

    def test_hitl_downstream_of_fan_out_marked_dynamic(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "start": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["us", "eu"],
                        "input": "start.output",
                    },
                    "review": _hitl("rev", from_ref="regions.output"),
                }
            ),
        )
        descriptor = scan_pipeline_yaml(path)[0]
        assert descriptor.dynamic is True

    def test_hitl_transitively_downstream_of_fan_out_marked_dynamic(self, tmp_path):
        # AC-003: the dynamic flag tracks transitive ancestry, not just the
        # immediate predecessor.
        path = _write(
            tmp_path,
            _wrap(
                {
                    "start": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["us"],
                        "input": "start.output",
                    },
                    "mid": {"type": "script", "script": "noop.py", "input": "regions.output"},
                    "review": _hitl("rev", from_ref="mid.output"),
                }
            ),
        )
        descriptor = scan_pipeline_yaml(path)[0]
        assert descriptor.dynamic is True

    def test_missing_hitl_block_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "start": {"type": "start", "run_lane": "main"},
                    "approve": {"type": "hitl", "label": "Approve"},
                }
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_yaml(path)
        assert exc.value.field == "hitl"

    def test_legacy_hitl_dict_input_rejected(self, tmp_path):
        # AC-003: the old form with HITL metadata keys inside `input:` is rejected.
        path = _write(
            tmp_path,
            _wrap(
                {
                    "start": {"type": "start", "run_lane": "main"},
                    "approve": {
                        "type": "hitl",
                        "label": "Approve",
                        "input": {
                            "input_id": "x",
                            "label": "y",
                            "type": "choice",
                            "from": "start.output",
                        },
                    },
                }
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_yaml(path)
        assert exc.value.field == "input"

    def test_missing_input_id_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "approve": {
                        "type": "hitl",
                        "hitl": {"label": "y", "type": "text"},
                    },
                }
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_yaml(path)
        assert exc.value.field == "hitl.input_id"

    def test_invalid_type_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "approve": {
                        "type": "hitl",
                        "hitl": {
                            "input_id": "x",
                            "label": "y",
                            "type": "file_ref",
                        },
                    },
                }
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_yaml(path)
        assert exc.value.field == "hitl.type"

    def test_duplicate_input_id_raises(self, tmp_path):
        # AC-006: two HITL nodes with the same input_id within a single
        # pipeline are rejected.
        path = _write(
            tmp_path,
            _wrap(
                {
                    "a": _hitl("shared"),
                    "b": _hitl("shared"),
                }
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_yaml(path)
        assert exc.value.field == "input_id"
        assert "duplicate" in str(exc.value).lower()

    def test_distinct_input_ids_accepted(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap(
                {
                    "a": _hitl("alpha"),
                    "b": _hitl("bravo"),
                }
            ),
        )
        descriptors = scan_pipeline_yaml(path)
        assert {d.input_id for d in descriptors} == {"alpha", "bravo"}

    def test_missing_yaml_propagates_file_not_found(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            scan_pipeline_yaml(tmp_path / "absent.yaml")

    def test_to_dict_returns_serialisable_payload(self, tmp_path):
        path = _write(
            tmp_path,
            _wrap({"approve": _hitl("approval", type_="choice")}),
        )
        descriptor = scan_pipeline_yaml(path)[0]
        payload = descriptor.to_dict()
        assert payload == {
            "node_id": "approve",
            "input_id": "approval",
            "label": "Prompt approval",
            "type": "choice",
            "dynamic": False,
        }


def _pipeline_with_inputs(nodes: dict, inputs: dict) -> dict:
    return {"pipeline": {"id": "t", "ai_tool": "noop", "nodes": nodes, "inputs": inputs}}


class TestScanPipelineInputs:
    """Unit tests for scan_pipeline_inputs() (REQ-SERVER-019 AC-001)."""

    def test_no_inputs_block_returns_empty(self, tmp_path):
        path = _write(tmp_path, _wrap({"s": {"type": "script", "script": "x.sh"}}))
        assert scan_pipeline_inputs(path) == []

    def test_external_input_returns_correct_descriptor(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"region": {"type": "text", "label": "AWS region", "source": "external"}},
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.input_id == "region"
        assert d.label == "AWS region"
        assert d.type == "text"
        assert d.source == "external"
        assert d.dynamic is False
        assert d.hitl_node is None
        assert d.choices is None

    def test_hitl_input_returns_source_hitl_with_hitl_node(self, tmp_path):
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "approve": _hitl("approval", type_="choice", from_ref="start.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "approve",
                        "choices": ["yes", "no"],
                    },
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.input_id == "approval"
        assert d.source == "hitl"
        assert d.hitl_node == "approve"
        assert d.choices == ["yes", "no"]
        assert d.dynamic is False

    def test_hitl_input_downstream_of_fan_out_marked_dynamic(self, tmp_path):
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "fan": {"type": "fan-out", "items": ["a", "b"], "input": "start.output"},
            "review": _hitl("rev", from_ref="fan.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "rev": {
                        "type": "text",
                        "label": "Review",
                        "source": "hitl",
                        "hitl_node": "review",
                    },
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.dynamic is True

    def test_choice_input_includes_choices(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {
                    "env": {
                        "type": "choice",
                        "label": "Environment",
                        "source": "external",
                        "choices": ["dev", "prod"],
                    }
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.choices == ["dev", "prod"]

    def test_has_default_set_when_default_declared(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {
                    "region": {
                        "type": "text",
                        "label": "Region",
                        "source": "external",
                        "default": "us-east-1",
                    }
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.has_default is True

    def test_has_default_false_when_no_default(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"region": {"type": "text", "label": "Region", "source": "external"}},
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.has_default is False

    def test_missing_label_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"x": {"type": "text", "source": "external"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_inputs(path)
        assert exc.value.field is not None
        assert "label" in exc.value.field

    def test_invalid_type_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"x": {"type": "file", "label": "X", "source": "external"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_inputs(path)
        assert exc.value.field is not None
        assert "type" in exc.value.field

    def test_invalid_source_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"x": {"type": "text", "label": "X", "source": "internal"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_inputs(path)
        assert exc.value.field is not None
        assert "source" in exc.value.field

    def test_hitl_source_missing_hitl_node_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"x": {"type": "text", "label": "X", "source": "hitl"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_inputs(path)
        assert exc.value.field is not None
        assert "hitl_node" in exc.value.field

    def test_choice_without_choices_list_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"x": {"type": "choice", "label": "X", "source": "external"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_inputs(path)
        assert exc.value.field is not None
        assert "choices" in exc.value.field

    def test_missing_yaml_propagates_file_not_found(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            scan_pipeline_inputs(tmp_path / "absent.yaml")

    def test_to_dict_shape_for_external_input(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"region": {"type": "text", "label": "AWS Region", "source": "external"}},
            ),
        )
        [d] = scan_pipeline_inputs(path)
        payload = d.to_dict()
        assert payload == {
            "input_id": "region",
            "label": "AWS Region",
            "type": "text",
            "source": "external",
            "dynamic": False,
        }
        assert "has_default" not in payload
        assert "hitl_node" not in payload

    def test_to_dict_shape_for_hitl_input_with_choices(self, tmp_path):
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "approve": _hitl("approval", type_="choice", from_ref="start.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "approve",
                        "choices": ["yes", "no"],
                    },
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        payload = d.to_dict()
        assert payload == {
            "input_id": "approval",
            "label": "Approve?",
            "type": "choice",
            "source": "hitl",
            "dynamic": False,
            "hitl_node": "approve",
            "choices": ["yes", "no"],
        }
        assert "has_default" not in payload

    def test_multiple_inputs_both_sources_returned(self, tmp_path):
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "review": _hitl("approval", from_ref="start.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "region": {"type": "text", "label": "Region", "source": "external"},
                    "approval": {
                        "type": "text",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "review",
                    },
                },
            ),
        )
        descriptors = scan_pipeline_inputs(path)
        assert len(descriptors) == 2
        sources = {d.source for d in descriptors}
        assert sources == {"external", "hitl"}


def _pipeline_with_context(nodes: dict, context: dict, inputs: dict | None = None) -> dict:
    cfg: dict = {"id": "t", "ai_tool": "noop", "nodes": nodes, "context": context}
    if inputs:
        cfg["inputs"] = inputs
    return {"pipeline": cfg}


class TestScanPipelineContext:
    """Unit tests for scan_pipeline_context() (REQ-UI-063 AC-001/AC-003)."""

    def test_no_context_block_returns_empty(self, tmp_path):
        path = _write(tmp_path, _wrap({"s": {"type": "script", "script": "x.sh"}}))
        assert scan_pipeline_context(path) == []

    def test_branch_field_returns_branch_typed_descriptor(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                {"branch": "relevant"},
            ),
        )
        [d] = scan_pipeline_context(path)
        assert d.input_id == "branch"
        assert d.label == "Branch"
        assert d.type == "branch"
        assert d.source == "context"
        assert d.dynamic is False
        assert d.has_default is True
        assert d.default == ""
        # A context-sourced descriptor is never required: it always falls
        # back to the run's ambient/absent invocation context.
        assert d.required is False

    def test_non_branch_fields_return_text_typed_descriptors(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                {"cwd": "relevant", "worktree": "relevant", "repo_root": "relevant"},
            ),
        )
        descriptors = {d.input_id: d for d in scan_pipeline_context(path)}
        assert descriptors["cwd"].type == "text"
        assert descriptors["worktree"].type == "text"
        assert descriptors["repo_root"].type == "text"

    def test_unknown_field_name_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                {"exec_cwd": "relevant"},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_context(path)
        assert exc.value.field == "context"

    def test_invalid_mode_value_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                {"branch": "required"},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_context(path)
        assert exc.value.field == "context.branch"

    def test_context_block_must_be_a_mapping(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                ["branch"],
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_context(path)
        assert exc.value.field == "context"

    def test_collision_with_inputs_id_raises(self, tmp_path):
        path = _write(
            tmp_path,
            _pipeline_with_context(
                {"start": {"type": "start", "run_lane": "main"}},
                {"branch": "relevant"},
                inputs={"branch": {"type": "text", "label": "L", "source": "external"}},
            ),
        )
        with pytest.raises(HitlScanError) as exc:
            scan_pipeline_context(path)
        assert exc.value.field == "context.branch"


class TestInputDescriptorOptionality:
    """Unit tests for the required/default descriptor fields (REQ-SERVER-019 AC-008/AC-009)."""

    def test_external_without_default_is_required_no_default_key(self, tmp_path):
        # AC-009 case 1: external + no default -> required: true, no default key.
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {"region": {"type": "text", "label": "Region", "source": "external"}},
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.required is True
        payload = d.to_dict(include_optionality=True)
        assert payload["required"] is True
        assert "default" not in payload

    def test_external_with_default_is_optional_with_default_value(self, tmp_path):
        # AC-009 case 2: external + declared default -> required: false, default present.
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {
                    "region": {
                        "type": "text",
                        "label": "Region",
                        "source": "external",
                        "default": "us-east-1",
                    }
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.required is False
        payload = d.to_dict(include_optionality=True)
        assert payload["required"] is False
        assert payload["default"] == "us-east-1"

    def test_default_value_preserves_non_string_types(self, tmp_path):
        # A numeric default is serialised verbatim (not coerced to a string).
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {
                    "retries": {
                        "type": "number",
                        "label": "Retries",
                        "source": "external",
                        "default": 3,
                    }
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.required is False
        assert d.to_dict(include_optionality=True)["default"] == 3

    def test_hitl_source_is_not_required(self, tmp_path):
        # AC-009 case 3: hitl-source input -> required: false.
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "review": _hitl("approval", from_ref="start.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "approval": {
                        "type": "text",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "review",
                    },
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.required is False
        payload = d.to_dict(include_optionality=True)
        assert payload["required"] is False
        assert "default" not in payload

    def test_dynamic_descriptor_is_not_required(self, tmp_path):
        # AC-009 case 4: dynamic: true descriptor -> required: false.
        nodes = {
            "start": {"type": "start", "run_lane": "main"},
            "fan": {"type": "fan-out", "items": ["a", "b"], "input": "start.output"},
            "review": _hitl("rev", from_ref="fan.output"),
        }
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                nodes,
                {
                    "rev": {
                        "type": "text",
                        "label": "Review",
                        "source": "hitl",
                        "hitl_node": "review",
                    },
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        assert d.dynamic is True
        assert d.required is False

    def test_base_to_dict_omits_optionality_fields(self, tmp_path):
        # The legacy scan_hitl path uses the base to_dict() shape (no required/default).
        path = _write(
            tmp_path,
            _pipeline_with_inputs(
                {"start": {"type": "start", "run_lane": "main"}},
                {
                    "region": {
                        "type": "text",
                        "label": "Region",
                        "source": "external",
                        "default": "us-east-1",
                    }
                },
            ),
        )
        [d] = scan_pipeline_inputs(path)
        payload = d.to_dict()
        assert "required" not in payload
        assert "default" not in payload


def _write_workspace_pipeline(workspace_root: Path, name: str, nodes: dict) -> Path:
    """Write a pipeline into the workspace's canonical pipelines directory."""
    directory = workspace_root / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{name}.yaml"
    path.write_text(yaml.dump(_wrap(nodes)))
    return path


class TestDerivePipelineTraits:
    """Unit tests for derive_pipeline_traits() — the single derived trait set."""

    def test_pipeline_without_interactive_node_is_not_interactive(self, tmp_path):
        path = _write_workspace_pipeline(
            tmp_path, "plain", {"s": {"type": "script", "script": "x.sh"}}
        )
        assert derive_pipeline_traits(path, tmp_path) == {"interactive": False}

    def test_interactive_node_makes_pipeline_interactive(self, tmp_path):
        path = _write_workspace_pipeline(
            tmp_path,
            "chatty",
            {"s": {"type": "script", "script": "x.sh", "interactive": True}},
        )
        assert derive_pipeline_traits(path, tmp_path) == {"interactive": True}

    def test_interactive_false_is_not_interactive(self, tmp_path):
        path = _write_workspace_pipeline(
            tmp_path,
            "quiet",
            {"s": {"type": "script", "script": "x.sh", "interactive": False}},
        )
        assert derive_pipeline_traits(path, tmp_path)["interactive"] is False

    def test_interactive_node_in_subpipeline_propagates_to_parent(self, tmp_path):
        _write_workspace_pipeline(
            tmp_path,
            "child",
            {"c": {"type": "agent", "prompt": "hi", "interactive": True}},
        )
        parent = _write_workspace_pipeline(
            tmp_path,
            "parent",
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )
        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is True

    def test_non_interactive_subpipeline_leaves_parent_non_interactive(self, tmp_path):
        _write_workspace_pipeline(tmp_path, "child", {"c": {"type": "script", "script": "x.sh"}})
        parent = _write_workspace_pipeline(
            tmp_path,
            "parent",
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )
        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is False

    def test_interactive_node_two_levels_deep_propagates(self, tmp_path):
        _write_workspace_pipeline(
            tmp_path,
            "grandchild",
            {"g": {"type": "agent", "prompt": "hi", "interactive": True}},
        )
        _write_workspace_pipeline(
            tmp_path,
            "child",
            {"call": {"type": "pipeline", "pipeline": "grandchild"}},
        )
        parent = _write_workspace_pipeline(
            tmp_path,
            "parent",
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )
        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is True

    def test_subpipeline_in_extended_search_path_is_resolved(self, tmp_path):
        extended = tmp_path / ".artalized" / "extended" / "pipelines"
        extended.mkdir(parents=True)
        (extended / "child.yaml").write_text(
            yaml.dump(_wrap({"c": {"type": "agent", "prompt": "hi", "interactive": True}}))
        )
        parent = _write_workspace_pipeline(
            tmp_path,
            "parent",
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )
        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is True

    def test_unresolvable_subpipeline_reference_contributes_nothing(self, tmp_path):
        parent = _write_workspace_pipeline(
            tmp_path,
            "parent",
            {"call": {"type": "pipeline", "pipeline": "missing"}},
        )
        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is False

    def test_cyclic_subpipeline_reference_terminates(self, tmp_path):
        _write_workspace_pipeline(tmp_path, "a", {"call": {"type": "pipeline", "pipeline": "b"}})
        _write_workspace_pipeline(tmp_path, "b", {"call": {"type": "pipeline", "pipeline": "a"}})
        path = tmp_path / ".artalized" / "pipelines" / "a.yaml"
        assert derive_pipeline_traits(path, tmp_path)["interactive"] is False

    def test_missing_pipeline_file_yields_non_interactive(self, tmp_path):
        assert derive_pipeline_traits(tmp_path / "absent.yaml", tmp_path) == {"interactive": False}

    def test_malformed_yaml_yields_non_interactive(self, tmp_path):
        path = tmp_path / "broken.yaml"
        path.write_text("pipeline: [unclosed")
        assert derive_pipeline_traits(path, tmp_path) == {"interactive": False}

    def test_run_mode_field_in_pipeline_definition_is_ignored(self, tmp_path):
        # The pipeline definition must not declare a run-mode default; any such
        # field is inert — it contributes no trait and changes nothing.
        path = tmp_path / "with-run-mode.yaml"
        path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "t",
                        "ai_tool": "noop",
                        "default_run_mode": "detached",
                        "nodes": {"s": {"type": "script", "script": "x.sh"}},
                    }
                }
            )
        )
        assert derive_pipeline_traits(path, tmp_path) == {"interactive": False}


class TestNestedPackPipelineTraits:
    """REQ-EXTENSION-023: HITL gates inside a pack-resolved nested pipeline are visible.

    Left on a flat-namespace-only lookup the pre-scan returns no traits for
    every pack-resolved nested pipeline -- a silent miss, so a pack pipeline's
    HITL gates would be invisible to the server in a workspace built by
    `install-packs` alone.
    """

    @pytest.fixture
    def platform_packs(self, tmp_path: Path, monkeypatch) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        pack_source.mkdir(parents=True)
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    @staticmethod
    def _write_pack_pipeline(pack_root: Path, stem: str, nodes: dict) -> Path:
        pipelines_dir = pack_root / "pipelines"
        pipelines_dir.mkdir(parents=True, exist_ok=True)
        path = pipelines_dir / f"{stem}.yaml"
        path.write_text(yaml.dump(_wrap(nodes)))
        return path

    def test_interactive_node_in_a_pack_resolved_subpipeline_propagates(
        self, platform_packs: Path, tmp_path: Path
    ) -> None:
        pack_root = platform_packs / "acme"
        self._write_pack_pipeline(
            pack_root,
            "acme-child",
            {"c": {"type": "agent", "prompt": "hi", "interactive": True}},
        )
        parent = self._write_pack_pipeline(
            pack_root,
            "acme-parent",
            {"p": {"type": "pipeline", "pipeline": "acme-child"}},
        )

        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is True

    def test_a_cross_pack_pack_qualified_subpipeline_propagates(
        self, platform_packs: Path, tmp_path: Path
    ) -> None:
        self._write_pack_pipeline(
            platform_packs / "beta",
            "gate",
            {"c": {"type": "agent", "prompt": "hi", "interactive": True}},
        )
        parent = self._write_pack_pipeline(
            platform_packs / "alpha",
            "alpha-parent",
            {"p": {"type": "pipeline", "pipeline": "beta:gate"}},
        )

        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is True

    def test_a_non_interactive_pack_subpipeline_leaves_the_parent_clean(
        self, platform_packs: Path, tmp_path: Path
    ) -> None:
        pack_root = platform_packs / "acme"
        self._write_pack_pipeline(
            pack_root, "acme-child", {"c": {"type": "script", "script": "x.sh"}}
        )
        parent = self._write_pack_pipeline(
            pack_root,
            "acme-parent",
            {"p": {"type": "pipeline", "pipeline": "acme-child"}},
        )

        assert derive_pipeline_traits(parent, tmp_path)["interactive"] is False
