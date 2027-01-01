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

"""Bundle, binding, mock-workflow and genericity tests for the editor fix helper (REQ-UI-104 task 03)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from artalized_mock.scenario import evaluate_branches, load_scenario
from artalized_pipeline.binding import load_binding, load_contract, mock_workflow_path
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.output_schema import validate_outputs

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PACK = _REPO_ROOT / "packs" / "artalized"
_NAME = "fix-helper-propose"


def test_top_level_contract_matches_bundle_contract() -> None:
    top_level = json.loads((_PACK / "contracts" / f"{_NAME}.json").read_text())
    assert top_level == json.loads((_PACK / "nodes" / _NAME / "contract.json").read_text())


def test_contract_declares_optional_proposal_outputs(tmp_path: Path) -> None:
    contract = load_contract(tmp_path, _NAME, own_pack="artalized")
    assert {"read_input", "write_output"} <= set(contract.tools)
    raw = json.loads((_PACK / "contracts" / f"{_NAME}.json").read_text())
    assert raw["output"]["proposed_content"]["required"] is False
    assert raw["output"]["edit"]["required"] is False
    assert set(raw["input"]) == {
        "error_class",
        "error_message",
        "target_path",
        "document",
        "field_hint",
    }


def test_contract_types_edit_as_a_list_of_operation_objects(tmp_path: Path) -> None:
    """`render` consumes `edit` as a list of ops; a `string` type made a real agent double-encode it."""
    contract = load_contract(tmp_path, _NAME, own_pack="artalized")
    edit = contract.output["edit"]
    assert edit.type == "list"
    assert edit.items is not None and edit.items.type == "object"


@pytest.mark.parametrize(
    "profile,ai_tool,prefix",
    [("default", "claude", "artalized"), ("mock", "artalized-mock-agent", "mock")],
)
def test_binding_resolves_contract(tmp_path: Path, profile: str, ai_tool: str, prefix: str) -> None:
    binding = load_binding(tmp_path, "editor-fix-helper", profile, own_pack="artalized")
    assert binding.ai_tool == ai_tool
    assert binding.resolve[_NAME] == f"{prefix}:{_NAME}"


_BRANCH_CASES = [
    ("Error: Schema validation failed: None is not of type 'array'", "tags: null"),
    ("Error: Malformed mapping.json: Expecting property name", ",\n}"),
    ("Error: node 'finish' references unknown node 'ghost'", "${nodes.ghost.output}"),
    ("Error: This pipeline belongs to pack x and is read-only", None),
    ("Error: None is not of type 'array' DEMO-NONCLEARING", "DEMO-NONCLEARING-OLD"),
]


@pytest.mark.parametrize("input_text,expected_fragment", _BRANCH_CASES)
def test_mock_workflow_branches_on_error_text(
    tmp_path: Path, input_text: str, expected_fragment: str
) -> None:
    path = mock_workflow_path(tmp_path, _NAME, own_pack="artalized")
    assert path is not None
    scenario = load_scenario(path)
    branch = evaluate_branches(scenario.branches, input_text)
    assert branch is not None and branch.condition_type == "contains"
    written = {
        step.args["name"]: step.args["value"]
        for step in branch.steps
        if step.tool == "write_output"
    }
    assert {"summary", "field", "rationale", "edit"} <= set(written)
    assert "proposed_content" not in written
    operations = written["edit"]
    assert isinstance(operations, list)
    assert (
        (operations == [])
        if expected_fragment is None
        else (
            operations[0]["old"] == expected_fragment or expected_fragment in operations[0]["old"]
        )
    )


def test_mock_workflow_writes_exactly_what_the_contract_declares(tmp_path: Path) -> None:
    """Every scripted branch must pass the same node-exit validation a real agent's writes face."""
    contract = load_contract(tmp_path, _NAME, own_pack="artalized")
    scenario = load_scenario(mock_workflow_path(tmp_path, _NAME, own_pack="artalized"))
    for branch in scenario.branches:
        written = {
            step.args["name"]: step.args["value"]
            for step in branch.steps
            if step.tool == "write_output"
        }
        validate_outputs(contract.output, written, "propose")


def test_mock_workflow_has_default_branch(tmp_path: Path) -> None:
    scenario = load_scenario(mock_workflow_path(tmp_path, _NAME, own_pack="artalized"))
    assert evaluate_branches(scenario.branches, "unrelated text").condition_type == "default"


@pytest.mark.parametrize("profile", [None, "mock"])
def test_pipeline_validates_at_startup(tmp_path: Path, profile: str | None) -> None:
    deploy_pack(_REPO_ROOT, "artalized", tmp_path)
    pipeline_path = tmp_path / ".artalized/packs-fetched/artalized/pipelines/editor-fix-helper.yaml"
    config = validate_pipeline_startup(tmp_path, pipeline_path, binding_profile=profile)
    assert [node.id for node in config.nodes] == [
        "begin",
        "stage",
        "propose",
        "render",
        "gate",
        "apply",
    ]


def test_helper_surface_never_names_the_acme_framework() -> None:
    roots = [
        _PACK / "pipelines" / "editor-fix-helper.yaml",
        _PACK / "nodes" / "editor-fix-helper",
        _PACK / "nodes" / _NAME,
        _PACK / "contracts" / f"{_NAME}.json",
        _PACK / "mock-workflows" / f"{_NAME}.yaml",
        _PACK / "tests" / "editor-fix-helper.yaml",
        _PACK / "bindings" / "editor-fix-helper.default.binding.yaml",
        _PACK / "bindings" / "editor-fix-helper.mock.binding.yaml",
    ]
    files = [
        p
        for root in roots
        for p in ([root] if root.is_file() else root.rglob("*"))
        if p.is_file() and "__pycache__" not in p.parts
    ]
    assert files
    assert [str(p) for p in files if "acme" in p.read_text(encoding="utf-8").lower()] == []
