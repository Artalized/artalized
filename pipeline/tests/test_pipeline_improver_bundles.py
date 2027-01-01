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

"""Unit tests for the pipeline improver's agent node bundles, contracts,
bindings and mock workflows (REQ-PLATFORM-052 task 03).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from artalized_pipeline.binding import (
    load_binding,
    load_contract,
    mock_workflow_path,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ARTALIZED_PACK = _REPO_ROOT / "packs" / "artalized"

_CONTRACT_NAMES = ["improver-propose", "improver-simulated-user", "improver-evaluate"]


@pytest.mark.parametrize("name", _CONTRACT_NAMES)
def test_top_level_contract_matches_bundle_contract(name: str) -> None:
    top_level = json.loads((_ARTALIZED_PACK / "contracts" / f"{name}.json").read_text())
    bundle = json.loads((_ARTALIZED_PACK / "nodes" / name / "contract.json").read_text())

    assert top_level == bundle


@pytest.mark.parametrize("name", _CONTRACT_NAMES)
def test_contract_parses_via_binding_loader(tmp_path: Path, name: str) -> None:
    contract = load_contract(tmp_path, name, own_pack="artalized")

    assert contract.name == name
    assert "read_input" in contract.tools
    assert "write_output" in contract.tools


@pytest.mark.parametrize(
    "profile,ai_tool,resolve_prefix",
    [("default", "claude", "artalized"), ("mock", "artalized-mock-agent", "mock")],
)
def test_pipeline_improver_binding_resolves_both_contracts(
    tmp_path: Path, profile: str, ai_tool: str, resolve_prefix: str
) -> None:
    binding = load_binding(tmp_path, "pipeline-improver", profile, own_pack="artalized")

    assert binding.ai_tool == ai_tool
    for name in _CONTRACT_NAMES:
        assert binding.resolve[name] == f"{resolve_prefix}:{name}"


@pytest.mark.parametrize("name", _CONTRACT_NAMES)
def test_mock_workflow_resolves_and_loads_via_same_loader_the_mock_agent_uses(
    tmp_path: Path, name: str
) -> None:
    path = mock_workflow_path(tmp_path, name, own_pack="artalized")
    assert path is not None
    assert path.is_file()

    # Loaded the same way artalized-mock-agent loads any scenario file.
    from artalized_mock.scenario import load_scenario

    scenario = load_scenario(path)
    assert scenario.name == name
    assert scenario.branches


_PROPOSE_DERIVED_KEYS = {
    "change_summary",
    "rationale",
    "category",
    "diff_text",
    "diff",
    "target_nodes",
    "edit",
}


def test_evaluate_contract_is_blind_to_the_proposal() -> None:
    contract = json.loads((_ARTALIZED_PACK / "contracts" / "improver-evaluate.json").read_text())

    assert set(contract["input"]) == {"evidence_path", "skill_purpose", "exercise", "precheck"}
    assert not set(contract["input"]) & _PROPOSE_DERIVED_KEYS
    assert {"high_level_verdict", "high_level_reason", "effects", "overall", "reason"} == set(
        contract["output"]
    )


@pytest.mark.parametrize(
    "precheck,expected_overall",
    [
        ('MISSING_EFFECTS: e1 {"status": "missing"}', "degraded"),
        ("evaluation skipped", "not_evaluated"),
        ("all present", "ok"),
    ],
)
def test_evaluate_mock_selects_each_branch(
    tmp_path: Path, precheck: str, expected_overall: str
) -> None:
    from artalized_mock.scenario import evaluate_branches, load_scenario

    scenario = load_scenario(
        mock_workflow_path(tmp_path, "improver-evaluate", own_pack="artalized")
    )
    branch = evaluate_branches(scenario.branches, f"evidence.json purpose exercise {precheck}")

    written = {s.args["name"]: s.args["value"] for s in branch.steps if s.tool == "write_output"}
    assert written["overall"] == expected_overall


@pytest.mark.parametrize("name", _CONTRACT_NAMES)
def test_every_declared_input_is_read_by_the_bundle_context(name: str) -> None:
    bundle_dir = _ARTALIZED_PACK / "nodes" / name
    declared = json.loads((bundle_dir / "contract.json").read_text())["input"]
    context = (bundle_dir / "context.md").read_text()

    unread = [key for key in declared if f'read_input(name="{key}")' not in context]

    assert unread == []


def test_propose_context_orders_offload_first_when_administration_list_is_non_empty() -> None:
    context = (_ARTALIZED_PACK / "nodes" / "improver-propose" / "context.md").read_text()

    assert "**offload**" in context
    assert "choose `offload` before cost, speed," in context
    assert "`fix`, `offload`, `cost`" in context


@pytest.mark.parametrize(
    ("usage_analysis", "expected_category"),
    [
        (json.dumps({"work": {"administration": {"counts": {"git": 2}}}}), "offload"),
        (json.dumps({"work": {"administration": {"counts": {}}}}), "rulebook"),
    ],
)
def test_propose_mock_selects_offload_only_for_non_empty_administration(
    tmp_path: Path, usage_analysis: str, expected_category: str
) -> None:
    from artalized_mock.scenario import evaluate_branches, load_scenario

    scenario = load_scenario(mock_workflow_path(tmp_path, "improver-propose", own_pack="artalized"))
    branch = evaluate_branches(scenario.branches, f"improve {usage_analysis}")

    written = {s.args["name"]: s.args["value"] for s in branch.steps if s.tool == "write_output"}
    assert written["category"] == expected_category
    if expected_category == "offload":
        assert "offload" in json.loads(written["edit"])
