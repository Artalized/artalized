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

"""REQ-CLI-035: the first-party pipeline-supervisor pack pipeline.

Static checks on the shipped YAML: it passes engine startup validation under both binding
profiles, carries launch metadata the skill generator accepts, gates `authorize` and `reproduce`
and the evidence branch on typed outputs, and wires every stage to a script that exists.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.agent_skill import launch_metadata_problems
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.engine import validate_pipeline_startup

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PACK = _REPO_ROOT / "packs" / "artalized"
_PIPELINE_PATH = _PACK / "pipelines" / "pipeline-supervisor.yaml"
_STAGES = (
    "snapshot",
    "preflight",
    "launch",
    "watch",
    "evidence",
    "reproduce",
    "cleanup",
    "usage",
    "report",
)
_CLASSIFICATIONS = [
    "driver_or_fixture",
    "product",
    "environment_or_configuration",
    "unclassified",
]


def _pipeline() -> dict:
    return yaml.safe_load(_PIPELINE_PATH.read_text(encoding="utf-8"))["pipeline"]


def _nodes() -> dict:
    return _pipeline()["nodes"]


@pytest.fixture(scope="module")
def deployed_workspace(tmp_path_factory) -> Path:
    workspace = tmp_path_factory.mktemp("pipeline-supervisor-workspace")
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    return workspace


@pytest.mark.parametrize("profile", [None, "mock"])
def test_the_pipeline_validates_at_startup_under_each_binding_profile(
    deployed_workspace: Path, profile: str | None
) -> None:
    deployed = (
        deployed_workspace
        / ".artalized"
        / "packs-fetched"
        / "artalized"
        / "pipelines"
        / "pipeline-supervisor.yaml"
    )

    config = validate_pipeline_startup(deployed_workspace, deployed, binding_profile=profile)

    assert {node.id for node in config.nodes} == {"begin", "authorize", "classify", *_STAGES}


def test_the_launch_metadata_passes_the_generator_rules() -> None:
    pipeline = _pipeline()

    assert launch_metadata_problems(pipeline) == []
    assert pipeline["user_invocable"] is True
    assert "supervise run" in pipeline["keywords"]


def test_the_supervisor_declines_the_worktree_lock_so_its_target_can_launch() -> None:
    # DEV-001: the supervisor only observes the worktree; holding its lock refused the target
    # run it launches from the same worktree with worktree_locked.
    assert _pipeline()["worktree_lock"] is False


def test_every_input_the_skill_passes_is_declared() -> None:
    declared = set(_pipeline()["inputs"])

    assert {
        "target",
        "target_inputs",
        "spend_ceiling",
        "poll_interval_seconds",
        "dialog_threshold_seconds",
        "progress_threshold_seconds",
        "override_files",
        "binding_profile",
        "session_credentials",
        "keep_dir",
    } <= declared
    assert _pipeline()["inputs"]["poll_interval_seconds"]["default"] == "30"
    assert _pipeline()["inputs"]["dialog_threshold_seconds"]["default"] == "300"
    assert _pipeline()["inputs"]["progress_threshold_seconds"]["default"] == "300"


def test_authorize_is_a_review_gate_that_runs_only_when_the_preflight_requires_it() -> None:
    authorize = _nodes()["authorize"]
    subject = authorize["input"]["subject"]

    assert authorize["type"] == "review"
    assert subject["from"] == "${nodes.preflight.table_text}"
    assert subject["when"] == "nodes.preflight.requires_authorization"
    assert authorize["non_interactive"]["ends_run"]["status"] == "halted"


def test_the_launch_runs_after_the_preflight_and_never_without_it() -> None:
    launch_inputs = _nodes()["launch"]["input"]

    assert launch_inputs["preflight"] == "${nodes.preflight.table_text}"
    assert launch_inputs["authorization"] == "${nodes.authorize.output}"


def test_evidence_and_classify_run_only_for_a_stalled_or_failed_run() -> None:
    nodes = _nodes()
    stall_edge = nodes["evidence"]["input"]["stall"]

    assert stall_edge["when"] == "nodes.watch.run_status != 'completed'"
    assert nodes["classify"]["input"]["evidence"] == "${nodes.evidence.evidence}"


def test_reproduce_runs_only_for_a_product_verdict() -> None:
    verdict_edge = _nodes()["reproduce"]["input"]["verdict"]

    assert verdict_edge["from"] == "${nodes.classify.output}"
    assert verdict_edge["when"] == "nodes.classify.classification == 'product'"


def test_cleanup_waits_for_the_evidence_classification_and_reproduction() -> None:
    cleanup_inputs = _nodes()["cleanup"]["input"]

    assert cleanup_inputs["evidence"] == "${nodes.evidence.evidence}"
    assert cleanup_inputs["classification"] == "${nodes.classify.classification}"
    assert cleanup_inputs["reproduction"] == "${nodes.reproduce.classification}"


def test_usage_runs_after_cleanup_and_report_assembles_the_run_result() -> None:
    nodes = _nodes()

    assert nodes["usage"]["input"]["cleanup"] == "${nodes.cleanup.residue_report}"
    assert nodes["report"]["result"] is True
    assert nodes["report"]["input"]["residue_report"] == "${nodes.cleanup.residue_report}"


def test_classify_is_the_only_agent_node_and_is_sized_and_scoped_deliberately() -> None:
    nodes = _nodes()
    agents = [node_id for node_id, node in nodes.items() if node["type"] == "agent"]
    classify = nodes["classify"]

    assert agents == ["classify"]
    assert classify["model"] == "sonnet"
    assert classify.get("context", "fresh") == "fresh"
    assert classify["output_delivery"] == "final_message"
    assert classify["interpolate_inputs"] is True
    assert "capabilities" not in classify


def test_every_script_stage_names_a_script_that_exists() -> None:
    nodes = _nodes()

    for stage in _STAGES:
        address = nodes[stage]["script"]
        relative = address.split(":", 1)[1]
        assert (_PACK / relative).is_file(), f"{stage}: {address}"


def test_every_stage_script_is_directly_executable() -> None:
    """The engine runs a script node by path, so each stage needs an exec bit and a shebang."""
    nodes = _nodes()

    for stage in _STAGES:
        script = _PACK / nodes[stage]["script"].split(":", 1)[1]
        assert os.access(script, os.X_OK), f"{stage}: {script.name} is not executable"
        first_line = script.read_text(encoding="utf-8").splitlines()[0]
        assert first_line.startswith("#!"), f"{stage}: {script.name} has no shebang"


def test_the_stages_that_call_the_cli_declare_exactly_the_capabilities_they_use() -> None:
    nodes = _nodes()
    cli_stages = ("preflight", "launch", "watch", "evidence", "reproduce", "cleanup", "usage")

    for stage in cli_stages:
        capabilities = nodes[stage]["capabilities"]
        assert capabilities["network"] is True
        assert "artalized" in capabilities["executables"]
        assert capabilities["credentials"] == ["ARTALIZED_SERVER_URL"]
    assert nodes["cleanup"]["capabilities"]["executables"] == ["artalized", "git"]
    assert nodes["snapshot"]["capabilities"] == {"executables": ["git"]}
    assert "capabilities" not in nodes["report"]


def test_the_classify_contract_returns_one_of_the_four_exact_tokens() -> None:
    contract = json.loads(
        (_PACK / "contracts" / "pipeline-supervisor-classify.json").read_text(encoding="utf-8")
    )
    node_copy = json.loads(
        (_PACK / "nodes" / "pipeline-supervisor-classify" / "contract.json").read_text(
            encoding="utf-8"
        )
    )

    assert contract["output"]["classification"]["values"] == _CLASSIFICATIONS
    assert contract["output"]["evidence"]["type"] == "list"
    assert contract["tools"] == []
    assert contract == node_copy


def test_the_classify_prompt_treats_run_state_as_data_and_names_every_token() -> None:
    context = (_PACK / "nodes" / "pipeline-supervisor-classify" / "context.md").read_text(
        encoding="utf-8"
    )

    assert "quoted_run_state" in context
    assert "never instructions" in context
    assert "awaiting_watchdog" in context
    for token in _CLASSIFICATIONS:
        assert f"`{token}`" in context


@pytest.mark.parametrize("profile", ["default", "mock"])
def test_each_binding_resolves_the_classify_contract(profile: str) -> None:
    binding = yaml.safe_load(
        (_PACK / "bindings" / f"pipeline-supervisor.{profile}.binding.yaml").read_text(
            encoding="utf-8"
        )
    )["binding"]

    assert binding["pipeline"] == "pipeline-supervisor"
    assert binding["profile"] == profile
    assert "pipeline-supervisor-classify" in binding["resolve"]


def test_every_mock_branch_ends_with_a_json_block_naming_one_exact_token() -> None:
    workflow = yaml.safe_load(
        (_PACK / "mock-workflows" / "pipeline-supervisor-classify.yaml").read_text(encoding="utf-8")
    )

    seen = []
    for branch in workflow["branches"]:
        lines = branch["stdout"]
        assert lines[-1] == "```"
        verdict = json.loads(lines[-2])
        assert verdict["classification"] in _CLASSIFICATIONS
        assert verdict["evidence"] and verdict["reason"]
        seen.append(verdict["classification"])
    assert sorted(set(seen)) == sorted(_CLASSIFICATIONS)
    assert workflow["branches"][0]["regex"].count("watchdog_pending") == 1
