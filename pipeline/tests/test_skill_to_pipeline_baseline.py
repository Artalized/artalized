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
"""Baseline synthesis for skill-to-pipeline (REQ-PLATFORM-053 AC-002)."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import yaml

_SCRIPTS = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "skill-to-pipeline"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS))

import skill_baseline as baseline_mod  # noqa: E402

from artalized_pipeline.model_mapping import DEFAULT_MODEL_IDS  # noqa: E402


def _skill(directory: Path, body: str = "Do the thing.\n") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(f"---\nname: Fixture Skill\n---\n{body}", encoding="utf-8")
    return directory


def _generated(models: list[str | None]) -> dict[str, Any]:
    nodes: dict[str, Any] = {"begin": {"type": "start"}}
    for index, model in enumerate(models):
        node: dict[str, Any] = {"type": "agent", "prompt": "x"}
        if model:
            node["model"] = model
        nodes[f"agent_{index}"] = node
    return {
        "pipeline": {
            "id": "fixture",
            "pack": "artalized/demo",
            "inputs": {"topic": {"type": "text"}},
            "nodes": nodes,
        }
    }


def test_baseline_is_byte_identical_for_the_same_skill(tmp_path: Path) -> None:
    skill = _skill(tmp_path / "skill")
    first = baseline_mod.synthesize_baseline(skill, _generated(["sonnet"]))
    second = baseline_mod.synthesize_baseline(skill, _generated(["sonnet"]))
    assert first.yaml_text == second.yaml_text


def test_one_changed_byte_changes_the_hash_and_the_yaml(tmp_path: Path) -> None:
    first = baseline_mod.synthesize_baseline(_skill(tmp_path / "a"), _generated(["sonnet"]))
    second = baseline_mod.synthesize_baseline(
        _skill(tmp_path / "b", "Do the thing!\n"), _generated(["sonnet"])
    )
    assert first.skill_hash != second.skill_hash
    assert second.skill_hash in second.yaml_text
    assert first.yaml_text != second.yaml_text


def test_baseline_shape_tier_inputs_and_pre_allowed_tools(tmp_path: Path) -> None:
    baseline = baseline_mod.synthesize_baseline(
        _skill(tmp_path / "skill"), _generated(["haiku", "opus", "sonnet"])
    )
    pipeline = yaml.safe_load(baseline.yaml_text)["pipeline"]
    nodes = pipeline["nodes"]
    assert [node["type"] for node in nodes.values()] == ["start", "agent"]
    agent = nodes["run_skill"]
    assert agent["model"] == "opus"
    assert baseline.tiers_seen == ("haiku", "opus", "sonnet")
    assert agent["tools"] == list(baseline_mod.SKILL_TOOLS)
    assert {"Write", "Edit", "Bash"} <= set(agent["tools"])
    assert "disallowed_tools" not in agent
    assert agent["prompt_file"].endswith("SKILL.md")
    assert pipeline["inputs"] == {"topic": {"type": "text"}}
    assert agent["input"] == {"topic": "${pipeline.topic}"}


def test_no_declared_tier_leaves_the_model_unset(tmp_path: Path) -> None:
    baseline = baseline_mod.synthesize_baseline(_skill(tmp_path / "skill"), _generated([None]))
    assert "model" not in yaml.safe_load(baseline.yaml_text)["pipeline"]["nodes"]["run_skill"]
    assert baseline.model_tier is None


def test_the_agent_is_told_where_the_supporting_files_are(tmp_path: Path) -> None:
    skill = _skill(tmp_path / "skill", "Follow reference.md.\n")
    (skill / "reference.md").write_text("details\n", encoding="utf-8")
    baseline = baseline_mod.synthesize_baseline(skill, _generated(["sonnet"]))
    agent = yaml.safe_load(baseline.yaml_text)["pipeline"]["nodes"]["run_skill"]
    staged = baseline_mod.staged_skill_directory(baseline.pipeline_id).as_posix()
    assert staged in agent.get("additional_context", "")


def test_the_tier_order_covers_exactly_the_engine_tiers() -> None:
    assert set(baseline_mod.TIER_ORDER) == set(DEFAULT_MODEL_IDS)


def test_an_undeclared_model_is_listed_beside_the_ranked_tier(tmp_path: Path) -> None:
    baseline = baseline_mod.synthesize_baseline(
        _skill(tmp_path / "skill"), _generated([None, "haiku"])
    )
    assert baseline.model_tier == "haiku"
    assert baseline.tiers_seen == (baseline_mod.UNDECLARED_MODEL, "haiku")
