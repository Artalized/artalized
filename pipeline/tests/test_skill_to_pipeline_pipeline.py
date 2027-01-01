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
"""skill-to-pipeline script refusals (REQ-PLATFORM-053 AC-001)."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import pytest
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

import skill_to_pipeline as driver_mod  # noqa: E402


def _run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str, inputs: dict[str, str]
) -> tuple[int, dict]:
    input_file, output_file = tmp_path / "in.json", tmp_path / "out.json"
    input_file.write_text(json.dumps(inputs), encoding="utf-8")
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
    code = driver_mod.main([step])
    return code, json.loads(output_file.read_text()) if output_file.is_file() else {}


def _exercises(tmp_path: Path, checks: list[dict], **fields: str) -> str:
    path = tmp_path / "exercises.json"
    path.write_text(
        json.dumps({"schema_version": 1, "exercises": {"one": {"checks": checks, **fields}}}),
        encoding="utf-8",
    )
    return str(path)


def _skill(tmp_path: Path) -> str:
    (tmp_path / "skill").mkdir()
    (tmp_path / "skill" / "SKILL.md").write_text("body\n", encoding="utf-8")
    return str(tmp_path / "skill")


def test_refuses_a_skill_path_without_skill_md(tmp_path, monkeypatch, capsys) -> None:
    (tmp_path / "empty").mkdir()
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {
            "skill_path": str(tmp_path / "empty"),
            "exercises_path": _exercises(tmp_path, [{"type": "run_status", "equals": "completed"}]),
        },
    )
    assert code == 1 and "skill_path" in capsys.readouterr().err


def test_refuses_a_missing_exercises_file(tmp_path, monkeypatch, capsys) -> None:
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {"skill_path": _skill(tmp_path), "exercises_path": str(tmp_path / "nope.json")},
    )
    assert code == 1 and "exercises_path" in capsys.readouterr().err


def test_refuses_a_node_scoped_check(tmp_path, monkeypatch, capsys) -> None:
    exercises = _exercises(tmp_path, [{"type": "node_output_contains", "node": "x", "text": "y"}])
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {"skill_path": _skill(tmp_path), "exercises_path": exercises},
    )
    error = capsys.readouterr().err
    assert code == 1 and "exercises_path" in error and "node-scoped" in error


def test_accepts_pipeline_agnostic_inputs_and_seeds_the_generator(tmp_path, monkeypatch) -> None:
    exercises = _exercises(tmp_path, [{"type": "run_status", "equals": "completed"}])
    code, outputs = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {"skill_path": _skill(tmp_path), "exercises_path": exercises, "token_budget": "1000"},
    )
    assert code == 0
    assert (
        str(tmp_path / "skill") in outputs["seed_text"]
        and outputs["destination"] in outputs["seed_text"]
    )


_COMPLETES = [{"type": "run_status", "equals": "completed"}]


def test_refuses_an_exercise_that_declares_a_branch(tmp_path, monkeypatch, capsys) -> None:
    exercises = _exercises(tmp_path, _COMPLETES, branch="decide=yes")
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {"skill_path": _skill(tmp_path), "exercises_path": exercises, "token_budget": "1000"},
    )
    error = capsys.readouterr().err
    assert code == 1 and "exercises_path" in error and "one: branch" in error


def test_refuses_a_blank_budget_on_a_first_run(tmp_path, monkeypatch, capsys) -> None:
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {
            "skill_path": _skill(tmp_path),
            "exercises_path": _exercises(tmp_path, _COMPLETES),
            "token_budget": "",
        },
    )
    assert code == 1 and "token_budget" in capsys.readouterr().err


@pytest.mark.parametrize(
    "name, value",
    [
        ("iteration_cap", "0"),
        ("iteration_cap", "51"),
        ("runs_per_variant", "x"),
        ("token_budget", "lots"),
    ],
)
def test_refuses_an_improver_input_the_improver_would_refuse(
    tmp_path, monkeypatch, capsys, name, value
) -> None:
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {
            "skill_path": _skill(tmp_path),
            "exercises_path": _exercises(tmp_path, _COMPLETES),
            "token_budget": "1000",
            name: value,
        },
    )
    assert code == 1 and f"{name} must be" in capsys.readouterr().err


def test_accepts_a_blank_budget_the_improver_can_derive(tmp_path, monkeypatch) -> None:
    exercises = Path(_exercises(tmp_path, _COMPLETES))
    placed = driver_mod.exercises_mod.placed_exercises_text(
        json.loads(exercises.read_text()), exercises.parent
    )
    entries = [
        {"kind": kind, "iteration": iteration, "tokens": 10}
        for kind, iteration in (("baseline", 0), ("target", 0), ("hypothesis", 1))
    ]
    session = {
        "session": "s1",
        "exercises_hash": f"sha256:{hashlib.sha256(placed.encode()).hexdigest()}",
        "runs_per_variant": 3,
        "binding_profile": "",
        "recorded_at": "2026-01-01",
        "attempt_ledger": entries,
    }
    pipelines = tmp_path / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "skill.yaml").write_text("pipeline: {id: made}\n")
    (pipelines / "made.findings.yaml").write_text(
        yaml.safe_dump({"targets": {"sha256:t": {"sessions": [session]}}})
    )
    code, _ = _run(
        tmp_path,
        monkeypatch,
        "validate",
        {
            "skill_path": _skill(tmp_path),
            "exercises_path": str(exercises),
            "token_budget": "",
            "runs_per_variant": "3",
            "iteration_cap": "3",
        },
    )
    assert code == 0


def test_stage_hands_the_baseline_tier_and_target_hash_to_the_report(tmp_path, monkeypatch) -> None:
    generated = tmp_path / "made.yaml"
    agents = {f"a{i}": {"type": "agent", "model": m} for i, m in enumerate(("haiku", "opus"))}
    generated.write_text(yaml.safe_dump({"pipeline": {"id": "made", "nodes": agents}}))
    code, outputs = _run(
        tmp_path,
        monkeypatch,
        "stage",
        {
            "skill_path": _skill(tmp_path),
            "exercises_path": _exercises(tmp_path, _COMPLETES),
            "destination": str(generated),
        },
    )
    assert code == 0
    assert outputs.get("baseline_tier") == "opus"
    assert json.loads(outputs["baseline_tiers"]) == ["haiku", "opus"]
    assert outputs["target_hash"] == driver_mod.findings_mod.content_hash(generated)
