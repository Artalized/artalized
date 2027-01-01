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

"""The proposal a person approves starts with what was measured and what changes, in plain words."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2] / "packs/artalized/nodes/pipeline-improver/scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_measure  # noqa: E402
import improver_pipeline  # noqa: E402
import improver_summary  # noqa: E402
import run_measurement  # noqa: E402


def _runs(path: Path, tokens: list[int], cost: float) -> str:
    runs = [
        {"passed": True, "metrics": {"total_tokens": t, "cost": cost, "wall_clock_seconds": 6.25}}
        for t in tokens
    ]
    path.write_text(json.dumps(runs), encoding="utf-8")
    return str(path)


def _session(tmp_path: Path) -> dict[str, Any]:
    return {
        "target_path": "/project/.artalized/pipelines/changelog.yaml",
        "baseline_pipeline_path": "/project/changelog-skill-baseline.yaml",
        "baseline_path": _runs(tmp_path / "baseline.json", [58381, 28500, 60000], 0.1),
        "target_runs_path": _runs(tmp_path / "target.json", [5675, 0, 6000], 0.0118),
        "current_reference_path": _runs(tmp_path / "kept.json", [5000, 0, 5100], 0.0007),
        "hypotheses": [
            {"verdict": "reverted", "summary": "drop the check"},
            {"verdict": "kept", "summary": "use a smaller model"},
        ],
    }


def test_the_three_variants_stand_side_by_side(tmp_path: Path) -> None:
    summary = improver_summary.render_summary(_session(tmp_path))

    assert summary.startswith("# Proposal for changelog\n")
    assert "| The skill | 3 of 3 | 58,381 | $0.1000 | 6.2 s |" in summary
    assert "| The pipeline now | 3 of 3 | 5,675 | $0.0118 | 6.2 s |" in summary
    assert "| With the proposed changes | 3 of 3 | 5,000 | $0.0007 | 6.2 s |" in summary
    assert "- use a smaller model" in summary
    assert "drop the check" not in summary


def test_more_tokens_at_a_lower_cost_is_explained(tmp_path: Path) -> None:
    session = _session(tmp_path)
    assert "uses more tokens" not in improver_summary.render_summary(session)
    session["current_reference_path"] = _runs(tmp_path / "kept.json", [7485, 7000, 8000], 0.0003)

    assert "uses more tokens, but those tokens cost less" in improver_summary.render_summary(
        session
    )


def test_without_a_better_change_it_says_that_nothing_changes(tmp_path: Path) -> None:
    session = _session(tmp_path) | {"hypotheses": [], "target_runs_path": None}

    summary = improver_summary.render_summary(session)

    assert "No change proved to be better" in summary
    assert "With the proposed changes" not in summary
    assert "| The pipeline now | not measured |" in summary


@pytest.mark.parametrize("step", ["validate", "baseline", "measure", "decide", "apply"])
def test_every_step_that_runs_the_engine_may_do_so(step: str) -> None:
    pipeline = _SCRIPTS_DIR.parents[2] / "pipelines" / "pipeline-improver.yaml"
    node = yaml.safe_load(pipeline.read_text(encoding="utf-8"))["pipeline"]["nodes"][step]

    assert node["capabilities"]["run_exercises"] is True
    assert node["capabilities"]["executables"] == ["artalized-engine"]


def _node(node_id: str, status: str) -> run_measurement.NodeMeasurement:
    return run_measurement.NodeMeasurement(
        key=node_id, node_id=f"uuid-{node_id}", short_id=node_id, status=status, usage={},
        reported_cost=None, served_model=None, wall_clock_seconds=1.0,
    )  # fmt: skip


@pytest.mark.parametrize(("status", "expected"), [("skipped", True), ("completed", False)])
def test_a_run_that_never_reached_its_ai_step_used_no_tokens(status: str, expected: bool) -> None:
    document = {"pipeline": {"nodes": {"find": {"type": "script"}, "write": {"type": "agent"}}}}

    nodes = [_node("find", "completed"), _node("write", status)]

    assert improver_measure._used_no_ai(nodes, document) is expected


def test_the_measured_copies_stay_out_of_git_and_the_findings_do_not(tmp_path: Path) -> None:
    improver = tmp_path / ".artalized" / "improver"
    for file in (improver / "session" / "runs" / "a.txt", improver / "findings" / "p" / "f.yaml"):
        file.parent.mkdir(parents=True)
        file.write_text("x", encoding="utf-8")
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)

    improver_pipeline._keep_measured_copies_out_of_git(improver)
    listed = subprocess.run(
        ["git", "-C", str(tmp_path), "status", "--porcelain", "-uall"],
        check=True, capture_output=True, text=True,
    )  # fmt: skip

    assert listed.stdout.split() == ["??", ".artalized/improver/findings/p/f.yaml"]


def test_new_copies_in_a_committed_improver_directory_are_no_breach(tmp_path: Path) -> None:
    copies = tmp_path / ".artalized" / "improver" / "session"
    copies.mkdir(parents=True)
    (copies / "a.txt").write_text("x", encoding="utf-8")
    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    for arguments in (["init", "-q"], ["add", "."], ["commit", "-qm", "all"]):
        subprocess.run([*git, *arguments], check=True)
    before = improver_measure._workspace_fingerprint(tmp_path, None)

    (copies / "a.txt").write_text("changed", encoding="utf-8")
    assert improver_measure._workspace_fingerprint(tmp_path, None) == before

    (tmp_path / "stray.txt").write_text("x", encoding="utf-8")
    assert improver_measure._workspace_fingerprint(tmp_path, None) != before
