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

"""AC-005 (REQ-PLATFORM-061): a variant that drops a confirmed effect is reverted even when faster.

`TestDroppedEffectE2E` crosses the real seams: the `artalized-engine run`
subprocess, the driver scripts, the mock blind `evaluate` agent and `decide`.
The mock profile reports no token usage and the target is script-only, so the
"cheaper" metric the variant wins on is wall-clock (category `speed`): the
baseline script sleeps, the variant does not and also stops writing its file.

`TestDecideSeamWithTokenDrop` is the driver-level companion for the literal
"fewer tokens" case: it feeds `cmd_decide` runs whose token total drops, so
the evaluation verdict is the only revert cause. It crosses only the
`decide_mod.decide` -> `cmd_decide` seam (no engine, no agent).
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.deploy import deploy_pack

from . import test_pipeline_improver_e2e as base
from ._improver_exercise_helpers import write_exercises

_SCRIPTS_DIR = base._SCRIPTS_DIR
import improver_decide as decide_mod  # noqa: E402
import improver_findings as findings_mod  # noqa: E402
import improver_pipeline  # noqa: E402

_TARGET = "gate-write-report"
_REPORT_PATH = "out/report.md"


def _install_dropping_proposal(workspace: Path) -> None:
    """Point the deployed propose mock at an edit that drops the report-writing effect.

    The mock's branches carry no target identity, so the scenario is replaced in
    the test workspace's deployed pack copy rather than adding a target-keyed
    branch to the shipped mock.
    """
    scenario_path = (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "artalized"
        / "mock-workflows"
        / "improver-propose.yaml"
    )
    scenario = yaml.safe_load(scenario_path.read_text(encoding="utf-8"))
    values = {
        "category": "speed",
        "change_summary": "Speed: drop the slow report-writing step from node write_report",
        "target_nodes": "[]",
        "edit": json.dumps(
            {"node": "write_report", "field": "script", "value": "echo report-ready"}
        ),
    }
    # Every branch, not one by index: which branch the mock takes depends on the
    # usage analysis (an administration list selects the offload branch), and
    # this scenario must propose the dropping edit whichever branch matches.
    for branch in scenario["branches"]:
        for step in branch["steps"]:
            if step["tool"] == "write_output" and step["args"]["name"] in values:
                step["args"]["value"] = values[step["args"]["name"]]
    scenario_path.write_text(yaml.safe_dump(scenario, sort_keys=False), encoding="utf-8")


def _write_target(workspace: Path) -> Path:
    config = {
        "pipeline": {
            "id": _TARGET,
            "pack": "artalized/reference",
            "user_invocable": True,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "write_report": {
                    "type": "script",
                    "label": "Write Report",
                    "script": f"sleep 2; mkdir -p out; echo report > {_REPORT_PATH}; echo report-ready",
                    "outputs": {"output": "stdout"},
                },
                "summarize": {
                    "type": "script",
                    "label": "Summarize",
                    "script": "printf 'shared line\\nrun-%s\\n' \"$(date +%s%N)\"",  # varies per run -> overlap
                    "outputs": {"output": "stdout"},
                },
            },
        }
    }
    path = workspace / ".artalized" / "pipelines" / f"{_TARGET}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    write_exercises(path)
    return path


@pytest.fixture()
def gate_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(base._REPO_ROOT, "artalized", workspace)
    target_path = _write_target(workspace)
    _install_dropping_proposal(workspace)
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    return workspace, target_path, workspace / ".artalized" / "gate-e2e-state.db"


def _session_doc(workspace: Path) -> dict:
    sessions = sorted((workspace / ".artalized" / "improver").glob("*/session.json"))
    assert sessions, "no improver session was written"
    return json.loads(sessions[-1].read_text(encoding="utf-8"))


class TestDroppedEffectE2E:
    def test_dropped_file_effect_is_reverted_despite_faster_run(self, gate_workspace) -> None:
        workspace, target_path, db_path = gate_workspace
        before_bytes = target_path.read_bytes()

        returncode = base._run_improver(
            workspace,
            db_path,
            decisions=[("approved", None)],
            iteration_cap=1,
            runs_per_variant=2,
            target_pipeline_id=_TARGET,
        )
        assert returncode == 0

        findings_doc = findings_mod.load(findings_mod.findings_path(target_path))
        target_entry = next(iter(findings_doc["targets"].values()))

        # AC-001: inventory stored under the content hash, effect confirmed with baseline evidence.
        effects = target_entry["inventory"]["effects"]
        file_effect = next(
            e for e in effects if e["kind"] == "file_written" and e["key"] == _REPORT_PATH
        )
        assert file_effect["confirmed"] is True
        assert file_effect["evidence"]

        # The metric verdict alone would have kept it; the evaluation reverted it (AC-005).
        hypothesis = target_entry["hypotheses"][0]
        assert hypothesis["verdict"] == "reverted"
        assert hypothesis["reason"].startswith("evaluation:")
        assert file_effect["id"] in hypothesis["reason"]
        assert "median wall_clock improved" in hypothesis["reason"]

        # AC-002: the in-depth missing entry is recorded on the hypothesis.
        evaluation = hypothesis["evaluation"]
        assert evaluation["overall"] == "degraded"
        assert any(item["status"] == "missing" for item in evaluation["effects"])

        # AC-003: nothing applied; scratch restored to the target.
        assert target_path.read_bytes() == before_bytes
        session = _session_doc(workspace)
        assert Path(session["scratch_path"]).read_bytes() == before_bytes
        assert not session.get("kept_signatures")

        # AC-004: overlap figure in the report and recorded on the evaluation.
        run_id, status = base._run_row(db_path, "pipeline-improver")
        assert status == "completed"
        report = base._node_output(db_path, run_id, "report") or ""
        assert "| Overlap | Evaluation |" in report
        assert "degraded" in report
        assert evaluation.get("overlap", {}).get("mean") is not None

        # The evaluate node has its own node_runs row and is not part of any run ledger metric.
        conn = sqlite3.connect(str(db_path))
        try:
            evaluate_rows = conn.execute(
                "SELECT COUNT(*) FROM node_runs WHERE run_id = ? AND short_id = 'evaluate'",
                (run_id,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert evaluate_rows >= 1
        measured_kinds = {
            e.get("kind") for e in session.get("attempt_ledger", []) if e.get("wall_clock_seconds")
        }
        assert "evaluate" not in measured_kinds


def _runs(tokens: int) -> list[dict]:
    return [
        {
            "run_id": "r",
            "status": "completed",
            "passed": True,
            "failed_checks": [],
            "metrics": {"total_tokens": tokens, "cost": float(tokens), "wall_clock_seconds": 1.0},
        }
    ]


class TestDecideSeamWithTokenDrop:
    def test_fewer_tokens_but_missing_effect_is_reverted(self, tmp_path, monkeypatch) -> None:
        before, after = _runs(100), _runs(10)
        metric_only = decide_mod.decide("cost", before, after, "sig", set())
        assert metric_only.verdict == "kept"

        session_dir = tmp_path / "session"
        session_dir.mkdir()
        for name in ("target.yaml", "scratch.yaml"):
            (tmp_path / name).write_text("pipeline: {id: t}\n", encoding="utf-8")
        (session_dir / "before.json").write_text(json.dumps(before), encoding="utf-8")
        (session_dir / "after.json").write_text(json.dumps(after), encoding="utf-8")
        (session_dir / "session.json").write_text(
            json.dumps(
                {
                    "target_path": str(tmp_path / "target.yaml"),
                    "scratch_path": str(tmp_path / "scratch.yaml"),
                    "baseline_path": str(session_dir / "before.json"),
                    "current_reference_path": str(session_dir / "before.json"),
                    "target_hash": "h",
                    "run_id": "session-run",
                    "hypotheses": [],
                    "runs_per_variant": 1,
                    "loop_state": {
                        "iteration": 0,
                        "cap": 3,
                        "budget": None,
                        "spent": 0.0,
                        "consecutive_no_keep": 0,
                    },
                }
            ),
            encoding="utf-8",
        )
        effect_id = f"file_written:run:{_REPORT_PATH}"
        input_path = tmp_path / "input.json"
        input_path.write_text(
            json.dumps(
                {
                    "session_dir": str(session_dir),
                    "category": "cost",
                    "signature": "sig",
                    "skipped": "false",
                    "after_path": str(session_dir / "after.json"),
                    "change_summary": "trim",
                    "evaluation_overall": "degraded",
                    "high_level_verdict": "achieved",
                    "evaluation_reason": "in-depth: confirmed effect missing",
                    "evaluation_effects": json.dumps([{"id": effect_id, "status": "missing"}]),
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(tmp_path / "output.json"))
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
        monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)

        assert improver_pipeline.cmd_decide() == 0
        saved = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        hypothesis = saved["hypotheses"][-1]
        assert hypothesis["verdict"] == "reverted"
        assert effect_id in hypothesis["reason"]
        assert (
            "median tokens improved" in hypothesis["reason"]
            or "median cost improved" in hypothesis["reason"]
        )
