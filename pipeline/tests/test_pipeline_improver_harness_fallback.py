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

"""A refused touched-nodes harness falls back to measuring the whole target.

The harness is generated beside the pipeline but does not carry the pipeline's
sibling files (declared config settings, context, sessions), so for a pipeline
that declares config settings the engine refuses it at startup and
`artalized-engine exercise run` produces no report. A real session hit this on a
generated pack target (REQ-PLATFORM-074). The improver then measures the variant
on the whole target and records, in the hypothesis and the findings file, that it
fell back and why. No paid run is involved: the target is script-only on the mock
binding.
"""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_exercises  # noqa: E402
import improver_findings  # noqa: E402
import improver_measure  # noqa: E402
import improver_pipeline  # noqa: E402

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from tests._improver_exercise_helpers import exercise_body, write_exercises  # noqa: E402

_TARGET_ID = "improver-harness-fallback-target"


def _write_target_pipeline(workspace: Path, declares_config: bool = True) -> Path:
    """`node_a` feeds `node_b`; with ``declares_config`` `node_a` reads a declared config setting."""
    doc = {
        "pipeline": {
            "id": _TARGET_ID,
            "pack": "artalized/reference",
            "binding_profile": "mock",
            "user_invocable": True,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "node_a": {
                    "type": "script",
                    "label": "Node A",
                    "script": "echo hello-a",
                    "outputs": {"output": "stdout"},
                },
                "node_b": {
                    "type": "script",
                    "label": "Node B",
                    "script": "echo hello-b",
                    "input": {"upstream": "${nodes.node_a.output}"},
                    "outputs": {"output": "stdout"},
                },
            },
        }
    }
    pipelines_dir = workspace / ".artalized" / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    path = pipelines_dir / f"{_TARGET_ID}.yaml"
    if declares_config:
        doc["pipeline"]["nodes"]["node_a"]["input"] = {"flag": "${config.flag}"}
        (pipelines_dir / f"{_TARGET_ID}.config.json").write_text(
            json.dumps({"flag": "off"}), encoding="utf-8"
        )
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    exercise = exercise_body(config={"flag": "on"}) if declares_config else exercise_body()
    write_exercises(path, {"default": exercise})
    return path


def _run_driver_step(
    step: str, inputs: dict[str, str], workspace: Path, run_id: str, monkeypatch, tmp_path: Path
) -> tuple[int, dict]:
    input_file = tmp_path / f"input-{uuid.uuid4().hex}.json"
    output_file = tmp_path / f"output-{uuid.uuid4().hex}.json"
    input_file.write_text(json.dumps(inputs), encoding="utf-8")

    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
    monkeypatch.setenv("ARTALIZED_RUN_ID", run_id)
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
    monkeypatch.setenv("ARTALIZED_PACK_ROOT", str(_REPO_ROOT / "packs" / "artalized"))

    code = improver_pipeline.main([step])
    output = json.loads(output_file.read_text(encoding="utf-8")) if output_file.exists() else {}
    return code, output


@pytest.fixture()
def _fallback_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    _write_target_pipeline(workspace)
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    return workspace


@pytest.fixture()
def _plain_workspace(tmp_path, monkeypatch):
    """A target whose harness the engine accepts, so only the recorded baseline decides."""
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    _write_target_pipeline(workspace, declares_config=False)
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    return workspace


class TestRejectedRunIsDistinguished:
    def test_no_report_is_a_rejection_not_a_failed_run(self, monkeypatch, tmp_path) -> None:
        class _Completed:
            returncode = 1
            stdout = ""
            stderr = (
                "pipeline refused at startup: config key 'flag' is not a declared pipeline setting"
            )

        monkeypatch.setattr(improver_exercises.subprocess, "run", lambda *a, **k: _Completed())
        with pytest.raises(
            improver_exercises.ExerciseRejected, match="not a declared pipeline setting"
        ):
            improver_exercises.run_exercise(
                tmp_path / "x.yaml", "default", tmp_path, "", tmp_path / "scratch", True, [], 60
            )

    def test_a_rejected_measurement_carries_one_attempt_with_no_spend(self) -> None:
        error = improver_measure.MeasurementRejected(
            "refused", attempts=[improver_measure._rejected_attempt(0.1)]
        )
        assert isinstance(error, improver_measure.MeasurementError)
        attempt = error.attempts[0]
        assert (attempt["status"], attempt["run_id"], attempt["tokens"], attempt["cost"]) == (
            "rejected",
            None,
            None,
            None,
        )


class TestMeasureFallsBackToTheWholeTarget:
    def test_refused_harness_measures_the_whole_target_and_records_why(
        self, _fallback_workspace, monkeypatch, tmp_path
    ) -> None:
        workspace = _fallback_workspace
        run_id = uuid.uuid4().hex
        code, validate_out = _run_driver_step(
            "validate",
            {"target_pipeline": _TARGET_ID, "runs_per_variant": "1"},
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, validate_out
        session_dir = validate_out["session_dir"]
        code, baseline_out = _run_driver_step(
            "baseline", {"session_dir": session_dir}, workspace, run_id, monkeypatch, tmp_path
        )
        assert code == 0, baseline_out

        scratch_path = Path(validate_out["scratch_pipeline_path"])
        doc = yaml.safe_load(scratch_path.read_text(encoding="utf-8"))
        doc["pipeline"]["nodes"]["node_b"]["script"] = "echo hello-b-changed"
        scratch_path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")

        code, apply_out = _run_driver_step(
            "apply_proposal",
            {
                "session_dir": session_dir,
                "edit": "",
                "category": "determinism",
                "change_summary": "tweak node_b",
                "target_nodes": json.dumps(["node_b"]),
            },
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, apply_out

        code, measure_out = _run_driver_step(
            "measure",
            {
                "session_dir": session_dir,
                "category": "determinism",
                "change_summary": "tweak node_b",
                "diff_path": apply_out["diff_path"],
                "target_nodes": json.dumps(["node_b"]),
            },
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, measure_out
        assert measure_out["skipped"] == "false"
        # No harness-of-the-reference comparison file: decide compares against the baseline.
        assert measure_out["before_path"] == ""

        after_runs = json.loads(Path(measure_out["after_path"]).read_text(encoding="utf-8"))
        assert len(after_runs) == 1
        assert after_runs[0]["passed"] is True, after_runs[0]
        # A whole-target run executes every node, not only the touched one.
        assert {"node_a", "node_b"} <= set(after_runs[0]["metrics"]["per_node"])

        session = json.loads((Path(session_dir) / "session.json").read_text(encoding="utf-8"))
        assert session["last_target_nodes"] == []
        (fallback,) = session["harness_fallbacks"]
        assert fallback["target_nodes"] == ["node_b"]
        assert "not a declared pipeline setting" in fallback["reason"]
        kinds = [(entry["kind"], entry["status"]) for entry in session["attempt_ledger"]]
        assert ("harness_before", "rejected") in kinds
        assert any(kind == "hypothesis" for kind, _ in kinds)

        code, decide_out = _run_driver_step(
            "decide",
            {
                "session_dir": session_dir,
                "category": "determinism",
                "change_summary": "tweak node_b",
                "signature": measure_out["signature"],
                "skipped": measure_out["skipped"],
                "after_path": measure_out["after_path"],
                "before_path": measure_out["before_path"],
            },
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, decide_out

        document = improver_findings.load(
            improver_findings.findings_path(
                workspace / ".artalized" / "pipelines" / f"{_TARGET_ID}.yaml"
            )
        )
        (target,) = document["targets"].values()
        hypotheses = target["hypotheses"]
        assert hypotheses[0]["harness_fallback"]["target_nodes"] == ["node_b"]
        assert "measured on the whole target, not the touched nodes" in hypotheses[0]["reason"]
        assert "not a declared pipeline setting" in hypotheses[0]["reason"]


class TestMeasureFallsBackWhenTheHarnessCannotBeBuilt:
    def _measure_after_baseline(
        self, workspace, monkeypatch, tmp_path, before_measure=lambda _session_dir: None, **inputs
    ) -> tuple[int, dict, dict]:
        run_id = uuid.uuid4().hex
        code, validate_out = _run_driver_step(
            "validate",
            {"target_pipeline": _TARGET_ID, "runs_per_variant": "1", **inputs},
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, validate_out
        session_dir = validate_out["session_dir"]
        code, baseline_out = _run_driver_step(
            "baseline", {"session_dir": session_dir}, workspace, run_id, monkeypatch, tmp_path
        )
        assert code == 0, baseline_out
        before_measure(Path(session_dir))

        scratch_path = Path(validate_out["scratch_pipeline_path"])
        doc = yaml.safe_load(scratch_path.read_text(encoding="utf-8"))
        doc["pipeline"]["nodes"]["node_b"]["script"] = "echo hello-b-changed"
        scratch_path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        code, apply_out = _run_driver_step(
            "apply_proposal",
            {
                "session_dir": session_dir,
                "edit": "",
                "category": "determinism",
                "change_summary": "tweak node_b",
                "target_nodes": json.dumps(["node_b"]),
            },
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, apply_out
        code, measure_out = _run_driver_step(
            "measure",
            {
                "session_dir": session_dir,
                "category": "determinism",
                "change_summary": "tweak node_b",
                "diff_path": apply_out["diff_path"],
                "target_nodes": json.dumps(["node_b"]),
            },
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        session = json.loads((Path(session_dir) / "session.json").read_text(encoding="utf-8"))
        return code, measure_out, session

    def test_a_vanished_baseline_state_database_falls_back(
        self, _plain_workspace, monkeypatch, tmp_path
    ) -> None:
        def remove_recorded_state(session_dir: Path) -> None:
            baseline = json.loads((session_dir / "baseline.json").read_text(encoding="utf-8"))
            (Path(baseline[0]["workspace"]) / ".artalized" / "exercise-state.db").unlink()

        code, measure_out, session = self._measure_after_baseline(
            _plain_workspace, monkeypatch, tmp_path, remove_recorded_state
        )
        assert code == 0, measure_out
        assert measure_out["before_path"] == ""
        (fallback,) = session["harness_fallbacks"]
        assert "state database is gone" in fallback["reason"]

    def test_an_unbuildable_harness_selection_falls_back(
        self, _plain_workspace, monkeypatch, tmp_path
    ) -> None:
        def drop_recorded_upstream(session_dir: Path) -> None:
            baseline = json.loads((session_dir / "baseline.json").read_text(encoding="utf-8"))
            import sqlite3

            db_path = Path(baseline[0]["workspace"]) / ".artalized" / "exercise-state.db"
            connection = sqlite3.connect(db_path)
            connection.execute(
                "DELETE FROM node_runs WHERE short_id = 'node_a' OR node_id = 'node_a'"
            )
            connection.commit()
            connection.close()

        code, measure_out, session = self._measure_after_baseline(
            _plain_workspace, monkeypatch, tmp_path, drop_recorded_upstream
        )
        assert code == 0, measure_out
        assert measure_out["before_path"] == ""
        (fallback,) = session["harness_fallbacks"]
        assert "harness generation failed" in fallback["reason"]

    def test_a_pipeline_made_from_a_skill_replays_its_own_runs(
        self, _plain_workspace, monkeypatch, tmp_path
    ) -> None:
        """The baseline has none of the target's steps, and the target has a binding of its own."""
        pipelines = _plain_workspace / ".artalized" / "pipelines"
        target_path = pipelines / f"{_TARGET_ID}.yaml"
        target = yaml.safe_load(target_path.read_text(encoding="utf-8"))
        del target["pipeline"]["pack"], target["pipeline"]["binding_profile"]
        target_path.write_text(yaml.safe_dump(target, sort_keys=False), encoding="utf-8")
        nodes = target["pipeline"]["nodes"]
        skill = {
            "id": "the-skill",
            "nodes": {"begin": nodes["begin"], "run_skill": nodes["node_a"]},
        }
        (pipelines / "the-skill.yaml").write_text(
            yaml.safe_dump({"pipeline": skill}, sort_keys=False), encoding="utf-8"
        )
        bindings = _plain_workspace / ".artalized" / "bindings"
        bindings.mkdir(exist_ok=True)
        for pipeline_id in (_TARGET_ID, "the-skill"):
            binding = {"pipeline": pipeline_id, "profile": "default", "ai_tool": "claude"}
            (bindings / f"{pipeline_id}.default.binding.yaml").write_text(
                yaml.safe_dump({"binding": binding}), encoding="utf-8"
            )

        code, measure_out, session = self._measure_after_baseline(
            _plain_workspace,
            monkeypatch,
            tmp_path,
            baseline_pipeline="the-skill",
            token_budget="1000",
        )

        assert code == 0, measure_out
        assert session.get("harness_fallbacks", []) == []
        assert measure_out["before_path"] != ""
        after_runs = json.loads(Path(measure_out["after_path"]).read_text(encoding="utf-8"))
        assert "replay_node_a" in after_runs[0]["metrics"]["per_node"]
