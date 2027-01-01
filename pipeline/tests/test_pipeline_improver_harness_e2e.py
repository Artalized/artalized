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

"""Drives `improver_pipeline.py`'s `measure`/`decide` steps directly through the
touched-nodes-only harness path (bug-003), against a real target pipeline and a
real `artalized-engine run` subprocess -- without the full pipeline-improver.yaml
engine subprocess the e2e test uses (task 08's `TestApprovedSession` covers that
without ever taking the harness branch, since its target has only one node).

Regresses three concrete failure modes bug-003 named:

1. `harness_mod.main`'s exit code being ignored on a bad selection.
2. The replay directory never reaching the run's own workspace, so every
   `replay_<node>` script node failed with "no such file".
3. The harnessed hypothesis being compared against the whole-target baseline
   (apples-to-oranges) instead of a like-for-like harness of the reference.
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

import improver_harness as harness_mod  # noqa: E402
import improver_pipeline  # noqa: E402

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from tests._improver_exercise_helpers import write_exercises  # noqa: E402

_TARGET_ID = "improver-harness-e2e-target"


def _write_target_pipeline(workspace: Path) -> Path:
    """A two-node script pipeline: `node_a` feeds `node_b` via `${nodes.node_a.output}`."""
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
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    write_exercises(path)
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
def _harness_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    _write_target_pipeline(workspace)
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    return workspace


class TestHarnessMeasurementPath:
    """bug-003: touched-nodes-only remeasurement actually runs and compares like-for-like."""

    def test_measure_and_decide_over_a_touched_node(
        self, _harness_workspace, monkeypatch, tmp_path
    ) -> None:
        workspace = _harness_workspace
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

        code, baseline_out = _run_driver_step(
            "baseline",
            {"session_dir": validate_out["session_dir"]},
            workspace,
            run_id,
            monkeypatch,
            tmp_path,
        )
        assert code == 0, baseline_out

        # A no-op edit to `node_b` (the harness target) applied through the
        # real `apply_proposal` step, so `diff_path`/signature are produced
        # exactly as the real pipeline would produce them.
        scratch_path = Path(validate_out["scratch_pipeline_path"])
        doc = yaml.safe_load(scratch_path.read_text(encoding="utf-8"))
        doc["pipeline"]["nodes"]["node_b"]["script"] = "echo hello-b-changed"
        scratch_path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")

        code, apply_out = _run_driver_step(
            "apply_proposal",
            {
                "session_dir": validate_out["session_dir"],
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
                "session_dir": validate_out["session_dir"],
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
        # A non-empty `before_path` is the harness-vs-harness comparison
        # reference (bug-003) -- absent, `decide` would fall back to
        # comparing this subset-of-nodes harness against the whole-target
        # baseline.
        assert measure_out["before_path"], "expected a harness-of-the-reference comparison file"

        after_runs = json.loads(Path(measure_out["after_path"]).read_text(encoding="utf-8"))
        assert len(after_runs) == 1
        # `skip_exercise_checks` (bug-003): the harness only exercises
        # `node_b`, so the whole-target exercise's `run_status` check must
        # not spuriously fail it.
        assert after_runs[0]["passed"] is True, after_runs[0]

        before_runs = json.loads(Path(measure_out["before_path"]).read_text(encoding="utf-8"))
        assert len(before_runs) == 1
        assert before_runs[0]["passed"] is True, before_runs[0]

        code, decide_out = _run_driver_step(
            "decide",
            {
                "session_dir": validate_out["session_dir"],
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
        assert decide_out["verdict"] in ("kept", "reverted")


class TestHarnessGenerationFailureIsNotSilentlyIgnored:
    """bug-003: a bad harness selection must fail loudly, not run against a stale file."""

    def test_unknown_node_selection_raises(self, tmp_path) -> None:
        import sqlite3

        target_yaml = {
            "pipeline": {"id": "x", "nodes": {"begin": {"type": "start"}}},
        }
        target_path = tmp_path / "target.yaml"
        target_path.write_text(yaml.safe_dump(target_yaml), encoding="utf-8")

        state_db = tmp_path / "state.db"
        conn = sqlite3.connect(str(state_db))
        conn.execute(
            "CREATE TABLE node_runs (node_id TEXT, short_id TEXT, output TEXT, run_id TEXT, rowid INTEGER)"
        )
        conn.commit()
        conn.close()

        returncode = harness_mod.main(
            [
                "--target",
                str(target_path),
                "--nodes",
                "does-not-exist",
                "--state-db",
                str(tmp_path / "state.db"),
                "--run-id",
                "run-1",
                "--out",
                str(tmp_path / "harness.yaml"),
            ]
        )
        assert returncode != 0
        assert not (tmp_path / "harness.yaml").exists()
