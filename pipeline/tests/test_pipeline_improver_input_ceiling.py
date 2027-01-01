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

"""A proposal diff above the engine's script-input ceiling still reaches `measure`.

The engine sets no environment variable for a resolved script-node input above 16 KiB
(REQ-BUG-032); it no longer refuses one. A diff against a generated pipeline is routinely
larger, so `apply_proposal` hands the diff to `measure` as a file in the session directory and
passes only its path as the node input, and the pipeline keeps that workaround. The test drives
the real driver steps with a diff above the ceiling and checks that every downstream script
node's resolved input stays at or under the ceiling, so it fails as soon as the pipeline wires
a ceiling-sized value into a script node again, with no paid run.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml

from artalized_pipeline.runner import (
    _ENV_VAR_MAX_BYTES,
    _build_input_channel_env,
    _omitted_inputs,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
_PIPELINE_PATH = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "pipeline-improver.yaml"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_findings  # noqa: E402
import improver_pipeline  # noqa: E402

_NODE_REFERENCE = re.compile(r"\$\{nodes\.([^.}]+)\.([^}]+)\}")
_PLACEHOLDER = "small-value"


class _FakeMeasurement:
    """A stand-in for `improver_measure.RunMeasurement`."""

    def to_dict(self) -> dict[str, Any]:
        return {"passed": True, "failed_checks": [], "metrics": {"total_tokens": 10, "cost": None}}


def _large_target_text() -> str:
    """A target whose comment block is dropped by the scratch round-trip, so the diff is large."""
    comment_block = "".join(
        f"# explanatory comment line {index:05d} " + "x" * 40 + "\n" for index in range(500)
    )
    return (
        comment_block
        + "pipeline:\n  id: demo-target\n  nodes:\n    target_node:\n      type: script\n"
    )


def _stage_session(tmp_path: Path) -> tuple[Path, Path]:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    session_dir = tmp_path / "session"
    session_dir.mkdir()
    target_path = tmp_path / "target.yaml"
    target_path.write_text(_large_target_text(), encoding="utf-8")
    scratch_path = tmp_path / "scratch.yaml"
    scratch_path.write_text(_large_target_text(), encoding="utf-8")
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text("[]", encoding="utf-8")
    session = {
        "target_path": str(target_path),
        "scratch_path": str(scratch_path),
        "exercise_names": ["default"],
        "baseline_path": str(baseline_path),
        "baseline_pipeline_path": str(target_path),
        "current_reference_pipeline_path": str(target_path),
        "runs_per_variant": 1,
        "rulebook_path": str(tmp_path / "rulebook.md"),
        "target_hash": "hash-x",
        "loop_state": {
            "iteration": 0,
            "cap": 3,
            "budget": None,
            "spent": 0.0,
            "consecutive_no_keep": 0,
        },
        "run_id": "session-run",
    }
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")
    return workspace, session_dir


def _run_step(
    step_function, inputs: dict[str, str], tmp_path: Path, workspace: Path, monkeypatch
) -> dict[str, Any]:
    input_path = tmp_path / f"{step_function.__name__}-input.json"
    output_path = tmp_path / f"{step_function.__name__}-output.json"
    input_path.write_text(json.dumps(inputs), encoding="utf-8")
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_path))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
    monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
    assert step_function() == 0
    return json.loads(output_path.read_text(encoding="utf-8"))


def _resolve_inputs(
    node: dict[str, Any], producer_outputs: dict[str, dict[str, str]]
) -> dict[str, str]:
    """Resolve a node's `input:` map, substituting only the outputs the test actually produced."""
    resolved: dict[str, str] = {}
    for name, expression in node.get("input", {}).items():

        def substitute(match: re.Match[str]) -> str:
            producer, channel = match.group(1), match.group(2)
            return producer_outputs.get(producer, {}).get(channel, _PLACEHOLDER)

        resolved[name] = _NODE_REFERENCE.sub(substitute, str(expression))
    return resolved


def test_a_proposal_diff_above_the_engine_ceiling_reaches_measure(tmp_path, monkeypatch) -> None:
    workspace, session_dir = _stage_session(tmp_path)
    proposal_outputs = _run_step(
        improver_pipeline.cmd_apply_proposal,
        {
            "session_dir": str(session_dir),
            "edit": json.dumps({"node": "target_node", "field": "label", "value": "Target Node"}),
            "category": "rulebook",
            "change_summary": "R1: add missing label",
            "target_nodes": "[]",
        },
        tmp_path,
        workspace,
        monkeypatch,
    )
    session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
    diff_text = improver_pipeline.decide_mod.unified_diff_text(
        session["target_path"], session["scratch_path"], fromfile="target", tofile="proposed"
    )
    assert len(diff_text.encode("utf-8")) > _ENV_VAR_MAX_BYTES

    nodes = yaml.safe_load(_PIPELINE_PATH.read_text(encoding="utf-8"))["pipeline"]["nodes"]
    downstream_script_nodes = {
        node_id: node
        for node_id, node in nodes.items()
        if node.get("type") == "script"
        and "nodes.apply_proposal." in json.dumps(node.get("input", {}))
    }
    assert "measure" in downstream_script_nodes
    for node_id, node in downstream_script_nodes.items():
        resolved = _resolve_inputs(node, {"apply_proposal": proposal_outputs})
        # The pipeline's own workaround: no input of a downstream node carries a ceiling-sized value.
        assert _omitted_inputs(resolved) == {}, node_id
        assert "ARTALIZED_INPUT_OMITTED" not in _build_input_channel_env(resolved), node_id

    measure_inputs = _resolve_inputs(nodes["measure"], {"apply_proposal": proposal_outputs})
    measure_inputs["session_dir"] = str(session_dir)
    monkeypatch.setattr(
        improver_pipeline.measure_mod,
        "measure_variant",
        lambda *args, **kwargs: [_FakeMeasurement()],
    )
    measure_outputs = _run_step(
        improver_pipeline.cmd_measure, measure_inputs, tmp_path, workspace, monkeypatch
    )

    assert measure_outputs["signature"] == improver_findings.hypothesis_signature(
        "rulebook", "R1: add missing label", diff_text
    )
    assert measure_outputs["skipped"] == "false"
