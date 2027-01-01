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

"""REQ-PLATFORM-063 AC-004: offload keep/revert verdicts from a recorded fixture run.

The recorded runs live in real state databases: per-node tool calls are counted from
``node_run_turns`` by ``improver_usage.tool_call_counts`` and merged into the per-node
metrics exactly as ``improver_measure`` does, then ``cmd_decide`` judges them and writes
the findings file.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import yaml

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_findings  # noqa: E402
import improver_pipeline  # noqa: E402
import improver_usage  # noqa: E402

from artalized_pipeline.identity import IdentityStore, RunStatus  # noqa: E402

BEFORE_YAML = {
    "pipeline": {
        "id": "demo",
        "nodes": {
            "work": {
                "type": "agent",
                "prompt": "gather git state then work",
                "outputs": {"result": {}},
            },
            "done": {"type": "script", "input": {"r": "${nodes.work.result}"}},
        },
    }
}
OFFLOAD_EDIT = {
    "offload": {
        "agent_node": "work",
        "position": "before",
        "script_node_id": "precompute",
        "script_node": {"type": "script", "command": "git status", "outputs": {"facts": {}}},
        "agent_input": {"facts": "${nodes.precompute.facts}"},
        "agent_prompt_field": "prompt",
        "agent_prompt": "work using the facts input",
    }
}
EFFECT = {
    "id": "declared_output:work:result",
    "kind": "declared_output",
    "node": "work",
    "key": "result",
    "confirmed": True,
}


def _recorded_run(
    tmp_path: Path, name: str, tool_calls: int, tokens: int, with_effect: bool = True
) -> dict[str, Any]:
    store = IdentityStore(tmp_path / f"{name}.db")
    branch = store.create_branch("demo", "main")
    run = store.create_run("demo", branch["id"], "api", dag_snapshot_id="snap")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="work")
    conn = sqlite3.connect(str(store._db_path))
    for index in range(tool_calls):
        conn.execute(
            "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, turn_index, "
            "turn_kind, tool_name, created_at) VALUES (?, ?, ?, 'work', 1, ?, 'tool_round_trip', 'Bash', 't')",
            (f"t-{name}-{index}", run["id"], node_run["id"], index),
        )
    conn.commit()
    conn.close()
    per_node = {"work": {"usage_input_tokens": tokens, "usage_output_tokens": 0}}
    for node_key, count in improver_usage.tool_call_counts(store._db_path, run["id"]).items():
        per_node[node_key]["tool_calls"] = count
    trace = {"declared_outputs": {"work": {"result": "ok"}} if with_effect else {}}
    return {
        "run_id": run["id"],
        "status": "completed",
        "passed": True,
        "failed_checks": [],
        "trace": trace,
        "metrics": {
            "total_tokens": tokens,
            "cost": float(tokens),
            "wall_clock_seconds": 1.0,
            "per_node": per_node,
        },
    }


def _decide(
    tmp_path: Path, monkeypatch, before: dict, after: dict, **session_fields: Any
) -> tuple[dict[str, Any], Path]:
    session_dir = tmp_path / "session"
    session_dir.mkdir()
    target = tmp_path / "demo.yaml"
    target.write_text(yaml.safe_dump(BEFORE_YAML, sort_keys=False), encoding="utf-8")
    scratch = tmp_path / "scratch.yaml"
    scratch.write_text(target.read_text(encoding="utf-8"), encoding="utf-8")
    (session_dir / "before.json").write_text(json.dumps([before]), encoding="utf-8")
    (session_dir / "after.json").write_text(json.dumps([after]), encoding="utf-8")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"effects": [EFFECT]}), encoding="utf-8")
    session = {
        "target_path": str(target),
        "scratch_path": str(scratch),
        "baseline_path": str(session_dir / "before.json"),
        "current_reference_path": str(session_dir / "before.json"),
        "target_hash": "h",
        "run_id": "session-run",
        "hypotheses": [],
        "runs_per_variant": 1,
        "inventory_path": str(inventory),
        "last_target_nodes": ["work", "precompute"],
        "loop_state": {
            "iteration": 0,
            "cap": 3,
            "budget": None,
            "spent": 0.0,
            "consecutive_no_keep": 0,
        },
    } | session_fields
    (session_dir / "session.json").write_text(json.dumps(session), encoding="utf-8")

    def run_step(step_inputs: dict[str, str], command) -> None:
        input_path = tmp_path / "input.json"
        input_path.write_text(json.dumps(step_inputs), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_path))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(tmp_path / "output.json"))
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
        monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
        assert command() == 0

    run_step(
        {"session_dir": str(session_dir), "edit": json.dumps(OFFLOAD_EDIT), "category": "offload"},
        improver_pipeline.cmd_apply_proposal,
    )
    run_step(
        {
            "session_dir": str(session_dir),
            "category": "offload",
            "signature": "sig",
            "skipped": "false",
            "after_path": str(session_dir / "after.json"),
            "change_summary": "offload git state",
        },
        improver_pipeline.cmd_decide,
    )
    findings = improver_findings.load(improver_findings.findings_path(target))
    hypotheses = (
        next(iter(findings["targets"].values()))["hypotheses"]
        if "targets" in findings
        else findings["hypotheses"]
    )
    return hypotheses[-1], scratch


def test_offload_is_kept_when_tool_calls_and_tokens_fall_and_effects_survive(
    tmp_path, monkeypatch
) -> None:
    before = _recorded_run(tmp_path, "before", tool_calls=6, tokens=1000)
    after = _recorded_run(tmp_path, "after", tool_calls=2, tokens=400)

    hypothesis, scratch = _decide(tmp_path, monkeypatch, before, after)

    assert hypothesis["verdict"] == "kept"
    assert "precompute" in yaml.safe_load(scratch.read_text(encoding="utf-8"))["pipeline"]["nodes"]


def test_an_offload_measured_on_the_whole_pipeline_is_decided(tmp_path, monkeypatch) -> None:
    """A new script node has no recorded output, so the measurement falls back to the whole target."""
    before = _recorded_run(tmp_path, "before", tool_calls=0, tokens=14696)
    after = _recorded_run(tmp_path, "after", tool_calls=0, tokens=7200)
    for run in (before, after):
        run["metrics"]["per_node"]["work"]["tool_calls"] = 0

    hypothesis, _scratch = _decide(
        tmp_path,
        monkeypatch,
        before,
        after,
        last_target_nodes=[],
        last_touched_nodes=["work", "precompute"],
    )

    assert hypothesis["verdict"] == "kept"
    assert "tokens fell (14696" in hypothesis["reason"]


def test_offload_is_reverted_when_tool_calls_do_not_fall(tmp_path, monkeypatch) -> None:
    before = _recorded_run(tmp_path, "before", tool_calls=4, tokens=1000)
    after = _recorded_run(tmp_path, "after", tool_calls=4, tokens=400)

    hypothesis, scratch = _decide(tmp_path, monkeypatch, before, after)

    assert hypothesis["verdict"] == "reverted"
    assert "tool calls" in hypothesis["reason"]
    assert (
        "precompute" not in yaml.safe_load(scratch.read_text(encoding="utf-8"))["pipeline"]["nodes"]
    )


def test_offload_is_reverted_naming_a_missing_inventory_effect(tmp_path, monkeypatch) -> None:
    before = _recorded_run(tmp_path, "before", tool_calls=6, tokens=1000)
    after = _recorded_run(tmp_path, "after", tool_calls=2, tokens=400, with_effect=False)

    hypothesis, scratch = _decide(tmp_path, monkeypatch, before, after)

    assert hypothesis["verdict"] == "reverted"
    assert EFFECT["id"] in hypothesis["reason"]
    assert (
        "precompute" not in yaml.safe_load(scratch.read_text(encoding="utf-8"))["pipeline"]["nodes"]
    )
