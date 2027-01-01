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

"""Watchdog incident reporting around pipeline-call nodes and repair verdict reasons.

A pipeline-call node that fails because a node inside its sub-pipeline failed must not run a second,
empty watchdog recovery: the inner node already recovered (or failed to) and recorded the incident
that says so. A node the watchdog cannot repair at all ends after one cycle, and an inner incident
carries the reason the repair pipeline gave for publishing no patch. Runs go through the real engine,
the way ``test_watchdog_final_verdict`` does.
"""

from pathlib import Path
from types import SimpleNamespace

import yaml

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.watchdog_repair import REPAIR_REASON_OUTPUT, REPAIR_VERDICT_OUTPUT
from tests.test_watchdog_final_verdict import ATTEMPT_LOG, _attempts_made
from tests.test_watchdog_repair_pipeline import (
    _build_workspace,
    _repair_inputs_declaration,
    _run_expecting_failure,
    _write_script,
)

REPAIR_REASON = "not_repairable: /tmp is out of inodes, which no edit of the node can fix"


def _write_reasoning_repair_pipeline(workspace: Path, *, reason: str | None) -> None:
    """Write a repair fixture that logs each attempt and publishes no patch.

    It returns the final verdict, and ``reason`` as its optional ``repair_reason`` output when given.
    """
    script = f"echo attempt >> '{workspace / ATTEMPT_LOG}'\nprintf final\n"
    nodes = {
        "begin": {"type": "start", "run_lane": "main"},
        "decide": {
            "type": "script",
            "script": script,
            "outputs": {"output": "stdout"},
            "input": {"upstream_output": "${nodes.begin.output}"},
        },
    }
    outputs = {REPAIR_VERDICT_OUTPUT: {"type": "string", "value": "${nodes.decide.output}"}}
    if reason is not None:
        outputs[REPAIR_REASON_OUTPUT] = {"type": "string", "value": reason}
    config = {
        "id": "repair-fixture",
        "inputs": _repair_inputs_declaration(),
        "nodes": nodes,
        "outputs": outputs,
    }
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    (pipelines / "repair-fixture.yaml").write_text(yaml.dump({"pipeline": config}))


def _write_failing_callee(workspace: Path) -> None:
    """Write the sub-pipeline `callee`, whose only node fails and which has the same watchdog."""
    _write_script(workspace / "scripts" / "broken.sh", "echo installed-broken >&2\nexit 1\n")
    config = {
        "id": "callee",
        "nodes": {
            "flaky": {
                "type": "script",
                "script": "scripts/broken.sh",
                "outputs": {"output": "stdout"},
            }
        },
        "watchdog": {"pipeline": "repair-fixture", "max_attempts": 2},
    }
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    (pipelines / "callee.yaml").write_text(yaml.dump({"pipeline": config}))


def _write_calling_pipeline(workspace: Path) -> None:
    h.write_model_mapping(workspace)
    h.write_binding(workspace, "callee", "default", {})
    h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {"call": {"type": "pipeline", "pipeline": "callee"}},
            watchdog={"pipeline": "repair-fixture", "max_attempts": 2},
        ),
    )


class TestAnInnerFailureIsReportedByTheInnerIncident:
    def test_the_call_node_incident_points_at_the_inner_incident_and_runs_no_recovery(
        self, tmp_path
    ):
        _write_reasoning_repair_pipeline(tmp_path, reason=None)
        _write_failing_callee(tmp_path)
        _write_calling_pipeline(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        incidents = store.list_incidents()
        inner = next(row for row in incidents if row["node_type"] == "script")
        outer = next(row for row in incidents if row["node_type"] == "pipeline")
        assert outer["run_id"] == run_id
        assert inner["run_id"].startswith(f"{run_id}/")
        assert outer["suggested_fix"] == (
            "failure inside sub-pipeline node 'flaky'; "
            f"watchdog recovery was handled there (incident {inner['id']})"
        )
        assert outer["attempts"] is None
        assert outer["budget_consumed"] is None
        assert _attempts_made(tmp_path) == 1
        assert inner["attempts"] == 1


class TestAnUnrepairableNodeEndsAfterOneCycle:
    def test_a_node_without_a_patched_rerun_is_diagnosed_once_whatever_the_cap(self):
        node = engine.PipelineNode(id="call", type=engine.NodeType.PIPELINE)
        watchdog = engine.WatchdogConfig(pipeline="repair-fixture", max_attempts=3)
        ctx = SimpleNamespace(
            config=SimpleNamespace(watchdog=watchdog),
            identity_store=None,
            run_budget=None,
            run_id="run-1",
            pipeline_id="outer",
        )

        outcome = engine._attempt_agent_watchdog_recovery(
            ctx,
            storage_key="call",
            node_type="pipeline",
            failure_reason="Pipeline node 'call': boom",
            output_detail=None,
            node=node,
            patched_rerun=None,
        )

        assert outcome.attempts_made == 1
        assert not outcome.recovered
        assert "node type 'pipeline' is not repairable by the watchdog" in outcome.diagnosis


class TestTheRepairReasonReachesTheIncident:
    def test_the_reason_the_repair_pipeline_gave_is_in_the_suggested_fix(self, tmp_path):
        _write_reasoning_repair_pipeline(tmp_path, reason=REPAIR_REASON)
        _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        suggested_fix = store.list_incidents(run_id=run_id)[0]["suggested_fix"]
        assert REPAIR_REASON in suggested_fix
        assert "published no patched copy" in suggested_fix
