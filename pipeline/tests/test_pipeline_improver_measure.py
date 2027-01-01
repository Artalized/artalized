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

"""Engine-integration tests for the pipeline improver's measurement runner.

Runs `measure_variant` for real against a tiny three-node pipeline (one
plain start node, one `agent` node bound to the improver's own
`improver-simulated-user` mock workflow (task 03) standing in for a mock
agent, and one interactive script HITL node copied verbatim from
`packs/reference/pipelines/example-hitl.yaml`), under a subprocess
`artalized-engine run` per measured run -- exactly the shape
`measure_variant` drives in production. Every engine invocation this test
starts is bounded by `measure_variant`'s own wall-clock cap, so a hang
degrades to a clear `MeasurementError` instead of an unbounded pytest hang.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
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

import improver_exercises as exercises_mod  # noqa: E402
import improver_measure as measure_mod  # noqa: E402
import run_measurement as rm  # noqa: E402

from tests._improver_exercise_helpers import exercise_body, write_exercises  # noqa: E402

_CONTRACT_NAME = "improver-simulated-user"
_PIPELINE_ID = "improver-measure-target"

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ARTALIZED_PACK = _REPO_ROOT / "packs" / "artalized"


def _write_caller_workspace(caller_workspace: Path) -> None:
    """`.artalized/` content `_install_workspace_content` copies into every run clone.

    Reuses the pipeline improver's own `improver-simulated-user` contract,
    node bundle and mock workflow (task 03) rather than a hand-rolled fake AI
    tool: an `agent` node always spawns the engine's auto-wired MCP server
    (`execute_agent_node`), so a plain CLI double that never speaks MCP
    would hang the run rather than exercise it. `artalized-mock-agent` is
    the real MCP-aware tool the mock profile drives.
    """
    contracts_dir = caller_workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(
        _ARTALIZED_PACK / "contracts" / f"{_CONTRACT_NAME}.json",
        contracts_dir / f"{_CONTRACT_NAME}.json",
    )

    nodes_dir = caller_workspace / ".artalized" / "nodes" / _CONTRACT_NAME
    shutil.copytree(_ARTALIZED_PACK / "nodes" / _CONTRACT_NAME, nodes_dir)

    mock_workflows_dir = caller_workspace / ".artalized" / "mock-workflows"
    mock_workflows_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(
        _ARTALIZED_PACK / "mock-workflows" / f"{_CONTRACT_NAME}.yaml",
        mock_workflows_dir / f"{_CONTRACT_NAME}.yaml",
    )

    bindings_dir = caller_workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "binding": {
            "pipeline": _PIPELINE_ID,
            "profile": "mock",
            "ai_tool": "artalized-mock-agent",
            "resolve": {_CONTRACT_NAME: f"mock:{_CONTRACT_NAME}"},
        }
    }
    (bindings_dir / f"{_PIPELINE_ID}.mock.binding.yaml").write_text(yaml.dump(body))


def _write_target_pipeline(directory: Path) -> Path:
    config = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "mock",
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "report": {
                    "type": "agent",
                    "contract": _CONTRACT_NAME,
                    "additional_context": "Narrate something.",
                    "input": {
                        "intent": "narrator",
                        "prompt": "Narrate something.",
                        "conversation": "${nodes.begin.output}",
                    },
                },
                "confirm": {
                    "type": "script",
                    "interactive": True,
                    "label": "Confirm to continue",
                    "script": (
                        'printf \'{"prompt": "Confirm?", "type": "choice", '
                        '"choices": ["yes", "no"]}\' > "$ARTALIZED_DIALOG_DIR/request.json"\n'
                        'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.1; done\n'
                        'python3 -c "import json,os; '
                        "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
                        "d=json.load(open(f)); os.unlink(f); print(d['response'])\"\n"
                    ),
                    "input": {"upstream_output": "${nodes.report.output}"},
                    "outputs": {"output": "stdout"},
                },
            },
        }
    }
    path = directory / f"{_PIPELINE_ID}.scratch.yaml"
    path.write_text(yaml.dump(config))
    return path


@pytest.fixture()
def _measurement_setup(tmp_path, monkeypatch):
    caller_workspace = tmp_path / "caller"
    caller_workspace.mkdir()
    _write_caller_workspace(caller_workspace)

    # A fully-controlled mock-profile run needs no host sandboxing, matching
    # the documented escape hatch other engine-subprocess tests use
    # (test_non_streaming_usage_capture.py, test_served_model_run_record.py).
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

    scratch_pipeline = _write_target_pipeline(tmp_path)
    write_exercises(
        scratch_pipeline,
        {"default": exercise_body(answers=[{"match": "Confirm?", "response": "yes"}])},
    )
    exercises = exercises_mod.ExerciseSelection(scratch_pipeline, ["default"])

    return caller_workspace, scratch_pipeline, exercises


def _node_from_aggregate(key: str, aggregate: dict) -> rm.NodeMeasurement:
    return rm.NodeMeasurement(
        key=key,
        node_id=key,
        short_id=None,
        status="completed",
        usage={column: aggregate.get(column) for column in rm.USAGE_COLUMNS},
        reported_cost=aggregate.get("reported_cost"),
        served_model=aggregate.get("served_model"),
        wall_clock_seconds=None,
    )


class TestLedgerAggregation:
    """REQ-PIPELINE-082: usage/cost is derived from the `node_run_usage`
    ledger's rows, not `node_runs`' own (now-derived-cache) usage columns --
    unit coverage for the pure aggregation helpers, complementing the e2e
    `TestMeasureVariant` coverage below (whose mock agent reports no usage
    at all, so it alone cannot exercise a genuine multi-attempt sum)."""

    def test_sums_multiple_reporting_attempts_for_one_node_run(self):
        ledger_rows = [
            {
                "node_run_id": "nr-1",
                "usage_reported": 1,
                "usage_input_tokens": 10,
                "usage_output_tokens": 5,
                "usage_cache_creation_tokens": None,
                "usage_cache_read_tokens": None,
                "usage_thinking_tokens": None,
                "reported_cost": 0.01,
                "served_model": "claude-sonnet-5",
            },
            {
                "node_run_id": "nr-1",
                "usage_reported": 1,
                "usage_input_tokens": 20,
                "usage_output_tokens": 8,
                "usage_cache_creation_tokens": None,
                "usage_cache_read_tokens": None,
                "usage_thinking_tokens": None,
                "reported_cost": 0.02,
                "served_model": "claude-sonnet-5",
            },
        ]

        by_node_run = rm.aggregate_ledger_by_node_run(ledger_rows)

        agg = by_node_run["nr-1"]
        assert agg["usage_input_tokens"] == 30
        assert agg["usage_output_tokens"] == 13
        assert agg["reported_cost"] == pytest.approx(0.03)
        assert agg["served_model"] == "claude-sonnet-5"

    def test_absent_usage_reported_row_is_excluded_not_zeroed(self):
        """AC-002: an invocation with `usage_reported: 0` must not contribute
        a false zero to the node run's aggregate."""
        ledger_rows = [
            {
                "node_run_id": "nr-1",
                "usage_reported": 0,
                "usage_input_tokens": None,
                "usage_output_tokens": None,
                "usage_cache_creation_tokens": None,
                "usage_cache_read_tokens": None,
                "usage_thinking_tokens": None,
                "reported_cost": None,
                "served_model": None,
            },
        ]

        by_node_run = rm.aggregate_ledger_by_node_run(ledger_rows)

        assert by_node_run == {}

    def test_sum_usage_and_cost_across_node_runs(self):
        by_node_run = rm.aggregate_ledger_by_node_run(
            [
                {
                    "node_run_id": "nr-1",
                    "usage_reported": 1,
                    "usage_input_tokens": 10,
                    "usage_output_tokens": 5,
                    "usage_cache_creation_tokens": None,
                    "usage_cache_read_tokens": None,
                    "usage_thinking_tokens": None,
                    "reported_cost": 0.01,
                    "served_model": "m",
                },
                {
                    "node_run_id": "nr-2",
                    "usage_reported": 1,
                    "usage_input_tokens": 3,
                    "usage_output_tokens": 1,
                    "usage_cache_creation_tokens": None,
                    "usage_cache_read_tokens": None,
                    "usage_thinking_tokens": None,
                    "reported_cost": 0.005,
                    "served_model": "m",
                },
            ]
        )
        record = rm.RunRecord(
            run_id="r",
            status="completed",
            nodes=[_node_from_aggregate(key, by_node_run[key]) for key in ("nr-1", "nr-2")],
        )

        assert rm.total_tokens(record) == 19
        assert rm.total_cost(record) == pytest.approx(0.015)

    def test_sum_usage_is_none_when_nothing_reported(self):
        record = rm.RunRecord(
            run_id="r",
            status="completed",
            nodes=[
                _node_from_aggregate(
                    "nr-1",
                    {column: None for column in rm.USAGE_COLUMNS}
                    | {"reported_cost": None, "served_model": None},
                )
            ],
        )

        assert rm.total_tokens(record) is None
        assert rm.total_cost(record) is None


class TestMeasureVariant:
    def test_measures_n_runs_with_fresh_isolated_copies(self, _measurement_setup):
        caller_workspace, scratch_pipeline, exercises = _measurement_setup

        measurements = measure_mod.measure_variant(
            scratch_pipeline,
            exercises,
            runs=2,
            binding_profile="mock",
            caller_workspace=caller_workspace,
            timeout_seconds=60,
        )

        assert len(measurements) == 2
        for measurement in measurements:
            assert measurement.status == "completed"
            assert measurement.passed is True

    def test_every_measurement_records_provenance_and_wall_clock(self, _measurement_setup):
        caller_workspace, scratch_pipeline, fixture = _measurement_setup

        measurements = measure_mod.measure_variant(
            scratch_pipeline,
            fixture,
            runs=2,
            binding_profile="mock",
            caller_workspace=caller_workspace,
        )

        for measurement in measurements:
            provenance = measurement.provenance
            for key in (
                "engine_version",
                "pack_versions",
                "framework_versions",
                "ai_cli_version",
                "served_models",
                "content_hash",
                "exercise_name",
            ):
                assert key in provenance
            assert isinstance(provenance["pack_versions"], dict)
            assert isinstance(provenance["served_models"], dict)
            assert provenance["content_hash"].startswith("sha256:")
            assert provenance["exercise_name"]
            assert measurement.metrics["wall_clock_seconds"] > 0
            per_node = measurement.metrics["per_node"]
            assert per_node
            assert any((node["wall_clock_seconds"] or 0) > 0 for node in per_node.values())
            assert "wall_clock_seconds" in measurement.to_dict()["metrics"]

    def test_usage_read_from_db_matches_agent_report(self, _measurement_setup):
        """`artalized-mock-agent` reports no usage at all -- the measurement
        runner must read that absence back verbatim (`None`), never estimate
        a figure of its own (AC-004)."""
        caller_workspace, scratch_pipeline, exercises = _measurement_setup

        [measurement] = measure_mod.measure_variant(
            scratch_pipeline,
            exercises,
            runs=1,
            binding_profile="mock",
            caller_workspace=caller_workspace,
            timeout_seconds=60,
        )

        report_usage = measurement.metrics["per_node"]["report"]
        assert report_usage["usage_input_tokens"] is None
        assert report_usage["usage_output_tokens"] is None
        assert report_usage["reported_cost"] is None
        assert measurement.metrics["total_tokens"] is None
        assert measurement.metrics["cost"] is None
        # A node with no recorded turns carries no `turns` figure rather than 0.
        assert all(node.get("turns") != 0 for node in measurement.metrics["per_node"].values())

    def test_simulated_user_resolves_hitl_and_usage_excluded_from_total(self, _measurement_setup):
        caller_workspace, scratch_pipeline, exercises = _measurement_setup

        [measurement] = measure_mod.measure_variant(
            scratch_pipeline,
            exercises,
            runs=1,
            binding_profile="mock",
            caller_workspace=caller_workspace,
            timeout_seconds=60,
        )

        # The interactive node only completes if its HITL item was resolved --
        # a run left pending would have timed out and raised instead.
        assert measurement.status == "completed"
        confirm_usage = measurement.metrics["per_node"]["confirm"]
        assert all(v is None for k, v in confirm_usage.items() if k.startswith("usage_"))
        assert measurement.simulated_user_usage is None

    def test_caller_workspace_left_byte_identical(self, _measurement_setup):
        """Everything OUTSIDE the improver's own session scratch dir is
        untouched -- that scratch dir (`.artalized/improver/<session>/...`)
        is where the measurement's own fresh copies legitimately live."""
        caller_workspace, scratch_pipeline, exercises = _measurement_setup
        scratch_dir = caller_workspace / ".artalized" / "improver"

        def _snapshot() -> list[Path]:
            return sorted(
                p.relative_to(caller_workspace)
                for p in caller_workspace.rglob("*")
                if scratch_dir not in p.parents and p != scratch_dir
            )

        before = _snapshot()

        measure_mod.measure_variant(
            scratch_pipeline,
            exercises,
            runs=1,
            binding_profile="mock",
            caller_workspace=caller_workspace,
            timeout_seconds=60,
        )

        after = _snapshot()
        assert before == after

    def test_fresh_copies_are_distinct_directories(self, _measurement_setup):
        caller_workspace, scratch_pipeline, exercises = _measurement_setup

        measure_mod.measure_variant(
            scratch_pipeline,
            exercises,
            runs=2,
            binding_profile="mock",
            caller_workspace=caller_workspace,
            timeout_seconds=60,
        )

        session_dirs = list((caller_workspace / ".artalized" / "improver").glob("*/runs/*"))
        assert len(session_dirs) == 1
        run_dirs = sorted((session_dirs[0]).iterdir())
        assert len(run_dirs) == 2
        assert run_dirs[0] != run_dirs[1]
