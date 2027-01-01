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

"""The ledger rolls a child pipeline's cost up to its call node (REQ-PIPELINE-126 AC-006).

A two-level pipeline runs under one run row: the top pipeline calls ``outer`` (one
agent, plus a call to ``inner``), and ``inner`` runs one agent of its own. The
roll-up of each call node is compared with the sum of the node rows the ledger holds
under the child pipelines' own node ids.
"""

from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.node_turns import NodeTurn

# node id -> (input, output, cache creation, cache read, thinking tokens, cost, turns, model)
_USAGE = {
    "top_agent": (10, 1, 2, 3, 0, 0.10, 1, "claude-sonnet-5-5"),
    "outer_agent": (100, 20, 30, 40, 5, 0.50, 2, "claude-sonnet-5-5"),
    "inner_agent": (1000, 200, 300, 400, 50, 5.00, 3, "claude-opus-5-5"),
}


def _write_pipeline_file(workspace, name: str, nodes: dict) -> None:
    directory = workspace / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.yaml").write_text(yaml.dump({"pipeline": {"id": name, "nodes": nodes}}))
    h.write_binding(workspace, name, "default", {})


def _agent(**extra) -> dict:
    return {"type": "agent", "prompt": "work", **extra}


@pytest.fixture
def ledger(tmp_path):
    """Run the two-level pipeline and return ``(identity_store, run_id)``."""
    h.write_model_mapping(tmp_path)
    _write_pipeline_file(tmp_path, "inner", {"inner_agent": _agent()})
    _write_pipeline_file(
        tmp_path,
        "outer",
        {
            "outer_agent": _agent(),
            "call_inner": {
                "type": "pipeline",
                "pipeline": "inner",
                "input": {"u": "${nodes.outer_agent.output}"},
            },
        },
    )
    nodes = {
        "top_agent": _agent(),
        "call_outer": {
            "type": "pipeline",
            "pipeline": "outer",
            "input": {"u": "${nodes.top_agent.output}"},
        },
    }
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, "test-pipeline")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("test-pipeline", "main")
    run = identity_store.create_run(
        pipeline_id="test-pipeline",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)

    def fake_execute(node, *args, **kwargs):
        input_tokens, output_tokens, creation, read, thinking, cost, turns, model = _USAGE[node.id]
        usage_id = identity_store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=kwargs["node_run_id"],
            node_id=node.id,
            invocation_kind="agent_node",
            outcome_status="completed",
            usage_reported=True,
            usage_input_tokens=input_tokens,
            usage_output_tokens=output_tokens,
            usage_cache_creation_tokens=creation,
            usage_cache_read_tokens=read,
            usage_thinking_tokens=thinking,
            reported_cost=cost,
            served_model=model,
        )
        identity_store.append_turns_for_usage(
            usage_id,
            [
                NodeTurn(
                    turn_index=index,
                    turn_kind="tool_round_trip",
                    prompt_source=None,
                    tool_name="Read",
                )
                for index in range(turns)
            ],
        )
        return f"done {node.id}", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            "test-pipeline",
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return identity_store, run["id"]


def _sum(rows: list[dict], column: str) -> int | float:
    return sum(row[column] for row in rows)


def _ledger_rows_under(identity_store, run_id: str, node_ids: set[str]) -> list[dict]:
    return [
        row
        for row in identity_store.list_invocation_usage(run_id)
        if row["node_id"].split("/")[-1] in node_ids
    ]


class TestTheLedgerRollsAChildPipelinesCostUpToItsCallNode:
    def test_the_top_level_call_rolls_up_every_node_of_both_child_pipelines(self, ledger) -> None:
        identity_store, run_id = ledger
        rollup = {row["node_id"]: row for row in identity_store.list_call_node_usage(run_id)}

        outer = rollup["call_outer"]
        children = _ledger_rows_under(identity_store, run_id, {"outer_agent", "inner_agent"})
        assert outer["sub_run_depth"] == 0
        assert outer["invocations"] == 2
        assert outer["usage_input_tokens"] == _sum(children, "usage_input_tokens") == 1100
        assert outer["usage_output_tokens"] == _sum(children, "usage_output_tokens") == 220
        assert outer["usage_cache_creation_tokens"] == 330
        assert outer["usage_cache_read_tokens"] == 440
        assert outer["usage_thinking_tokens"] == 55
        assert outer["reported_cost"] == pytest.approx(_sum(children, "reported_cost"))
        assert outer["reported_cost"] == pytest.approx(5.50)
        assert outer["turns"] == 5

    def test_the_nested_call_rolls_up_only_its_own_child(self, ledger) -> None:
        identity_store, run_id = ledger
        rollup = {row["node_id"]: row for row in identity_store.list_call_node_usage(run_id)}

        inner = rollup["call_inner"]
        assert inner["sub_run_depth"] == 1
        assert inner["invocations"] == 1
        assert inner["usage_input_tokens"] == 1000
        assert inner["reported_cost"] == pytest.approx(5.00)
        assert inner["turns"] == 3
        assert inner["served_model"] == "claude-opus-5-5"

    def test_a_node_that_calls_nothing_has_no_roll_up_and_stays_out_of_the_call_figures(
        self, ledger
    ) -> None:
        identity_store, run_id = ledger
        rolled_up = {row["node_id"] for row in identity_store.list_call_node_usage(run_id)}

        assert rolled_up == {"call_outer", "call_inner"}
        outer = next(
            row
            for row in identity_store.list_call_node_usage(run_id)
            if row["node_id"] == "call_outer"
        )
        assert outer["usage_input_tokens"] == 1100  # top_agent's 10 is not a child of any call

    def test_a_call_over_mixed_models_names_no_single_model(self, ledger) -> None:
        identity_store, run_id = ledger
        outer = next(
            row
            for row in identity_store.list_call_node_usage(run_id)
            if row["node_id"] == "call_outer"
        )

        assert outer["served_model"] is None
        by_model = {entry["served_model"]: entry for entry in outer["by_model"]}
        assert by_model["claude-sonnet-5-5"]["usage_input_tokens"] == 100
        assert by_model["claude-opus-5-5"]["usage_input_tokens"] == 1000
        assert sum(entry["reported_cost"] for entry in by_model.values()) == pytest.approx(
            outer["reported_cost"]
        )

    def test_a_call_whose_children_reported_no_cost_reports_none_not_zero(self, tmp_path) -> None:
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("p", "main")
        run = identity_store.create_run("p", branch["id"], "api", "snap")
        call = identity_store.create_node_run(run["id"], "call", variable_scope=run["id"])
        child = identity_store.create_node_run(
            run["id"], "child", variable_scope=f"{run['id']}/call"
        )
        identity_store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=child["id"],
            node_id="child",
            invocation_kind="agent_node",
            outcome_status="completed",
            usage_reported=False,
        )

        (row,) = identity_store.list_call_node_usage(run["id"])

        assert row["node_id"] == "call"
        assert row["invocations"] == 1
        assert row["reported_cost"] is None
        assert row["usage_input_tokens"] is None
        assert call["id"] == row["call_node_run_id"]
