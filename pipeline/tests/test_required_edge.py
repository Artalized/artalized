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

"""A required edge skips a node whose producer was skipped (REQ-EXTENSION-148).

A choice projected as branches puts the condition of an arm once, on the arm's first node.
Every later node of the arm reads its predecessor through a ``required`` edge, so it is skipped
with the arm even when it also reads a value from a live node before the choice. The node after
the choice waits for the last node of every arm and runs once.
"""

import json
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import NodeRunStatus, RunStatus
from artalized_pipeline.stub_paths import simulate_terminals

ARMS = ("alpha", "beta", "gamma")


def _marker_script(marker: str, line: str) -> str:
    return f"touch {marker}; echo {line}"


def _arm_nodes(arm: str) -> dict:
    """The two nodes of one arm: a first node carrying the arm's condition, and a later node."""
    return {
        f"{arm}_first": {
            "type": "script",
            "script": _marker_script(f"{arm}_first.ran", f"{arm}-first"),
            "outputs": {"output": "stdout"},
            "input": {
                "arm": {
                    "from": "${nodes.select.ARM}",
                    "when": f"nodes.select.ARM == '{arm}'",
                },
            },
        },
        f"{arm}_second": {
            "type": "script",
            "script": _marker_script(f"{arm}_second.ran", f"{arm}-second"),
            "outputs": {"output": "stdout"},
            "input": {
                "previous": {"from": f"${{nodes.{arm}_first.output}}", "required": True},
                "context": "${nodes.context.output}",
            },
        },
    }


def _choice_pipeline(taken: str) -> dict:
    nodes: dict = {
        "context": {
            "type": "script",
            "script": _marker_script("context.ran", "ctx"),
            "outputs": {"output": "stdout"},
        },
        "select": {
            "type": "script",
            "command": f"touch select.ran; printf 'ARM={taken}\\n'",
            "outputs": {"ARM": {"type": "string", "required": True}},
            "input": {"context": "${nodes.context.output}"},
        },
    }
    for arm in ARMS:
        nodes.update(_arm_nodes(arm))
    nodes["join"] = {
        "type": "script",
        "script": _marker_script("join.ran", "join"),
        "outputs": {"output": "stdout"},
        "input": {f"after_{arm}": f"${{nodes.{arm}_second.output}}" for arm in ARMS},
    }
    return h.minimal_pipeline(nodes)


def _run(tmp_path, taken: str) -> dict:
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, _choice_pipeline(taken))
    store = h.make_store(tmp_path)
    h.register(store, "required-edge")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("required-edge", "main")
    run = identity_store.create_run(
        pipeline_id="required-edge",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-required-edge",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    run_pipeline(
        "required-edge",
        pipeline_path,
        tmp_path,
        store,
        run_id=run["id"],
        identity_store=identity_store,
    )
    return identity_store.list_node_runs(run["id"])


@pytest.mark.parametrize("taken", ARMS)
def test_a_choice_runs_one_arm_and_skips_every_node_of_the_others(tmp_path, taken):
    node_runs = _run(tmp_path, taken)

    status_by_node = {(row["short_id"] or row["node_id"]): row["status"] for row in node_runs}
    for arm in ARMS:
        for position in ("first", "second"):
            node = f"{arm}_{position}"
            ran_marker = tmp_path / f"{node}.ran"
            if arm == taken:
                assert status_by_node[node] == NodeRunStatus.COMPLETED.value, node
                assert ran_marker.exists(), node
            else:
                assert status_by_node[node] == NodeRunStatus.SKIPPED.value, node
                assert not ran_marker.exists(), f"{node} started its script"


@pytest.mark.parametrize("taken", ARMS)
def test_the_node_after_the_choice_runs_once_after_the_taken_arm(tmp_path, taken):
    node_runs = _run(tmp_path, taken)

    join_rows = [row for row in node_runs if (row["short_id"] or row["node_id"]) == "join"]
    assert len(join_rows) == 1
    assert join_rows[0]["status"] == NodeRunStatus.COMPLETED.value
    names_in_start_order = [row["short_id"] or row["node_id"] for row in node_runs]
    assert names_in_start_order.index(f"{taken}_second") < names_in_start_order.index("join")


def test_a_node_without_a_required_edge_keeps_running_when_its_producer_is_skipped(tmp_path):
    h.write_model_mapping(tmp_path)
    pipeline = _choice_pipeline("alpha")
    pipeline["pipeline"]["nodes"]["beta_second"]["input"]["previous"] = "${nodes.beta_first.output}"
    pipeline_path = h.write_pipeline(tmp_path, pipeline)
    store = h.make_store(tmp_path)
    h.register(store, "required-edge")

    run_pipeline("required-edge", pipeline_path, tmp_path, store)

    assert (tmp_path / "beta_second.ran").exists()


def test_a_required_edge_that_is_not_a_boolean_is_refused(tmp_path):
    pipeline = _choice_pipeline("alpha")
    pipeline["pipeline"]["nodes"]["beta_second"]["input"]["previous"]["required"] = "yes"
    pipeline_path = h.write_pipeline(tmp_path, pipeline)

    with pytest.raises(PipelineStartupError, match="required"):
        load_pipeline_config(pipeline_path, workspace_root=tmp_path)


def test_a_required_edge_can_carry_a_condition_too(tmp_path):
    pipeline = _choice_pipeline("alpha")
    pipeline["pipeline"]["nodes"]["beta_second"]["input"]["previous"]["when"] = (
        "nodes.beta_first.output != 'never'"
    )
    pipeline_path = h.write_pipeline(tmp_path, pipeline)

    config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

    node = next(candidate for candidate in config.nodes if candidate.id == "beta_second")
    assert node.required_inputs == frozenset({"previous"})
    assert "previous" in node.input_conditions


def test_a_required_edge_must_read_an_upstream_node(tmp_path):
    pipeline = _choice_pipeline("alpha")
    pipeline["pipeline"]["nodes"]["beta_second"]["input"]["previous"]["from"] = "literal"
    pipeline_path = h.write_pipeline(tmp_path, pipeline)

    with pytest.raises(PipelineStartupError, match="required"):
        validate_pipeline_startup(tmp_path, pipeline_path)


def test_a_required_edge_skips_a_node_inside_a_fan_out_branch_with_its_skipped_producer(tmp_path):
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "splitter": {"type": "fan-out", "items": ["1", "-1"]},
                "decide": {
                    "type": "script",
                    "script": "echo decide",
                    "input": {"item": "${nodes.splitter.output}"},
                    "outputs": {"value": {"type": "number"}},
                },
                "gated": {
                    "type": "script",
                    "script": "echo gated",
                    "outputs": {"output": "stdout"},
                    "input": {
                        "upstream_output": {
                            "from": "${nodes.decide.value}",
                            "when": "nodes.decide.value > 0",
                        }
                    },
                },
                "after": {
                    "type": "script",
                    "script": "echo after",
                    "outputs": {"output": "stdout"},
                    "input": {
                        "previous": {"from": "${nodes.gated.output}", "required": True},
                        "context": "${nodes.decide.value}",
                    },
                },
            }
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, "required-fanout")
    executed: list[tuple[str, str]] = []

    def fake_execute(node, *args, upstream_input=None, **kwargs):
        executed.append((node.id, str(upstream_input)))
        if node.id == "decide":
            return json.dumps({"value": int(upstream_input)}), None
        return json.dumps({"output": f"{node.id}-ran"}), None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline("required-fanout", pipeline_path, tmp_path, store)

    executed_ids = [node_id for node_id, _ in executed]
    assert executed_ids.count("gated") == 1
    assert executed_ids.count("after") == 1
    negative_after = store.get_variable(
        "required-fanout", "nodes.splitter.branches.1.nodes.after.output", "output"
    )
    assert negative_after == ""


def test_the_stub_path_simulation_skips_an_arm_node_with_its_skipped_producer(tmp_path):
    h.write_model_mapping(tmp_path)
    pipeline = _choice_pipeline("alpha")
    pipeline_path = h.write_pipeline(tmp_path, pipeline)
    config = validate_pipeline_startup(tmp_path, pipeline_path)

    simulated = simulate_terminals(config, set(), {})

    assert "join" in simulated
