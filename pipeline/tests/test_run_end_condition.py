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

"""A node's ``ends_run`` can hold only for one of its own outcomes (REQ-PIPELINE-127).

AC-001: the ending applies when the node's routing channel or typed output satisfies
the ``when`` condition; otherwise the node routes along its edges. AC-002: startup
refuses a condition that does not read the node's own outcome.
"""

import copy

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import RunStatus
from tests.test_run_control import _ran, _start

PARKED_MESSAGE = "Parked: ${nodes.wait.reason}"


def _wait_nodes(exit_code: int, when: dict | None = None) -> dict:
    """``wait`` routes on its exit code and ends the run only on the ``parked`` channel."""
    ending: dict = {"status": "completed", "message": PARKED_MESSAGE}
    ending["when"] = when if when is not None else {"channel": "parked"}
    return {
        "wait": {
            "type": "script",
            "script": (
                'printf \'{"reason": "merge pending", "merged": false}\' '
                f'> "$ARTALIZED_OUTPUT_FILE"; exit {exit_code}'
            ),
            "outputs": {
                "mode": "return_code",
                "map": {"0": "merged", "3": "parked"},
                "reason": {"type": "string"},
                "merged": {"type": "boolean"},
            },
            "ends_run": ending,
        },
        "teardown": {
            "type": "script",
            "script": "echo teardown",
            "input": {"route": "${nodes.wait.merged}"},
        },
        "parked_after": {
            "type": "script",
            "script": "echo parked-after",
            "input": {"route": "${nodes.wait.parked}"},
        },
    }


class TestAConditionedEndingAppliesToItsOwnOutcomeOnly:
    def test_the_conditioned_exit_code_ends_the_run_with_the_declared_status_and_message(
        self, tmp_path
    ) -> None:
        _, identity_store, run_id, error = _start(tmp_path, _wait_nodes(3), "pipe-cond-parked")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "completed"
        assert run["end_message"] == "Parked: merge pending"
        assert _ran(identity_store, run_id) == {"wait"}
        failed = [n for n in identity_store.list_node_runs(run_id) if n["status"] == "failed"]
        assert failed == []

    def test_another_exit_code_routes_downstream_and_the_run_completes(self, tmp_path) -> None:
        _, identity_store, run_id, error = _start(tmp_path, _wait_nodes(0), "pipe-cond-merged")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] is None
        assert _ran(identity_store, run_id) == {"wait", "teardown"}
        settled = identity_store.transition_run(run_id, RunStatus.COMPLETED)
        assert settled["status"] == RunStatus.COMPLETED.value

    def test_a_typed_output_value_ends_the_run_when_it_matches(self, tmp_path) -> None:
        when = {"output": "merged", "equals": False}
        _, identity_store, run_id, error = _start(tmp_path, _wait_nodes(0, when), "pipe-cond-out")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "completed"
        assert _ran(identity_store, run_id) == {"wait"}

    def test_a_typed_output_value_that_differs_does_not_end_the_run(self, tmp_path) -> None:
        when = {"output": "merged", "equals": True}
        _, identity_store, run_id, error = _start(tmp_path, _wait_nodes(0, when), "pipe-cond-diff")

        assert error is None
        assert identity_store.get_run(run_id)["end_status"] is None
        assert _ran(identity_store, run_id) == {"wait", "teardown"}

    def test_an_unconditional_ending_ends_the_run_whatever_the_exit_code(self, tmp_path) -> None:
        nodes = _wait_nodes(0)
        del nodes["wait"]["ends_run"]["when"]

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-uncond")

        assert error is None
        assert identity_store.get_run(run_id)["end_status"] == "completed"
        assert _ran(identity_store, run_id) == {"wait"}


def _condition_error(tmp_path, when: dict, mutate=None) -> str:
    nodes = copy.deepcopy(_wait_nodes(3, when))
    if mutate is not None:
        mutate(nodes)
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    with pytest.raises((ValueError, PipelineStartupError)) as raised:
        load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        validate_pipeline_startup(tmp_path, pipeline_path)
    return str(raised.value)


class TestStartupRefusesAMalformedCondition:
    def test_a_channel_the_routing_block_does_not_declare(self, tmp_path) -> None:
        message = _condition_error(tmp_path, {"channel": "ghost"})

        assert "node 'wait'" in message
        assert "ghost" in message

    def test_an_output_key_the_node_does_not_declare(self, tmp_path) -> None:
        message = _condition_error(tmp_path, {"output": "ghost", "equals": "x"})

        assert "node 'wait'" in message
        assert "ghost" in message

    def test_a_value_of_the_wrong_type_for_the_output(self, tmp_path) -> None:
        message = _condition_error(tmp_path, {"output": "merged", "equals": "yes"})

        assert "node 'wait'" in message
        assert "merged" in message

    def test_an_unknown_key_in_the_condition(self, tmp_path) -> None:
        message = _condition_error(tmp_path, {"channel": "parked", "colour": "red"})

        assert "node 'wait'" in message
        assert "colour" in message

    def test_a_condition_on_a_node_with_neither_routing_nor_typed_outputs(self, tmp_path) -> None:
        def strip_outcomes(nodes: dict) -> None:
            nodes["wait"].pop("outputs")
            nodes["teardown"]["input"] = {}
            nodes["parked_after"]["input"] = {}

        message = _condition_error(tmp_path, {"channel": "parked"}, strip_outcomes)

        assert "node 'wait'" in message
        assert "neither" in message


class TestAChannelReadOnlyByTheEndingCountsAsConsumed:
    """A channel read only by the node's own ``ends_run.when`` needs no downstream input."""

    @staticmethod
    def _without_parked_consumer(nodes: dict) -> None:
        del nodes["parked_after"]

    def test_the_channel_read_by_ends_run_when_needs_no_downstream_consumer(self, tmp_path) -> None:
        nodes = _wait_nodes(3)
        self._without_parked_consumer(nodes)

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-cond-no-consumer")

        assert error is None
        assert identity_store.get_run(run_id)["end_status"] == "completed"
        assert _ran(identity_store, run_id) == {"wait"}

    def test_another_exit_code_still_routes_the_other_channel_downstream(self, tmp_path) -> None:
        nodes = _wait_nodes(0)
        self._without_parked_consumer(nodes)

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-cond-no-consumer-ok")

        assert error is None
        assert identity_store.get_run(run_id)["end_status"] is None
        assert _ran(identity_store, run_id) == {"wait", "teardown"}

    def test_a_declared_channel_the_ending_does_not_read_still_needs_a_consumer(
        self, tmp_path
    ) -> None:
        def drop_parked_consumer_and_read_merged(nodes: dict) -> None:
            self._without_parked_consumer(nodes)
            nodes["wait"]["outputs"]["map"]["5"] = "unread"

        message = _condition_error(
            tmp_path, {"channel": "parked"}, drop_parked_consumer_and_read_merged
        )

        assert "node 'wait'" in message
        assert "declared output 'unread' has no downstream consumer" in message
        assert "declared output 'parked'" not in message

    def test_a_channel_the_ending_does_not_read_is_refused_when_nothing_consumes_it(
        self, tmp_path
    ) -> None:
        message = _condition_error(
            tmp_path,
            {"output": "merged", "equals": False},
            self._without_parked_consumer,
        )

        assert "declared output 'parked' has no downstream consumer" in message
