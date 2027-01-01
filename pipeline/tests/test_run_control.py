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

"""Run-level control: the non-interactive flag and the end-the-run primitive (REQ-PIPELINE-126).

AC-003: a gate that declares a ``non_interactive`` outcome takes it with no prompt
when the run is non-interactive, and asks otherwise. AC-004: a node with
``ends_run`` ends the run with a declared status and message, recorded on the run.
"""

from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.run_control import RunEndedFailure


def _create_run(tmp_path, pipeline_id: str, *, non_interactive: bool = False):
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
        non_interactive=non_interactive,
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return identity_store, run["id"]


def _start(tmp_path, nodes: dict, pipeline_id: str, *, non_interactive: bool | None = None):
    """Run ``nodes`` for real with a run row; returns ``(state, identity, run_id, error)``."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store, run_id = _create_run(
        tmp_path, pipeline_id, non_interactive=bool(non_interactive)
    )
    error: Exception | None = None
    try:
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run_id,
            identity_store=identity_store,
            non_interactive=non_interactive,
        )
    except Exception as exc:  # noqa: BLE001 - the run's own failure is what is asserted on
        error = exc
    return store, identity_store, run_id, error


def _ran(identity_store, run_id: str) -> set[str]:
    return {
        node_run["node_id"]
        for node_run in identity_store.list_node_runs(run_id)
        if node_run["status"] == "completed"
    }


def _ending_nodes(status: str) -> dict:
    """``check`` routes on its exit code; code 3 reaches ``stop`` which ends the run."""
    return {
        "check": {
            "type": "script",
            "script": 'printf \'{"reason": "nothing to plan"}\' > "$ARTALIZED_OUTPUT_FILE"; exit 3',
            "outputs": {
                "mode": "return_code",
                "map": {"0": "proceed", "3": "stop"},
                "reason": {"type": "string"},
            },
        },
        "proceed": {
            "type": "script",
            "script": "echo proceeding",
            "input": {"route": "${nodes.check.proceed}"},
        },
        "stop": {
            "type": "script",
            "script": "echo stopping",
            "input": {"route": "${nodes.check.stop}", "reason": "${nodes.check.reason}"},
            "outputs": {"said": "stdout"},
            "ends_run": {"status": status, "message": "Stopped: ${nodes.check.reason}"},
        },
        "after": {
            "type": "script",
            "script": "echo after",
            "input": {"said": "${nodes.stop.said}"},
        },
    }


class TestANodeEndsTheRunWithAStatusAndMessage:
    @pytest.mark.parametrize("status", ["completed", "halted"])
    def test_the_run_record_carries_the_status_and_message_and_nothing_downstream_runs(
        self, tmp_path, status
    ) -> None:
        _, identity_store, run_id, error = _start(tmp_path, _ending_nodes(status), f"pipe-{status}")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == status
        assert run["end_message"] == "Stopped: nothing to plan"
        assert _ran(identity_store, run_id) == {"check", "stop"}

    def test_a_halted_run_settles_as_the_incomplete_status_with_the_message(self, tmp_path) -> None:
        _, identity_store, run_id, _ = _start(tmp_path, _ending_nodes("halted"), "pipe-halt-settle")

        settled = identity_store.transition_run(run_id, RunStatus.COMPLETED)

        assert settled["status"] == RunStatus.INCOMPLETE.value
        assert identity_store.get_run(run_id)["failure_reason"] == "Stopped: nothing to plan"

    def test_a_completed_run_settles_completed(self, tmp_path) -> None:
        _, identity_store, run_id, _ = _start(tmp_path, _ending_nodes("completed"), "pipe-ok")

        settled = identity_store.transition_run(run_id, RunStatus.COMPLETED)

        assert settled["status"] == RunStatus.COMPLETED.value

    def test_a_failed_ending_fails_the_run_with_the_declared_message(self, tmp_path) -> None:
        _, identity_store, run_id, error = _start(tmp_path, _ending_nodes("failed"), "pipe-failed")

        assert isinstance(error, RunEndedFailure)
        assert str(error) == "Stopped: nothing to plan"
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "failed"
        assert run["end_message"] == "Stopped: nothing to plan"
        assert _ran(identity_store, run_id) == {"check", "stop"}

    def test_a_run_without_a_run_row_still_stops(self, tmp_path) -> None:
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(_ending_nodes("halted")))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-no-row")

        run_pipeline("pipe-no-row", pipeline_path, tmp_path, store)

        assert store.get_instance_rows("pipe-no-row", "after") == []
        assert [row["status"] for row in store.get_instance_rows("pipe-no-row", "stop")] == [
            "complete"
        ]

    def test_an_expression_with_no_value_reads_empty_instead_of_failing_the_ending(
        self, tmp_path
    ) -> None:
        nodes = _ending_nodes("halted")
        nodes["stop"]["ends_run"]["message"] = (
            "Stopped [${nodes.never_ran.value}]: ${nodes.check.reason}"
        )
        nodes["never_ran"] = {
            "type": "script",
            "script": "echo never",
            "outputs": {"value": "stdout"},
            "input": {"route": "${nodes.check.proceed}"},
        }

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-lenient")

        assert error is None
        assert identity_store.get_run(run_id)["end_message"] == "Stopped []: nothing to plan"

    def test_the_untaken_route_does_not_end_the_run(self, tmp_path) -> None:
        nodes = _ending_nodes("halted")
        nodes["check"]["script"] = (
            'printf \'{"reason": "none"}\' > "$ARTALIZED_OUTPUT_FILE"; exit 0'
        )
        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-untaken")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] is None
        assert _ran(identity_store, run_id) == {"check", "proceed"}


class TestACalleeEndingStopsTheWholeRun:
    def test_the_caller_runs_nothing_after_a_callee_that_ended_the_run(self, tmp_path) -> None:
        callee_dir = tmp_path / ".artalized" / "pipelines"
        callee_dir.mkdir(parents=True)
        (callee_dir / "callee.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "callee",
                        "nodes": {
                            "stop": {
                                "type": "script",
                                "script": "echo stopping",
                                "outputs": {"said": "stdout"},
                                "ends_run": {"status": "halted", "message": "callee halted"},
                            },
                        },
                    }
                }
            )
        )
        nodes = {
            "call": {"type": "pipeline", "pipeline": "callee"},
            "after": {
                "type": "script",
                "script": "echo after",
                "input": {"u": "${nodes.call.output}"},
            },
        }

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-callee-ends")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "halted"
        assert run["end_message"] == "callee halted"
        assert "after" not in _ran(identity_store, run_id)


class TestAParallelBranchEndingDoesNotStopItsSiblings:
    def test_a_sibling_finishes_its_nodes_and_the_run_still_takes_the_ending(
        self, tmp_path
    ) -> None:
        """The ``halts`` branch ends while its sibling is between ``work`` and ``commit``.

        The sibling must reach ``commit``: stopping it there would lose what ``work`` did.
        """
        marker = tmp_path / "halted"
        committed = tmp_path / "committed"
        callee = {
            "pipeline": {
                "id": "callee",
                "inputs": {"item": {"type": "text", "label": "Item", "source": "external"}},
                "nodes": {
                    "check": {
                        "type": "script",
                        "script": "if grep -q halts; then exit 3; fi",
                        "input": {"item": "${pipeline.item}"},
                        "outputs": {"mode": "return_code", "map": {"0": "work", "3": "stop"}},
                    },
                    "stop": {
                        "type": "script",
                        "script": f"touch {marker}",
                        "input": {"route": "${nodes.check.stop}"},
                        "ends_run": {"status": "halted", "message": "branch halted"},
                    },
                    "work": {
                        "type": "script",
                        # The extra second lets the engine record the ending after the marker.
                        "script": f"until [ -e {marker} ]; do sleep 0.05; done; sleep 1",
                        "input": {"route": "${nodes.check.work}"},
                        "outputs": {"said": "stdout"},
                    },
                    "commit": {
                        "type": "script",
                        "script": f"touch {committed}",
                        "input": {"after": "${nodes.work.said}"},
                    },
                },
            }
        }
        callee_dir = tmp_path / ".artalized" / "pipelines"
        callee_dir.mkdir(parents=True)
        (callee_dir / "callee.yaml").write_text(yaml.dump(callee))
        nodes = {
            "regions": {
                "type": "fan-out",
                "items": ["works", "halts"],
                "concurrency": "parallel",
                "max_parallel": 2,
            },
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "input": {"src": "${nodes.regions.output}"},
                "inputs": {"item": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-branch-ends")

        assert error is None
        assert committed.exists()
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "halted"
        assert run["end_message"] == "branch halted"


class TestAFinalCompletedTerminalReturnsControlToItsCaller:
    """A workflow's last terminal declares no ``ends_run``, so a called one returns and a top-level one completes."""

    _CALLEE_FINAL_TERMINAL = {
        "pipeline": {
            "id": "callee",
            "nodes": {
                "finish": {
                    "type": "script",
                    "script": "echo finished",
                    "outputs": {"said": "stdout"},
                    "result": True,
                },
            },
        }
    }

    def test_the_caller_continues_after_a_called_workflow_that_completed(self, tmp_path) -> None:
        callee_dir = tmp_path / ".artalized" / "pipelines"
        callee_dir.mkdir(parents=True)
        (callee_dir / "callee.yaml").write_text(yaml.dump(self._CALLEE_FINAL_TERMINAL))
        nodes = {
            "call": {"type": "pipeline", "pipeline": "callee"},
            "after": {
                "type": "script",
                "script": "echo after",
                "input": {"u": "${nodes.call.output}"},
            },
        }

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-callee-returns")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] is None
        assert {"call", "after"} <= _ran(identity_store, run_id)

    def test_the_same_terminal_in_a_top_level_run_completes_the_run(self, tmp_path) -> None:
        _, identity_store, run_id, error = _start(
            tmp_path, self._CALLEE_FINAL_TERMINAL["pipeline"]["nodes"], "pipe-top-level-completes"
        )

        assert error is None
        assert _ran(identity_store, run_id) == {"finish"}
        assert (
            identity_store.transition_run(run_id, RunStatus.COMPLETED)["status"]
            == RunStatus.COMPLETED.value
        )

    def test_a_declared_completed_ending_of_a_callee_still_ends_the_whole_run(
        self, tmp_path
    ) -> None:
        callee_dir = tmp_path / ".artalized" / "pipelines"
        callee_dir.mkdir(parents=True)
        ending = yaml.safe_load(yaml.dump(self._CALLEE_FINAL_TERMINAL))
        ending["pipeline"]["nodes"]["finish"]["ends_run"] = {
            "status": "completed",
            "message": "done early",
        }
        (callee_dir / "callee.yaml").write_text(yaml.dump(ending))
        nodes = {
            "call": {"type": "pipeline", "pipeline": "callee"},
            "after": {
                "type": "script",
                "script": "echo after",
                "input": {"u": "${nodes.call.output}"},
            },
        }

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-callee-declared-completed")

        assert error is None
        assert identity_store.get_run(run_id)["end_status"] == "completed"
        assert "after" not in _ran(identity_store, run_id)


class TestEndsRunIsRefusedWhereItCannotWork:
    def test_an_invalid_status_is_refused(self, tmp_path) -> None:
        nodes = _ending_nodes("paused")
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises((ValueError, PipelineStartupError), match="ends_run.status"):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)

    def test_a_structural_node_cannot_end_the_run(self, tmp_path) -> None:
        nodes = {
            "regions": {
                "type": "fan-out",
                "items": ["a"],
                "ends_run": {"status": "halted", "message": "x"},
            },
            "work": {"type": "script", "script": "echo", "input": {"u": "${nodes.regions.output}"}},
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
        }
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="ends_run"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_message_naming_an_unknown_node_is_refused(self, tmp_path) -> None:
        nodes = _ending_nodes("halted")
        nodes["stop"]["ends_run"]["message"] = "Stopped: ${nodes.ghost.reason}"
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="ghost"):
            validate_pipeline_startup(tmp_path, pipeline_path)


def _gate_nodes(outcome: dict) -> dict:
    """An interactive gate whose consumers read its ``answer`` output."""
    return {
        "ask": {
            "type": "script",
            "script": "echo asked",
            "interactive": True,
            "outputs": {"answer": {"type": "string", "required": False}},
            "non_interactive": outcome,
        },
        "use": {
            "type": "script",
            "script": 'echo "answer=$ARTALIZED_INPUT_answer"',
            "input": {"answer": "${nodes.ask.answer}"},
            "outputs": {"seen": "stdout"},
        },
    }


def _run_gate(tmp_path, outcome: dict, pipeline_id: str, *, non_interactive: bool | None):
    """Run a gate with a stand-in for the human: the gate's own execution answers ``yes``."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(_gate_nodes(outcome)))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store, run_id = _create_run(
        tmp_path, pipeline_id, non_interactive=bool(non_interactive)
    )
    asked: list[str] = []
    from artalized_pipeline.runner import execute_node as real_execute_node

    def fake_execute(node, *args, **kwargs):
        if node.id == "ask":
            asked.append(node.id)
            return '{"answer": "yes"}', None
        return real_execute_node(node, *args, **kwargs)

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run_id,
            identity_store=identity_store,
            non_interactive=non_interactive,
        )
    return store, identity_store, run_id, asked


class TestAGateTakesItsNonInteractiveOutcome:
    OUTCOME = {"outputs": {"answer": "no"}}

    def test_the_same_gate_asks_a_human_when_the_run_is_interactive(self, tmp_path) -> None:
        store, _, run_id, asked = _run_gate(
            tmp_path, self.OUTCOME, "pipe-gate-asks", non_interactive=False
        )

        assert asked == ["ask"]
        assert store.get_variable(run_id, "nodes.ask.output", "answer") == "yes"
        use_output = store.get_node_output("pipe-gate-asks", "use", run_id=run_id)
        assert use_output is not None and "answer=yes" in use_output

    def test_the_gate_takes_the_declared_outcome_with_no_prompt_when_the_flag_is_set(
        self, tmp_path
    ) -> None:
        store, _, run_id, asked = _run_gate(
            tmp_path, self.OUTCOME, "pipe-gate-flag", non_interactive=True
        )

        assert asked == []
        assert store.get_variable(run_id, "nodes.ask.output", "answer") == "no"
        use_output = store.get_node_output("pipe-gate-flag", "use", run_id=run_id)
        assert use_output is not None and "answer=no" in use_output

    def test_a_gates_stdout_output_reads_empty_when_the_gate_does_not_run(self, tmp_path) -> None:
        """The text a gate would have printed is not asked of its declared outcome."""
        nodes = _gate_nodes({"outputs": {"answer": "no"}})
        nodes["ask"]["outputs"]["said"] = "stdout"
        nodes["use"]["input"]["said"] = "${nodes.ask.said}"
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-gate-stdout")

        run_pipeline("pipe-gate-stdout", pipeline_path, tmp_path, store, non_interactive=True)

        assert [row["status"] for row in store.get_instance_rows("pipe-gate-stdout", "use")] == [
            "complete"
        ]

    @pytest.mark.parametrize("value", ["true", "True", "1"])
    def test_a_non_interactive_pipeline_input_marks_the_run_non_interactive(
        self, tmp_path, value
    ) -> None:
        """An orchestrator that launches a pipeline with `non_interactive: true` gets the flag's behaviour."""
        h.write_model_mapping(tmp_path)
        config = h.minimal_pipeline(
            _gate_nodes(self.OUTCOME),
            inputs={
                "non_interactive": {
                    "type": "text",
                    "label": "flag",
                    "source": "external",
                    "default": "",
                }
            },
        )
        pipeline_path = h.write_pipeline(tmp_path, config)
        store = h.make_store(tmp_path)
        h.register(store, "pipe-gate-input")

        run_pipeline(
            "pipe-gate-input",
            pipeline_path,
            tmp_path,
            store,
            initial_inputs={"non_interactive": value},
        )

        assert store.get_variable("pipe-gate-input", "nodes.ask.output", "answer") == "no"

    def test_the_flag_the_trigger_recorded_on_the_run_row_is_honoured(self, tmp_path) -> None:
        _, identity_store, run_id, asked = _run_gate(
            tmp_path, self.OUTCOME, "pipe-gate-row", non_interactive=None
        )
        # No explicit argument and a run row created interactive: the gate asks.
        assert asked == ["ask"]
        assert identity_store.run_is_non_interactive(run_id) is False

    def test_a_gate_whose_outcome_ends_the_run_ends_it_with_no_prompt(self, tmp_path) -> None:
        outcome = {"ends_run": {"status": "halted", "message": "Nobody to ask"}}
        _, identity_store, run_id, asked = _run_gate(
            tmp_path, outcome, "pipe-gate-ends", non_interactive=True
        )

        assert asked == []
        assert identity_store.get_run(run_id)["end_message"] == "Nobody to ask"
        assert _ran(identity_store, run_id) == {"ask"}


class TestANonInteractiveOutcomeIsRefusedWhereItCannotWork:
    def _validate(self, tmp_path, nodes: dict) -> None:
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_node_that_asks_no_human_cannot_declare_one(self, tmp_path) -> None:
        nodes = _gate_nodes({"outputs": {"answer": "no"}})
        nodes["ask"]["interactive"] = False
        with pytest.raises(PipelineStartupError, match="gate only"):
            self._validate(tmp_path, nodes)

    def test_an_output_the_gate_does_not_declare_is_refused(self, tmp_path) -> None:
        with pytest.raises(PipelineStartupError, match="does not declare as outputs"):
            self._validate(tmp_path, _gate_nodes({"outputs": {"nope": "x"}}))

    def test_an_outcome_must_declare_exactly_one_of_outputs_and_ends_run(self, tmp_path) -> None:
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                _gate_nodes(
                    {
                        "outputs": {"answer": "no"},
                        "ends_run": {"status": "halted", "message": "x"},
                    }
                )
            ),
        )
        with pytest.raises((ValueError, PipelineStartupError), match="exactly one"):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)
