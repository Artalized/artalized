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

"""A ``pipeline`` node captures the declared ending of its callee (REQ-PIPELINE-135).

AC-001/AC-002: ``capture_ending`` takes a callee's declared ending out of the run and
exposes it as ``ended``, ``end_status`` and ``end_message``; everything not captured
behaves as before. AC-003: startup refuses a misplaced or malformed declaration.
AC-004: the captured ending is recorded on the call node's own node-run. AC-005: a
retry of the call node runs the callee again and each execution records its own ending.
"""

import json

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

_WRITE_REASON = 'printf \'{"reason": "nothing to plan"}\' > "$ARTALIZED_OUTPUT_FILE"'
_STOP_SCRIPT = f"{_WRITE_REASON}; exit 3"
_PROCEED_SCRIPT = f"{_WRITE_REASON}; exit 0"


def _callee(ending_status: str = "halted", *, check_script: str = _STOP_SCRIPT) -> dict:
    """A callee whose ``check`` routes to ``stop`` (which ends the run) or to ``proceed``.

    It declares ``verdict``, read from ``proceed`` -- a node the callee never reaches when
    it ends -- and ``reason``, read from ``check``, which always ran.
    """
    return {
        "pipeline": {
            "id": "callee",
            "outputs": {
                "verdict": "${nodes.proceed.said}",
                "reason": "${nodes.check.reason}",
            },
            "nodes": {
                "check": {
                    "type": "script",
                    "script": check_script,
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
                    "outputs": {"said": "stdout"},
                },
                "stop": {
                    "type": "script",
                    "script": "echo stopping",
                    "input": {"route": "${nodes.check.stop}", "reason": "${nodes.check.reason}"},
                    "ends_run": {
                        "status": ending_status,
                        "message": "Stopped: ${nodes.check.reason}",
                    },
                },
            },
        }
    }


def _write_callee(tmp_path, callee: dict) -> None:
    callee_dir = tmp_path / ".artalized" / "pipelines"
    callee_dir.mkdir(parents=True, exist_ok=True)
    (callee_dir / "callee.yaml").write_text(yaml.dump(callee))


def _caller_nodes(capture: list[str] | None) -> dict:
    call: dict = {"type": "pipeline", "pipeline": "callee"}
    if capture is not None:
        call["capture_ending"] = capture
    after_input = {"u": "${nodes.call.output}"}
    if capture is not None:
        after_input.update(
            {
                "ended": "${nodes.call.ended}",
                "end_status": "${nodes.call.end_status}",
                "end_message": "${nodes.call.end_message}",
            }
        )
    return {
        "call": call,
        "after": {
            "type": "script",
            "script": 'echo "after: $(cat)"',
            "input": after_input,
        },
    }


def _start(tmp_path, nodes: dict, pipeline_id: str):
    """Run ``nodes`` for real with a run row; returns ``(state, identity, run_id, error)``."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    error: Exception | None = None
    try:
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    except Exception as exc:  # noqa: BLE001 - the run's own failure is what is asserted on
        error = exc
    return store, identity_store, run["id"], error


def _node_runs(identity_store, run_id: str, node_id: str) -> list[dict]:
    return [nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == node_id]


def _completed(identity_store, run_id: str, node_id: str) -> bool:
    return any(nr["status"] == "completed" for nr in _node_runs(identity_store, run_id, node_id))


def _call_output(store, run_id: str, key: str) -> tuple[str | None, str | None]:
    """The call node's output ``key`` as ``(value, type label)``."""
    scope = "nodes.call.output"
    return store.get_variable(run_id, scope, key), store.get_variable_type(run_id, scope, key)


class TestACapturedEndingLetsTheCallerContinue:
    def test_the_call_node_completes_and_the_caller_runs_the_next_node(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted"))

        _, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture"
        )

        assert error is None
        completed = {
            nr["node_id"]
            for nr in identity_store.list_node_runs(run_id)
            if nr["status"] == "completed"
        }
        assert {"call", "after"} <= completed
        run = identity_store.get_run(run_id)
        assert run["end_status"] is None
        assert run["end_message"] is None

    def test_ended_end_status_and_end_message_are_the_call_nodes_typed_outputs(
        self, tmp_path
    ) -> None:
        _write_callee(tmp_path, _callee("halted"))

        store, _, run_id, _ = _start(tmp_path, _caller_nodes(["halted"]), "pipe-capture-outputs")

        assert _call_output(store, run_id, "ended") == ("true", "boolean")
        assert _call_output(store, run_id, "end_status") == (
            "halted",
            "string",
        )
        assert _call_output(store, run_id, "end_message") == (
            "Stopped: nothing to plan",
            "string",
        )

    def test_a_declared_output_the_callee_did_not_produce_reads_empty(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted"))

        store, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-empty-output"
        )

        assert error is None
        assert _call_output(store, run_id, "verdict")[0] == ""
        assert _call_output(store, run_id, "reason")[0] == "nothing to plan"
        assert _node_runs(identity_store, run_id, "call")[0]["status"] == "completed"

    @pytest.mark.parametrize("status", ["completed", "halted", "failed"])
    def test_every_end_status_can_be_captured(self, tmp_path, status) -> None:
        _write_callee(tmp_path, _callee(status))

        store, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes([status]), f"pipe-capture-{status}"
        )

        assert error is None
        assert _call_output(store, run_id, "end_status")[0] == status
        assert identity_store.get_run(run_id)["end_status"] is None

    def test_a_callee_that_completes_exposes_ended_false_and_empty_status_and_message(
        self, tmp_path
    ) -> None:
        _write_callee(tmp_path, _callee("halted", check_script=_PROCEED_SCRIPT))

        store, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-completes"
        )

        assert error is None
        assert _call_output(store, run_id, "ended") == ("false", "boolean")
        assert _call_output(store, run_id, "end_status")[0] == ""
        assert _call_output(store, run_id, "end_message")[0] == ""
        assert _call_output(store, run_id, "verdict")[0].strip() == "proceeding"


class TestAnEndingThatIsNotCapturedBehavesAsToday:
    def test_a_callee_ending_with_another_status_still_ends_the_whole_run(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("failed"))

        _, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-other-status"
        )

        run = identity_store.get_run(run_id)
        assert run["end_status"] == "failed" or error is not None
        assert not _completed(identity_store, run_id, "after")

    def test_a_pipeline_node_without_capture_ending_still_ends_the_whole_run(
        self, tmp_path
    ) -> None:
        _write_callee(tmp_path, _callee("halted"))

        _, identity_store, run_id, error = _start(tmp_path, _caller_nodes(None), "pipe-uncaptured")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "halted"
        assert run["end_message"] == "Stopped: nothing to plan"
        assert not _completed(identity_store, run_id, "after")

    def test_an_uncaptured_ending_before_a_node_the_outputs_read_still_ends_the_run_halted(
        self, tmp_path
    ) -> None:
        """The callee's outputs read ``done``, which follows the ending node and never runs.

        Without capture the caller ends with the callee's status; the unreached ``done``
        must read empty rather than replace the declared ending with an engine error.
        """
        callee = {
            "pipeline": {
                "id": "callee",
                "outputs": {"reason": "${nodes.done.output}"},
                "nodes": {
                    "check": {
                        "type": "script",
                        "script": _WRITE_REASON,
                        "outputs": {"reason": {"type": "string"}},
                        "ends_run": {
                            "status": "halted",
                            "message": "Stopped: ${nodes.check.reason}",
                        },
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"after": "${nodes.check.reason}"},
                        "outputs": {"output": "stdout"},
                    },
                },
            }
        }
        _write_callee(tmp_path, callee)

        _, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(None), "pipe-uncaptured-unreached-output"
        )

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "halted"
        assert run["end_message"] == "Stopped: nothing to plan"

    def test_an_ending_declared_by_a_node_of_the_caller_itself_ends_the_run(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted", check_script=_PROCEED_SCRIPT))
        nodes = _caller_nodes(["halted"])
        nodes["after"]["ends_run"] = {"status": "halted", "message": "caller halted"}

        _, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-caller-ends")

        assert error is None
        run = identity_store.get_run(run_id)
        assert run["end_status"] == "halted"
        assert run["end_message"] == "caller halted"

    def test_a_node_failure_inside_the_callee_fails_the_call_node(self, tmp_path) -> None:
        callee = _callee("halted", check_script="exit 7")
        _write_callee(tmp_path, callee)

        _, identity_store, run_id, error = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-node-failure"
        )

        assert error is not None
        assert _node_runs(identity_store, run_id, "call")[0]["status"] == "failed"
        assert not _completed(identity_store, run_id, "after")


class TestACapturedEndingIsRecordedOnTheCallNodesRun:
    def test_the_node_run_detail_carries_the_end_status_and_message(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted"))

        _, identity_store, run_id, _ = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-detail"
        )

        detail = json.loads(_node_runs(identity_store, run_id, "call")[0]["output_detail"])
        assert detail == {
            "kind": "pipeline",
            "captured_ending": {
                "end_status": "halted",
                "end_message": "Stopped: nothing to plan",
            },
        }

    def test_a_completed_callee_records_no_captured_ending(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted", check_script=_PROCEED_SCRIPT))

        _, identity_store, run_id, _ = _start(
            tmp_path, _caller_nodes(["halted"]), "pipe-capture-detail-completed"
        )

        detail = json.loads(_node_runs(identity_store, run_id, "call")[0]["output_detail"])
        assert detail == {"kind": "pipeline", "captured_ending": None}

    def test_a_call_node_without_capture_ending_records_no_detail(self, tmp_path) -> None:
        _write_callee(tmp_path, _callee("halted", check_script=_PROCEED_SCRIPT))

        _, identity_store, run_id, _ = _start(tmp_path, _caller_nodes(None), "pipe-no-detail")

        assert _node_runs(identity_store, run_id, "call")[0]["output_detail"] is None


class TestARetryOfTheCallNodeRunsTheCalleeAgain:
    def test_each_execution_records_its_own_captured_ending(self, tmp_path) -> None:
        counter = tmp_path / "attempts"
        check_script = (
            f'n=$(cat "{counter}" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "{counter}"; '
            f'if [ "$n" -lt 2 ]; then {_STOP_SCRIPT}; else {_PROCEED_SCRIPT}; fi'
        )
        _write_callee(tmp_path, _callee("halted", check_script=check_script))
        nodes = {
            "prepare": {"type": "script", "script": "echo prepared", "outputs": {"out": "stdout"}},
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "input": {"prepared": "${nodes.prepare.out}"},
                "capture_ending": ["halted"],
                "retry": {
                    "max_attempts": 2,
                    "from": "prepare",
                    "when": "nodes.call.ended == true",
                },
            },
            "after": {
                "type": "script",
                "script": "echo after",
                "input": {"status": "${nodes.call.end_status}"},
            },
        }

        store, identity_store, run_id, error = _start(tmp_path, nodes, "pipe-capture-retry")

        assert error is None
        call_runs = _node_runs(identity_store, run_id, "call")
        assert len(call_runs) == 2
        details = [json.loads(run["output_detail"]) for run in call_runs]
        assert details[0]["captured_ending"]["end_status"] == "halted"
        assert details[1]["captured_ending"] is None
        assert _completed(identity_store, run_id, "after")
        assert identity_store.get_run(run_id)["end_status"] is None


class TestCaptureEndingIsRefusedWhereItCannotWork:
    def _validate(self, tmp_path, nodes: dict) -> None:
        _write_callee(tmp_path, _callee("halted"))
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_node_type_other_than_pipeline_is_refused_naming_the_node(self, tmp_path) -> None:
        nodes = {"work": {"type": "script", "script": "echo", "capture_ending": ["halted"]}}

        with pytest.raises(PipelineStartupError, match=r"node 'work'.*capture_ending"):
            self._validate(tmp_path, nodes)

    def test_an_unknown_end_status_is_refused_naming_the_node(self, tmp_path) -> None:
        nodes = {"call": {"type": "pipeline", "pipeline": "callee", "capture_ending": ["paused"]}}

        with pytest.raises(PipelineStartupError, match=r"node 'call'.*paused"):
            self._validate(tmp_path, nodes)

    def test_an_empty_list_is_refused_naming_the_node(self, tmp_path) -> None:
        nodes = {"call": {"type": "pipeline", "pipeline": "callee", "capture_ending": []}}

        with pytest.raises(PipelineStartupError, match=r"node 'call'.*at least one end status"):
            self._validate(tmp_path, nodes)

    def test_a_value_that_is_not_a_list_is_refused(self, tmp_path) -> None:
        nodes = {"call": {"type": "pipeline", "pipeline": "callee", "capture_ending": "halted"}}
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))

        with pytest.raises((ValueError, PipelineStartupError), match="capture_ending"):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)

    def test_a_pipeline_node_inside_a_fan_out_region_is_refused_naming_the_node(
        self, tmp_path
    ) -> None:
        nodes = {
            "regions": {"type": "fan-out", "items": ["a", "b"]},
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "capture_ending": ["halted"],
                "input": {"item": "${nodes.regions.output}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }

        with pytest.raises(PipelineStartupError, match=r"node 'call'.*fan-out"):
            self._validate(tmp_path, nodes)

    def test_a_callee_output_named_like_a_captured_output_is_refused(self, tmp_path) -> None:
        callee = _callee("halted")
        callee["pipeline"]["outputs"]["end_status"] = "${nodes.check.reason}"
        _write_callee(tmp_path, callee)
        nodes = {"call": {"type": "pipeline", "pipeline": "callee", "capture_ending": ["halted"]}}
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))

        with pytest.raises(PipelineStartupError, match=r"node 'call'.*end_status"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_valid_declaration_passes_and_its_outputs_are_readable(self, tmp_path) -> None:
        self._validate(tmp_path, _caller_nodes(["halted", "failed"]))

    def test_the_captured_outputs_are_unreadable_without_the_declaration(self, tmp_path) -> None:
        nodes = _caller_nodes(["halted"])
        del nodes["call"]["capture_ending"]

        with pytest.raises(PipelineStartupError, match="declares no output 'ended'"):
            self._validate(tmp_path, nodes)
