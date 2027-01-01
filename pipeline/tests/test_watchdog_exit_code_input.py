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

"""REQ-PIPELINE-133 AC-002: the repair evidence carries the failed node's exit code as data.

A script node that exits non-zero hands its process exit code to a bound repair pipeline as the
``exit_code`` input and as the ``exit_code`` key of the evidence file, so a repair pipeline never
parses ``failure_reason``. A failure with no process exit code passes an empty input and a ``null``
key. Every run goes through the real engine and real scripts, the way
``test_watchdog_repair_pipeline`` does.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_repair import (
    REPAIR_INPUT_NAMES,
    FailedNodeEvidence,
    build_repair_inputs,
)
from tests.test_watchdog_repair_pipeline import (
    _build_workspace,
    _run,
    _start_run,
    _write_repair_pipeline,
    _write_script,
)

EXIT_THREE_SCRIPT = "echo broken >&2\nexit 3\n"


def _captured_inputs(workspace: Path) -> dict[str, str]:
    return json.loads((workspace / "captured-inputs.json.1").read_text())


def _evidence(workspace: Path) -> dict:
    return json.loads(Path(_captured_inputs(workspace)["evidence_file"]).read_text())


def _run_ignoring_failure(workspace: Path) -> None:
    store, identity_store, run_id = _start_run(workspace)
    try:
        run_pipeline(
            "test-pipeline",
            workspace / "pipeline.yaml",
            workspace,
            store,
            run_id=run_id,
            identity_store=identity_store,
        )
    except NodeExecutionError:
        pass


class TestExitCodeIsRepairInput:
    def test_the_exit_code_is_a_declared_repair_input(self):
        assert "exit_code" in REPAIR_INPUT_NAMES

    def test_a_script_exiting_non_zero_hands_its_exit_code_to_the_repair(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)
        _write_script(installed, EXIT_THREE_SCRIPT)

        _run(tmp_path)

        assert _captured_inputs(tmp_path)["exit_code"] == "3"

    def test_the_evidence_file_carries_the_exit_code_as_an_integer(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)
        _write_script(installed, EXIT_THREE_SCRIPT)

        _run(tmp_path)

        document = _evidence(tmp_path)
        assert document["exit_code"] == 3
        assert document["version"] == 1


def _evidence_without_exit_code(node_type: NodeType) -> FailedNodeEvidence:
    """The evidence of a failure that ended without a process exit code (a timeout, an agent node)."""
    return FailedNodeEvidence(
        pipeline_id="test-pipeline",
        node=PipelineNode(id="slow", type=node_type, script="sleep 600"),
        run_id="run-1",
        run_key="run-1",
        variable_scope=None,
        failed_node_run_id="node-run-1",
        failure_reason="timed out after 30 seconds",
        failure_evidence="",
        resolved_inputs={},
        stdin=None,
        output=None,
        output_detail=None,
        node_pack=None,
    )


class TestNoProcessExitCode:
    """A failure with no process exit code passes an empty input and a null evidence key."""

    @pytest.mark.parametrize("node_type", [NodeType.SCRIPT, NodeType.AGENT])
    def test_the_input_is_empty_and_the_evidence_key_is_null(self, tmp_path, node_type):
        inputs = build_repair_inputs(
            tmp_path,
            None,
            _evidence_without_exit_code(node_type),
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )

        document = json.loads(Path(inputs["evidence_file"]).read_text())
        assert inputs["exit_code"] == ""
        assert document["exit_code"] is None

    def test_a_missing_script_reports_the_shells_own_exit_code(self, tmp_path):
        _write_repair_pipeline(tmp_path)
        installed = _build_workspace(tmp_path)
        installed.unlink()

        _run_ignoring_failure(tmp_path)

        # sh reports a missing script as its own exit 127, a real process exit code.
        assert _captured_inputs(tmp_path)["exit_code"] == "127"


@pytest.mark.parametrize("exit_code", [1, 2, 127])
def test_the_input_holds_the_code_the_script_exited_with(tmp_path, exit_code):
    _write_repair_pipeline(tmp_path)
    installed = _build_workspace(tmp_path)
    _write_script(installed, f"exit {exit_code}\n")

    _run(tmp_path)

    assert _captured_inputs(tmp_path)["exit_code"] == str(exit_code)
