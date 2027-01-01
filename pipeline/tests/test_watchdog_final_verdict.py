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

"""REQ-PIPELINE-133 AC-001: a repair pipeline can end the recovery cycle with a final verdict.

The bound repair pipeline may declare an optional top-level ``repair_verdict`` output. The value
``final`` ends the node's recovery after that attempt; an undeclared output, an empty value or any
other value keeps every attempt up to ``max_attempts``. Every run executes real scripts through the
real engine, the way ``test_watchdog_repair_pipeline`` does.
"""

from pathlib import Path

import pytest
import yaml

from artalized_pipeline.watchdog_repair import REPAIR_VERDICT_FINAL, REPAIR_VERDICT_OUTPUT
from tests.test_watchdog_repair_pipeline import (
    _build_workspace,
    _repair_inputs_declaration,
    _run_expecting_failure,
)

ATTEMPT_LOG = "repair-attempts.log"


def _write_verdict_repair_pipeline(workspace: Path, *, declared_value: str | None) -> None:
    """Write a repair fixture that logs one line per attempt and optionally declares a verdict.

    ``declared_value`` is the text the fixture's script prints as the verdict; ``None`` leaves the
    ``repair_verdict`` output undeclared. The fixture publishes no patched copy, so the node never
    recovers and the attempt count alone shows whether the cycle ended early.
    """
    log_path = workspace / ATTEMPT_LOG
    script = f"echo attempt >> '{log_path}'\n"
    if declared_value is not None:
        script += f"printf '%s' '{declared_value}'\n"
    config = {
        "id": "repair-fixture",
        "inputs": _repair_inputs_declaration(),
        "nodes": {
            "begin": {"type": "start", "run_lane": "main"},
            "decide": {
                "type": "script",
                "script": script,
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.begin.output}"},
            },
        },
    }
    if declared_value is not None:
        config["outputs"] = {
            REPAIR_VERDICT_OUTPUT: {"type": "string", "value": "${nodes.decide.output}"}
        }
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    (pipelines / "repair-fixture.yaml").write_text(yaml.dump({"pipeline": config}))


def _attempts_made(workspace: Path) -> int:
    log = workspace / ATTEMPT_LOG
    return len(log.read_text().splitlines()) if log.is_file() else 0


class TestFinalVerdictEndsTheCycle:
    """The final verdict ends recovery after one attempt and fails the node terminally."""

    def test_a_final_verdict_starts_exactly_one_attempt_with_a_cap_of_two(self, tmp_path):
        _write_verdict_repair_pipeline(tmp_path, declared_value=REPAIR_VERDICT_FINAL)
        _build_workspace(tmp_path)

        store, identity_store, run_id = _run_expecting_failure(tmp_path)

        assert _attempts_made(tmp_path) == 1
        assert store.get_pipeline("test-pipeline")["status"] == "failed"
        flaky_run = next(
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "flaky"
        )
        assert flaky_run["status"] == "failed"

    def test_the_incident_records_the_verdict_and_the_attempts_actually_made(self, tmp_path):
        _write_verdict_repair_pipeline(tmp_path, declared_value=REPAIR_VERDICT_FINAL)
        _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        incident = store.list_incidents(run_id=run_id)[0]
        assert incident["attempts"] == 1
        assert "final repair verdict" in incident["suggested_fix"]

    def test_a_final_verdict_with_surrounding_whitespace_still_ends_the_cycle(self, tmp_path):
        _write_verdict_repair_pipeline(tmp_path, declared_value=f" {REPAIR_VERDICT_FINAL}\n")
        _build_workspace(tmp_path)

        _run_expecting_failure(tmp_path)

        assert _attempts_made(tmp_path) == 1


class TestNoFinalVerdictKeepsTheCap:
    """Anything but the final verdict leaves every attempt up to the configured cap."""

    @pytest.mark.parametrize(
        "declared_value",
        [None, "", "retry", "not_repairable", "FINAL-ish"],
        ids=["undeclared", "empty", "other", "unknown-verdict", "near-miss"],
    )
    def test_every_attempt_up_to_the_cap_is_made(self, tmp_path, declared_value):
        _write_verdict_repair_pipeline(tmp_path, declared_value=declared_value)
        _build_workspace(tmp_path)

        store, _identity_store, run_id = _run_expecting_failure(tmp_path)

        assert _attempts_made(tmp_path) == 2
        assert store.list_incidents(run_id=run_id)[0]["attempts"] == 2
