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

"""REQ-PIPELINE-123: the output logic of `demo/scripts/watchdog_integration_demo.py`.

The live round trip (a demo server, the recovered run, the integration run) is the demo's own;
these tests pin how the script finds the integration object, decides when to stop waiting and
renders the started and not-started answers.
"""

import asyncio
import importlib.util
import sys
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "watchdog_integration_demo.py"
_spec = importlib.util.spec_from_file_location("watchdog_integration_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["watchdog_integration_demo"] = demo
_spec.loader.exec_module(demo)

_STARTED = {
    "status": "started",
    "pipeline": "reference:example-watchdog-integrate",
    "integration_run_id": "run-2",
    "reason": None,
    "finding_path": "/ws/finding.json",
}
_OFF = {
    "status": "not_started",
    "pipeline": "reference:example-watchdog-integrate",
    "integration_run_id": None,
    "reason": "watchdog_integration is off in the server settings (operator opt-in, off by default)",
    "finding_path": "/ws/finding.json",
}


class _ScriptedConnection:
    """Answers `runs.get` with the next scripted run object (the last one repeats)."""

    def __init__(self, runs: list[dict]) -> None:
        self._runs = runs

    async def call(self, message: dict, *ok_types: str, timeout: float = 10.0) -> dict:
        run = self._runs.pop(0) if len(self._runs) > 1 else self._runs[0]
        return {"type": "run", "run": run}


def test_the_integration_object_is_read_from_the_node_run_that_has_one() -> None:
    run = {
        "node_runs": [{"node_id": "a", "integration": None}, {"node_id": "b", "integration": _OFF}]
    }

    assert demo.find_integration(run) == _OFF


def test_a_run_without_an_integration_object_yields_none() -> None:
    assert demo.find_integration({"node_runs": [{"node_id": "a", "integration": None}]}) is None
    assert demo.find_integration({}) is None


def test_a_started_integration_prints_the_run_id_and_its_final_status() -> None:
    assert demo.format_integration_line(_STARTED, "completed") == ["started run run-2 (completed)"]


def test_a_refused_integration_run_reports_its_failed_status() -> None:
    assert demo.format_integration_line(_STARTED, "failed") == ["started run run-2 (failed)"]


def test_an_off_setting_prints_the_reason_and_the_enabling_hint() -> None:
    lines = demo.format_integration_line(_OFF, None)

    assert (
        lines[0]
        == "not started: watchdog_integration is off in the server settings (operator opt-in, off by default)"
    )
    assert '"watchdog_integration": true' in lines[1]


def test_another_reason_prints_without_the_enabling_hint() -> None:
    lines = demo.format_integration_line({**_OFF, "reason": "the finding is gone"}, None)

    assert lines == ["not started: the finding is gone"]


def test_a_missing_integration_object_is_reported_not_raised() -> None:
    assert demo.format_integration_line(None, None)[0].startswith("not started:")


def test_waiting_polls_past_starting_until_the_decision_is_recorded() -> None:
    starting = {**_OFF, "status": "starting", "reason": None}
    connection = _ScriptedConnection(
        [
            {"node_runs": []},
            {"node_runs": [{"integration": starting}]},
            {"node_runs": [{"integration": _OFF}]},
        ]
    )
    demo._POLL_SECONDS = 0.0

    decided = asyncio.run(demo.wait_for_decision(connection, "run-1", "project-1", timeout=5.0))

    assert decided == _OFF


def test_waiting_gives_up_at_the_timeout_with_the_last_object_read() -> None:
    connection = _ScriptedConnection([{"node_runs": []}])
    demo._POLL_SECONDS = 0.0

    decided = asyncio.run(demo.wait_for_decision(connection, "run-1", "project-1", timeout=0.0))

    assert decided is None


def test_the_integration_run_is_awaited_until_it_is_terminal() -> None:
    connection = _ScriptedConnection([{"status": "running"}, {"status": "completed"}])
    demo._POLL_SECONDS = 0.0

    status = asyncio.run(demo.wait_for_final_status(connection, "run-2", "project-1", timeout=5.0))

    assert status == "completed"
