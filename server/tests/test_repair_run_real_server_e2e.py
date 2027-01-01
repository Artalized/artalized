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

"""REQ-UI-116 AC-006 on a real server process.

Starts a real ``artalized_server`` -- real runner, real engine subprocess, the scripted mock
binding -- registers the reference pack's ``example-watchdog-repair`` pipeline through the
``register_pipeline`` verb, triggers it over the WebSocket API and opens the failed node's repair
run through ``runs.dag``, exactly as the run monitor does. Nothing between the trigger, the repair
and the scoped read is a test double.

The Flutter drill-down fixture (``artalized_server/wire_fixtures/run_repair_wire.json``) is captured
from the server in ``test_repair_run_drilldown.py``; the last test here diffs its field names and
id keying against this real server's replies, so the mock server cannot drift from the wire.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_server.projects import ProjectRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore
from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR
from tests.test_watchdog_integration_e2e import _Server

_REPO_ROOT = Path(__file__).resolve().parents[2]
_REPAIR_PIPELINE = "reference:pipelines/example-watchdog-repair.yaml"
_FIXTURE_PATH = WIRE_FIXTURE_DIR / "run_repair_wire.json"
_RECOVERY = "__agent_watchdog_recovery"
_TERMINAL = ("completed", "failed", "cancelled")


def start_server(root: Path) -> _Server:
    """A real server over a deployed workspace with the reference pack's pipelines registrable."""
    workspace = root / "workspace"
    workspace.mkdir()
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    subprocess.run(
        [str(Path(sys.executable).parent / "artalized-engine"), "deploy", str(workspace)],
        capture_output=True,
        check=True,
    )
    home = root / "home"
    (home / ".artalized").mkdir(parents=True)
    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    state_store = SQLiteStateStore(db_path=db_path)
    state_store.open()
    try:
        ProjectRegistry(state_store).register("Repair Run E2E", str(workspace))
    finally:
        state_store.close()
    running = _Server(workspace, home, dev_identities=None)
    running.start()
    return running


def run_repair_pipeline(running: _Server) -> str:
    """Register and run the reference ``example-watchdog-repair`` pipeline to its end."""
    registered = running.call(
        {
            "type": "register_pipeline",
            "workspace": str(running.workspace),
            "pipeline_config": _REPAIR_PIPELINE,
        }
    )
    assert registered["type"] == "pipeline_registered", registered
    run_id = running.trigger(_REPAIR_PIPELINE)
    running.wait_terminal(run_id, "the watchdog-repair run to finish")
    return run_id


@pytest.fixture(scope="module")
def server(tmp_path_factory) -> Iterator[_Server]:
    running = start_server(tmp_path_factory.mktemp("repair-run-monitor"))
    try:
        yield running
    finally:
        running.stop()


def _dag(server: _Server, run_id: str, scope: str | None = None) -> dict:
    message = {"type": "runs.dag", "project_id": server.project_id(), "run_id": run_id}
    if scope is not None:
        message["variable_scope"] = scope
    reply = server.call(message)
    assert reply["type"] == "run_dag", reply
    return reply


@pytest.fixture(scope="module")
def repaired_run(server: _Server) -> str:
    return run_repair_pipeline(server)


def test_the_failed_node_opens_the_repair_run_and_shows_its_nodes(server, repaired_run):
    top = {node["id"]: node for node in _dag(server, repaired_run)["dag"]["nodes"]}

    repair_runs = top["deploy"]["repair_runs"]
    assert [(entry["kind"], entry["attempt"]) for entry in repair_runs] == [
        ("agent_watchdog_repair", 1)
    ]
    storage_key = "857eafa5-af2d-4e7a-9ab1-d4b155e9fdcd"
    assert repair_runs[0]["scope"] == f"{repaired_run}/{storage_key}{_RECOVERY}"

    repair = _dag(server, repaired_run, repair_runs[0]["scope"])
    nodes = {node["id"]: node for node in repair["dag"]["nodes"]}
    assert sorted(nodes) == ["begin", "patch"]
    assert {node["run_state"] for node in nodes.values()} == {"completed"}


def test_the_recovered_run_still_completes_with_the_repair_run_recorded(server, repaired_run):
    assert server.run_row(repaired_run)["status"] == "completed"
    scopes = {
        nr["variable_scope"]
        for nr in server.get_run(repaired_run)["node_runs"]
        if nr["variable_scope"] != repaired_run
    }
    assert any(scope.endswith(_RECOVERY) for scope in scopes)


def test_the_ui_fixture_has_the_real_servers_field_names_and_id_keying(server, repaired_run):
    fixture = json.loads(_FIXTURE_PATH.read_text())
    live_top = _dag(server, repaired_run)["dag"]
    fixture_top = fixture["runs_dag_top"]["dag"]
    live_deploy = next(n for n in live_top["nodes"] if n["id"] == "deploy")
    fixture_flaky = next(n for n in fixture_top["nodes"] if n["id"] == "flaky")

    # Same node fields and same repair-run entry fields, so the mock server replays the wire.
    assert set(live_deploy) == set(fixture_flaky)
    assert set(live_deploy["repair_runs"][0]) == set(fixture_flaky["repair_runs"][0])
    # The scope is keyed `<run id>/<failed storage key>__agent_watchdog_recovery[_N]`.
    for entry in fixture_flaky["repair_runs"]:
        assert entry["scope"].startswith(f"{fixture_top['run_id']}/flaky{_RECOVERY}")
    assert live_deploy["repair_runs"][0]["scope"].startswith(f"{repaired_run}/")
    live_repair = _dag(server, repaired_run, live_deploy["repair_runs"][0]["scope"])["dag"]
    fixture_repair = fixture["runs_dag_repair_attempt_1"]["dag"]
    assert set(live_repair) == set(fixture_repair)
    assert [set(n) for n in live_repair["nodes"]] == [set(n) for n in fixture_repair["nodes"]]
    assert live_repair["variable_scope"].endswith(_RECOVERY)
    assert fixture_repair["variable_scope"].endswith(_RECOVERY)


def test_the_demo_script_walks_a_failed_node_to_its_repair_run(server, repaired_run):
    script = _REPO_ROOT / "demo" / "scripts" / "watchdog_repair_run_demo.py"
    completed = subprocess.run(
        [sys.executable, str(script), "--no-auth", "--url", f"ws://127.0.0.1:{server.port}"],
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "deploy: Agent Watchdog repair, attempt 1" in completed.stdout
    assert "repair node begin: completed" in completed.stdout
    assert "repair node patch: completed" in completed.stdout
