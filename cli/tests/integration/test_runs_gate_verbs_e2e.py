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

"""Real-server proof of the ``artalized runs`` supervision verbs (REQ-CLI-031 AC-007).

Runs a real ``artalized_server`` process against a temporary workspace and drives
the reference pack's ``example-hitl`` and ``example-review`` pipelines (mock
binding) through the real ``ServerClient``: a waiting gate is read with
``runs status --json``, answered with ``runs answer`` / ``runs review`` from a
non-interactive caller, and the run is observed leaving the gate and finishing.
The fake-server payloads in ``test_subcommand_runs_supervision.py`` are checked
against what this test observes.
"""

import asyncio
import io
import json
import sqlite3
import subprocess
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from artalized_pipeline.drained_process import DrainedProcess

_CLI_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _CLI_DIR.parent
_SERVER_PYTHON = _REPO_ROOT / "server" / ".venv" / "bin" / "python"

pytestmark = pytest.mark.skipif(
    not _SERVER_PYTHON.exists(),
    reason=f"server venv interpreter not found: {_SERVER_PYTHON} (run 'cd server && uv sync')",
)

_HITL_CONFIG = "reference:pipelines/example-hitl.yaml"
_REVIEW_CONFIG = "reference:pipelines/example-review.yaml"
_RECOMMENDED_CONFIG = "reference:pipelines/example-recommended-default.yaml"
_WAIT_SECONDS = 30.0
_POLL_SECONDS = 0.2


@dataclass
class _Server:
    process: DrainedProcess
    uri: str
    workspace: Path
    project_id: str
    pipeline_ids: dict[str, str]


_SEED_SCRIPT = """
import sys
from pathlib import Path
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

workspace, db_path = sys.argv[1], Path(sys.argv[2])
RunMonitorStore(db_path=db_path)
store = SQLiteStateStore(db_path=db_path)
store.open()
try:
    ProjectRegistry(store).register("Gate Verbs", workspace)
    registry = PipelineRegistry(store)
    for config in sys.argv[3:]:
        registry.register(workspace, config)
finally:
    store.close()
"""


def _seed(workspace: Path, db_path: Path) -> None:
    """Register the project and the three reference-pack pipelines the way the server does.

    Runs in the server's own interpreter: the CLI environment does not carry the
    server package.
    """
    subprocess.run(
        [
            str(_SERVER_PYTHON),
            "-c",
            _SEED_SCRIPT,
            str(workspace),
            str(db_path),
            _HITL_CONFIG,
            _REVIEW_CONFIG,
            _RECOMMENDED_CONFIG,
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        check=True,
    )


def _query(db_path: Path, sql: str, params: tuple = ()) -> str:
    connection = sqlite3.connect(str(db_path))
    try:
        row = connection.execute(sql, params).fetchone()
    finally:
        connection.close()
    assert row is not None, f"no row for {sql!r} {params!r}"
    return row[0]


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Server]:
    workspace = tmp_path_factory.mktemp("gate-verbs") / "workspace"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    for command in (
        ["git", "init"],
        ["git", "config", "user.email", "test@test.com"],
        ["git", "config", "user.name", "Test"],
    ):
        subprocess.run(command, cwd=workspace, capture_output=True, check=True)
    db_path = workspace / ".artalized" / "state.db"
    _seed(workspace, db_path)
    process = DrainedProcess(
        [
            str(_SERVER_PYTHON),
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(db_path),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
    )
    try:
        line = process.wait_for_line("Artalized server running on", 20)
        uri = f"ws://127.0.0.1:{int(line.strip().rsplit(':', 1)[-1])}"
        yield _Server(
            process=process,
            uri=uri,
            workspace=workspace,
            project_id=_query(db_path, "SELECT id FROM projects WHERE name = 'Gate Verbs'"),
            pipeline_ids={
                config: _query(
                    db_path, "SELECT id FROM pipelines WHERE pipeline_config = ?", (config,)
                )
                for config in (_HITL_CONFIG, _REVIEW_CONFIG, _RECOMMENDED_CONFIG)
            },
        )
    finally:
        process.stop()


async def _call(uri: str, message: dict) -> dict:
    async with websockets.connect(uri) as socket:
        await socket.send(json.dumps(message))
        return json.loads(await socket.recv())


def _trigger(server: _Server, config: str) -> str:
    reply = asyncio.run(
        _call(
            server.uri,
            {
                "type": "trigger_pipeline",
                "pipeline_id": server.pipeline_ids[config],
                "binding_profile": "mock",
            },
        )
    )
    assert reply["type"] == "pipeline_triggered", reply
    return reply["run_id"]


def _cli(server: _Server, *argv: str) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = runs_command.run(
        build_arg_parser().parse_args(["runs", *argv]),
        Config(server_url=server.uri),
        workspace_root=server.workspace,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _poll(description: str, check: Callable[[], object]) -> object:
    deadline = time.monotonic() + _WAIT_SECONDS
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(_POLL_SECONDS)
    raise AssertionError(f"timed out waiting for: {description}")


def _status(server: _Server, run_id: str) -> dict:
    code, out, err = _cli(server, "status", run_id, "--json")
    assert code == EXIT_OK, err
    return json.loads(out)


def _wait_for_gate(server: _Server, run_id: str, node_name: str) -> dict:
    def _gate() -> dict | None:
        gates = _status(server, run_id)["gates"]
        return next((gate for gate in gates if gate["short_id"] == node_name), None)

    return _poll(f"run {run_id} waiting at {node_name}", _gate)  # type: ignore[return-value]


def _wait_for_status(server: _Server, run_id: str, wanted: str) -> dict:
    return _poll(  # type: ignore[return-value]
        f"run {run_id} {wanted}",
        lambda: run if (run := _status(server, run_id))["status"] == wanted else None,
    )


def test_example_hitl_choice_gate_is_answered_without_a_terminal(server: _Server) -> None:
    run_id = _trigger(server, _HITL_CONFIG)
    gate = _wait_for_gate(server, run_id, "review")

    # The script names its options only in the `choices` field of its request; the
    # engine turns them into the `choice` block the gate is reported from.
    assert gate["kind"] == "choice"
    assert gate["choices"] == ["yes", "no"]
    assert "Confirm to continue?" in gate["question"]
    assert gate["node_run_id"]
    assert "recommended" not in gate

    code, _out, err = _cli(server, "answer", run_id, "review", "--choice", "maybe")
    assert code != EXIT_OK
    assert "error[invalid_choice]" in err

    code, out, err = _cli(server, "answer", run_id, "review", "--message", "yes", "--accept")
    assert code == EXIT_OK, err
    assert "the run resumes" in out

    finished = _wait_for_status(server, run_id, "completed")
    assert finished["gates"] == []

    code, _out, err = _cli(server, "answer", run_id, "review", "--message", "yes", "--accept")
    assert code != EXIT_OK
    assert "error[already_resolved]" in err

    code, out, err = _cli(server, "output", run_id, "--json")
    assert code == EXIT_OK, err
    assert json.loads(out)["status"] == "completed"

    code, out, err = _cli(server, "list", "--json")
    assert code == EXIT_OK, err
    listed = {run["id"]: run for run in json.loads(out)}
    assert listed[run_id]["pipeline"] == "example-hitl"
    assert listed[run_id]["status"] == "completed"


def test_example_review_gate_is_rejected_then_approved(server: _Server) -> None:
    run_id = _trigger(server, _REVIEW_CONFIG)
    gate = _wait_for_gate(server, run_id, "gate")
    assert gate["kind"] == "review"
    first_turn = gate["turn_index"]

    code, _out, err = _cli(server, "review", run_id, "gate", "--reject")
    assert code != EXIT_OK
    assert "error[missing_field]" in err

    code, _out, err = _cli(server, "review", run_id, "gate", "--reject", "--feedback", "tighten it")
    assert code == EXIT_OK, err

    # A rejection re-runs the producer with the feedback and re-opens the same
    # review node on a later turn that shows the revised output.
    def _fresh_gate() -> dict | None:
        gates = _status(server, run_id)["gates"]
        return next((g for g in gates if g["turn_index"] > first_turn), None)

    revised = _poll("a fresh review turn after the rejection", _fresh_gate)
    assert "tighten it" in revised["review"]["in_band_output"]  # type: ignore[index]

    code, _out, err = _cli(server, "review", run_id, "gate", "--approve")
    assert code == EXIT_OK, err
    _wait_for_status(server, run_id, "completed")

    code, out, err = _cli(server, "output", run_id)
    assert code == EXIT_OK, err
    assert "approved:" in out


def test_cancel_stops_a_waiting_run_and_is_a_no_op_once_terminal(server: _Server) -> None:
    run_id = _trigger(server, _HITL_CONFIG)
    _wait_for_gate(server, run_id, "review")

    code, out, err = _cli(server, "cancel", run_id)
    assert code == EXIT_OK, err
    assert "cancelled" in out
    assert _status(server, run_id)["status"] == "cancelled"

    code, out, err = _cli(server, "cancel", run_id)
    assert code == EXIT_OK, err
    assert _status(server, run_id)["status"] == "cancelled"

    code, _out, err = _cli(server, "output", _trigger(server, _HITL_CONFIG))
    assert code != EXIT_OK
    assert "error[not_finished]" in err


def test_recommended_default_is_reported_and_taken_with_the_recommended_flag(
    server: _Server,
) -> None:
    run_id = _trigger(server, _RECOMMENDED_CONFIG)

    # A script gate states its recommended answer in request.json.
    script_gate = _wait_for_gate(server, run_id, "pick")
    assert script_gate["kind"] == "choice"
    assert script_gate["recommended"]["value"] == "staging"
    assert script_gate["recommended"]["reason"]

    code, out, err = _cli(server, "answer", run_id, "pick", "--recommended")
    assert code == EXIT_OK, err
    assert "staging" in out

    # The run leaves the script gate and reaches the agent's first turn, which
    # states a recommended answer through human_input.
    first_turn = _wait_for_gate(server, run_id, "ask")
    assert first_turn["recommended"]["value"] == "eu-west"
    assert first_turn["recommended"]["reason"]

    code, _out, err = _cli(server, "answer", run_id, "ask", "--message", "eu-west", "--accept")
    assert code == EXIT_OK, err

    # The agent's second turn states none, so the gate carries no recommended key
    # and --recommended is refused.
    def _second_turn() -> dict | None:
        gates = _status(server, run_id)["gates"]
        return next((g for g in gates if g["turn_index"] > first_turn["turn_index"]), None)

    second_turn = _poll("the agent's second turn", _second_turn)
    assert "recommended" not in second_turn  # type: ignore[operator]

    code, _out, err = _cli(server, "answer", run_id, "ask", "--recommended")
    assert code != EXIT_OK
    assert "error[no_recommended_default]" in err

    code, _out, err = _cli(server, "answer", run_id, "ask", "--message", "go", "--accept")
    assert code == EXIT_OK, err
    _wait_for_status(server, run_id, "completed")
