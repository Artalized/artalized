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

"""End-to-end test: a repository's own authored pack is registered and runs (REQ-BUG-018).

Starts a real ``artalized_server`` process under an isolated HOME and registers a fixture git
repository whose ``.artalized/`` holds only an authored pack (``packs/``) and none of the
generated files, through the real ``add_project`` verb with the real ``artalized-engine``
deployer. It then runs one of the pack's pipelines to completion. There is no hand
registration and no separate deploy step: before the fix ``add_project`` refused the
directory as ``invalid_config`` / ``corrupt``, and registered no authored-pack pipeline.

The pipeline is a single deterministic script node, so the run needs no LLM credentials and
no network. Every subprocess call and poll carries a timeout, and teardown stops only the
server this test started.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess
from artalized_server.pipeline_fn import ExecutableResolutionError, resolve_executable
from artalized_server.workspace_config import EXPECTED_ARTALIZED_VERSION

_PACK_NAME = "e2e-authored"
_PIPELINE_FILE = "hello.yaml"
_PIPELINE_CONFIG = f"{_PACK_NAME}:pipelines/{_PIPELINE_FILE}"
_PIPELINE_YAML = f"""\
pipeline:
  id: hello
  pack: {_PACK_NAME}
  user_invocable: true
  description: Greet from an authored pack.
  keywords:
    - greet
  nodes:
    begin:
      uuid: 18a1b2c3-0000-0000-0000-000000000001
      type: start
      run_lane: main
    greet:
      uuid: 18a1b2c3-0000-0000-0000-000000000002
      type: script
      script: |
        echo authored-pack-ran
      input:
        upstream_output: "${{nodes.begin.output}}"
"""
_GENERATED_FILES = ("VERSION", "schemas/pipeline.schema.json", "scripts/check-version.sh")

_SERVER_READY_TIMEOUT_SECONDS = 60
_SERVER_STOP_TIMEOUT_SECONDS = 15
_WEBSOCKET_TIMEOUT_SECONDS = 120
_RUN_TIMEOUT_SECONDS = 90
_SCRUBBED_EXACT = {
    "ARTALIZED_PERSONAL_PACK_SOURCE",
    "ARTALIZED_AUTHORED_PACK_SOURCE",
    "ARTALIZED_SESSION_TOKEN",
    "ARTALIZED_SERVER_URL",
    "ARTALIZED_CONFIG_ROOT",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "GIT_DIR",
    "GIT_WORK_TREE",
}


def _missing_prerequisite() -> str | None:
    try:
        resolve_executable("artalized-engine")
    except ExecutableResolutionError:
        return "artalized-engine cannot be resolved in this environment"
    return None


pytestmark = pytest.mark.skipif(
    _missing_prerequisite() is not None, reason=_missing_prerequisite() or ""
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _poll(predicate, timeout: float, description: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.3)
    raise AssertionError(f"timed out waiting for: {description}")


class _Stack:
    """A running real server rooted at an isolated HOME."""

    def __init__(self, home: Path, port: int) -> None:
        self.state_db = home / ".artalized" / "state.db"
        self.port = port

    def call(self, message: dict) -> dict:
        async def _round_trip() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as websocket:
                await websocket.send(json.dumps(message))
                return json.loads(await websocket.recv())

        return asyncio.run(asyncio.wait_for(_round_trip(), timeout=_WEBSOCKET_TIMEOUT_SECONDS))

    def registered_pack(self, pipeline_id: str) -> str | None:
        connection = sqlite3.connect(str(self.state_db), timeout=30)
        try:
            row = connection.execute(
                "SELECT pack FROM pipelines WHERE id = ?", (pipeline_id,)
            ).fetchone()
        finally:
            connection.close()
        return row[0] if row else None

    def run_status(self, pipeline_id: str) -> tuple[str, str | None] | None:
        connection = sqlite3.connect(str(self.state_db), timeout=30)
        try:
            row = connection.execute(
                "SELECT status, failure_reason FROM runs WHERE pipeline_id = ? "
                "ORDER BY run_number DESC LIMIT 1",
                (pipeline_id,),
            ).fetchone()
        finally:
            connection.close()
        return row


@pytest.fixture
def stack(tmp_path: Path) -> Iterator[_Stack]:
    home = tmp_path / "operator-home"
    (home / ".artalized").mkdir(parents=True)
    port = _free_port()
    environment = {name: value for name, value in os.environ.items() if name not in _SCRUBBED_EXACT}
    environment["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{environment.get('PATH', '')}"
    environment["HOME"] = str(home)
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-auth",
            "--db",
            str(home / ".artalized" / "state.db"),
        ],
        cwd=home,
        env=environment,
    )
    try:
        proc.wait_for_line("Artalized server running on", timeout=_SERVER_READY_TIMEOUT_SECONDS)
        yield _Stack(home, port)
    finally:
        proc.stop(timeout=_SERVER_STOP_TIMEOUT_SECONDS)


def _fixture_repository(parent: Path) -> Path:
    """A git repository whose `.artalized/` holds only an authored pack."""
    repository = parent / "authored-repo"
    pack_directory = repository / ".artalized" / "packs" / _PACK_NAME
    (pack_directory / "pipelines").mkdir(parents=True)
    (pack_directory / "manifest.json").write_text(
        json.dumps({"name": _PACK_NAME, "version": "0.1.0"}), encoding="utf-8"
    )
    (pack_directory / "pipelines" / _PIPELINE_FILE).write_text(_PIPELINE_YAML, encoding="utf-8")
    subprocess.run(
        ["git", "init", "-q", str(repository)], check=True, capture_output=True, timeout=30
    )
    return repository


def _digests(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_a_repository_with_an_authored_pack_registers_and_runs_with_no_manual_step(
    stack: _Stack, tmp_path: Path
) -> None:
    repository = _fixture_repository(tmp_path)
    authored_before = _digests(repository / ".artalized" / "packs")

    added = stack.call(
        {
            "type": "add_project",
            "name": "authored-repo",
            "workspace_path": str(repository),
            "packs": [],
        }
    )

    assert added.get("type") == "project_added", added
    assert added["branch"] == "init"
    assert added["pipelines_registered"] == 1
    assert added["pipeline_errors"] == []
    artalized = repository / ".artalized"
    for generated in _GENERATED_FILES:
        assert (artalized / generated).is_file(), generated
    assert (artalized / "VERSION").read_text(encoding="utf-8").strip() == EXPECTED_ARTALIZED_VERSION
    # Registration may add derived files beside the authored ones (a stub-coverage
    # record); what the deploy must never do is rewrite or drop an authored file.
    authored_after = _digests(artalized / "packs")
    assert {name: authored_after.get(name) for name in authored_before} == authored_before

    listing = stack.call({"type": "list_pipelines", "project_id": added["id"]})
    assert listing.get("type") == "pipelines_list", listing
    (entry,) = listing["pipelines"]
    assert entry["pipeline_config"] == _PIPELINE_CONFIG
    assert entry["pack"] == _PACK_NAME

    assert stack.registered_pack(entry["id"]) == _PACK_NAME

    triggered = stack.call({"type": "trigger_pipeline", "pipeline_id": entry["id"]})
    assert triggered.get("type") == "pipeline_triggered", triggered

    def _finished() -> tuple[str, str | None] | None:
        row = stack.run_status(entry["id"])
        return row if row is not None and row[0] in ("completed", "failed") else None

    status, failure_reason = _poll(_finished, _RUN_TIMEOUT_SECONDS, "the run to finish")
    assert (status, failure_reason) == ("completed", None)


def test_every_subprocess_call_in_this_module_has_a_timeout() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    unbounded = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and ast.unparse(node.func) == "subprocess.run"
        and "timeout" not in {keyword.arg for keyword in node.keywords}
    ]
    assert unbounded == []
