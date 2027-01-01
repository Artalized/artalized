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

"""End-to-end test: a node shell under a sandbox-disabled server inherits no server environment.

Runs a real `artalized_server` process and a real engine subprocess against a temporary
workspace and state DB, with the sandbox disabled and the harness variables set, then reads
back what a script node's shell saw. A script node and an agent node share one unconfined
spawn path (`SandboxPolicy.unconfined_env`), so the script node is the deterministic probe.

Limit (design decision D-6): disabling confinement is an operator opt-out, so an environment
change cannot block a read of an absolute path the owner can read. What these tests pin is
that nothing in the shell's environment names the owner's home except the deliberate
`GIT_CONFIG_GLOBAL` value pointing at the owner's global git config, so `~` no longer reaches
`registered-service.json`, and that no value from the server's environment or from that file
reaches the shell.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SANDBOX_VARIABLE = "ARTALIZED_SANDBOX"
_PACK_SOURCE_VARIABLE = "ARTALIZED_PACK_SOURCE"
_PACK_SOURCE_SENTINEL = "pack-source-sentinel-5d2c"
_PYTHONPATH_SENTINEL = "pythonpath-sentinel-9b41"
_SERVICE_SECRET = "owner-registered-service-secret-7f3a"
_SERVICE_NAME = "owner-registered-service-name-c4d1"
_GIT_CONFIG_VARIABLE = "GIT_CONFIG_GLOBAL"
_PIPELINE_RELATIVE_PATH = ".artalized/pipelines/shell-probe.yaml"
_STARTUP_TIMEOUT = 20
_RUN_TIMEOUT = 60

_PIPELINE_YAML = """
pipeline:
  id: shell-probe
  user_invocable: true
  nodes:
    begin:
      uuid: 5a1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    probe:
      uuid: 5a1a2b3c-0000-0000-0000-000000000002
      type: script
      script: |
        env > "{environment_file}"
        cat ~/.artalized/registered-service.json > "{service_file}" 2>/dev/null || true
      input:
        upstream_output: "${{nodes.begin.output}}"
"""


def _start_server(workspace: Path, server_environment: dict[str, str]) -> DrainedProcess:
    process = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workspace / ".artalized" / "state.db"),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
        env=server_environment,
    )
    return process


def _wait_for_port(process: DrainedProcess) -> int:
    line = process.wait_for_line("Artalized server running on", timeout=_STARTUP_TIMEOUT)
    return int(line.strip().rsplit(":", 1)[-1])


def _stop_server(process: DrainedProcess) -> None:
    process.stop()


def _call(port: int, message: dict) -> dict:
    async def _round_trip() -> dict:
        async with websockets.connect(f"ws://127.0.0.1:{port}") as connection:
            await connection.send(json.dumps(message))
            return json.loads(await connection.recv())

    return asyncio.run(_round_trip())


def _seed_registration(workspace: Path) -> str:
    """Register the project and probe pipeline directly, as the pause/resume e2e does."""
    from artalized_server.projects import ProjectRegistry
    from artalized_server.registry import PipelineRegistry
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("Agent Shell Environment", str(workspace))
        PipelineRegistry(store).register(str(workspace), _PIPELINE_RELATIVE_PATH)
    finally:
        store.close()
    connection = sqlite3.connect(str(db_path))
    try:
        row = connection.execute(
            "SELECT id FROM pipelines WHERE pipeline_config = ?", (_PIPELINE_RELATIVE_PATH,)
        ).fetchone()
    finally:
        connection.close()
    return row[0]


def _server_environment(owner_home: Path, tmp_path: Path) -> dict:
    """The server's own environment: harness variables set, HOME at the owner's home."""
    environment = dict(os.environ)
    environment.pop(_GIT_CONFIG_VARIABLE, None)
    environment.pop("XDG_CONFIG_HOME", None)
    environment[_SANDBOX_VARIABLE] = "disabled"
    pack_source = tmp_path / _PACK_SOURCE_SENTINEL
    pack_source.mkdir(exist_ok=True)
    environment[_PACK_SOURCE_VARIABLE] = str(pack_source)
    existing_path = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        f"{_PYTHONPATH_SENTINEL}{os.pathsep}{existing_path}"
        if existing_path
        else _PYTHONPATH_SENTINEL
    )
    environment["HOME"] = str(owner_home)
    return environment


def _project_id(workspace: Path) -> str:
    connection = sqlite3.connect(str(workspace / ".artalized" / "state.db"))
    try:
        return connection.execute(
            "SELECT id FROM projects WHERE name != 'home' ORDER BY name LIMIT 1"
        ).fetchone()[0]
    finally:
        connection.close()


def _run_probe_to_completion(port: int, pipeline_id: str, workspace: Path) -> None:
    project_id = _project_id(workspace)
    trigger = _call(port, {"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    assert trigger["type"] == "pipeline_triggered", trigger
    deadline = time.monotonic() + _RUN_TIMEOUT
    status = None
    while time.monotonic() < deadline:
        run = _call(
            port, {"type": "runs.get", "run_id": trigger["run_id"], "project_id": project_id}
        ).get("run", {})
        status = run.get("status")
        if status in ("completed", "failed", "cancelled"):
            break
        time.sleep(0.2)
    assert status == "completed", f"probe run ended as {status!r}"


@pytest.fixture
def probe_workspace(tmp_path: Path) -> dict:
    owner_home = tmp_path / "owner-home"
    (owner_home / ".artalized").mkdir(parents=True)
    (owner_home / ".artalized" / "registered-service.json").write_text(
        json.dumps({"service": _SERVICE_NAME, "token": _SERVICE_SECRET}), encoding="utf-8"
    )
    (owner_home / ".gitconfig").write_text(
        "[user]\n\temail = owner@example.com\n", encoding="utf-8"
    )
    workspace = tmp_path / "workspace"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    outputs = {
        "environment_file": tmp_path / "shell-environment.txt",
        "service_file": tmp_path / "shell-service-file.txt",
    }
    (workspace / _PIPELINE_RELATIVE_PATH).write_text(
        _PIPELINE_YAML.format(**{name: str(path) for name, path in outputs.items()}),
        encoding="utf-8",
    )
    return {"workspace": workspace, "owner_home": owner_home, "outputs": outputs}


@pytest.fixture
def running_servers() -> Iterator[list[DrainedProcess]]:
    processes: list[DrainedProcess] = []
    yield processes
    for process in processes:
        _stop_server(process)


def _assert_shell_is_isolated(probe_workspace: dict) -> None:
    environment_file: Path = probe_workspace["outputs"]["environment_file"]
    service_file: Path = probe_workspace["outputs"]["service_file"]
    owner_home: Path = probe_workspace["owner_home"]
    environment_text = environment_file.read_text(encoding="utf-8")
    shell_environment = dict(
        line.split("=", 1) for line in environment_text.splitlines() if "=" in line
    )

    assert _SANDBOX_VARIABLE not in shell_environment
    assert _PACK_SOURCE_VARIABLE not in shell_environment
    assert "PYTHONPATH" not in shell_environment
    assert _PACK_SOURCE_SENTINEL not in environment_text
    assert _PYTHONPATH_SENTINEL not in environment_text
    assert shell_environment[_GIT_CONFIG_VARIABLE] == str(owner_home / ".gitconfig")
    other_lines = [
        line
        for line in environment_text.splitlines()
        if not line.startswith(f"{_GIT_CONFIG_VARIABLE}=")
    ]
    assert str(owner_home) not in "\n".join(other_lines)
    assert _SERVICE_SECRET not in environment_text
    assert _SERVICE_NAME not in environment_text
    assert service_file.read_text(encoding="utf-8").strip() == ""


def test_agent_shell_does_not_inherit_the_harness_variables_or_owner_registered_service(
    probe_workspace: dict, tmp_path: Path, running_servers: list[DrainedProcess]
) -> None:
    """AC-001, AC-002: sandbox switch, pack source, PYTHONPATH and owner HOME stay out of the shell."""
    workspace = probe_workspace["workspace"]
    pipeline_id = _seed_registration(workspace)
    server = _start_server(
        workspace,
        _server_environment(probe_workspace["owner_home"], tmp_path),
    )
    running_servers.append(server)
    port = _wait_for_port(server)

    _run_probe_to_completion(port, pipeline_id, workspace)

    _assert_shell_is_isolated(probe_workspace)
