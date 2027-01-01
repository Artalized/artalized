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

"""REQ-SERVER-040 AC-003: a schedule declared on a home-project pipeline fires in the home workspace.

The `Scheduler` is keyed on pipeline id and knows nothing about projects, so the
home project needs no scheduling mechanism of its own. This test is the evidence
that it is armed and fires like any other project's pipeline.
"""

import asyncio
import json
import os
import sqlite3
from pathlib import Path

import pytest
import websockets

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server

HOME_PIPELINE_CRON = "15 3 * * 1"
HOME_PIPELINE_CONFIG = ".artalized/pipelines/home-timed.yaml"
HOME_PIPELINE_YAML = (
    "pipeline:\n"
    "  id: home-timed\n"
    f'  schedule:\n    cron: "{HOME_PIPELINE_CRON}"\n'
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: x.sh\n"
)


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _WorkspaceDeployer:
    """Deployer that creates the minimal workspace layout the home project first-use path needs."""

    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        (path / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)
        (path / ".artalized" / "VERSION").write_text("0.1.0\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        return []

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


class _RecordingPipelineFunction:
    """Stub pipeline_fn recording the positional arguments of every invocation."""

    def __init__(self) -> None:
        self.invocations: list[tuple[str, str, str]] = []

    def __call__(self, pipeline_id: str, workspace_path: str, pipeline_config: str, **kwargs):
        self.invocations.append((pipeline_id, workspace_path, pipeline_config))


@pytest.fixture
def home_workspace(tmp_path, monkeypatch) -> Path:
    operator_home = tmp_path / "operator-home"
    operator_home.mkdir()
    monkeypatch.setenv("HOME", str(operator_home))
    return Path(os.path.realpath(operator_home)) / ".artalized" / "home" / "workspace"


async def _ask(running: Server, message: dict) -> dict:
    port = running._api._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        auth_reply = json.loads(await ws.recv())
        assert auth_reply["type"] == "auth_ok", auth_reply
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def _wait_for_invocation(pipeline_function: _RecordingPipelineFunction) -> None:
    for _ in range(100):
        if pipeline_function.invocations:
            return
        await asyncio.sleep(0.05)


async def test_a_schedule_on_a_home_pipeline_fires_in_the_home_workspace(tmp_path, home_workspace):
    db_path = tmp_path / "state.db"
    pipeline_function = _RecordingPipelineFunction()
    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=pipeline_function,
        deployer=_WorkspaceDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        projects = (await _ask(server, {"type": "list_projects"}))["projects"]
        home_project = next(entry for entry in projects if entry["home"])
        installed = await _ask(
            server, {"type": "install_packs", "project_id": home_project["id"], "packs": []}
        )
        assert installed["type"] == "packs_installed", installed
        (home_workspace / HOME_PIPELINE_CONFIG).write_text(HOME_PIPELINE_YAML)

        registered = await _ask(
            server,
            {
                "type": "register_pipeline",
                "workspace": str(home_workspace),
                "pipeline_config": HOME_PIPELINE_CONFIG,
            },
        )
        assert registered["type"] == "pipeline_registered", registered
        pipeline_id = registered["pipeline_id"]
        assert server._scheduler.registered_crons() == {pipeline_id: HOME_PIPELINE_CRON}

        await server._on_schedule_trigger(pipeline_id)
        await _wait_for_invocation(pipeline_function)

        with sqlite3.connect(db_path) as connection:
            run_sources = connection.execute(
                "SELECT trigger_source FROM runs WHERE pipeline_id = ?", (pipeline_id,)
            ).fetchall()
        record_workspace = server._registry.get(pipeline_id).workspace_path
    finally:
        await server.stop()

    assert run_sources == [("scheduler",)]
    assert record_workspace == str(home_workspace)
    assert pipeline_function.invocations == [
        (pipeline_id, str(home_workspace), HOME_PIPELINE_CONFIG)
    ]
