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

"""REQ-BUG-018: a hand registration records the pack its address names.

A `register_pipeline` with a pack address (`<pack>:pipelines/<file>`) must stamp the
same bare pack name on the registration row that a pack reconcile stamps, so a
capability granted to that pack applies to the pipeline.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR

PIPELINE_BODY = "pipeline:\n  id: probe\n  nodes:\n    begin:\n      type: start\n"


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _RecordingDeployer:
    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        (path / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)
        (path / ".artalized" / "VERSION").write_text("0.1.0\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


@pytest.fixture
def isolated_environment(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "operator-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    platform_packs = tmp_path / "platform" / "packs"
    platform_packs.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform_packs))


def _write(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)


def _authored_workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "workspace"
    pack_dir = workspace / ".artalized" / "packs" / "acme-tools"
    _write(pack_dir / "manifest.json", json.dumps({"name": "acme-tools", "version": "0.1.0"}))
    _write(pack_dir / "pipelines" / "probe.yaml", PIPELINE_BODY)
    _write(workspace / ".artalized" / "pipelines" / "plain.yaml", PIPELINE_BODY)
    return workspace


async def _register(running: Server, workspace: Path, pipeline_config: str) -> str:
    port = running._api._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(
            json.dumps(
                {
                    "type": "register_pipeline",
                    "workspace": str(workspace),
                    "pipeline_config": pipeline_config,
                }
            )
        )
        reply = json.loads(await ws.recv())
    assert reply["type"] == "pipeline_registered", reply
    return reply["pipeline_id"]


async def _registered_pack(tmp_path: Path, pipeline_config: str) -> str | None:
    workspace = _authored_workspace(tmp_path)
    running = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_RecordingDeployer(),
        verifier=_FakeVerifier(),
    )
    await running.start()
    try:
        pipeline_id = await _register(running, workspace, pipeline_config)
        return running._api._registry.get(pipeline_id).pack
    finally:
        await running.stop()


class TestRegisterPipelineRecordsThePack:
    async def test_a_pack_address_records_the_bare_pack_name(self, tmp_path, isolated_environment):
        pack = await _registered_pack(tmp_path, "acme-tools:pipelines/probe.yaml")

        assert pack == "acme-tools"

    async def test_a_plain_workspace_path_records_no_pack(self, tmp_path, isolated_environment):
        pack = await _registered_pack(tmp_path, ".artalized/pipelines/plain.yaml")

        assert not pack
