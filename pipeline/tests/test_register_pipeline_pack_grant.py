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

"""REQ-BUG-018: a capability granted to a pack applies to a hand-registered pipeline.

The registration row is created through the server's `register_pipeline` verb, never
built directly, so the engine's grant resolution is proven against the row a real
hand registration writes (its `pack` column).
"""

import asyncio
import json
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.pack_capability_grants import OAUTH_SESSION_CAPABILITY
from artalized_pipeline.runner import _executing_pack, _pack_capability_granted
from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import NO_PACK, PackSandboxCapability
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.store import SQLiteStateStore

PIPELINE_BODY = "pipeline:\n  id: probe\n  nodes:\n    begin:\n      type: start\n"
PACK_ADDRESS = "acme-tools:pipelines/probe.yaml"
PLAIN_PATH = ".artalized/pipelines/plain.yaml"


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
        (path / ".artalized" / "VERSION").write_text("0.1.0\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


@pytest.fixture(autouse=True)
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
    _write(workspace / PLAIN_PATH, PIPELINE_BODY)
    return workspace


async def _register_through_server(db_path: Path, workspace: Path, pipeline_config: str) -> str:
    running = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_RecordingDeployer(),
        verifier=_FakeVerifier(),
    )
    await running.start()
    try:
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
    finally:
        await running.stop()


def _register(tmp_path: Path, pipeline_config: str) -> tuple[Path, str]:
    db_path = tmp_path / "state.db"
    workspace = _authored_workspace(tmp_path)
    pipeline_id = asyncio.run(_register_through_server(db_path, workspace, pipeline_config))
    return db_path, pipeline_id


def _grant(db_path: Path, pack: str) -> None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        store.grant_pack_capability(pack, PackSandboxCapability.OAUTH_SESSION)
    finally:
        store.close()


def test_grant_to_the_pack_applies_to_a_pack_address_registration(tmp_path: Path) -> None:
    db_path, pipeline_id = _register(tmp_path, PACK_ADDRESS)
    _grant(db_path, "acme-tools")

    assert _executing_pack(db_path, pipeline_id) == "acme-tools"
    assert _pack_capability_granted(db_path, pipeline_id, OAUTH_SESSION_CAPABILITY)


def test_grant_to_another_pack_does_not_apply(tmp_path: Path) -> None:
    db_path, pipeline_id = _register(tmp_path, PACK_ADDRESS)
    _grant(db_path, "acme-other")

    assert _executing_pack(db_path, pipeline_id) == "acme-tools"
    assert not _pack_capability_granted(db_path, pipeline_id, OAUTH_SESSION_CAPABILITY)


def test_pack_grant_does_not_cover_a_plain_path_registration(tmp_path: Path) -> None:
    db_path, pipeline_id = _register(tmp_path, PLAIN_PATH)
    _grant(db_path, "acme-tools")

    assert _executing_pack(db_path, pipeline_id) == NO_PACK
    assert not _pack_capability_granted(db_path, pipeline_id, OAUTH_SESSION_CAPABILITY)


def test_unqualified_grant_covers_a_plain_path_registration(tmp_path: Path) -> None:
    db_path, pipeline_id = _register(tmp_path, PLAIN_PATH)
    _grant(db_path, NO_PACK)

    assert _pack_capability_granted(db_path, pipeline_id, OAUTH_SESSION_CAPABILITY)
