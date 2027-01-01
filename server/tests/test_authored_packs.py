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

"""REQ-BUG-018: a project's own authored packs are registered without being named.

Every test runs the real `Server` under a per-test operator HOME, a per-test platform
pack source and an empty personal pack source, so neither the developer's real
`~/.artalized/packs` nor the repository's own `packs/` is ever read. The deployer
double mirrors the real one for authored packs: it installs nothing and writes nothing
into `.artalized/packs/`.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR, PERSONAL_PACK_SOURCE_ENV_VAR


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _AuthoredPackDeployer:
    """Writes the three generated files on deploy and installs no authored pack."""

    def __init__(self) -> None:
        self.install_requests: list[list[str]] = []

    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        artalized = path / ".artalized"
        (artalized / "schemas").mkdir(parents=True, exist_ok=True)
        (artalized / "scripts").mkdir(parents=True, exist_ok=True)
        (artalized / "VERSION").write_text("0.1.0\n")
        (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
        (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        self.install_requests.append(list(pack_names))
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


def _write(path: Path, body: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _pipeline_body(pack: str, pipeline_id: str) -> str:
    return (
        f"pipeline:\n  id: {pipeline_id}\n  pack: {pack}\n  description: Test pipeline {pipeline_id}.\n"
        f"  keywords:\n    - {pipeline_id}\n  nodes:\n    begin:\n      type: start\n"
    )


def _authored_pack(workspace: Path, pack: str, pipelines: list[str]) -> None:
    pack_dir = workspace / ".artalized" / "packs" / pack
    _write(pack_dir / "manifest.json", json.dumps({"name": pack, "version": "0.1.0"}))
    for pipeline_id in pipelines:
        _write(pack_dir / "pipelines" / f"{pipeline_id}.yaml", _pipeline_body(pack, pipeline_id))


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "operator-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    platform_packs = tmp_path / "platform" / "packs"
    platform_packs.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform_packs))
    personal_packs = tmp_path / "personal-packs"
    personal_packs.mkdir()
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(personal_packs))


@pytest.fixture
def deployer() -> _AuthoredPackDeployer:
    return _AuthoredPackDeployer()


@pytest.fixture
async def running(tmp_path: Path, deployer: _AuthoredPackDeployer):
    server = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=deployer,
        verifier=_FakeVerifier(),
    )
    await server.start()
    yield server
    await server.stop()


async def _ask(running: Server, message: dict) -> dict:
    port = running._api._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def _add_project(running: Server, workspace: Path, packs: list[str] | None = None) -> dict:
    reply = await _ask(
        running,
        {
            "type": "add_project",
            "name": workspace.name,
            "workspace_path": str(workspace),
            "packs": packs or [],
        },
    )
    assert reply["type"] == "project_added", reply
    return reply


async def _listed(running: Server, project_id: str) -> list[dict]:
    reply = await _ask(running, {"type": "list_pipelines", "project_id": project_id})
    assert reply["type"] == "pipelines_list", reply
    return reply["pipelines"]


def _rows_by_config(running: Server, workspace: Path) -> dict:
    records = running._api._registry.list_by_workspace(str(workspace.resolve()))
    return {record.pipeline_config: record for record in records if not record.retired}


def _workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "ws"
    (workspace / ".git").mkdir(parents=True)
    return workspace


async def test_add_project_registers_every_authored_pack_pipeline_under_its_pack(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", ["a", "b"])

    reply = await _add_project(running, workspace)

    assert reply["branch"] == "init"
    assert reply["packs_installed"] == []
    assert reply["pipelines_registered"] == 2
    rows = _rows_by_config(running, workspace)
    assert sorted(rows) == ["mine:pipelines/a.yaml", "mine:pipelines/b.yaml"]
    assert {record.pack for record in rows.values()} == {"mine"}
    listed = await _listed(running, reply["id"])
    assert sorted((entry["pipeline_config"], entry["pack"]) for entry in listed) == [
        ("mine:pipelines/a.yaml", "mine"),
        ("mine:pipelines/b.yaml", "mine"),
    ]


async def test_two_authored_packs_are_both_registered_by_one_add_project(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", ["a"])
    _authored_pack(workspace, "theirs", ["b"])

    reply = await _add_project(running, workspace)

    assert reply["pipelines_registered"] == 2
    rows = _rows_by_config(running, workspace)
    assert {config: record.pack for config, record in rows.items()} == {
        "mine:pipelines/a.yaml": "mine",
        "theirs:pipelines/b.yaml": "theirs",
    }


async def test_an_authored_pack_also_named_in_packs_is_reconciled_once(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", ["a", "b"])

    reply = await _add_project(running, workspace, packs=["mine"])

    assert reply["pipelines_registered"] == 2
    records = running._api._registry.list_by_workspace(str(workspace.resolve()))
    assert len(records) == 2


async def test_install_packs_naming_an_authored_pack_is_the_rescan(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", ["a", "b"])
    added = await _add_project(running, workspace)
    before = _rows_by_config(running, workspace)
    pack_dir = workspace / ".artalized" / "packs" / "mine" / "pipelines"
    (pack_dir / "a.yaml").unlink()
    _write(pack_dir / "c.yaml", _pipeline_body("mine", "c"))

    reply = await _ask(
        running,
        {"type": "install_packs", "project_id": added["id"], "packs": ["mine"]},
    )

    assert reply["type"] == "packs_installed", reply
    after = _rows_by_config(running, workspace)
    assert sorted(after) == ["mine:pipelines/b.yaml", "mine:pipelines/c.yaml"]
    assert after["mine:pipelines/b.yaml"].id == before["mine:pipelines/b.yaml"].id
    assert after["mine:pipelines/c.yaml"].pack == "mine"
    listed = await _listed(running, added["id"])
    assert sorted(entry["pipeline_config"] for entry in listed) == [
        "mine:pipelines/b.yaml",
        "mine:pipelines/c.yaml",
    ]
