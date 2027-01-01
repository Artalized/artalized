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

"""REQ-SERVER-040: the home project, its workspace refusal and its immutability.

Every test points `HOME` at a per-test operator home, so the real home is never
read and the home workspace lands under `tmp_path`.
"""

import json
import logging
import os
from pathlib import Path

import pytest
import websockets

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.core import Server
from artalized_server.state import Project
from artalized_server.store import SQLiteStateStore

ADDON_EMAIL = "atlas@addons.example"


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "addon":
            return VerifiedIdentity(user_sub="addon-sub", email=ADDON_EMAIL)
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _RecordingDeployer:
    """Deployer that records every call and creates the minimal workspace layout."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Path]] = []

    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        self.calls.append(("git_init", path))
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        self.calls.append(("base_deploy", path))
        (path / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)
        (path / ".artalized" / "VERSION").write_text("0.1.0\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        self.calls.append(("install_packs", path))
        return []

    def install_declared_packs(self, path: Path) -> list[str]:
        return []

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


@pytest.fixture
def operator_home(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "operator-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home


@pytest.fixture
def home_workspace(operator_home) -> Path:
    return Path(os.path.realpath(operator_home)) / ".artalized" / "home" / "workspace"


@pytest.fixture
def deployer() -> _RecordingDeployer:
    return _RecordingDeployer()


def _new_server(tmp_path: Path, deployer: _RecordingDeployer) -> Server:
    return Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=deployer,
        verifier=_FakeVerifier(),
    )


@pytest.fixture
async def server(tmp_path, deployer, operator_home):
    running = _new_server(tmp_path, deployer)
    await running.start()
    yield running
    await running.stop()


async def _connect(running: Server):
    port = running._api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
    reply = json.loads(await ws.recv())
    assert reply["type"] == "auth_ok", reply
    return ws


async def _ask(running: Server, message: dict) -> dict:
    async with await _connect(running) as ws:
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def _listed_projects(running: Server) -> list[dict]:
    return (await _ask(running, {"type": "list_projects"}))["projects"]


async def _home_entry(running: Server) -> dict:
    homes = [entry for entry in await _listed_projects(running) if entry["home"]]
    assert len(homes) == 1
    return homes[0]


async def test_home_project_listed_from_server_start_without_a_workspace(server, home_workspace):
    entry = await _home_entry(server)

    assert entry["name"] == "home"
    assert entry["home"] is True
    assert entry["workspace_path"] == str(home_workspace)
    assert entry["status"] == "idle"
    assert not home_workspace.exists()


async def test_home_workspace_created_on_first_use_through_the_add_project_deploy_path(
    server, deployer, home_workspace
):
    entry = await _home_entry(server)

    first = await _ask(server, {"type": "install_packs", "project_id": entry["id"], "packs": []})
    assert first["type"] == "packs_installed", first
    assert home_workspace.is_dir()
    assert deployer.names().count("git_init") == 1
    assert deployer.names().count("base_deploy") == 1
    assert {path for _, path in deployer.calls} == {home_workspace}

    await _ask(server, {"type": "install_packs", "project_id": entry["id"], "packs": []})
    assert deployer.names().count("git_init") == 1
    assert deployer.names().count("base_deploy") == 1


async def test_failed_first_use_deploy_leaves_no_half_built_workspace(
    server, deployer, home_workspace, monkeypatch
):
    from artalized_server.workspace_deployer import DeployerError

    def failing_base_deploy(path: Path) -> None:
        raise DeployerError("base deploy", "deploy broke")

    monkeypatch.setattr(deployer, "base_deploy", failing_base_deploy)
    entry = await _home_entry(server)

    reply = await _ask(server, {"type": "install_packs", "project_id": entry["id"], "packs": []})

    assert reply["type"] == "error"
    assert not home_workspace.exists()


async def test_home_registration_is_idempotent_across_restarts(tmp_path, deployer, operator_home):
    for _ in range(2):
        running = _new_server(tmp_path, deployer)
        await running.start()
        try:
            homes = [entry for entry in await _listed_projects(running) if entry["home"]]
        finally:
            await running.stop()
        assert len(homes) == 1


async def test_add_project_is_refused_for_home_root_and_ancestors(server, deployer, operator_home):
    link = operator_home.parent / "link-to-home"
    link.symlink_to(operator_home)
    refused_spellings = [
        str(operator_home),
        f"{operator_home}/",
        str(link),
        "/",
        str(operator_home.parent),
    ]
    projects_before = await _listed_projects(server)

    for spelling in refused_spellings:
        reply = await _ask(
            server, {"type": "add_project", "name": "refused", "workspace_path": spelling}
        )
        assert reply["type"] == "error", spelling
        assert reply["code"] == "workspace_refused", spelling
        assert reply["field"] == "workspace_path"
        assert spelling in reply["message"]

    assert await _listed_projects(server) == projects_before
    assert deployer.calls == []


async def test_add_project_accepts_a_descendant_of_home(server, operator_home):
    repository = operator_home / "repo"
    repository.mkdir()

    reply = await _ask(
        server, {"type": "add_project", "name": "repo", "workspace_path": str(repository)}
    )

    assert reply["type"] == "project_added", reply


async def test_existing_registration_at_a_refused_path_is_left_untouched(
    tmp_path, deployer, operator_home, monkeypatch
):
    # The default personal pack source lives below the operator home, which a
    # registration at the home directory would contain and the server would refuse
    # to serve (see test_personal_packs); this test is about the registry, so the
    # source is placed outside that registration.
    monkeypatch.setenv("ARTALIZED_PERSONAL_PACK_SOURCE", str(tmp_path / "personal-packs"))
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    legacy = Project.new(name="legacy", workspace_path=str(operator_home))
    store.save_project(legacy)
    store.close()

    running = _new_server(tmp_path, deployer)
    await running.start()
    try:
        projects = await _listed_projects(running)
    finally:
        await running.stop()

    legacy_entries = [entry for entry in projects if entry["name"] == "legacy"]
    assert [(entry["id"], entry["home"]) for entry in legacy_entries] == [(legacy.id, False)]


async def test_name_clash_with_home_at_another_path_is_a_warning_not_a_crash(
    tmp_path, deployer, operator_home, caplog
):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    squatter = Project.new(name="home", workspace_path=str(tmp_path / "elsewhere"))
    store.save_project(squatter)
    store.close()

    running = _new_server(tmp_path, deployer)
    with caplog.at_level(logging.WARNING):
        await running.start()
    try:
        projects = await _listed_projects(running)
    finally:
        await running.stop()

    assert [entry["id"] for entry in projects] == [squatter.id]
    assert all(entry["home"] is False for entry in projects)
    assert "home project" in caplog.text


async def test_marker_is_a_boolean_true_for_the_home_project_only(server, operator_home):
    repository = operator_home / "repo"
    repository.mkdir()
    added = await _ask(
        server, {"type": "add_project", "name": "repo", "workspace_path": str(repository)}
    )
    assert added["home"] is False

    projects = await _listed_projects(server)

    assert all(isinstance(entry["home"], bool) for entry in projects)
    assert {entry["name"] for entry in projects if entry["home"]} == {"home"}
    assert {entry["name"] for entry in projects if not entry["home"]} == {"repo"}

    renamed = await _ask(
        server, {"type": "rename_project", "project_id": added["id"], "name": "repo-2"}
    )
    assert renamed["type"] == "project_renamed"
    assert renamed["home"] is False


async def test_marker_is_visible_to_an_addon_with_read_access(server):
    server._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas")
    server._store.grant_addon_capability(ADDON_EMAIL, Capability.READ, GLOBAL_SCOPE)
    port = server._api._server.sockets[0].getsockname()[1]

    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "addon", "client_kind": "addon"}))
        assert json.loads(await ws.recv())["principal"] == "addon"
        await ws.send(json.dumps({"type": "list_projects"}))
        listing = json.loads(await ws.recv())

    assert listing["type"] == "projects_list"
    assert [entry["name"] for entry in listing["projects"] if entry["home"]] == ["home"]


async def test_trigger_in_home_workspace_needs_no_working_directory(server, home_workspace):
    entry = await _home_entry(server)
    await _ask(server, {"type": "install_packs", "project_id": entry["id"], "packs": []})
    pipeline_yaml = home_workspace / ".artalized" / "pipelines" / "greet.yaml"
    pipeline_yaml.write_text(
        "pipeline:\n  id: greet\n  nodes:\n    trigger:\n      type: start\n      run_lane: main\n"
    )
    record = server._registry.register(str(home_workspace), ".artalized/pipelines/greet.yaml")

    reply = await _ask(server, {"type": "trigger_pipeline", "pipeline_id": record.id})

    assert reply["type"] == "pipeline_triggered", reply
    states = server._run_monitor.list_pipeline_run_states(record.id)
    assert len(states) == 1
    assert states[0]["id"] == reply["run_id"]
    assert server._registry.get(record.id).workspace_path == str(home_workspace)


async def test_rename_and_remove_of_the_home_project_are_immutable(server, home_workspace):
    entry = await _home_entry(server)

    renamed = await _ask(
        server, {"type": "rename_project", "project_id": entry["id"], "name": "mine"}
    )
    removed = await _ask(server, {"type": "remove_project", "project_id": entry["id"]})

    for reply in (renamed, removed):
        assert reply["type"] == "error"
        assert reply["code"] == "home_project_immutable"
        assert reply["field"] == "project_id"
    unchanged = await _home_entry(server)
    assert (unchanged["id"], unchanged["name"], unchanged["workspace_path"]) == (
        entry["id"],
        "home",
        str(home_workspace),
    )
