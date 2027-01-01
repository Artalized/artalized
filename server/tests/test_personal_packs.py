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

"""REQ-PACK-022: a personal pack source makes the operator's pipelines available everywhere.

Every test runs the real `Server` under a per-test operator HOME, a per-test platform
pack source and a per-test personal pack source, so neither the developer's real
`~/.artalized/packs` nor the repository's own `packs/` is ever read.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server import __main__ as server_main
from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import (
    PACK_SOURCE_ENV_VAR,
    PERSONAL_PACK_SOURCE_ENV_VAR,
    PackResolutionError,
)
from artalized_server.packs import list_resolvable_pack_names, list_resolvable_packs
from artalized_server.server_config import (
    ServerConfig,
    ServerConfigError,
    load_server_config,
)
from artalized_server.state import Project
from artalized_server.store import SQLiteStateStore
from artalized_server.workspace_deployer import SubprocessWorkspaceDeployer

PIPELINE_BODY = (
    "pipeline:\n  id: commit\n  description: Commit.\n  keywords: [commit]\n"
    "  nodes:\n    begin:\n      type: start\n"
)


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _RecordingDeployer:
    """Creates the minimal workspace layout `base_deploy` would, and installs nothing."""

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


def _write(path: Path, body: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _personal_pack(source: Path, name: str, pipeline: str = "commit") -> Path:
    _write(source / name / "manifest.json", json.dumps({"name": name, "version": "0.1.0"}))
    _write(source / name / "pipelines" / f"{pipeline}.yaml", PIPELINE_BODY)
    return source / name


def _tree(root: Path) -> set[str]:
    return {str(path.relative_to(root)) for path in root.rglob("*")} if root.exists() else set()


@pytest.fixture
def operator_home(tmp_path: Path, monkeypatch) -> Path:
    home = tmp_path / "operator-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home


@pytest.fixture
def platform(tmp_path: Path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_source


@pytest.fixture
def personal(tmp_path: Path, monkeypatch) -> Path:
    source = tmp_path / "personal-packs"
    source.mkdir()
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(source))
    return source


def _new_server(tmp_path: Path) -> Server:
    return Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_RecordingDeployer(),
        verifier=_FakeVerifier(),
    )


async def _ask(running: Server, message: dict) -> dict:
    port = running._api._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def _add_project(running: Server, tmp_path: Path, name: str) -> dict:
    workspace = tmp_path / name
    workspace.mkdir()
    reply = await _ask(
        running,
        {"type": "add_project", "name": name, "workspace_path": str(workspace), "packs": []},
    )
    assert reply["type"] == "project_added", reply
    return reply


async def _pipelines_of(running: Server, project_id: str) -> list[dict]:
    reply = await _ask(running, {"type": "list_pipelines", "project_id": project_id})
    assert reply["type"] == "pipelines_list", reply
    return reply["pipelines"]


async def _packs_of(running: Server, workspace: str) -> dict[str, dict]:
    reply = await _ask(running, {"type": "list_installed_packs", "workspace": workspace})
    assert reply["type"] == "installed_packs_list", reply
    return {entry["name"]: entry for entry in reply["packs"]}


class TestEveryProjectGetsThePersonalPack:
    async def test_a_registered_project_lists_and_registers_the_pack_with_nothing_written(
        self, tmp_path, operator_home, platform, personal
    ):
        _personal_pack(personal, "commit-style")
        running = _new_server(tmp_path)
        await running.start()
        try:
            snapshots_before = {}
            added = []
            for name in ("alpha", "beta"):
                (tmp_path / name).mkdir()
                snapshots_before[name] = _tree(tmp_path / name)
                reply = await _ask(
                    running,
                    {
                        "type": "add_project",
                        "name": name,
                        "workspace_path": str(tmp_path / name),
                        "packs": [],
                    },
                )
                assert reply["type"] == "project_added", reply
                added.append(reply)

            for reply in added:
                packs = await _packs_of(running, reply["workspace_path"])
                assert packs["commit-style"]["provenance"] == "personal"
                assert packs["commit-style"]["pipelines_shipped"] == 1
                assert packs["commit-style"]["pipelines_registered"] == 1
                pipelines = await _pipelines_of(running, reply["id"])
                assert [p["pipeline_config"] for p in pipelines] == [
                    "commit-style:pipelines/commit.yaml"
                ]
                assert pipelines[0]["provenance"] == "personal"
                assert pipelines[0]["name"] == "commit"
        finally:
            await running.stop()

        for name in ("alpha", "beta"):
            written = _tree(tmp_path / name) - snapshots_before[name]
            assert not [path for path in written if "commit-style" in path], written
            assert not (tmp_path / name / ".artalized" / "packs").exists()
            assert not (tmp_path / name / ".artalized" / "packs-fetched").exists()

    async def test_the_home_project_is_reconciled_at_server_start(
        self, tmp_path, operator_home, platform, personal
    ):
        _personal_pack(personal, "commit-style")
        running = _new_server(tmp_path)
        await running.start()
        try:
            projects = (await _ask(running, {"type": "list_projects"}))["projects"]
            home = next(entry for entry in projects if entry["home"])
            pipelines = await _pipelines_of(running, home["id"])
        finally:
            await running.stop()

        assert [p["pipeline_config"] for p in pipelines] == ["commit-style:pipelines/commit.yaml"]
        assert not Path(home["workspace_path"]).exists()

    async def test_a_pack_added_while_running_appears_after_the_next_start_and_removal_retires_it(
        self, tmp_path, operator_home, platform, personal
    ):
        running = _new_server(tmp_path)
        await running.start()
        try:
            project = await _add_project(running, tmp_path, "alpha")
            assert await _pipelines_of(running, project["id"]) == []
            _personal_pack(personal, "commit-style")
            assert await _pipelines_of(running, project["id"]) == []
        finally:
            await running.stop()

        restarted = _new_server(tmp_path)
        await restarted.start()
        try:
            listed = await _pipelines_of(restarted, project["id"])
            assert [p["pipeline_config"] for p in listed] == ["commit-style:pipelines/commit.yaml"]
        finally:
            await restarted.stop()

        for leftover in (personal / "commit-style").rglob("*"):
            if leftover.is_file():
                leftover.unlink()
        (personal / "commit-style" / "pipelines").rmdir()
        (personal / "commit-style").rmdir()

        third = _new_server(tmp_path)
        await third.start()
        try:
            assert await _pipelines_of(third, project["id"]) == []
        finally:
            await third.stop()

    async def test_a_personal_pack_without_a_readable_manifest_is_skipped_not_fatal(
        self, tmp_path, operator_home, platform, personal
    ):
        _write(personal / "broken" / "pipelines" / "commit.yaml", PIPELINE_BODY)
        running = _new_server(tmp_path)
        await running.start()
        try:
            project = await _add_project(running, tmp_path, "alpha")
            assert await _pipelines_of(running, project["id"]) == []
        finally:
            await running.stop()

    async def test_a_project_pack_of_the_same_name_wins_for_that_project_only(
        self, tmp_path, operator_home, platform, personal
    ):
        _personal_pack(personal, "shared", pipeline="from-personal")
        running = _new_server(tmp_path)
        await running.start()
        try:
            plain = await _add_project(running, tmp_path, "plain")
            own = await _add_project(running, tmp_path, "own")
            own_pack = tmp_path / "own" / ".artalized" / "packs" / "shared"
            _write(own_pack / "manifest.json", json.dumps({"name": "shared"}))
            _write(own_pack / "pipelines" / "from-project.yaml", PIPELINE_BODY)

            plain_packs = await _packs_of(running, plain["workspace_path"])
            own_packs = await _packs_of(running, own["workspace_path"])
        finally:
            await running.stop()

        assert plain_packs["shared"]["provenance"] == "personal"
        assert own_packs["shared"]["provenance"] == "authored"


class TestStartupRefusals:
    async def test_a_source_inside_a_registered_projects_workspace_refuses_to_start(
        self, tmp_path, operator_home, platform, monkeypatch
    ):
        running = _new_server(tmp_path)
        await running.start()
        project = await _add_project(running, tmp_path, "alpha")
        await running.stop()

        inside = Path(project["workspace_path"]) / "my-packs"
        inside.mkdir()
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(inside))
        restarted = _new_server(tmp_path)

        with pytest.raises(PackResolutionError) as refusal:
            await restarted.start()

        assert str(inside) in str(refusal.value)
        assert project["workspace_path"] in str(refusal.value)

    async def test_a_source_inside_the_home_projects_workspace_refuses_to_start(
        self, tmp_path, operator_home, platform, monkeypatch
    ):
        inside = operator_home / ".artalized" / "home" / "workspace" / "packs"
        inside.mkdir(parents=True)
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(inside))
        running = _new_server(tmp_path)

        with pytest.raises(PackResolutionError) as refusal:
            await running.start()

        assert str(inside) in str(refusal.value)

    async def test_a_legacy_project_at_the_operator_home_refuses_to_start_under_the_default_source(
        self, tmp_path, operator_home, platform, monkeypatch
    ):
        monkeypatch.delenv(PERSONAL_PACK_SOURCE_ENV_VAR, raising=False)
        store = SQLiteStateStore(db_path=tmp_path / "state.db")
        store.open()
        store.save_project(Project.new(name="legacy", workspace_path=str(operator_home)))
        store.close()
        running = _new_server(tmp_path)

        with pytest.raises(PackResolutionError) as refusal:
            await running.start()

        assert str(operator_home / ".artalized" / "packs") in str(refusal.value)
        assert str(operator_home) in str(refusal.value)

    async def test_registering_a_project_that_contains_the_source_is_refused(
        self, tmp_path, operator_home, platform, monkeypatch
    ):
        workspace = tmp_path / "everything"
        source = workspace / "my-packs"
        source.mkdir(parents=True)
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(source))
        running = _new_server(tmp_path)
        await running.start()
        try:
            reply = await _ask(
                running,
                {
                    "type": "add_project",
                    "name": "everything",
                    "workspace_path": str(workspace),
                    "packs": [],
                },
            )
        finally:
            await running.stop()

        assert reply["type"] == "error"
        assert reply["code"] == "personal_pack_source_inside_workspace"
        assert str(source) in reply["message"]

    def test_a_personal_pack_named_like_a_first_party_pack_refuses_to_start_naming_both(
        self, tmp_path, operator_home, platform, personal, monkeypatch, capsys
    ):
        _write(platform / "git-ops" / "manifest.json", "{}")
        _personal_pack(personal, "git-ops")

        with pytest.raises(SystemExit) as exit_info:
            server_main._resolve_personal_pack_source_or_exit(ServerConfig())

        assert exit_info.value.code == 2
        message = capsys.readouterr().err
        assert str(personal / "git-ops") in message
        assert str(platform / "git-ops") in message


class TestConfiguration:
    def test_the_environment_wins_over_server_json_over_the_default(
        self, tmp_path, operator_home, platform, monkeypatch
    ):
        configured = tmp_path / "configured"
        config = ServerConfig(personal_pack_source=configured)
        # Set then delete, so the monkeypatch records the variable and removes what
        # the function under test exports once the test ends.
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, "placeholder")
        monkeypatch.delenv(PERSONAL_PACK_SOURCE_ENV_VAR)

        server_main._resolve_personal_pack_source_or_exit(config)
        assert Path(server_main.os.environ[PERSONAL_PACK_SOURCE_ENV_VAR]) == configured

        explicit = tmp_path / "explicit"
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(explicit))
        server_main._resolve_personal_pack_source_or_exit(config)
        assert Path(server_main.os.environ[PERSONAL_PACK_SOURCE_ENV_VAR]) == explicit

        monkeypatch.delenv(PERSONAL_PACK_SOURCE_ENV_VAR)
        server_main._resolve_personal_pack_source_or_exit(ServerConfig())
        assert Path(server_main.os.environ[PERSONAL_PACK_SOURCE_ENV_VAR]) == (
            operator_home / ".artalized" / "packs"
        )

    def test_server_json_carries_the_key_as_an_absolute_path(self, tmp_path):
        config_path = _write(
            tmp_path / "server.json", json.dumps({"personal_pack_source": "~/my-packs"})
        )

        loaded = load_server_config(config_path)

        assert loaded.personal_pack_source == Path("~/my-packs").expanduser()

    @pytest.mark.parametrize("value", ["relative/path", "", 7])
    def test_server_json_refuses_an_unusable_value(self, tmp_path, value):
        config_path = _write(tmp_path / "server.json", json.dumps({"personal_pack_source": value}))

        with pytest.raises(ServerConfigError, match="personal_pack_source"):
            load_server_config(config_path)


class TestListings:
    def test_resolvable_packs_carry_each_layers_provenance(
        self, tmp_path, operator_home, platform, personal
    ):
        workspace = tmp_path / "ws"
        _write(workspace / ".artalized" / "packs" / "own" / "manifest.json", '{"name": "own"}')
        _write(
            workspace / ".artalized" / "packs-fetched" / "fetched" / "manifest.json",
            '{"name": "fetched"}',
        )
        _write(platform / "shipped" / "manifest.json", '{"name": "shipped"}')
        _personal_pack(personal, "mine")

        provenance = {
            entry["name"]: entry["provenance"] for entry in list_resolvable_packs(workspace)
        }

        assert provenance == {
            "own": "authored",
            "fetched": "fetched",
            "shipped": "first_party",
            "mine": "personal",
        }
        assert "mine" in list_resolvable_pack_names(workspace)


class TestInstallNamesNothingForAPersonalPack:
    def test_naming_a_personal_pack_runs_no_install_and_writes_nothing(
        self, tmp_path, operator_home, platform, personal, monkeypatch
    ):
        _personal_pack(personal, "commit-style")
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
        commands: list[list[str]] = []
        monkeypatch.setattr(
            SubprocessWorkspaceDeployer,
            "_run",
            lambda self, argv, **kwargs: commands.append(argv),
        )
        before = _tree(workspace)

        returned = deployer.install_packs(workspace, ["commit-style"])

        assert returned == ["commit-style"]
        assert commands == []
        assert _tree(workspace) == before

    def test_a_project_that_declares_the_pack_still_installs_its_own_copy(
        self, tmp_path, operator_home, platform, personal, monkeypatch
    ):
        _personal_pack(personal, "commit-style")
        workspace = tmp_path / "ws"
        _write(
            workspace / ".artalized" / "dependencies.json",
            json.dumps({"packs": [{"name": "commit-style", "git": "https://example.com/x.git"}]}),
        )
        deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)
        commands: list[list[str]] = []
        monkeypatch.setattr(
            SubprocessWorkspaceDeployer,
            "_run",
            lambda self, argv, **kwargs: commands.append(argv),
        )

        deployer.install_packs(workspace, ["commit-style"])

        assert len(commands) == 1
        assert "commit-style" in commands[0]
