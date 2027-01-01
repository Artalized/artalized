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

"""REQ-CLI-032: the server keeps the project's generated assistant skill in step with its catalog.

The real `Server` runs under a per-test operator HOME, platform pack source and personal pack
source, so neither the developer's packs nor the repository's own are read. Every test observes
the file the server wrote, and the `list_pipelines` payload it was built from.
"""

import json
import subprocess
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.agent_skill import (
    catalog_fingerprint,
    catalog_from_pipelines,
    fingerprint_in_skill,
    skill_path,
    supervision_skill_path,
)
from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR, PERSONAL_PACK_SOURCE_ENV_VAR


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _Deployer:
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
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        return []

    def ensure_local_exclude(self, path: Path) -> None:
        return None

    def tracked_artalized_files(self, path: Path) -> list[str]:
        return []


LAUNCHABLE = """pipeline:
  id: {name}
  pack: {pack}
  description: {description}
  keywords:
    - {name} keyword
  inputs:
    note:
      type: text
      label: Note
      source: external
      default: ""
    branch:
      type: text
      label: Branch
      source: external
    answer:
      type: text
      label: Answer
      source: hitl
      hitl_node: ask
  nodes:
    begin:
      type: start
    ask:
      type: review
"""

BARE = "pipeline:\n  id: {name}\n  pack: {pack}\n  nodes:\n    begin:\n      type: start\n"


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
async def running(tmp_path: Path):
    server = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_Deployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    yield server
    await server.stop()


def _write(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _authored_pack(workspace: Path, pack: str, pipelines: dict[str, str]) -> None:
    pack_dir = workspace / ".artalized" / "packs" / pack
    _write(pack_dir / "manifest.json", json.dumps({"name": pack, "version": "0.1.0"}))
    for name, body in pipelines.items():
        _write(pack_dir / "pipelines" / f"{name}.yaml", body)


def _launchable(pack: str, name: str, description: str = "Does the thing.") -> str:
    return LAUNCHABLE.format(pack=pack, name=name, description=description)


async def _ask(running: Server, message: dict) -> dict:
    port = running._api._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def _add_project(running: Server, workspace: Path, **extra: object) -> dict:
    reply = await _ask(
        running,
        {"type": "add_project", "name": workspace.name, "workspace_path": str(workspace), **extra},
    )
    assert reply["type"] == "project_added", reply
    return reply


def _workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "ws"
    (workspace / ".git").mkdir(parents=True)
    return workspace


def _fingerprint(workspace: Path) -> str | None:
    destination = skill_path(workspace)
    return fingerprint_in_skill(destination.read_text()) if destination.is_file() else None


async def test_list_pipelines_carries_the_catalog_facts_only_when_asked(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})
    project = await _add_project(running, workspace)

    plain = await _ask(running, {"type": "list_pipelines", "project_id": project["id"]})
    rich = await _ask(
        running, {"type": "list_pipelines", "project_id": project["id"], "catalog": True}
    )

    assert "description" not in plain["pipelines"][0]
    [entry] = rich["pipelines"]
    assert entry["description"] == "Does the thing."
    assert entry["keywords"] == ["probe keyword"]
    assert entry["inputs"] == [
        {"name": "note", "required": False},
        {"name": "branch", "required": True},
    ]
    assert entry["can_stop_at_gate"] is True


async def test_add_project_writes_the_skill_from_the_same_payload(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(
        workspace,
        "mine",
        {
            "probe": _launchable("mine", "probe"),
            "hidden": _launchable("mine", "hidden").replace(
                "  description", "  user_invocable: false\n  description"
            ),
        },
    )

    project = await _add_project(running, workspace)

    text = skill_path(workspace).read_text()
    assert "- `mine:probe` - Does the thing." in text
    assert "mine:hidden" not in text
    rich = await _ask(
        running, {"type": "list_pipelines", "project_id": project["id"], "catalog": True}
    )
    assert _fingerprint(workspace) == catalog_fingerprint(catalog_from_pipelines(rich["pipelines"]))


async def test_the_regenerated_skill_carries_the_continue_command(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})

    await _add_project(running, workspace)

    text = skill_path(workspace).read_text()
    assert "artalized runs continue <run-id>" in text
    assert "--accept-workspace-changes" in text


async def test_install_packs_rewrites_the_skill_with_a_new_fingerprint(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})
    project = await _add_project(running, workspace)
    before = _fingerprint(workspace)

    _authored_pack(
        workspace,
        "mine",
        {"probe": _launchable("mine", "probe"), "added": _launchable("mine", "added")},
    )
    reply = await _ask(
        running, {"type": "install_packs", "project_id": project["id"], "packs": ["mine"]}
    )

    assert reply["type"] == "packs_installed", reply
    assert "mine:added" in skill_path(workspace).read_text()
    assert _fingerprint(workspace) not in (None, before)


async def test_a_dropped_pipeline_leaves_the_skill_on_the_next_reconcile(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(
        workspace,
        "mine",
        {"probe": _launchable("mine", "probe"), "gone": _launchable("mine", "gone")},
    )
    project = await _add_project(running, workspace)
    assert "mine:gone" in skill_path(workspace).read_text()

    (workspace / ".artalized" / "packs" / "mine" / "pipelines" / "gone.yaml").unlink()
    await _ask(running, {"type": "install_packs", "project_id": project["id"], "packs": ["mine"]})

    assert "mine:gone" not in skill_path(workspace).read_text()


async def test_registering_a_user_pipeline_rewrites_the_skill(tmp_path, running):
    workspace = _workspace(tmp_path)
    await _add_project(running, workspace)
    _write(
        workspace / ".artalized" / "pipelines" / "plain.yaml", BARE.format(pack="x", name="plain")
    )

    reply = await _ask(
        running,
        {
            "type": "register_pipeline",
            "workspace": str(workspace.resolve()),
            "pipeline_config": ".artalized/pipelines/plain.yaml",
        },
    )

    assert reply["type"] == "pipeline_registered", reply
    assert "- `plain`" in skill_path(workspace).read_text()


async def test_removing_a_pack_regenerates_the_skill(tmp_path, running):
    workspace = _workspace(tmp_path)
    project = await _add_project(running, workspace)
    fetched = workspace / ".artalized" / "packs-fetched" / "empty"
    _write(fetched / "manifest.json", json.dumps({"name": "empty", "version": "0.1.0"}))
    skill_path(workspace).unlink()

    reply = await _ask(
        running, {"type": "remove_pack", "project_id": project["id"], "pack": "empty"}
    )

    assert reply["type"] == "pack_removed", reply
    assert skill_path(workspace).is_file()


async def test_unchanged_catalog_regenerates_a_byte_identical_file(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})
    project = await _add_project(running, workspace)
    first = skill_path(workspace).read_bytes()

    await _ask(running, {"type": "install_packs", "project_id": project["id"], "packs": ["mine"]})

    assert skill_path(workspace).read_bytes() == first


async def test_a_regeneration_failure_never_fails_the_catalog_change(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})
    blocker = workspace / ".claude"
    blocker.write_text("a file where the skill directory must go")

    reply = await _add_project(running, workspace)

    assert reply["pipelines_registered"] == 1
    assert reply["pipeline_errors"] == []


async def test_pack_registration_rejects_a_launchable_pipeline_without_metadata_and_names_it(
    tmp_path, running
):
    workspace = _workspace(tmp_path)
    _authored_pack(
        workspace,
        "mine",
        {"good": _launchable("mine", "good"), "bare": BARE.format(pack="mine", name="bare")},
    )

    reply = await _add_project(running, workspace)

    assert reply["pipelines_registered"] == 1
    [error] = reply["pipeline_errors"]
    assert error["pack"] == "mine"
    assert error["pipeline"] == "bare.yaml"
    assert "description" in error["reason"] and "keywords" in error["reason"]
    assert "mine:bare" not in skill_path(workspace).read_text()


@pytest.mark.parametrize("ignore_mode", ["local-exclude"])
async def test_a_project_that_ignores_artalized_also_excludes_the_skill(
    tmp_path, running, ignore_mode
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    subprocess.run(["git", "-C", str(workspace), "init", "-q"], check=True)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})

    await _add_project(running, workspace, ignore_mode=ignore_mode)

    exclude = (workspace / ".git" / "info" / "exclude").read_text()
    assert ".claude/skills/artalized/SKILL.md" in exclude.splitlines()
    status = subprocess.run(
        ["git", "-C", str(workspace), "status", "--porcelain", "--", ".claude"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert status.strip() == ""


async def test_the_supervision_skill_is_regenerated_beside_the_launch_skill(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(
        workspace,
        "artalized",
        {
            "pipeline-supervisor": _launchable("artalized", "pipeline-supervisor"),
            "probe": _launchable("artalized", "probe"),
        },
    )

    project = await _add_project(running, workspace)

    assert "artalized:pipeline-supervisor" in skill_path(workspace).read_text()
    supervision = supervision_skill_path(workspace)
    assert supervision.is_file()
    assert "artalized-supervise" in supervision.read_text()

    (
        workspace / ".artalized" / "packs" / "artalized" / "pipelines" / "pipeline-supervisor.yaml"
    ).unlink()
    await _ask(
        running, {"type": "install_packs", "project_id": project["id"], "packs": ["artalized"]}
    )

    assert skill_path(workspace).is_file()
    assert not supervision.exists()


async def test_no_supervision_skill_is_written_without_the_supervision_pipeline(tmp_path, running):
    workspace = _workspace(tmp_path)
    _authored_pack(workspace, "mine", {"probe": _launchable("mine", "probe")})

    await _add_project(running, workspace)

    assert skill_path(workspace).is_file()
    assert not supervision_skill_path(workspace).exists()


async def test_the_supervision_skill_is_excluded_from_git_for_a_non_tracked_project(
    tmp_path, running
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    subprocess.run(["git", "-C", str(workspace), "init", "-q"], check=True)
    _authored_pack(
        workspace,
        "artalized",
        {"pipeline-supervisor": _launchable("artalized", "pipeline-supervisor")},
    )

    await _add_project(running, workspace, ignore_mode="local-exclude")

    exclude = (workspace / ".git" / "info" / "exclude").read_text()
    assert ".claude/skills/artalized-supervise/SKILL.md" in exclude.splitlines()
