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

"""A pack ships a second build of the pipelines whose units depend on a workspace setting, and the
resolver picks it from the workspace config without the caller naming it (REQ-EXTENSION-133 AC-002).

The fixture pack declares a `no-remote` build selected by `git.remote_provider: none`, ships the
default and the build of `deploys`, and declares the build of `bootstrap` waiting.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline.pack_resolution import (
    PACK_SOURCE_ENV_VAR,
    PackBuildWaitingError,
    declared_pipeline_pack,
    pack_of_pipeline_path,
    resolve_pack_address,
    resolve_pack_file,
    resolve_pipeline_reference,
    selected_pack_build,
)

PACK = "fixture-pack"
WAITING_REASON = "waits on the upstream requirement UP-1"


@pytest.fixture
def pack_root(tmp_path: Path, monkeypatch) -> Path:
    source = tmp_path / "platform" / "packs"
    root = source / PACK
    (root / "pipelines").mkdir(parents=True)
    (root / "builds" / "no-remote" / "pipelines").mkdir(parents=True)
    (root / "bindings").mkdir()
    (root / "builds" / "no-remote" / "bindings").mkdir()
    for path in (
        root / "pipelines" / "deploys.yaml",
        root / "pipelines" / "bootstrap.yaml",
        root / "pipelines" / "plain.yaml",
    ):
        path.write_text("default\n")
    (root / "builds" / "no-remote" / "pipelines" / "deploys.yaml").write_text("no-remote\n")
    (root / "bindings" / "deploys.default.binding.yaml").write_text("default binding\n")
    (root / "builds" / "no-remote" / "bindings" / "deploys.default.binding.yaml").write_text(
        "no-remote binding\n"
    )
    (root / "manifest.json").write_text(
        json.dumps(
            {
                "name": PACK,
                "config_sources": {
                    "files": [
                        {"file": ".artalized/fixture/config.json", "scope": "project"},
                        {"file": ".artalized/fixture/user-config.json", "scope": "user"},
                    ]
                },
                "builds": {
                    "no-remote": {
                        "setting": "git.remote_provider",
                        "value": "none",
                        "pipelines": ["deploys"],
                        "waiting": {"bootstrap": WAITING_REASON},
                    }
                },
            }
        )
    )
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(source))
    return root


def _workspace(tmp_path: Path, config: dict | None = None, user_config: dict | None = None) -> Path:
    workspace = tmp_path / "workspace"
    (workspace / ".artalized" / "fixture").mkdir(parents=True, exist_ok=True)
    if config is not None:
        (workspace / ".artalized" / "fixture" / "config.json").write_text(json.dumps(config))
    if user_config is not None:
        (workspace / ".artalized" / "fixture" / "user-config.json").write_text(
            json.dumps(user_config)
        )
    return workspace


NO_REMOTE = {"git": {"remote_provider": "none"}}


def test_a_no_remote_workspace_resolves_the_no_remote_build(pack_root, tmp_path):
    workspace = _workspace(tmp_path, NO_REMOTE)

    for reference in ("deploys", f"{PACK}:deploys"):
        resolution = resolve_pipeline_reference(workspace, reference)
        assert resolution is not None
        assert resolution.path == pack_root / "builds" / "no-remote" / "pipelines" / "deploys.yaml"
        assert resolution.pack == PACK


@pytest.mark.parametrize(
    "config",
    [None, {}, {"git": {"remote_provider": "github"}}, {"git": {}}],
    ids=["no config file", "empty config", "github", "provider unset"],
)
def test_any_other_workspace_resolves_the_default_build(pack_root, tmp_path, config):
    workspace = _workspace(tmp_path, config)

    resolution = resolve_pipeline_reference(workspace, f"{PACK}:deploys")

    assert resolution is not None
    assert resolution.path == pack_root / "pipelines" / "deploys.yaml"


def test_the_user_config_overrides_the_project_config(pack_root, tmp_path):
    workspace = _workspace(
        tmp_path, {"git": {"remote_provider": "github"}}, {"git": {"remote_provider": "none"}}
    )

    assert selected_pack_build(workspace, pack_root).name == "no-remote"


def test_a_pipeline_the_build_does_not_cover_keeps_the_default_in_a_no_remote_workspace(
    pack_root, tmp_path
):
    resolution = resolve_pipeline_reference(_workspace(tmp_path, NO_REMOTE), f"{PACK}:plain")

    assert resolution is not None
    assert resolution.path == pack_root / "pipelines" / "plain.yaml"


@pytest.mark.parametrize("reference", ["bootstrap", f"{PACK}:bootstrap"])
def test_a_waiting_build_is_refused_by_name_and_never_falls_back_to_the_default(
    pack_root, tmp_path, reference
):
    with pytest.raises(PackBuildWaitingError) as refusal:
        resolve_pipeline_reference(_workspace(tmp_path, NO_REMOTE), reference)

    message = str(refusal.value)
    assert "no-remote" in message
    assert "bootstrap" in message
    assert WAITING_REASON in message


def test_a_waiting_pipeline_still_resolves_to_its_default_build_elsewhere(pack_root, tmp_path):
    resolution = resolve_pipeline_reference(_workspace(tmp_path, {}), f"{PACK}:bootstrap")

    assert resolution is not None
    assert resolution.path == pack_root / "pipelines" / "bootstrap.yaml"


def test_a_registration_address_resolves_to_the_build_the_workspace_selects(pack_root, tmp_path):
    address = f"{PACK}:pipelines/deploys.yaml"

    assert (
        resolve_pack_address(_workspace(tmp_path, NO_REMOTE), address)
        == pack_root / "builds" / "no-remote" / "pipelines" / "deploys.yaml"
    )
    assert resolve_pack_address(_workspace(tmp_path, {}), address) == (
        pack_root / "pipelines" / "deploys.yaml"
    )


def test_a_waiting_pipeline_address_does_not_resolve_to_the_default_build(pack_root, tmp_path):
    assert (
        resolve_pack_address(_workspace(tmp_path, NO_REMOTE), f"{PACK}:pipelines/bootstrap.yaml")
        is None
    )


def test_the_binding_of_the_selected_build_answers(pack_root, tmp_path):
    binding = resolve_pack_file(
        _workspace(tmp_path, NO_REMOTE), PACK, "bindings", "deploys.default.binding.yaml"
    )

    assert binding is not None
    assert binding.read_text() == "no-remote binding\n"


def test_a_build_file_belongs_to_its_pack(pack_root, tmp_path):
    build_file = pack_root / "builds" / "no-remote" / "pipelines" / "deploys.yaml"

    assert pack_of_pipeline_path(_workspace(tmp_path, NO_REMOTE), build_file) == PACK
    with declared_pipeline_pack(_workspace(tmp_path, NO_REMOTE), build_file, PACK):
        assert pack_of_pipeline_path(_workspace(tmp_path, NO_REMOTE), build_file) == PACK


def test_an_edited_config_is_read_again(pack_root, tmp_path):
    workspace = _workspace(tmp_path, {})
    assert selected_pack_build(workspace, pack_root) is None

    config_path = workspace / ".artalized" / "fixture" / "config.json"
    config_path.write_text(json.dumps(NO_REMOTE))
    config_path.touch()

    assert selected_pack_build(workspace, pack_root).name == "no-remote"


def test_deploying_a_pack_carries_its_build_overlay(tmp_path):
    from artalized_pipeline.deploy import deploy_pack

    source = tmp_path / "repo" / "packs" / PACK
    (source / "pipelines").mkdir(parents=True)
    build = source / "builds" / "no-remote"
    (build / "pipelines").mkdir(parents=True)
    (build / "bindings").mkdir()
    (source / "manifest.json").write_text(json.dumps({"name": PACK, "version": "0.1.0"}))
    (source / "pipelines" / "deploys.yaml").write_text("default\n")
    (build / "pipelines" / "deploys.yaml").write_text("no-remote\n")
    (build / "pipelines" / "deploys.sessions.json").write_text("{}\n")
    (build / "pipelines" / "deploys.context.md").write_text("context\n")
    (build / "bindings" / "deploys.default.binding.yaml").write_text("binding\n")
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    deploy_pack(tmp_path / "repo", PACK, workspace)

    deployed = workspace / ".artalized" / "packs-fetched" / PACK / "builds" / "no-remote"
    assert (deployed / "pipelines" / "deploys.yaml").read_text() == "no-remote\n"
    assert (deployed / "pipelines" / "deploys.context.md").is_file()
    assert (deployed / "bindings" / "deploys.default.binding.yaml").is_file()
    assert not (deployed / "pipelines" / "deploys.sessions.json").exists()


def test_a_pack_declaring_config_sources_selects_its_build_from_those_files_only(
    pack_root, tmp_path
):
    """REQ-PIPELINE-141: the build setting is a key in the declared files; a file outside the
    declaration is not read."""
    manifest = json.loads((pack_root / "manifest.json").read_text())
    manifest["config_sources"] = {
        "files": [".tool/config.json"],
        "settings": {"build_remote": {"key": "git.remote_provider"}},
    }
    (pack_root / "manifest.json").write_text(json.dumps(manifest))
    workspace = _workspace(tmp_path, NO_REMOTE)  # an undeclared file holds the value

    assert selected_pack_build(workspace, pack_root) is None

    (workspace / ".tool").mkdir()
    (workspace / ".tool" / "config.json").write_text(json.dumps(NO_REMOTE))

    assert selected_pack_build(workspace, pack_root).name == "no-remote"


def test_a_pack_stating_a_conditional_layering_selects_its_build_the_way_the_run_resolves_it(
    pack_root, tmp_path
):
    """REQ-PIPELINE-141: a personal file a condition leaves out never selects the build."""
    manifest = json.loads((pack_root / "manifest.json").read_text())
    manifest["config_sources"] = {
        "files": [
            ".tool/config.json",
            {
                "file": ".tool/user.json",
                "conditions": [
                    {
                        "key": "footprint",
                        "op": "!=",
                        "literal": "shared",
                        "operand_files": [".tool/config.json"],
                        "absent_value": "local",
                    }
                ],
            },
        ],
        "settings": {"build_remote": {"key": "git.remote_provider"}},
    }
    (pack_root / "manifest.json").write_text(json.dumps(manifest))
    workspace = _workspace(tmp_path)
    (workspace / ".tool").mkdir()
    (workspace / ".tool" / "user.json").write_text(json.dumps(NO_REMOTE))

    assert selected_pack_build(workspace, pack_root).name == "no-remote"  # footprint reads `local`

    (workspace / ".tool" / "config.json").write_text(json.dumps({"footprint": "shared"}))

    assert selected_pack_build(workspace, pack_root) is None


def test_a_pack_stating_locations_selects_its_build_from_the_in_tree_file_of_the_selected_set(
    pack_root, tmp_path
):
    """REQ-PIPELINE-141: build selection follows the location selector and never runs a find command."""
    manifest = json.loads((pack_root / "manifest.json").read_text())
    manifest["config_sources"] = {
        "files": [
            ".tool/config.json",
            {
                "file": ".tool/user.json",
                "locations": [
                    {"footprint": "none", "path": ".tool/user.json", "kind": "in-tree", "order": 1},
                    {
                        "footprint": "none",
                        "path": "~/.tool/<repo-key>/user.json",
                        "kind": "companion",
                        "order": 2,
                        "find": "exit 9",
                    },
                ],
            },
        ],
        "location_selector": {
            "key": "footprint",
            "operand_files": [".tool/config.json"],
            "absent_value": "local",
        },
        "settings": {"build_remote": {"key": "git.remote_provider"}},
    }
    (pack_root / "manifest.json").write_text(json.dumps(manifest))
    workspace = _workspace(tmp_path)
    (workspace / ".tool").mkdir()
    (workspace / ".tool" / "user.json").write_text(json.dumps(NO_REMOTE))

    assert selected_pack_build(workspace, pack_root) is None  # `local` declares no location

    (workspace / ".tool" / "config.json").write_text(json.dumps({"footprint": "none"}))

    assert selected_pack_build(workspace, pack_root).name == "no-remote"
