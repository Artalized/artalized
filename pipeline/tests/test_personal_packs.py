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

"""The personal pack source is one more resolution layer (REQ-PACK-022).

A pack kept once in the operator's personal source resolves in every workspace
with no install, ranks after the workspace's own layers and before the platform,
and shadows whole-pack, never file by file.
"""

from pathlib import Path

import pytest

from artalized_pipeline.pack_resolution import (
    AUTHORED_PACK_SOURCE_ENV_VAR,
    PACK_SOURCE_ENV_VAR,
    PERSONAL_PACK_SOURCE_ENV_VAR,
    PackResolutionError,
    list_pack_names,
    list_personal_pack_names,
    pack_of_pipeline_path,
    pack_provenance,
    pack_read_grants,
    pack_roots,
    personal_pack_root,
    personal_pack_source,
    platform_read_root,
    resolve_pack_file,
    resolve_pack_revision,
    shadowed_personal_packs,
    validate_personal_packs,
)


def _write(path: Path, body: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


@pytest.fixture
def platform(tmp_path: Path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    monkeypatch.delenv(AUTHORED_PACK_SOURCE_ENV_VAR, raising=False)
    return pack_source


@pytest.fixture
def personal(tmp_path: Path, monkeypatch) -> Path:
    source = tmp_path / "personal-packs"
    source.mkdir()
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(source))
    return source


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    workspace_root = tmp_path / "ws"
    (workspace_root / ".artalized").mkdir(parents=True)
    return workspace_root


class TestTheSourceLocation:
    def test_the_default_is_derived_from_the_home_directory_at_call_time(
        self, tmp_path: Path, monkeypatch
    ):
        monkeypatch.delenv(PERSONAL_PACK_SOURCE_ENV_VAR, raising=False)
        first_home = tmp_path / "first"
        second_home = tmp_path / "second"

        monkeypatch.setenv("HOME", str(first_home))
        first = personal_pack_source()
        monkeypatch.setenv("HOME", str(second_home))
        second = personal_pack_source()

        assert first == first_home / ".artalized" / "packs"
        assert second == second_home / ".artalized" / "packs"

    def test_the_override_wins_over_the_default(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(tmp_path / "elsewhere"))

        assert personal_pack_source() == tmp_path / "elsewhere"

    def test_a_missing_source_holds_no_packs(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(tmp_path / "absent"))

        assert list_personal_pack_names() == []
        assert personal_pack_root("anything") is None


class TestResolution:
    def test_a_personal_pack_resolves_in_a_workspace_that_never_installed_it(
        self, workspace, personal, platform
    ):
        _write(personal / "commit-style" / "pipelines" / "commit.yaml", "pipeline: {}")

        assert "commit-style" in list_pack_names(workspace)
        assert pack_roots(workspace, "commit-style") == [personal / "commit-style"]
        assert resolve_pack_file(workspace, "commit-style", "pipelines", "commit.yaml") == (
            personal / "commit-style" / "pipelines" / "commit.yaml"
        )
        assert not (workspace / ".artalized" / "packs").exists()

    def test_a_pipeline_file_in_the_personal_source_belongs_to_its_pack(
        self, workspace, personal, platform
    ):
        pipeline = _write(personal / "commit-style" / "pipelines" / "commit.yaml", "pipeline: {}")

        assert pack_of_pipeline_path(workspace, pipeline) == "commit-style"

    def test_a_workspace_pack_hides_the_personal_pack_whole(self, workspace, personal, platform):
        _write(personal / "shared" / "scripts" / "only-personal.sh", "personal")
        _write(personal / "shared" / "scripts" / "both.sh", "personal")
        _write(workspace / ".artalized" / "packs" / "shared" / "scripts" / "both.sh", "own")

        assert pack_roots(workspace, "shared") == [workspace / ".artalized" / "packs" / "shared"]
        assert resolve_pack_file(workspace, "shared", "scripts", "only-personal.sh") is None
        assert resolve_pack_file(workspace, "shared", "scripts", "both.sh").read_text() == "own"

    def test_the_personal_layer_ranks_before_the_platform_layer(
        self, workspace, personal, platform
    ):
        _write(personal / "mine" / "manifest.json", "{}")
        _write(platform / "other" / "manifest.json", "{}")

        assert pack_roots(workspace, "mine") == [personal / "mine"]
        assert pack_roots(workspace, "other") == [platform / "other"]

    def test_the_revision_names_the_personal_layer(self, workspace, personal, platform):
        _write(personal / "mine" / "manifest.json", "{}")

        assert resolve_pack_revision(workspace, "mine").startswith("personal:mine@sha256:")


class TestProvenance:
    def test_each_layer_reports_its_own_provenance(self, workspace, personal, platform):
        _write(workspace / ".artalized" / "packs" / "own" / "manifest.json", "{}")
        _write(workspace / ".artalized" / "packs-fetched" / "fetched" / "manifest.json", "{}")
        _write(personal / "mine" / "manifest.json", "{}")
        _write(platform / "shipped" / "manifest.json", "{}")

        assert pack_provenance(workspace, "own") == "authored"
        assert pack_provenance(workspace, "fetched") == "fetched"
        assert pack_provenance(workspace, "mine") == "personal"
        assert pack_provenance(workspace, "shipped") == "first_party"
        assert pack_provenance(workspace, "nowhere") is None

    def test_a_shadowing_workspace_pack_reports_its_own_provenance(
        self, workspace, personal, platform
    ):
        _write(personal / "shared" / "manifest.json", "{}")
        _write(workspace / ".artalized" / "packs" / "shared" / "manifest.json", "{}")

        assert pack_provenance(workspace, "shared") == "authored"


class TestStartupValidation:
    def test_a_personal_pack_named_like_a_first_party_pack_is_refused_naming_both(
        self, workspace, personal, platform
    ):
        _write(platform / "git-ops" / "manifest.json", "{}")
        _write(personal / "git-ops" / "manifest.json", "{}")

        with pytest.raises(PackResolutionError) as refusal:
            validate_personal_packs((workspace,))

        message = str(refusal.value)
        assert str(personal / "git-ops") in message
        assert str(platform / "git-ops") in message
        assert "git-ops" in message

    def test_a_source_inside_a_project_workspace_is_refused(self, workspace, platform, monkeypatch):
        inside = workspace / "packs-of-mine"
        inside.mkdir()
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(inside))

        with pytest.raises(PackResolutionError) as refusal:
            validate_personal_packs((workspace,))

        assert str(inside) in str(refusal.value)
        assert str(workspace) in str(refusal.value)

    def test_a_source_equal_to_a_workspace_is_refused(self, workspace, platform, monkeypatch):
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(workspace))

        with pytest.raises(PackResolutionError):
            validate_personal_packs((workspace,))

    def test_a_clean_source_and_a_missing_source_are_accepted(
        self, workspace, personal, platform, tmp_path: Path, monkeypatch
    ):
        _write(personal / "mine" / "manifest.json", "{}")
        validate_personal_packs((workspace,))

        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(tmp_path / "absent"))
        validate_personal_packs((workspace,))


class TestShadowing:
    def test_a_project_install_that_shares_a_personal_name_is_reported_with_both_paths(
        self, workspace, personal, platform
    ):
        _write(personal / "shared" / "manifest.json", "{}")
        _write(personal / "untouched" / "manifest.json", "{}")
        own = _write(workspace / ".artalized" / "packs-fetched" / "shared" / "manifest.json", "{}")

        assert shadowed_personal_packs(workspace) == [("shared", own.parent, personal / "shared")]


class TestSandboxReadGrant:
    def test_the_grant_is_the_personal_packs_own_directory_and_nothing_above(
        self, workspace, personal, platform
    ):
        script = _write(personal / "mine" / "scripts" / "run.sh", "#!/bin/sh\n")
        _write(personal / "sibling" / "secret.txt", "secret")

        assert platform_read_root(workspace, script) == personal / "mine"
        assert pack_read_grants(workspace, script) == (personal / "mine",)
        assert platform_read_root(workspace, personal / "sibling" / "secret.txt") == (
            personal / "sibling"
        )
        assert platform_read_root(workspace, personal) is None
