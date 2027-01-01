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

"""Discovery of the pipelines a deployed pack ships."""

from pathlib import Path

from artalized_server.pack_pipelines import (
    PackPipelineError,
    count_shipped_pipelines,
    list_pack_pipeline_configs,
    pack_pipeline_config_prefix,
)
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR, pipeline_yaml_path


def _deploy_pipelines(workspace: Path, pack: str, file_names: list[str]) -> None:
    pipelines_dir = workspace / ".artalized" / "packs" / pack / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    for file_name in file_names:
        (pipelines_dir / file_name).write_text("pipeline:\n  id: x\n")


class TestPackPipelineConfigPrefix:
    def test_prefix_is_the_pack_namespace_pipelines_directory(self):
        assert pack_pipeline_config_prefix("reference") == "reference:pipelines/"

    def test_prefix_of_one_pack_does_not_match_another(self):
        assert not pack_pipeline_config_prefix("ref").startswith(
            pack_pipeline_config_prefix("reference")
        )


class TestListPackPipelineConfigs:
    def test_lists_shipped_pipelines_as_workspace_relative_configs(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["beta.yaml", "alpha.yaml"])

        assert list_pack_pipeline_configs(tmp_path, "reference") == [
            "reference:pipelines/alpha.yaml",
            "reference:pipelines/beta.yaml",
        ]

    def test_accepts_both_yaml_spellings_the_installer_copies(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["a.yaml", "b.yml"])

        assert [
            Path(config).name for config in list_pack_pipeline_configs(tmp_path, "reference")
        ] == ["a.yaml", "b.yml"]

    def test_ignores_co_located_non_pipeline_files(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["a.yaml"])
        pipelines_dir = tmp_path / ".artalized" / "packs" / "reference" / "pipelines"
        (pipelines_dir / "a.context.md").write_text("context\n")
        (pipelines_dir / "notes.txt").write_text("notes\n")

        assert [
            Path(config).name for config in list_pack_pipeline_configs(tmp_path, "reference")
        ] == ["a.yaml"]

    def test_ignores_subdirectories(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["a.yaml"])
        nested = tmp_path / ".artalized/packs/reference/pipelines/nested.yaml"
        nested.mkdir()

        assert [
            Path(config).name for config in list_pack_pipeline_configs(tmp_path, "reference")
        ] == ["a.yaml"]

    def test_empty_for_a_pack_shipping_no_pipelines_directory(self, tmp_path):
        (tmp_path / ".artalized" / "packs" / "barren").mkdir(parents=True)

        assert list_pack_pipeline_configs(tmp_path, "barren") == []

    def test_empty_for_a_pack_that_is_not_installed(self, tmp_path):
        assert list_pack_pipeline_configs(tmp_path, "absent") == []

    def test_only_the_named_pack_is_listed(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["a.yaml"])
        _deploy_pipelines(tmp_path, "other", ["b.yaml"])

        assert list_pack_pipeline_configs(tmp_path, "reference") == ["reference:pipelines/a.yaml"]


class TestCountShippedPipelines:
    def test_counts_the_pack_pipelines_directory(self, tmp_path):
        _deploy_pipelines(tmp_path, "reference", ["a.yaml", "b.yaml"])

        assert count_shipped_pipelines(tmp_path, "reference") == 2

    def test_zero_for_a_pack_shipping_no_pipelines_directory(self, tmp_path):
        (tmp_path / ".artalized" / "packs" / "barren").mkdir(parents=True)

        assert count_shipped_pipelines(tmp_path, "barren") == 0

    def test_zero_for_a_pack_that_is_not_installed(self, tmp_path):
        assert count_shipped_pipelines(tmp_path, "absent") == 0


class TestPackPipelineError:
    def test_reports_pack_pipeline_and_reason(self):
        error = PackPipelineError(pack="reference", pipeline="a.yaml", reason="boom")

        assert error.to_dict() == {
            "pack": "reference",
            "pipeline": "a.yaml",
            "reason": "boom",
        }


class TestPlatformResolvedPackPipelines:
    """REQ-PLATFORM-031 AC-002: a first-party pack's pipelines need no install."""

    def _ship_platform_pipelines(
        self, tmp_path: Path, monkeypatch, pack: str, file_names: list[str]
    ) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        pipelines_dir = pack_source / pack / "pipelines"
        pipelines_dir.mkdir(parents=True)
        for file_name in file_names:
            (pipelines_dir / file_name).write_text("pipeline:\n  id: x\n")
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    def test_lists_a_platform_packs_pipelines_without_a_workspace_install(
        self, tmp_path, monkeypatch
    ):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        self._ship_platform_pipelines(
            tmp_path, monkeypatch, "reference", ["beta.yaml", "alpha.yaml"]
        )

        # Nothing was installed into the workspace at all.
        assert not (workspace / ".artalized" / "packs").exists()
        # The addresses are the workspace-relative pack paths, unchanged, so a
        # registration row is identical whichever layer backs the pipeline.
        assert list_pack_pipeline_configs(workspace, "reference") == [
            "reference:pipelines/alpha.yaml",
            "reference:pipelines/beta.yaml",
        ]

    def test_a_workspace_install_still_wins_over_the_platform(self, tmp_path, monkeypatch):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        self._ship_platform_pipelines(tmp_path, monkeypatch, "reference", ["platform-only.yaml"])
        _deploy_pipelines(workspace, "reference", ["installed.yaml"])

        assert [
            Path(config).name for config in list_pack_pipeline_configs(workspace, "reference")
        ] == ["installed.yaml"]

    def test_a_pipeline_address_resolves_to_the_platform_file(self, tmp_path, monkeypatch):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        pack_source = self._ship_platform_pipelines(
            tmp_path, monkeypatch, "reference", ["alpha.yaml"]
        )

        resolved = pipeline_yaml_path(workspace, "reference:pipelines/alpha.yaml")

        assert resolved == pack_source / "reference" / "pipelines" / "alpha.yaml"
        assert resolved.is_file()

    def test_an_unresolvable_address_reports_the_workspace_location(self, tmp_path, monkeypatch):
        workspace = tmp_path / "ws"
        workspace.mkdir()

        resolved = pipeline_yaml_path(workspace, "ghost:pipelines/alpha.yaml")

        assert resolved == workspace / "ghost:pipelines/alpha.yaml"
        assert not resolved.exists()
