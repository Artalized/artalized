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

import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline import deploy as deploy_module
from artalized_pipeline import platform_version as platform_version_module
from artalized_pipeline.deploy import (
    ARTALIZED_VERSION,
    DeploymentError,
    FirstPartyPackInstallError,
    ManifestCompatibilityError,
    PackIdentityConflictError,
    PackUpdateSafetyError,
    PackVersionError,
    VersionCompatibilityError,
    check_version_compatibility,
    deploy_pack,
    deploy_pack_from_source,
    deploy_selected,
    format_compatibility_range,
    list_available_packs,
    list_installed_packs,
    list_packs,
    prune_first_party_installs,
)
from artalized_pipeline.engine import load_pipeline_config
from artalized_pipeline.pack_vendoring import vendor_pack

# Root of the Artalized repository — two levels above pipeline/tests/.
REPO_ROOT = Path(__file__).parent.parent.parent


def _digest(path: Path) -> str:
    """Return the hex SHA-256 digest of a file's bytes.

    A local replacement for the ownership index's own `artifact_digest`,
    removed with the index (REQ-PLATFORM-046). Used only by `_tree_digests`
    below, for byte-identity comparisons that have nothing to do with
    ownership.
    """
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_manifest(pack_dir: Path, data: dict) -> None:
    """Write a pack manifest, defaulting the mandatory `version` when unstated.

    Every installed pack must declare a `version`, but almost no case here is
    about that field, so it is filled in unless the case states one (or states
    it as absent by passing `None`).
    """
    pack_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"version": "1.0.0", **data}
    if manifest.get("version") is None:
        del manifest["version"]
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def _write_contract(pack_dir: Path, name: str, data: dict) -> None:
    contracts_dir = pack_dir / "contracts"
    contracts_dir.mkdir(exist_ok=True)
    (contracts_dir / f"{name}.json").write_text(json.dumps(data))


def _write_pipeline(pack_dir: Path, name: str, content: str) -> None:
    pl_dir = pack_dir / "pipelines"
    pl_dir.mkdir(exist_ok=True)
    (pl_dir / f"{name}.yaml").write_text(content)


def _pack_root(workspace: Path, pack_name: str) -> Path:
    """Directory `deploy_pack`/`deploy_pack_from_source` install *pack_name* into.

    Deploy always writes the fetched-pack namespace: it is the deploy-managed,
    wipe-and-recopy directory, distinct from the authored namespace no deploy
    ever touches (REQ-PLATFORM-036).
    """
    return workspace / ".artalized" / "packs-fetched" / pack_name


def _authored_pack_root(workspace: Path, pack_name: str) -> Path:
    return workspace / ".artalized" / "packs" / pack_name


# ---------------------------------------------------------------------------
# TestListPacks
# ---------------------------------------------------------------------------


class TestListPacks:
    def test_returns_empty_when_packs_dir_absent(self, tmp_path: Path) -> None:
        result = list_packs(tmp_path)

        assert result == []

    def test_returns_single_pack(self, tmp_path: Path) -> None:
        (tmp_path / "packs" / "noop").mkdir(parents=True)

        result = list_packs(tmp_path)

        assert result == ["noop"]

    def test_returns_multiple_packs_sorted(self, tmp_path: Path) -> None:
        for name in ("community_linter", "noop", "azure_devops"):
            (tmp_path / "packs" / name).mkdir(parents=True)

        result = list_packs(tmp_path)

        assert result == ["azure_devops", "community_linter", "noop"]

    def test_ignores_files_in_packs_dir(self, tmp_path: Path) -> None:
        packs_dir = tmp_path / "packs"
        packs_dir.mkdir()
        (packs_dir / "noop").mkdir()
        (packs_dir / "README.md").write_text("docs")

        result = list_packs(tmp_path)

        assert result == ["noop"]

    def test_ignores_underscore_prefixed_authoring_directories(self, tmp_path: Path) -> None:
        packs_dir = tmp_path / "packs"
        packs_dir.mkdir()
        (packs_dir / "noop").mkdir()
        (packs_dir / "_templates").mkdir()

        result = list_packs(tmp_path)

        assert result == ["noop"]

    def test_deploy_all_skips_underscore_prefixed_directories(self, tmp_path: Path) -> None:
        """A manifest-less `_templates/` must not fail an unfiltered deploy."""
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deployed = deploy_selected(REPO_ROOT, workspace, include=None).deployed

        assert "_templates" not in deployed
        assert not (workspace / ".artalized" / "packs-fetched" / "_templates").exists()


# ---------------------------------------------------------------------------
# TestCheckVersionCompatibility
# ---------------------------------------------------------------------------


class TestCheckVersionCompatibility:
    def test_no_declaration_is_always_compatible(self) -> None:
        """An undeclared pack installs against any platform version, including a new major."""
        assert check_version_compatibility({}, "0.1.0") is True
        assert check_version_compatibility({}, "0.9.0") is True
        assert check_version_compatibility({}, "9.9.9") is True

    def test_empty_declaration_is_treated_as_undeclared(self) -> None:
        assert check_version_compatibility({"supported_artalized_version": ""}, "9.9.9") is True

    def test_bare_version_is_read_as_an_open_lower_bound(self) -> None:
        """The field names the version a pack is supported *from*, not an exact pin."""
        manifest = {"supported_artalized_version": "0.1.0"}
        assert check_version_compatibility(manifest, "0.1.0") is True
        assert check_version_compatibility(manifest, "0.2.0") is True
        assert check_version_compatibility(manifest, "0.9.0") is True
        assert check_version_compatibility(manifest, "1.1.0") is True

    def test_version_below_a_bare_lower_bound_is_incompatible(self) -> None:
        assert (
            check_version_compatibility({"supported_artalized_version": "0.2.0"}, "0.1.0") is False
        )
        assert (
            check_version_compatibility({"supported_artalized_version": "1.0.0"}, "0.1.0") is False
        )

    def test_declared_patch_component_is_enforced(self) -> None:
        """A bound compares as a full triple, so a declared patch floor actually holds."""
        manifest = {"supported_artalized_version": ">=0.1.5"}
        assert check_version_compatibility(manifest, "0.1.0") is False
        assert check_version_compatibility(manifest, "0.1.4") is False
        assert check_version_compatibility(manifest, "0.1.5") is True
        assert check_version_compatibility(manifest, "0.1.6") is True

    def test_inclusive_upper_bound_stops_at_its_own_patch(self) -> None:
        """`<=0.5.0` means 0.5.0 — an author who means all of 0.5 writes `<0.6.0`."""
        assert (
            check_version_compatibility({"supported_artalized_version": "<=0.5.0"}, "0.5.0") is True
        )
        assert (
            check_version_compatibility({"supported_artalized_version": "<=0.5.0"}, "0.5.9")
            is False
        )
        assert (
            check_version_compatibility({"supported_artalized_version": "<0.6.0"}, "0.5.9") is True
        )

    def test_omitted_components_read_as_zero(self) -> None:
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.1"}, "0.1.0") is True
        )
        assert (
            check_version_compatibility({"supported_artalized_version": "<=0.1"}, "0.1.0") is True
        )

    def test_prerelease_suffix_is_dropped_from_the_ordering(self) -> None:
        manifest = {"supported_artalized_version": ">=0.2.0"}
        assert check_version_compatibility(manifest, "0.2.0-rc1") is True
        assert check_version_compatibility(manifest, "0.1.9-rc1") is False

    def test_a_platform_release_candidate_orders_as_its_release(self) -> None:
        """A release candidate's distribution reports the PEP 440 form `0.1.0rc1`."""
        manifest = {"supported_artalized_version": ">=0.1.0, <0.2.0"}
        assert check_version_compatibility(manifest, "0.1.0rc1") is True
        assert check_version_compatibility(manifest, "0.2.0rc1") is False
        with pytest.raises(ManifestCompatibilityError):
            check_version_compatibility(manifest, "0.1rc.0")

    def test_explicit_lower_bound_matches_the_bare_form(self) -> None:
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.1.0"}, "0.4.0") is True
        )
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.4.0"}, "0.1.0")
            is False
        )

    def test_bounded_range_accepts_every_version_inside_it(self) -> None:
        manifest = {"supported_artalized_version": ">=0.1.0, <1.0.0"}
        for version in ("0.1.0", "0.2.0", "0.7.3", "0.99.0"):
            assert check_version_compatibility(manifest, version) is True

    def test_bounded_range_refuses_versions_outside_it(self) -> None:
        manifest = {"supported_artalized_version": ">=0.2.0, <1.0.0"}
        assert check_version_compatibility(manifest, "0.1.0") is False
        assert check_version_compatibility(manifest, "1.0.0") is False

    def test_inclusive_upper_bound_admits_its_own_version(self) -> None:
        manifest = {"supported_artalized_version": ">=0.1.0, <=0.5.0"}
        assert check_version_compatibility(manifest, "0.5.0") is True
        assert check_version_compatibility(manifest, "0.6.0") is False

    def test_exclusive_lower_bound_excludes_its_own_version(self) -> None:
        manifest = {"supported_artalized_version": ">0.1.0"}
        assert check_version_compatibility(manifest, "0.1.0") is False
        assert check_version_compatibility(manifest, "0.1.1") is True
        assert check_version_compatibility(manifest, "0.2.0") is True

    def test_upper_bound_only_declaration_has_no_floor(self) -> None:
        manifest = {"supported_artalized_version": "<1.0.0"}
        assert check_version_compatibility(manifest, "0.1.0") is True
        assert check_version_compatibility(manifest, "1.0.0") is False

    def test_major_minor_only_version_is_accepted(self) -> None:
        """A range term may omit the patch component."""
        assert check_version_compatibility({"supported_artalized_version": "0.1"}, "0.1.0") is True
        assert check_version_compatibility({"supported_artalized_version": "0.1"}, "0.2.0") is True
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.2"}, "0.1.0") is False
        )

    def test_major_only_version_is_accepted(self) -> None:
        """A range term may name the major alone; the omitted components read as 0."""
        assert check_version_compatibility({"supported_artalized_version": ">=1"}, "1.0.0") is True
        assert check_version_compatibility({"supported_artalized_version": ">=1"}, "0.9.9") is False
        assert check_version_compatibility({"supported_artalized_version": "<1"}, "0.9.9") is True

    def test_whitespace_around_terms_is_tolerated(self) -> None:
        manifest = {"supported_artalized_version": "  >= 0.1.0 ,  < 1.0.0  "}
        assert check_version_compatibility(manifest, "0.3.0") is True

    def test_unparseable_version_is_reported(self) -> None:
        with pytest.raises(ManifestCompatibilityError) as exc_info:
            check_version_compatibility({"supported_artalized_version": ">=abc"}, "0.1.0")

        assert "abc" in str(exc_info.value)

    @pytest.mark.parametrize("declaration", ["~0.1.0", "^0.1.0", "==0.1.0"])
    def test_unsupported_comparator_is_reported(self, declaration: str) -> None:
        """The comparator set is closed: range idioms borrowed from other ecosystems are refused."""
        with pytest.raises(ManifestCompatibilityError) as exc_info:
            check_version_compatibility({"supported_artalized_version": declaration}, "0.1.0")

        assert declaration in str(exc_info.value)

    def test_declaration_naming_no_version_is_reported(self) -> None:
        with pytest.raises(ManifestCompatibilityError):
            check_version_compatibility({"supported_artalized_version": " , "}, "0.1.0")

    @pytest.mark.parametrize(
        "declaration", [">=0.2x.0", ">=0.1.0.9", ">=1.2.3.4", ">=0..1", ">=v0.1.0"]
    )
    def test_malformed_component_fails_closed(self, declaration: str) -> None:
        """A typo'd bound is refused, never reinterpreted as a different rule."""
        with pytest.raises(ManifestCompatibilityError):
            check_version_compatibility({"supported_artalized_version": declaration}, "0.1.0")

    @pytest.mark.parametrize("declaration", [">=0.2x.0", ">=0.1.0.9"])
    def test_malformed_component_is_not_echoed_as_a_valid_range(self, declaration: str) -> None:
        """The refusal message never presents a malformed declaration as the applied rule."""
        with pytest.raises(ManifestCompatibilityError):
            format_compatibility_range(declaration)

    def test_prerelease_suffix_on_the_last_component_still_parses(self) -> None:
        """Strict component validation must not reject a legitimate pre-release bound."""
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.2.0-rc1"}, "0.2.0")
            is True
        )
        assert (
            check_version_compatibility({"supported_artalized_version": ">=0.2.0+build.7"}, "0.1.0")
            is False
        )


# ---------------------------------------------------------------------------
# TestFormatCompatibilityRange
# ---------------------------------------------------------------------------


class TestFormatCompatibilityRange:
    def test_bare_version_renders_as_its_lower_bound(self) -> None:
        assert format_compatibility_range("0.1.0") == ">=0.1.0"

    def test_bounded_range_renders_every_term(self) -> None:
        assert format_compatibility_range(">=0.1.0,<1.0.0") == ">=0.1.0, <1.0.0"

    def test_declared_patch_component_is_preserved(self) -> None:
        """The refusal echoes the author's own text, not a reformatted approximation."""
        assert format_compatibility_range(">= 0.1.7 ") == ">=0.1.7"


# ---------------------------------------------------------------------------
# TestDeployPack
# ---------------------------------------------------------------------------


class TestDeployPack:
    def test_pack_manifest_deploys_under_pack_namespace(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop", "supported_artalized_version": "0.1.0"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        deployed_manifest = _pack_root(workspace, "noop") / "manifest.json"
        assert deployed_manifest.exists()
        assert json.loads(deployed_manifest.read_text())["name"] == "noop"

    def test_deploys_node_contracts_under_pack_nodes_namespace(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_contract(pack_dir, "pass", {"input": "raw_text", "output": "raw_text"})
        _write_contract(pack_dir, "echo", {"input": "raw_text", "output": "echo_text"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        pack_root = _pack_root(workspace, "noop")
        assert (pack_root / "nodes" / "pass" / "contract.json").exists()
        assert (pack_root / "nodes" / "echo" / "contract.json").exists()

    def test_deploy_leaves_user_namespace_untouched(self, tmp_path: Path) -> None:
        # The pack deploy must never write into `.artalized/nodes/` or
        # `.artalized/pipelines/`; those are the user-owned namespace.
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_contract(pack_dir, "pass", {"input": "raw_text"})
        _write_pipeline(
            pack_dir,
            "test",
            "pipeline:\n  id: x\n  ai_tool: noop\n  description: Test.\n  keywords: [test]\n  nodes: {}\n",
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        user_nodes = workspace / ".artalized" / "nodes"
        user_pipelines = workspace / ".artalized" / "pipelines"

        deploy_pack(tmp_path, "noop", workspace)

        assert not user_nodes.exists()
        assert not user_pipelines.exists()

    def test_user_authored_content_survives_deploy(self, tmp_path: Path) -> None:
        # Any files a user authored under `.artalized/nodes/` or
        # `.artalized/pipelines/` must not be touched by a pack deploy.
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_contract(pack_dir, "pass", {"input": "raw_text"})
        workspace = tmp_path / "workspace"
        (workspace / ".artalized" / "nodes" / "my_user_node").mkdir(parents=True)
        user_contract = workspace / ".artalized" / "nodes" / "my_user_node" / "contract.json"
        user_contract.write_text(json.dumps({"input": "foo"}))
        (workspace / ".artalized" / "pipelines").mkdir(parents=True)
        user_pipeline = workspace / ".artalized" / "pipelines" / "mine.yaml"
        user_pipeline.write_text("pipeline: {}\n")

        deploy_pack(tmp_path, "noop", workspace)

        assert user_contract.exists()
        assert json.loads(user_contract.read_text()) == {"input": "foo"}
        assert user_pipeline.exists()

    def test_deployed_contract_content_is_preserved(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        contract = {"input": "raw_text", "output": "raw_text"}
        _write_manifest(pack_dir, {"name": "noop"})
        _write_contract(pack_dir, "pass", contract)
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        deployed = json.loads(
            (_pack_root(workspace, "noop") / "nodes" / "pass" / "contract.json").read_text()
        )
        assert deployed == contract

    def test_deploys_pipeline_configs_under_pack_pipelines_namespace(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_pipeline(pack_dir, "test", "ai_tool: noop\nnodes:\n  - pass\n")
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        dest = _pack_root(workspace, "noop") / "pipelines" / "test.yaml"
        assert dest.exists()
        assert "ai_tool: noop" in dest.read_text()

    def test_deploys_sibling_context_md_next_to_pipeline_yaml(self, tmp_path: Path) -> None:
        # REQ-PIPELINE-011: the per-pipeline context file is discovered by
        # convention next to the pipeline YAML. For that convention to hold in
        # the deployed workspace, deployment must preserve the sibling file
        # alongside the YAML.
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_pipeline(pack_dir, "test", "ai_tool: noop\nnodes:\n  - pass\n")
        context_body = "Project vocabulary: node, contract, workflow.\n"
        (pack_dir / "pipelines" / "test.context.md").write_text(context_body)
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        dest_pipelines = _pack_root(workspace, "noop") / "pipelines"
        deployed_yaml = dest_pipelines / "test.yaml"
        deployed_context = dest_pipelines / "test.context.md"
        assert deployed_yaml.exists()
        assert deployed_context.exists()
        assert deployed_context.read_text() == context_body

    def test_deploys_sibling_config_json_next_to_pipeline_yaml(self, tmp_path: Path) -> None:
        # A pipeline's <stem>.config.json sidecar must travel with the YAML
        # the same way <stem>.context.md does: a ${config.<id>} reference to
        # a setting that is not declared is rejected at registration, so a
        # dropped sidecar does not degrade to defaults — the pipeline fails
        # to install at all.
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_pipeline(pack_dir, "test", "ai_tool: noop\nnodes:\n  - pass\n")
        settings = '{"strategy": "lightweight"}'
        (pack_dir / "pipelines" / "test.config.json").write_text(settings)
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        dest_pipelines = _pack_root(workspace, "noop") / "pipelines"
        assert (dest_pipelines / "test.yaml").exists()
        assert (dest_pipelines / "test.config.json").read_text() == settings

    def test_deploys_sibling_exercises_json_next_to_pipeline_yaml(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_pipeline(pack_dir, "test", "ai_tool: noop\nnodes:\n  - pass\n")
        body = '{"schema_version": 1, "exercises": {}}'
        (pack_dir / "pipelines" / "test.exercises.json").write_text(body)
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        dest_pipelines = _pack_root(workspace, "noop") / "pipelines"
        assert (dest_pipelines / "test.exercises.json").read_text() == body

    def test_deployed_reference_pack_pipeline_resolves_its_config_sidecar(
        self, tmp_path: Path
    ) -> None:
        # The stronger, end-to-end half of the sidecar-copy contract above:
        # not just that the file lands next to the YAML, but that the
        # installed pipeline's declared settings actually resolve from it.
        # Installs the real reference pack (which ships example-config.yaml
        # + example-config.config.json) and loads the *installed* copy
        # through the engine's own pipeline loader.
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(REPO_ROOT, "reference", workspace)

        installed_yaml = _pack_root(workspace, "reference") / "pipelines" / "example-config.yaml"
        assert installed_yaml.exists()
        config = load_pipeline_config(installed_yaml)
        assert "strategy" in config.declared_config

    def test_deploys_only_matching_stem_context_md_pairs(self, tmp_path: Path) -> None:
        # Every .context.md under packs/<name>/pipelines/ is copied; the
        # engine's own stem-matching at load time keeps unrelated files
        # from bleeding in. This test just pins the deploy contract: every
        # sibling the pack ships reaches the deployed workspace unchanged.
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_pipeline(pack_dir, "alpha", "ai_tool: noop\nnodes:\n  - pass\n")
        _write_pipeline(pack_dir, "beta", "ai_tool: noop\nnodes:\n  - pass\n")
        (pack_dir / "pipelines" / "alpha.context.md").write_text("alpha")
        (pack_dir / "pipelines" / "beta.context.md").write_text("beta")
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "noop", workspace)

        deployed_dir = _pack_root(workspace, "noop") / "pipelines"
        assert (deployed_dir / "alpha.context.md").read_text() == "alpha"
        assert (deployed_dir / "beta.context.md").read_text() == "beta"

    def test_two_packs_deploy_into_separate_pack_namespaces(self, tmp_path: Path) -> None:
        # The pack namespace isolates packs by construction — deploying two
        # packs that each ship a same-named node keeps both definitions. (The
        # workspace-global directories have no namespace and are governed by
        # the artifact-ownership guard instead, exercised separately.)
        for name in ("alpha", "beta"):
            pack_dir = tmp_path / "packs" / name
            _write_manifest(pack_dir, {"name": name})
            nodes_dir = pack_dir / "nodes"
            nodes_dir.mkdir(exist_ok=True)
            (nodes_dir / "shared.yaml").write_text(f"node: {name}\n")
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        alpha_node = _pack_root(workspace, "alpha") / "nodes" / "shared" / "node.yaml"
        beta_node = _pack_root(workspace, "beta") / "nodes" / "shared" / "node.yaml"
        assert alpha_node.read_text() == "node: alpha\n"
        assert beta_node.read_text() == "node: beta\n"

    def test_source_pack_files_are_not_modified(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(pack_dir, {"name": "noop"})
        _write_contract(pack_dir, "pass", {"input": "raw_text", "output": "raw_text"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        source_mtime = (pack_dir / "contracts" / "pass.json").stat().st_mtime

        deploy_pack(tmp_path, "noop", workspace)

        assert (pack_dir / "contracts" / "pass.json").stat().st_mtime == source_mtime

    def test_raises_on_missing_pack_directory(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(DeploymentError) as exc_info:
            deploy_pack(tmp_path, "nonexistent", workspace)

        assert "nonexistent" in str(exc_info.value)

    def test_raises_on_missing_manifest(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "no_manifest"
        pack_dir.mkdir(parents=True)
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(DeploymentError) as exc_info:
            deploy_pack(tmp_path, "no_manifest", workspace)

        assert "manifest.json" in str(exc_info.value)

    def test_refusal_names_the_pack_the_range_and_the_running_version(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "future_pack"
        _write_manifest(
            pack_dir,
            {"name": "future_pack", "supported_artalized_version": ">=0.2.0, <1.0.0"},
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(VersionCompatibilityError) as exc_info:
            deploy_pack(tmp_path, "future_pack", workspace, artalized_version="0.1.0")

        message = str(exc_info.value)
        assert "future_pack" in message
        assert ">=0.2.0, <1.0.0" in message
        assert "0.1.0" in message
        assert not _pack_root(workspace, "future_pack").exists()

    def test_refusal_states_a_bare_declaration_as_the_bound_applied(self, tmp_path: Path) -> None:
        """A bare version is enforced as `>=`, so the message says so."""
        pack_dir = tmp_path / "packs" / "future_pack"
        _write_manifest(pack_dir, {"name": "future_pack", "supported_artalized_version": "0.2.0"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(VersionCompatibilityError) as exc_info:
            deploy_pack(tmp_path, "future_pack", workspace, artalized_version="0.1.0")

        assert ">=0.2.0" in str(exc_info.value)

    def test_malformed_declaration_refuses_the_install(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "broken_pack"
        _write_manifest(pack_dir, {"name": "broken_pack", "supported_artalized_version": "~0.1.0"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        with pytest.raises(ManifestCompatibilityError):
            deploy_pack(tmp_path, "broken_pack", workspace, artalized_version="0.1.0")

        assert not _pack_root(workspace, "broken_pack").exists()

    def test_patch_version_difference_does_not_raise(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "noop"
        _write_manifest(
            pack_dir,
            {"name": "noop", "supported_artalized_version": "0.1.0"},
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        # artalized_version 0.1.5 satisfies supported_artalized_version 0.1.0 — patch ignored
        deploy_pack(tmp_path, "noop", workspace, artalized_version="0.1.5")

    def test_unchanged_pack_survives_a_platform_minor_bump(self, tmp_path: Path) -> None:
        """The same pack artifact installs on both sides of a simulated minor release."""
        pack_dir = tmp_path / "packs" / "community_pack"
        _write_manifest(
            pack_dir,
            {"name": "community_pack", "supported_artalized_version": ">=0.1.0, <1.0.0"},
        )
        _write_pipeline(pack_dir, "flow", "nodes: []\n")
        manifest_before = (pack_dir / "manifest.json").read_text()

        for platform_version in ("0.1.0", "0.2.0", "0.9.4"):
            workspace = tmp_path / f"workspace-{platform_version}"
            workspace.mkdir()

            deploy_pack(
                tmp_path,
                "community_pack",
                workspace,
                artalized_version=platform_version,
            )

            assert (_pack_root(workspace, "community_pack") / "pipelines" / "flow.yaml").exists()

        # No re-release: the pack the author published is byte-for-byte the pack
        # that installed on every platform version above.
        assert (pack_dir / "manifest.json").read_text() == manifest_before

    def test_undeclared_pack_survives_a_platform_major_bump(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "open_pack"
        _write_manifest(pack_dir, {"name": "open_pack"})

        for platform_version in ("0.1.0", "0.9.0", "2.0.0"):
            workspace = tmp_path / f"workspace-{platform_version}"
            workspace.mkdir()

            deploy_pack(tmp_path, "open_pack", workspace, artalized_version=platform_version)

            assert _pack_root(workspace, "open_pack").exists()

    def test_manifest_only_pack_still_creates_pack_root(self, tmp_path: Path) -> None:
        """A pack with only a manifest is valid; the pack root and manifest still deploy."""
        pack_dir = tmp_path / "packs" / "minimal"
        _write_manifest(pack_dir, {"name": "minimal"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "minimal", workspace)

        pack_root = _pack_root(workspace, "minimal")
        assert pack_root.is_dir()
        assert (pack_root / "manifest.json").exists()
        # No contracts or pipelines were shipped, so those subdirs are absent.
        assert not (pack_root / "nodes").exists()
        assert not (pack_root / "pipelines").exists()


# ---------------------------------------------------------------------------
# TestDeploySelected
# ---------------------------------------------------------------------------


class TestDeploySelected:
    """`deploy_selected` installs staged third-party packs, and only those.

    A pack the running platform ships resolves from the platform at run time
    (REQ-PLATFORM-031), so it is refused here rather than copied. Every fixture
    pack therefore carries a name the platform does not ship and is handed to
    the deploy as a staged source, which is exactly how a fetched origin
    arrives.
    """

    def _setup_repo(self, root: Path) -> tuple[Path, Path, dict[str, Path]]:
        """Create a workspace plus two staged third-party pack sources.

        Each pack ships its own contract name: a shared name would now be a
        workspace-global artifact collision, which is a refusal these cases are
        not about.
        """
        sources: dict[str, Path] = {}
        for name in ("acme_runner", "community_linter"):
            staged = root / "staging" / name
            _write_manifest(staged, {"name": name})
            _write_contract(staged, f"{name}_pass", {"input": "raw_text", "output": "raw_text"})
            sources[name] = staged
        workspace = root / "workspace"
        workspace.mkdir()
        return root, workspace, sources

    def test_deploys_every_staged_source_when_include_is_none(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)

        deployed = deploy_selected(repo, workspace, include=None, sources=sources).deployed

        assert sorted(deployed) == ["acme_runner", "community_linter"]
        assert (
            _pack_root(workspace, "acme_runner") / "nodes" / "acme_runner_pass" / "contract.json"
        ).exists()
        assert (
            _pack_root(workspace, "community_linter")
            / "nodes"
            / "community_linter_pass"
            / "contract.json"
        ).exists()

    def test_deploys_only_named_packs_when_include_is_specified(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)

        deployed = deploy_selected(
            repo, workspace, include=["acme_runner"], sources=sources
        ).deployed

        assert deployed == ["acme_runner"]
        # community_linter was NOT deployed — source untouched, pack namespace absent
        assert (sources["community_linter"] / "manifest.json").exists()
        assert not _pack_root(workspace, "community_linter").exists()
        assert (
            _pack_root(workspace, "acme_runner") / "nodes" / "acme_runner_pass" / "contract.json"
        ).exists()

    def test_excluded_pack_source_directory_is_untouched(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)

        deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert (sources["community_linter"] / "manifest.json").exists()

    def test_malformed_declaration_stops_the_install_without_rolling_back(
        self, tmp_path: Path
    ) -> None:
        """A refused pack aborts the invocation; packs installed before it stay in place.

        This is the recovery contract documented for pack authors in `doc/artifacts.md`:
        the workspace is left partially populated, so the fix is to correct the manifest
        and re-run the same install command.
        """
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(
            sources["community_linter"],
            {"name": "community_linter", "supported_artalized_version": ">=v0.1.0"},
        )

        with pytest.raises(ManifestCompatibilityError):
            deploy_selected(
                repo,
                workspace,
                include=["acme_runner", "community_linter"],
                sources=sources,
            )

        assert _pack_root(workspace, "acme_runner").exists()
        assert not _pack_root(workspace, "community_linter").exists()

    def test_raises_deployment_error_for_pack_with_no_origin(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)

        with pytest.raises(DeploymentError) as exc_info:
            deploy_selected(repo, workspace, include=["nonexistent"], sources=sources)

        assert "nonexistent" in str(exc_info.value)

    def test_refuses_to_install_a_first_party_pack(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-031 AC-001: a pack the platform ships is never copied in.

        The refusal names the pack and says why, because "it installed and then
        drifted" is the exact failure this requirement removes.
        """
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "reference", {"name": "reference"})
        staged = tmp_path / "staging" / "reference"
        _write_manifest(staged, {"name": "reference"})

        with pytest.raises(FirstPartyPackInstallError) as exc_info:
            deploy_selected(repo, workspace, include=["reference"], sources={"reference": staged})

        assert "reference" in str(exc_info.value)
        assert "resolve from the running platform" in str(exc_info.value)
        assert not _pack_root(workspace, "reference").exists()

    def test_prunes_a_stale_first_party_copy(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-031 AC-006: a copy an older install left is removed.

        REQ-PLATFORM-046: its contracts live inside its own namespace now, so
        removing the pack's directory removes them with it -- no separate
        ownership record or release pass is needed.
        """
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})
        contract = stale / "contracts" / "noop_pass.json"
        contract.parent.mkdir(parents=True, exist_ok=True)
        contract.write_text("{}")

        outcome = deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert outcome.prune_report.pruned == ["noop"]
        assert not stale.exists()
        assert not contract.exists()

    def test_prune_leaves_a_flat_operator_override_in_place(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-046 AC-004: the flat override layer is never touched.

        A pack's own artifacts are removed with its namespace, but a file an
        operator placed in the flat `.artalized/contracts/` override directory
        is untouched by the prune -- it lives outside every pack namespace and
        keeps winning over whichever pack ships the same name.
        """
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})
        override = workspace / ".artalized" / "contracts" / "noop_pass.json"
        override.parent.mkdir(parents=True, exist_ok=True)
        override.write_text('{"input": "mine"}')

        deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert not stale.exists()
        assert override.read_text() == '{"input": "mine"}'

    def test_install_and_prune_never_touch_a_project_overlay(self, tmp_path: Path) -> None:
        """REQ-PIPELINE-120 AC-001: `.artalized/overlays/` is project-owned.

        The overlay of a pruned first-party pack and the overlay of a pack that
        is being installed both survive byte-identical: deploy writes inside
        pack namespaces only, never into the overlays directory.
        """
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})
        overlays = {
            workspace / ".artalized" / "overlays" / "noop" / "pass.yaml": "tools: [Read]\n",
            workspace / ".artalized" / "overlays" / "acme_runner" / "run.yaml": "mcp_servers: []\n",
        }
        for path, text in overlays.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)

        deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert not stale.exists()
        assert {path: path.read_text() for path in overlays} == overlays

    def test_install_and_prune_never_touch_the_workspace_agent_context_file(
        self, tmp_path: Path
    ) -> None:
        """REQ-PIPELINE-124 AC-005: `.artalized/agent-context.yaml` is project-owned."""
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})
        default_file = workspace / ".artalized" / "agent-context.yaml"
        default_file.parent.mkdir(parents=True, exist_ok=True)
        default_file.write_text("context_sources: [rules]\n")

        deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert not stale.exists()
        assert default_file.read_text() == "context_sources: [rules]\n"

    def test_prune_is_idempotent(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})

        deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)
        second = deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert second.prune_report.pruned == []

    def test_reports_the_version_each_installed_pack_declared(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(sources["acme_runner"], {"name": "acme_runner", "version": "2.1.0"})

        outcome = deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert outcome.versions == {"acme_runner": "2.1.0"}

    def test_refuses_a_staged_pack_that_declares_no_version(self, tmp_path: Path) -> None:
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(sources["acme_runner"], {"name": "acme_runner", "version": None})

        with pytest.raises(PackVersionError) as exc_info:
            deploy_selected(repo, workspace, include=["acme_runner"], sources=sources)

        assert "acme_runner" in str(exc_info.value)

    def test_a_missing_version_is_refused_before_any_pack_is_written(self, tmp_path: Path) -> None:
        """The refusal is a pre-flight gate, so no earlier pack is half-installed."""
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(sources["community_linter"], {"name": "community_linter", "version": None})

        with pytest.raises(PackVersionError):
            deploy_selected(
                repo,
                workspace,
                include=["acme_runner", "community_linter"],
                sources=sources,
            )

        assert not _pack_root(workspace, "acme_runner").exists()

    def test_include_none_is_refused_when_a_staged_source_shadows_a_platform_pack(
        self, tmp_path: Path
    ) -> None:
        """REQ-PLATFORM-031 AC-001 holds for the whole installable set, not just a list."""
        repo, workspace, _ = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        staged = tmp_path / "staging" / "noop"
        _write_manifest(staged, {"name": "noop"})

        with pytest.raises(FirstPartyPackInstallError) as exc_info:
            deploy_selected(repo, workspace, include=None, sources={"noop": staged})

        assert "noop" in str(exc_info.value)
        assert not _pack_root(workspace, "noop").exists()

    def test_prune_leaves_a_declared_third_party_pack_alone(self, tmp_path: Path) -> None:
        """A name the declaration owns is never swept up as a platform leftover."""
        repo, workspace, sources = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "alpha", {"name": "alpha"})
        installed = _pack_root(workspace, "alpha")
        installed.mkdir(parents=True)
        _write_manifest(installed, {"name": "alpha", "version": "2.0.0"})

        report = prune_first_party_installs(workspace, repo, declared_third_party=["alpha"])

        assert report.pruned == []
        assert installed.is_dir()

    def test_on_prune_fires_before_the_first_install(self, tmp_path: Path) -> None:
        """The report has to reach the caller even when a later install raises."""
        repo, workspace, _ = self._setup_repo(tmp_path)
        _write_manifest(repo / "packs" / "noop", {"name": "noop"})
        stale = _pack_root(workspace, "noop")
        stale.mkdir(parents=True)
        _write_manifest(stale, {"name": "noop"})
        staged = tmp_path / "staging" / "bad"
        _write_manifest(staged, {"name": "bad", "supported_artalized_version": ">=9.0.0"})
        seen: list[list[str]] = []

        with pytest.raises(VersionCompatibilityError):
            deploy_selected(
                repo,
                workspace,
                include=["bad"],
                sources={"bad": staged},
                on_prune=lambda report: seen.append(report.pruned),
            )

        assert seen == [["noop"]]
        assert not stale.exists()

    def test_a_staged_pack_shadowing_a_platform_artifact_name_installs_unrefused(
        self, tmp_path: Path
    ) -> None:
        """REQ-PLATFORM-046 AC-001/AC-005: a first-party name is no longer a gate.

        A first-party pack's `chat.json` and a staged pack's own `chat.json`
        now resolve independently through their own pack namespaces, so a
        staged pack shipping the same filename installs cleanly with no
        collision refusal and no ownership record.
        """
        repo, workspace, _ = self._setup_repo(tmp_path)
        (repo / "packs" / "artalized").mkdir(parents=True, exist_ok=True)
        _write_manifest(repo / "packs" / "artalized", {"name": "artalized"})
        _write_contract(repo / "packs" / "artalized", "chat", {"input": "raw_text"})
        staged = tmp_path / "staging" / "impostor"
        _write_manifest(staged, {"name": "impostor"})
        _write_contract(staged, "chat", {"input": "mine"})

        outcome = deploy_selected(
            repo, workspace, include=["impostor"], sources={"impostor": staged}
        )

        assert outcome.deployed == ["impostor"]
        assert (_pack_root(workspace, "impostor") / "contracts" / "chat.json").is_file()

    def test_a_staged_pack_with_its_own_artifact_names_installs(self, tmp_path: Path) -> None:
        repo, workspace, _ = self._setup_repo(tmp_path)
        (repo / "packs" / "artalized").mkdir(parents=True, exist_ok=True)
        _write_manifest(repo / "packs" / "artalized", {"name": "artalized"})
        _write_contract(repo / "packs" / "artalized", "chat", {"input": "raw_text"})
        staged = tmp_path / "staging" / "polite"
        _write_manifest(staged, {"name": "polite"})
        _write_contract(staged, "polite-chat", {"input": "mine"})

        outcome = deploy_selected(repo, workspace, include=["polite"], sources={"polite": staged})

        assert outcome.deployed == ["polite"]

    def test_new_staged_pack_is_deployable_without_code_change(self, tmp_path: Path) -> None:
        """Convention-based install: a staged pack source is all it takes.
        No pack names exist in the platform code."""
        repo, workspace, sources = self._setup_repo(tmp_path)
        staged = tmp_path / "staging" / "azure_devops"
        _write_manifest(staged, {"name": "azure_devops"})

        deployed = deploy_selected(
            repo, workspace, include=["azure_devops"], sources={"azure_devops": staged}
        ).deployed

        assert deployed == ["azure_devops"]


# ---------------------------------------------------------------------------
# TestNoopPack — validates the real noop pack on disk
# ---------------------------------------------------------------------------


class TestNoopPack:
    def test_pack_directory_exists(self) -> None:
        assert (REPO_ROOT / "packs" / "noop").is_dir()
        assert (REPO_ROOT / "packs" / "noop" / "manifest.json").is_file()

    def test_manifest_declares_name_and_supported_range(self) -> None:
        manifest = json.loads((REPO_ROOT / "packs" / "noop" / "manifest.json").read_text())

        assert manifest["name"] == "noop"
        assert check_version_compatibility(manifest, ARTALIZED_VERSION)

    def test_at_least_two_node_contracts_exist(self) -> None:
        contracts_dir = REPO_ROOT / "packs" / "noop" / "contracts"
        contracts = list(contracts_dir.glob("*.json"))

        assert len(contracts) >= 2
        for contract_path in contracts:
            data = json.loads(contract_path.read_text())
            assert "input" in data, f"{contract_path.name} missing 'input' field"
            assert "output" in data, f"{contract_path.name} missing 'output' field"

    def test_each_contract_has_executable_script(self) -> None:
        contracts_dir = REPO_ROOT / "packs" / "noop" / "contracts"
        scripts_dir = REPO_ROOT / "packs" / "noop" / "scripts"

        for contract in contracts_dir.glob("*.json"):
            script = scripts_dir / f"{contract.stem}.sh"
            assert script.exists(), (
                f"Missing script for contract '{contract.name}': expected {script}"
            )
            assert script.stat().st_mode & 0o111, f"Script {script.name} is not executable"

    def test_each_script_produces_declared_output(self) -> None:
        """The engine pipes stdin in and captures stdout -- no file arguments.

        `execute_script_node` runs the resolved command bare, with the upstream
        output on stdin, and takes the node's output from stdout. Scripts that
        instead required `--input`/`--output` paths exited 2 on every run while
        the pipeline was documented as a working stack health check (bug-006).
        """
        scripts_dir = REPO_ROOT / "packs" / "noop" / "scripts"
        input_content = "hello world"

        cases = [
            ("pass", input_content),
            ("echo", f"echo: {input_content}"),
        ]

        for name, expected in cases:
            script = scripts_dir / f"{name}.sh"

            result = subprocess.run(
                ["sh", str(script)],
                input=input_content,
                capture_output=True,
                text=True,
            )

            assert result.returncode == 0, f"{name}.sh failed: {result.stderr}"
            assert result.stdout == expected

    def test_scripts_need_only_the_sandbox_base_runtime(self) -> None:
        """A script node runs where PATH holds no Python interpreter, so these are shell scripts."""
        scripts_dir = REPO_ROOT / "packs" / "noop" / "scripts"

        for script in sorted(scripts_dir.iterdir()):
            assert script.read_text().startswith("#!/bin/sh\n"), (
                f"{script.name} must run with the sandbox's base runtime, not a Python interpreter"
            )

    def test_each_script_succeeds_on_empty_stdin(self) -> None:
        """A start node has no upstream, so empty stdin must still succeed."""
        scripts_dir = REPO_ROOT / "packs" / "noop" / "scripts"

        for name in ("pass", "echo"):
            result = subprocess.run(
                ["sh", str(scripts_dir / f"{name}.sh")],
                input="",
                capture_output=True,
                text=True,
            )

            assert result.returncode == 0, f"{name}.sh failed: {result.stderr}"
            assert result.stdout.strip(), f"{name}.sh produced no visible output"

    def test_pipeline_config_exists_and_is_valid_yaml(self) -> None:
        pipeline_path = REPO_ROOT / "packs" / "noop" / "pipelines" / "test.yaml"

        assert pipeline_path.exists()
        config = yaml.safe_load(pipeline_path.read_text())
        assert config is not None

    def test_noop_pack_deploys_via_deploy_pack(self, tmp_path: Path) -> None:
        deploy_pack(REPO_ROOT, "noop", tmp_path)

        pack_root = _pack_root(tmp_path, "noop")
        deployed_contracts = list((pack_root / "nodes").glob("*/contract.json"))
        assert len(deployed_contracts) >= 2
        assert (pack_root / "pipelines" / "test.yaml").exists()

    def test_noop_pack_is_refused_as_a_workspace_install(self, tmp_path: Path) -> None:
        # REQ-PLATFORM-031 AC-001: noop is first-party, so it resolves from the
        # platform and is never copied into a workspace.
        with pytest.raises(FirstPartyPackInstallError):
            deploy_selected(
                REPO_ROOT,
                tmp_path,
                include=["noop"],
                sources={"noop": REPO_ROOT / "packs" / "noop"},
            )

    def test_noop_included_in_list_packs(self) -> None:
        packs = list_packs(REPO_ROOT)

        assert "noop" in packs


# ---------------------------------------------------------------------------
# TestMultiPackInstall — REQ-PLATFORM-009 AC-001 through AC-005
# ---------------------------------------------------------------------------


class TestMultiPackInstall:
    def test_install_pack_preserves_existing_packs(self, tmp_path: Path) -> None:
        for name in ("pack-a", "pack-b"):
            pack_dir = tmp_path / "packs" / name
            _write_manifest(pack_dir, {"name": name})
            _write_contract(pack_dir, f"{name}_node", {"input": name})

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "pack-a", workspace)
        pack_a_root = _pack_root(workspace, "pack-a")
        snapshot = {
            path.relative_to(pack_a_root): path.read_bytes()
            for path in pack_a_root.rglob("*")
            if path.is_file()
        }

        deploy_pack(tmp_path, "pack-b", workspace)

        post_install = {
            path.relative_to(pack_a_root): path.read_bytes()
            for path in pack_a_root.rglob("*")
            if path.is_file()
        }
        assert snapshot == post_install
        assert (_pack_root(workspace, "pack-b") / "manifest.json").exists()

    def test_reinstall_same_pack_is_idempotent(self, tmp_path: Path) -> None:
        for name in ("pack-a", "pack-b"):
            pack_dir = tmp_path / "packs" / name
            _write_manifest(pack_dir, {"name": name})
            _write_contract(pack_dir, f"{name}_node", {"input": name})

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "pack-a", workspace)
        deploy_pack(tmp_path, "pack-b", workspace)

        pack_b_root = _pack_root(workspace, "pack-b")
        pack_b_snapshot = {
            path.relative_to(pack_b_root): path.read_bytes()
            for path in pack_b_root.rglob("*")
            if path.is_file()
        }

        # Mutate source of pack-a — add a new contract
        _write_contract(tmp_path / "packs" / "pack-a", "new_node", {"input": "added"})

        deploy_pack(tmp_path, "pack-a", workspace)

        pack_a_root = _pack_root(workspace, "pack-a")
        assert (pack_a_root / "nodes" / "new_node" / "contract.json").exists()

        pack_b_post = {
            path.relative_to(pack_b_root): path.read_bytes()
            for path in pack_b_root.rglob("*")
            if path.is_file()
        }
        assert pack_b_snapshot == pack_b_post

    def test_pack_deploy_layout_matches_spec(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(
            pack_dir,
            {"name": "acme", "supported_artalized_version": ARTALIZED_VERSION},
        )
        _write_contract(pack_dir, "greet", {"input": "text", "output": "text"})
        _write_pipeline(pack_dir, "demo", "ai_tool: noop\nnodes:\n  - acme:greet\n")

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)

        pack_root = _pack_root(workspace, "acme")
        deployed = {
            str(path.relative_to(pack_root)).replace("\\", "/")
            for path in pack_root.rglob("*")
            if path.is_file()
        }
        assert deployed == {
            "manifest.json",
            "nodes/greet/contract.json",
            "pipelines/demo.yaml",
            # REQ-PLATFORM-046: the pack's own `contracts/` also lands under
            # `pack_root/contracts/`, alongside the per-node `contract.json`
            # bundle -- the two serve different consumers (node instantiation
            # vs. an agent/logic node's `contract:` resolution).
            "contracts/greet.json",
        }

    def test_pack_deploy_leaves_user_namespace_untouched(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        user_node = workspace / ".artalized" / "nodes" / "user_node"
        user_node.mkdir(parents=True)
        user_contract = user_node / "contract.json"
        user_contract.write_text('{"input": "user_owned"}')
        user_pipeline = workspace / ".artalized" / "pipelines" / "user.yaml"
        user_pipeline.parent.mkdir(parents=True, exist_ok=True)
        user_pipeline.write_text("ai_tool: user\nnodes:\n  - user_node\n")

        user_contract_bytes = user_contract.read_bytes()
        user_pipeline_bytes = user_pipeline.read_bytes()

        # Pack ships a node of the same name and a pipeline of the same filename
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        _write_contract(pack_dir, "user_node", {"input": "pack_owned"})
        _write_pipeline(pack_dir, "user", "ai_tool: pack\nnodes:\n  - acme:user_node\n")

        deploy_pack(tmp_path, "acme", workspace)
        deploy_pack(tmp_path, "acme", workspace)  # reinstall

        assert user_contract.read_bytes() == user_contract_bytes
        assert user_pipeline.read_bytes() == user_pipeline_bytes

    def test_different_pack_same_name_refused(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        _write_contract(pack_dir, "greet", {"input": "text"})

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)

        deployed_manifest_before = (_pack_root(workspace, "acme") / "manifest.json").read_bytes()

        # Swap source identity — same directory, different pack
        (pack_dir / "manifest.json").write_text(json.dumps({"name": "imposter"}))

        with pytest.raises(PackIdentityConflictError) as exc_info:
            deploy_pack(tmp_path, "acme", workspace)

        assert "acme" in str(exc_info.value)
        assert "imposter" in str(exc_info.value)

        assert (
            _pack_root(workspace, "acme") / "manifest.json"
        ).read_bytes() == deployed_manifest_before

    def test_different_source_directory_same_pack_name_refused(self, tmp_path: Path) -> None:
        # AC-005 also covers the case where two source pack directories each
        # declare the same pack name in their manifests. The first deploys
        # normally; the second must be refused because the name is already
        # taken under a different target directory.
        for dir_name in ("first_dir", "second_dir"):
            pack_dir = tmp_path / "packs" / dir_name
            _write_manifest(pack_dir, {"name": "shared_name"})
            _write_contract(pack_dir, f"{dir_name}_node", {"input": dir_name})

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "first_dir", workspace)

        with pytest.raises(PackIdentityConflictError) as exc_info:
            deploy_pack(tmp_path, "second_dir", workspace)

        msg = str(exc_info.value)
        assert "shared_name" in msg
        assert "first_dir" in msg

        # first pack is untouched; second pack never materialised
        assert (_pack_root(workspace, "first_dir") / "manifest.json").exists()
        assert not _pack_root(workspace, "second_dir").exists()

    def test_reinstall_purges_files_removed_from_source(self, tmp_path: Path) -> None:
        # AC-002: reinstalling a pack must update the deployed namespace to
        # match the current source, including removal of files the source no
        # longer ships.
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        _write_contract(pack_dir, "keep_node", {"input": "kept"})
        _write_contract(pack_dir, "drop_node", {"input": "dropped"})
        _write_pipeline(pack_dir, "keep", "ai_tool: noop\n")
        _write_pipeline(pack_dir, "drop", "ai_tool: noop\n")

        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)
        pack_root = _pack_root(workspace, "acme")
        assert (pack_root / "nodes" / "drop_node" / "contract.json").exists()
        assert (pack_root / "pipelines" / "drop.yaml").exists()

        # Remove the dropped node and pipeline from source
        (pack_dir / "contracts" / "drop_node.json").unlink()
        (pack_dir / "pipelines" / "drop.yaml").unlink()

        deploy_pack(tmp_path, "acme", workspace)

        assert (pack_root / "nodes" / "keep_node" / "contract.json").exists()
        assert (pack_root / "pipelines" / "keep.yaml").exists()
        assert not (pack_root / "nodes" / "drop_node").exists()
        assert not (pack_root / "pipelines" / "drop.yaml").exists()


# ---------------------------------------------------------------------------
# TestListInstalledPacks — REQ-PLATFORM-009 AC-006
# ---------------------------------------------------------------------------


class TestListInstalledPacks:
    def test_returns_empty_when_no_artalized_dir(self, tmp_path: Path) -> None:
        assert list_installed_packs(tmp_path) == []

    def test_returns_empty_when_packs_dir_absent(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()

        assert list_installed_packs(tmp_path) == []

    def test_returns_single_deployed_pack(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(
            pack_dir,
            {"name": "acme", "supported_artalized_version": ARTALIZED_VERSION},
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)

        assert list_installed_packs(workspace) == [
            {
                "name": "acme",
                "version": "1.0.0",
                "supported_artalized_version": ARTALIZED_VERSION,
            },
        ]

    def test_marks_a_vendored_pack(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-037 AC-004: a vendored pack is visibly marked."""
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(
            pack_dir,
            {"name": "acme", "supported_artalized_version": ARTALIZED_VERSION},
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        deploy_pack(tmp_path, "acme", workspace)

        vendor_pack(workspace, "acme")

        result = list_installed_packs(workspace)
        assert result == [
            {
                "name": "acme",
                "version": "1.0.0",
                "supported_artalized_version": ARTALIZED_VERSION,
                "vendored": True,
            },
        ]

    def test_reports_the_pack_version_separately_from_the_platform_range(
        self, tmp_path: Path
    ) -> None:
        """A workspace can answer which revision it holds, not just what it runs on."""
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(
            pack_dir,
            {
                "name": "acme",
                "version": "2.4.0",
                "supported_artalized_version": ARTALIZED_VERSION,
            },
        )
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)

        assert list_installed_packs(workspace) == [
            {
                "name": "acme",
                "version": "2.4.0",
                "supported_artalized_version": ARTALIZED_VERSION,
            },
        ]

    def test_omits_version_when_the_manifest_declares_none(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme", "version": None})
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        deploy_pack(tmp_path, "acme", workspace)

        assert list_installed_packs(workspace) == [{"name": "acme"}]

    def test_returns_multiple_packs_sorted_by_name(self, tmp_path: Path) -> None:
        for name in ("zeta", "alpha", "mu"):
            pack_dir = tmp_path / "packs" / name
            _write_manifest(
                pack_dir,
                {"name": name, "supported_artalized_version": ARTALIZED_VERSION},
            )
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        for name in ("zeta", "alpha", "mu"):
            deploy_pack(tmp_path, name, workspace)

        result = list_installed_packs(workspace)
        names = [entry["name"] for entry in result]
        assert names == ["alpha", "mu", "zeta"]

    def test_skips_pack_directory_without_manifest(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        deploy_pack(tmp_path, "acme", workspace)

        # Create a second pack dir directly in the workspace with no manifest
        (workspace / ".artalized" / "packs-fetched" / "corrupt").mkdir()

        result = list_installed_packs(workspace)
        assert [entry["name"] for entry in result] == ["acme"]

    def test_skips_pack_with_unreadable_manifest(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        deploy_pack(tmp_path, "acme", workspace)

        corrupt_dir = workspace / ".artalized" / "packs-fetched" / "corrupt"
        corrupt_dir.mkdir()
        (corrupt_dir / "manifest.json").write_text("{ not valid json")

        result = list_installed_packs(workspace)
        assert [entry["name"] for entry in result] == ["acme"]

    def test_discovery_does_not_require_registry_file(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "acme"
        _write_manifest(pack_dir, {"name": "acme"})
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        deploy_pack(tmp_path, "acme", workspace)

        # Explicitly verify no separate registry file exists in the workspace
        assert not (workspace / ".artalized" / "installed-packs.json").exists()
        assert not (workspace / ".artalized" / "VERSION").exists()

        result = list_installed_packs(workspace)
        # supported_artalized_version is omitted when the manifest does not
        # declare it — clients use `in`, not null checks, to detect absence.
        assert result == [{"name": "acme", "version": "1.0.0"}]


# ---------------------------------------------------------------------------
# TestListAvailablePacks — REQ-PLATFORM-009 AC-008 (pipeline layer)
# ---------------------------------------------------------------------------


class TestListAvailablePacks:
    def test_returns_empty_when_no_packs_dir(self, tmp_path: Path) -> None:
        assert list_available_packs(tmp_path) == []

    def test_returns_manifests_for_all_packs(self, tmp_path: Path) -> None:
        for name, version in (("alpha", "0.1.0"), ("beta", "0.2.0")):
            pack_dir = tmp_path / "packs" / name
            _write_manifest(pack_dir, {"name": name, "supported_artalized_version": version})

        result = list_available_packs(tmp_path)

        assert result == [
            {
                "name": "alpha",
                "version": "1.0.0",
                "supported_artalized_version": "0.1.0",
            },
            {
                "name": "beta",
                "version": "1.0.0",
                "supported_artalized_version": "0.2.0",
            },
        ]

    def test_skips_pack_without_manifest(self, tmp_path: Path) -> None:
        (tmp_path / "packs" / "incomplete").mkdir(parents=True)
        pack_dir = tmp_path / "packs" / "good"
        _write_manifest(pack_dir, {"name": "good"})

        result = list_available_packs(tmp_path)

        assert [entry["name"] for entry in result] == ["good"]

    def test_adding_pack_directory_shows_up_on_next_call(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "alpha"
        _write_manifest(pack_dir, {"name": "alpha"})

        first = list_available_packs(tmp_path)
        assert [entry["name"] for entry in first] == ["alpha"]

        new_dir = tmp_path / "packs" / "beta"
        _write_manifest(new_dir, {"name": "beta"})

        second = list_available_packs(tmp_path)
        assert [entry["name"] for entry in second] == ["alpha", "beta"]


# ---------------------------------------------------------------------------
# TestDeployPackNodeDefinitions (REQ-PLATFORM-006)
# ---------------------------------------------------------------------------


def _write_node_yaml(pack_dir: Path, name: str, content: str) -> None:
    nodes_dir = pack_dir / "nodes"
    nodes_dir.mkdir(exist_ok=True)
    (nodes_dir / f"{name}.yaml").write_text(content)


class TestDeployPackNodeDefinitions:
    """TC-001 and TC-002: prefab nodes/*.yaml deploy into pack-owned namespace."""

    def test_node_yaml_deployed_to_pack_namespace(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "npm-build", "type: bash\ncommand: npm run build\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        deployed = (
            tmp_path
            / ".artalized"
            / "packs-fetched"
            / "mypak"
            / "nodes"
            / "npm-build"
            / "node.yaml"
        )
        assert deployed.exists()
        assert "npm run build" in deployed.read_text()

    def test_node_yaml_named_node_yaml_not_source_filename(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "lint", "type: script\ncommand: ruff check .\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        node_dir = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "lint"
        assert (node_dir / "node.yaml").exists()
        assert not (node_dir / "lint.yaml").exists()

    def test_node_yaml_and_contract_json_coexist_as_siblings(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_contract(pack_dir, "build", {"input": "req", "output": "commits"})
        _write_node_yaml(pack_dir, "build", "type: agent\nmodel: sonnet\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        node_dir = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "build"
        assert (node_dir / "node.yaml").exists()
        assert (node_dir / "contract.json").exists()

    def test_node_yaml_without_contract_is_valid(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "build", "type: bash\ncommand: make build\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        node_dir = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "build"
        assert (node_dir / "node.yaml").exists()
        assert not (node_dir / "contract.json").exists()

    def test_multiple_node_yamls_all_deployed(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "build", "type: bash\ncommand: make\n")
        _write_node_yaml(pack_dir, "lint", "type: bash\ncommand: ruff check .\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        pack_nodes = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes"
        assert (pack_nodes / "build" / "node.yaml").exists()
        assert (pack_nodes / "lint" / "node.yaml").exists()

    def test_user_owned_nodes_directory_untouched(self, tmp_path: Path) -> None:
        user_node_dir = tmp_path / ".artalized" / "nodes" / "my-custom"
        user_node_dir.mkdir(parents=True)
        (user_node_dir / "contract.json").write_text('{"input": "x"}')

        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "build", "type: bash\ncommand: make\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        assert (user_node_dir / "contract.json").exists()
        assert (user_node_dir / "contract.json").read_text() == '{"input": "x"}'

    def test_pack_without_nodes_dir_deploys_cleanly(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})

        deploy_pack(tmp_path, "mypak", tmp_path)

        pack_root = tmp_path / ".artalized" / "packs-fetched" / "mypak"
        assert pack_root.exists()
        assert not (pack_root / "nodes").exists() or list((pack_root / "nodes").iterdir()) == []

    def test_reinstall_removes_stale_node_yaml(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "build", "type: bash\ncommand: make\n")
        deploy_pack(tmp_path, "mypak", tmp_path)

        (pack_dir / "nodes" / "build.yaml").unlink()
        deploy_pack(tmp_path, "mypak", tmp_path)

        node_dir = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "build"
        assert not node_dir.exists()

    def test_directory_bundle_deployed_verbatim(self, tmp_path: Path) -> None:
        """Directory-based node bundle copied to pack namespace."""
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        bundle_dir = pack_dir / "nodes" / "git-rebase"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "node.yaml").write_text("type: agent\nmodel: sonnet\n")
        (bundle_dir / "context.md").write_text("# Context\n")
        (bundle_dir / "contract.json").write_text('{"source_branch": "required"}')
        scripts_dir = bundle_dir / "scripts"
        scripts_dir.mkdir()
        (scripts_dir / "check.sh").write_text("#!/bin/bash\necho ok\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        deployed = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "git-rebase"
        assert (deployed / "node.yaml").exists()
        assert (deployed / "context.md").exists()
        assert (deployed / "contract.json").exists()
        assert (deployed / "scripts" / "check.sh").exists()
        assert "echo ok" in (deployed / "scripts" / "check.sh").read_text()

    def test_directory_bundle_and_flat_yaml_coexist(self, tmp_path: Path) -> None:
        """Flat .yaml nodes and directory bundles in the same pack deploy correctly."""
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        _write_node_yaml(pack_dir, "simple", "type: script\ncommand: echo hi\n")
        bundle_dir = pack_dir / "nodes" / "complex"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "node.yaml").write_text("type: agent\nmodel: sonnet\n")
        (bundle_dir / "scripts").mkdir()
        (bundle_dir / "scripts" / "run.sh").write_text("#!/bin/bash\necho run\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        pack_nodes = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes"
        assert (pack_nodes / "simple" / "node.yaml").exists()
        assert (pack_nodes / "complex" / "node.yaml").exists()
        assert (pack_nodes / "complex" / "scripts" / "run.sh").exists()

    def test_directory_bundle_reinstall_replaces_stale_content(self, tmp_path: Path) -> None:
        """Reinstalling overwrites a previously deployed directory bundle."""
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        bundle_dir = pack_dir / "nodes" / "my-node"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "node.yaml").write_text("type: agent\nmodel: sonnet\n")
        (bundle_dir / "old.sh").write_text("echo old\n")
        deploy_pack(tmp_path, "mypak", tmp_path)

        (bundle_dir / "old.sh").unlink()
        (bundle_dir / "new.sh").write_text("echo new\n")
        deploy_pack(tmp_path, "mypak", tmp_path)

        deployed = tmp_path / ".artalized" / "packs-fetched" / "mypak" / "nodes" / "my-node"
        assert (deployed / "new.sh").exists()
        assert not (deployed / "old.sh").exists()


class TestDeployPackScripts:
    """scripts/ directory is deployed into the pack namespace so HITL pipeline
    scripts can reference them via .artalized/packs-fetched/<name>/scripts/<file>."""

    def test_scripts_deployed_to_pack_namespace(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        scripts_dir = pack_dir / "scripts"
        scripts_dir.mkdir()
        (scripts_dir / "ask_destination.py").write_text("# ask destination\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        deployed = _pack_root(tmp_path, "mypak") / "scripts" / "ask_destination.py"
        assert deployed.exists()
        assert "ask destination" in deployed.read_text()

    def test_multiple_scripts_all_deployed(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        scripts_dir = pack_dir / "scripts"
        scripts_dir.mkdir()
        (scripts_dir / "step_a.py").write_text("# a\n")
        (scripts_dir / "step_b.py").write_text("# b\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        pack = _pack_root(tmp_path, "mypak") / "scripts"
        assert (pack / "step_a.py").exists()
        assert (pack / "step_b.py").exists()

    def test_pack_without_scripts_dir_deploys_cleanly(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})

        deploy_pack(tmp_path, "mypak", tmp_path)

        assert not (_pack_root(tmp_path, "mypak") / "scripts").exists()

    def test_reinstall_removes_stale_script(self, tmp_path: Path) -> None:
        pack_dir = tmp_path / "packs" / "mypak"
        _write_manifest(pack_dir, {"name": "mypak"})
        scripts_dir = pack_dir / "scripts"
        scripts_dir.mkdir()
        (scripts_dir / "old.py").write_text("# old\n")
        deploy_pack(tmp_path, "mypak", tmp_path)
        (scripts_dir / "old.py").unlink()
        (scripts_dir / "new.py").write_text("# new\n")

        deploy_pack(tmp_path, "mypak", tmp_path)

        pack = _pack_root(tmp_path, "mypak") / "scripts"
        assert not (pack / "old.py").exists()
        assert (pack / "new.py").exists()


# ---------------------------------------------------------------------------
# TestInTreePackCompatibilityDeclarations — validates the shipped manifests
# ---------------------------------------------------------------------------


class TestInTreePackCompatibilityDeclarations:
    def test_every_in_tree_pack_declares_a_range_covering_the_running_version(
        self,
    ) -> None:
        packs = list_packs(REPO_ROOT)

        assert packs, "expected at least one in-tree pack"
        for name in packs:
            manifest = json.loads((REPO_ROOT / "packs" / name / "manifest.json").read_text())
            declaration = manifest.get("supported_artalized_version")
            assert declaration, f"pack '{name}' declares no supported range"
            assert format_compatibility_range(declaration).startswith(">="), (
                f"pack '{name}' declares '{declaration}', which is not a range"
            )
            assert check_version_compatibility(manifest, ARTALIZED_VERSION), (
                f"pack '{name}' refuses the running version {ARTALIZED_VERSION}"
            )

    def test_every_in_tree_pack_follows_the_versioning_policy_for_the_next_release(
        self,
    ) -> None:
        """doc/versioning.md: a patch release never needs a pack re-release; before 1.0 a
        minor release may break, so first-party packs cover only their own minor line."""
        major, minor, patch = (int(part) for part in ARTALIZED_VERSION.split(".")[:3])
        next_patch = f"{major}.{minor}.{patch + 1}"
        next_minor = f"{major}.{minor + 1}.0"
        next_major = f"{major + 1}.0.0"

        for name in list_packs(REPO_ROOT):
            manifest = json.loads((REPO_ROOT / "packs" / name / "manifest.json").read_text())
            assert check_version_compatibility(manifest, next_patch), (
                f"pack '{name}' would be invalidated by patch release {next_patch}"
            )
            minor_may_break = major == 0
            assert check_version_compatibility(manifest, next_minor) is not minor_may_break, (
                f"pack '{name}' declares the wrong range for minor release {next_minor}"
            )
            assert not check_version_compatibility(manifest, next_major), (
                f"pack '{name}' must not claim support for major release {next_major}"
            )

    def test_authoring_template_manifest_declares_a_valid_range(self) -> None:
        template = REPO_ROOT / "packs" / "_templates" / "manifest.json"

        assert template.is_file(), f"pack authoring template missing at {template}"
        manifest = json.loads(template.read_text())
        assert "name" in manifest
        assert check_version_compatibility(manifest, ARTALIZED_VERSION)

    def test_authoring_template_is_not_an_installable_pack(self) -> None:
        assert "_templates" not in list_packs(REPO_ROOT)


# ---------------------------------------------------------------------------
# TestResolvePlatformVersion / TestRunningVersionMatchesPublishedDistribution —
# ARTALIZED_VERSION's derivation and its agreement with the published source
# ---------------------------------------------------------------------------


class TestResolvePlatformVersion:
    def test_reads_the_installed_artalized_distribution(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _only_artalized(name: str) -> str:
            if name != "artalized":
                raise platform_version_module.PackageNotFoundError(name)
            return "9.9.9"

        monkeypatch.setattr(platform_version_module, "_installed_version", _only_artalized)
        assert deploy_module._resolve_platform_version() == "9.9.9"

    def test_falls_back_when_distribution_metadata_is_absent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _raise(name: str) -> str:
            raise platform_version_module.PackageNotFoundError(name)

        monkeypatch.setattr(platform_version_module, "_installed_version", _raise)
        assert deploy_module._resolve_platform_version() == "0.0.0+unknown"


_PYPROJECT_VERSION_RE = re.compile(r'^version\s*=\s*"([^"]+)"\s*$', re.MULTILINE)


class TestRunningVersionMatchesPublishedDistribution:
    def test_artalized_version_matches_pipeline_pyproject_version(self) -> None:
        """A test fails if the running platform version (ARTALIZED_VERSION, derived from
        installed package metadata) and the published distribution version
        (pipeline/pyproject.toml's own `version =` field -- the value the next release
        actually publishes) disagree, e.g. a dev checkout whose version was bumped in
        pyproject.toml but not yet reinstalled (`uv sync`).
        """
        pyproject_path = REPO_ROOT / "pipeline" / "pyproject.toml"
        content = pyproject_path.read_text(encoding="utf-8")
        match = _PYPROJECT_VERSION_RE.search(content)
        assert match, f'no version = "..." line found in {pyproject_path}'
        published_version = match.group(1)
        assert ARTALIZED_VERSION == published_version, (
            f"running platform version {ARTALIZED_VERSION!r} (installed package metadata) "
            f"disagrees with the published distribution version {published_version!r} "
            "(pipeline/pyproject.toml) -- reinstall (`uv sync`) to pick up the bumped version"
        )


# ---------------------------------------------------------------------------
# TestDeployFromStagedSource
#
# A pack fetched from a third-party origin is staged outside the platform's own
# packs/ directory and installed from there. It must reach the same manifest,
# version, identity and capability gates a bundled pack receives.
# ---------------------------------------------------------------------------


class TestDeployFromStagedSource:
    def _staged_pack(self, root: Path, name: str, manifest: dict | None = None) -> Path:
        staged = root / "staging" / name
        _write_manifest(staged, manifest or {"name": name})
        _write_contract(staged, "pass", {"input": "raw_text", "output": "raw_text"})
        return staged

    def test_installs_pack_absent_from_the_platform_pack_source(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        (repo / "packs").mkdir(parents=True)
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        staged = self._staged_pack(tmp_path, "branch-ops")

        deployed = deploy_selected(
            repo, workspace, include=["branch-ops"], sources={"branch-ops": staged}
        ).deployed

        assert deployed == ["branch-ops"]
        assert not (repo / "packs" / "branch-ops").exists()
        assert (_pack_root(workspace, "branch-ops") / "manifest.json").exists()

    def test_every_staged_pack_is_deployed_when_include_is_none(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        (repo / "packs").mkdir(parents=True)
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        staged = self._staged_pack(tmp_path, "branch-ops")
        other = tmp_path / "staging" / "acme-runner"
        _write_manifest(other, {"name": "acme-runner"})
        _write_contract(other, "acme-pass", {"input": "raw_text", "output": "raw_text"})

        deployed = deploy_selected(
            repo,
            workspace,
            include=None,
            sources={"branch-ops": staged, "acme-runner": other},
        ).deployed

        assert sorted(deployed) == ["acme-runner", "branch-ops"]

    def test_staged_pack_fails_the_shared_version_gate(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        (repo / "packs").mkdir(parents=True)
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        staged = self._staged_pack(
            tmp_path,
            "branch-ops",
            {"name": "branch-ops", "supported_artalized_version": ">=9.0.0"},
        )

        with pytest.raises(VersionCompatibilityError) as exc_info:
            deploy_selected(repo, workspace, include=["branch-ops"], sources={"branch-ops": staged})

        assert "branch-ops" in str(exc_info.value)
        assert not _pack_root(workspace, "branch-ops").exists()

    def test_staged_pack_fails_the_shared_identity_gate(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        (repo / "packs").mkdir(parents=True)
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        incumbent = self._staged_pack(tmp_path, "acme-runner")
        deploy_selected(
            repo, workspace, include=["acme-runner"], sources={"acme-runner": incumbent}
        )
        staged = self._staged_pack(tmp_path, "branch-ops", {"name": "acme-runner"})

        with pytest.raises(PackIdentityConflictError):
            deploy_selected(repo, workspace, include=["branch-ops"], sources={"branch-ops": staged})


# ---------------------------------------------------------------------------
# TestPackNamespaceConfinement
# ---------------------------------------------------------------------------


class TestPackNamespaceConfinement:
    """bug-001 defence in depth: the install purges the directory a name resolves to."""

    def test_traversing_pack_name_is_refused_without_touching_the_filesystem(
        self, tmp_path: Path
    ) -> None:
        workspace = tmp_path / "workspace"
        victim = workspace / ".artalized" / "victim"
        victim.mkdir(parents=True)
        (victim / "important.txt").write_text("keep me")
        staged = tmp_path / "staging" / "evil"
        _write_manifest(staged, {"name": "evil"})

        with pytest.raises(DeploymentError) as exc_info:
            deploy_pack_from_source(staged, "../victim", workspace)

        assert "../victim" in str(exc_info.value)
        assert (victim / "important.txt").read_text() == "keep me"
        assert not (victim / "manifest.json").exists()

    def test_absolute_pack_name_is_refused(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        staged = tmp_path / "staging" / "evil"
        _write_manifest(staged, {"name": "evil"})

        with pytest.raises(DeploymentError):
            deploy_pack_from_source(staged, str(outside), workspace)

        assert list(outside.iterdir()) == []


# ---------------------------------------------------------------------------
# TestWorkspaceGlobalArtifactOwnership
# ---------------------------------------------------------------------------


class TestPackScopedBindingLayerArtifacts:
    """REQ-PLATFORM-046: contracts, mock workflows and bindings install into
    the pack's own namespace, exactly like nodes, pipelines and scripts --
    with no ownership record, no cross-pack collision gate, and a flat
    workspace-level override that an install never writes to or reads from.
    """

    def _write_mock_workflow(self, pack_dir: Path, name: str, body: str) -> None:
        mock_dir = pack_dir / "mock-workflows"
        mock_dir.mkdir(exist_ok=True)
        (mock_dir / f"{name}.yaml").write_text(body)

    def _write_binding(self, pack_dir: Path, name: str, body: str) -> None:
        bindings_dir = pack_dir / "bindings"
        bindings_dir.mkdir(exist_ok=True)
        (bindings_dir / f"{name}.binding.yaml").write_text(body)

    def _pack(self, root: Path, name: str) -> Path:
        pack_dir = root / "packs" / name
        _write_manifest(pack_dir, {"name": name})
        return pack_dir

    def _workspace(self, root: Path) -> Path:
        workspace = root / "workspace"
        workspace.mkdir()
        return workspace

    def test_every_binding_layer_directory_installs_into_the_pack_namespace(
        self, tmp_path: Path
    ) -> None:
        pack_dir = self._pack(tmp_path, "alpha")
        _write_contract(pack_dir, "review", {"input": "raw_text"})
        self._write_mock_workflow(pack_dir, "review", "steps: []\n")
        self._write_binding(pack_dir, "development.mock", "binding: {}\n")
        workspace = self._workspace(tmp_path)

        deploy_pack(tmp_path, "alpha", workspace)

        pack_root = _pack_root(workspace, "alpha")
        assert (pack_root / "contracts" / "review.json").is_file()
        assert (pack_root / "mock-workflows" / "review.yaml").is_file()
        assert (pack_root / "bindings" / "development.mock.binding.yaml").is_file()
        # No workspace-global copy is written alongside the pack's own.
        assert not (workspace / ".artalized" / "contracts").exists()

    def test_two_packs_shipping_the_same_filename_both_install(self, tmp_path: Path) -> None:
        """AC-001: no cross-pack collision -- each pack keeps its own copy."""
        alpha = self._pack(tmp_path, "alpha")
        _write_contract(alpha, "review", {"input": "alpha"})
        beta = self._pack(tmp_path, "beta")
        _write_contract(beta, "review", {"input": "beta"})
        _write_pipeline(beta, "beta_pipeline", "id: beta\n")
        workspace = self._workspace(tmp_path)

        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        alpha_contract = _pack_root(workspace, "alpha") / "contracts" / "review.json"
        beta_contract = _pack_root(workspace, "beta") / "contracts" / "review.json"
        assert json.loads(alpha_contract.read_text()) == {"input": "alpha"}
        assert json.loads(beta_contract.read_text()) == {"input": "beta"}

    def test_two_packs_shipping_the_same_mock_workflow_filename_both_install(
        self, tmp_path: Path
    ) -> None:
        alpha = self._pack(tmp_path, "alpha")
        self._write_mock_workflow(alpha, "review", "steps: [alpha]\n")
        beta = self._pack(tmp_path, "beta")
        self._write_mock_workflow(beta, "review", "steps: [beta]\n")
        workspace = self._workspace(tmp_path)

        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        alpha_wf = _pack_root(workspace, "alpha") / "mock-workflows" / "review.yaml"
        beta_wf = _pack_root(workspace, "beta") / "mock-workflows" / "review.yaml"
        assert alpha_wf.read_text() == "steps: [alpha]\n"
        assert beta_wf.read_text() == "steps: [beta]\n"

    def test_two_packs_shipping_the_same_binding_filename_both_install(
        self, tmp_path: Path
    ) -> None:
        alpha = self._pack(tmp_path, "alpha")
        self._write_binding(alpha, "development.mock", "binding: alpha\n")
        beta = self._pack(tmp_path, "beta")
        self._write_binding(beta, "development.mock", "binding: beta\n")
        workspace = self._workspace(tmp_path)

        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        alpha_binding = (
            _pack_root(workspace, "alpha") / "bindings" / "development.mock.binding.yaml"
        )
        beta_binding = _pack_root(workspace, "beta") / "bindings" / "development.mock.binding.yaml"
        assert alpha_binding.read_text() == "binding: alpha\n"
        assert beta_binding.read_text() == "binding: beta\n"

    def test_reinstalling_the_same_pack_overwrites_its_own_copy(self, tmp_path: Path) -> None:
        pack_dir = self._pack(tmp_path, "alpha")
        _write_contract(pack_dir, "review", {"input": "first"})
        workspace = self._workspace(tmp_path)
        deploy_pack(tmp_path, "alpha", workspace)

        _write_contract(pack_dir, "review", {"input": "second"})
        deploy_pack(tmp_path, "alpha", workspace)

        contract = _pack_root(workspace, "alpha") / "contracts" / "review.json"
        assert json.loads(contract.read_text()) == {"input": "second"}

    def test_reinstall_drops_an_artifact_the_pack_no_longer_ships(self, tmp_path: Path) -> None:
        pack_dir = self._pack(tmp_path, "alpha")
        _write_contract(pack_dir, "kept", {"input": "kept"})
        _write_contract(pack_dir, "dropped", {"input": "dropped"})
        self._write_mock_workflow(pack_dir, "dropped", "steps: []\n")
        workspace = self._workspace(tmp_path)
        deploy_pack(tmp_path, "alpha", workspace)

        (pack_dir / "contracts" / "dropped.json").unlink()
        (pack_dir / "mock-workflows" / "dropped.yaml").unlink()
        deploy_pack(tmp_path, "alpha", workspace)

        pack_root = _pack_root(workspace, "alpha")
        assert (pack_root / "contracts" / "kept.json").exists()
        assert not (pack_root / "contracts" / "dropped.json").exists()
        assert not (pack_root / "mock-workflows" / "dropped.yaml").exists()

    def test_removing_a_pack_removes_its_binding_layer_artifacts_with_it(
        self, tmp_path: Path
    ) -> None:
        alpha = self._pack(tmp_path, "alpha")
        _write_contract(alpha, "review", {"input": "alpha"})
        beta = self._pack(tmp_path, "beta")
        _write_contract(beta, "review", {"input": "beta"})
        workspace = self._workspace(tmp_path)
        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        shutil.rmtree(_pack_root(workspace, "alpha"))

        assert not _pack_root(workspace, "alpha").exists()
        beta_contract = _pack_root(workspace, "beta") / "contracts" / "review.json"
        assert json.loads(beta_contract.read_text()) == {"input": "beta"}

    def test_a_flat_operator_override_is_never_written_or_read_by_an_install(
        self, tmp_path: Path
    ) -> None:
        """AC-005: an install neither writes nor reads a workspace-global record.

        A pre-existing flat `.artalized/contracts/` file -- an operator's own
        override -- is left completely untouched by the install: it is a
        different location from the pack's own namespace, so there is nothing
        for the install to write over or adopt.
        """
        pack_dir = self._pack(tmp_path, "alpha")
        _write_contract(pack_dir, "review", {"input": "from_pack"})
        workspace = self._workspace(tmp_path)
        override = workspace / ".artalized" / "contracts" / "review.json"
        override.parent.mkdir(parents=True, exist_ok=True)
        override.write_text(json.dumps({"input": "from_operator"}))

        deploy_pack(tmp_path, "alpha", workspace)

        assert json.loads(override.read_text()) == {"input": "from_operator"}
        pack_contract = _pack_root(workspace, "alpha") / "contracts" / "review.json"
        assert json.loads(pack_contract.read_text()) == {"input": "from_pack"}

    def test_no_ownership_record_is_ever_written(self, tmp_path: Path) -> None:
        alpha = self._pack(tmp_path, "alpha")
        _write_contract(alpha, "review", {"input": "alpha"})
        beta = self._pack(tmp_path, "beta")
        _write_contract(beta, "review", {"input": "beta"})
        workspace = self._workspace(tmp_path)

        deploy_pack(tmp_path, "alpha", workspace)
        deploy_pack(tmp_path, "beta", workspace)

        assert not (workspace / ".artalized" / "pack-artifacts.json").exists()


# ---------------------------------------------------------------------------
# TestPackUpdateSafety
# ---------------------------------------------------------------------------


def _tree_digests(root: Path) -> dict[str, str]:
    """Digest every file under a directory, keyed by its path relative to it.

    Byte-identity is the guarantee a refused update makes, and a directory
    listing alone cannot show it: a file rewritten with different content keeps
    its name. Comparing digests is what makes "the workspace is unchanged"
    checkable rather than asserted.
    """
    if not root.exists():
        return {}
    return {
        str(path.relative_to(root)): _digest(path)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


class TestPackUpdateSafety:
    """An update that breaks the installed node contracts is refused pre-write."""

    def _source(
        self,
        tmp_path: Path,
        version: str,
        output: dict,
        *,
        declared_input: str = "text",
        directory: str = "source",
    ) -> Path:
        """Author a one-node pack source at a given version and output schema."""
        pack_dir = tmp_path / directory / "alpha"
        _write_manifest(pack_dir, {"name": "alpha", "version": version})
        _write_contract(
            pack_dir,
            "review",
            {"name": "review", "input": declared_input, "output": output},
        )
        return pack_dir

    def _workspace(self, tmp_path: Path) -> Path:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        return workspace

    def test_a_breaking_update_is_refused(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(tmp_path, "2.0.0", {}, directory="next")

        with pytest.raises(PackUpdateSafetyError) as excinfo:
            deploy_pack_from_source(second, "alpha", workspace)

        assert "review" in str(excinfo.value)
        assert "output_field_removed" in str(excinfo.value)

    def test_a_refused_update_leaves_the_workspace_byte_identical(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        before = _tree_digests(workspace / ".artalized")
        second = self._source(tmp_path, "2.0.0", {}, directory="next")

        with pytest.raises(PackUpdateSafetyError):
            deploy_pack_from_source(second, "alpha", workspace)

        assert _tree_digests(workspace / ".artalized") == before

    def test_the_opt_in_applies_the_breaking_update(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(tmp_path, "2.0.0", {}, directory="next")

        applied: list = []
        deploy_pack_from_source(
            second,
            "alpha",
            workspace,
            allow_breaking_update=True,
            on_breaking_update=applied.append,
        )

        installed = json.loads((_pack_root(workspace, "alpha") / "manifest.json").read_text())
        assert installed["version"] == "2.0.0"
        assert [change.kind for change in applied[0].breaking] == ["output_field_removed"]

    def test_the_opt_in_reports_every_affected_node_and_kind(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "string"}})
        _write_contract(first, "summarize", {"name": "summarize", "input": "text", "output": {}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(tmp_path, "2.0.0", {"score": {"type": "number"}}, directory="next")

        applied: list = []
        deploy_pack_from_source(
            second,
            "alpha",
            workspace,
            allow_breaking_update=True,
            on_breaking_update=applied.append,
        )

        summary = applied[0].summary()
        assert "review: output_type_narrowed" in summary
        assert "summarize: node_removed" in summary

    def test_a_compatible_update_installs_with_no_opt_in(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(
            tmp_path,
            "1.1.0",
            {
                "score": {"type": "number"},
                "note": {"type": "string", "required": False},
            },
            directory="next",
        )

        applied: list = []
        deploy_pack_from_source(second, "alpha", workspace, on_breaking_update=applied.append)

        installed = json.loads((_pack_root(workspace, "alpha") / "manifest.json").read_text())
        assert installed["version"] == "1.1.0"
        assert applied == []

    def test_a_first_install_is_never_an_update(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        source = self._source(tmp_path, "1.0.0", {})

        deploy_pack_from_source(source, "alpha", workspace)

        assert (_pack_root(workspace, "alpha") / "manifest.json").is_file()

    def test_an_unchanged_version_is_not_diffed(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        republished = self._source(tmp_path, "1.0.0", {}, directory="next")

        deploy_pack_from_source(republished, "alpha", workspace)

        contract = json.loads(
            (_pack_root(workspace, "alpha") / "nodes" / "review" / "contract.json").read_text()
        )
        assert contract["output"] == {}

    def test_a_bundle_that_ships_no_contract_is_refused_as_a_removed_node(
        self, tmp_path: Path
    ) -> None:
        """Deploy replaces the whole node directory, so the flat contract goes with it.

        A revision that moves a node from a flat `contracts/<node>.json` to a
        `nodes/<node>/` bundle carrying no `contract.json` of its own installs a
        node with no contract at all. The diff has to read the source the way
        deploy writes it or it would compare the installed contract against the
        flat one deploy is about to overwrite, see no difference, and wave the
        removal through.
        """
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(tmp_path, "2.0.0", {"score": {"type": "number"}}, directory="next")
        bundle = second / "nodes" / "review"
        bundle.mkdir(parents=True)
        (bundle / "node.yaml").write_text("name: review\n")

        with pytest.raises(PackUpdateSafetyError) as excinfo:
            deploy_pack_from_source(second, "alpha", workspace)

        assert "review: node_removed" in str(excinfo.value)

        deploy_pack_from_source(second, "alpha", workspace, allow_breaking_update=True)

        assert not (_pack_root(workspace, "alpha") / "nodes" / "review" / "contract.json").exists()

    def test_the_platform_compatibility_gate_still_fires_first(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_pack_from_source(first, "alpha", workspace)
        second = self._source(tmp_path, "2.0.0", {}, directory="next")
        _write_manifest(
            second,
            {
                "name": "alpha",
                "version": "2.0.0",
                "supported_artalized_version": ">=9.0.0",
            },
        )

        with pytest.raises(VersionCompatibilityError):
            deploy_pack_from_source(second, "alpha", workspace)

    def test_deploy_selected_collects_the_updates_the_opt_in_let_through(
        self, tmp_path: Path
    ) -> None:
        workspace = self._workspace(tmp_path)
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs").mkdir(parents=True)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_selected(artalized_root, workspace, include=["alpha"], sources={"alpha": first})
        second = self._source(tmp_path, "2.0.0", {}, directory="next")

        outcome = deploy_selected(
            artalized_root,
            workspace,
            include=["alpha"],
            sources={"alpha": second},
            allow_breaking_update=True,
        )

        assert [diff.pack for diff in outcome.breaking_updates] == ["alpha"]

    def test_deploy_selected_refuses_without_the_opt_in(self, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path)
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs").mkdir(parents=True)
        first = self._source(tmp_path, "1.0.0", {"score": {"type": "number"}})
        deploy_selected(artalized_root, workspace, include=["alpha"], sources={"alpha": first})
        second = self._source(tmp_path, "2.0.0", {}, directory="next")

        with pytest.raises(PackUpdateSafetyError):
            deploy_selected(
                artalized_root,
                workspace,
                include=["alpha"],
                sources={"alpha": second},
            )
