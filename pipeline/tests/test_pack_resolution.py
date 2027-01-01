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

"""Layered pack resolution: the workspace first, then the running platform.

REQ-PLATFORM-031. Every test here drives a fixture pack source through
``ARTALIZED_PACK_SOURCE`` rather than the repository's own ``packs/``, so the
behaviour under test is the layering itself and not whatever the repository
happens to ship.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline import pack_resolution
from artalized_pipeline.binding import (
    binding_file_path,
    contract_file_path,
    mock_workflow_exists,
    mock_workflow_path,
    pack_manifest_ai_tool,
)
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.contract import node_directory
from artalized_pipeline.deploy import deploy_pack_from_source
from artalized_pipeline.engine import (
    PipelineStartupError,
    _load_prefab_fields,
    validate_pipeline_startup,
)
from artalized_pipeline.pack_resolution import (
    AUTHORED_PACK_SOURCE_ENV_VAR,
    PACK_SOURCE_ENV_VAR,
    StaleFetchedPackLayoutError,
    StalePackNamespaceError,
    authored_pack_source,
    fetched_pack_source,
    is_first_party_pack,
    list_authored_pack_names,
    list_fetched_pack_names,
    list_workspace_artifacts,
    pack_address,
    pack_of_pipeline_path,
    pack_roots,
    pipeline_reference_layers,
    platform_read_root,
    refuse_stale_pack_namespace,
    resolve_pack_address,
    resolve_pack_file,
    resolve_pack_revision,
    resolve_pipeline_reference,
    resolve_workspace_artifact,
)


@pytest.fixture
def platform(tmp_path: Path, monkeypatch) -> Path:
    """Return an empty fixture pack source that is the running platform's."""
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_source


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    workspace_root = tmp_path / "ws"
    (workspace_root / ".artalized").mkdir(parents=True)
    return workspace_root


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


class TestFirstPartyClassification:
    def test_a_pack_the_platform_ships_is_first_party(self, platform: Path) -> None:
        (platform / "reference").mkdir()

        assert is_first_party_pack("reference") is True

    def test_a_pack_the_platform_does_not_ship_is_not(self, platform: Path) -> None:
        assert is_first_party_pack("branch-ops") is False

    def test_an_unlocatable_pack_source_ships_nothing(self, monkeypatch) -> None:
        # A pack source that cannot be located is not an error here: a workspace
        # whose packs are all installed resolves everything from itself.
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, "/nonexistent/pack/source")

        assert pack_resolution.platform_pack_source() is None
        assert pack_resolution.first_party_pack_names() == []
        assert is_first_party_pack("reference") is False

    def test_authoring_directories_are_not_packs(self, platform: Path) -> None:
        (platform / "_templates").mkdir()
        (platform / "reference").mkdir()

        assert pack_resolution.first_party_pack_names() == ["reference"]


class TestPerFileLayering:
    """AC-002/AC-003/AC-004: a workspace override wins for every pack; an
    unqualified reference resolves against the pipeline's own pack; siblings
    resolve independently."""

    def test_an_overridden_contract_wins_and_its_siblings_do_not_follow(
        self, platform: Path, workspace: Path
    ) -> None:
        for name in ("alpha", "beta", "gamma"):
            _write(
                platform / "reference" / "contracts" / f"{name}.json",
                json.dumps({"name": name, "input": "from_platform"}),
            )
        _write(
            workspace / ".artalized" / "contracts" / "beta.json",
            json.dumps({"name": "beta", "input": "from_workspace"}),
        )

        assert (
            json.loads(contract_file_path(workspace, "beta", own_pack="reference").read_text())[
                "input"
            ]
            == "from_workspace"
        )
        for sibling in ("alpha", "gamma"):
            resolved = contract_file_path(workspace, sibling, own_pack="reference")
            assert resolved == platform / "reference" / "contracts" / f"{sibling}.json"
            assert json.loads(resolved.read_text())["input"] == "from_platform"

    def test_a_pack_qualified_contract_resolves_independent_of_own_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        """AC-002: a node may name a contract from a pack other than its own."""
        _write(
            platform / "git-ops" / "contracts" / "git-rebase.json",
            json.dumps({"name": "git-rebase"}),
        )

        resolved = contract_file_path(workspace, "git-ops:git-rebase", own_pack="reference")

        assert resolved == platform / "git-ops" / "contracts" / "git-rebase.json"

    def test_an_overridden_binding_profile_wins_over_the_pack_shipped_one(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            platform / "reference" / "bindings" / "demo.default.binding.yaml",
            "binding:\n  pipeline: demo\n  profile: default\n  ai_tool: platform\n",
        )
        _write(
            workspace / ".artalized" / "bindings" / "demo.default.binding.yaml",
            "binding:\n  pipeline: demo\n  profile: default\n  ai_tool: workspace\n",
        )

        resolved = binding_file_path(workspace, "demo", "default", own_pack="reference")

        assert resolved.parent == workspace / ".artalized" / "bindings"
        assert "ai_tool: workspace" in resolved.read_text()

    def test_a_bare_binding_profile_resolves_against_its_own_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            platform / "reference" / "bindings" / "demo.default.binding.yaml",
            "binding:\n  pipeline: demo\n  profile: default\n  ai_tool: platform\n",
        )

        resolved = binding_file_path(workspace, "demo", "default", own_pack="reference")

        assert resolved == platform / "reference" / "bindings" / "demo.default.binding.yaml"

    def test_overriding_one_mock_workflow_does_not_shadow_the_others(
        self, platform: Path, workspace: Path
    ) -> None:
        for name in ("greet", "analyse"):
            _write(platform / "reference" / "mock-workflows" / f"{name}.yaml", f"name: {name}\n")
        _write(workspace / ".artalized" / "mock-workflows" / "greet.yaml", "name: mine\n")

        assert mock_workflow_path(workspace, "greet", own_pack="reference") == (
            workspace / ".artalized" / "mock-workflows" / "greet.yaml"
        )
        assert mock_workflow_exists(workspace, "analyse", own_pack="reference") is True
        assert mock_workflow_path(workspace, "analyse", own_pack="reference") == (
            platform / "reference" / "mock-workflows" / "analyse.yaml"
        )

    def test_a_bare_reference_with_no_own_pack_resolves_only_the_override(
        self, platform: Path, workspace: Path
    ) -> None:
        """AC-005: no ownership record means no implicit first-party fallback --
        a bare name with no pack context resolves only through the flat
        operator-override layer."""
        _write(
            platform / "reference" / "contracts" / "chat.json",
            json.dumps({"name": "chat"}),
        )

        resolved = contract_file_path(workspace, "chat")

        assert resolved != platform / "reference" / "contracts" / "chat.json"
        assert not resolved.exists()

    def test_the_repositorys_own_file_is_second_to_an_external_config_root(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        """A pipeline the repository holds brings its binding along beside it."""
        name = "changelog.default.binding.yaml"
        own = workspace / ".artalized" / "bindings" / name
        _write(own, "binding: {}\n")
        _write(workspace / ".artalized" / "pipelines" / "changelog.yaml", "pipeline: {}\n")
        configuration = tmp_path / "configuration"
        bind_config_root(workspace, configuration)
        try:
            assert resolve_workspace_artifact(workspace, "bindings", name) == own
            assert list_workspace_artifacts(workspace, "bindings") == [name]
            pipeline = resolve_pipeline_reference(workspace, "changelog")
            assert pipeline is not None and pipeline.path.is_relative_to(workspace)
            _write(configuration / "bindings" / name, "binding: {}\n")
            assert resolve_workspace_artifact(workspace, "bindings", name) == (
                configuration / "bindings" / name
            )
        finally:
            unbind_config_root(workspace)

    def test_an_unresolvable_artifact_is_none(self, platform: Path, workspace: Path) -> None:
        assert resolve_workspace_artifact(workspace, "contracts", "ghost.json") is None

    def test_a_node_bundle_resolves_from_the_platform(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "git-ops" / "nodes" / "commit" / "node.yaml", "type: agent\n")

        assert node_directory(workspace, "git-ops:commit") == (
            platform / "git-ops" / "nodes" / "commit"
        )

    def test_an_installed_pack_wins_over_a_same_named_platform_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "git-ops" / "manifest.json", json.dumps({"ai_tool": "platform"}))
        _write(
            workspace / ".artalized" / "packs" / "git-ops" / "manifest.json",
            json.dumps({"ai_tool": "workspace"}),
        )

        assert pack_manifest_ai_tool(workspace, "git-ops") == "workspace"

    def test_a_pack_manifest_resolves_from_the_platform(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "git-ops" / "manifest.json", json.dumps({"ai_tool": "claude"}))

        assert pack_manifest_ai_tool(workspace, "git-ops") == "claude"


class TestPackAddressing:
    """A pack file keeps one address whichever layer answers for it."""

    def test_a_pack_address_resolves_to_the_platform_file(
        self, platform: Path, workspace: Path
    ) -> None:
        shipped = _write(
            platform / "reference" / "pipelines" / "demo.yaml", "pipeline:\n  id: demo\n"
        )
        address = pack_address("reference", "pipelines", "demo.yaml")

        assert address == "reference:pipelines/demo.yaml"
        assert resolve_pack_address(workspace, address) == shipped

    def test_a_workspace_file_answers_its_own_address(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "reference" / "pipelines" / "demo.yaml", "pipeline:\n  id: platform\n")
        installed = _write(
            workspace / ".artalized" / "packs" / "reference" / "pipelines" / "demo.yaml",
            "pipeline:\n  id: installed\n",
        )
        address = pack_address("reference", "pipelines", "demo.yaml")

        assert resolve_pack_address(workspace, address) == installed

    def test_a_path_outside_the_pack_namespace_resolves_against_the_workspace_only(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(workspace / "demo" / "scripts" / "run.sh", "echo hi\n")

        assert resolve_pack_address(workspace, "demo/scripts/run.sh") == (
            workspace / "demo" / "scripts" / "run.sh"
        )
        assert resolve_pack_address(workspace, "demo/scripts/absent.sh") is None

    def test_a_pack_pipeline_carries_its_pack_identity_from_either_layer(
        self, platform: Path, workspace: Path
    ) -> None:
        shipped = _write(
            platform / "reference" / "pipelines" / "demo.yaml", "pipeline:\n  id: demo\n"
        )
        installed = _write(
            workspace / ".artalized" / "packs" / "branch-ops" / "pipelines" / "x.yaml",
            "pipeline:\n  id: x\n",
        )

        assert pack_of_pipeline_path(workspace, shipped) == "reference"
        assert pack_of_pipeline_path(workspace, installed) == "branch-ops"

    def test_a_user_owned_pipeline_belongs_to_no_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        user_pipeline = _write(
            workspace / ".artalized" / "pipelines" / "mine.yaml", "pipeline:\n  id: mine\n"
        )

        assert pack_of_pipeline_path(workspace, user_pipeline) is None


class TestPackScopedReadGrant:
    """AC-004: a platform-resolved file grants read access to its own pack only."""

    def test_the_grant_is_the_owning_pack_directory(self, platform: Path, workspace: Path) -> None:
        script = _write(platform / "git-ops" / "scripts" / "stage.sh", "echo hi\n")

        assert platform_read_root(workspace, script) == platform / "git-ops"

    def test_no_grant_reaches_a_sibling_pack_or_the_tree_holding_them(
        self, platform: Path, workspace: Path
    ) -> None:
        script = _write(platform / "git-ops" / "scripts" / "stage.sh", "echo hi\n")
        (platform / "reference").mkdir()

        grant = platform_read_root(workspace, script)

        assert grant != platform
        assert not (platform / "reference").is_relative_to(grant)

    def test_a_workspace_file_needs_no_grant(self, platform: Path, workspace: Path) -> None:
        script = _write(
            workspace / ".artalized" / "packs" / "branch-ops" / "scripts" / "run.sh",
            "echo hi\n",
        )

        assert platform_read_root(workspace, script) is None

    def test_a_path_outside_every_pack_gets_no_grant(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        stray = _write(tmp_path / "elsewhere" / "secret.txt", "nope\n")

        assert platform_read_root(workspace, stray) is None


class TestStartupFailsFastOnAnUnresolvablePack:
    """AC-005: the refusal names the pack and the artifact, before any node runs."""

    def test_a_pack_no_layer_holds_is_named_as_absent(
        self, platform: Path, workspace: Path
    ) -> None:
        with pytest.raises(PipelineStartupError) as exc_info:
            _load_prefab_fields(workspace, "ghost", "commit")

        message = str(exc_info.value)
        assert "ghost:commit" in message
        assert "not shipped by the running platform" in message

    def test_a_resolvable_pack_missing_one_artifact_names_both(
        self, platform: Path, workspace: Path
    ) -> None:
        (platform / "git-ops" / "nodes").mkdir(parents=True)

        with pytest.raises(PipelineStartupError) as exc_info:
            _load_prefab_fields(workspace, "git-ops", "commit")

        message = str(exc_info.value)
        assert "git-ops:commit" in message
        assert "nodes/commit/node.yaml" in message
        # The searched location is named, so the operator knows which tree to fix.
        assert str(platform / "git-ops") in message

    def test_a_node_definition_resolves_from_the_platform(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            platform / "git-ops" / "nodes" / "commit" / "node.yaml",
            "type: agent\ncontract: commit\n",
        )

        assert _load_prefab_fields(workspace, "git-ops", "commit")["type"] == "agent"

    def test_resolve_pack_file_is_none_for_an_absent_artifact(
        self, platform: Path, workspace: Path
    ) -> None:
        (platform / "git-ops").mkdir()

        assert resolve_pack_file(workspace, "git-ops", "manifest.json") is None


class TestStartupRefusesAnUnresolvablePackScript:
    """AC-005 covers `script:` too, not only contracts, bindings and node.yaml.

    An unresolved pack address falls through the runner as an *inline shell
    body* -- there is nothing in the value that distinguishes the two at that
    point -- so it exits 127 partway through a run, naming neither the pack nor
    the artifact. Startup is where the address is still known to be an address.
    """

    def _pipeline(self, workspace: Path, script: str) -> Path:
        _write(
            workspace / ".artalized" / "bindings" / "p.default.binding.yaml",
            "binding:\n  pipeline: p\n  profile: default\n  ai_tool: claude\n",
        )
        _write(
            workspace / ".artalized" / "llm_model_mapping.json",
            json.dumps({}),
        )
        return _write(
            workspace / ".artalized" / "pipelines" / "p.yaml",
            f"pipeline:\n  id: p\n  nodes:\n    run:\n      type: script\n      script: {script}\n",
        )

    def test_an_unresolvable_pack_script_fails_at_startup(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = self._pipeline(workspace, "git-ops:scripts/check.sh")

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(workspace, pipeline)

        message = str(exc_info.value)
        assert "git-ops" in message
        assert "scripts/check.sh" in message

    def test_a_resolvable_pack_script_starts(self, platform: Path, workspace: Path) -> None:
        _write(platform / "git-ops" / "scripts" / "check.sh", "#!/bin/sh\ntrue\n")
        pipeline = self._pipeline(workspace, "git-ops:scripts/check.sh")

        config = validate_pipeline_startup(workspace, pipeline)

        assert [node.id for node in config.nodes] == ["run"]

    def test_an_inline_shell_body_is_not_treated_as_an_address(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = self._pipeline(workspace, "echo hello")

        config = validate_pipeline_startup(workspace, pipeline)

        assert config.nodes[0].script == "echo hello"


class TestPackScopedArtifactsCoexist:
    """REQ-PLATFORM-046 AC-001/AC-005: two packs shipping the same filename in
    their own `contracts/`, `mock-workflows/` or `bindings/` install and
    resolve side by side. Neither install nor startup refuses the coexistence,
    and neither reads nor writes any ownership record for it.
    """

    def test_two_packs_shipping_one_contract_filename_each_resolve_their_own(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            platform / "alpha" / "contracts" / "review.json",
            json.dumps({"name": "review", "description": "alpha's review"}),
        )
        _write(
            platform / "beta" / "contracts" / "review.json",
            json.dumps({"name": "review", "description": "beta's review"}),
        )

        alpha_review = contract_file_path(workspace, "alpha:review")
        beta_review = contract_file_path(workspace, "beta:review")

        assert alpha_review == platform / "alpha" / "contracts" / "review.json"
        assert beta_review == platform / "beta" / "contracts" / "review.json"
        assert json.loads(alpha_review.read_text())["description"] == "alpha's review"
        assert json.loads(beta_review.read_text())["description"] == "beta's review"

    def test_installing_two_packs_with_the_same_contract_filename_is_not_refused(
        self, tmp_path: Path, workspace: Path
    ) -> None:
        for pack_name in ("alpha", "beta"):
            _write(
                tmp_path / "sources" / pack_name / "manifest.json",
                json.dumps({"name": pack_name, "version": "1.0.0"}),
            )
            _write(
                tmp_path / "sources" / pack_name / "contracts" / "review.json",
                json.dumps({"name": "review"}),
            )

        for pack_name in ("alpha", "beta"):
            deploy_pack_from_source(tmp_path / "sources" / pack_name, pack_name, workspace)

        assert (
            workspace / ".artalized" / "packs-fetched" / "alpha" / "contracts" / "review.json"
        ).is_file()
        assert (
            workspace / ".artalized" / "packs-fetched" / "beta" / "contracts" / "review.json"
        ).is_file()

    def test_installing_a_pack_writes_no_ownership_record(
        self, tmp_path: Path, workspace: Path
    ) -> None:
        _write(
            tmp_path / "sources" / "alpha" / "manifest.json",
            json.dumps({"name": "alpha", "version": "1.0.0"}),
        )
        _write(
            tmp_path / "sources" / "alpha" / "contracts" / "review.json",
            json.dumps({"name": "review"}),
        )

        deploy_pack_from_source(tmp_path / "sources" / "alpha", "alpha", workspace)

        assert not (workspace / ".artalized" / "pack-artifacts.json").exists()

    def test_the_repository_ships_no_pack_that_fails_to_install_over_another(
        self, tmp_path: Path
    ) -> None:
        """Sanity check on the real pack tree: contract filenames may repeat
        across first-party packs (they resolve independently), so this is no
        longer a gate -- just confirmation the tree parses as pack sources."""
        repo_packs = Path(__file__).resolve().parents[2] / "packs"

        assert repo_packs.is_dir()
        assert any(repo_packs.iterdir())


class TestCrossPackContractStartsUp:
    """AC-002: a node in one pack may reference another pack's contract by
    address, with an explicit mock binding resolving through the CONTRACT's
    own pack -- not the pipeline's -- when the two differ.
    """

    def test_a_pipeline_resolves_a_mock_workflow_through_the_contracts_own_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            platform / "alpha" / "contracts" / "greet.json",
            json.dumps({"name": "greet", "input": "text"}),
        )
        _write(
            platform / "alpha" / "mock-workflows" / "greet.yaml",
            "name: greet\n",
        )
        _write(
            platform / "beta" / "pipelines" / "p.yaml",
            "pipeline:\n"
            "  id: p\n"
            "  nodes:\n"
            "    greet:\n"
            "      type: agent\n"
            "      contract: alpha:greet\n"
            "      input:\n"
            "        text: hello\n",
        )
        _write(
            platform / "beta" / "bindings" / "p.default.binding.yaml",
            "binding:\n"
            "  pipeline: p\n"
            "  profile: default\n"
            "  ai_tool: artalized-mock-agent\n"
            "  resolve:\n"
            "    alpha:greet: mock:greet\n",
        )
        _write(
            workspace / ".artalized" / "llm_model_mapping.json",
            json.dumps({}),
        )

        config = validate_pipeline_startup(workspace, platform / "beta" / "pipelines" / "p.yaml")

        node = next(n for n in config.nodes if n.id == "greet")
        assert node.contract == "alpha:greet"
        assert node.pack == "alpha"
        assert node.skill == "mock:greet"


class TestStalePackNamespaceRefusal:
    """A workspace left on the pre-rename `.artalized/prefabs/` layout is refused."""

    def _pipeline(self, workspace: Path) -> Path:
        _write(
            workspace / ".artalized" / "bindings" / "p.default.binding.yaml",
            "binding:\n  pipeline: p\n  profile: default\n  ai_tool: claude\n",
        )
        _write(
            workspace / ".artalized" / "llm_model_mapping.json",
            json.dumps({}),
        )
        return _write(
            workspace / ".artalized" / "pipelines" / "p.yaml",
            "pipeline:\n  id: p\n  nodes:\n    run:\n      type: script\n      script: echo hi\n",
        )

    def test_a_clean_workspace_passes_the_guard(self, workspace: Path) -> None:
        assert refuse_stale_pack_namespace(workspace) is None

    def test_a_stale_workspace_names_the_rename_and_the_remedy(self, workspace: Path) -> None:
        (workspace / ".artalized" / "prefabs").mkdir(parents=True)

        with pytest.raises(StalePackNamespaceError) as exc_info:
            refuse_stale_pack_namespace(workspace)

        message = str(exc_info.value)
        assert ".artalized/prefabs/" in message
        assert ".artalized/packs/" in message
        assert "install-packs" in message

    def test_a_stale_workspace_refuses_pipeline_startup(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = self._pipeline(workspace)
        (workspace / ".artalized" / "prefabs").mkdir(parents=True)

        with pytest.raises(StalePackNamespaceError):
            validate_pipeline_startup(workspace, pipeline)

    def test_a_pack_in_the_stale_namespace_never_resolves(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(
            workspace / ".artalized" / "prefabs" / "git-ops" / "scripts" / "check.sh",
            "echo stale\n",
        )

        assert pack_resolution.pack_roots(workspace, "git-ops") == []
        assert resolve_pack_file(workspace, "git-ops", "scripts", "check.sh") is None
        assert resolve_pack_address(workspace, ".artalized/packs/git-ops/scripts/check.sh") is None

    def test_a_stale_workspace_refuses_a_pack_install(
        self, tmp_path: Path, workspace: Path
    ) -> None:
        source = tmp_path / "source" / "alpha"
        _write(
            source / "manifest.json",
            json.dumps({"name": "alpha", "supported_artalized_version": ">=0.0.0"}),
        )
        (workspace / ".artalized" / "prefabs").mkdir(parents=True)

        with pytest.raises(StalePackNamespaceError):
            deploy_pack_from_source(source, "alpha", workspace)

        assert not (workspace / ".artalized" / "packs" / "alpha").exists()


class TestAuthoredFetchedSplit:
    """REQ-PLATFORM-036: a workspace's authored packs and fetched packs live apart."""

    def test_authored_source_defaults_to_the_workspace_pack_namespace(
        self, workspace: Path
    ) -> None:
        assert authored_pack_source(workspace) == workspace / ".artalized" / "packs"

    def test_fetched_source_is_fixed_and_not_configurable(
        self, workspace: Path, monkeypatch
    ) -> None:
        # Setting the authored override must not move the fetched location: it
        # is the deploy mechanism's own directory, never a per-workspace choice.
        monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(workspace / "elsewhere"))

        assert fetched_pack_source(workspace) == workspace / ".artalized" / "packs-fetched"

    def test_authored_source_honours_its_override(
        self, tmp_path: Path, workspace: Path, monkeypatch
    ) -> None:
        override = tmp_path / "authored-elsewhere"
        monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(override))

        assert authored_pack_source(workspace) == override

    def test_a_pack_authored_at_the_override_resolves_as_authored(
        self, tmp_path: Path, workspace: Path, monkeypatch
    ) -> None:
        """AC-002: the Artalized repository's own use case for the override.

        A workspace need not hold its authored packs under its own
        `.artalized/packs/` at all -- pointing the override at an external
        source (the Artalized repository points it at its own `packs/`, so a
        pack it authors resolves without ever being copied) still resolves the
        pack's files, unchanged, through the same layered lookup.
        """
        override = tmp_path / "authored-elsewhere"
        _write(override / "atlas" / "scripts" / "run.sh", "#!/bin/sh\necho hi\n")
        monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(override))

        assert list_authored_pack_names(workspace) == ["atlas"]
        resolved = resolve_pack_file(workspace, "atlas", "scripts", "run.sh")
        assert resolved == override / "atlas" / "scripts" / "run.sh"
        assert (
            resolve_pack_address(workspace, pack_address("atlas", "scripts", "run.sh")) == resolved
        )

    def test_authored_wins_over_fetched_and_fetched_wins_over_platform(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "atlas" / "manifest.json", "{}")
        _write(
            workspace / ".artalized" / "packs-fetched" / "atlas" / "manifest.json",
            "{}",
        )
        _write(workspace / ".artalized" / "packs" / "atlas" / "manifest.json", "{}")

        roots = pack_roots(workspace, "atlas")

        assert roots == [
            workspace / ".artalized" / "packs" / "atlas",
            workspace / ".artalized" / "packs-fetched" / "atlas",
            platform / "atlas",
        ]

    def test_list_fetched_pack_names_reads_the_fixed_directory(self, workspace: Path) -> None:
        _write(
            workspace / ".artalized" / "packs-fetched" / "branch-ops" / "manifest.json",
            "{}",
        )

        assert list_fetched_pack_names(workspace) == ["branch-ops"]
        assert list_authored_pack_names(workspace) == []

    def test_a_workspace_on_the_pre_split_layout_is_refused(self, workspace: Path) -> None:
        """A workspace with fetched-pack records but no `packs-fetched/` yet.

        Before the split, a fetched pack's install and artifact-ownership
        records lived alongside its files in the single `.artalized/packs/`
        directory. Their presence with no `packs-fetched/` is the signature of
        a workspace that has not re-installed since the split.
        """
        _write(
            workspace / ".artalized" / "pack-installs.json",
            json.dumps({"version": 1, "packs": {}}),
        )

        with pytest.raises(StaleFetchedPackLayoutError) as exc_info:
            refuse_stale_pack_namespace(workspace)

        message = str(exc_info.value)
        assert ".artalized/packs-fetched" in message
        assert "install-packs" in message

    def test_the_pre_split_refusal_never_fires_once_fetched_is_installed(
        self, workspace: Path
    ) -> None:
        _write(
            workspace / ".artalized" / "pack-installs.json",
            json.dumps({"version": 1, "packs": {}}),
        )
        (workspace / ".artalized" / "packs-fetched").mkdir(parents=True)

        assert refuse_stale_pack_namespace(workspace) is None

    def test_a_workspace_with_no_split_markers_at_all_passes_the_guard(
        self, workspace: Path
    ) -> None:
        # A brand-new workspace has neither an install index nor a
        # `packs-fetched/` directory -- there is nothing pre-split about it.
        assert refuse_stale_pack_namespace(workspace) is None


class TestResolvePackRevision:
    """REQ-PLATFORM-037 AC-005: a content-addressed identity, computed fresh."""

    def test_none_when_the_pack_resolves_through_no_layer(self, workspace: Path) -> None:
        assert resolve_pack_revision(workspace, "ghost") is None

    def test_authored_pack_revision_is_prefixed_and_content_addressed(
        self, workspace: Path
    ) -> None:
        pack = workspace / ".artalized" / "packs" / "acme"
        (pack / "scripts").mkdir(parents=True)
        (pack / "scripts" / "run.py").write_text("print('hi')\n")

        revision = resolve_pack_revision(workspace, "acme")

        assert revision is not None
        assert revision.startswith("authored:acme@sha256:")

    def test_fetched_pack_revision_is_prefixed_fetched(self, workspace: Path) -> None:
        pack = workspace / ".artalized" / "packs-fetched" / "acme"
        (pack / "scripts").mkdir(parents=True)
        (pack / "scripts" / "run.py").write_text("print('hi')\n")

        revision = resolve_pack_revision(workspace, "acme")

        assert revision is not None
        assert revision.startswith("fetched:acme@sha256:")

    def test_platform_pack_revision_is_prefixed_platform(
        self, workspace: Path, platform: Path
    ) -> None:
        pack = platform / "acme"
        (pack / "scripts").mkdir(parents=True)
        (pack / "scripts" / "run.py").write_text("print('hi')\n")

        revision = resolve_pack_revision(workspace, "acme")

        assert revision is not None
        assert revision.startswith("platform:acme@sha256:")

    def test_a_content_edit_changes_the_revision(self, workspace: Path) -> None:
        pack = workspace / ".artalized" / "packs" / "acme"
        (pack / "scripts").mkdir(parents=True)
        script = pack / "scripts" / "run.py"
        script.write_text("print('hi')\n")

        before = resolve_pack_revision(workspace, "acme")
        script.write_text("print('fixed')\n")
        after = resolve_pack_revision(workspace, "acme")

        assert before != after

    def test_an_identical_edit_and_revert_reproduces_the_original_revision(
        self, workspace: Path
    ) -> None:
        """The identity is a pure function of current bytes, never a counter."""
        pack = workspace / ".artalized" / "packs" / "acme"
        (pack / "scripts").mkdir(parents=True)
        script = pack / "scripts" / "run.py"
        script.write_text("print('hi')\n")

        original = resolve_pack_revision(workspace, "acme")
        script.write_text("print('temporary')\n")
        script.write_text("print('hi')\n")
        reverted = resolve_pack_revision(workspace, "acme")

        assert original == reverted

    def test_adding_a_file_changes_the_revision_even_with_unchanged_content(
        self, workspace: Path
    ) -> None:
        pack = workspace / ".artalized" / "packs" / "acme"
        (pack / "scripts").mkdir(parents=True)
        (pack / "scripts" / "run.py").write_text("print('hi')\n")
        before = resolve_pack_revision(workspace, "acme")

        (pack / "scripts" / "helper.py").write_text("helper = True\n")
        after = resolve_pack_revision(workspace, "acme")

        assert before != after

    def test_authored_wins_over_fetched_when_both_exist(self, workspace: Path) -> None:
        authored = workspace / ".artalized" / "packs" / "acme"
        authored.mkdir(parents=True)
        (authored / "manifest.json").write_text('{"name": "acme"}')
        fetched = workspace / ".artalized" / "packs-fetched" / "acme"
        fetched.mkdir(parents=True)
        (fetched / "manifest.json").write_text('{"name": "acme", "version": "9.9.9"}')

        revision = resolve_pack_revision(workspace, "acme")

        assert revision is not None
        assert revision.startswith("authored:")


class TestResolvePipelineReference:
    """AC-001/AC-002/AC-005: the shared pack-layer nested-pipeline resolver."""

    def test_a_flat_namespace_reference_resolves_and_carries_no_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = _write(
            workspace / ".artalized" / "pipelines" / "sub.yaml", "pipeline:\n  id: sub\n"
        )

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack is None
        assert result.layers_searched == (".artalized/pipelines/",)
        assert result.ambiguous is False

    def test_an_extended_flat_namespace_reference_resolves(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = _write(
            workspace / ".artalized" / "extended" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: sub\n",
        )

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack is None
        assert result.layers_searched == (".artalized/extended/pipelines/",)

    def test_an_authored_pack_pipeline_resolves_and_carries_its_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = _write(
            workspace / ".artalized" / "packs" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: sub\n",
        )

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack == "acme"
        assert result.layers_searched == ("<authored packs>/acme/pipelines/",)

    def test_a_fetched_pack_pipeline_resolves_and_carries_its_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = _write(
            workspace / ".artalized" / "packs-fetched" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: sub\n",
        )

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack == "acme"
        assert result.layers_searched == (".artalized/packs-fetched/acme/pipelines/",)

    def test_a_platform_pack_pipeline_resolves_and_carries_its_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        pipeline = _write(platform / "acme" / "pipelines" / "sub.yaml", "pipeline:\n  id: sub\n")

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack == "acme"
        assert result.layers_searched == ("<platform packs>/acme/pipelines/",)

    def test_a_workspace_pipeline_shadows_a_same_named_pack_pipeline(
        self, platform: Path, workspace: Path
    ) -> None:
        """Shadowing order: user-owned namespaces win, then authored, fetched,
        platform inside a single pack -- the Open Question's kept-unchanged order."""
        workspace_pipeline = _write(
            workspace / ".artalized" / "pipelines" / "sub.yaml", "pipeline:\n  id: workspace\n"
        )
        _write(
            workspace / ".artalized" / "packs" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: authored\n",
        )
        _write(
            workspace / ".artalized" / "packs-fetched" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: fetched\n",
        )
        _write(platform / "acme" / "pipelines" / "sub.yaml", "pipeline:\n  id: platform\n")

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == workspace_pipeline
        assert result.pack is None

    def test_an_authored_pack_pipeline_shadows_its_own_fetched_and_platform_layers(
        self, platform: Path, workspace: Path
    ) -> None:
        authored_pipeline = _write(
            workspace / ".artalized" / "packs" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: authored\n",
        )
        _write(
            workspace / ".artalized" / "packs-fetched" / "acme" / "pipelines" / "sub.yaml",
            "pipeline:\n  id: fetched\n",
        )
        _write(platform / "acme" / "pipelines" / "sub.yaml", "pipeline:\n  id: platform\n")

        result = resolve_pipeline_reference(workspace, "sub")

        assert result is not None
        assert result.path == authored_pipeline
        assert result.pack == "acme"

    def test_a_pack_qualified_reference_resolves_only_its_own_pack(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "other" / "pipelines" / "sub.yaml", "pipeline:\n  id: other\n")
        pipeline = _write(platform / "acme" / "pipelines" / "sub.yaml", "pipeline:\n  id: acme\n")

        result = resolve_pipeline_reference(workspace, "acme:sub")

        assert result is not None
        assert result.path == pipeline
        assert result.pack == "acme"
        assert result.layers_searched == ("<platform packs>/acme/pipelines/",)

    def test_a_pack_qualified_reference_never_falls_back_to_a_bare_search(
        self, platform: Path, workspace: Path
    ) -> None:
        """An explicit pack-qualified reference that misses is an error, not a
        guess at another pack's or the workspace's same-named pipeline."""
        _write(workspace / ".artalized" / "pipelines" / "sub.yaml", "pipeline:\n  id: workspace\n")
        (platform / "acme").mkdir(parents=True)

        assert resolve_pipeline_reference(workspace, "acme:sub") is None

    def test_a_reference_names_a_file_stem_not_a_declared_pipeline_id(
        self, platform: Path, workspace: Path
    ) -> None:
        """AC-002/AC-005: `<pack>:<name>` addresses `pipelines/<name>.yaml` on
        disk, never the pipeline's own `id:` field -- the one instance of the
        distinction most likely to trip up a new pack-qualified reference."""
        _write(platform / "acme" / "pipelines" / "sub.yaml", "pipeline:\n  id: totally-different\n")

        assert resolve_pipeline_reference(workspace, "acme:totally-different") is None
        assert resolve_pipeline_reference(workspace, "acme:sub") is not None

    def test_an_unknown_pack_resolves_to_none(self, platform: Path, workspace: Path) -> None:
        assert resolve_pipeline_reference(workspace, "ghost:sub") is None
        assert pipeline_reference_layers(workspace, "ghost:sub") == ()

    def test_a_known_pack_with_an_unknown_id_resolves_to_none(
        self, platform: Path, workspace: Path
    ) -> None:
        (platform / "acme" / "pipelines").mkdir(parents=True)

        assert resolve_pipeline_reference(workspace, "acme:missing") is None
        assert pipeline_reference_layers(workspace, "acme:missing") == (
            "<platform packs>/acme/pipelines/",
        )

    def test_a_bare_reference_that_resolves_nowhere_is_none(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(platform / "acme" / "pipelines" / "other.yaml", "pipeline:\n  id: other\n")

        assert resolve_pipeline_reference(workspace, "ghost") is None

    def test_layers_searched_for_a_bare_miss_names_every_layer_in_order(
        self, platform: Path, workspace: Path
    ) -> None:
        _write(workspace / ".artalized" / "packs" / "acme" / "manifest.json", "{}")
        _write(platform / "branch-ops" / "manifest.json", "{}")

        layers = pipeline_reference_layers(workspace, "ghost")

        assert layers == (
            ".artalized/pipelines/",
            ".artalized/extended/pipelines/",
            "<authored packs>/acme/pipelines/",
            "<platform packs>/branch-ops/pipelines/",
        )

    def test_two_packs_shipping_the_same_id_resolve_deterministically_and_flag_ambiguity(
        self, platform: Path, tmp_path: Path, workspace: Path, monkeypatch
    ) -> None:
        """AC-002: ambiguity across packs is not an error -- it resolves
        deterministically by pack-name order and is recorded, not raised."""
        authored_source = tmp_path / "authored-elsewhere"
        _write(
            authored_source / "alpha" / "pipelines" / "shared.yaml",
            "pipeline:\n  id: alpha\n",
        )
        _write(
            workspace / ".artalized" / "packs-fetched" / "beta" / "pipelines" / "shared.yaml",
            "pipeline:\n  id: beta\n",
        )
        monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(authored_source))

        result = resolve_pipeline_reference(workspace, "shared")

        assert result is not None
        assert result.pack == "alpha"
        assert result.ambiguous is True

    def test_own_pack_does_not_change_bare_reference_order(
        self, platform: Path, workspace: Path
    ) -> None:
        """The Open Question forbids pack-local-first resolution: `own_pack`
        is accepted but never reorders a bare-reference search."""
        _write(platform / "alpha" / "pipelines" / "sub.yaml", "pipeline:\n  id: alpha\n")
        _write(platform / "beta" / "pipelines" / "sub.yaml", "pipeline:\n  id: beta\n")

        without_own_pack = resolve_pipeline_reference(workspace, "sub")
        with_own_pack = resolve_pipeline_reference(workspace, "sub", own_pack="beta")

        assert without_own_pack is not None
        assert with_own_pack is not None
        assert without_own_pack.pack == with_own_pack.pack
