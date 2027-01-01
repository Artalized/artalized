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


import pytest

from artalized_pipeline.contract import (
    ContractValidationError,
    node_artifact,
    node_directory,
    parse_node_reference,
    validate_workflow_directory,
)


class TestParseNodeReference:
    def test_bare_reference_returns_none_pack(self):
        assert parse_node_reference("implement") == (None, "implement")

    def test_bare_reference_with_dots_allowed(self):
        # Existing contracts use dotted names like 'acme.review'.
        assert parse_node_reference("acme.review") == (
            None,
            "acme.review",
        )

    def test_qualified_reference_splits_on_colon(self):
        assert parse_node_reference("acme:implement") == (
            "acme",
            "implement",
        )

    def test_empty_reference_rejected(self):
        with pytest.raises(ContractValidationError):
            parse_node_reference("")

    def test_whitespace_only_reference_rejected(self):
        with pytest.raises(ContractValidationError):
            parse_node_reference("   ")

    def test_empty_pack_component_rejected(self):
        with pytest.raises(ContractValidationError) as exc_info:
            parse_node_reference(":implement")

        assert "pack name is empty" in str(exc_info.value)

    def test_empty_node_component_rejected(self):
        with pytest.raises(ContractValidationError) as exc_info:
            parse_node_reference("acme:")

        assert "node name is empty" in str(exc_info.value)

    def test_multiple_colons_rejected(self):
        with pytest.raises(ContractValidationError) as exc_info:
            parse_node_reference("foo:bar:baz")

        assert "single colon" in str(exc_info.value)

    def test_node_component_with_slash_is_preserved_whole(self):
        # REQ-EXTENSION-028 AC-004: a node bundle is namespaced by its owning
        # workflow, so the node half of a qualified reference carries a slash
        # (`<workflow-slug>/<node_id>`). Splitting on `:` must leave it intact
        # rather than treating the slash as a further reference boundary.
        assert parse_node_reference("acme:acme-review/greet") == (
            "acme",
            "acme-review/greet",
        )


class TestNodeDirectory:
    def test_bare_reference_resolves_in_user_namespace(self, tmp_path):
        resolved = node_directory(tmp_path, "implement")

        assert resolved == tmp_path / ".artalized" / "nodes" / "implement"

    def test_qualified_reference_resolves_in_pack_namespace(self, tmp_path):
        resolved = node_directory(tmp_path, "acme:implement")

        expected = tmp_path / ".artalized" / "packs" / "acme" / "nodes" / "implement"
        assert resolved == expected

    def test_user_and_pack_same_bare_name_address_different_paths(self, tmp_path):
        user_dir = node_directory(tmp_path, "build")
        pack_dir = node_directory(tmp_path, "noop:build")

        assert user_dir != pack_dir

    def test_nested_workflow_namespaced_reference_resolves_under_pack(self, tmp_path):
        # REQ-EXTENSION-028 AC-004: `<pack>:<workflow-slug>/<node_id>` must
        # resolve to `nodes/<workflow-slug>/<node_id>/`, not to a single flat
        # segment literally named "<workflow-slug>/<node_id>".
        resolved = node_directory(tmp_path, "acme:acme-review/greet")

        expected = tmp_path / ".artalized" / "packs" / "acme" / "nodes" / "acme-review" / "greet"
        assert resolved == expected


class TestNodeArtifact:
    def test_nested_workflow_namespaced_reference_finds_bundle_file(self, tmp_path):
        # Proves the resolver a binding actually uses at runtime -- not just
        # the path-shaping helper above -- honours the namespaced address.
        bundle_dir = tmp_path / ".artalized" / "packs" / "acme" / "nodes" / "acme-review" / "greet"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "context.md").write_text("hello")

        resolved = node_artifact(tmp_path, "acme:acme-review/greet", "context.md")

        assert resolved == bundle_dir / "context.md"

    def test_two_workflows_sharing_a_fragment_id_resolve_to_distinct_bundles(self, tmp_path):
        # AC-004's collision-proof: two workflows each declaring a fragment
        # named "greet" must resolve to two different files once namespaced,
        # where a flat `nodes/greet/` layout could only ever hold one.
        pack_root = tmp_path / ".artalized" / "packs" / "acme" / "nodes"
        review_bundle = pack_root / "acme-review" / "greet"
        breakdown_bundle = pack_root / "acme-breakdown" / "greet"
        review_bundle.mkdir(parents=True)
        breakdown_bundle.mkdir(parents=True)
        (review_bundle / "context.md").write_text("review greet")
        (breakdown_bundle / "context.md").write_text("breakdown greet")

        review_resolved = node_artifact(tmp_path, "acme:acme-review/greet", "context.md")
        breakdown_resolved = node_artifact(tmp_path, "acme:acme-breakdown/greet", "context.md")

        assert review_resolved != breakdown_resolved
        assert review_resolved.read_text() == "review greet"
        assert breakdown_resolved.read_text() == "breakdown greet"


class TestValidateWorkflowDirectory:
    def test_user_directory_passes(self, tmp_path):
        node_dir = tmp_path / ".artalized" / "nodes" / "implement"
        node_dir.mkdir(parents=True)

        validate_workflow_directory(tmp_path, "implement")

    def test_pack_directory_passes(self, tmp_path):
        node_dir = tmp_path / ".artalized" / "packs" / "acme" / "nodes" / "implement"
        node_dir.mkdir(parents=True)

        validate_workflow_directory(tmp_path, "acme:implement")

    def test_raises_when_user_directory_missing(self, tmp_path):
        with pytest.raises(ContractValidationError) as exc_info:
            validate_workflow_directory(tmp_path, "missing_node")

        assert "missing_node" in str(exc_info.value)

    def test_raises_when_pack_directory_missing(self, tmp_path):
        with pytest.raises(ContractValidationError) as exc_info:
            validate_workflow_directory(tmp_path, "noop:missing")

        assert "noop:missing" in str(exc_info.value)
        assert str(tmp_path / ".artalized" / "packs" / "noop") in str(exc_info.value)

    def test_user_node_does_not_fall_back_to_pack_namespace(self, tmp_path):
        # A pack-owned directory must NOT satisfy a bare reference; the
        # two forms address distinct identifiers (OQ-A-001 option b).
        pack_dir = tmp_path / ".artalized" / "packs" / "noop" / "nodes" / "shared"
        pack_dir.mkdir(parents=True)

        with pytest.raises(ContractValidationError):
            validate_workflow_directory(tmp_path, "shared")

    def test_pack_node_does_not_fall_back_to_user_namespace(self, tmp_path):
        user_dir = tmp_path / ".artalized" / "nodes" / "shared"
        user_dir.mkdir(parents=True)

        with pytest.raises(ContractValidationError):
            validate_workflow_directory(tmp_path, "noop:shared")

    def test_user_and_pack_nodes_with_same_bare_name_coexist(self, tmp_path):
        user_dir = tmp_path / ".artalized" / "nodes" / "implement"
        pack_dir = tmp_path / ".artalized" / "packs" / "acme" / "nodes" / "implement"
        user_dir.mkdir(parents=True)
        pack_dir.mkdir(parents=True)

        validate_workflow_directory(tmp_path, "implement")
        validate_workflow_directory(tmp_path, "acme:implement")

    def test_error_message_includes_expected_path(self, tmp_path):
        with pytest.raises(ContractValidationError) as exc_info:
            validate_workflow_directory(tmp_path, "review")

        expected_path = str(tmp_path / ".artalized" / "nodes" / "review")
        assert expected_path in str(exc_info.value)

    def test_malformed_reference_is_rejected(self, tmp_path):
        with pytest.raises(ContractValidationError):
            validate_workflow_directory(tmp_path, "pack:node:extra")
