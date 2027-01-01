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

"""Validation of the add-on manifest: schema, vocabulary and major pinning."""

import pytest

from artalized_server.capabilities import Capability
from artalized_server.manifest import (
    INCOMPATIBLE_API_MAJOR,
    INVALID_MANIFEST,
    MANIFEST_VERSION,
    ManifestValidationError,
    PackDependency,
    parse_manifest,
)
from artalized_server.pack_capabilities import CapabilityKind
from artalized_server.public_api import PUBLIC_API_MAJOR


def _well_formed(**overrides) -> dict:
    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "addon": "branch-atlas",
        "name": "Branch Atlas",
        "version": "0.1.0",
        "api_major": PUBLIC_API_MAJOR,
        "capabilities": [
            {"capability": "read", "scope": "*"},
            {"capability": "trigger", "scope": "project-1"},
        ],
    }
    manifest.update(overrides)
    return manifest


def _rejection(payload, **kwargs) -> ManifestValidationError:
    with pytest.raises(ManifestValidationError) as excinfo:
        parse_manifest(payload, **kwargs)
    return excinfo.value


class TestWellFormedManifest:
    def test_is_accepted_with_grant_vocabulary_capabilities(self):
        manifest = parse_manifest(_well_formed())
        assert manifest.addon == "branch-atlas"
        assert manifest.name == "Branch Atlas"
        assert manifest.version == "0.1.0"
        assert manifest.api_major == PUBLIC_API_MAJOR
        declared = [(entry.capability, entry.scope) for entry in manifest.capabilities]
        assert declared == [(Capability.READ, "*"), (Capability.TRIGGER, "project-1")]

    def test_optional_metadata_is_carried(self):
        manifest = parse_manifest(
            _well_formed(description="Git branch overview", homepage="https://example.com")
        )
        assert manifest.description == "Git branch overview"
        assert manifest.homepage == "https://example.com"

    def test_empty_capability_list_is_a_valid_request_for_nothing(self):
        manifest = parse_manifest(_well_formed(capabilities=[]))
        assert manifest.capabilities == ()

    def test_wire_round_trip_is_canonical(self):
        manifest = parse_manifest(_well_formed(description="d"))
        again = parse_manifest(manifest.as_wire())
        assert again == manifest


class TestDeclaredPackQualifier:
    """REQ-SERVER-033 AC-004: a manifest entry may carry the grant store's pack qualifier."""

    def test_a_capability_entry_may_declare_a_pack_qualifier(self):
        manifest = parse_manifest(
            _well_formed(
                capabilities=[
                    {"capability": "trigger", "scope": "project-1", "pack": "artalized/demo"}
                ]
            )
        )
        (entry,) = manifest.capabilities
        assert entry.capability == Capability.TRIGGER
        assert entry.scope == "project-1"
        assert entry.pack == "artalized/demo"

    def test_omitting_pack_declares_an_unqualified_request(self):
        manifest = parse_manifest(_well_formed(capabilities=[{"capability": "read", "scope": "*"}]))
        (entry,) = manifest.capabilities
        assert entry.pack is None

    def test_wire_form_omits_pack_when_unqualified(self):
        manifest = parse_manifest(_well_formed(capabilities=[{"capability": "read", "scope": "*"}]))
        assert manifest.as_wire()["capabilities"] == [{"capability": "read", "scope": "*"}]

    def test_wire_form_carries_pack_when_qualified(self):
        manifest = parse_manifest(
            _well_formed(
                capabilities=[{"capability": "trigger", "scope": "*", "pack": "artalized/demo"}]
            )
        )
        assert manifest.as_wire()["capabilities"] == [
            {"capability": "trigger", "scope": "*", "pack": "artalized/demo"}
        ]

    def test_pack_round_trips_through_reparsing(self):
        manifest = parse_manifest(
            _well_formed(
                capabilities=[{"capability": "trigger", "scope": "*", "pack": "artalized/demo"}]
            )
        )
        again = parse_manifest(manifest.as_wire())
        assert again == manifest

    def test_an_empty_pack_is_rejected(self):
        error = _rejection(
            _well_formed(capabilities=[{"capability": "read", "scope": "*", "pack": ""}])
        )
        assert error.code == INVALID_MANIFEST
        assert error.field == "capabilities[0].pack"

    def test_a_non_string_pack_is_rejected(self):
        error = _rejection(
            _well_formed(capabilities=[{"capability": "read", "scope": "*", "pack": 7}])
        )
        assert error.code == INVALID_MANIFEST
        assert error.field == "capabilities[0].pack"


class TestDeclaredPackDependencies:
    """The second, separate vocabulary: pack capabilities, never grant verbs."""

    def test_entries_parse_into_a_field_of_their_own(self):
        manifest = parse_manifest(
            _well_formed(
                pack_dependencies=[
                    {"capability": "branch-graph", "kind": "query"},
                    {"capability": "release-notes"},
                ]
            )
        )
        assert manifest.pack_dependencies == (
            PackDependency(capability="branch-graph", kind=CapabilityKind.QUERY),
            PackDependency(capability="release-notes"),
        )
        # The grant-vocabulary array is untouched by the pack vocabulary: a pack
        # dependency can never be read as a capability request.
        declared = [(entry.capability, entry.scope) for entry in manifest.capabilities]
        assert declared == [(Capability.READ, "*"), (Capability.TRIGGER, "project-1")]

    def test_an_omitted_field_stays_absent_rather_than_defaulted(self):
        manifest = parse_manifest(_well_formed())
        assert manifest.pack_dependencies is None
        assert "pack_dependencies" not in manifest.as_wire()

    def test_a_declared_empty_array_is_distinct_from_an_omitted_field(self):
        manifest = parse_manifest(_well_formed(pack_dependencies=[]))
        assert manifest.pack_dependencies == ()
        assert manifest.as_wire()["pack_dependencies"] == []

    def test_wire_round_trip_is_canonical(self):
        manifest = parse_manifest(
            _well_formed(pack_dependencies=[{"capability": "branch-graph", "kind": "subscribe"}])
        )
        assert parse_manifest(manifest.as_wire()) == manifest

    def test_a_non_list_field_is_rejected(self):
        error = _rejection(_well_formed(pack_dependencies={"capability": "branch-graph"}))
        assert error.code == INVALID_MANIFEST
        assert error.field == "pack_dependencies"

    def test_a_non_object_entry_names_its_index(self):
        error = _rejection(_well_formed(pack_dependencies=["branch-graph"]))
        assert error.field == "pack_dependencies[0]"

    def test_a_missing_capability_name_names_the_entry_field(self):
        error = _rejection(_well_formed(pack_dependencies=[{"kind": "query"}]))
        assert error.field == "pack_dependencies[0].capability"

    def test_an_unknown_entry_field_is_rejected(self):
        error = _rejection(
            _well_formed(pack_dependencies=[{"capability": "branch-graph", "scope": "project-1"}])
        )
        assert error.code == INVALID_MANIFEST
        # Naming `scope` is the point: it is the grant vocabulary leaking into
        # the pack vocabulary, and the two must never mix.
        assert error.field == "pack_dependencies[0].scope"

    def test_an_invalid_kind_is_rejected(self):
        error = _rejection(
            _well_formed(pack_dependencies=[{"capability": "branch-graph", "kind": "read"}])
        )
        assert error.code == INVALID_MANIFEST
        assert error.field == "pack_dependencies[0].kind"

    def test_a_grant_verb_is_not_a_pack_dependency_kind(self):
        for verb in ("read", "trigger", "write"):
            error = _rejection(
                _well_formed(pack_dependencies=[{"capability": "branch-graph", "kind": verb}])
            )
            assert error.field == "pack_dependencies[0].kind"


class TestMalformedManifest:
    def test_non_object_manifest_is_rejected(self):
        error = _rejection(["not", "an", "object"])
        assert error.code == INVALID_MANIFEST
        assert error.field == "manifest"

    def test_missing_required_field_names_the_field(self):
        payload = _well_formed()
        del payload["name"]
        error = _rejection(payload)
        assert error.code == INVALID_MANIFEST
        assert error.field == "name"

    def test_unknown_top_level_field_is_rejected(self):
        error = _rejection(_well_formed(surprise=True))
        assert error.code == INVALID_MANIFEST
        assert error.field == "surprise"

    def test_wrong_manifest_version_is_rejected(self):
        error = _rejection(_well_formed(manifest_version=99))
        assert error.field == "manifest_version"

    def test_unknown_capability_value_names_the_entry(self):
        error = _rejection(_well_formed(capabilities=[{"capability": "admin", "scope": "*"}]))
        assert error.code == INVALID_MANIFEST
        assert error.field == "capabilities[0].capability"

    def test_malformed_scope_names_the_entry(self):
        error = _rejection(_well_formed(capabilities=[{"capability": "read", "scope": 7}]))
        assert error.field == "capabilities[0].scope"

    def test_domain_keyed_capability_shape_is_rejected(self):
        # The provisional reference-add-on shape declared capabilities as a
        # domain-keyed object; the published vocabulary is exactly the grant
        # store's flat {capability, scope} entries.
        error = _rejection(_well_formed(capabilities={"read": ["branch-graph"]}))
        assert error.field == "capabilities"

    def test_richer_than_grant_vocabulary_is_rejected(self):
        error = _rejection(
            _well_formed(
                capabilities=[{"capability": "read", "scope": "*", "pipeline": "integrate"}]
            )
        )
        assert error.field == "capabilities[0].pipeline"

    def test_non_integer_api_major_is_rejected(self):
        error = _rejection(_well_formed(api_major="1"))
        assert error.field == "api_major"

    def test_boolean_api_major_is_rejected(self):
        error = _rejection(_well_formed(api_major=True))
        assert error.field == "api_major"


class TestMajorPinning:
    def test_incompatible_major_is_rejected_with_its_own_code(self):
        error = _rejection(_well_formed(api_major=PUBLIC_API_MAJOR + 1))
        assert error.code == INCOMPATIBLE_API_MAJOR
        assert error.field == "api_major"
        assert str(PUBLIC_API_MAJOR) in str(error)

    def test_served_major_can_be_overridden_for_forward_tests(self):
        manifest = parse_manifest(_well_formed(api_major=2), served_major=2)
        assert manifest.api_major == 2
