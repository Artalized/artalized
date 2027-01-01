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

from artalized_server.capabilities import (
    GLOBAL_SCOPE,
    OWNER_ONLY_VERBS,
    UNSCOPED_VERBS,
    VERB_CAPABILITIES,
    VERB_PACK_SOURCES,
    VERB_SCOPE_SOURCES,
    VERB_STABILITY,
    Capability,
    CapabilityValueError,
    PackSource,
    ScopeSource,
    Stability,
    classified_verbs,
    parse_capability,
    required_capability,
    verb_stability,
)


class TestParseCapability:
    def test_parses_each_wire_value(self):
        assert parse_capability("read") is Capability.READ
        assert parse_capability("trigger") is Capability.TRIGGER
        assert parse_capability("write") is Capability.WRITE

    def test_rejects_unknown_value(self):
        with pytest.raises(CapabilityValueError) as excinfo:
            parse_capability("admin")
        assert "read, trigger, write" in str(excinfo.value)

    def test_member_serializes_to_its_wire_value(self):
        assert Capability.TRIGGER == "trigger"
        assert Capability.TRIGGER.value == "trigger"


class TestRequiredCapability:
    def test_unscoped_verb_requires_no_capability(self):
        assert required_capability("logout") is None
        assert required_capability("server.info") is None

    def test_grantable_verb_returns_its_capability(self):
        assert required_capability("runs.get") is Capability.READ
        assert required_capability("trigger_pipeline") is Capability.TRIGGER
        assert required_capability("pipeline.write") is Capability.WRITE

    def test_node_replay_verbs_are_public_and_project_scoped(self):
        assert required_capability("node_history.replay") is Capability.TRIGGER
        assert required_capability("node_history.replay_comparison.get") is Capability.READ
        assert required_capability("node_history.replay_comparisons.list") is Capability.READ
        for verb in (
            "node_history.replay",
            "node_history.replay_comparison.get",
            "node_history.replay_comparisons.list",
        ):
            assert verb_stability(verb) is Stability.PUBLIC
            assert VERB_SCOPE_SOURCES[verb] == (ScopeSource.PROJECT_ID,)

    def test_pipeline_audit_get_is_a_public_project_scoped_read_verb(self):
        assert required_capability("pipeline_audit.get") is Capability.READ
        assert verb_stability("pipeline_audit.get") is Stability.PUBLIC
        assert VERB_SCOPE_SOURCES["pipeline_audit.get"] == (ScopeSource.PROJECT_ID,)
        assert verb_stability("pipeline_analytics.rollup") is Stability.PUBLIC

    def test_deep_audit_verbs_are_public_project_scoped_and_only_get_and_list_are_reads(self):
        assert required_capability("deep_audit.plan") is Capability.TRIGGER
        assert required_capability("deep_audit.get") is Capability.READ
        assert required_capability("deep_audit.list") is Capability.READ
        assert required_capability("deep_audit.approve") is Capability.TRIGGER
        for verb in ("deep_audit.plan", "deep_audit.get", "deep_audit.list", "deep_audit.approve"):
            assert verb_stability(verb) is Stability.PUBLIC
            assert VERB_SCOPE_SOURCES[verb] == (ScopeSource.PROJECT_ID,)

    def test_audit_patch_verbs_are_public_project_scoped_and_only_get_and_list_are_reads(self):
        assert required_capability("audit_patches.plan") is Capability.TRIGGER
        assert required_capability("audit_patches.approve") is Capability.TRIGGER
        assert required_capability("audit_patches.get") is Capability.READ
        assert required_capability("audit_patches.list") is Capability.READ
        for verb in ("plan", "approve", "get", "list"):
            assert verb_stability(f"audit_patches.{verb}") is Stability.PUBLIC
            assert VERB_SCOPE_SOURCES[f"audit_patches.{verb}"] == (ScopeSource.PROJECT_ID,)

    def test_skill_verbs_are_classified_read_and_write(self):
        assert required_capability("skill.read") is Capability.READ
        assert required_capability("skill.write") is Capability.WRITE

    def test_script_read_is_a_public_read_verb_scoped_like_skill_read(self):
        assert required_capability("script.read") is Capability.READ
        assert VERB_SCOPE_SOURCES["script.read"] == VERB_SCOPE_SOURCES["skill.read"]
        assert verb_stability("script.read") is Stability.PUBLIC

    def test_owner_only_verb_is_not_grantable(self):
        with pytest.raises(CapabilityValueError) as excinfo:
            required_capability("allowlist_add")
        assert "owner-only" in str(excinfo.value)

    def test_unknown_verb_raises_rather_than_defaulting(self):
        with pytest.raises(CapabilityValueError) as excinfo:
            required_capability("totally_made_up")
        assert "no capability classification" in str(excinfo.value)


class TestClassificationIsPartitioned:
    def test_categories_do_not_overlap(self):
        grantable = frozenset(VERB_CAPABILITIES)
        assert not grantable & UNSCOPED_VERBS
        assert not grantable & OWNER_ONLY_VERBS
        assert not UNSCOPED_VERBS & OWNER_ONLY_VERBS

    def test_classified_verbs_is_the_union(self):
        expected = frozenset(VERB_CAPABILITIES) | UNSCOPED_VERBS | OWNER_ONLY_VERBS
        assert classified_verbs() == expected

    def test_platform_administration_is_never_grantable(self):
        # A grant must not be able to hand an add-on the platform's own
        # governance surface, including the add-on governance verbs themselves.
        for verb in (
            "admin_restart",
            "server.upgrade",
            "auth_mode.set",
            "allowlist_add",
            "addon_grant_add",
            "addon_register",
            "config_show",
            "audit_list",
        ):
            assert verb in OWNER_ONLY_VERBS
            assert verb not in VERB_CAPABILITIES

    def test_rename_project_matches_add_project_classification(self):
        # REQ-UI-075 AC-004 / Open Questions: rename_project keeps the same
        # owner-only classification as add_project rather than becoming a
        # scoped WRITE verb over PROJECT_ID -- no add-on grant can unlock
        # either project-registry verb.
        assert "rename_project" in OWNER_ONLY_VERBS
        assert "rename_project" not in VERB_CAPABILITIES

    def test_remove_project_matches_add_project_classification(self):
        # REQ-UI-076 AC-005: deregistering a project revokes every allowlisted
        # participant's reach into its workspace, so it stays owner-only and
        # ungrantable -- listed in OWNER_ONLY_VERBS, absent from the grantable
        # verb set, exactly like add_project and rename_project.
        assert "remove_project" in OWNER_ONLY_VERBS
        assert "remove_project" not in VERB_CAPABILITIES


class TestGlobalScope:
    def test_global_scope_sentinel_is_stable(self):
        assert GLOBAL_SCOPE == "*"


class TestStabilityClassification:
    def test_stability_covers_exactly_the_classified_verbs(self):
        # One pure module classifies every verb, on both axes: a verb with a
        # capability classification but no stability entry (or the reverse)
        # is a hard failure here rather than an unlabelled published surface.
        assert frozenset(VERB_STABILITY) == classified_verbs()

    def test_owner_only_governance_is_never_public(self):
        # No grant can unlock the governance surface, so publishing it as a
        # stable contract would promise stability for an operator-only surface.
        for verb in OWNER_ONLY_VERBS:
            assert VERB_STABILITY[verb] is Stability.INTERNAL

    def test_unscoped_connection_lifecycle_verbs_are_public(self):
        for verb in UNSCOPED_VERBS:
            assert VERB_STABILITY[verb] is Stability.PUBLIC

    def test_deprecated_read_verbs_are_internal(self):
        # Grantable but deprecated: the compatibility policy cannot promise a
        # surface the platform is already steering clients away from.
        assert VERB_STABILITY["pipeline.scan_hitl"] is Stability.INTERNAL
        assert VERB_STABILITY["pipeline.scan_inputs"] is Stability.INTERNAL

    def test_verb_stability_raises_on_an_unclassified_verb(self):
        with pytest.raises(CapabilityValueError):
            verb_stability("no.such.verb")

    def test_verb_stability_returns_the_classification(self):
        assert verb_stability("runs.get") is Stability.PUBLIC
        assert verb_stability("addon_register") is Stability.INTERNAL

    def test_member_serializes_to_its_wire_value(self):
        assert Stability.PUBLIC == "public"
        assert Stability.INTERNAL == "internal"


class TestRunsContinueClassification:
    """REQ-PIPELINE-134 AC-001: the verb is entered in every table that classifies a verb."""

    def test_it_is_a_public_trigger_verb_scoped_by_project_and_run(self):
        assert VERB_CAPABILITIES["runs.continue"] is Capability.TRIGGER
        assert required_capability("runs.continue") is Capability.TRIGGER
        assert VERB_SCOPE_SOURCES["runs.continue"] == (
            ScopeSource.PROJECT_ID,
            ScopeSource.RUN_ID,
        )
        assert VERB_STABILITY["runs.continue"] is Stability.PUBLIC
        assert verb_stability("runs.continue") is Stability.PUBLIC

    def test_the_pack_checked_is_the_one_of_the_source_runs_pipeline(self):
        assert VERB_PACK_SOURCES["runs.continue"] is PackSource.PIPELINE_PROVENANCE

    def test_it_is_a_classified_verb(self):
        assert "runs.continue" in classified_verbs()
