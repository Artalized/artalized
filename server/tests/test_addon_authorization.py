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

from artalized_server.addons import evaluate_addon_request
from artalized_server.capabilities import GLOBAL_SCOPE, NO_PACK, VERB_CAPABILITIES
from artalized_server.state import AddonGrantRow


def _grant(capability: str, scope: str, pack: str = NO_PACK) -> AddonGrantRow:
    return AddonGrantRow(
        identity="atlas@addons.example",
        capability=capability,
        scope=scope,
        granted_at="2026-01-01T00:00:00Z",
        pack=pack,
    )


class TestDenyByDefault:
    def test_an_identity_with_no_grants_is_denied_every_scoped_verb(self):
        for verb in VERB_CAPABILITIES:
            decision = evaluate_addon_request(verb, "proj-a", [])
            assert decision.allowed is False, verb
            assert decision.reason == "capability_not_granted"

    def test_denial_names_the_missing_capability_and_scope(self):
        decision = evaluate_addon_request("runs.get", "proj-a", [])
        assert decision.capability == "read"
        assert decision.scope == "proj-a"
        assert "read" in decision.message
        assert "proj-a" in decision.message

    def test_an_unclassified_verb_is_denied_rather_than_admitted(self):
        decision = evaluate_addon_request("some.future.verb", "proj-a", [])
        assert decision.allowed is False
        assert decision.reason == "unclassified_verb"


class TestUnscopedVerbs:
    def test_connection_lifecycle_verbs_need_no_grant(self):
        for verb in ("logout", "server.info"):
            decision = evaluate_addon_request(verb, GLOBAL_SCOPE, [])
            assert decision.allowed is True
            assert decision.reason == "unscoped_verb"
            assert decision.capability is None


class TestOwnerOnlyVerbs:
    def test_platform_governance_is_denied_even_with_every_grant(self):
        every_grant = [
            _grant("read", GLOBAL_SCOPE),
            _grant("trigger", GLOBAL_SCOPE),
            _grant("write", GLOBAL_SCOPE),
        ]
        for verb in ("admin_restart", "allowlist_add", "addon_grant_add", "audit_list"):
            decision = evaluate_addon_request(verb, GLOBAL_SCOPE, every_grant)
            assert decision.allowed is False, verb
            assert decision.reason == "owner_only_verb"


class TestScopedGrantMatching:
    def test_a_matching_workspace_grant_allows(self):
        decision = evaluate_addon_request("runs.get", "proj-a", [_grant("read", "proj-a")])
        assert decision.allowed is True
        assert decision.reason == "grant_matched"
        assert decision.capability == "read"

    def test_a_grant_on_another_workspace_does_not_carry_over(self):
        decision = evaluate_addon_request("runs.get", "proj-b", [_grant("read", "proj-a")])
        assert decision.allowed is False
        assert decision.reason == "capability_not_granted"

    def test_a_grant_of_another_capability_does_not_carry_over(self):
        decision = evaluate_addon_request("trigger_pipeline", "proj-a", [_grant("read", "proj-a")])
        assert decision.allowed is False
        assert decision.capability == "trigger"

    def test_read_does_not_imply_write_or_trigger(self):
        grants = [_grant("read", GLOBAL_SCOPE)]
        assert evaluate_addon_request("pipeline.write", "proj-a", grants).allowed is False
        assert evaluate_addon_request("runs.cancel", "proj-a", grants).allowed is False

    def test_read_alone_may_call_pipeline_validate(self):
        decision = evaluate_addon_request("pipeline.validate", "proj-a", [_grant("read", "proj-a")])
        assert decision.allowed is True
        assert decision.capability == "read"

    def test_write_does_not_imply_read(self):
        grants = [_grant("write", GLOBAL_SCOPE)]
        assert evaluate_addon_request("runs.get", "proj-a", grants).allowed is False


class TestGlobalScope:
    def test_a_global_grant_covers_any_workspace(self):
        grants = [_grant("read", GLOBAL_SCOPE)]
        assert evaluate_addon_request("runs.get", "proj-a", grants).allowed is True
        assert evaluate_addon_request("runs.get", "proj-z", grants).allowed is True

    def test_a_workspace_grant_never_satisfies_a_global_request(self):
        # `list_projects` names no workspace, so it resolves to the global scope.
        decision = evaluate_addon_request("list_projects", GLOBAL_SCOPE, [_grant("read", "proj-a")])
        assert decision.allowed is False
        assert decision.reason == "capability_not_granted"

    def test_a_global_grant_satisfies_a_global_request(self):
        decision = evaluate_addon_request(
            "list_projects", GLOBAL_SCOPE, [_grant("read", GLOBAL_SCOPE)]
        )
        assert decision.allowed is True


class TestRevocationSemantics:
    def test_dropping_the_grant_flips_the_decision_for_the_same_verb(self):
        grants = [_grant("read", "proj-a")]
        assert evaluate_addon_request("runs.get", "proj-a", grants).allowed is True
        # The decision is a pure function of the grants passed in, so the caller
        # re-reading the store after a revocation observes the flip immediately.
        assert evaluate_addon_request("runs.get", "proj-a", []).allowed is False

    def test_narrowing_a_global_grant_to_one_workspace_denies_the_others(self):
        assert (
            evaluate_addon_request("runs.get", "proj-b", [_grant("read", GLOBAL_SCOPE)]).allowed
            is True
        )
        assert (
            evaluate_addon_request("runs.get", "proj-b", [_grant("read", "proj-a")]).allowed
            is False
        )


class TestPackQualifiedGrants:
    """REQ-SERVER-033: a grant may carry an optional pack qualifier."""

    def test_an_unqualified_grant_keeps_todays_meaning_for_any_target_pack(self):
        grants = [_grant("trigger", "proj-a")]
        for target_pack in (NO_PACK, "artalized/demo", "artalized/other"):
            decision = evaluate_addon_request("trigger_pipeline", "proj-a", grants, target_pack)
            assert decision.allowed is True, target_pack
            assert decision.reason == "grant_matched"

    def test_a_pack_qualified_grant_admits_only_its_own_pack(self):
        grants = [_grant("trigger", "proj-a", "artalized/demo")]
        decision = evaluate_addon_request("trigger_pipeline", "proj-a", grants, "artalized/demo")
        assert decision.allowed is True
        assert decision.reason == "grant_matched"

    def test_a_pack_qualified_grant_denies_a_different_pack(self):
        grants = [_grant("trigger", "proj-a", "artalized/demo")]
        decision = evaluate_addon_request("trigger_pipeline", "proj-a", grants, "artalized/other")
        assert decision.allowed is False
        assert decision.reason == "pack_not_covered"
        assert "artalized/demo" in decision.message
        assert "artalized/other" in decision.message

    def test_a_pack_qualified_grant_denies_a_target_with_no_pack_provenance(self):
        grants = [_grant("trigger", "proj-a", "artalized/demo")]
        decision = evaluate_addon_request("trigger_pipeline", "proj-a", grants, NO_PACK)
        assert decision.allowed is False
        assert decision.reason == "pack_not_covered"
        # The message must state that the target carries no pack provenance
        # rather than interpolating the empty string as if it were a pack name.
        assert "no pack provenance" in decision.message
        assert "''" not in decision.message
        assert "artalized/demo" in decision.message

    def test_a_pack_qualified_grant_never_covers_a_verb_with_no_pack_dimension(self):
        # runs.list has no pack dimension: its target_pack always resolves to
        # NO_PACK regardless of what a caller attaches, so a pack-qualified
        # grant can never cover it -- only an unqualified grant admits it. The
        # denial still names the mismatch (pack_not_covered), same as any other
        # target whose resolved pack the grant's qualifier does not cover.
        grants = [_grant("read", "proj-a", "artalized/demo")]
        decision = evaluate_addon_request("runs.list", "proj-a", grants, NO_PACK)
        assert decision.allowed is False
        assert decision.reason == "pack_not_covered"

    def test_no_matching_capability_or_scope_at_all_reports_plain_denial(self):
        # No grant matches capability+scope in the first place -- the pack
        # qualifier never enters into it, so the denial stays the plain,
        # pre-existing reason.
        grants = [_grant("write", "proj-b", "artalized/demo")]
        decision = evaluate_addon_request("runs.list", "proj-a", grants, NO_PACK)
        assert decision.allowed is False
        assert decision.reason == "capability_not_granted"

    def test_composition_unqualified_read_plus_pack_qualified_trigger(self):
        """The documented composition: wide read, narrow trigger."""
        grants = [
            _grant("read", "proj-a"),
            _grant("trigger", "proj-a", "artalized/demo"),
        ]
        assert evaluate_addon_request("branches.list", "proj-a", grants).allowed is True
        assert (
            evaluate_addon_request("trigger_pipeline", "proj-a", grants, "artalized/demo").allowed
            is True
        )
        assert (
            evaluate_addon_request("trigger_pipeline", "proj-a", grants, "artalized/other").allowed
            is False
        )
        assert (
            evaluate_addon_request("trigger_pipeline", "proj-a", grants, NO_PACK).allowed is False
        )
