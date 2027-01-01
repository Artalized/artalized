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

"""Per-pack sandbox capability grants (REQ-SECURITY-004).

A different grant dimension than the add-on grant store: the principal here is
a *pack*, not a connected add-on identity, and the only capability today is
``oauth_session`` (REQ-SECURITY-004's narrowing of the REQ-SECURITY-003
OAuth-session credential grant). These tests cover the store's CRUD surface and
the deny-by-default / no-implicit-cross-pack-extension covering rule
(``pack_holds_capability``) that the pipeline engine's own raw-sqlite read
(``pipeline/tests/test_runner_sandbox.py``) mirrors independently.
"""

import pytest

from artalized_server.capabilities import NO_PACK, PackSandboxCapability
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def store(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield store
    store.close()


class TestPackCapabilityGrantCrud:
    def test_ungranted_pack_holds_nothing(self, store):
        assert store.list_pack_capability_grants("acme/tools") == []
        assert not store.pack_holds_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)

    def test_grant_then_list(self, store):
        row = store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert row.pack == "acme/tools"
        assert row.capability == "oauth_session"
        assert row.granted_at

        grants = store.list_pack_capability_grants("acme/tools")
        assert [(g.pack, g.capability) for g in grants] == [("acme/tools", "oauth_session")]

    def test_grant_is_idempotent_and_preserves_granted_at(self, store):
        first = store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        second = store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert second.granted_at == first.granted_at

    def test_revoke_reports_whether_a_grant_was_removed(self, store):
        store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert (
            store.revoke_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION) is True
        )
        assert (
            store.revoke_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION) is False
        )
        assert store.list_pack_capability_grants("acme/tools") == []

    def test_list_without_a_pack_filter_lists_every_grant(self, store):
        store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        store.grant_pack_capability("acme/other", PackSandboxCapability.OAUTH_SESSION)
        grants = store.list_pack_capability_grants()
        assert sorted(g.pack for g in grants) == ["acme/other", "acme/tools"]

    def test_generation_counter_bumps_on_grant_and_revoke(self, store):
        before = store.pack_capability_grant_generation
        store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        after_grant = store.pack_capability_grant_generation
        assert after_grant > before
        store.revoke_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert store.pack_capability_grant_generation > after_grant


class TestPackCapabilityCoverage:
    """Deny-by-default, no implicit cross-pack extension (AC-002)."""

    def test_named_pack_grant_does_not_cover_a_different_pack(self, store):
        store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert store.pack_holds_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert not store.pack_holds_capability("acme/other", PackSandboxCapability.OAUTH_SESSION)

    def test_named_pack_grant_does_not_cover_a_no_pack_target(self, store):
        store.grant_pack_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert not store.pack_holds_capability(NO_PACK, PackSandboxCapability.OAUTH_SESSION)

    def test_unqualified_grant_covers_any_named_pack(self, store):
        store.grant_pack_capability(NO_PACK, PackSandboxCapability.OAUTH_SESSION)
        assert store.pack_holds_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)
        assert store.pack_holds_capability("acme/other", PackSandboxCapability.OAUTH_SESSION)

    def test_unqualified_grant_covers_a_no_pack_target(self, store):
        store.grant_pack_capability(NO_PACK, PackSandboxCapability.OAUTH_SESSION)
        assert store.pack_holds_capability(NO_PACK, PackSandboxCapability.OAUTH_SESSION)


def test_parse_pack_capability_round_trips_the_enum():
    from artalized_server.capabilities import parse_pack_sandbox_capability

    assert parse_pack_sandbox_capability("oauth_session") is PackSandboxCapability.OAUTH_SESSION


class TestGitSigningCapability:
    def test_wire_value_is_git_signing(self):
        assert PackSandboxCapability.GIT_SIGNING.value == "git_signing"

    def test_parse_round_trips_git_signing(self):
        from artalized_server.capabilities import parse_pack_sandbox_capability

        assert parse_pack_sandbox_capability("git_signing") is PackSandboxCapability.GIT_SIGNING

    def test_absent_by_default(self, store):
        assert not store.pack_holds_capability("acme/tools", PackSandboxCapability.GIT_SIGNING)
        assert store.list_pack_capability_grants() == []

    def test_grant_is_independent_of_oauth_session(self, store):
        store.grant_pack_capability("acme/tools", PackSandboxCapability.GIT_SIGNING)
        assert store.pack_holds_capability("acme/tools", PackSandboxCapability.GIT_SIGNING)
        assert not store.pack_holds_capability("acme/tools", PackSandboxCapability.OAUTH_SESSION)


def test_parse_pack_capability_rejects_unknown_values():
    from artalized_server.capabilities import (
        PackSandboxCapabilityValueError,
        parse_pack_sandbox_capability,
    )

    with pytest.raises(PackSandboxCapabilityValueError):
        parse_pack_sandbox_capability("not-a-real-capability")
