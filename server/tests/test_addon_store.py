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

from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def store(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield store
    store.close()


class TestAddonRegistry:
    def test_register_returns_the_persisted_row(self, store):
        row = store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        assert row.identity == "atlas@addons.example"
        assert row.label == "Branch Atlas"
        assert row.added_at

    def test_unregistered_identity_is_absent(self, store):
        assert store.get_addon_identity("nobody@example.com") is None

    def test_register_is_idempotent_and_only_refreshes_the_label(self, store):
        first = store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        second = store.register_addon_identity("atlas@addons.example", "Atlas v2")
        assert second.label == "Atlas v2"
        assert second.added_at == first.added_at
        assert len(store.list_addon_identities()) == 1

    def test_renaming_never_touches_existing_grants(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        store.register_addon_identity("atlas@addons.example", "Atlas v2")
        grants = store.list_addon_grants("atlas@addons.example")
        assert [(g.capability, g.scope) for g in grants] == [("read", "proj-a")]

    def test_unregister_reports_whether_an_active_row_was_withdrawn(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        assert store.unregister_addon_identity("atlas@addons.example") is True
        assert store.unregister_addon_identity("atlas@addons.example") is False

    def test_withdrawal_keeps_the_row_and_marks_it(self, store):
        """The add-on namespace remembers a withdrawn identity."""
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        store.unregister_addon_identity("atlas@addons.example")
        row = store.get_addon_identity("atlas@addons.example")
        assert row is not None
        assert row.withdrawn_at is not None

    def test_re_registering_clears_the_withdrawal_marker(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        store.unregister_addon_identity("atlas@addons.example")
        readmitted = store.register_addon_identity("atlas@addons.example", "Atlas")
        assert readmitted.withdrawn_at is None

    def test_release_removes_only_a_withdrawn_identity(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        # An active add-on is never released: withdrawal must come first, so no
        # single operation can turn an add-on into a first-party account.
        assert store.release_addon_identity("atlas@addons.example") is False
        assert store.get_addon_identity("atlas@addons.example") is not None
        store.unregister_addon_identity("atlas@addons.example")
        assert store.release_addon_identity("atlas@addons.example") is True
        assert store.get_addon_identity("atlas@addons.example") is None
        assert store.release_addon_identity("atlas@addons.example") is False

    def test_unregister_removes_every_grant_the_identity_held(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, GLOBAL_SCOPE)
        store.unregister_addon_identity("atlas@addons.example")
        # Orphaned grants would silently re-admit the add-on on re-registration.
        assert store.list_addon_grants("atlas@addons.example") == []

    def test_list_is_ordered_and_covers_every_identity(self, store):
        store.register_addon_identity("a@addons.example", "A")
        store.register_addon_identity("b@addons.example", "B")
        identities = [row.identity for row in store.list_addon_identities()]
        assert identities == ["a@addons.example", "b@addons.example"]


class TestAddonGrants:
    def test_no_grants_by_default(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        assert store.list_addon_grants("atlas@addons.example") == []

    def test_grant_returns_the_persisted_row(self, store):
        row = store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        assert row.identity == "atlas@addons.example"
        assert row.capability == "read"
        assert row.scope == "proj-a"
        assert row.granted_at

    def test_regranting_preserves_the_original_grant_time(self, store):
        first = store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        second = store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        assert second.granted_at == first.granted_at
        assert len(store.list_addon_grants("atlas@addons.example")) == 1

    def test_grants_are_distinct_per_capability_and_scope(self, store):
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-b")
        store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, "proj-a")
        grants = store.list_addon_grants("atlas@addons.example")
        assert {(g.capability, g.scope) for g in grants} == {
            ("read", "proj-a"),
            ("read", "proj-b"),
            ("trigger", "proj-a"),
        }

    def test_revoke_removes_only_the_named_grant(self, store):
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-b")
        assert (
            store.revoke_addon_capability("atlas@addons.example", Capability.READ, "proj-a") is True
        )
        grants = store.list_addon_grants("atlas@addons.example")
        assert [(g.capability, g.scope) for g in grants] == [("read", "proj-b")]

    def test_revoking_an_absent_grant_reports_false(self, store):
        assert (
            store.revoke_addon_capability("atlas@addons.example", Capability.WRITE, "proj-a")
            is False
        )

    def test_revoke_all_is_the_kill_switch(self, store):
        store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        store.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, GLOBAL_SCOPE)
        assert store.revoke_all_addon_capabilities("atlas@addons.example") == 2
        assert store.list_addon_grants("atlas@addons.example") == []
        # The identity stays registered: it may still connect, it can just do nothing.
        assert store.get_addon_identity("atlas@addons.example") is not None

    def test_an_unqualified_grant_defaults_to_no_pack(self, store):
        row = store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, "proj-a")
        assert row.pack == ""

    def test_a_pack_qualified_grant_coexists_with_an_unqualified_one(self, store):
        store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, "proj-a")
        store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/demo"
        )
        grants = store.list_addon_grants("atlas@addons.example")
        assert {(g.capability, g.scope, g.pack) for g in grants} == {
            ("trigger", "proj-a", ""),
            ("trigger", "proj-a", "artalized/demo"),
        }

    def test_two_different_pack_qualifiers_coexist_for_the_same_capability_and_scope(self, store):
        store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/demo"
        )
        store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/other"
        )
        grants = store.list_addon_grants("atlas@addons.example")
        assert {g.pack for g in grants} == {"artalized/demo", "artalized/other"}

    def test_regranting_a_pack_qualified_grant_preserves_the_original_grant_time(self, store):
        first = store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/demo"
        )
        second = store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/demo"
        )
        assert second.granted_at == first.granted_at

    def test_revoke_requires_an_exact_pack_match(self, store):
        store.grant_addon_capability("atlas@addons.example", Capability.TRIGGER, "proj-a")
        store.grant_addon_capability(
            "atlas@addons.example", Capability.TRIGGER, "proj-a", "artalized/demo"
        )
        # Revoking the unqualified grant (the default `pack=""`) must not touch
        # the pack-qualified one held alongside it.
        assert (
            store.revoke_addon_capability("atlas@addons.example", Capability.TRIGGER, "proj-a")
            is True
        )
        grants = store.list_addon_grants("atlas@addons.example")
        assert [(g.capability, g.scope, g.pack) for g in grants] == [
            ("trigger", "proj-a", "artalized/demo")
        ]

    def test_grants_are_isolated_per_identity(self, store):
        store.grant_addon_capability("a@addons.example", Capability.READ, "proj-a")
        store.grant_addon_capability("b@addons.example", Capability.WRITE, "proj-b")
        assert [g.capability for g in store.list_addon_grants("a@addons.example")] == ["read"]
        assert [g.capability for g in store.list_addon_grants("b@addons.example")] == ["write"]


class TestAddonSchemaMigration:
    def test_reopening_a_database_preserves_registry_and_grants(self, tmp_path):
        db_path = tmp_path / "state.db"
        first = SQLiteStateStore(db_path=db_path)
        first.open()
        first.register_addon_identity("atlas@addons.example", "Branch Atlas")
        first.grant_addon_capability("atlas@addons.example", Capability.READ, "proj-a")
        first.close()

        second = SQLiteStateStore(db_path=db_path)
        second.open()
        try:
            assert second.get_addon_identity("atlas@addons.example") is not None
            assert len(second.list_addon_grants("atlas@addons.example")) == 1
        finally:
            second.close()

    def test_a_registry_without_the_withdrawal_column_is_migrated_in_place(self, tmp_path):
        """A registry predating the column gains it with its rows read as active."""
        import sqlite3

        db_path = tmp_path / "legacy.db"
        legacy = sqlite3.connect(str(db_path))
        legacy.execute(
            "CREATE TABLE addon_identities ("
            "identity TEXT PRIMARY KEY, label TEXT NOT NULL, added_at TEXT NOT NULL)"
        )
        legacy.execute(
            "INSERT INTO addon_identities VALUES (?, ?, ?)",
            ("atlas@addons.example", "Branch Atlas", "2026-01-01T00:00:00+00:00"),
        )
        legacy.commit()
        legacy.close()

        store = SQLiteStateStore(db_path=db_path)
        store.open()
        try:
            row = store.get_addon_identity("atlas@addons.example")
            assert row is not None
            assert row.withdrawn_at is None
            assert store.unregister_addon_identity("atlas@addons.example") is True
            assert store.get_addon_identity("atlas@addons.example").withdrawn_at
        finally:
            store.close()

    def test_grants_predating_the_pack_qualifier_are_read_as_unqualified(self, tmp_path):
        """A grant store keyed on (identity, capability, scope) is rebuilt in place.

        Every pre-existing row becomes an unqualified grant (`pack == ""`) --
        exactly its meaning before the qualifier existed (REQ-SERVER-033
        AC-001) -- and the widened primary key still enforces one row per
        (identity, capability, scope, pack) afterwards.
        """
        import sqlite3

        db_path = tmp_path / "legacy.db"
        legacy = sqlite3.connect(str(db_path))
        legacy.execute(
            "CREATE TABLE addon_grants ("
            "identity TEXT NOT NULL, capability TEXT NOT NULL, scope TEXT NOT NULL, "
            "granted_at TEXT NOT NULL, "
            "PRIMARY KEY (identity, capability, scope))"
        )
        legacy.execute(
            "INSERT INTO addon_grants VALUES (?, ?, ?, ?)",
            ("atlas@addons.example", "read", "proj-a", "2026-01-01T00:00:00+00:00"),
        )
        legacy.commit()
        legacy.close()

        store = SQLiteStateStore(db_path=db_path)
        store.open()
        try:
            grants = store.list_addon_grants("atlas@addons.example")
            assert [(g.capability, g.scope, g.pack) for g in grants] == [("read", "proj-a", "")]
            # The migrated primary key still lets a pack-qualified grant coexist
            # with the migrated unqualified row for the same capability/scope.
            store.grant_addon_capability(
                "atlas@addons.example", Capability.READ, "proj-a", "artalized/demo"
            )
            grants = store.list_addon_grants("atlas@addons.example")
            assert {g.pack for g in grants} == {"", "artalized/demo"}
        finally:
            store.close()

    def test_a_database_without_the_addon_tables_opens_denied_by_default(self, tmp_path):
        import sqlite3

        db_path = tmp_path / "legacy.db"
        legacy = sqlite3.connect(str(db_path))
        legacy.execute("CREATE TABLE unrelated (id TEXT PRIMARY KEY)")
        legacy.commit()
        legacy.close()

        store = SQLiteStateStore(db_path=db_path)
        store.open()
        try:
            assert store.list_addon_identities() == []
            assert store.list_addon_grants("atlas@addons.example") == []
        finally:
            store.close()
