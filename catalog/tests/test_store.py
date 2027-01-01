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

"""Tests for the SQLite-backed catalog store."""

import base64

import pytest

from artalized_catalog.entries import parse_submission
from artalized_catalog.store import (
    AuthenticationError,
    CatalogStore,
    ConfusableNameError,
    EntryNotFoundError,
    PublisherNotFoundError,
)

_VALID_DIGEST = "c" * 64
_VALID_SIGNATURE = base64.b64encode(b"x" * 64).decode("ascii")


def _submission(**overrides):
    payload = {
        "kind": "pack",
        "name": "branch-ops",
        "description": "Branch automation pack.",
        "origin": {"origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz", "sha256": _VALID_DIGEST},
        "supported_artalized_version": ">=0.1.0, <1.0.0",
    }
    payload.update(overrides)
    return parse_submission(payload)


@pytest.fixture()
def store(tmp_path):
    instance = CatalogStore(tmp_path / "catalog.db")
    yield instance
    instance.close()


def test_register_publisher_returns_id_and_token(store):
    publisher_id, token = store.register_publisher("Acme Packs", "packs@acme.example")
    assert publisher_id
    assert len(token) == 64  # secrets.token_hex(32)


def test_authenticate_resolves_registered_token(store):
    publisher_id, token = store.register_publisher("Acme Packs", None)
    resolved_id, resolved_name = store.authenticate(token)
    assert resolved_id == publisher_id
    assert resolved_name == "Acme Packs"


def test_authenticate_rejects_unknown_token(store):
    with pytest.raises(AuthenticationError):
        store.authenticate("not-a-real-token")


def test_upsert_entry_creates_new_entry(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    assert entry.name == "branch-ops"
    assert entry.download_count == 0
    assert entry.created_at == entry.updated_at


def test_upsert_entry_persists_a_declared_signature(store):
    """REQ-SECURITY-005: the declared publisher/signature survives a read-back."""
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    submission = _submission(
        origin={
            "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
            "sha256": _VALID_DIGEST,
            "publisher": "acme",
            "signature": _VALID_SIGNATURE,
        }
    )
    entry = store.upsert_entry(publisher_id, "Acme Packs", submission)
    assert entry.declared_signature.publisher == "acme"
    assert entry.declared_signature.signature == _VALID_SIGNATURE

    reloaded = store.get_entry(entry.id)
    assert reloaded.declared_signature.publisher == "acme"
    assert reloaded.declared_signature.signature == _VALID_SIGNATURE


def test_upsert_entry_without_a_signature_reads_back_as_none(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    assert entry.declared_signature is None
    assert store.get_entry(entry.id).declared_signature is None


def test_upsert_entry_republish_updates_in_place(store):
    """Per spec Notes: republishing under the same name updates origin/digest/version
    in place rather than accumulating a version history."""
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    first = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    new_digest = "d" * 64
    second = store.upsert_entry(
        publisher_id,
        "Acme Packs",
        _submission(
            origin={"origin": "https://packs.example.com/branch-ops-2.0.0.tar.gz", "sha256": new_digest}
        ),
    )
    assert second.id == first.id
    assert second.origin.sha256 == new_digest
    assert second.created_at == first.created_at
    assert second.updated_at >= first.updated_at


def test_upsert_entry_allows_distinct_names_across_publishers(store):
    """Storage is keyed by (publisher, kind, name), not a global name index --
    two publishers may each register their own, genuinely distinct name.

    Superseded by REQ-PLATFORM-038 AC-003: two different publishers
    registering the exact *same* name (the scenario this test previously
    exercised) is now refused as the most confusable case there is -- see
    `test_upsert_entry_refuses_identical_name_from_a_different_publisher` in
    this file."""
    publisher_a, _ = store.register_publisher("Publisher A", None)
    publisher_b, _ = store.register_publisher("Publisher B", None)
    entry_a = store.upsert_entry(publisher_a, "Publisher A", _submission(name="branch-ops"))
    entry_b = store.upsert_entry(publisher_b, "Publisher B", _submission(name="widget-tools"))
    assert entry_a.id != entry_b.id
    assert {entry_a.name, entry_b.name} == {"branch-ops", "widget-tools"}


def test_get_entry_raises_for_unknown_id(store):
    with pytest.raises(EntryNotFoundError):
        store.get_entry("does-not-exist")


def test_search_entries_matches_name_and_description_case_insensitively(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    store.upsert_entry(publisher_id, "Acme Packs", _submission(name="branch-ops"))
    store.upsert_entry(
        publisher_id,
        "Acme Packs",
        _submission(name="widget-tools", description="Widget building utilities."),
    )

    by_name = store.search_entries("BRANCH", None)
    assert [entry.name for entry in by_name] == ["branch-ops"]

    by_description = store.search_entries("widget", None)
    assert [entry.name for entry in by_description] == ["widget-tools"]

    everything = store.search_entries(None, None)
    assert {entry.name for entry in everything} == {"branch-ops", "widget-tools"}


def test_search_entries_filters_by_kind(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    store.upsert_entry(publisher_id, "Acme Packs", _submission(kind="pack", name="a-pack"))
    store.upsert_entry(publisher_id, "Acme Packs", _submission(kind="addon", name="an-addon"))

    packs = store.search_entries(None, "pack")
    assert [entry.name for entry in packs] == ["a-pack"]

    addons = store.search_entries(None, "addon")
    assert [entry.name for entry in addons] == ["an-addon"]


def test_record_download_increments_counter(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    assert entry.download_count == 0
    updated = store.record_download(entry.id)
    assert updated.download_count == 1
    updated_again = store.record_download(entry.id)
    assert updated_again.download_count == 2


def test_record_download_raises_for_unknown_id(store):
    with pytest.raises(EntryNotFoundError):
        store.record_download("does-not-exist")


# -- AC-003: confusable-name enforcement --------------------------------


def test_upsert_entry_refuses_identical_name_from_a_different_publisher(store):
    publisher_a, _ = store.register_publisher("Publisher A", None)
    publisher_b, _ = store.register_publisher("Publisher B", None)
    store.upsert_entry(publisher_a, "Publisher A", _submission(name="branch-ops"))
    with pytest.raises(ConfusableNameError):
        store.upsert_entry(publisher_b, "Publisher B", _submission(name="branch-ops"))


def test_upsert_entry_refuses_typosquat_name_from_a_different_publisher(store):
    publisher_a, _ = store.register_publisher("Publisher A", None)
    publisher_b, _ = store.register_publisher("Publisher B", None)
    store.upsert_entry(publisher_a, "Publisher A", _submission(name="branch-ops"))
    with pytest.raises(ConfusableNameError) as exc_info:
        store.upsert_entry(publisher_b, "Publisher B", _submission(name="branch0ps"))
    assert exc_info.value.colliding_entry.name == "branch-ops"


def test_upsert_entry_refuses_typosquat_name_across_different_kinds(store):
    """AC-003 draws no kind distinction: a pack and an addon sharing a
    confusable name is the same impersonation risk, so a new addon is
    refused against an existing pack's confusable name, and vice versa."""
    publisher_a, _ = store.register_publisher("Publisher A", None)
    publisher_b, _ = store.register_publisher("Publisher B", None)
    store.upsert_entry(publisher_a, "Publisher A", _submission(kind="pack", name="branch-ops"))
    with pytest.raises(ConfusableNameError) as exc_info:
        store.upsert_entry(publisher_b, "Publisher B", _submission(kind="addon", name="branch0ps"))
    assert exc_info.value.colliding_entry.name == "branch-ops"
    assert exc_info.value.colliding_entry.kind == "pack"


def test_upsert_entry_confusable_check_ignores_the_submitting_publishers_own_entries(store):
    """A publisher naming two of their own entries similarly is not impersonation."""
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    store.upsert_entry(publisher_id, "Acme Packs", _submission(name="branch-ops"))
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission(name="branch0ps"))
    assert entry.name == "branch0ps"


def test_upsert_entry_confusable_check_does_not_apply_to_a_removed_entry(store):
    publisher_a, _ = store.register_publisher("Publisher A", None)
    publisher_b, _ = store.register_publisher("Publisher B", None)
    original = store.upsert_entry(publisher_a, "Publisher A", _submission(name="branch-ops"))
    store.remove_entry(original.id)
    entry = store.upsert_entry(publisher_b, "Publisher B", _submission(name="branch-ops"))
    assert entry.name == "branch-ops"


# -- AC-002: suspend / remove ---------------------------------------------


def test_suspend_entry_stays_visible_in_search_marked_suspended(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    suspended = store.suspend_entry(entry.id)
    assert suspended.status == "suspended"

    results = store.search_entries(None, None)
    assert [result.status for result in results if result.id == entry.id] == ["suspended"]

    fetched = store.get_entry(entry.id)
    assert fetched.status == "suspended"


def test_remove_entry_disappears_from_search_and_get(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    store.remove_entry(entry.id)

    with pytest.raises(EntryNotFoundError):
        store.get_entry(entry.id)
    assert entry.id not in {result.id for result in store.search_entries(None, None)}


def test_suspend_entry_raises_for_unknown_id(store):
    with pytest.raises(EntryNotFoundError):
        store.suspend_entry("does-not-exist")


def test_remove_entry_raises_for_unknown_id(store):
    with pytest.raises(EntryNotFoundError):
        store.remove_entry("does-not-exist")


def test_removed_entry_origin_still_parses_for_an_existing_declaration(store):
    """AC-002's core property: a workspace that already declared the pack from
    the entry's origin+digest keeps installing regardless of catalog state,
    because nothing on the install path calls the catalog. This proves the
    origin recorded on a now-removed entry remains a parseable declaration --
    the same grammar `artalized_pipeline.pack_sources.parse_origin` (the
    install path's own parser) enforces -- independent of catalog state."""
    from artalized_pipeline.pack_sources import parse_origin

    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    recorded_origin = {"origin": entry.origin.url, "sha256": entry.origin.sha256}
    store.remove_entry(entry.id)

    # The catalog itself now refuses to serve this entry (proven above)...
    with pytest.raises(EntryNotFoundError):
        store.get_entry(entry.id)
    # ...but a workspace's own declaration, built from the origin the entry
    # once carried, still parses -- installing from it never round-trips
    # through the catalog at all.
    reparsed = parse_origin(recorded_origin)
    assert reparsed.sha256 == entry.origin.sha256


# -- AC-001: abuse reports -------------------------------------------------


def test_create_report_stores_and_returns_report(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    report = store.create_report(entry.id, "someone@example.com", "This is a typosquat.")
    assert report.entry_id == entry.id
    assert report.reporter == "someone@example.com"
    assert report.reason == "This is a typosquat."


def test_create_report_raises_for_unknown_entry(store):
    with pytest.raises(EntryNotFoundError):
        store.create_report("does-not-exist", "someone@example.com", "reason")


def test_create_report_raises_for_a_removed_entry(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry = store.upsert_entry(publisher_id, "Acme Packs", _submission())
    store.remove_entry(entry.id)
    with pytest.raises(EntryNotFoundError):
        store.create_report(entry.id, "someone@example.com", "reason")


def test_list_reports_returns_all_and_filters_by_entry(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    entry_a = store.upsert_entry(publisher_id, "Acme Packs", _submission(name="branch-ops"))
    entry_b = store.upsert_entry(publisher_id, "Acme Packs", _submission(name="widget-tools"))
    store.create_report(entry_a.id, "reporter-1", "reason-1")
    store.create_report(entry_b.id, "reporter-2", "reason-2")

    assert len(store.list_reports()) == 2
    filtered = store.list_reports(entry_a.id)
    assert [report.reporter for report in filtered] == ["reporter-1"]


# -- AC-005: publisher account recovery ------------------------------------


def test_reset_publisher_token_invalidates_the_old_token(store):
    publisher_id, old_token = store.register_publisher("Acme Packs", None)
    new_token = store.reset_publisher_token(publisher_id)
    assert new_token != old_token

    resolved_id, _ = store.authenticate(new_token)
    assert resolved_id == publisher_id
    with pytest.raises(AuthenticationError):
        store.authenticate(old_token)


def test_reset_publisher_token_raises_for_unknown_publisher(store):
    with pytest.raises(PublisherNotFoundError):
        store.reset_publisher_token("does-not-exist")


def _versioned(version, digest, **overrides):
    return _submission(
        version=version,
        origin={
            "origin": f"https://packs.example.com/branch-ops-{version}.tar.gz",
            "sha256": digest,
        },
        **overrides,
    )


def test_a_new_version_adds_a_record_instead_of_replacing_the_entry(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    first = store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.0.0", "1" * 64))
    second = store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.1.0", "2" * 64))
    assert second.id != first.id
    versions = {entry.version: entry for entry in store.search_entries("branch-ops", "pack")}
    assert set(versions) == {"1.0.0", "1.1.0"}
    assert versions["1.0.0"].origin.sha256 == "1" * 64
    assert versions["1.1.0"].origin.sha256 == "2" * 64


def test_resubmitting_an_existing_version_replaces_only_that_record(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    first = store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.0.0", "1" * 64))
    store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.1.0", "2" * 64))
    replaced = store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.0.0", "3" * 64))
    assert replaced.id == first.id
    records = {entry.version: entry.origin.sha256 for entry in store.search_entries(None, "pack")}
    assert records == {"1.0.0": "3" * 64, "1.1.0": "2" * 64}


def test_entry_wire_form_exposes_the_version(store):
    publisher_id, _ = store.register_publisher("Acme Packs", None)
    versioned = store.upsert_entry(publisher_id, "Acme Packs", _versioned("1.0.0", "1" * 64))
    unversioned = store.upsert_entry(
        publisher_id, "Acme Packs", _submission(name="other-pack")
    )
    assert versioned.as_wire()["version"] == "1.0.0"
    assert unversioned.as_wire()["version"] is None


def test_opening_a_pre_version_database_keeps_its_entries_and_allows_new_versions(tmp_path):
    """Red step skipped: characterization of the upgrade path for an existing catalog.db."""
    import sqlite3

    db_path = tmp_path / "old.db"
    legacy = sqlite3.connect(str(db_path))
    legacy.executescript(
        """
        CREATE TABLE publishers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT,
            token_salt TEXT NOT NULL, token_hash TEXT NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE entries (id TEXT PRIMARY KEY,
            publisher_id TEXT NOT NULL REFERENCES publishers(id),
            kind TEXT NOT NULL, name TEXT NOT NULL, description TEXT NOT NULL,
            origin_kind TEXT NOT NULL, origin_url TEXT NOT NULL, origin_pin TEXT NOT NULL,
            supported_artalized_version TEXT NOT NULL,
            download_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            UNIQUE (publisher_id, kind, name));
        CREATE TABLE abuse_reports (id TEXT PRIMARY KEY, entry_id TEXT NOT NULL,
            reporter TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL);
        INSERT INTO publishers VALUES ('p1', 'Acme Packs', NULL, 's', 'h', '2026-01-01T00:00:00Z');
        INSERT INTO entries VALUES ('e1', 'p1', 'pack', 'branch-ops', 'Old.', 'artifact',
            'https://packs.example.com/old.tar.gz', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
            '>=0.1.0, <1.0.0', 4, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
        """
    )
    legacy.commit()
    legacy.close()

    upgraded = CatalogStore(db_path)
    try:
        existing = upgraded.get_entry("e1")
        assert existing.version == ""
        assert existing.download_count == 4
        added = upgraded.upsert_entry("p1", "Acme Packs", _versioned("2.0.0", "4" * 64))
        assert added.id != "e1"
        assert len(upgraded.search_entries("branch-ops", "pack")) == 2
    finally:
        upgraded.close()
