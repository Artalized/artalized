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

"""Tests for submission parsing/validation (AC-002)."""

import base64

import pytest

from artalized_catalog.disclosure import SELF_SUBMITTED_DISCLOSURE
from artalized_catalog.entries import (
    CatalogEntry,
    EntryValidationError,
    origin_source_link,
    parse_report,
    parse_submission,
)

_VALID_DIGEST = "a" * 64
_VALID_SHA = "b" * 40
_VALID_SIGNATURE = base64.b64encode(b"x" * 64).decode("ascii")


def _valid_payload(**overrides) -> dict:
    payload = {
        "kind": "pack",
        "name": "branch-ops",
        "description": "Branch automation pack.",
        "origin": {"origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz", "sha256": _VALID_DIGEST},
        "supported_artalized_version": ">=0.1.0, <1.0.0",
    }
    payload.update(overrides)
    return payload


def test_parse_submission_accepts_artifact_origin():
    submission = parse_submission(_valid_payload())
    assert submission.kind == "pack"
    assert submission.name == "branch-ops"
    assert submission.origin.sha256 == _VALID_DIGEST


def test_parse_submission_accepts_git_origin():
    payload = _valid_payload(
        origin={"git": "https://example.com/repo.git", "ref": _VALID_SHA}
    )
    submission = parse_submission(payload)
    assert submission.origin.repository == "https://example.com/repo.git"
    assert submission.origin.ref == _VALID_SHA


def test_parse_submission_rejects_unknown_kind():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(kind="node_module"))
    assert exc_info.value.field == "kind"


def test_parse_submission_rejects_missing_name():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(name=""))
    assert exc_info.value.field == "name"


def test_parse_submission_rejects_origin_with_no_digest():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(origin={"origin": "https://example.com/x.tar.gz"}))
    assert exc_info.value.field == "origin"


def test_parse_submission_rejects_malformed_version_range():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(supported_artalized_version="not-a-version"))
    assert exc_info.value.field == "supported_artalized_version"


def test_parse_submission_rejects_unknown_top_level_field():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(homepage="https://example.com"))
    assert exc_info.value.field == "homepage"


def test_parse_submission_rejects_non_object_body():
    with pytest.raises(EntryValidationError):
        parse_submission(["not", "an", "object"])


def test_origin_source_link_matches_fetch_origin_for_artifact():
    submission = parse_submission(_valid_payload())
    assert origin_source_link(submission.origin) == submission.origin.url


def test_origin_source_link_matches_repository_for_git():
    payload = _valid_payload(origin={"git": "https://example.com/repo.git", "ref": _VALID_SHA})
    submission = parse_submission(payload)
    assert origin_source_link(submission.origin) == "https://example.com/repo.git"


def test_entry_wire_form_carries_required_fields_and_disclosure():
    submission = parse_submission(_valid_payload())
    entry = CatalogEntry(
        id="entry-1",
        kind=submission.kind,
        name=submission.name,
        description=submission.description,
        publisher_id="pub-1",
        publisher_name="Acme Packs",
        origin=submission.origin,
        supported_artalized_version=submission.supported_artalized_version,
        download_count=3,
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-02T00:00:00Z",
    )
    wire = entry.as_wire()

    # AC-002: name, description, publisher, origin, digest, supported platform version.
    assert wire["name"] == "branch-ops"
    assert wire["description"] == "Branch automation pack."
    assert wire["publisher"] == {"id": "pub-1", "name": "Acme Packs"}
    assert wire["origin"] == {"origin": submission.origin.url, "sha256": _VALID_DIGEST}
    assert wire["supported_artalized_version"] == ">=0.1.0, <1.0.0"

    # AC-005: digest, publisher identity, source link, last-updated, download count.
    assert wire["trust_signals"]["digest"] == f"sha256:{_VALID_DIGEST}"
    assert wire["trust_signals"]["publisher"] == "Acme Packs"
    assert wire["trust_signals"]["source_link"] == submission.origin.url
    assert wire["trust_signals"]["last_updated"] == "2026-01-02T00:00:00Z"
    assert wire["trust_signals"]["download_count"] == 3
    assert wire["trust_signals"]["signature"] == {"declared": False}

    # AC-006: self-submitted disclosure on every entry.
    assert wire["disclosure"] == SELF_SUBMITTED_DISCLOSURE

    # REQ-PLATFORM-038 AC-002: status defaults to "active" for a call site
    # that (like this one) does not name it explicitly.
    assert entry.status == "active"
    assert wire["status"] == "active"


def test_entry_wire_form_carries_an_explicit_status():
    submission = parse_submission(_valid_payload())
    entry = CatalogEntry(
        id="entry-1",
        kind=submission.kind,
        name=submission.name,
        description=submission.description,
        publisher_id="pub-1",
        publisher_name="Acme Packs",
        origin=submission.origin,
        supported_artalized_version=submission.supported_artalized_version,
        download_count=0,
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
        status="suspended",
    )
    assert entry.as_wire()["status"] == "suspended"


def test_parse_report_accepts_reporter_and_reason():
    submission = parse_report({"reporter": "someone@example.com", "reason": "Typosquat of X."})
    assert submission.reporter == "someone@example.com"
    assert submission.reason == "Typosquat of X."


def test_parse_report_rejects_missing_reason():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_report({"reporter": "someone@example.com"})
    assert exc_info.value.field == "reason"


def test_parse_report_rejects_unknown_field():
    with pytest.raises(EntryValidationError) as exc_info:
        parse_report({"reporter": "a", "reason": "b", "publisher_token": "x"})
    assert exc_info.value.field == "publisher_token"


def test_parse_report_rejects_non_object_body():
    with pytest.raises(EntryValidationError):
        parse_report(["not", "an", "object"])


# ---------------------------------------------------------------------------
# REQ-SECURITY-005: origin-carried publisher signature
# ---------------------------------------------------------------------------


def test_parse_submission_accepts_a_signed_origin():
    payload = _valid_payload(
        origin={
            "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
            "sha256": _VALID_DIGEST,
            "publisher": "acme",
            "signature": _VALID_SIGNATURE,
        }
    )
    submission = parse_submission(payload)
    assert submission.declared_signature.publisher == "acme"
    assert submission.declared_signature.signature == _VALID_SIGNATURE


def test_parse_submission_without_a_signature_is_none():
    submission = parse_submission(_valid_payload())
    assert submission.declared_signature is None


def test_parse_submission_rejects_a_half_declared_signature():
    payload = _valid_payload(
        origin={
            "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
            "sha256": _VALID_DIGEST,
            "publisher": "acme",
        }
    )
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(payload)
    assert exc_info.value.field == "signature"


def test_origin_as_wire_round_trips_the_signature():
    payload = _valid_payload(
        origin={
            "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
            "sha256": _VALID_DIGEST,
            "publisher": "acme",
            "signature": _VALID_SIGNATURE,
        }
    )
    submission = parse_submission(payload)
    entry = CatalogEntry(
        id="entry-1",
        kind=submission.kind,
        name=submission.name,
        description=submission.description,
        publisher_id="pub-1",
        publisher_name="Acme Packs",
        origin=submission.origin,
        supported_artalized_version=submission.supported_artalized_version,
        download_count=0,
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
        declared_signature=submission.declared_signature,
    )
    wire = entry.as_wire()

    assert wire["origin"] == {
        "origin": submission.origin.url,
        "sha256": _VALID_DIGEST,
        "publisher": "acme",
        "signature": _VALID_SIGNATURE,
    }
    assert wire["trust_signals"]["signature"] == {
        "declared": True,
        "publisher": "acme",
        "verified_by_catalog": False,
    }


def test_parse_submission_carries_the_manifest_version():
    submission = parse_submission(_valid_payload(version=" 1.2.0 "))
    assert submission.version == "1.2.0"


def test_parse_submission_without_a_version_reads_as_unversioned():
    assert parse_submission(_valid_payload()).version == ""


@pytest.mark.parametrize("bad_version", ["", "1.2.3.4", "latest", ">=1.0.0", 3])
def test_parse_submission_rejects_a_malformed_version(bad_version):
    with pytest.raises(EntryValidationError) as exc_info:
        parse_submission(_valid_payload(version=bad_version))
    assert exc_info.value.field == "version"
