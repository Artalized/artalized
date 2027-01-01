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

"""End-to-end tests for the catalog HTTP API, over a real loopback socket.

A real `ThreadingHTTPServer` bound to 127.0.0.1:0 (an ephemeral port), driven
with `urllib.request` -- the same "exercise the real transport, not a mock" bar
the rest of the platform's test suite holds itself to for loopback services.
No external host is contacted, per the project's external-resources rule.
"""

import http.client
import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from http import HTTPStatus

import pytest

from artalized_catalog.api import build_server
from artalized_catalog.disclosure import SELF_SUBMITTED_DISCLOSURE
from artalized_catalog.store import CatalogStore

_VALID_DIGEST = "e" * 64


_MODERATOR_TOKEN = "test-moderator-secret"


@pytest.fixture()
def catalog(tmp_path):
    store = CatalogStore(tmp_path / "catalog.db")
    httpd = build_server(store, "127.0.0.1", 0)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{httpd.server_port}"
    try:
        yield base_url
    finally:
        httpd.shutdown()
        thread.join(timeout=5)
        httpd.server_close()
        store.close()


@pytest.fixture()
def moderated_catalog(tmp_path):
    """A catalog started with a moderator token configured, for suspend/remove/reports tests."""
    store = CatalogStore(tmp_path / "catalog.db")
    httpd = build_server(store, "127.0.0.1", 0, moderator_token=_MODERATOR_TOKEN)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{httpd.server_port}"
    try:
        yield base_url
    finally:
        httpd.shutdown()
        thread.join(timeout=5)
        httpd.server_close()
        store.close()


def _request(base_url, method, path, *, body=None, token=None):
    url = f"{base_url}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def _register_publisher(base_url, name="Acme Packs"):
    status, payload = _request(base_url, "POST", "/v1/publishers", body={"name": name})
    assert status == HTTPStatus.CREATED
    return payload["publisher_id"], payload["token"]


def _submit_entry(base_url, token, **overrides):
    body = {
        "kind": "pack",
        "name": "branch-ops",
        "description": "Branch automation pack.",
        "origin": {"origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz", "sha256": _VALID_DIGEST},
        "supported_artalized_version": ">=0.1.0, <1.0.0",
    }
    body.update(overrides)
    return _request(base_url, "POST", "/v1/entries", body=body, token=token)


def test_health_endpoint(catalog):
    status, payload = _request(catalog, "GET", "/v1/health")
    assert status == HTTPStatus.OK
    assert payload == {"status": "ok"}


def test_publisher_registration_requires_no_core_repo_change(catalog):
    """AC-001: a publisher self-registers and submits purely through the catalog's
    own HTTP surface -- there is no code path here that touches a git repository."""
    _, token = _register_publisher(catalog)
    status, entry = _submit_entry(catalog, token)
    assert status == HTTPStatus.OK
    assert entry["name"] == "branch-ops"


def test_submit_entry_without_token_is_rejected(catalog):
    status, payload = _request(catalog, "POST", "/v1/entries", body={"kind": "pack"})
    assert status == HTTPStatus.UNAUTHORIZED
    assert payload["error"]["code"] == "missing_bearer_token"


def test_submit_entry_with_invalid_token_is_rejected(catalog):
    status, payload = _request(
        catalog, "POST", "/v1/entries", body={"kind": "pack"}, token="not-a-real-token"
    )
    assert status == HTTPStatus.UNAUTHORIZED
    assert payload["error"]["code"] == "invalid_token"


def test_submit_entry_with_malformed_body_returns_field_attributed_error(catalog):
    _, token = _register_publisher(catalog)
    status, payload = _submit_entry(catalog, token, kind="not-a-kind")
    assert status == HTTPStatus.BAD_REQUEST
    assert payload["error"]["field"] == "kind"


def test_submitted_entry_carries_required_minimum_fields(catalog):
    """AC-002: name, description, publisher, origin, digest, supported platform version."""
    _, token = _register_publisher(catalog, name="Acme Packs")
    _, entry = _submit_entry(catalog, token)
    assert entry["name"] == "branch-ops"
    assert entry["description"] == "Branch automation pack."
    assert entry["publisher"]["name"] == "Acme Packs"
    assert entry["origin"] == {
        "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
        "sha256": _VALID_DIGEST,
    }
    assert entry["supported_artalized_version"] == ">=0.1.0, <1.0.0"


def test_no_route_ever_returns_artifact_bytes(catalog):
    """AC-003: the catalog stores metadata only. Every route replies
    'application/json' or a JSON error; there is no route that returns a
    tarball, a redirect to one, or any other artifact-bytes payload."""
    _, token = _register_publisher(catalog)
    _, entry = _submit_entry(catalog, token)
    entry_id = entry["id"]

    for method, path in [
        ("GET", f"/v1/entries/{entry_id}"),
        ("GET", "/v1/entries"),
        ("GET", f"/v1/entries/{entry_id}/download"),  # not a real route
        ("GET", f"/v1/entries/{entry_id}/artifact"),  # not a real route
    ]:
        url = f"{catalog}{path}"
        request = urllib.request.Request(url, method=method)
        try:
            with urllib.request.urlopen(request) as response:
                content_type = response.headers.get("Content-Type", "")
        except urllib.error.HTTPError as exc:
            content_type = exc.headers.get("Content-Type", "")
        assert content_type.startswith("application/json"), f"{method} {path} returned {content_type!r}"


def test_search_returns_matching_entries_with_trust_signals(catalog):
    """AC-005: search + per-entry digest, publisher identity, source link,
    last-updated, download count."""
    _, token = _register_publisher(catalog, name="Acme Packs")
    _submit_entry(catalog, token, name="branch-ops", description="Branch automation.")
    _submit_entry(
        catalog,
        token,
        name="widget-tools",
        description="Widgets.",
        origin={"origin": "https://packs.example.com/widget-tools-1.0.0.tar.gz", "sha256": "f" * 64},
    )

    status, payload = _request(catalog, "GET", "/v1/entries?q=branch")
    assert status == HTTPStatus.OK
    assert [entry["name"] for entry in payload["entries"]] == ["branch-ops"]

    signals = payload["entries"][0]["trust_signals"]
    assert signals["digest"] == f"sha256:{_VALID_DIGEST}"
    assert signals["publisher"] == "Acme Packs"
    assert signals["source_link"] == "https://packs.example.com/branch-ops-1.0.0.tar.gz"
    assert "last_updated" in signals
    assert signals["download_count"] == 0


def test_every_entry_carries_self_submitted_disclosure(catalog):
    """AC-006: every entry states listing is self-submitted, unreviewed, unendorsed."""
    _, token = _register_publisher(catalog)
    _, submitted = _submit_entry(catalog, token)
    assert submitted["disclosure"] == SELF_SUBMITTED_DISCLOSURE

    _, fetched = _request(catalog, "GET", f"/v1/entries/{submitted['id']}")
    assert fetched["disclosure"] == SELF_SUBMITTED_DISCLOSURE

    _, searched = _request(catalog, "GET", "/v1/entries")
    assert all(entry["disclosure"] == SELF_SUBMITTED_DISCLOSURE for entry in searched["entries"])


def test_get_entry_not_found_returns_404(catalog):
    status, payload = _request(catalog, "GET", "/v1/entries/does-not-exist")
    assert status == HTTPStatus.NOT_FOUND
    assert payload["error"]["code"] == "entry_not_found"


def test_download_signal_increments_without_authentication(catalog):
    """The download-count trust signal (AC-005) is a voluntary, unauthenticated
    report -- nothing on the install path calls it (AC-004), so it must not
    require the publisher credential an installer would never hold."""
    _, token = _register_publisher(catalog)
    _, entry = _submit_entry(catalog, token)

    status, updated = _request(catalog, "POST", f"/v1/entries/{entry['id']}/downloads")
    assert status == HTTPStatus.OK
    assert updated["trust_signals"]["download_count"] == 1


def test_republishing_same_name_updates_entry_in_place(catalog):
    _, token = _register_publisher(catalog)
    _, first = _submit_entry(catalog, token)
    new_digest = "1" * 64
    _, second = _submit_entry(
        catalog,
        token,
        origin={"origin": "https://packs.example.com/branch-ops-2.0.0.tar.gz", "sha256": new_digest},
    )
    assert second["id"] == first["id"]
    assert second["origin"]["sha256"] == new_digest


# -- AC-003: confusable-name enforcement ------------------------------------


def test_submit_confusable_name_from_a_different_publisher_is_refused(catalog):
    _, token_a = _register_publisher(catalog, name="Publisher A")
    _submit_entry(catalog, token_a, name="branch-ops")

    _, token_b = _register_publisher(catalog, name="Publisher B")
    status, payload = _submit_entry(catalog, token_b, name="branch0ps")
    assert status == HTTPStatus.CONFLICT
    assert payload["error"]["code"] == "confusable_name"
    assert payload["error"]["field"] == "name"
    assert "branch-ops" in payload["error"]["message"]


def test_submit_distinct_name_from_a_different_publisher_succeeds(catalog):
    _, token_a = _register_publisher(catalog, name="Publisher A")
    _submit_entry(catalog, token_a, name="branch-ops")

    _, token_b = _register_publisher(catalog, name="Publisher B")
    status, payload = _submit_entry(catalog, token_b, name="widget-tools")
    assert status == HTTPStatus.OK
    assert payload["name"] == "widget-tools"


# -- AC-001: abuse reporting --------------------------------------------


def test_report_entry_requires_no_authentication(catalog):
    _, token = _register_publisher(catalog)
    _, entry = _submit_entry(catalog, token)

    status, payload = _request(
        catalog,
        "POST",
        f"/v1/entries/{entry['id']}/reports",
        body={"reporter": "someone@example.com", "reason": "This looks like a typosquat."},
    )
    assert status == HTTPStatus.CREATED
    assert payload["entry_id"] == entry["id"]
    assert payload["reporter"] == "someone@example.com"


def test_report_unknown_entry_returns_404(catalog):
    status, payload = _request(
        catalog,
        "POST",
        "/v1/entries/does-not-exist/reports",
        body={"reporter": "someone@example.com", "reason": "reason"},
    )
    assert status == HTTPStatus.NOT_FOUND
    assert payload["error"]["code"] == "entry_not_found"


def test_report_with_missing_reason_returns_field_attributed_error(catalog):
    _, token = _register_publisher(catalog)
    _, entry = _submit_entry(catalog, token)
    status, payload = _request(
        catalog,
        "POST",
        f"/v1/entries/{entry['id']}/reports",
        body={"reporter": "someone@example.com"},
    )
    assert status == HTTPStatus.BAD_REQUEST
    assert payload["error"]["field"] == "reason"


def test_list_reports_requires_moderator_token(catalog):
    status, payload = _request(catalog, "GET", "/v1/reports")
    assert status == HTTPStatus.SERVICE_UNAVAILABLE
    assert payload["error"]["code"] == "moderation_not_configured"


def test_list_reports_returns_filed_reports(moderated_catalog):
    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token)
    _request(
        moderated_catalog,
        "POST",
        f"/v1/entries/{entry['id']}/reports",
        body={"reporter": "someone@example.com", "reason": "reason"},
    )

    status, payload = _request(moderated_catalog, "GET", "/v1/reports", token=_MODERATOR_TOKEN)
    assert status == HTTPStatus.OK
    assert len(payload["reports"]) == 1
    assert payload["reports"][0]["entry_id"] == entry["id"]

    status, _ = _request(moderated_catalog, "GET", "/v1/reports", token="wrong-token")
    assert status == HTTPStatus.UNAUTHORIZED


# -- AC-002: suspend / remove -------------------------------------------


def test_suspend_entry_requires_moderator_token(catalog):
    _, token = _register_publisher(catalog)
    _, entry = _submit_entry(catalog, token)
    status, payload = _request(catalog, "POST", f"/v1/entries/{entry['id']}/suspend")
    assert status == HTTPStatus.SERVICE_UNAVAILABLE
    assert payload["error"]["code"] == "moderation_not_configured"


def test_suspend_entry_stays_visible_marked_suspended(moderated_catalog):
    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token)

    status, suspended = _request(
        moderated_catalog, "POST", f"/v1/entries/{entry['id']}/suspend", token=_MODERATOR_TOKEN
    )
    assert status == HTTPStatus.OK
    assert suspended["status"] == "suspended"

    status, searched = _request(moderated_catalog, "GET", "/v1/entries")
    assert status == HTTPStatus.OK
    assert [e["status"] for e in searched["entries"] if e["id"] == entry["id"]] == ["suspended"]


def test_suspend_entry_rejects_wrong_moderator_token(moderated_catalog):
    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token)
    status, payload = _request(
        moderated_catalog, "POST", f"/v1/entries/{entry['id']}/suspend", token="wrong-token"
    )
    assert status == HTTPStatus.UNAUTHORIZED
    assert payload["error"]["code"] == "invalid_moderator_token"


def test_remove_entry_disappears_from_discovery(moderated_catalog):
    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token)

    status, _ = _request(
        moderated_catalog, "POST", f"/v1/entries/{entry['id']}/remove", token=_MODERATOR_TOKEN
    )
    assert status == HTTPStatus.OK

    status, _ = _request(moderated_catalog, "GET", f"/v1/entries/{entry['id']}")
    assert status == HTTPStatus.NOT_FOUND

    status, searched = _request(moderated_catalog, "GET", "/v1/entries")
    assert entry["id"] not in {e["id"] for e in searched["entries"]}


def test_remove_entry_does_not_affect_an_existing_declarations_ability_to_install(moderated_catalog):
    """AC-002: removal is discovery-only. A workspace declaration built from the
    entry's recorded origin+digest still parses via the platform's own install-path
    grammar after removal -- proving the takedown never touches the install path."""
    from artalized_pipeline.pack_sources import parse_origin

    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token)
    declared_origin = {"origin": entry["origin"]["origin"], "sha256": entry["origin"]["sha256"]}

    _request(
        moderated_catalog, "POST", f"/v1/entries/{entry['id']}/remove", token=_MODERATOR_TOKEN
    )

    status, _ = _request(moderated_catalog, "GET", f"/v1/entries/{entry['id']}")
    assert status == HTTPStatus.NOT_FOUND

    reparsed = parse_origin(declared_origin)
    assert reparsed.sha256 == entry["origin"]["sha256"]


def test_suspend_unknown_entry_returns_404(moderated_catalog):
    status, payload = _request(
        moderated_catalog, "POST", "/v1/entries/does-not-exist/suspend", token=_MODERATOR_TOKEN
    )
    assert status == HTTPStatus.NOT_FOUND
    assert payload["error"]["code"] == "entry_not_found"


# -- AC-005: publisher account recovery ----------------------------------


def test_reset_publisher_token_requires_moderator_token(catalog):
    publisher_id, _ = _register_publisher(catalog)
    status, payload = _request(catalog, "POST", f"/v1/publishers/{publisher_id}/reset-token")
    assert status == HTTPStatus.SERVICE_UNAVAILABLE
    assert payload["error"]["code"] == "moderation_not_configured"


def test_reset_publisher_token_invalidates_old_token_and_issues_a_new_one(moderated_catalog):
    publisher_id, old_token = _register_publisher(moderated_catalog)

    status, payload = _request(
        moderated_catalog,
        "POST",
        f"/v1/publishers/{publisher_id}/reset-token",
        token=_MODERATOR_TOKEN,
    )
    assert status == HTTPStatus.OK
    new_token = payload["token"]
    assert new_token != old_token

    # The old (potentially compromised) token no longer authenticates a submission...
    status, _ = _submit_entry(moderated_catalog, old_token)
    assert status == HTTPStatus.UNAUTHORIZED
    # ...while the newly-issued token does, with no cooperation from the old one needed.
    status, entry = _submit_entry(moderated_catalog, new_token)
    assert status == HTTPStatus.OK
    assert entry["name"] == "branch-ops"


def test_reset_publisher_token_unknown_publisher_returns_404(moderated_catalog):
    status, payload = _request(
        moderated_catalog,
        "POST",
        "/v1/publishers/does-not-exist/reset-token",
        token=_MODERATOR_TOKEN,
    )
    assert status == HTTPStatus.NOT_FOUND
    assert payload["error"]["code"] == "publisher_not_found"


def test_each_published_version_is_listed_as_its_own_record(catalog):
    _, token = _register_publisher(catalog)
    for version, digest in (("1.0.0", "1" * 64), ("1.1.0", "2" * 64)):
        status, _ = _submit_entry(
            catalog,
            token,
            version=version,
            origin={
                "origin": f"https://packs.example.com/branch-ops-{version}.tar.gz",
                "sha256": digest,
            },
        )
        assert status == HTTPStatus.OK
    status, payload = _request(catalog, "GET", "/v1/entries?q=branch-ops&kind=pack")
    assert status == HTTPStatus.OK
    assert sorted(entry["version"] for entry in payload["entries"]) == ["1.0.0", "1.1.0"]


@pytest.mark.parametrize("action, status", [("remove", "removed"), ("suspend", "suspended")])
def test_a_new_version_does_not_undo_what_a_moderator_did(moderated_catalog, action, status):
    _, token = _register_publisher(moderated_catalog)
    _, entry = _submit_entry(moderated_catalog, token, version="1.0.0")
    _request(moderated_catalog, "POST", f"/v1/entries/{entry['id']}/{action}", token=_MODERATOR_TOKEN)

    _, new_version = _submit_entry(moderated_catalog, token, version="1.0.1")

    assert new_version["status"] == status


def test_a_negative_content_length_is_refused(catalog):
    address = urllib.parse.urlsplit(catalog)
    connection = http.client.HTTPConnection(address.hostname, address.port, timeout=10)
    connection.putrequest("POST", "/v1/publishers")
    connection.putheader("Content-Length", "-1")
    connection.endheaders()
    response = connection.getresponse()

    assert response.status == HTTPStatus.BAD_REQUEST
    assert json.loads(response.read())["error"]["code"] == "invalid_content_length"
    connection.close()
