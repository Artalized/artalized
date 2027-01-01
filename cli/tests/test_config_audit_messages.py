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

"""Unit coverage for the shared config/audit builders, parsers, and formatters."""

import json

from artalized_cli.config_audit import (
    AuditEntry,
    AuditListPage,
    build_audit_list_request,
    build_audit_show_request,
    build_config_show_request,
    format_audit_event_json,
    format_audit_list_json,
    format_audit_truncation_notice,
    format_config_json,
    parse_audit_entries,
    parse_audit_event,
    parse_audit_page,
    parse_config_response,
)


class TestRequestBuilders:
    def test_config_show_request(self) -> None:
        assert build_config_show_request() == {"type": "config_show"}

    def test_audit_list_request_omits_absent_filters(self) -> None:
        assert build_audit_list_request() == {"type": "audit_list"}

    def test_audit_list_request_includes_since_and_type(self) -> None:
        assert build_audit_list_request(
            since="2026-01-01T00:00:00+00:00", event_type="auth_mode.startup"
        ) == {
            "type": "audit_list",
            "since": "2026-01-01T00:00:00+00:00",
            "event_type": "auth_mode.startup",
        }

    def test_audit_show_request(self) -> None:
        assert build_audit_show_request("evt-1") == {
            "type": "audit_show",
            "event_id": "evt-1",
        }


class TestParsers:
    def test_parse_config_response(self) -> None:
        view = parse_config_response(
            {
                "type": "config",
                "auth_mode": "api-key",
                "bind_address": "127.0.0.1:8765",
                "registration_policy": "owner-only",
                "no_auth": True,
                "allowlist_counts": [
                    {"project_id": "p1", "name": "alpha", "count": 2},
                ],
            }
        )
        assert view.auth_mode == "api-key"
        assert view.bind_address == "127.0.0.1:8765"
        assert view.no_auth is True
        assert view.allowlist_counts[0].name == "alpha"
        assert view.allowlist_counts[0].count == 2

    def test_parse_audit_entries(self) -> None:
        entries = parse_audit_entries(
            {
                "type": "audit_entries",
                "entries": [
                    {
                        "id": "e1",
                        "event_type": "auth_mode.startup",
                        "timestamp": "2026-01-01T00:00:00+00:00",
                        "client_kind": "server",
                    }
                ],
            }
        )
        assert len(entries) == 1
        assert entries[0].id == "e1"
        assert entries[0].caller_identity is None

    def test_parse_audit_page_reads_truncation_signal(self) -> None:
        page = parse_audit_page(
            {
                "type": "audit_entries",
                "entries": [{"id": "e1", "event_type": "x", "client_kind": "server"}],
                "total": 501,
                "limit": 500,
                "truncated": True,
            }
        )
        assert [entry.id for entry in page.entries] == ["e1"]
        assert page.total == 501
        assert page.limit == 500
        assert page.truncated is True

    def test_parse_audit_page_defaults_to_complete_for_legacy_payload(self) -> None:
        # A server that predates the truncation fields must never be read as
        # truncated (no false warning).
        page = parse_audit_page(
            {
                "type": "audit_entries",
                "entries": [{"id": "e1", "event_type": "x", "client_kind": "server"}],
            }
        )
        assert page.total == 1
        assert page.truncated is False

    def test_parse_audit_event(self) -> None:
        entry = parse_audit_event(
            {
                "type": "audit_event",
                "event": {
                    "id": "e1",
                    "event_type": "auth_mode.startup",
                    "timestamp": "2026-01-01T00:00:00+00:00",
                    "client_kind": "server",
                    "code": "api-key",
                },
            }
        )
        assert entry.id == "e1"
        assert entry.code == "api-key"


class TestJsonFormattersEquivalence:
    """AC-007: JSON output is machine-readable and equivalent to the typed view."""

    def test_config_json_round_trips(self) -> None:
        view = parse_config_response(
            {
                "auth_mode": "oauth-personal",
                "bind_address": "127.0.0.1:8765",
                "registration_policy": "open",
                "no_auth": False,
                "allowlist_counts": [{"project_id": "p1", "name": "a", "count": 3}],
            }
        )
        parsed = json.loads(format_config_json(view))
        assert parsed == {
            "auth_mode": "oauth-personal",
            "bind_address": "127.0.0.1:8765",
            "registration_policy": "open",
            "no_auth": False,
            "allowlist_counts": [{"project_id": "p1", "name": "a", "count": 3}],
        }

    def test_audit_list_json_wraps_entries_in_object(self) -> None:
        entries = [
            AuditEntry(
                id="e1",
                event_type="auth_mode.startup",
                timestamp="2026-01-01T00:00:00+00:00",
                caller_identity=None,
                client_kind="server",
                source_endpoint=None,
                code="api-key",
                node_id=None,
                requested_resource=None,
            )
        ]
        page = AuditListPage(entries=entries, total=1, limit=500, truncated=False)
        parsed = json.loads(format_audit_list_json(page))
        assert parsed["entries"][0]["id"] == "e1"
        assert parsed["entries"][0]["code"] == "api-key"
        assert parsed["total"] == 1
        assert parsed["limit"] == 500
        assert parsed["truncated"] is False

    def test_audit_list_json_carries_truncation_signal(self) -> None:
        # bug-002: a --json consumer must detect the cap from stdout alone,
        # without parsing the human-readable stderr note.
        page = AuditListPage(entries=[], total=640, limit=500, truncated=True)
        parsed = json.loads(format_audit_list_json(page))
        assert parsed["total"] == 640
        assert parsed["limit"] == 500
        assert parsed["truncated"] is True

    def test_audit_event_json_matches_show(self) -> None:
        entry = parse_audit_event(
            {"event": {"id": "e1", "event_type": "x", "client_kind": "server"}}
        )
        parsed = json.loads(format_audit_event_json(entry))
        assert parsed["id"] == "e1"
        assert parsed["event_type"] == "x"


class TestTruncationNotice:
    """arch-003: a capped list warns rather than silently hiding older matches."""

    def test_notice_reports_cap_and_total_when_truncated(self) -> None:
        page = AuditListPage(entries=[], total=1234, limit=500, truncated=True)
        notice = format_audit_truncation_notice(page)
        assert notice is not None
        assert "500" in notice
        assert "1234" in notice
        assert "--since" in notice
        assert "--type" in notice

    def test_no_notice_when_not_truncated(self) -> None:
        page = AuditListPage(entries=[], total=3, limit=500, truncated=False)
        assert format_audit_truncation_notice(page) is None
