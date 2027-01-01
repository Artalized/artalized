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

from artalized_cli.allowlist import (
    ADD_RESPONSE_TYPES,
    LIST_RESPONSE_TYPES,
    REMOVE_RESPONSE_TYPES,
    SET_ACCESS_RESPONSE_TYPES,
    AllowlistEntry,
    build_add_request,
    build_list_request,
    build_remove_request,
    build_set_access_request,
    format_error_envelope,
    parse_list_response,
)


class TestRequestBuilders:
    def test_add_request_shape(self) -> None:
        req = build_add_request("proj-1", "alice@example.com")

        assert req == {
            "type": "allowlist_add",
            "project_id": "proj-1",
            "email": "alice@example.com",
        }

    def test_remove_request_shape(self) -> None:
        req = build_remove_request("proj-1", "alice@example.com")

        assert req == {
            "type": "allowlist_remove",
            "project_id": "proj-1",
            "email": "alice@example.com",
        }

    def test_list_request_shape(self) -> None:
        req = build_list_request("proj-1")

        assert req == {"type": "list_allowlist", "project_id": "proj-1"}

    def test_set_access_request_shape(self) -> None:
        req = build_set_access_request("proj-1", "alice@example.com", "read-write")

        assert req == {
            "type": "allowlist_set_access",
            "project_id": "proj-1",
            "email": "alice@example.com",
            "access": "read-write",
        }


class TestExpectedResponseTypes:
    def test_add_includes_error(self) -> None:
        assert "error" in ADD_RESPONSE_TYPES
        assert "allowlist_added" in ADD_RESPONSE_TYPES

    def test_remove_includes_error(self) -> None:
        assert "error" in REMOVE_RESPONSE_TYPES
        assert "allowlist_removed" in REMOVE_RESPONSE_TYPES

    def test_list_includes_error(self) -> None:
        assert "error" in LIST_RESPONSE_TYPES
        assert "allowlist" in LIST_RESPONSE_TYPES

    def test_set_access_includes_error(self) -> None:
        assert "error" in SET_ACCESS_RESPONSE_TYPES
        assert "allowlist_access_set" in SET_ACCESS_RESPONSE_TYPES


class TestParseListResponse:
    def test_normalises_empty_subject_to_none(self) -> None:
        payload = {
            "type": "allowlist",
            "project_id": "proj-1",
            "entries": [
                {
                    "email": "a@example.com",
                    "subject": "",
                    "access": "read-only",
                    "added_at": "2026-05-01T00:00:00Z",
                },
                {
                    "email": "b@example.com",
                    "subject": "google-sub-123",
                    "access": "read-write",
                    "added_at": "2026-05-02T00:00:00Z",
                },
            ],
        }

        entries = parse_list_response(payload)

        assert entries == [
            AllowlistEntry(
                email="a@example.com",
                subject=None,
                access="read-only",
                added_at="2026-05-01T00:00:00Z",
            ),
            AllowlistEntry(
                email="b@example.com",
                subject="google-sub-123",
                access="read-write",
                added_at="2026-05-02T00:00:00Z",
            ),
        ]

    def test_missing_subject_field_yields_none(self) -> None:
        payload = {
            "type": "allowlist",
            "project_id": "proj-1",
            "entries": [
                {"email": "c@example.com", "added_at": "2026-05-03T00:00:00Z"},
            ],
        }

        entries = parse_list_response(payload)

        # A missing access field defaults to read-only (matches the server default).
        assert entries == [
            AllowlistEntry(
                email="c@example.com",
                subject=None,
                access="read-only",
                added_at="2026-05-03T00:00:00Z",
            ),
        ]

    def test_empty_entries_yields_empty_list(self) -> None:
        payload = {"type": "allowlist", "project_id": "proj-1", "entries": []}

        assert parse_list_response(payload) == []


class TestFormatErrorEnvelope:
    def test_includes_code_and_message(self) -> None:
        envelope = {
            "type": "error",
            "code": "not_authorized",
            "message": "caller is not the workspace owner",
        }

        assert format_error_envelope(envelope) == (
            "error[not_authorized]: caller is not the workspace owner"
        )

    def test_missing_code_falls_back_to_unknown(self) -> None:
        envelope = {"type": "error", "message": "something went wrong"}

        assert format_error_envelope(envelope) == "error[unknown]: something went wrong"

    def test_missing_message_yields_blank_message(self) -> None:
        envelope = {"type": "error", "code": "invalid_email"}

        assert format_error_envelope(envelope) == "error[invalid_email]: "
