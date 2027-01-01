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

"""End-to-end coverage for ``artalized audit list`` / ``artalized audit show`` subcommands.

The fake server records every request payload so tests assert both exit code and
the byte-shape of the message that crossed the client boundary. Every audit
command sends only ``audit_list`` / ``audit_show`` — read-only (AC-004).
"""

import argparse
import io
import json
from collections.abc import Callable

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import audit as audit_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_EVENT_1 = {
    "id": "e1",
    "event_type": "auth_mode.startup",
    "timestamp": "2026-01-01T00:00:00+00:00",
    "caller_identity": None,
    "client_kind": "server",
    "source_endpoint": None,
    "code": "api-key",
    "node_id": None,
    "requested_resource": None,
}


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = audit_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestAuditList:
    def test_list_table_renders_events(self) -> None:
        client = FakeServerClient(
            {"audit_list": lambda _msg: {"type": "audit_entries", "entries": [_EVENT_1]}}
        )
        rc, out, err = _run(["audit", "list"], client)
        assert rc == EXIT_OK
        assert err == ""
        assert "e1" in out
        assert "auth_mode.startup" in out
        assert client.sent_requests == [{"type": "audit_list"}]

    def test_list_since_and_type_are_forwarded(self) -> None:
        client = FakeServerClient(
            {"audit_list": lambda _msg: {"type": "audit_entries", "entries": []}}
        )
        rc, out, err = _run(
            [
                "audit",
                "list",
                "--since",
                "2026-03-01T00:00:00+00:00",
                "--type",
                "auth_mode.startup",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "audit_list",
                "since": "2026-03-01T00:00:00+00:00",
                "event_type": "auth_mode.startup",
            }
        ]

    def test_list_json_emits_object_with_entries(self) -> None:
        client = FakeServerClient(
            {"audit_list": lambda _msg: {"type": "audit_entries", "entries": [_EVENT_1]}}
        )
        rc, out, err = _run(["audit", "list", "--json"], client)
        assert rc == EXIT_OK
        parsed = json.loads(out)
        assert parsed["entries"][0]["id"] == "e1"
        assert parsed["entries"][0]["code"] == "api-key"
        assert parsed["truncated"] is False

    def test_list_prints_truncation_notice_to_stderr(self) -> None:
        # arch-003: when the server caps the result, the table stays clean on
        # stdout and a warning naming the cap/total lands on stderr.
        client = FakeServerClient(
            {
                "audit_list": lambda _msg: {
                    "type": "audit_entries",
                    "entries": [_EVENT_1],
                    "total": 640,
                    "limit": 500,
                    "truncated": True,
                }
            }
        )
        rc, out, err = _run(["audit", "list"], client)
        assert rc == EXIT_OK
        assert "e1" in out
        assert "note:" not in out
        assert "500" in err
        assert "640" in err

    def test_list_json_carries_truncation_signal_on_stdout(self) -> None:
        # bug-002: --json conveys the cap machine-readably inside the stdout
        # object; the prose stderr note is a text-mode-only affordance.
        client = FakeServerClient(
            {
                "audit_list": lambda _msg: {
                    "type": "audit_entries",
                    "entries": [_EVENT_1],
                    "total": 640,
                    "limit": 500,
                    "truncated": True,
                }
            }
        )
        rc, out, err = _run(["audit", "list", "--json"], client)
        assert rc == EXIT_OK
        parsed = json.loads(out)
        assert parsed["entries"][0]["id"] == "e1"
        assert parsed["total"] == 640
        assert parsed["limit"] == 500
        assert parsed["truncated"] is True
        # No prose note in --json mode -- the signal is on stdout, not stderr.
        assert err == ""

    def test_list_empty_shows_message(self) -> None:
        client = FakeServerClient(
            {"audit_list": lambda _msg: {"type": "audit_entries", "entries": []}}
        )
        rc, out, err = _run(["audit", "list"], client)
        assert rc == EXIT_OK
        assert "no audit events" in out

    def test_malformed_since_error_surfaces(self) -> None:
        client = FakeServerClient(
            {
                "audit_list": lambda _msg: {
                    "type": "error",
                    "code": "invalid_timestamp",
                    "message": "'since' is not a valid ISO-8601 timestamp: 'x'",
                    "field": "since",
                }
            }
        )
        rc, out, err = _run(["audit", "list", "--since", "x"], client)
        assert rc == EXIT_OTHER_SERVER
        assert "invalid_timestamp" in err


class TestAuditShow:
    def test_show_renders_full_payload(self) -> None:
        client = FakeServerClient(
            {"audit_show": lambda _msg: {"type": "audit_event", "event": _EVENT_1}}
        )
        rc, out, err = _run(["audit", "show", "e1"], client)
        assert rc == EXIT_OK
        assert err == ""
        assert "auth_mode.startup" in out
        assert "api-key" in out
        assert client.sent_requests == [{"type": "audit_show", "event_id": "e1"}]

    def test_show_json_round_trips(self) -> None:
        client = FakeServerClient(
            {"audit_show": lambda _msg: {"type": "audit_event", "event": _EVENT_1}}
        )
        rc, out, err = _run(["audit", "show", "e1", "--json"], client)
        assert rc == EXIT_OK
        assert json.loads(out)["id"] == "e1"

    def test_show_unknown_id_surfaces_not_found(self) -> None:
        client = FakeServerClient(
            {
                "audit_show": lambda _msg: {
                    "type": "error",
                    "code": "not_found",
                    "message": "Audit event not found: 'ghost'",
                }
            }
        )
        rc, out, err = _run(["audit", "show", "ghost"], client)
        assert rc == EXIT_OTHER_SERVER
        assert "not_found" in err
