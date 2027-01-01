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

"""End-to-end coverage for ``art allowlist`` one-shot subcommands.

The fake server records every request payload so tests can assert both the
exit code and the byte-shape of the message that crossed the
client-request boundary (TC-001 / TC-002 / TC-003 / TC-004 / TC-005 in the
test plan).
"""

import argparse
import io
import json
from collections.abc import Callable

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import allowlist as allowlist_command
from artalized_cli.commands.allowlist import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config
from tests.fakes import FakeServerClient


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
    rc = allowlist_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


# TC-001 — add (and idempotent re-add)
class TestAddSubcommand:
    def test_add_emits_correct_payload_and_exits_zero(self) -> None:
        client = FakeServerClient(
            {
                "allowlist_add": lambda msg: {
                    "type": "allowlist_added",
                    "project_id": msg["project_id"],
                    "email": msg["email"],
                }
            }
        )

        rc, out, err = _run(
            ["allowlist", "add", "alice@example.com", "--project", "proj-1"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        assert "alice@example.com" in out
        assert client.sent_requests == [
            {
                "type": "allowlist_add",
                "project_id": "proj-1",
                "email": "alice@example.com",
            }
        ]

    def test_idempotent_re_add_succeeds_silently(self) -> None:
        # Server returns the success envelope on both invocations because
        # add is idempotent on the wire.
        client = FakeServerClient(
            {
                "allowlist_add": lambda msg: {
                    "type": "allowlist_added",
                    "project_id": msg["project_id"],
                    "email": msg["email"],
                }
            }
        )

        rc1, _, err1 = _run(
            ["allowlist", "add", "alice@example.com", "--project", "proj-1"],
            client,
        )
        rc2, _, err2 = _run(
            ["allowlist", "add", "alice@example.com", "--project", "proj-1"],
            client,
        )

        assert rc1 == EXIT_OK and rc2 == EXIT_OK
        assert err1 == "" and err2 == ""
        assert len(client.sent_requests) == 2
        assert client.sent_requests[0] == client.sent_requests[1]


# TC-002 — remove (idempotent)
class TestRemoveSubcommand:
    def test_removing_the_last_person_warns_that_the_project_is_open(self) -> None:
        reply = {"type": "allowlist_removed", "opened_to_all": True}
        client = FakeServerClient({"allowlist_remove": lambda _msg: reply})
        rc, _, err = _run(["allowlist", "remove", "a@example.com", "--project", "p"], client)
        assert rc == EXIT_OK
        assert "every account that may sign in sees the project now" in " ".join(err.split())

    def test_remove_emits_correct_payload(self) -> None:
        client = FakeServerClient(
            {
                "allowlist_remove": lambda msg: {
                    "type": "allowlist_removed",
                    "project_id": msg["project_id"],
                    "email": msg["email"],
                }
            }
        )

        rc, out, err = _run(
            ["allowlist", "remove", "alice@example.com", "--project", "proj-1"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        assert "alice@example.com" in out
        assert client.sent_requests == [
            {
                "type": "allowlist_remove",
                "project_id": "proj-1",
                "email": "alice@example.com",
            }
        ]


# TC-003 — list (default table + --json)
class TestListSubcommand:
    @staticmethod
    def _list_responder(entries: list[dict]):
        def _responder(msg: dict) -> dict:
            return {
                "type": "allowlist",
                "project_id": msg["project_id"],
                "entries": entries,
            }

        return _responder

    def test_list_renders_table_with_columns(self) -> None:
        client = FakeServerClient(
            {
                "list_allowlist": self._list_responder(
                    [
                        {
                            "email": "alice@example.com",
                            "subject": "google-sub-123",
                            "added_at": "2026-05-01T00:00:00Z",
                        },
                        {
                            "email": "bob@example.com",
                            "subject": "",
                            "added_at": "2026-05-02T00:00:00Z",
                        },
                    ]
                )
            }
        )

        rc, out, err = _run(
            ["allowlist", "list", "--project", "proj-1"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        # Header columns are present
        for header in ("email", "subject", "added_at"):
            assert header in out
        assert "alice@example.com" in out
        assert "bob@example.com" in out
        assert "google-sub-123" in out

    def test_list_empty_shows_no_participants_message(self) -> None:
        client = FakeServerClient({"list_allowlist": self._list_responder([])})

        rc, out, err = _run(
            ["allowlist", "list", "--project", "proj-empty"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        assert "no participants configured" in out
        assert "proj-empty" in out

    def test_list_json_emits_machine_readable_array(self) -> None:
        entries = [
            {
                "email": "alice@example.com",
                "subject": "google-sub-123",
                "access": "read-write",
                "added_at": "2026-05-01T00:00:00Z",
            },
            {
                "email": "bob@example.com",
                "subject": "",
                "access": "read-only",
                "added_at": "2026-05-02T00:00:00Z",
            },
        ]
        client = FakeServerClient({"list_allowlist": self._list_responder(entries)})

        rc, out, err = _run(
            ["allowlist", "list", "--project", "proj-1", "--json"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        parsed = json.loads(out)
        assert parsed == [
            {
                "email": "alice@example.com",
                "subject": "google-sub-123",
                "access": "read-write",
                "added_at": "2026-05-01T00:00:00Z",
            },
            # Empty subject in the wire form is normalised to None / null
            # in the parsed entry — admins consume this for scripting.
            {
                "email": "bob@example.com",
                "subject": None,
                "access": "read-only",
                "added_at": "2026-05-02T00:00:00Z",
            },
        ]

    def test_list_json_empty_yields_empty_array(self) -> None:
        client = FakeServerClient({"list_allowlist": self._list_responder([])})

        rc, out, err = _run(
            ["allowlist", "list", "--project", "proj-empty", "--json"],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        assert json.loads(out) == []


# TC-004 — server-rejected mutation surfaces structured error
class TestStructuredErrorSurface:
    @staticmethod
    def _error_responder(code: str, message: str, field: str | None = None):
        envelope: dict = {"type": "error", "code": code, "message": message}
        if field is not None:
            envelope["field"] = field
        return lambda _msg: envelope

    def test_not_authorized_exits_with_dedicated_code(self) -> None:
        client = FakeServerClient(
            {
                "allowlist_add": self._error_responder(
                    "not_authorized", "caller is not the workspace owner"
                )
            }
        )

        rc, out, err = _run(
            ["allowlist", "add", "alice@example.com", "--project", "proj-1"],
            client,
        )

        assert rc == EXIT_NOT_AUTHORIZED
        assert out == ""
        assert "error[not_authorized]: caller is not the workspace owner" in err

    @pytest.mark.parametrize(
        ("code", "message", "field"),
        [
            ("project_not_found", "no project for that id", "project_id"),
            ("invalid_email", "email failed validation", "email"),
        ],
    )
    def test_other_server_errors_use_shared_exit_code(
        self, code: str, message: str, field: str
    ) -> None:
        client = FakeServerClient({"allowlist_add": self._error_responder(code, message, field)})

        rc, out, err = _run(
            ["allowlist", "add", "alice@example.com", "--project", "proj-1"],
            client,
        )

        assert rc == EXIT_OTHER_SERVER
        assert out == ""
        assert f"error[{code}]: {message}" in err


# TC-005 — missing --project surfaces structured error
class TestMissingProjectFlag:
    @pytest.mark.parametrize(
        "argv",
        [
            ["allowlist", "add", "alice@example.com"],
            ["allowlist", "remove", "alice@example.com"],
            ["allowlist", "list"],
        ],
    )
    def test_missing_project_exits_with_input_code(self, argv: list[str]) -> None:
        # The handler validates --project explicitly and never reaches the
        # client, so an "exploding" responder is fine.
        client = FakeServerClient({"allowlist_add": lambda _m: {"type": "allowlist_added"}})

        rc, out, err = _run(argv, client)

        assert rc == EXIT_INPUT
        assert out == ""
        assert "error[missing_project]: specify --project <id>" in err
        # The handler must short-circuit before contacting the server.
        assert client.sent_requests == []


# Connection-failure path
class TestConnectionFailure:
    def test_run_against_unreachable_server_returns_runtime_code(self) -> None:
        # Use a real ServerClient pointed at a closed port so we exercise
        # the actual connect() failure path; the request layer never gets
        # invoked because connect transitions to ERROR.
        from artalized_cli.client import ServerClient

        def _factory(_config: Config) -> ServerClient:
            return ServerClient(url="ws://127.0.0.1:65534")

        args = _parse_argv(["allowlist", "add", "alice@example.com", "--project", "proj-1"])
        stderr = io.StringIO()
        stdout = io.StringIO()

        rc = allowlist_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65534"),
            client_factory=_factory,
            stdout=stdout,
            stderr=stderr,
        )

        assert rc == EXIT_RUNTIME
        assert stdout.getvalue() == ""
        assert "error[connection_failed]:" in stderr.getvalue()


# set-access subcommand (REQ-SERVER-013 AC-007)
class TestSetAccessSubcommand:
    def test_set_access_emits_correct_payload_and_exits_zero(self) -> None:
        client = FakeServerClient(
            {
                "allowlist_set_access": lambda msg: {
                    "type": "allowlist_access_set",
                    "project_id": msg["project_id"],
                    "email": msg["email"],
                    "access": msg["access"],
                }
            }
        )

        rc, out, err = _run(
            [
                "allowlist",
                "set-access",
                "alice@example.com",
                "--project",
                "proj-1",
                "--access",
                "read-write",
            ],
            client,
        )

        assert rc == EXIT_OK
        assert err == ""
        assert "read-write" in out
        assert client.sent_requests == [
            {
                "type": "allowlist_set_access",
                "project_id": "proj-1",
                "email": "alice@example.com",
                "access": "read-write",
            }
        ]

    def test_set_access_missing_entry_surfaces_error(self) -> None:
        client = FakeServerClient(
            {
                "allowlist_set_access": lambda msg: {
                    "type": "error",
                    "code": "not_in_allowlist",
                    "message": "ghost@example.com is not on the allowlist",
                    "field": "email",
                }
            }
        )

        rc, out, err = _run(
            [
                "allowlist",
                "set-access",
                "ghost@example.com",
                "--project",
                "proj-1",
                "--access",
                "read-write",
            ],
            client,
        )

        assert rc == EXIT_OTHER_SERVER
        assert "not_in_allowlist" in err

    def test_set_access_requires_access_flag(self) -> None:
        # argparse enforces --access as required; a missing flag is a parse error.
        with pytest.raises(SystemExit):
            _parse_argv(["allowlist", "set-access", "alice@example.com", "--project", "proj-1"])
