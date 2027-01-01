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

"""``artalized people``: what it asks the server, and what it prints."""

import io
import json
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.client import AnswerTimeoutError
from artalized_cli.commands import people
from artalized_cli.config import Config
from artalized_cli.local_access import read_local_credential

from .fakes import FakeServerClient

_FRIEND = {
    "email": "friend@example.com",
    "subject": "123",
    "access": "allowed",
    "in_server_config": False,
    "sign_ins": 2,
    "last_signed_in_at": "2026-12-30T21:17:51.352913+00:00",
    "connections": 2,
    "remote_connections": 2,
    "connected_since": "2026-12-30T21:18:02.000000Z",
}
_PROGRAMS = {
    **_FRIEND,
    "email": None,
    "access": "this computer",
    "connections": 0,
    "remote_connections": 0,
    "connected_since": None,
}


def _run(arguments: list[str], reply: dict) -> tuple[int, str, str, list[dict]]:
    client = FakeServerClient(
        {
            verb: lambda _request: reply
            for verb in (
                "accounts_list",
                "account_add",
                "account_remove",
                "account_sign_out",
                "account_request_ignore",
            )
        }
    )
    stdout, stderr = io.StringIO(), io.StringIO()
    exit_code = people.run(
        build_arg_parser().parse_args(["people", *arguments]),
        Config(),
        client_factory=lambda _config: client,
        stdout=stdout,
        stderr=stderr,
    )
    return exit_code, stdout.getvalue(), stderr.getvalue(), client.sent_requests


def test_the_table_says_who_is_connected_from_where() -> None:
    reply = {"type": "accounts", "remote_access": True, "accounts": [_FRIEND, _PROGRAMS]}
    exit_code, out, _, sent = _run(["list"], reply)
    assert (exit_code, sent) == (0, [{"type": "accounts_list"}])
    friend, programs = out.splitlines()[2:]
    assert "2 (remote), since 2026-12-30 21:18 UTC" in friend
    assert friend.endswith("2026-12-30 21:17 UTC")
    assert programs.startswith("(programs on this computer)")
    assert "Remote access is off" not in out


def test_the_list_says_when_remote_access_is_off_and_prints_json() -> None:
    reply = {"type": "accounts", "remote_access": False, "accounts": [_FRIEND]}
    assert "Remote access is off" in _run(["list"], reply)[1]
    assert json.loads(_run(["list", "--json"], reply)[1]) == [_FRIEND]


def test_the_list_names_who_tried_to_sign_in_without_access() -> None:
    request = {
        "email": "newcomer@example.com",
        "first_requested_at": "2026-12-31T10:00:00.000000Z",
        "last_requested_at": "2026-12-31T11:30:00.000000Z",
        "attempts": 3,
    }
    reply = {
        "type": "accounts",
        "remote_access": True,
        "accounts": [_FRIEND],
        "requests": [request],
    }
    out = _run(["list"], reply)[1]
    assert "newcomer@example.com  3 attempt(s), last 2026-12-31 11:30 UTC" in out
    assert "artalized people add <email>" in out
    assert "Tried to sign in" not in _run(["list"], {**reply, "requests": []})[1]


@pytest.mark.parametrize(
    ("action", "request_type", "reply_type", "printed"),
    [
        ("add", "account_add", "account_added", "may sign in now"),
        ("remove", "account_remove", "account_removed", "may no longer sign in; ended 2"),
        ("sign-out", "account_sign_out", "account_signed_out", "ended 2 sign-in(s) and closed 1"),
        ("ignore", "account_request_ignore", "account_request_ignored", "still may not sign in"),
    ],
)
def test_an_action_names_the_account_and_reports(
    action: str, request_type: str, reply_type: str, printed: str
) -> None:
    reply = {
        "type": reply_type,
        "email": "friend@example.com",
        "ended_sign_ins": 2,
        "closed_connections": 1,
    }
    exit_code, out, _, sent = _run([action, "friend@example.com"], reply)
    assert exit_code == 0
    assert sent == [{"type": request_type, "email": "friend@example.com"}]
    assert printed in out


@pytest.mark.parametrize(
    ("code", "exit_code"),
    [("not_authorized", 3), ("invalid_email", 2), ("account_is_owner", 4)],
)
def test_a_refusal_is_printed(code: str, exit_code: int) -> None:
    result = _run(["remove", "x"], {"type": "error", "code": code, "message": "no"})
    assert result[0] == exit_code, result
    assert result[2] == f"error[{code}]: no\n"


def test_a_server_that_does_not_answer_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never(*_args: object, **_options: object) -> dict:
        raise AnswerTimeoutError(5.0)

    monkeypatch.setattr(FakeServerClient, "request", never)
    exit_code, _, err, _ = _run(["list"], {})
    assert exit_code == 1
    assert err.startswith("error[server_timeout]")


def test_the_credential_is_read_for_a_server_on_this_computer_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    folder = tmp_path / ".artalized" / "local-access"
    folder.mkdir(parents=True)
    (folder / "8765").write_text("secret\n")
    assert read_local_credential("ws://127.0.0.1:8765") == "secret"
    assert read_local_credential("ws://localhost:8765/") == "secret"
    assert read_local_credential("ws://127.0.0.1:9999") is None
    assert read_local_credential("wss://example.com:8765") is None
    assert read_local_credential("ws://192.168.1.4:8765") is None
