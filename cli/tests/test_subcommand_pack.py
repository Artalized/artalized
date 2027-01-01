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

"""End-to-end coverage for ``artalized pack`` one-shot subcommands (REQ-SECURITY-004).

Mirrors ``test_subcommand_addon.py``'s grant/revoke/grants coverage: the fake
server records every request payload so tests assert both the exit code and
the byte-shape of the message that crossed the client-request boundary.
"""

import argparse
import io
import json
from collections.abc import Callable

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import pack as pack_command
from artalized_cli.commands.pack import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
)
from artalized_cli.config import Config
from artalized_cli.pack import PACK_CAPABILITIES
from artalized_pipeline.pack_capability_grants import (
    GENERATED_EXECUTABLES_CAPABILITY,
    GIT_SIGNING_CAPABILITY,
    GITHUB_SESSION_CAPABILITY,
    OAUTH_SESSION_CAPABILITY,
    REPOSITORIES_CAPABILITY,
)
from tests.fakes import FakeServerClient

SERVER_URL = "ws://127.0.0.1:65535"


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    args: argparse.Namespace = build_arg_parser().parse_args(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = pack_command.run(
        args,
        Config(server_url=SERVER_URL),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


def test_cli_vocabulary_equals_the_engine_mirror_constants() -> None:
    """Red step skipped: characterization of the already-agreeing vocabularies.

    The engine's constants mirror the server's pack capability enum (pinned in
    ``pipeline/tests/test_pack_capability_grants.py``); no single environment
    imports the CLI, engine and server together, so each side is pinned
    against the engine's constants.
    """
    assert set(PACK_CAPABILITIES) == {
        OAUTH_SESSION_CAPABILITY,
        GIT_SIGNING_CAPABILITY,
        GITHUB_SESSION_CAPABILITY,
        GENERATED_EXECUTABLES_CAPABILITY,
        REPOSITORIES_CAPABILITY,
    }


class TestGrant:
    def test_grant_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_add": lambda _req: {
                    "type": "pack_grant_added",
                    "pack": "acme/tools",
                    "capability": "oauth_session",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(
            ["pack", "grant", "--capability", "oauth_session", "--pack", "acme/tools"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "pack_grant_add",
                "capability": "oauth_session",
                "pack": "acme/tools",
            }
        ]
        assert "granted oauth_session to pack acme/tools" in out

    def test_grant_git_signing_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_add": lambda _req: {
                    "type": "pack_grant_added",
                    "pack": "acme/tools",
                    "capability": "git_signing",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(
            ["pack", "grant", "--capability", "git_signing", "--pack", "acme/tools"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {"type": "pack_grant_add", "capability": "git_signing", "pack": "acme/tools"}
        ]
        assert "granted git_signing to pack acme/tools" in out

    def test_grant_github_session_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_add": lambda _req: {
                    "type": "pack_grant_added",
                    "pack": "acme/tools",
                    "capability": "github_session",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(
            ["pack", "grant", "--capability", "github_session", "--pack", "acme/tools"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {"type": "pack_grant_add", "capability": "github_session", "pack": "acme/tools"}
        ]
        assert "granted github_session to pack acme/tools" in out

    def test_omitting_pack_sends_an_unqualified_grant(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_add": lambda _req: {
                    "type": "pack_grant_added",
                    "pack": None,
                    "capability": "oauth_session",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(["pack", "grant", "--capability", "oauth_session"], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "pack_grant_add", "capability": "oauth_session"}]
        assert "granted oauth_session to every pack (unqualified grant)" in out

    def test_an_unknown_capability_is_rejected_without_a_round_trip(self) -> None:
        client = FakeServerClient({})
        rc, _, err = _run(["pack", "grant", "--capability", "admin"], client)
        assert rc == EXIT_INPUT
        assert "invalid_capability_value" in err
        assert client.sent_requests == []


class TestRevoke:
    def test_revoke_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_revoke": lambda _req: {
                    "type": "pack_grant_revoked",
                    "pack": "acme/tools",
                    "capability": "oauth_session",
                    "revoked": 1,
                }
            }
        )
        rc, out, _ = _run(
            ["pack", "revoke", "--capability", "oauth_session", "--pack", "acme/tools"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "pack_grant_revoke",
                "capability": "oauth_session",
                "pack": "acme/tools",
            }
        ]
        assert "revoked oauth_session from pack acme/tools" in out

    def test_revoke_not_found_surfaces_the_server_error(self) -> None:
        client = FakeServerClient(
            {
                "pack_grant_revoke": lambda _req: {
                    "type": "error",
                    "code": "grant_not_found",
                    "message": "pack 'acme/tools' holds no 'oauth_session' grant",
                    "field": "capability",
                }
            }
        )
        rc, _, err = _run(
            ["pack", "revoke", "--capability", "oauth_session", "--pack", "acme/tools"],
            client,
        )
        assert rc != EXIT_OK
        assert "grant_not_found" in err


class TestGrants:
    def test_grants_lists_every_grant_by_default(self) -> None:
        client = FakeServerClient(
            {
                "list_pack_grants": lambda _req: {
                    "type": "pack_grants",
                    "pack": None,
                    "grants": [
                        {
                            "pack": "acme/tools",
                            "capability": "oauth_session",
                            "granted_at": "2026-01-01T00:00:00Z",
                        },
                        {
                            "pack": None,
                            "capability": "oauth_session",
                            "granted_at": "2026-01-02T00:00:00Z",
                        },
                    ],
                }
            }
        )
        rc, out, _ = _run(["pack", "grants"], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "list_pack_grants"}]
        assert "acme/tools" in out
        assert "oauth_session" in out

    def test_grants_filters_to_one_pack(self) -> None:
        client = FakeServerClient(
            {
                "list_pack_grants": lambda _req: {
                    "type": "pack_grants",
                    "pack": "acme/tools",
                    "grants": [
                        {
                            "pack": "acme/tools",
                            "capability": "oauth_session",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                }
            }
        )
        rc, _, _ = _run(["pack", "grants", "--pack", "acme/tools"], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "list_pack_grants", "pack": "acme/tools"}]

    def test_grants_json_output(self) -> None:
        client = FakeServerClient(
            {
                "list_pack_grants": lambda _req: {
                    "type": "pack_grants",
                    "pack": None,
                    "grants": [
                        {
                            "pack": "acme/tools",
                            "capability": "oauth_session",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                }
            }
        )
        rc, out, _ = _run(["pack", "grants", "--json"], client)
        assert rc == EXIT_OK
        payload = json.loads(out)
        assert payload["grants"] == [
            {
                "pack": "acme/tools",
                "capability": "oauth_session",
                "granted_at": "2026-01-01T00:00:00Z",
            }
        ]

    def test_grants_renders_a_git_signing_row_in_table_and_json(self) -> None:
        response = {
            "type": "pack_grants",
            "pack": None,
            "grants": [
                {
                    "pack": "acme/tools",
                    "capability": "git_signing",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            ],
        }
        client = FakeServerClient({"list_pack_grants": lambda _req: response})
        rc, out, _ = _run(["pack", "grants"], client)
        assert rc == EXIT_OK
        assert "git_signing" in out
        rc, out, _ = _run(["pack", "grants", "--json"], client)
        assert rc == EXIT_OK
        assert json.loads(out)["grants"][0]["capability"] == "git_signing"

    def test_no_grants_prints_a_clear_message(self) -> None:
        client = FakeServerClient(
            {
                "list_pack_grants": lambda _req: {
                    "type": "pack_grants",
                    "pack": None,
                    "grants": [],
                }
            }
        )
        rc, out, _ = _run(["pack", "grants"], client)
        assert rc == EXIT_OK
        assert "no pack sandbox capability grants" in out


def _status(state: str, pipelines: list[str], **extra) -> dict:
    return {
        "type": "pack_registration_status",
        "registration_id": "reg1",
        "state": state,
        "pipelines": pipelines,
        "pipelines_registered": len(pipelines),
        "pipeline_errors": [],
        "pinned": [],
        "moved": None,
        **extra,
    }


def _accepted(_request: dict) -> dict:
    return {"type": "pack_registration_accepted", "registration_id": "reg1", "project_id": "p"}


def _statuses(*replies: dict) -> Callable[[dict], dict]:
    remaining = list(replies)
    return lambda _request: remaining.pop(0) if len(remaining) > 1 else remaining[0]


@pytest.fixture(autouse=True)
def _fast_status_polling(monkeypatch) -> None:
    monkeypatch.setattr(pack_command, "_STATUS_POLL_SECONDS", 0)


class TestRegister:
    def test_register_follows_the_acknowledged_registration_to_its_end(self) -> None:
        client = FakeServerClient(
            {
                "register_pack": _accepted,
                "pack_registration_status": _statuses(
                    _status("running", ["acme-ops:a.yaml"]),
                    _status(
                        "succeeded",
                        ["acme-ops:a.yaml", "acme-ops:b.yaml"],
                        pinned=[{"pack": "acme-ops", "previous": "old", "ref": "new"}],
                    ),
                ),
            }
        )
        rc, out, _ = _run(
            [
                "pack",
                "register",
                "--project",
                "proj1",
                "--pack",
                "a",
                "--pack",
                "b",
                "--ref",
                "new",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests[0] == {
            "type": "register_pack",
            "project_id": "proj1",
            "packs": ["a", "b"],
            "expected_ref": "new",
        }
        assert client.request_timeouts[0] == ("register_pack", 5.0)
        first_position = out.index("registered acme-ops:a.yaml")
        second_position = out.index("registered acme-ops:b.yaml")
        assert first_position < second_position
        assert out.count("registered acme-ops:a.yaml") == 1
        assert "2 pipeline(s) registered" in out
        assert "pinned acme-ops: old -> new" in out

    def test_no_wait_exits_after_the_acknowledgement(self) -> None:
        client = FakeServerClient({"register_pack": _accepted})
        rc, out, _ = _run(["pack", "register", "--project", "p", "--no-wait"], client)
        assert rc == EXIT_OK
        assert "registration reg1 accepted" in out
        assert [request["type"] for request in client.sent_requests] == ["register_pack"]

    def test_missing_project_is_rejected_without_a_round_trip(self) -> None:
        client = FakeServerClient({})
        rc, _, err = _run(["pack", "register", "--pack", "a"], client)
        assert rc == EXIT_INPUT
        assert "missing_project" in err
        assert client.sent_requests == []

    def test_registration_denied_surfaces_not_authorized(self) -> None:
        client = FakeServerClient(
            {
                "register_pack": lambda _req: {
                    "type": "error",
                    "code": "not_authorized",
                    "message": "registration is not permitted",
                }
            }
        )
        rc, _, err = _run(["pack", "register", "--project", "proj1", "--pack", "a"], client)
        assert rc == EXIT_NOT_AUTHORIZED
        assert "not_authorized" in err

    def test_pipeline_errors_are_reported_as_a_failure_naming_each_pipeline(self) -> None:
        failed = _status(
            "failed",
            ["artalized/reference:ok.yaml"],
            pipeline_errors=[
                {
                    "pack": "artalized/reference",
                    "pipeline": "broken.yaml",
                    "reason": "invalid edge target",
                }
            ],
        )
        client = FakeServerClient(
            {"register_pack": _accepted, "pack_registration_status": _statuses(failed)}
        )
        rc, out, err = _run(
            ["pack", "register", "--project", "proj1", "--pack", "artalized/reference"], client
        )
        assert rc == EXIT_OTHER_SERVER
        assert "broken.yaml" in err
        assert "invalid edge target" in err
        assert "Traceback" not in err


class TestDeploy:
    def test_deploy_sends_the_commit_and_reports_the_previous_and_new_commit(self) -> None:
        client = FakeServerClient(
            {
                "deploy_pack": _accepted,
                "pack_registration_status": _statuses(
                    _status("succeeded", ["p:a.yaml"], moved={"previous": "old", "new": "new"})
                ),
            }
        )
        rc, out, _ = _run(
            ["pack", "deploy", "--project", "proj1", "--pack", "p", "--ref", "new"], client
        )
        assert rc == EXIT_OK
        assert client.sent_requests[0] == {
            "type": "deploy_pack",
            "project_id": "proj1",
            "pack": "p",
            "ref": "new",
        }
        assert "checkout moved: old -> new" in out
