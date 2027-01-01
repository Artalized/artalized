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

"""End-to-end coverage for ``artalized addon`` one-shot subcommands.

The fake server records every request payload so tests assert both the exit code
and the byte-shape of the message that crossed the client-request boundary.
"""

import argparse
import io
import json
from collections.abc import Callable

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import addon as addon_command
from artalized_cli.commands.addon import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config
from tests.fakes import FakeServerClient, RequestFailingClient

IDENTITY = "atlas@addons.example"
SERVER_URL = "ws://127.0.0.1:65535"


def _registered_reply(_req: dict) -> dict:
    """A complete ``addon_registered`` reply from a current server."""
    return {
        "type": "addon_registered",
        "identity": IDENTITY,
        "label": "Branch Atlas",
        "added_at": "2026-01-01T00:00:00Z",
        "manifest": None,
        "credential": "opaque-token",
        "public_api_version": "1.0.0-alpha",
        "public_api_major": 1,
    }


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(
    argv: list[str],
    client: FakeServerClient,
    *,
    confirm_reader: Callable[[], str] | None = None,
    endpoint_reader: Callable[[], str] | None = None,
) -> tuple[int, str, str]:
    args: argparse.Namespace = build_arg_parser().parse_args(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = addon_command.run(
        args,
        Config(server_url=SERVER_URL),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
        confirm_reader=confirm_reader,
        endpoint_reader=endpoint_reader,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


def _manifest_dict(capabilities: list[dict] | None = None) -> dict:
    """The manifest content ``_write_manifest`` serializes to disk.

    ``capabilities`` defaults to one ``read``/``*`` entry; pass ``[]`` for a
    manifest that declares nothing to grant.
    """
    return {
        "manifest_version": 1,
        "addon": IDENTITY,
        "name": "Branch Atlas",
        "version": "0.1.0",
        "api_major": 1,
        "capabilities": (
            [{"capability": "read", "scope": "*"}] if capabilities is None else capabilities
        ),
    }


def _write_manifest(tmp_path, capabilities: list[dict] | None = None) -> str:
    """Write ``_manifest_dict(capabilities)`` to disk and return its path."""
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(_manifest_dict(capabilities)), encoding="utf-8")
    return str(path)


def _no_existing_pairing(_req: dict) -> dict:
    return {"type": "addons", "addons": []}


class TestRegister:
    def test_register_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "addon_register": lambda _req: {
                    "type": "addon_registered",
                    "identity": IDENTITY,
                    "label": "Branch Atlas",
                    "added_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(["addon", "register", IDENTITY, "--label", "Branch Atlas"], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "addon_register",
                "identity": IDENTITY,
                "label": "Branch Atlas",
            }
        ]
        assert "no capabilities" in out

    def test_label_is_omitted_when_not_given(self) -> None:
        client = FakeServerClient(
            {
                "addon_register": lambda _req: {
                    "type": "addon_registered",
                    "identity": IDENTITY,
                    "label": IDENTITY,
                    "added_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, _, _ = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "addon_register", "identity": IDENTITY}]

    def test_a_not_authorized_rejection_maps_to_its_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "addon_register": lambda _req: {
                    "type": "error",
                    "code": "not_authorized",
                    "message": "caller is not the workspace owner",
                }
            }
        )
        rc, _, err = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_NOT_AUTHORIZED
        assert err.strip() == ("error[not_authorized]: caller is not the workspace owner")

    def test_the_issued_credential_is_printed_once(self) -> None:
        client = FakeServerClient(
            {
                "addon_register": lambda _req: {
                    "type": "addon_registered",
                    "identity": IDENTITY,
                    "label": IDENTITY,
                    "added_at": "2026-01-01T00:00:00Z",
                    "manifest": None,
                    "credential": "opaque-token",
                }
            }
        )
        rc, out, _ = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_OK
        assert "credential (shown once, store it now): opaque-token" in out

    def test_a_check_that_did_not_run_is_warned_about(self) -> None:
        # Without this the operator reads the absent report as "this add-on
        # declared no pack dependencies", which is what the null normally means.
        reply = _registered_reply(None)
        reply["pack_dependency_report"] = None
        reply["pack_dependency_report_error"] = "OSError: state store is locked"
        client = FakeServerClient({"addon_register": lambda _req: reply})
        rc, _, err = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_OK
        assert "the pack-dependency check did not run" in err
        assert "state store is locked" in err
        assert f"artalized addon pack-dependencies {IDENTITY}" in err

    def test_a_successful_check_warns_about_nothing(self) -> None:
        reply = _registered_reply(None)
        reply["pack_dependency_report"] = None
        reply["pack_dependency_report_error"] = None
        client = FakeServerClient({"addon_register": lambda _req: reply})
        rc, _, err = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_OK
        assert err == ""

    def test_the_warning_leaves_the_json_profile_a_single_document(self) -> None:
        # The profile is a machine-read artifact, so the warning goes to stderr
        # rather than corrupting the one document stdout carries.
        reply = _registered_reply(None)
        reply["pack_dependency_report_error"] = "OSError: state store is locked"
        client = FakeServerClient({"addon_register": lambda _req: reply})
        rc, out, err = _run(["addon", "register", IDENTITY, "--json"], client)
        assert rc == EXIT_OK
        assert json.loads(out)
        assert "the pack-dependency check did not run" in err

    def test_a_manifest_file_is_sent_with_the_registration(self, tmp_path) -> None:
        manifest = {
            "manifest_version": 1,
            "addon": IDENTITY,
            "name": "Branch Atlas",
            "version": "0.1.0",
            "api_major": 1,
            "capabilities": [{"capability": "read", "scope": "*"}],
        }
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(manifest))
        client = FakeServerClient(
            {
                "addon_register": lambda _req: {
                    "type": "addon_registered",
                    "identity": IDENTITY,
                    "label": IDENTITY,
                    "added_at": "2026-01-01T00:00:00Z",
                    "manifest": manifest,
                    "credential": "opaque-token",
                }
            }
        )
        rc, _, _ = _run(["addon", "register", IDENTITY, "--manifest", str(manifest_path)], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "addon_register",
                "identity": IDENTITY,
                "manifest": manifest,
            }
        ]

    def test_an_unreadable_manifest_file_fails_before_connecting(self, tmp_path) -> None:
        client = FakeServerClient({})
        rc, _, err = _run(
            ["addon", "register", IDENTITY, "--manifest", str(tmp_path / "missing.json")],
            client,
        )
        assert rc == EXIT_INPUT
        assert "error[manifest_unreadable]" in err
        assert client.sent_requests == []

    def test_invalid_manifest_json_fails_before_connecting(self, tmp_path) -> None:
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text("{not json")
        client = FakeServerClient({})
        rc, _, err = _run(["addon", "register", IDENTITY, "--manifest", str(manifest_path)], client)
        assert rc == EXIT_INPUT
        assert "error[manifest_invalid_json]" in err
        assert client.sent_requests == []

    def test_register_without_an_identity_is_rejected_by_the_parser(self, capsys) -> None:
        # The identity is the whole subject of the command: rather than reaching
        # the server with nothing to register, the parser refuses up front and
        # names the missing argument on stderr.
        with pytest.raises(SystemExit) as exit_info:
            build_arg_parser().parse_args(["addon", "register"])
        assert exit_info.value.code != 0
        stderr = capsys.readouterr().err
        assert "identity" in stderr
        assert "addon register" in stderr


class TestRegisterConnectionProfile:
    """``--json`` renders the once-only registration as a pairing artifact."""

    def test_the_profile_is_the_sole_stdout_output(self) -> None:
        client = FakeServerClient({"addon_register": _registered_reply})
        rc, out, err = _run(["addon", "register", IDENTITY, "--json"], client)
        assert rc == EXIT_OK
        assert err == ""
        # Exactly one document, no prose: a consumer parses stdout whole.
        assert out.count("\n") == 1
        assert json.loads(out) == {
            "profile_version": 1,
            "addon": IDENTITY,
            "label": "Branch Atlas",
            "credential": "opaque-token",
            "endpoint": SERVER_URL,
            "public_api_version": "1.0.0-alpha",
            "public_api_major": 1,
        }

    def test_the_endpoint_is_the_configured_server_url(self) -> None:
        client = FakeServerClient({"addon_register": _registered_reply})
        _, out, _ = _run(["addon", "register", IDENTITY, "--json"], client)
        assert json.loads(out)["endpoint"] == SERVER_URL

    def test_the_label_falls_back_to_the_identity(self) -> None:
        def _reply(_req: dict) -> dict:
            return dict(_registered_reply(_req), label="")

        client = FakeServerClient({"addon_register": _reply})
        _, out, _ = _run(["addon", "register", IDENTITY, "--json"], client)
        assert json.loads(out)["label"] == IDENTITY

    def test_the_optional_version_fields_are_omitted_not_nulled(self) -> None:
        # They are additive fields on the reply; a server that predates them
        # yields a profile without them rather than one carrying nulls.
        def _reply(_req: dict) -> dict:
            reply = _registered_reply(_req)
            del reply["public_api_version"]
            del reply["public_api_major"]
            return reply

        client = FakeServerClient({"addon_register": _reply})
        _, out, _ = _run(["addon", "register", IDENTITY, "--json"], client)
        profile = json.loads(out)
        assert "public_api_version" not in profile
        assert "public_api_major" not in profile
        assert profile["credential"] == "opaque-token"

    def test_rotation_emits_a_profile_carrying_the_fresh_credential(self) -> None:
        issued = iter(("first-token", "second-token"))

        def _reply(req: dict) -> dict:
            return dict(_registered_reply(req), credential=next(issued))

        client = FakeServerClient({"addon_register": _reply})
        _, first, _ = _run(["addon", "register", IDENTITY, "--json"], client)
        _, second, _ = _run(["addon", "register", IDENTITY, "--json"], client)
        assert json.loads(first)["credential"] == "first-token"
        assert json.loads(second)["credential"] == "second-token"

    def test_the_human_readable_output_is_unchanged_without_the_flag(self) -> None:
        client = FakeServerClient({"addon_register": _registered_reply})
        rc, out, err = _run(["addon", "register", IDENTITY], client)
        assert rc == EXIT_OK
        assert err == ""
        assert out == (
            f"registered add-on {IDENTITY} (Branch Atlas) with no capabilities; "
            "grant one with `artalized addon grant`\n"
            "credential (shown once, store it now): opaque-token\n"
        )

    def test_a_refused_registration_writes_no_profile(self) -> None:
        for code, exit_code in (
            ("not_authorized", EXIT_NOT_AUTHORIZED),
            ("invalid_identity", EXIT_OTHER_SERVER),
            ("invalid_manifest", EXIT_OTHER_SERVER),
            ("incompatible_api_major", EXIT_OTHER_SERVER),
        ):
            client = FakeServerClient(
                {
                    "addon_register": lambda _req, code=code: {
                        "type": "error",
                        "code": code,
                        "message": "refused",
                    }
                }
            )
            rc, out, err = _run(["addon", "register", IDENTITY, "--json"], client)
            assert rc == exit_code
            assert out == ""
            assert err.strip() == f"error[{code}]: refused"

    def test_a_locally_refused_manifest_writes_no_profile(self, tmp_path) -> None:
        client = FakeServerClient({})
        rc, out, err = _run(
            [
                "addon",
                "register",
                IDENTITY,
                "--json",
                "--manifest",
                str(tmp_path / "missing.json"),
            ],
            client,
        )
        assert rc == EXIT_INPUT
        assert out == ""
        assert "error[manifest_unreadable]" in err


class TestCredentialIsConfinedToTheProfile:
    """No CLI action but ``register`` can put a credential on stdout.

    Even handed a reply that (impossibly) carried one, the other machine-readable
    surfaces render only their own documented fields -- the credential has one
    exit from the CLI and it is the connection profile.
    """

    def test_list_json_carries_no_credential(self) -> None:
        client = FakeServerClient(
            {
                "list_addons": lambda _req: {
                    "type": "addons",
                    "addons": [
                        {
                            "identity": IDENTITY,
                            "label": "Branch Atlas",
                            "added_at": "2026-01-01T00:00:00Z",
                            "withdrawn_at": None,
                            "credential": "must-not-surface",
                        }
                    ],
                }
            }
        )
        rc, out, _ = _run(["addon", "list", "--json"], client)
        assert rc == EXIT_OK
        assert all("credential" not in entry for entry in json.loads(out))

    def test_grants_json_carries_no_credential(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [
                        {
                            "capability": "read",
                            "scope": "*",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                    "credential": "must-not-surface",
                }
            }
        )
        rc, out, _ = _run(["addon", "grants", IDENTITY, "--json"], client)
        assert rc == EXIT_OK
        assert "credential" not in json.loads(out)

    def test_the_credential_revoke_path_prints_no_credential(self) -> None:
        client = FakeServerClient(
            {
                "addon_credential_revoke": lambda _req: {
                    "type": "addon_credential_revoked",
                    "identity": IDENTITY,
                    "revoked": True,
                }
            }
        )
        rc, out, _ = _run(["addon", "credential-revoke", IDENTITY], client)
        assert rc == EXIT_OK
        assert "must-not-surface" not in out
        assert "re-registering issues a fresh credential" in out

    def test_no_action_but_register_accepts_the_json_profile_flag(self) -> None:
        # ``--json`` on the credential-free actions is either absent or means
        # "render this action's own document"; none of them can be asked for a
        # profile.
        parser = build_arg_parser()
        for argv in (
            ["addon", "credential-revoke", IDENTITY, "--json"],
            ["addon", "unregister", IDENTITY, "--json"],
            ["addon", "release", IDENTITY, "--json"],
        ):
            with pytest.raises(SystemExit):
                parser.parse_args(argv)


class TestCredentialRevoke:
    def test_credential_revoke_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "addon_credential_revoke": lambda _req: {
                    "type": "addon_credential_revoked",
                    "identity": IDENTITY,
                    "revoked": True,
                }
            }
        )
        rc, out, _ = _run(["addon", "credential-revoke", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "addon_credential_revoke", "identity": IDENTITY}]
        assert "registration and its grants are intact" in out

    def test_an_unregistered_identity_maps_the_server_error(self) -> None:
        client = FakeServerClient(
            {
                "addon_credential_revoke": lambda _req: {
                    "type": "error",
                    "code": "addon_not_registered",
                    "message": f"{IDENTITY} is not a registered add-on",
                }
            }
        )
        rc, _, err = _run(["addon", "credential-revoke", IDENTITY], client)
        assert rc == EXIT_OTHER_SERVER
        assert "error[addon_not_registered]" in err


class TestUnregister:
    def test_unregister_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "addon_unregister": lambda _req: {
                    "type": "addon_unregistered",
                    "identity": IDENTITY,
                }
            }
        )
        rc, out, _ = _run(["addon", "unregister", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "addon_unregister", "identity": IDENTITY}]
        assert "revoked its grants" in out
        assert "re-registered or released" in out

    def test_an_unknown_identity_maps_to_the_other_server_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "addon_unregister": lambda _req: {
                    "type": "error",
                    "code": "addon_not_registered",
                    "message": "ghost@example.com is not a registered add-on identity",
                }
            }
        )
        rc, _, err = _run(["addon", "unregister", "ghost@example.com"], client)
        assert rc == EXIT_OTHER_SERVER
        assert "addon_not_registered" in err


class TestRelease:
    def test_release_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "addon_release": lambda _req: {
                    "type": "addon_released",
                    "identity": IDENTITY,
                }
            }
        )
        rc, out, _ = _run(["addon", "release", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "addon_release", "identity": IDENTITY}]
        assert "first-party user" in out

    def test_releasing_an_active_addon_maps_to_the_other_server_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "addon_release": lambda _req: {
                    "type": "error",
                    "code": "addon_not_withdrawn",
                    "message": f"{IDENTITY} is still an active add-on",
                }
            }
        )
        rc, _, err = _run(["addon", "release", IDENTITY], client)
        assert rc == EXIT_OTHER_SERVER
        assert "addon_not_withdrawn" in err


class TestList:
    def _client(self) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_addons": lambda _req: {
                    "type": "addons",
                    "addons": [
                        {
                            "identity": IDENTITY,
                            "label": "Branch Atlas",
                            "added_at": "2026-01-01T00:00:00Z",
                            "withdrawn_at": None,
                        },
                        {
                            "identity": "old@addons.example",
                            "label": "Retired",
                            "added_at": "2026-01-01T00:00:00Z",
                            "withdrawn_at": "2026-02-01T00:00:00Z",
                        },
                    ],
                }
            }
        )

    def test_table_output_names_the_identity(self) -> None:
        rc, out, _ = _run(["addon", "list"], self._client())
        assert rc == EXIT_OK
        assert IDENTITY in out
        assert "Branch Atlas" in out

    def test_the_table_distinguishes_a_withdrawn_identity(self) -> None:
        rc, out, _ = _run(["addon", "list"], self._client())
        assert rc == EXIT_OK
        assert "active" in out
        assert "withdrawn" in out

    def test_json_output_is_machine_readable(self) -> None:
        rc, out, _ = _run(["addon", "list", "--json"], self._client())
        assert rc == EXIT_OK
        assert json.loads(out) == [
            {
                "identity": IDENTITY,
                "label": "Branch Atlas",
                "added_at": "2026-01-01T00:00:00Z",
                "withdrawn_at": None,
                "publisher": {"status": "unsigned", "name": None},
            },
            {
                "identity": "old@addons.example",
                "label": "Retired",
                "added_at": "2026-01-01T00:00:00Z",
                "withdrawn_at": "2026-02-01T00:00:00Z",
                "publisher": {"status": "unsigned", "name": None},
            },
        ]

    def test_an_empty_registry_reports_so(self) -> None:
        client = FakeServerClient({"list_addons": lambda _req: {"type": "addons", "addons": []}})
        rc, out, _ = _run(["addon", "list"], client)
        assert rc == EXIT_OK
        assert "no add-on identities registered" in out


class TestGrant:
    def test_grant_emits_the_expected_payload(self) -> None:
        client = FakeServerClient(
            {
                "addon_grant_add": lambda _req: {
                    "type": "addon_grant_added",
                    "identity": IDENTITY,
                    "capability": "read",
                    "scope": "proj-a",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(
            ["addon", "grant", IDENTITY, "--capability", "read", "--scope", "proj-a"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "addon_grant_add",
                "identity": IDENTITY,
                "capability": "read",
                "scope": "proj-a",
            }
        ]
        assert "granted read on proj-a" in out

    def test_scope_defaults_to_every_workspace(self) -> None:
        client = FakeServerClient(
            {
                "addon_grant_add": lambda _req: {
                    "type": "addon_grant_added",
                    "identity": IDENTITY,
                    "capability": "trigger",
                    "scope": "*",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, _, _ = _run(["addon", "grant", IDENTITY, "--capability", "trigger"], client)
        assert rc == EXIT_OK
        assert client.sent_requests[0]["scope"] == "*"

    def test_an_unknown_capability_is_rejected_without_a_round_trip(self) -> None:
        client = FakeServerClient({})
        rc, _, err = _run(["addon", "grant", IDENTITY, "--capability", "admin"], client)
        assert rc == EXIT_INPUT
        assert "invalid_capability_value" in err
        assert client.sent_requests == []

    def test_a_pack_qualifier_is_carried_through_to_the_request_and_output(
        self,
    ) -> None:
        client = FakeServerClient(
            {
                "addon_grant_add": lambda _req: {
                    "type": "addon_grant_added",
                    "identity": IDENTITY,
                    "capability": "trigger",
                    "scope": "proj-a",
                    "pack": "artalized/demo",
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            }
        )
        rc, out, _ = _run(
            [
                "addon",
                "grant",
                IDENTITY,
                "--capability",
                "trigger",
                "--scope",
                "proj-a",
                "--pack",
                "artalized/demo",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "addon_grant_add",
                "identity": IDENTITY,
                "capability": "trigger",
                "scope": "proj-a",
                "pack": "artalized/demo",
            }
        ]
        assert "qualified to pack artalized/demo" in out


class TestRevoke:
    def test_revoking_one_grant_emits_both_selectors(self) -> None:
        client = FakeServerClient(
            {
                "addon_grant_revoke": lambda _req: {
                    "type": "addon_grant_revoked",
                    "identity": IDENTITY,
                    "capability": "read",
                    "scope": "proj-a",
                    "revoked": 1,
                }
            }
        )
        rc, out, _ = _run(
            ["addon", "revoke", IDENTITY, "--capability", "read", "--scope", "proj-a"],
            client,
        )
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {
                "type": "addon_grant_revoke",
                "identity": IDENTITY,
                "capability": "read",
                "scope": "proj-a",
            }
        ]
        assert "revoked read on proj-a" in out

    def test_the_kill_switch_omits_both_selectors(self) -> None:
        client = FakeServerClient(
            {
                "addon_grant_revoke": lambda _req: {
                    "type": "addon_grant_revoked",
                    "identity": IDENTITY,
                    "capability": None,
                    "scope": None,
                    "revoked": 3,
                }
            }
        )
        rc, out, _ = _run(["addon", "revoke", IDENTITY], client)
        assert rc == EXIT_OK
        # Absence of the fields is what selects the revoke-everything branch.
        assert client.sent_requests == [{"type": "addon_grant_revoke", "identity": IDENTITY}]
        assert "revoked all 3 grant(s)" in out
        assert "can do nothing" in out


class TestGrants:
    def _client(self) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [
                        {
                            "capability": "read",
                            "scope": "proj-a",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                }
            }
        )

    def test_grants_emits_the_expected_payload(self) -> None:
        client = self._client()
        rc, out, _ = _run(["addon", "grants", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [{"type": "list_addon_grants", "identity": IDENTITY}]
        assert "read" in out and "proj-a" in out

    def test_json_output_is_machine_readable(self) -> None:
        _, out, _ = _run(["addon", "grants", IDENTITY, "--json"], self._client())
        assert json.loads(out) == {
            "grants": [
                {
                    "capability": "read",
                    "scope": "proj-a",
                    "pack": None,
                    "granted_at": "2026-01-01T00:00:00Z",
                }
            ],
            "declared": None,
            "declared_not_granted": [],
            "granted_not_declared": [],
        }

    def test_a_pack_qualified_grant_is_echoed_in_the_table_and_json(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [
                        {
                            "capability": "trigger",
                            "scope": "proj-a",
                            "pack": "artalized/demo",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                }
            }
        )
        rc, out, _ = _run(["addon", "grants", IDENTITY], client)
        assert rc == EXIT_OK
        assert "artalized/demo" in out

        _, json_out, _ = _run(["addon", "grants", IDENTITY, "--json"], client)
        assert json.loads(json_out)["grants"] == [
            {
                "capability": "trigger",
                "scope": "proj-a",
                "pack": "artalized/demo",
                "granted_at": "2026-01-01T00:00:00Z",
            }
        ]

    def test_declared_versus_granted_diff_is_rendered(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [
                        {
                            "capability": "read",
                            "scope": "proj-a",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                    "declared": [
                        {"capability": "read", "scope": "proj-a"},
                        {"capability": "trigger", "scope": "*"},
                    ],
                    "declared_not_granted": [{"capability": "trigger", "scope": "*"}],
                    "granted_not_declared": [],
                }
            }
        )
        rc, out, _ = _run(["addon", "grants", IDENTITY], client)
        assert rc == EXIT_OK
        assert "declared but not granted: trigger on *" in out

    def test_matching_declaration_is_reported(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [
                        {
                            "capability": "read",
                            "scope": "proj-a",
                            "granted_at": "2026-01-01T00:00:00Z",
                        }
                    ],
                    "declared": [{"capability": "read", "scope": "proj-a"}],
                    "declared_not_granted": [],
                    "granted_not_declared": [],
                }
            }
        )
        rc, out, _ = _run(["addon", "grants", IDENTITY], client)
        assert rc == EXIT_OK
        assert "grants match the declared manifest exactly" in out

    def test_an_addon_with_no_grants_reports_so(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [],
                }
            }
        )
        rc, out, _ = _run(["addon", "grants", IDENTITY], client)
        assert rc == EXIT_OK
        assert "holds no capability grants" in out


class TestPackDependencies:
    """The on-demand prerequisite check, rendered for an operator."""

    def _report(self) -> dict:
        return {
            "scopes": ["*"],
            "workspaces": [
                {
                    "project_id": "proj-a",
                    "project_name": "demo",
                    "workspace_path": "/srv/demo",
                }
            ],
            "unresolved_scopes": [],
            "dependencies": [
                {
                    "capability": "branch-graph",
                    "kind": "query",
                    "workspaces": [{"project_id": "proj-a", "served_by": "reference"}],
                },
                {
                    "capability": "release-notes",
                    "workspaces": [{"project_id": "proj-a", "served_by": None}],
                },
            ],
        }

    def _client(self, report) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_addon_pack_dependencies": lambda _req: {
                    "type": "addon_pack_dependencies",
                    "identity": IDENTITY,
                    "pack_dependency_report": report,
                }
            }
        )

    def test_it_emits_the_expected_payload(self) -> None:
        client = self._client(self._report())
        rc, _, _ = _run(["addon", "pack-dependencies", IDENTITY], client)
        assert rc == EXIT_OK
        assert client.sent_requests == [
            {"type": "list_addon_pack_dependencies", "identity": IDENTITY}
        ]

    def test_served_and_unserved_outcomes_are_both_named(self) -> None:
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(self._report()))
        assert "branch-graph (query)" in out
        assert "demo (proj-a): served by pack reference" in out
        assert "release-notes" in out
        assert "no installed pack serves it" in out

    def test_a_zero_workspace_report_says_so_rather_than_printing_nothing(self) -> None:
        report = {
            "scopes": [],
            "workspaces": [],
            "unresolved_scopes": [],
            "dependencies": [{"capability": "branch-graph", "workspaces": []}],
        }
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(report))
        assert "no workspace evaluated" in out
        assert "holds no grant naming one" in out

    def test_zero_workspaces_from_a_retired_project_names_the_real_cause(self) -> None:
        # Grants exist, so "holds no grant naming one" would be a false reason
        # sending the operator to add a grant they already hold.
        report = {
            "scopes": ["p-retired"],
            "workspaces": [],
            "unresolved_scopes": ["p-retired"],
            "dependencies": [{"capability": "branch-graph", "workspaces": []}],
        }
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(report))
        assert "its scopes name no registered project" in out
        assert "holds no grant naming one" not in out
        assert "scopes naming no registered project: p-retired" in out

    def test_an_empty_dependency_array_still_reports_unresolved_scopes(self) -> None:
        report = {
            "scopes": ["p-retired"],
            "workspaces": [],
            "unresolved_scopes": ["p-retired"],
            "dependencies": [],
        }
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(report))
        assert "declares no pack dependencies" in out
        assert "scopes naming no registered project: p-retired" in out

    def test_an_unresolved_scope_is_surfaced(self) -> None:
        report = dict(self._report(), unresolved_scopes=["p-retired"])
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(report))
        assert "scopes naming no registered project: p-retired" in out

    def test_an_addon_declaring_nothing_is_stated_plainly(self) -> None:
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY], self._client(None))
        assert "declares no pack dependencies" in out

    def test_json_output_is_machine_readable(self) -> None:
        report = self._report()
        _, out, _ = _run(["addon", "pack-dependencies", IDENTITY, "--json"], self._client(report))
        assert json.loads(out) == {"pack_dependency_report": report}

    def test_a_server_rejection_maps_to_its_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "list_addon_pack_dependencies": lambda _req: {
                    "type": "error",
                    "code": "addon_not_registered",
                    "message": "not registered",
                }
            }
        )
        rc, out, err = _run(["addon", "pack-dependencies", IDENTITY], client)
        assert rc == EXIT_OTHER_SERVER
        assert out == ""
        assert "addon_not_registered" in err

    def test_a_check_that_could_not_run_is_not_rendered_as_no_dependencies(
        self,
    ) -> None:
        # The server answers this verb with an error rather than a null report,
        # so "declares no pack dependencies" is never printed for a check that
        # never ran.
        client = FakeServerClient(
            {
                "list_addon_pack_dependencies": lambda _req: {
                    "type": "error",
                    "code": "pack_dependency_report_failed",
                    "message": "the pack-dependency check could not be completed",
                }
            }
        )
        rc, out, err = _run(["addon", "pack-dependencies", IDENTITY], client)
        assert rc == EXIT_OTHER_SERVER
        assert out == ""
        assert "pack_dependency_report_failed" in err
        assert "declares no pack dependencies" not in err


class TestInstallHappyPath:
    """AC-001 / AC-004: one operation registers, confirms, grants, and writes."""

    def test_registers_confirms_grants_and_writes_profile(self, tmp_path) -> None:
        manifest_path = _write_manifest(
            tmp_path,
            capabilities=[
                {"capability": "read", "scope": "*"},
                {"capability": "trigger", "scope": "proj-a", "pack": "artalized/branch-atlas"},
            ],
        )
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
                "addon_grant_add": lambda _req: {"type": "addon_grant_added"},
            }
        )
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert err == ""
        assert client.sent_requests == [
            {"type": "list_addons"},
            {
                "type": "addon_register",
                "identity": IDENTITY,
                "manifest": {
                    "manifest_version": 1,
                    "addon": IDENTITY,
                    "name": "Branch Atlas",
                    "version": "0.1.0",
                    "api_major": 1,
                    "capabilities": [
                        {"capability": "read", "scope": "*"},
                        {
                            "capability": "trigger",
                            "scope": "proj-a",
                            "pack": "artalized/branch-atlas",
                        },
                    ],
                },
            },
            {
                "type": "addon_grant_add",
                "identity": IDENTITY,
                "capability": "read",
                "scope": "*",
            },
            {
                "type": "addon_grant_add",
                "identity": IDENTITY,
                "capability": "trigger",
                "scope": "proj-a",
                "pack": "artalized/branch-atlas",
            },
        ]
        assert f"wrote connection profile to {output_path}" in out

    def test_confirmation_prints_the_declared_capabilities(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
                "addon_grant_add": lambda _req: {"type": "addon_grant_added"},
            }
        )
        rc, out, _ = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert f"Branch Atlas ({IDENTITY}) requests:" in out
        assert "read on *" in out

    def test_written_file_round_trips_through_json_load(self, tmp_path) -> None:
        # AC-004: the credential requires no manual transcription -- the same
        # ``json.load`` a consumer would use parses it directly.
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
                "addon_grant_add": lambda _req: {"type": "addon_grant_added"},
            }
        )
        _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        with open(output_path, encoding="utf-8") as handle:
            profile = json.load(handle)
        assert profile == {
            "profile_version": 1,
            "addon": IDENTITY,
            "label": "Branch Atlas",
            "credential": "opaque-token",
            "endpoint": SERVER_URL,
            "public_api_version": "1.0.0-alpha",
            "public_api_major": 1,
        }

    def test_empty_capabilities_manifest_skips_the_prompt_and_grant_calls(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
            }
        )
        # No confirm_reader injected and no --yes: if a prompt were issued this
        # would refuse (no TTY under pytest); succeeding proves no prompt fired.
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
            ],
            client,
        )
        assert rc == EXIT_OK
        assert err == ""
        assert "declares no capabilities to grant" in out
        assert client.sent_requests == [
            {"type": "list_addons"},
            {
                "type": "addon_register",
                "identity": IDENTITY,
                "manifest": _manifest_dict([]),
            },
        ]

    def test_a_mid_loop_grant_failure_surfaces_the_credential_for_recovery(self, tmp_path) -> None:
        manifest_path = _write_manifest(
            tmp_path,
            capabilities=[
                {"capability": "read", "scope": "*"},
                {"capability": "trigger", "scope": "*"},
            ],
        )
        output_path = tmp_path / "profile.json"
        grant_calls: list[dict] = []

        def _grant(req: dict) -> dict:
            grant_calls.append(req)
            if req["capability"] == "trigger":
                return {"type": "error", "code": "internal_error", "message": "boom"}
            return {"type": "addon_grant_added"}

        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
                "addon_grant_add": _grant,
            }
        )
        rc, _out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_OTHER_SERVER
        assert not output_path.exists()
        assert "error[internal_error]: boom" in err
        assert "opaque-token" in err  # credential surfaced so it is not lost
        assert len(grant_calls) == 2  # the loop attempted both, failing on the 2nd

    def test_a_profile_write_failure_surfaces_the_credential_for_recovery(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        unwritable_output = tmp_path / "no-such-dir" / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": _no_existing_pairing,
                "addon_register": _registered_reply,
            }
        )
        rc, _out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(unwritable_output),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_RUNTIME
        assert "error[profile_write_failed]" in err
        assert "opaque-token" in err


class TestInstallEndpoint:
    """AC-002: loopback by default, operator-supplied external endpoint otherwise."""

    def test_default_endpoint_is_the_configured_loopback_url(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {"list_addons": _no_existing_pairing, "addon_register": _registered_reply}
        )
        _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert json.loads(output_path.read_text())["endpoint"] == SERVER_URL

    def test_explicit_endpoint_flag_overrides_the_default(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {"list_addons": _no_existing_pairing, "addon_register": _registered_reply}
        )
        _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--endpoint",
                "wss://artalized.example:8443",
                "--yes",
            ],
            client,
        )
        assert json.loads(output_path.read_text())["endpoint"] == "wss://artalized.example:8443"

    def test_interactive_blank_answer_keeps_the_loopback_default(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {"list_addons": _no_existing_pairing, "addon_register": _registered_reply}
        )
        _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
            ],
            client,
            confirm_reader=lambda: "y\n",
            endpoint_reader=lambda: "\n",
        )
        assert json.loads(output_path.read_text())["endpoint"] == SERVER_URL

    def test_interactive_non_blank_answer_is_used(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {"list_addons": _no_existing_pairing, "addon_register": _registered_reply}
        )
        _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
            ],
            client,
            confirm_reader=lambda: "y\n",
            endpoint_reader=lambda: "wss://remote.example:9001\n",
        )
        assert json.loads(output_path.read_text())["endpoint"] == "wss://remote.example:9001"


class TestInstallDecline:
    """AC-003: declining leaves no grant recorded and no profile written."""

    def test_decline_sends_no_register_or_grant_requests(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient({"list_addons": _no_existing_pairing})
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
            ],
            client,
            confirm_reader=lambda: "n\n",
        )
        assert rc == EXIT_RUNTIME
        assert client.sent_requests == [{"type": "list_addons"}]
        assert not output_path.exists()
        assert "declined; nothing was changed" in out
        assert err == ""

    def test_non_interactive_without_yes_and_no_reader_refuses(self, tmp_path, monkeypatch) -> None:
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient({"list_addons": _no_existing_pairing})
        monkeypatch.setattr("sys.stdin.isatty", lambda: False)
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
            ],
            client,
        )
        assert rc == EXIT_RUNTIME
        assert not output_path.exists()
        assert "error[confirmation_required]: pass --yes" in err
        assert "declined; nothing was changed" in out
        assert client.sent_requests == [{"type": "list_addons"}]


class TestInstallExistingPairing:
    """AC-005: re-running for an already-paired add-on reports it, safely."""

    def test_an_active_identity_blocks_re_registration(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": lambda _req: {
                    "type": "addons",
                    "addons": [
                        {
                            "identity": IDENTITY,
                            "label": "Branch Atlas",
                            "added_at": "2026-01-01T00:00:00Z",
                            "withdrawn_at": None,
                        }
                    ],
                },
                "list_addon_grants": lambda _req: {
                    "type": "addon_grants",
                    "identity": IDENTITY,
                    "grants": [{"capability": "read", "scope": "*", "granted_at": "x"}],
                },
            }
        )
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert err == ""
        assert not output_path.exists()
        assert "already registered and active" in out
        assert "read" in out
        assert client.sent_requests == [
            {"type": "list_addons"},
            {"type": "list_addon_grants", "identity": IDENTITY},
        ]

    def test_a_withdrawn_identity_is_not_treated_as_paired(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path, capabilities=[])
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": lambda _req: {
                    "type": "addons",
                    "addons": [
                        {
                            "identity": IDENTITY,
                            "label": "Branch Atlas",
                            "added_at": "2026-01-01T00:00:00Z",
                            "withdrawn_at": "2026-01-02T00:00:00Z",
                        }
                    ],
                },
                "addon_register": _registered_reply,
            }
        )
        rc, _out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_OK
        assert err == ""
        assert output_path.exists()
        assert client.sent_requests == [
            {"type": "list_addons"},
            {
                "type": "addon_register",
                "identity": IDENTITY,
                "manifest": _manifest_dict([]),
            },
        ]

    def test_existing_pairing_check_error_short_circuits_before_register(self, tmp_path) -> None:
        manifest_path = _write_manifest(tmp_path)
        output_path = tmp_path / "profile.json"
        client = FakeServerClient(
            {
                "list_addons": lambda _req: {
                    "type": "error",
                    "code": "not_authorized",
                    "message": "caller is not the workspace owner",
                }
            }
        )
        rc, out, err = _run(
            [
                "addon",
                "install",
                IDENTITY,
                "--manifest",
                manifest_path,
                "--output",
                str(output_path),
                "--yes",
            ],
            client,
        )
        assert rc == EXIT_NOT_AUTHORIZED
        assert out == ""
        assert "error[not_authorized]" in err
        assert not output_path.exists()
        assert client.sent_requests == [{"type": "list_addons"}]


class TestInstallHelpSurface:
    def test_install_action_is_listed_under_addon_help(self, capsys) -> None:
        parser = build_arg_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["addon", "--help"])
        captured = capsys.readouterr()
        assert "install" in captured.out


class TestConnectionFailure:
    def test_an_unanswered_request_is_reported(self) -> None:
        client = RequestFailingClient({}, failing_type="addon_release", error=TimeoutError())
        rc, out, err = _run(["addon", "release", IDENTITY], client)
        assert (rc, out) == (EXIT_OTHER_SERVER, "")
        assert "error[server_timeout]:" in err

    def test_an_unreachable_server_maps_to_the_runtime_exit_code(self) -> None:
        # A real client against a closed port exercises the connect() failure
        # path; the request layer is never reached because connect transitions
        # to ERROR.
        from artalized_cli.client import ServerClient

        args = build_arg_parser().parse_args(["addon", "list"])
        stdout = io.StringIO()
        stderr = io.StringIO()
        rc = addon_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65534"),
            client_factory=lambda _config: ServerClient(url="ws://127.0.0.1:65534"),
            stdout=stdout,
            stderr=stderr,
        )
        assert rc == EXIT_RUNTIME
        assert stdout.getvalue() == ""
        assert "error[connection_failed]:" in stderr.getvalue()
