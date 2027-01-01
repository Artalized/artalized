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

"""Coverage for the dev credential path that makes multi-identity surfaces reachable.

Governed add-on access needs an owner identity and an add-on identity present at
the same time. With Google ID tokens as the only client credential the whole
surface is exercisable only by an operator holding two production accounts,
which no developer machine, CI job or sign-off demo can stand up.
These tests pin the fixture-backed verifier and, above all, the guards that keep
it from becoming a way to weaken a real deployment.
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest
import websockets

from artalized_server.__main__ import _resolve_dev_verifier_or_exit
from artalized_server.api import WebSocketAPI
from artalized_server.auth import (
    DevIdentityFixtureError,
    DevIdentityVerifier,
    SessionStore,
    TokenVerificationError,
    load_dev_identities,
)
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

_SERVER_DIR = Path(__file__).resolve().parent.parent
_DEMO_FIXTURE = _SERVER_DIR.parent / "demo" / "addon-identities.json"

# The tokens and the add-on identity the shipped demo fixture declares. The demo
# command line in doc/demo.md passes exactly these.
_OWNER_TOKEN = "demo-owner-token"
_ADDON_TOKEN = "demo-addon-token"
_ADDON_EMAIL = "atlas@addons.example"


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    return await websockets.connect(f"ws://127.0.0.1:{port}")


async def _authenticate(ws, id_token: str) -> dict:
    return await _send_recv(ws, {"type": "auth", "id_token": id_token})


async def _connect_and_declare(api: WebSocketAPI, id_token: str, *, declare: bool = True):
    """Connect and authenticate, optionally announcing `client_kind: addon`."""
    ws = await _connect(api)
    message = {"type": "auth", "id_token": id_token}
    if declare:
        message["client_kind"] = "addon"
    return ws, await _send_recv(ws, message)


_VALID_FIXTURE = {
    "identities": [
        {"token": "owner-token", "sub": "owner-sub", "email": "owner@example.test"},
        {"token": "addon-token", "sub": "addon-sub", "email": "atlas@addons.example"},
    ]
}


def _write_fixture(tmp_path: Path, payload: object, name: str = "identities.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


class TestFixtureLoading:
    def test_two_identities_load_and_verify_distinctly(self, tmp_path):
        verifier = load_dev_identities(_write_fixture(tmp_path, _VALID_FIXTURE))
        owner = verifier.verify("owner-token")
        addon = verifier.verify("addon-token")
        assert owner.email == "owner@example.test"
        assert addon.email == "atlas@addons.example"
        assert owner.user_sub != addon.user_sub
        assert len(verifier) == 2

    def test_unknown_token_is_refused_like_any_other_bad_credential(self, tmp_path):
        verifier = load_dev_identities(_write_fixture(tmp_path, _VALID_FIXTURE))
        with pytest.raises(TokenVerificationError):
            verifier.verify("not-in-the-fixture")

    def test_emails_are_reported_for_the_startup_banner(self, tmp_path):
        verifier = load_dev_identities(_write_fixture(tmp_path, _VALID_FIXTURE))
        assert verifier.emails == ("owner@example.test", "atlas@addons.example")

    def test_missing_file_is_refused(self, tmp_path):
        with pytest.raises(DevIdentityFixtureError):
            load_dev_identities(tmp_path / "absent.json")

    def test_invalid_json_is_refused(self, tmp_path):
        path = tmp_path / "broken.json"
        path.write_text("{not json", encoding="utf-8")
        with pytest.raises(DevIdentityFixtureError, match="invalid JSON"):
            load_dev_identities(path)

    @pytest.mark.parametrize(
        ("payload", "match"),
        [
            ([], "top level must be a JSON object"),
            ({}, "non-empty list"),
            ({"identities": []}, "non-empty list"),
            ({"identities": ["nope"]}, "must be an object"),
            (
                {
                    "identities": [
                        {"sub": "s", "email": "e@x"},
                        {"token": "t2", "sub": "s2", "email": "e2@x"},
                    ]
                },
                "non-empty string 'token'",
            ),
            (
                {
                    "identities": [
                        {"token": "t", "email": "e@x"},
                        {"token": "t2", "sub": "s2", "email": "e2@x"},
                    ]
                },
                "non-empty string 'sub'",
            ),
            (
                {
                    "identities": [
                        {"token": "t", "sub": "s"},
                        {"token": "t2", "sub": "s2", "email": "e2@x"},
                    ]
                },
                "non-empty string 'email'",
            ),
            (
                {
                    "identities": [
                        {"token": "same", "sub": "a", "email": "a@x"},
                        {"token": "same", "sub": "b", "email": "b@x"},
                    ]
                },
                "duplicate token",
            ),
            (
                {
                    "identities": [
                        {"token": "a", "sub": "a", "email": "same@x"},
                        {"token": "b", "sub": "b", "email": "same@x"},
                    ]
                },
                "duplicate email",
            ),
        ],
    )
    def test_malformed_fixtures_are_refused_naming_the_problem(self, tmp_path, payload, match):
        with pytest.raises(DevIdentityFixtureError, match=match):
            load_dev_identities(_write_fixture(tmp_path, payload))

    def test_single_identity_fixture_is_refused(self, tmp_path):
        """A one-identity fixture cannot exhibit an owner governing an add-on.

        Refused at load rather than at the moment the demo fails, so the
        capability the flag exists to provide is structural.
        """
        payload = {"identities": [{"token": "t", "sub": "s", "email": "solo@example.test"}]}
        with pytest.raises(DevIdentityFixtureError, match="at least 2 distinct identities"):
            load_dev_identities(_write_fixture(tmp_path, payload))


class TestShippedDemoFixture:
    def test_the_demo_fixture_loads_and_carries_the_documented_addon_identity(self):
        """The fixture the demo documents must actually work as documented."""
        verifier = load_dev_identities(_DEMO_FIXTURE)
        assert len(verifier) == 2
        assert verifier.verify("demo-owner-token").email == "owner@artalized.demo"
        assert verifier.verify("demo-addon-token").email == "atlas@addons.example"


class TestStartupGuards:
    def test_absent_flag_selects_no_dev_verifier(self):
        assert _resolve_dev_verifier_or_exit(None, False, "127.0.0.1", False) is None

    def test_fixture_on_loopback_with_auth_on_is_accepted(self, tmp_path):
        verifier = _resolve_dev_verifier_or_exit(
            _write_fixture(tmp_path, _VALID_FIXTURE), False, "127.0.0.1", False
        )
        assert isinstance(verifier, DevIdentityVerifier)

    def test_combining_with_no_auth_is_refused(self, tmp_path):
        """No-auth would reinstate the configuration the flag exists to escape.

        A no-auth server binds one shared anonymous session with no email claim,
        so no connection on it can be classified as an add-on. Allowing the two
        together would let an operator believe the gates are being exercised
        while nothing identity-derived engages at all.
        """
        with pytest.raises(SystemExit, match="cannot be combined with --no-auth"):
            _resolve_dev_verifier_or_exit(
                _write_fixture(tmp_path, _VALID_FIXTURE), True, "127.0.0.1", False
            )

    def test_non_loopback_bind_is_refused(self, tmp_path):
        with pytest.raises(SystemExit, match="non-loopback host"):
            _resolve_dev_verifier_or_exit(
                _write_fixture(tmp_path, _VALID_FIXTURE), False, "0.0.0.0", False
            )

    def test_a_server_that_is_reachable_from_outside_is_refused(self, tmp_path):
        with pytest.raises(SystemExit, match="cannot be combined with --remote-access"):
            _resolve_dev_verifier_or_exit(
                _write_fixture(tmp_path, _VALID_FIXTURE), False, "127.0.0.1", True
            )

    def test_malformed_fixture_aborts_startup(self, tmp_path):
        path = tmp_path / "broken.json"
        path.write_text("{not json", encoding="utf-8")
        with pytest.raises(SystemExit, match="invalid JSON"):
            _resolve_dev_verifier_or_exit(path, False, "127.0.0.1", False)


class TestTheDemoLifecycleRunsOnFixtureIdentitiesAlone:
    """Drive the demo's own sequence over real sockets on the dev credential path.

    This is the coverage that matters: not that the enforcement functions
    work when handed an add-on identity, but that an environment which can be
    stood up on demand -- no production accounts anywhere -- can present two
    distinct verified identities and watch every gate engage. Everything below
    goes through the public verbs an operator would use.
    """

    @pytest.fixture
    async def api(self, tmp_path):
        store = SQLiteStateStore(db_path=tmp_path / "state.db")
        store.open()
        session_store = SessionStore(tmp_path / "sessions.db")
        session_store.open()
        registry = PipelineRegistry(store)
        api = WebSocketAPI(
            registry,
            store,
            PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None),
            ProjectRegistry(store),
            _NoopDeployer(),
            RunMonitorStore(db_path=tmp_path / "state.db"),
            artalized_root=tmp_path,
            verifier=load_dev_identities(_DEMO_FIXTURE),
            session_store=session_store,
        )
        workspace = tmp_path / "demo-workspace"
        workspace.mkdir()
        ProjectRegistry(store).register("Demo", str(workspace))
        await api.start(host="127.0.0.1", port=0)
        yield api
        await api.stop()

    async def test_server_info_declares_the_dev_credential_path(self, api):
        async with await _connect(api) as ws:
            await _authenticate(ws, _OWNER_TOKEN)
            info = await _send_recv(ws, {"type": "server.info"})
        assert info["dev_identities"] is True
        assert info["no_auth"] is False

    async def test_the_full_lifecycle_engages_every_gate(self, api):
        owner = await _connect(api)
        try:
            owner_reply = await _authenticate(owner, _OWNER_TOKEN)
            assert owner_reply["principal"] == "user"

            # 1. Unregistered: refused at connect.
            addon, reply = await _connect_and_declare(api, _ADDON_TOKEN)
            assert reply["code"] == "addon_not_allowlisted"
            await addon.close()

            # 2. Admitted: connects, and the server says what it classified it as.
            registered = await _send_recv(
                owner,
                {"type": "addon_register", "identity": _ADDON_EMAIL, "label": "Demo"},
            )
            assert registered["type"] == "addon_registered"
            addon, reply = await _connect_and_declare(api, _ADDON_TOKEN)
            assert reply["principal"] == "addon"

            # 3. Deny-by-default: admission alone grants nothing.
            denied = await _send_recv(addon, {"type": "list_projects"})
            assert denied["code"] == "not_authorized"
            assert denied["reason"] == "capability_not_granted"

            # 4. A grant admits its own scope and nothing else.
            project_id = api._store.list_projects()[0].id
            await _send_recv(
                owner,
                {
                    "type": "addon_grant_add",
                    "identity": _ADDON_EMAIL,
                    "capability": "read",
                    "scope": project_id,
                },
            )
            allowed = await _send_recv(addon, {"type": "list_pipelines", "project_id": project_id})
            assert allowed["type"] == "pipelines_list"
            out_of_scope = await _send_recv(
                addon, {"type": "list_pipelines", "project_id": "another-project"}
            )
            assert out_of_scope["reason"] == "capability_not_granted"

            # 5. Kill switch: same open socket, same token, next request denied.
            await _send_recv(owner, {"type": "addon_grant_revoke", "identity": _ADDON_EMAIL})
            after_revoke = await _send_recv(
                addon, {"type": "list_pipelines", "project_id": project_id}
            )
            assert after_revoke["reason"] == "capability_not_granted"

            # 6. Platform governance stays ungrantable.
            for capability in ("read", "trigger", "write"):
                await _send_recv(
                    owner,
                    {
                        "type": "addon_grant_add",
                        "identity": _ADDON_EMAIL,
                        "capability": capability,
                        "scope": "*",
                    },
                )
            governance = await _send_recv(addon, {"type": "audit_list"})
            assert governance["reason"] == "owner_only_verb"

            # 7. Every decision above is attributable in the audit trail.
            trail = await _send_recv(owner, {"type": "audit_list"})
            addon_events = [
                event
                for event in trail["entries"]
                if str(event.get("event_type", "")).startswith("addon.")
            ]
            assert addon_events
            assert all(event["caller_identity"] == _ADDON_EMAIL for event in addon_events)

            # 8. Withdrawal terminates the live session rather than releasing it.
            await _send_recv(owner, {"type": "addon_unregister", "identity": _ADDON_EMAIL})
            with pytest.raises(websockets.ConnectionClosed):
                await _send_recv(addon, {"type": "server.info"})
            await addon.close()

            # 9. The withdrawn identity cannot walk back in as a first-party user.
            back, reply = await _connect_and_declare(api, _ADDON_TOKEN, declare=False)
            assert reply["code"] == "addon_withdrawn"
            await back.close()
        finally:
            await owner.close()


class TestStartupGuardsOverTheRealCli:
    """The guards run before any socket bind, so these never start a server."""

    def _run_server(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "artalized_server", *args],
            cwd=_SERVER_DIR,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )

    def test_cli_refuses_dev_identities_with_no_auth(self, tmp_path):
        result = self._run_server(
            "--dev-identities",
            str(_DEMO_FIXTURE),
            "--no-auth",
            "--config-dir",
            str(tmp_path / "none"),
        )
        assert result.returncode != 0
        assert "cannot be combined with --no-auth" in result.stderr

    def test_cli_refuses_dev_identities_on_a_routable_bind(self, tmp_path):
        result = self._run_server(
            "--dev-identities",
            str(_DEMO_FIXTURE),
            "--host",
            "0.0.0.0",
            "--config-dir",
            str(tmp_path / "none"),
        )
        assert result.returncode != 0
        assert "non-loopback host" in result.stderr

    def test_cli_refuses_a_missing_fixture(self, tmp_path):
        result = self._run_server(
            "--dev-identities",
            str(tmp_path / "absent.json"),
            "--config-dir",
            str(tmp_path / "none"),
        )
        assert result.returncode != 0
        assert "absent.json" in result.stderr
