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

"""The registration-issued add-on credential and the stored manifest.

Registration issues a non-interactive, scope-free credential; the manifest an
add-on submits is stored as a request and grants nothing. These tests drive the
whole surface over a real WebSocket connection: issue, authenticate, deny
without grants, allow with a grant, revoke independently of registration, and
read the declared-versus-granted view.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.manifest import MANIFEST_VERSION
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_MAJOR, PUBLIC_API_VERSION
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON = "branch-atlas"


def _manifest(**overrides) -> dict:
    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "addon": ADDON,
        "name": "Branch Atlas",
        "version": "0.1.0",
        "api_major": PUBLIC_API_MAJOR,
        "capabilities": [
            {"capability": "read", "scope": "*"},
            {"capability": "trigger", "scope": "*"},
        ],
    }
    manifest.update(overrides)
    return manifest


def _credential_fields(payload) -> list[str]:
    """Collect every ``credential`` field value anywhere in a reply.

    Keyed on the field name rather than a substring search: several add-on
    replies legitimately name the credential in their *message type*
    (``addon_credential_revoked``) without carrying one.
    """
    if isinstance(payload, dict):
        found: list[str] = []
        for key, value in payload.items():
            if key == "credential":
                found.append(value)
            found.extend(_credential_fields(value))
        return found
    if isinstance(payload, list):
        return [item for value in payload for item in _credential_fields(value)]
    return []


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
            return VerifiedIdentity(user_sub="user-sub", email="user@example.com")
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


async def _build_api(tmp_path: Path, no_auth: bool = False) -> WebSocketAPI:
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
        verifier=_FakeVerifier(),
        session_store=session_store,
        no_auth=no_auth,
    )
    await api.start(host="127.0.0.1", port=0)
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI):
    return await websockets.connect(f"ws://127.0.0.1:{_port(api)}")


async def _connect_owner(api: WebSocketAPI):
    ws = await _connect(api)
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok"
    return ws


async def _register(api: WebSocketAPI, manifest: dict | None = None) -> dict:
    async with await _connect_owner(api) as ws:
        message = {"type": "addon_register", "identity": ADDON, "label": "Branch Atlas"}
        if manifest is not None:
            message["manifest"] = manifest
        return await _send_recv(ws, message)


async def _connect_with_credential(api: WebSocketAPI, credential: str):
    ws = await _connect(api)
    response = await _send_recv(ws, {"type": "auth", "addon_token": credential})
    return ws, response


@pytest.fixture
async def api(tmp_path):
    api = await _build_api(tmp_path)
    yield api
    await api.stop()


class TestCredentialIssuance:
    async def test_registration_issues_a_credential(self, api):
        registered = await _register(api)
        assert registered["type"] == "addon_registered"
        assert isinstance(registered["credential"], str)
        assert registered["credential"]

    async def test_the_reply_advertises_the_public_api_version_and_major(self, api):
        # The credential and the contract version of the server that issued it
        # travel together, so a pairing artifact built from this one reply can
        # never mix a credential from one deployment with a version from another.
        registered = await _register(api)
        assert registered["public_api_version"] == PUBLIC_API_VERSION
        assert registered["public_api_major"] == PUBLIC_API_MAJOR

    async def test_only_a_digest_is_stored(self, api):
        registered = await _register(api)
        credential = registered["credential"]
        row = (
            api._store._require_open()
            .execute("SELECT token_hash FROM addon_credentials WHERE identity = ?", (ADDON,))
            .fetchone()
        )
        assert row is not None
        assert row["token_hash"] != credential

    async def test_re_registration_rotates_the_credential(self, api):
        first = (await _register(api))["credential"]
        second = (await _register(api))["credential"]
        assert first != second
        ws, response = await _connect_with_credential(api, first)
        await ws.close()
        assert response["type"] == "auth_error"
        assert response["code"] == "invalid_addon_credential"
        ws, response = await _connect_with_credential(api, second)
        await ws.close()
        assert response["type"] == "auth_ok"


class TestCredentialIsConfinedToRegistration:
    """Registration is the only reply a credential can ever leave the server on.

    The server keeps a digest, so no verb *can* reproduce a credential after the
    fact; these tests pin that the add-on surface never grew a second path that
    echoes one back.
    """

    async def test_no_other_addon_verb_replies_with_a_credential(self, api):
        await _register(api, _manifest())
        async with await _connect_owner(api) as ws:
            replies = [
                await _send_recv(ws, {"type": "list_addons"}),
                await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON}),
                await _send_recv(
                    ws,
                    {
                        "type": "addon_grant_add",
                        "identity": ADDON,
                        "capability": Capability.READ.value,
                        "scope": GLOBAL_SCOPE,
                    },
                ),
                await _send_recv(ws, {"type": "addon_grant_revoke", "identity": ADDON}),
                await _send_recv(ws, {"type": "addon_credential_revoke", "identity": ADDON}),
                await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON}),
                await _send_recv(ws, {"type": "addon_release", "identity": ADDON}),
            ]
        for reply in replies:
            assert reply["type"] != "error", reply
            assert not _credential_fields(reply), reply

    async def test_the_listed_addon_carries_no_credential_field(self, api):
        await _register(api, _manifest())
        async with await _connect_owner(api) as ws:
            listed = await _send_recv(ws, {"type": "list_addons"})
        entry = next(item for item in listed["addons"] if item["identity"] == ADDON)
        assert "credential" not in entry


class TestCredentialAuthentication:
    async def test_credential_authenticates_non_interactively(self, api):
        credential = (await _register(api))["credential"]
        ws, response = await _connect_with_credential(api, credential)
        await ws.close()
        assert response["type"] == "auth_ok"
        assert response["principal"] == "addon"

    async def test_unknown_credential_fails_closed(self, api):
        await _register(api)
        ws, response = await _connect_with_credential(api, "not-a-credential")
        await ws.close()
        assert response["type"] == "auth_error"
        assert response["code"] == "invalid_addon_credential"

    async def test_no_auth_mode_refuses_addon_credentials(self, tmp_path):
        # A credential registered during an earlier auth-enabled run against
        # the same state DB must not re-open the add-on path on a no-auth
        # instance: the published contract says no-auth mode never classifies
        # a connection as an add-on.
        no_auth_api = await _build_api(tmp_path, no_auth=True)
        try:
            no_auth_api._store.register_addon_identity(ADDON, "Branch Atlas", None)
            credential = no_auth_api._store.issue_addon_credential(ADDON)
            ws, response = await _connect_with_credential(no_auth_api, credential)
            await ws.close()
            assert response["type"] == "auth_error"
            assert response["code"] == "addon_auth_unavailable"
        finally:
            await no_auth_api.stop()

    async def test_no_auth_mode_refuses_addon_session_resume(self, tmp_path):
        # A session established by add-on credential auth during an earlier
        # auth-enabled run survives a restart (sessions.db and state.db are
        # persistent) and must not resume as an add-on principal on a no-auth
        # instance: the published contract says no-auth mode never classifies
        # a connection as an add-on.
        auth_api = await _build_api(tmp_path)
        try:
            credential = (await _register(auth_api))["credential"]
            ws, response = await _connect_with_credential(auth_api, credential)
            await ws.close()
            assert response["type"] == "auth_ok"
            session_token = response["session_token"]
        finally:
            await auth_api.stop()
        no_auth_api = await _build_api(tmp_path, no_auth=True)
        try:
            ws = await _connect(no_auth_api)
            resumed = await _send_recv(ws, {"type": "resume", "session_token": session_token})
            await ws.close()
            assert resumed["type"] == "auth_error"
            assert resumed["code"] == "addon_auth_unavailable"
        finally:
            await no_auth_api.stop()

    async def test_no_auth_mode_never_reclassifies_signed_in_connection(self, tmp_path):
        # Sign-in stays optional on a no-auth instance, so a connection may
        # hold a real email claim. Registering that email as an add-on bumps
        # the registry generation, which re-resolves the live connection's
        # classification on its next request -- the published contract says
        # no-auth mode never classifies a connection as an add-on, so the
        # connection must stay an unconfined first-party principal.
        no_auth_api = await _build_api(tmp_path, no_auth=True)
        try:
            ws = await _connect(no_auth_api)
            response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
            assert response["type"] == "auth_ok"
            assert response["principal"] == "user"
            no_auth_api._store.register_addon_identity("user@example.com", "Branch Atlas", None)
            after = await _send_recv(ws, {"type": "list_projects"})
            await ws.close()
            assert after["type"] == "projects_list"
        finally:
            await no_auth_api.stop()

    async def test_both_token_kinds_in_one_envelope_are_refused(self, api):
        credential = (await _register(api))["credential"]
        ws = await _connect(api)
        response = await _send_recv(
            ws, {"type": "auth", "id_token": "good", "addon_token": credential}
        )
        await ws.close()
        assert response["type"] == "auth_error"

    async def test_credential_carries_no_scope(self, api):
        # A freshly-authenticated add-on with no grants is denied every
        # grantable verb: authorization still reads the grant store per request.
        credential = (await _register(api))["credential"]
        ws, response = await _connect_with_credential(api, credential)
        try:
            assert response["type"] == "auth_ok"
            denied = await _send_recv(ws, {"type": "list_projects"})
            assert denied["type"] == "error"
            assert denied["code"] == "not_authorized"
            assert denied["reason"] == "capability_not_granted"
        finally:
            await ws.close()

    async def test_grant_admits_the_credentialed_addon(self, api):
        credential = (await _register(api))["credential"]
        api._store.grant_addon_capability(ADDON, Capability.READ, GLOBAL_SCOPE)
        ws, response = await _connect_with_credential(api, credential)
        try:
            assert response["type"] == "auth_ok"
            allowed = await _send_recv(ws, {"type": "list_projects"})
            assert allowed["type"] == "projects_list"
        finally:
            await ws.close()


class TestCredentialRevocation:
    async def test_revocation_bites_on_the_very_next_request(self, api):
        credential = (await _register(api))["credential"]
        api._store.grant_addon_capability(ADDON, Capability.READ, GLOBAL_SCOPE)
        ws, response = await _connect_with_credential(api, credential)
        try:
            assert response["type"] == "auth_ok"
            async with await _connect_owner(api) as owner:
                revoked = await _send_recv(
                    owner, {"type": "addon_credential_revoke", "identity": ADDON}
                )
            assert revoked["type"] == "addon_credential_revoked"
            assert revoked["revoked"] is True
            # The live connection was terminated; its next request cannot land.
            with pytest.raises(websockets.exceptions.ConnectionClosed):
                await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()

    async def test_revoked_credential_cannot_authenticate_again(self, api):
        credential = (await _register(api))["credential"]
        async with await _connect_owner(api) as owner:
            await _send_recv(owner, {"type": "addon_credential_revoke", "identity": ADDON})
        ws, response = await _connect_with_credential(api, credential)
        await ws.close()
        assert response["type"] == "auth_error"
        assert response["code"] == "invalid_addon_credential"

    async def test_revocation_leaves_the_registration_intact(self, api):
        await _register(api, manifest=_manifest())
        api._store.grant_addon_capability(ADDON, Capability.READ, GLOBAL_SCOPE)
        async with await _connect_owner(api) as owner:
            await _send_recv(owner, {"type": "addon_credential_revoke", "identity": ADDON})
            listed = await _send_recv(owner, {"type": "list_addons"})
            grants = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
        entry = listed["addons"][0]
        assert entry["identity"] == ADDON
        assert entry["withdrawn_at"] is None
        assert entry["manifest"] is not None
        assert grants["grants"] != []

    async def test_no_resume_outlives_the_revoked_credential(self, api):
        credential = (await _register(api))["credential"]
        ws, response = await _connect_with_credential(api, credential)
        session_token = response["session_token"]
        await ws.close()
        async with await _connect_owner(api) as owner:
            await _send_recv(owner, {"type": "addon_credential_revoke", "identity": ADDON})
        ws = await _connect(api)
        resumed = await _send_recv(ws, {"type": "resume", "session_token": session_token})
        await ws.close()
        assert resumed["type"] == "auth_error"

    async def test_revoking_an_unregistered_identity_is_refused(self, api):
        async with await _connect_owner(api) as owner:
            response = await _send_recv(
                owner, {"type": "addon_credential_revoke", "identity": "nobody"}
            )
        assert response["type"] == "error"
        assert response["code"] == "addon_not_registered"

    async def test_withdrawal_invalidates_the_credential(self, api):
        credential = (await _register(api))["credential"]
        async with await _connect_owner(api) as owner:
            await _send_recv(owner, {"type": "addon_unregister", "identity": ADDON})
        ws, response = await _connect_with_credential(api, credential)
        await ws.close()
        assert response["type"] == "auth_error"
        assert response["code"] == "invalid_addon_credential"


class TestManifestAtRegistration:
    async def test_manifest_is_stored_and_reported(self, api):
        registered = await _register(api, manifest=_manifest())
        assert registered["type"] == "addon_registered"
        assert registered["manifest"]["addon"] == ADDON
        async with await _connect_owner(api) as owner:
            listed = await _send_recv(owner, {"type": "list_addons"})
        assert listed["addons"][0]["manifest"]["capabilities"] == [
            {"capability": "read", "scope": "*"},
            {"capability": "trigger", "scope": "*"},
        ]

    async def test_manifest_grants_nothing(self, api):
        credential = (await _register(api, manifest=_manifest()))["credential"]
        ws, response = await _connect_with_credential(api, credential)
        try:
            assert response["type"] == "auth_ok"
            denied = await _send_recv(ws, {"type": "list_projects"})
            assert denied["type"] == "error"
            assert denied["reason"] == "capability_not_granted"
        finally:
            await ws.close()
        assert api._store.list_addon_grants(ADDON) == []

    async def test_malformed_manifest_is_rejected_with_nothing_stored(self, api):
        response = await _register(
            api, manifest=_manifest(capabilities=[{"capability": "admin", "scope": "*"}])
        )
        assert response["type"] == "error"
        assert response["code"] == "invalid_manifest"
        assert response["field"] == "capabilities[0].capability"
        assert api._store.get_addon_identity(ADDON) is None

    async def test_incompatible_major_is_rejected_with_nothing_stored(self, api):
        response = await _register(api, manifest=_manifest(api_major=PUBLIC_API_MAJOR + 1))
        assert response["type"] == "error"
        assert response["code"] == "incompatible_api_major"
        assert api._store.get_addon_identity(ADDON) is None

    async def test_identity_mismatch_is_rejected(self, api):
        response = await _register(api, manifest=_manifest(addon="someone-else"))
        assert response["type"] == "error"
        assert response["code"] == "invalid_manifest"
        assert response["field"] == "addon"
        assert api._store.get_addon_identity(ADDON) is None

    async def test_re_registration_without_manifest_preserves_the_stored_one(self, api):
        await _register(api, manifest=_manifest())
        registered = await _register(api)
        assert registered["manifest"] is not None
        assert registered["manifest"]["addon"] == ADDON


class TestDeclaredVersusGranted:
    async def test_the_diff_names_both_directions(self, api):
        await _register(api, manifest=_manifest())
        api._store.grant_addon_capability(ADDON, Capability.READ, GLOBAL_SCOPE)
        api._store.grant_addon_capability(ADDON, Capability.WRITE, "project-9")
        async with await _connect_owner(api) as owner:
            grants = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
        assert grants["declared"] == [
            {"capability": "read", "scope": "*"},
            {"capability": "trigger", "scope": "*"},
        ]
        assert grants["declared_not_granted"] == [
            {"capability": "trigger", "scope": "*", "pack": None}
        ]
        assert grants["granted_not_declared"] == [
            {"capability": "write", "scope": "project-9", "pack": None}
        ]

    async def test_a_pack_qualified_grant_matching_the_declaration_is_in_neither_diff(self, api):
        await _register(
            api,
            manifest=_manifest(
                capabilities=[{"capability": "trigger", "scope": "*", "pack": "artalized/demo"}]
            ),
        )
        api._store.grant_addon_capability(
            ADDON, Capability.TRIGGER, GLOBAL_SCOPE, pack="artalized/demo"
        )
        async with await _connect_owner(api) as owner:
            grants = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
        assert grants["declared"] == [
            {"capability": "trigger", "scope": "*", "pack": "artalized/demo"}
        ]
        assert grants["declared_not_granted"] == []
        assert grants["granted_not_declared"] == []

    async def test_a_pack_mismatch_is_named_in_both_directions_of_the_diff(self, api):
        await _register(
            api,
            manifest=_manifest(
                capabilities=[{"capability": "trigger", "scope": "*", "pack": "artalized/demo"}]
            ),
        )
        api._store.grant_addon_capability(
            ADDON, Capability.TRIGGER, GLOBAL_SCOPE, pack="artalized/other"
        )
        async with await _connect_owner(api) as owner:
            grants = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
        assert grants["declared_not_granted"] == [
            {"capability": "trigger", "scope": "*", "pack": "artalized/demo"}
        ]
        assert grants["granted_not_declared"] == [
            {"capability": "trigger", "scope": "*", "pack": "artalized/other"}
        ]

    async def test_without_a_manifest_declared_is_null(self, api):
        await _register(api)
        async with await _connect_owner(api) as owner:
            grants = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
        assert grants["declared"] is None
        assert grants["declared_not_granted"] == []
